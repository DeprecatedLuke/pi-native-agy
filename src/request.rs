use crate::prompt::{
    self, Fingerprint, MediaShape, MediaShapeBuilder, digest, media_shape_from_parts,
};
use anyhow::{Context, Result, bail, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};

pub struct ResultStamp {
    pub digest: Fingerprint,
    pub elided: bool,
    pub media: Option<MediaShape>,
}

pub struct Input {
    pub body: Value,
    pub effort: String,
    pub effort_explicit: bool,
    pub hide_thinking: bool,
    pub accept_empty: bool,
    pub markup_defused: bool,
    pub results: Vec<ResultStamp>,
    pub turn_media: HashMap<usize, MediaShape>,
}

pub fn signature(value: &Value) -> Option<&str> {
    value
        .as_str()
        .filter(|s| !s.is_empty() && STANDARD.decode(s).is_ok())
}

fn effort(opts: &Value, model: &Value) -> (String, bool) {
    if opts["disableReasoning"] == true || opts["forceReasoningOff"] == true {
        return ("off".to_owned(), true);
    }
    let raw = opts["reasoning"].as_str().unwrap_or_default().trim();
    if !raw.is_empty() {
        return (crate::acp::normalize_level(raw).to_owned(), true);
    }
    let default = model["thinking"]["defaultLevel"]
        .as_str()
        .unwrap_or_default()
        .trim();
    (crate::acp::normalize_level(default).to_owned(), false)
}

fn image(part: &Value) -> Result<Value> {
    let mime = part["mimeType"]
        .as_str()
        .context("Missing image MIME type")?;
    // ACP consumes inline bytes. A mirror URI must not hide usable data.
    if let Some(data) = part["data"].as_str().filter(|s| !s.is_empty()) {
        Ok(json!({"inlineData":{"mimeType":mime,"data":data}}))
    } else if let Some(url) = (part["providerFile"]["provider"] == "google")
        .then(|| part["providerFile"]["uri"].as_str())
        .flatten()
        .or_else(|| part["url"].as_str())
    {
        Ok(json!({"fileData":{"mimeType":mime,"fileUri":url}}))
    } else {
        bail!("Missing image data")
    }
}

fn media(block: &Value, vision: bool) -> Result<Value> {
    match block["type"].as_str() {
        Some("image") if vision => image(block),
        Some("image") => Ok(json!({"text":"[image omitted: model does not support vision]"})),
        Some("audio") => Ok(json!({"text":"[audio omitted: model does not support audio]"})),
        Some("video") if vision && block["preview"].is_object() => image(&block["preview"]),
        Some("video") => Ok(json!({"text":"[video omitted: model does not support video]"})),
        _ => bail!("Unsupported agy input block"),
    }
}

fn input_parts(content: &Value, parts: &mut Vec<Value>, vision: bool) -> Result<()> {
    if let Some(text) = content.as_str() {
        if !text.trim().is_empty() {
            parts.push(json!({"text":text}));
        }
    } else {
        for block in content.as_array().context("Invalid input message")? {
            if block["type"] == "text" {
                let text = block["text"].as_str().context("Invalid input text")?;
                if !text.trim().is_empty() {
                    parts.push(json!({"text":text}));
                }
            } else {
                parts.push(media(block, vision)?);
            }
        }
    }
    Ok(())
}

fn response(result: &Value, call: &Value, vision: bool) -> Result<(Value, Option<MediaShape>)> {
    let blocks = result["content"]
        .as_array()
        .context("Invalid tool result")?;
    let mut shape = blocks
        .iter()
        .any(|part| {
            part["type"] != "text" || part["text"].as_str().is_some_and(prompt::is_image_omission)
        })
        .then(MediaShapeBuilder::default);
    let mut texts = Vec::new();
    let mut images = Vec::new();
    for part in blocks {
        if part["type"] == "text" {
            let text = part["text"].as_str().context("Invalid tool result text")?;
            if let Some(builder) = &mut shape {
                builder.push_text(text)?;
            }
            texts.push(text.to_owned());
        } else {
            let item = media(part, vision)?;
            if let Some(note) = item["text"].as_str() {
                if let Some(builder) = &mut shape {
                    builder.push_text(note)?;
                }
                texts.push(note.to_owned())
            } else {
                if let Some(builder) = &mut shape {
                    builder.push_image(&item)?;
                }
                images.push(item);
            }
        }
    }
    if texts.is_empty() && !images.is_empty() {
        texts.push("(see attached image)".to_owned());
    }
    let field = if result["isError"] == true {
        "error"
    } else {
        "output"
    };
    let mut value = json!({"functionResponse": {
        "id": call["id"],
        "name": call["name"],
        "response": {(field): texts.join("\n")}
    }});
    if !images.is_empty() {
        value["functionResponse"]["parts"] = Value::Array(images);
    }
    Ok((value, shape.and_then(MediaShapeBuilder::finish)))
}

fn content_entry(role: &str, parts: Vec<Value>) -> Value {
    // Move large tool outputs and inline images rather than serializing
    // the whole history again at each layer of the generation envelope.
    let mut entry = json!({"role": role});
    entry["parts"] = Value::Array(parts);
    entry
}

// A result belongs to the latest *call* with its id, not to the most
// recent assistant message. Unrelated messages may intervene after ESC.
#[derive(Default)]
struct Results<'a> {
    paired: HashMap<(usize, &'a str), &'a Value>,
    orphans: HashSet<usize>,
}

fn results_for(messages: &[Value]) -> Result<Results<'_>> {
    let mut results = Results::default();
    let mut calls = HashMap::new();
    for (index, m) in messages.iter().enumerate() {
        if m["role"] == "assistant" {
            for call in m["content"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|p| p["type"] == "toolCall")
            {
                let id = call["id"].as_str().context("Missing tool call id")?;
                if let Some((previous, _)) = calls.insert(id, (index, &call["name"])) {
                    ensure!(previous != index, "Duplicate tool call id {id} in one turn");
                }
            }
        } else if m["role"] == "toolResult" && m["details"]["synthetic"] != true {
            let id = m["toolCallId"].as_str().context("Missing tool result id")?;
            let Some(&(turn, name)) = calls.get(id) else {
                results.orphans.insert(index);
                continue;
            };
            ensure!(
                m["toolName"].is_null() || m["toolName"] == *name,
                "Mismatched tool result name for {id}"
            );
            if let Some(old) = results.paired.insert((turn, id), m) {
                ensure!(
                    old["content"] == m["content"]
                        && (old["isError"] == true) == (m["isError"] == true),
                    "Conflicting tool results for {id}"
                );
            }
        }
    }
    Ok(results)
}

fn contents(
    messages: &[Value],
    model: &Value,
    stamps: &mut Vec<ResultStamp>,
    turn_media: &mut HashMap<usize, MediaShape>,
) -> Result<Vec<Value>> {
    let mut turns = Vec::new();
    let results = results_for(messages)?;
    let vision = model["input"]
        .as_array()
        .is_some_and(|a| a.iter().any(|t| t == "image"));
    for (index, message) in messages.iter().enumerate() {
        let mut parts = Vec::new();
        let mut replies = Vec::new();
        let content = &message["content"];
        let role = match message["role"].as_str() {
            Some("user" | "developer") => {
                input_parts(content, &mut parts, vision)?;
                "user"
            }
            Some("assistant") => {
                let interrupted = matches!(
                    message["stopReason"].as_str(),
                    Some("aborted" | "error" | "length")
                );
                let native = message["api"] == model["api"]
                    && message["provider"] == model["provider"]
                    && message["model"] == model["id"];
                for block in content.as_array().context("Invalid assistant content")? {
                    if interrupted
                        && !(message["stopReason"] == "length" && block["type"] == "text")
                        && (block["type"] != "toolCall"
                            || !results
                                .paired
                                .contains_key(&(index, block["id"].as_str().unwrap_or(""))))
                    {
                        continue;
                    }
                    let (mut part, sig) = match block["type"].as_str() {
                        Some("thinking")
                            if native
                                && (signature(&block["thinkingSignature"]).is_some()
                                    || block["thinking"]
                                        .as_str()
                                        .is_some_and(|t| !t.trim().is_empty())) =>
                        {
                            (
                                json!({"text":block["thinking"].as_str().unwrap_or_default(),"thought":true}),
                                "thinkingSignature",
                            )
                        }
                        Some("thinking")
                            if !native
                                && block["redacted"] != true
                                && (block["summary"] == true || block["narration"] == true)
                                && block["thinking"]
                                    .as_str()
                                    .is_some_and(|s| !s.trim().is_empty()) =>
                        {
                            (json!({"text":block["thinking"]}), "thinkingSignature")
                        }
                        Some("image") => (media(block, vision)?, "thoughtSignature"),
                        Some("text")
                            if block["text"].as_str().is_some_and(|t| !t.trim().is_empty()) =>
                        {
                            (json!({"text":block["text"]}), "textSignature")
                        }
                        Some("toolCall") => {
                            let id = block["id"].as_str().context("Missing tool call id")?;
                            // A single response turn must follow the entire parallel batch in
                            // call order, even if tools completed in the opposite order.
                            let result = results.paired.get(&(index, id));
                            let (reply, media) = match result {
                                Some(result) => response(result, block, vision)?,
                                None => (
                                    json!({"functionResponse": {
                                        "id": id,
                                        "name": block["name"],
                                        "response": {"error": "Tool execution interrupted"}
                                    }}),
                                    None,
                                ),
                            };
                            // Keep this ledger in call order too. IDs can be reused
                            // across turns, so a global set of pruned IDs is unsafe.
                            stamps.push(ResultStamp {
                                digest: digest(&reply)?,
                                elided: result.is_some_and(|m| {
                                    m["prunedAt"].is_number()
                                        || m["compactedAt"].is_number()
                                        || m["collapsedStub"] == true
                                }),
                                media,
                            });
                            replies.push(reply);
                            (
                                json!({"functionCall": {
                                    "name": block["name"], "id": id, "args": block["arguments"]
                                }}),
                                "thoughtSignature",
                            )
                        }
                        _ => continue,
                    };
                    if native && let Some(sig) = signature(&block[sig]) {
                        part["thoughtSignature"] = json!(sig);
                    }
                    parts.push(part);
                }
                "model"
            }
            Some("toolResult") if results.orphans.contains(&index) => {
                let id = message["toolCallId"].as_str().unwrap_or_default();
                let name = message["toolName"].as_str().unwrap_or("unknown");
                let label = if message["isError"] == true {
                    "Tool error"
                } else {
                    "Tool result"
                };
                parts.push(json!({"text":format!("[{label}: {name}, id={id}]")}));
                input_parts(content, &mut parts, vision)?;
                "user"
            }
            Some("toolResult") => continue,
            _ => bail!("Unknown message role"),
        };
        if !parts.is_empty() {
            if matches!(message["role"].as_str(), Some("user" | "developer"))
                && let Some(shape) = media_shape_from_parts(&parts)?
            {
                turn_media.insert(turns.len(), shape);
            }
            turns.push(content_entry(role, parts));
        }
        if !replies.is_empty() {
            turns.push(content_entry("user", replies));
        }
    }
    ensure!(!turns.is_empty(), "No input messages");
    Ok(turns)
}

fn tools(body: &mut Value, context: &Value, choice: &Value) -> Result<()> {
    let mut names = HashSet::new();
    let mut declarations = Vec::new();
    if !context["tools"].is_null() {
        for tool in context["tools"].as_array().context("Invalid tool list")? {
            let name = tool["name"].as_str().context("Missing tool name")?;
            ensure!(
                !name.is_empty() && names.insert(name),
                "Missing or duplicate tool name"
            );
            ensure!(tool["parameters"].is_object(), "Missing schema for {name}");
            declarations.push(json!({
                "name": name,
                "description": tool["description"].as_str().unwrap_or(""),
                "parametersJsonSchema": tool["parameters"]
            }));
        }
    }
    if !declarations.is_empty() {
        body["tools"] = json!([{}]);
        body["tools"][0]["functionDeclarations"] = Value::Array(declarations);
    }
    if choice.is_null() || choice == "auto" || (choice == "none" && names.is_empty()) {
        return Ok(());
    }
    ensure!(!names.is_empty(), "Tool choice requires tools");
    let mut calling = json!({"mode":"ANY"});
    if choice == "none" {
        calling["mode"] = json!("NONE");
    } else if choice != "any" && choice != "required" {
        let name = choice["name"]
            .as_str()
            .or_else(|| choice["function"]["name"].as_str())
            .or_else(|| (choice["type"] == "computer").then_some("computer"))
            .context("Unsupported tool choice")?;
        ensure!(names.contains(name), "Unknown required tool {name}");
        calling["allowedFunctionNames"] = json!([name]);
    }
    body["toolConfig"] = json!({"functionCallingConfig":calling});
    Ok(())
}

// Only the wire fixture consumes generationConfig. ACP exposes model and
// effort selection, but no sampling, output budget or stop controls.
fn generation_config(opts: &Value, wire_fixture: bool) -> Result<Value> {
    let mut config = json!({});
    for name in [
        "maxTokens",
        "temperature",
        "topP",
        "topK",
        "minP",
        "presencePenalty",
        "frequencyPenalty",
        "repetitionPenalty",
        "stopSequences",
    ] {
        let value = &opts[name];
        if value.is_null()
            || (name == "stopSequences" && value.as_array().is_some_and(Vec::is_empty))
        {
            continue;
        }
        ensure!(wire_fixture, "agy ACP does not support {name}");
        let key = if name == "maxTokens" {
            "maxOutputTokens"
        } else {
            name
        };
        config[key] = value.clone();
    }
    Ok(config)
}

pub fn build(context: &Value, opts: &Value, model: &Value, wire_fixture: bool) -> Result<Input> {
    let messages = context["messages"]
        .as_array()
        .context("Expected context.messages array")?;
    let mut body = json!({"generationConfig": generation_config(opts, wire_fixture)?});
    let mut results = Vec::new();
    let mut turn_media = HashMap::new();
    body["contents"] = Value::Array(contents(messages, model, &mut results, &mut turn_media)?);
    if let Some(key) = opts["promptCacheKey"]
        .as_str()
        .filter(|x| !x.is_empty())
        .or_else(|| opts["sessionId"].as_str().filter(|x| !x.is_empty()))
    {
        let digest = Sha256::digest(key);
        body["sessionId"] = json!(i64::from_be_bytes(digest[..8].try_into().unwrap()).to_string());
    }
    if !context["systemPrompt"].is_null() {
        let mut parts = Vec::new();
        for part in context["systemPrompt"]
            .as_array()
            .context("Expected system prompt array")?
        {
            let text = part.as_str().context("Expected text system prompt")?;
            if !text.is_empty() {
                parts.push(json!({"text":text}));
            }
        }
        if !parts.is_empty() {
            body["systemInstruction"] = content_entry("user", parts);
        }
    }
    tools(&mut body, context, &opts["toolChoice"])?;
    let (effort, effort_explicit) = effort(opts, model);
    Ok(Input {
        body,
        results,
        turn_media,
        effort,
        effort_explicit,
        hide_thinking: opts["hideThinkingSummary"] == true,
        accept_empty: opts["acceptEmptyResponse"] == true,
        markup_defused: context["markupDefused"] == true,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn models() -> Vec<Value> {
        serde_json::from_str(include_str!("../models.json")).unwrap()
    }

    fn model_by_id(id: &str) -> Value {
        models()
            .into_iter()
            .find(|m| m["id"] == id)
            .expect("model present in models.json")
    }

    #[test]
    fn unspecified_effort_normalizes_to_model_default_level() {
        let ctx = json!({"messages": [{"role": "user", "content": "hi"}]});
        let neon = model_by_id("gemini-4-neon");
        let unspecified = build(&ctx, &json!({}), &neon, false).unwrap();
        let explicit = build(&ctx, &json!({"reasoning": "high"}), &neon, false).unwrap();
        assert_eq!(unspecified.effort, "high");
        assert!(!unspecified.effort_explicit);
        assert_eq!(explicit.effort, "high");
        assert!(explicit.effort_explicit);
        assert_eq!(unspecified.effort, explicit.effort);

        let opus = model_by_id("claude-opus-5-5");
        let opus_default = build(&ctx, &json!({}), &opus, false).unwrap();
        let opus_explicit = build(&ctx, &json!({"reasoning": "medium"}), &opus, false).unwrap();
        assert_eq!(opus_default.effort, "medium");
        assert_eq!(opus_default.effort, opus_explicit.effort);

        let non_reasoning = model_by_id("gpt-oss-120b-medium");
        let non_default = build(&ctx, &json!({}), &non_reasoning, false).unwrap();
        assert_eq!(non_default.effort, "");
        assert!(!non_default.effort_explicit);
    }

    #[test]
    fn effort_aliases_normalize_consistently() {
        let ctx = json!({"messages": [{"role": "user", "content": "hi"}]});
        let neon = model_by_id("gemini-4-neon");
        assert_eq!(
            build(&ctx, &json!({"reasoning": "none"}), &neon, false)
                .unwrap()
                .effort,
            "off"
        );
        assert_eq!(
            build(&ctx, &json!({"disableReasoning": true}), &neon, false)
                .unwrap()
                .effort,
            "off"
        );
        assert_eq!(
            build(&ctx, &json!({"reasoning": "extra"}), &neon, false)
                .unwrap()
                .effort,
            "xhigh"
        );
    }
}
