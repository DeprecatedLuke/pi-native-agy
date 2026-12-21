use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};

pub struct Input {
    pub body: Value,
    pub effort: String,
    pub hide_thinking: bool,
    pub accept_empty: bool,
}

fn effort(model: &Value, opts: &Value) -> String {
    let thinking = &model["thinking"];
    let Some(levels) = thinking["efforts"].as_array() else {
        return String::new();
    };
    let requested = if opts["disableReasoning"] == true || opts["forceReasoningOff"] == true {
        "off"
    } else {
        opts["reasoning"]
            .as_str()
            .or_else(|| thinking["defaultLevel"].as_str())
            .unwrap_or("")
    };
    let order = ["off", "minimal", "low", "medium", "high", "xhigh", "max"];
    let rank = |s: &str| order.iter().position(|&x| x == s);
    levels
        .iter()
        .filter_map(Value::as_str)
        .rev()
        .find(|s| rank(s) <= rank(requested))
        .or_else(|| levels.first().and_then(Value::as_str))
        .unwrap_or("")
        .to_owned()
}

fn image(part: &Value) -> Result<Value> {
    let mime = part["mimeType"]
        .as_str()
        .context("Missing image MIME type")?;
    if let Some(url) = part["url"]
        .as_str()
        .or_else(|| part["providerFile"]["uri"].as_str())
    {
        Ok(json!({"fileData":{"mimeType":mime,"fileUri":url}}))
    } else {
        let data = part["data"].as_str().context("Missing image data")?;
        Ok(json!({"inlineData":{"mimeType":mime,"data":data}}))
    }
}

fn response(result: &Value, call: &Value, vision: bool) -> Result<Value> {
    let mut texts = Vec::new();
    let mut images = Vec::new();
    for part in result["content"]
        .as_array()
        .context("Invalid tool result")?
    {
        match part["type"].as_str() {
            Some("text") => texts.push(part["text"].as_str().unwrap_or_default()),
            Some("image") if vision => images.push(image(part)?),
            Some("image") => texts.push("[Image omitted: text-only model]"),
            _ => (),
        }
    }
    if texts.is_empty() && !images.is_empty() {
        texts.push("(see attached image)");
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
    Ok(value)
}

fn content_entry(role: &str, parts: Vec<Value>) -> Value {
    // Move large tool outputs and inline images rather than serializing
    // the whole history again at each layer of the generation envelope.
    let mut entry = json!({"role": role});
    entry["parts"] = Value::Array(parts);
    entry
}

fn contents(messages: &[Value], model: &Value) -> Result<Vec<Value>> {
    let mut turns = Vec::new();
    let vision = model["input"]
        .as_array()
        .is_some_and(|a| a.iter().any(|t| t == "image"));
    for (index, message) in messages.iter().enumerate() {
        let mut parts = Vec::new();
        let mut replies = Vec::new();
        let content = &message["content"];
        let role = match message["role"].as_str() {
            Some("user" | "developer") => {
                if let Some(text) = content.as_str() {
                    if !text.trim().is_empty() {
                        parts.push(json!({"text":text}));
                    }
                } else {
                    for block in content.as_array().context("Invalid input message")? {
                        match block["type"].as_str() {
                            Some("text") => {
                                let text = block["text"].as_str().context("Invalid input text")?;
                                if !text.trim().is_empty() {
                                    parts.push(json!({"text": text}));
                                }
                            }
                            Some("image") if vision => parts.push(image(block)?),
                            Some("image") => {
                                parts.push(json!({"text": "[Image omitted: text-only model]"}))
                            }
                            _ => bail!("Unsupported agy input block"),
                        }
                    }
                }
                "user"
            }
            Some("assistant") => {
                if matches!(message["stopReason"].as_str(), Some("aborted" | "error")) {
                    continue;
                }
                // Imported histories can reuse a call id on a later turn. Never
                // attach that later result to the first occurrence of the id.
                let results: HashMap<_, _> = messages[index + 1..]
                    .iter()
                    .take_while(|m| m["role"] != "assistant")
                    .filter(|m| m["role"] == "toolResult")
                    .filter_map(|m| Some((m["toolCallId"].as_str()?, m)))
                    .collect();
                let native = message["api"] == model["api"]
                    && message["provider"] == model["provider"]
                    && message["model"] == model["id"];
                for block in content.as_array().context("Invalid assistant content")? {
                    let (mut part, sig) = match block["type"].as_str() {
                        Some("thinking")
                            if native
                                && (block["thinkingSignature"].is_string()
                                    || block["thinking"]
                                        .as_str()
                                        .is_some_and(|t| !t.trim().is_empty())) =>
                        {
                            (
                                json!({"text":block["thinking"],"thought":true}),
                                "thinkingSignature",
                            )
                        }
                        Some("text")
                            if block["text"].as_str().is_some_and(|t| !t.trim().is_empty()) =>
                        {
                            (json!({"text":block["text"]}), "textSignature")
                        }
                        Some("toolCall") => {
                            let id = block["id"].as_str().context("Missing tool call id")?;
                            // A single response turn must follow the entire parallel batch in
                            // call order, even if tools completed in the opposite order.
                            let reply = match results.get(id) {
                                Some(result) => response(result, block, vision)?,
                                None => {
                                    json!({"functionResponse": {
                                        "id": id,
                                        "name": block["name"],
                                        "response": {"error": "Tool execution interrupted"}
                                    }})
                                }
                            };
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
                    if native && block[sig].is_string() {
                        part["thoughtSignature"] = block[sig].clone();
                    }
                    parts.push(part);
                }
                "model"
            }
            Some("toolResult") => continue,
            _ => bail!("Unknown message role"),
        };
        if !parts.is_empty() {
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

pub fn build(context: &Value, opts: &Value, model: &Value) -> Result<Input> {
    let messages = context["messages"]
        .as_array()
        .context("Expected context.messages array")?;
    let mut body = json!({"generationConfig": {}});
    body["contents"] = Value::Array(contents(messages, model)?);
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
    for name in [
        "maxTokens",
        "temperature",
        "topP",
        "topK",
        "presencePenalty",
        "frequencyPenalty",
        "stopSequences",
    ] {
        if !opts[name].is_null() {
            body["generationConfig"][if name == "maxTokens" {
                "maxOutputTokens"
            } else {
                name
            }] = opts[name].clone();
        }
    }
    Ok(Input {
        body,
        effort: effort(model, opts),
        hide_thinking: opts["hideThinkingSummary"] == true,
        accept_empty: opts["acceptEmptyResponse"] == true,
    })
}
