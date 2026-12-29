#![cfg(debug_assertions)] // --acp-fixture-port runs the production ACP path with a synthetic login.

mod common;

use anyhow::{Context, Result};
use axum::{
    Json, Router,
    body::{Body, Bytes},
    extract::State,
    http::{HeaderMap, StatusCode, Uri, header::CONTENT_TYPE},
    response::{IntoResponse, Response},
    routing::post,
};
use common::Native;
use serde_json::{Value, json};
use std::{
    ffi::OsString,
    fs,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::{mpsc, oneshot},
    time::timeout,
};

const CLOUD_MODEL: &str = "gemini-4-neon-high";
const WARNING: &str = "\u{26a0}\u{fe0f} The cached reading may be stale.";
const AGENT: &str = "enable-customization-kind-agent";
const MCP: &str = "enable-customization-kind-mcp";
const NON_BLOCKING: &str = "enable-mcp-non-blocking-turn-load";

struct Cloud {
    flags: &'static [&'static str],
    requests: Vec<Value>,
    oauth_token: Option<String>,
    reply: Box<dyn Fn(usize) -> Response + Send>,
}

fn finished(reason: &str, parts: &[Value]) -> Response {
    let usage = if parts.iter().any(|p| p.get("functionCall").is_some()) {
        json!({"promptTokenCount":100,"cachedContentTokenCount":80,
            "candidatesTokenCount":10,"totalTokenCount":110})
    } else {
        json!({"promptTokenCount":5000,"cachedContentTokenCount":4800,
            "candidatesTokenCount":13,"totalTokenCount":5013})
    };
    let mut frame = json!({"response":{"candidates":[{
        "content":{"role":"model","parts":parts},"finishReason":reason
    }],"usageMetadata":usage}});
    if reason == "CONTINUATION" {
        frame["response"]["candidates"][0]["continuationToken"] = json!("next");
    }
    (
        [(CONTENT_TYPE, "text/event-stream")],
        format!("data: {frame}\n\n"),
    )
        .into_response()
}

fn text_response(text: impl AsRef<str>) -> Response {
    finished("STOP", &[json!({"text":text.as_ref()})])
}

fn failure(code: StatusCode, status: &str, message: &str) -> Response {
    (
        code,
        Json(json!({"error":{"code":code.as_u16(),"status":status,"message":message}})),
    )
        .into_response()
}

fn lookup_part(id: &str) -> Value {
    keyed_lookup(id, "xyz")
}

fn keyed_lookup(id: &str, key: &str) -> Value {
    json!({"functionCall":{"id":id,"name":"mcp_ide-tools_lookup",
        "args":{"key":key,"toolSummary":"Look up key"}}})
}

fn lookup(id: &str, reason: &str) -> Response {
    finished(reason, &[lookup_part(id)])
}

async fn cloud_code(
    State(cloud): State<Arc<Mutex<Cloud>>>,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if uri.authority().is_some() {
        return StatusCode::FORBIDDEN.into_response();
    }
    match uri.path() {
        "/v1internal:loadCodeAssist" => Json(json!({
            "cloudaicompanionProject":"local-fixture", "currentTier":{"id":"standard-tier"}
        })).into_response(),
        "/v1internal:fetchAvailableModels" => Json(json!({
            "defaultAgentModelId": CLOUD_MODEL,
            "agentModelSorts": [{"displayName":"Recommended","groups":[{"modelIds":[CLOUD_MODEL]}]}],
            "models": {(CLOUD_MODEL): {
                "displayName":"Gemini Neon (High)", "supportsImages":true,
                "maxTokens":1048576, "maxOutputTokens":262144,
                "model":"MODEL_PLACEHOLDER_M532", "apiProvider":"API_PROVIDER_GOOGLE_GEMINI"
            }}
        })).into_response(),
        "/v1internal:listExperiments" => {
            let flags: Vec<_> = cloud.lock().unwrap().flags.iter()
                .map(|name| json!({"name":name,"boolValue":true}))
                .collect();
            Json(json!({"flags":flags})).into_response()
        }
        "/v1internal:streamGenerateContent" => {
            let mut envelope: Value = serde_json::from_slice(&body).unwrap();
            if envelope["requestType"] != "custom_agent" {
                return text_response("Fixture title");
            }
            let mut cloud = cloud.lock().unwrap();
            cloud.oauth_token = headers
                .get("authorization")
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.strip_prefix("Bearer "))
                .map(str::to_owned);
            cloud.requests.push(envelope["request"].take());
            (cloud.reply)(cloud.requests.len())
        }
        _ => Json(json!({})).into_response(),
    }
}

type Fixture = Native<Cloud>;

impl Fixture {
    async fn start(reply: impl Fn(usize) -> Response + Send + 'static) -> Result<Self> {
        Self::start_configured(reply, vec![]).await
    }

    async fn start_stateful(
        state: &Path,
        reply: impl Fn(usize) -> Response + Send + 'static,
    ) -> Result<Self> {
        Self::start_configured(reply, vec!["--state-dir".into(), state.into()]).await
    }

    async fn start_configured(
        reply: impl Fn(usize) -> Response + Send + 'static,
        mut args: Vec<OsString>,
    ) -> Result<Self> {
        if let Some(value) = std::env::var_os("PI_NATIVE_AGY_UNSAFE") {
            let mut option = OsString::from("--unsafe=");
            option.push(value);
            args.push(option);
        }
        let cloud = Cloud {
            flags: &[AGENT, MCP],
            requests: Vec::new(),
            oauth_token: None,
            reply: Box::new(reply),
        };
        let app = Router::new().fallback(post(cloud_code));
        Self::with_cloud(cloud, app, "--acp-fixture-port", args).await
    }

    async fn start_with_sandbox(
        sandbox: bool,
        mut args: Vec<OsString>,
        reply: impl Fn(usize) -> Response + Send + 'static,
    ) -> Result<Self> {
        args.push(format!("--unsafe={}", usize::from(!sandbox)).into());
        let cloud = Cloud {
            flags: &[AGENT, MCP],
            requests: Vec::new(),
            oauth_token: None,
            reply: Box::new(reply),
        };
        let app = Router::new().fallback(post(cloud_code));
        Self::with_cloud(cloud, app, "--acp-fixture-port", args).await
    }

    fn oauth_token(&self) -> Result<String> {
        self.cloud
            .lock()
            .unwrap()
            .oauth_token
            .clone()
            .context("missing fixture login")
    }
}

impl<C: Send + 'static> Native<C> {
    async fn request(&self, context: &Value, mut options: Value) -> Result<Response> {
        if options.get("sessionId").is_none() {
            options["sessionId"] = json!("agent");
        }
        options["reasoning"] = json!("high");
        self.send(context, options).await
    }

    async fn turn(&self, context: &Value, reason: &str) -> Result<Value> {
        self.turn_with_options(context, reason, json!({})).await
    }

    async fn turn_with_options(
        &self,
        context: &Value,
        reason: &str,
        options: Value,
    ) -> Result<Value> {
        let mut events = common::events(self.request(context, options).await?).await?;
        let mut done = events.pop().context("missing terminal event")?;
        let (kind, field) = if reason == "error" {
            ("error", "error")
        } else {
            ("done", "message")
        };
        anyhow::ensure!(
            done["type"] == kind && done["reason"] == reason,
            "expected {kind}/{reason}, got {done}"
        );
        let message = done[field].take();
        assert_eq!(message["stopReason"], reason);
        let mut text = String::new();
        let mut thinking = String::new();
        let mut arguments = String::new();
        let mut blocks = Vec::new();
        for event in events {
            let partial = event["partial"]["content"]
                .as_array()
                .context("missing partial")?;
            if reason == "stop" {
                assert!(
                    !event["type"].as_str().unwrap().starts_with("toolcall_"),
                    "{event}"
                );
                assert!(
                    partial.iter().all(|b| b["type"] != "toolCall"),
                    "executable call in snapshot: {event}"
                );
            }
            match event["type"].as_str() {
                Some("text_delta") => text.push_str(event["delta"].as_str().unwrap()),
                Some("text_end") => {
                    assert_eq!(event["content"], text, "text_end disagrees with deltas");
                    blocks.push(json!({"type":"text","text":std::mem::take(&mut text)}));
                }
                Some("thinking_delta") => thinking.push_str(event["delta"].as_str().unwrap()),
                Some("thinking_end") => {
                    assert_eq!(
                        event["content"], thinking,
                        "thinking_end disagrees with deltas"
                    );
                    blocks.push(json!({
                        "type":"thinking","thinking":std::mem::take(&mut thinking),"summary":true
                    }));
                }
                Some("toolcall_delta") => arguments.push_str(event["delta"].as_str().unwrap()),
                Some("toolcall_end") => {
                    assert_eq!(
                        serde_json::from_str::<Value>(&arguments)?,
                        event["toolCall"]["arguments"],
                        "toolcall_end disagrees with deltas"
                    );
                    arguments.clear();
                    blocks.push(event["toolCall"].clone());
                }
                Some("done" | "error") => panic!("intermediate terminal event: {event}"),
                _ => {}
            }
            // Partial snapshots are consumed immediately, even if a later event
            // replaces the text or drops the entire block from the final answer.
            let open = partial
                .strip_prefix(blocks.as_slice())
                .with_context(|| format!("changed completed block: {event}"))?;
            match event["type"].as_str() {
                Some("text_start" | "text_delta") => {
                    assert_eq!(open, [json!({"type":"text","text":text})], "{event}");
                }
                Some("thinking_start" | "thinking_delta") => {
                    assert_eq!(
                        open,
                        [json!({"type":"thinking","thinking":thinking,"summary":true})],
                        "{event}"
                    );
                }
                Some("toolcall_start" | "toolcall_delta") => {
                    assert!(matches!(open, [b] if b["type"] == "toolCall"), "{event}");
                }
                _ => assert!(open.is_empty(), "uncommitted content: {event}"),
            }
        }
        assert!(text.is_empty(), "missing text_end: {text}");
        assert!(thinking.is_empty(), "missing thinking_end: {thinking}");
        assert!(arguments.is_empty(), "missing toolcall_end: {arguments}");
        assert_eq!(message["content"], Value::Array(blocks));
        Ok(message)
    }
}

impl Fixture {
    fn finish(self) -> Vec<Value> {
        std::mem::take(&mut self.cloud.lock().unwrap().requests)
    }

    fn finish_session(self) -> Result<Vec<Value>> {
        let requests = self.finish();
        for pair in requests.windows(2) {
            for path in ["/sessionId", "/labels/cascade_id"] {
                let id = pair[0]
                    .pointer(path)
                    .and_then(Value::as_str)
                    .context("missing session identity")?;
                assert_eq!(
                    pair[1].pointer(path).and_then(Value::as_str),
                    Some(id),
                    "{path}"
                );
            }
        }
        for request in &requests {
            let contents = request["contents"].as_array().unwrap();
            for part in contents.iter().flat_map(|c| c["parts"].as_array().unwrap()) {
                if let Some(text) = part["text"].as_str() {
                    assert!(!text.contains("pi-native-agy:"), "synthetic ACP marker");
                    assert_ne!(text.trim(), "OK", "synthetic ACP receipt");
                }
            }
        }
        Ok(requests)
    }

    fn finish_pair(self) -> Result<Vec<Value>> {
        let requests = self.finish_session()?;
        assert_eq!(requests.len(), 2);
        let prefix = requests[0]["contents"].as_array().unwrap();
        let next = requests[1]["contents"].as_array().unwrap();
        assert!(next.starts_with(prefix), "lost ACP prefix");
        Ok(requests)
    }
}

fn prompt(request: &Value) -> Option<&str> {
    user_input(request["contents"].as_array()?.last()?)
}

fn user_inputs(request: &Value) -> Vec<&str> {
    request["contents"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(user_input)
        .collect()
}

fn user_input(entry: &Value) -> Option<&str> {
    let text = entry["parts"]
        .as_array()?
        .iter()
        .filter_map(|p| p["text"].as_str())
        .find(|s| s.starts_with("<USER_REQUEST>\n"))?;
    assert!(
        text.len() < 192_000,
        "oversize ACP prompt: {} bytes",
        text.len()
    );
    assert!(
        !text.contains("<truncated ") && !text.contains("output was truncated"),
        "agy truncated the prompt"
    );
    text.strip_prefix("<USER_REQUEST>\n")
        .and_then(|s| s.split_once("\n</USER_REQUEST>"))
        .map(|(input, _)| input)
}

#[tokio::test]
async fn discovered_models_opt_out_of_cross_fork_prompt_cache_sharing() -> Result<()> {
    let g = Fixture::start(|_| unreachable!("discovery must not generate")).await?;
    let (status, body) = g.models().await?;
    assert!(g.finish().is_empty(), "discovery triggered generation");
    assert_eq!(status, StatusCode::OK, "{body}");
    let rows = body["models"].as_array().context("missing model roster")?;
    assert!(rows.iter().any(|row| row["id"] == "gemini-4-neon"));
    for row in rows {
        assert_eq!(row["sharesPromptCacheAcrossForks"], false, "{row}");
        assert_eq!(row["supportsLiveHandoff"], true, "{row}");
        assert_eq!(row["sideTurnCache"], "never", "{row}");
        assert_eq!(row["handoffSession"], "live", "{row}");
        assert_eq!(row["omitMaxOutputTokens"], true, "{row}");
    }
    Ok(())
}

#[tokio::test]
async fn unsupported_controls_fail_before_generation_but_inert_options_pass() -> Result<()> {
    let g = Fixture::start(|_| text_response("Accepted.")).await?;
    let context = json!({"messages":[{"role":"user","content":"Read the gauge."}]});
    let mut inert = json!({});
    for (name, value) in [
        ("maxTokens", json!(64)),
        ("temperature", json!(0)),
        ("topP", json!(0.9)),
        ("topK", json!(10)),
        ("minP", json!(0.05)),
        ("repetitionPenalty", json!(1.2)),
        ("presencePenalty", json!(0.5)),
        ("frequencyPenalty", json!(0.25)),
        ("stopSequences", json!(["END"])),
    ] {
        let response = g.request(&context, json!({(name):value})).await?;
        let (status, body) = common::json_response(response).await?;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{name}");
        assert!(
            body["error"]["message"]
                .as_str()
                .is_some_and(|s| s.contains(name)),
            "{name}: {body}"
        );
        inert[name] = Value::Null;
    }
    assert!(g.cloud.lock().unwrap().requests.is_empty());
    inert["stopSequences"] = json!([]);
    let answer = g.turn_with_options(&context, "stop", inert).await?;
    assert_eq!(answer["content"][0]["text"], "Accepted.");
    assert_eq!(g.finish().len(), 1);
    Ok(())
}

#[tokio::test]
async fn generated_one_line_quota_warning_is_visible_text() -> Result<()> {
    const PROSE: &str = "\u{26a0}\u{fe0f} Storage quota reached. Archive older files.";
    let g = Fixture::start(|_| text_response(PROSE)).await?;
    let context = json!({"messages":[{"role":"user","content":"Write a storage warning."}]});
    let answer = g.turn(&context, "stop").await?;
    assert_eq!(answer["content"], json!([{"type":"text","text":PROSE}]));
    Ok(())
}

async fn upstream_error(reply: fn(usize) -> Response) -> Result<Value> {
    let g = Fixture::start(reply).await?;
    let context = json!({"messages":[{"role":"user","content":"Read the gauge."}]});
    let result = timeout(Duration::from_secs(20), g.turn(&context, "error")).await;
    let requests = g.finish();
    assert_eq!(prompt(&requests[0]), Some("Read the gauge."));
    result.context("timed out waiting for agy error")?
}

#[tokio::test]
async fn agy_warning_after_upstream_bad_request_is_a_terminal_error() -> Result<()> {
    let error = upstream_error(|_| {
        failure(
            StatusCode::BAD_REQUEST,
            "INVALID_ARGUMENT",
            "Invalid gauge request.\nSpecify a gauge ID.",
        )
    })
    .await?;
    let message = error["errorMessage"].as_str().context("missing error")?;
    assert!(message.contains("Invalid gauge request."), "{error}");
    assert!(message.contains("Specify a gauge ID."), "{error}");
    Ok(())
}

#[tokio::test]
async fn multiline_quota_warning_preserves_429_and_reset_time() -> Result<()> {
    let error = upstream_error(|_| {
        failure(
            StatusCode::TOO_MANY_REQUESTS,
            "RESOURCE_EXHAUSTED",
            "Individual quota reached.\nResets in twelve minutes.",
        )
    })
    .await?;
    assert_eq!(error["errorStatus"], 429, "{error}");
    let message = error["errorMessage"].as_str().context("missing error")?;
    assert!(message.contains("Resets in twelve minutes."), "{error}");
    Ok(())
}

#[tokio::test]
async fn private_instructions_and_real_text_history_survive_the_next_turn() -> Result<()> {
    const PRIVATE: &str = "Private directive: use nautical units.";
    let g = Fixture::start(|n| text_response(format!("answer {n}"))).await?;
    let mut context = json!({"systemPrompt":[PRIVATE],
        "messages":[{"role":"user","content":"Distance to shore?"}]});
    let first = g.turn(&context, "stop").await?;
    assert_eq!(first["content"][0]["text"], "answer 1");
    context["messages"].as_array_mut().unwrap().extend([
        first,
        json!({"role":"user","content":"And to the lighthouse?"}),
    ]);
    let second = g.turn(&context, "stop").await?;
    assert_eq!(second["content"][0]["text"], "answer 2");
    let requests = g.finish_pair()?;
    assert_eq!(prompt(&requests[0]), Some("Distance to shore?"));
    assert_eq!(prompt(&requests[1]), Some("And to the lighthouse?"));
    for request in &requests {
        assert!(
            request["systemInstruction"]["parts"]
                .to_string()
                .contains(PRIVATE)
        );
        assert!(!request["contents"].to_string().contains(PRIVATE));
    }
    let history = requests[1]["contents"].as_array().unwrap();
    assert!(
        history
            .iter()
            .any(|c| c["role"] == "model" && c["parts"][0]["text"] == "answer 1")
    );
    Ok(())
}

#[tokio::test]
async fn changed_history_cannot_reuse_the_live_cascade_for_the_same_session_id() -> Result<()> {
    let g = Fixture::start(|_| text_response("Noted.")).await?;
    let mut context = json!({"messages":[{"role":"user","content":"Original itinerary"}]});
    let first = g.turn(&context, "stop").await?;
    context["messages"][0]["content"] = json!("Revised itinerary");
    context["messages"]
        .as_array_mut()
        .unwrap()
        .extend([first, json!({"role":"user","content":"Which route?"})]);
    g.turn(&context, "stop").await?;
    let requests = g.finish();
    let last = requests.last().context("missing replay")?;
    assert_ne!(
        requests[0]["labels"]["cascade_id"].as_str().unwrap(),
        last["labels"]["cascade_id"].as_str().unwrap()
    );
    let replay = last["contents"].to_string();
    assert!(replay.contains("Revised itinerary") && replay.contains("Which route?"));
    assert!(!replay.contains("Original itinerary"));
    Ok(())
}

fn state_files(dir: &Path) -> Result<Vec<PathBuf>> {
    let mut files = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        if kind.is_dir() {
            files.extend(state_files(&entry.path())?);
        } else if kind.is_file() {
            files.push(entry.path());
        }
    }
    Ok(files)
}

// Every invocation starts with a new engine, HOME, and empty in-memory pool.
async fn persisted_turn(state: &Path, context: &Value, session: &str) -> Result<(Value, Value)> {
    let reply = format!("Reply to {session}");
    let g = Fixture::start_stateful(state, move |_| text_response(&reply)).await?;
    let options = json!({"sessionId":session,"promptCacheKey":"agent"});
    let answer = g.turn_with_options(context, "stop", options).await?;
    let mut requests = g.finish();
    assert_eq!(requests.len(), 1, "unexpected extra generation on restart");
    Ok((answer, requests.pop().unwrap()))
}

fn check_cold(first: &Value, next: &Value, expected: &[&str]) {
    let original = first["labels"]["cascade_id"].as_str().unwrap();
    let current = next["labels"]["cascade_id"].as_str().unwrap();
    assert_ne!(original, current, "reused a stale cascade");
    let replay = prompt(next).expect("missing cold history");
    for text in expected {
        assert!(replay.contains(text), "missing replay of {text}");
    }
}

#[tokio::test]
async fn durable_tip_survives_a_side_fork_but_not_a_corrected_tool_result() -> Result<()> {
    let state = tempfile::tempdir()?;
    let g = Fixture::start_stateful(state.path(), |n| match n {
        1 => lookup("call-a", "STOP"),
        _ => text_response("Found the entry."),
    })
    .await?;
    let mut context = with_lookup_result(&g, "Original record").await?;
    let first = g.turn(&context, "stop").await?;
    let oauth = g.oauth_token()?;
    let requests = g.finish_pair()?;
    let tip = &requests[1];
    for path in state_files(state.path())? {
        let data = fs::read(path)?;
        assert!(
            !data.windows(oauth.len()).any(|w| w == oauth.as_bytes()),
            "persisted the agy login"
        );
    }
    context["messages"]
        .as_array_mut()
        .unwrap()
        .extend([first, json!({"role":"user","content":"Which record?"})]);

    let (_, side) = persisted_turn(state.path(), &context, "agent:side:42").await?;
    let sandboxed = !std::env::var("PI_NATIVE_AGY_UNSAFE")
        .is_ok_and(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"));
    if sandboxed {
        // In sandboxed mode, the side fork clones the persisted tip into its own
        // isolated scratch without touching the parent's durable checkpoint.
        assert_eq!(side["labels"]["cascade_id"], tip["labels"]["cascade_id"]);
        assert_eq!(side["sessionId"], tip["sessionId"]);
        assert_eq!(user_inputs(&side), ["Look up xyz.", "Which record?"]);
        check_lookup_response(&side, "Original record");
    } else {
        check_cold(
            tip,
            &side,
            &["Original record", "Found the entry.", "Which record?"],
        );
    }

    let g = Fixture::start_stateful(state.path(), |n| match n {
        1 => finished("STOP", &[keyed_lookup("call-b", "abc")]),
        _ => text_response("Compared both records."),
    })
    .await?;
    let tool = g.turn(&context, "toolUse").await?;
    assert_eq!(billed(&tool), [20, 80, 10, 110]);
    answer_tool(
        &mut context,
        tool,
        "lookup",
        &json!({"key":"abc"}),
        "Second record",
    )?;
    let answer = g.turn(&context, "stop").await?;
    let requests = g.finish_session()?;
    assert_eq!(requests.len(), 2);
    let resumed = &requests[0];
    assert_eq!(resumed["labels"]["cascade_id"], tip["labels"]["cascade_id"]);
    // agy can append a system notice after the latest user entry on session/load.
    assert_eq!(user_inputs(resumed), ["Look up xyz.", "Which record?"]);
    check_lookup_response(resumed, "Original record");
    assert!(!resumed["contents"].to_string().contains("agent:side:42"));
    let result = batch_response(&requests[1], "call-b", "mcp_ide-tools_lookup");
    assert_eq!(result, &json!({"output":"Second record"}));
    assert_eq!(answer["content"][0]["text"], "Compared both records.");
    assert_eq!(billed(&answer), [200, 4800, 13, 5013]);

    context["messages"][2]["content"][0]["text"] = json!("Corrected record");
    context["messages"]
        .as_array_mut()
        .unwrap()
        .extend([answer, json!({"role":"user","content":"Check again."})]);
    let (_, changed) = persisted_turn(state.path(), &context, "agent").await?;
    check_cold(resumed, &changed, &["Corrected record", "Check again."]);
    assert!(!changed["contents"].to_string().contains("Original record"));
    Ok(())
}

async fn check_unusable_tip(invalidate: fn(&Path) -> std::io::Result<()>) -> Result<()> {
    let state = tempfile::tempdir()?;
    let mut context = json!({"messages":[{"role":"user","content":"Plan a trip."}]});
    let (answer, first) = persisted_turn(state.path(), &context, "agent").await?;
    context["messages"]
        .as_array_mut()
        .unwrap()
        .extend([answer, json!({"role":"user","content":"Which route?"})]);
    let files = state_files(state.path())?;
    assert!(!files.is_empty(), "no checkpoint to invalidate");
    for path in files {
        invalidate(&path)?;
    }
    let (_, next) = persisted_turn(state.path(), &context, "agent").await?;
    check_cold(
        &first,
        &next,
        &["Plan a trip.", "Reply to agent", "Which route?"],
    );
    Ok(())
}

#[tokio::test]
async fn corrupt_durable_tip_falls_back_to_full_replay() -> Result<()> {
    check_unusable_tip(|path| fs::write(path, b"corrupt")).await
}

#[tokio::test]
async fn expired_durable_tip_falls_back_to_full_replay() -> Result<()> {
    check_unusable_tip(|path| fs::File::open(path)?.set_modified(std::time::UNIX_EPOCH)).await
}

#[tokio::test]
async fn cold_replay_omits_only_applied_large_mutations_even_with_reused_ids() -> Result<()> {
    let written = "applied-write東京".repeat(12_000);
    let edited = "applied-edit大阪".repeat(400);
    let failed = "rejected-edit".repeat(500);
    let interrupted = "unfinished-write".repeat(400);
    let small = "keep-small".repeat(300);
    let call = |id: &str, name: &str, args: Value| json!({"type":"toolCall","id":id,"name":name,"arguments":args});
    let mut error = tool_result("e", "edit", "Patch rejected");
    error["isError"] = json!(true);
    // Results arrive out of order. Both IDs recur with the opposite outcome.
    let context = json!({"messages":[
        {"role":"user","content":"Update the project."},
        {"role":"assistant","stopReason":"toolUse","content":[
            {"type":"text","text":"First attempt."},
            call("w","write",json!({"path":"/repo/main.ts","content":written})),
            call("e","edit",json!({"path":"/repo/test.ts","input":failed}))
        ]},
        error,
        tool_result("w","write","Saved main.ts"),
        {"role":"assistant","stopReason":"toolUse","content":[
            call("w","write",json!({"path":"/repo/unfinished.ts","content":interrupted})),
            call("e","edit",json!({"path":"/repo/fixed.ts","input":edited})),
            call("s","write",json!({"path":"/repo/small.ts","content":small}))
        ]},
        tool_result("e","edit","Applied patch"),
        tool_result("s","write","Saved small.ts"),
        {"role":"user","content":"What remains?"}
    ]});
    let g = Fixture::start(|_| text_response("Reviewed.")).await?;
    g.turn(&context, "stop").await?;
    let requests = g.finish();
    assert_eq!(requests.len(), 1, "applied payload forced chunked replay");
    let replay = prompt(&requests[0]).context("missing history")?;
    for (payload, path) in [(&written, "/repo/main.ts"), (&edited, "/repo/fixed.ts")] {
        let line = replay
            .lines()
            .find(|line| line.contains(path))
            .with_context(|| format!("missing applied path {path}"))?;
        assert!(line.contains(&format!("{} bytes", payload.len())), "{path}");
        assert!(line.contains("already applied"), "{path}");
    }
    assert!(!replay.contains("applied-write") && !replay.contains("applied-edit"));
    assert!(replay.contains(&failed), "lost rejected edit arguments");
    assert!(replay.contains(&interrupted), "lost unanswered write");
    assert!(replay.contains(&small), "elided a sub-budget write");
    assert!(replay.contains("Patch rejected") && replay.contains("Applied patch"));
    Ok(())
}

fn lookup_context() -> Value {
    json!({
        "tools":[{"name":"lookup","description":"Find a key","parameters":{
            "type":"object","properties":{"key":{"type":"string"}},"required":["key"]
        }}],
        "messages":[{"role":"user","content":"Look up xyz."}]
    })
}

#[tokio::test]
async fn generated_warning_precedes_the_lookup_in_the_same_turn() -> Result<()> {
    let g = Fixture::start(|n| match n {
        1 => finished("STOP", &[json!({"text":WARNING}), lookup_part("call-a")]),
        _ => text_response("Lookup complete."),
    })
    .await?;
    let answer = g.turn(&lookup_context(), "toolUse").await?;
    let requests = g.finish();
    assert_eq!(requests.len(), 1, "ran ahead of omp");
    let content = &answer["content"];
    assert_eq!(
        content[0]["text"].as_str().map(str::trim_end),
        Some(WARNING)
    );
    assert_eq!(content[1]["type"], "toolCall");
    assert_eq!(content[1]["name"], "lookup");
    Ok(())
}

#[tokio::test]
async fn mcp_markup_defused_assistant_text_preserves_the_parked_lookup() -> Result<()> {
    const HEADER: &str = "The header is @@:open";
    let g = Fixture::start(|n| match n {
        1 => finished("STOP", &[json!({"text":HEADER}), lookup_part("call-a")]),
        _ => text_response("Lookup complete."),
    })
    .await?;
    let mut context = lookup_context();
    let mut message = g.turn(&context, "toolUse").await?;
    let text = message["content"][0]["text"]
        .as_str()
        .context("missing header")?;
    assert_eq!(text.trim_end(), HEADER);
    message["content"][0]["text"] = json!(text.replace("@@:", "@@\u{200b}:"));
    let call = &message["content"][1];
    assert_eq!(call["name"], "lookup");
    let id = call["id"].as_str().context("missing lookup id")?;
    let result = tool_result(id, "lookup", "header record");
    context["markupDefused"] = json!(true);
    context["messages"]
        .as_array_mut()
        .unwrap()
        .extend([message, result]);
    g.turn(&context, "stop").await?;
    let requests = g.finish_pair()?;
    check_lookup_response(&requests[1], "header record");
    Ok(())
}

async fn with_lookup_result(g: &Fixture, result: &str) -> Result<Value> {
    let mut context = lookup_context();
    answer_lookup(g, &mut context, result, 1).await?;
    Ok(context)
}

async fn answer_lookup(
    g: &Fixture,
    context: &mut Value,
    result: &str,
    generations: usize,
) -> Result<String> {
    let message = g.turn(context, "toolUse").await?;
    assert_eq!(
        g.cloud.lock().unwrap().requests.len(),
        generations,
        "ran ahead of omp"
    );
    answer_tool(context, message, "lookup", &json!({"key":"xyz"}), result)
}

fn answer_tool(
    context: &mut Value,
    message: Value,
    name: &str,
    args: &Value,
    result: &str,
) -> Result<String> {
    let id = message["content"][0]["id"]
        .as_str()
        .with_context(|| format!("expected {name} call first: {}", message["content"]))?
        .to_owned();
    assert!(!id.is_empty());
    assert_eq!(
        message["content"],
        json!([{
            "type":"toolCall","id":id,"name":name,"arguments":args
        }])
    );
    let reply = tool_result(&id, name, result);
    context["messages"]
        .as_array_mut()
        .unwrap()
        .extend([message, reply]);
    Ok(id)
}

fn tool_result(id: &str, name: &str, result: &str) -> Value {
    json!({"role":"toolResult","toolCallId":id,"toolName":name,"isError":false,
        "content":[{"type":"text","text":result}]})
}

fn parts(request: &Value) -> impl DoubleEndedIterator<Item = &Value> {
    request["contents"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|entry| entry["parts"].as_array().unwrap())
}

fn responses(request: &Value) -> impl DoubleEndedIterator<Item = &Value> {
    parts(request).filter_map(|part| part.get("functionResponse"))
}

fn check_lookup_response(request: &Value, expected: &str) {
    let response = responses(request)
        .next_back()
        .expect("missing lookup response");
    assert_eq!(response["id"], "call-a");
    assert_eq!(response["name"], "mcp_ide-tools_lookup");
    assert_eq!(response["response"], json!({"output":expected}));
}

fn billed(row: &Value) -> [u64; 4] {
    let usage = &row["usage"];
    assert_eq!(usage["cacheWrite"], 0, "{usage}");
    ["input", "cacheRead", "output", "totalTokens"].map(|field| {
        usage[field]
            .as_u64()
            .unwrap_or_else(|| panic!("missing {field}: {usage}"))
    })
}

#[tokio::test]
async fn mcp_lookup_waits_for_omp_and_resumes_the_same_generation_history() -> Result<()> {
    let g = Fixture::start(|n| match n {
        1 => lookup("call-a", "STOP"),
        _ => text_response("Lookup complete."),
    })
    .await?;
    let result = "xyz: 東京\nsecond line\nend of record";
    let context = with_lookup_result(&g, result).await?;
    let answer = g.turn(&context, "stop").await?;
    assert_eq!(answer["content"][0]["text"], "Lookup complete.");
    assert_eq!(billed(&context["messages"][1]), [20, 80, 10, 110]);
    assert_eq!(billed(&answer), [200, 4800, 13, 5013]);
    assert_eq!(answer["usage"]["contextTokens"], 5013);

    let requests = g.finish_pair()?;
    assert_eq!(prompt(&requests[0]), Some("Look up xyz."));
    assert!(client_declarations(&requests[0]).any(|d| d["name"] == "mcp_ide-tools_lookup"));
    check_lookup_response(&requests[1], result);
    Ok(())
}

fn check_fork_envelope(parent: &Value, fork: &Value) {
    // A sandboxed clone keeps the parent's cascade; the IDs of its requests never repeat.
    for label in ["trajectory_id", "request_id"] {
        let original = parent["labels"][label].as_str().unwrap();
        let branched = fork["labels"][label].as_str().unwrap();
        assert_ne!(original, branched, "reused parent {label}");
    }
    assert_eq!(fork["tools"], parent["tools"]);
    assert_eq!(fork["systemInstruction"], parent["systemInstruction"]);
}

// Compare sibling generations at the wire, excluding the parent's new question.
fn check_native_fork(parent: &Value, fork: &Value, answer: &str) {
    check_fork_envelope(parent, fork);
    let (question, prefix) = parent["contents"].as_array().unwrap().split_last().unwrap();
    assert!(user_input(question).is_some());
    assert!(
        prefix
            .iter()
            .any(|entry| entry["role"] == "model" && entry["parts"][0]["text"] == answer),
        "missing native answer: {answer}"
    );
    assert!(
        fork["contents"].as_array().unwrap().starts_with(prefix),
        "lost native history before the fork"
    );
}

fn check_no_side_leak(request: &Value, forbidden: &[&str]) {
    let contents = request["contents"].to_string();
    for stale in forbidden {
        assert!(!contents.contains(stale), "side leaked: {stale}");
    }
}

async fn completed_lookup(g: &Fixture, record: &str) -> Result<Value> {
    let mut context = with_lookup_result(g, record).await?;
    let answer = g.turn(&context, "stop").await?;
    context["messages"].as_array_mut().unwrap().push(answer);
    Ok(context)
}

fn follow_up(context: &Value, question: &str) -> Value {
    let mut next = context.clone();
    next["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role":"user","content":question}));
    next
}

#[tokio::test]
async fn mcp_btw_forks_native_history_and_keeps_follow_ups_off_main() -> Result<()> {
    const RECORD: &str = "xyz: shipment 173";
    const QUESTION: &str = "Which depot?";
    const SIDE: &str = "East depot.";
    const MORE: &str = "Which gate?";
    const NEXT: &str = "When does it arrive?";
    let g = start_with_sandbox(false, vec![], |n| match n {
        1 => lookup("call-a", "STOP"),
        2 => text_response("Shipment in transit."),
        3 => text_response(SIDE),
        4 => text_response("Gate seven."),
        _ => text_response("At noon."),
    })
    .await?;
    let main = completed_lookup(&g, RECORD).await?;
    let options = json!({"sessionId":"agent:side:conversation:btw:42"});
    let mut side = follow_up(&main, QUESTION);
    let answer = g.turn_with_options(&side, "stop", options.clone()).await?;
    side["messages"].as_array_mut().unwrap().push(answer);
    let more = g
        .turn_with_options(&follow_up(&side, MORE), "stop", options)
        .await?;
    assert_eq!(more["content"][0]["text"], "Gate seven.");
    let done = g.turn(&follow_up(&main, NEXT), "stop").await?;
    assert_eq!(done["content"][0]["text"], "At noon.");

    let requests = g.finish();
    assert_eq!(requests.len(), 5);
    let fork = &requests[2];
    let follow = resumed_after_wave(&requests[2..]);
    let resumed = resumed_after_wave(&requests[1..]);
    check_lookup_response(resumed, RECORD);
    check_native_fork(resumed, fork, "Shipment in transit.");
    assert_eq!(user_inputs(fork), ["Look up xyz.", QUESTION]);
    assert_eq!(user_inputs(follow), ["Look up xyz.", QUESTION, MORE]);
    assert!(follow["contents"].to_string().contains(SIDE));
    assert_eq!(user_inputs(resumed), ["Look up xyz.", NEXT]);
    check_no_side_leak(resumed, &[QUESTION, SIDE, MORE, "Gate seven."]);
    Ok(())
}

#[tokio::test]
async fn mcp_corrected_result_prevents_a_native_side_fork() -> Result<()> {
    let g = Fixture::start(|n| match n {
        1 => lookup("call-a", "STOP"),
        _ => text_response("Noted."),
    })
    .await?;
    let mut context = completed_lookup(&g, "Stale record").await?;
    context["messages"][2]["content"][0]["text"] = json!("Revised record");
    let options = json!({"sessionId":"agent:side:conversation:btw:42"});
    g.turn_with_options(&follow_up(&context, "Which record?"), "stop", options)
        .await?;
    let requests = g.finish();
    assert_eq!(requests.len(), 3);
    check_cold(
        &requests[1],
        &requests[2],
        &["Revised record", "Noted.", "Which record?"],
    );
    assert!(!requests[2]["contents"].to_string().contains("Stale record"));
    Ok(())
}

#[tokio::test]
async fn mcp_side_handoff_leaves_the_parked_lookup_for_main() -> Result<()> {
    const RECORD: &str = "xyz: shipment 173";
    const ACTUAL: &str = "abc: shipment 984";
    const TAIL: &str = "Draft a handoff for both shipments.";
    let g = Fixture::start(|n| match n {
        1 => lookup("call-a", "STOP"),
        2 => text_response("First lookup complete."),
        3 => finished("STOP", &[keyed_lookup("call-b", "abc")]),
        4 => text_response("Handoff ready."),
        5 => finished("STOP", &[keyed_lookup("denied", "side-only-key")]),
        _ => text_response("Second lookup complete."),
    })
    .await?;
    let mut main = follow_up(&completed_lookup(&g, RECORD).await?, "Look up abc.");
    let tool = g.turn(&main, "toolUse").await?;
    answer_tool(&mut main, tool, "lookup", &json!({"key":"abc"}), ACTUAL)?;
    let side = follow_up(&main, TAIL);
    let none = |id| json!({"sessionId":format!("agent:side:{id}"),"toolChoice":"none"});
    let handoff = g.turn_with_options(&side, "stop", none(1)).await?;
    assert_eq!(handoff["content"][0]["text"], "Handoff ready.");
    let error = g.turn_with_options(&side, "error", none(2)).await?;
    assert_eq!(error["content"], json!([]), "side dispatched a tool");
    let message = error["errorMessage"].as_str().context("missing error")?;
    assert!(message.contains("toolChoice=none"), "{message}");
    let done = g.turn(&main, "stop").await?;
    assert_eq!(done["content"][0]["text"], "Second lookup complete.");

    let requests = g.finish();
    assert_eq!(requests.len(), 6);
    let parked = &requests[2];
    check_lookup_response(parked, RECORD);
    for branch in &requests[3..5] {
        check_native_fork(parked, branch, "First lookup complete.");
        let contents = branch["contents"].to_string();
        for item in ["Look up xyz.", RECORD, "Look up abc.", ACTUAL, TAIL] {
            assert_eq!(contents.matches(item).count(), 1, "lost or repeated {item}");
        }
    }
    let resumed = resumed_after_wave(&requests[2..]);
    assert_eq!(responses(resumed).count(), 2);
    assert_eq!(
        batch_response(resumed, "call-b", "mcp_ide-tools_lookup"),
        &json!({"output":ACTUAL})
    );
    check_no_side_leak(resumed, &[TAIL, "Handoff ready.", "side-only-key"]);
    Ok(())
}

#[tokio::test]
async fn mcp_failed_warm_turn_retries_from_a_clean_native_fork() -> Result<()> {
    const RECORD: &str = "xyz: shipment 173";
    const NEXT: &str = "When does it arrive?";
    const ALT: &str = "Which depot has it instead?";
    const FAILED: &str = "Invalid delivery request.";
    // Part A: retrying the exact same prompt salvages the live worker without cold replay.
    let g = Fixture::start(|n| match n {
        1 => lookup("call-a", "STOP"),
        2 => text_response("In transit."),
        3 => failure(StatusCode::BAD_REQUEST, "INVALID_ARGUMENT", FAILED),
        _ => text_response("At noon."),
    })
    .await?;
    let retry = follow_up(&completed_lookup(&g, RECORD).await?, NEXT);
    let error = g.turn(&retry, "error").await?;
    assert!(error["errorMessage"].as_str().unwrap().contains(FAILED));
    let done = g.turn(&retry, "stop").await?;
    assert_eq!(done["content"], json!([{"type":"text","text":"At noon."}]));
    let requests = g.finish();
    assert_eq!(requests.len(), 4);
    let (failed, salvaged) = (&requests[2], &requests[3]);
    assert_eq!(
        failed["labels"]["cascade_id"],
        requests[0]["labels"]["cascade_id"]
    );
    assert_eq!(
        salvaged["labels"]["cascade_id"],
        failed["labels"]["cascade_id"]
    );
    assert_ne!(
        salvaged["labels"]["request_id"],
        failed["labels"]["request_id"]
    );
    check_lookup_response(failed, RECORD);
    assert_eq!(user_inputs(salvaged), ["Look up xyz.", NEXT, "Continue."]);
    assert!(!salvaged["contents"].to_string().contains(FAILED));

    // Part B: replacing the failed prompt drops the unanswered worker and forks its last clean tip.
    let g = Fixture::start(|n| match n {
        1 => lookup("call-a", "STOP"),
        2 => text_response("In transit."),
        3 => failure(StatusCode::BAD_REQUEST, "INVALID_ARGUMENT", FAILED),
        _ => text_response("East depot."),
    })
    .await?;
    let base = completed_lookup(&g, RECORD).await?;
    let error = g.turn(&follow_up(&base, NEXT), "error").await?;
    assert!(error["errorMessage"].as_str().unwrap().contains(FAILED));
    let done = g.turn(&follow_up(&base, ALT), "stop").await?;
    assert_eq!(
        done["content"],
        json!([{"type":"text","text":"East depot."}])
    );
    let requests = g.finish();
    assert_eq!(requests.len(), 4);
    let (failed, recovered) = (&requests[2], &requests[3]);
    assert_eq!(
        failed["labels"]["cascade_id"],
        requests[0]["labels"]["cascade_id"]
    );
    check_lookup_response(failed, RECORD);
    check_native_fork(failed, recovered, "In transit.");
    assert_eq!(user_inputs(recovered), ["Look up xyz.", ALT]);
    assert!(!recovered["contents"].to_string().contains(FAILED));
    assert!(!recovered["contents"].to_string().contains(NEXT));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn default_idle_ttl_keeps_a_ten_minute_pause_warm_but_expires_after_an_hour() -> Result<()> {
    // Keep real time running while the CLI and loopback fixture exchange requests.
    async fn idle(seconds: u64) {
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(seconds)).await;
        tokio::time::resume();
    }

    let g = Fixture::start(|n| text_response(format!("Reading {n}"))).await?;
    let mut context = json!({"messages":[{"role":"user","content":"Check the gauge."}]});
    let first = g.turn(&context, "stop").await?;
    context["messages"].as_array_mut().unwrap().push(first);
    idle(601).await;
    let mut next = follow_up(&context, "Check again.");
    let second = g.turn(&next, "stop").await?;
    next["messages"].as_array_mut().unwrap().push(second);
    idle(3601).await;
    g.turn(&follow_up(&next, "Any change?"), "stop").await?;

    let requests = g.finish();
    assert_eq!(requests.len(), 3);
    let warm = resumed_after_wave(&requests[..2]);
    assert_eq!(user_inputs(warm), ["Check the gauge.", "Check again."]);
    check_cold(
        warm,
        &requests[2],
        &[
            "Check the gauge.",
            "Reading 1",
            "Check again.",
            "Reading 2",
            "Any change?",
        ],
    );
    Ok(())
}

#[tokio::test]
async fn mcp_zero_idle_ttl_keeps_parked_calls_but_not_completed_history() -> Result<()> {
    let g = Fixture::start_configured(
        |n| match n {
            1 => lookup("call-a", "STOP"),
            _ => text_response("Found the entry."),
        },
        vec!["--idle-ttl-secs=0".into()],
    )
    .await?;
    let main = completed_lookup(&g, "Original record").await?;
    let next = follow_up(&main, "Which record?");
    g.turn_with_options(&next, "stop", json!({"sessionId":"agent:side:42"}))
        .await?;
    g.turn(&next, "stop").await?;
    let requests = g.finish();
    assert_eq!(requests.len(), 4);
    assert_eq!(
        requests[1]["labels"]["cascade_id"],
        requests[0]["labels"]["cascade_id"]
    );
    check_lookup_response(&requests[1], "Original record");
    for request in &requests[2..] {
        check_cold(
            &requests[1],
            request,
            &["Original record", "Found the entry.", "Which record?"],
        );
    }
    Ok(())
}

#[tokio::test]
async fn mcp_tool_choice_none_keeps_a_live_handoff_but_rejects_new_calls() -> Result<()> {
    const HANDOFF: &str = "Write a handoff using the completed lookup.";
    const FOLLOW_UP: &str = "Shorten that handoff.";
    const RECORD: &str = "xyz: shipment 173";
    let mut context = lookup_context();
    context["systemPrompt"] = json!(["Report shipment details."]);
    let none = json!({"toolChoice":"none"});

    // A fresh worker must still start without the client's tool menu.
    let cold = Fixture::start(|_| text_response("No shipment data.")).await?;
    cold.turn_with_options(&context, "stop", none.clone())
        .await?;
    let requests = cold.finish();
    assert!(requests[0]["tools"].is_null() || client_declarations(&requests[0]).next().is_none());

    let g = Fixture::start(|n| match n {
        1 => lookup("call-a", "STOP"),
        2 => text_response("Lookup complete."),
        3 => text_response("Hand off shipment 173."),
        4 => finished("STOP", &[keyed_lookup("call-b", "blocked")]),
        _ => text_response("Unexpected continuation."),
    })
    .await?;
    answer_lookup(&g, &mut context, RECORD, 1).await?;
    let done = g.turn(&context, "stop").await?;
    context["messages"]
        .as_array_mut()
        .unwrap()
        .extend([done, json!({"role":"user","content":HANDOFF})]);
    let handoff = g.turn_with_options(&context, "stop", none.clone()).await?;
    assert_eq!(
        handoff["content"],
        json!([{"type":"text","text":"Hand off shipment 173."}])
    );
    context["messages"]
        .as_array_mut()
        .unwrap()
        .extend([handoff, json!({"role":"user","content":FOLLOW_UP})]);
    let error = g.turn_with_options(&context, "error", none).await?;
    assert_eq!(error["content"], json!([]), "disabled tool reached omp");

    let requests = g.finish_session()?;
    for (request, question) in [(&requests[2], HANDOFF), (&requests[3], FOLLOW_UP)] {
        check_lookup_response(request, RECORD);
        let input = prompt(request).context("missing handoff prompt")?;
        assert!(input.contains(question));
        for previous in ["Look up xyz.", RECORD, "Lookup complete."] {
            assert!(!input.contains(previous), "replayed {previous}");
        }
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum Handoff {
    Failed,
    Cancelled,
    Omitted,
}

fn hold_continuation(continued: &mpsc::Sender<oneshot::Sender<Bytes>>) -> Response {
    let (hold, body) = oneshot::channel();
    continued.try_send(hold).unwrap();
    (
        [(CONTENT_TYPE, "text/event-stream")],
        Body::from_stream(futures_util::stream::once(body)),
    )
        .into_response()
}

async fn abort_continuation(
    response: Response,
    mut continuation: mpsc::Receiver<oneshot::Sender<Bytes>>,
) -> Result<()> {
    // A continuation proves agy consumed the partial draft before the client abort.
    assert_eq!(response.status(), StatusCode::OK);
    let mut hold = timeout(Duration::from_secs(20), continuation.recv())
        .await
        .context("agy never continued the partial draft")?
        .context("missing continuation stream")?;
    assert!(!hold.is_closed(), "continuation ended before client abort");
    drop(response.into_body());
    timeout(Duration::from_secs(10), hold.closed())
        .await
        .context("client abort did not close the upstream stream")?;
    Ok(())
}

#[tokio::test]
async fn mcp_cancelled_after_lookup_forks_with_the_retained_call_and_result() -> Result<()> {
    const RECORD: &str = "xyz: shipment 173";
    const DRAFT: &str = "Uncommitted dispatch instructions";
    const NEXT: &str = "Which depot received it?";
    let (continued, continuation) = mpsc::channel(1);
    let g = Fixture::start(move |n| match n {
        1 => lookup("call-a", "STOP"),
        2 => finished("CONTINUATION", &[json!({"text":DRAFT})]),
        3 => hold_continuation(&continued),
        _ => text_response("East depot."),
    })
    .await?;
    let retained = with_lookup_result(&g, RECORD).await?;
    abort_continuation(g.request(&retained, json!({})).await?, continuation).await?;
    let done = g.turn(&follow_up(&retained, NEXT), "stop").await?;
    assert_eq!(
        done["content"],
        json!([{"type":"text","text":"East depot."}])
    );

    let requests = g.finish();
    assert_eq!(requests.len(), 4);
    let (aborted, recovered) = (&requests[1], &requests[3]);
    check_lookup_response(aborted, RECORD);
    assert_eq!(requests[2]["continuationToken"], "next");
    assert_ne!(
        recovered["labels"]["request_id"],
        aborted["labels"]["request_id"]
    );
    assert_eq!(recovered["tools"], aborted["tools"]);
    assert_eq!(recovered["systemInstruction"], aborted["systemInstruction"]);
    let history = aborted["contents"].as_array().unwrap();
    let call = history
        .iter()
        .position(|entry| {
            entry["parts"]
                .as_array()
                .unwrap()
                .iter()
                .any(|p| p["functionCall"]["id"] == "call-a")
        })
        .context("missing native lookup call")?;
    assert!(
        recovered["contents"]
            .as_array()
            .unwrap()
            .starts_with(&history[..=call])
    );
    let contents = recovered["contents"].to_string();
    assert!(!contents.contains(DRAFT), "leaked cancelled answer");
    for item in ["Look up xyz.", RECORD, NEXT] {
        assert_eq!(contents.matches(item).count(), 1, "lost or repeated {item}");
    }
    Ok(())
}

async fn check_handoff_recovery(outcome: Handoff) -> Result<()> {
    const RECORD: &str = "xyz: shipment 173";
    const ANSWER: &str = "The first shipment is in transit.";
    const HANDOFF: &str = "Draft a handoff for the dispatcher.";
    const DRAFT: &str = "Dispatcher draft: reroute shipment 173";
    const BLOCKED: &str = "dispatch-only-key";
    const NEXT: &str = "Look up abc.";
    const SECOND: &str = "abc: shipment 984";

    let (continued, continuation) = mpsc::channel(1);
    let recovery = match outcome {
        Handoff::Cancelled => 5,
        Handoff::Failed | Handoff::Omitted => 4,
    };
    let g = Fixture::start(move |n| match (n, outcome) {
        (1, _) => lookup("call-a", "STOP"),
        (2, _) => text_response(ANSWER),
        (3, Handoff::Failed) => finished(
            "STOP",
            &[json!({"text":DRAFT}), keyed_lookup("denied", BLOCKED)],
        ),
        (3, Handoff::Omitted) => text_response(DRAFT),
        (3, Handoff::Cancelled) => finished("CONTINUATION", &[json!({"text":DRAFT})]),
        (4, Handoff::Cancelled) => hold_continuation(&continued),
        (i, _) if i == recovery => finished("STOP", &[keyed_lookup("call-b", "abc")]),
        _ => text_response("Second lookup complete."),
    })
    .await?;

    let mut original = lookup_context();
    let first_id = answer_lookup(&g, &mut original, RECORD, 1).await?;
    let answer = g.turn(&original, "stop").await?;
    assert_eq!(answer["content"][0]["text"], ANSWER);
    original["messages"].as_array_mut().unwrap().push(answer);
    let mut draft = original.clone();
    draft["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role":"user","content":HANDOFF}));
    let none = json!({"toolChoice":"none"});
    match outcome {
        Handoff::Failed => {
            let error = g.turn_with_options(&draft, "error", none).await?;
            assert_eq!(error["content"], json!([]), "disabled tool reached omp");
            let message = error["errorMessage"].as_str().context("missing error")?;
            assert!(message.contains("toolChoice=none"), "{message}");
        }
        Handoff::Cancelled => {
            abort_continuation(g.request(&draft, none).await?, continuation).await?;
        }
        Handoff::Omitted => {
            let done = g.turn_with_options(&draft, "stop", none).await?;
            assert_eq!(done["content"], json!([{"type":"text","text":DRAFT}]));
        }
    }

    // Same session and tool menu, but omp kept neither half of the handoff.
    original["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role":"user","content":NEXT}));
    let tool = g.turn(&original, "toolUse").await?;
    answer_tool(&mut original, tool, "lookup", &json!({"key":"abc"}), SECOND)?;
    let done = g.turn(&original, "stop").await?;
    assert_eq!(done["content"][0]["text"], "Second lookup complete.");

    let requests = g.finish();
    assert_eq!(requests.len(), recovery + 1);
    let cascade = requests[0]["labels"]["cascade_id"].as_str().unwrap();
    for request in &requests[1..recovery - 1] {
        assert_eq!(request["labels"]["cascade_id"], cascade);
    }
    let warm = &requests[2];
    check_lookup_response(warm, RECORD);
    let input = prompt(warm).context("missing handoff prompt")?;
    assert!(input.contains(HANDOFF));
    assert!(!input.contains(ANSWER), "replayed history for live handoff");
    if matches!(outcome, Handoff::Cancelled) {
        assert_eq!(requests[3]["continuationToken"], "next");
    }

    let replay = &requests[recovery - 1];
    let resumed = &requests[recovery];
    match outcome {
        Handoff::Omitted => check_cold(
            warm,
            replay,
            &["Look up xyz.", &first_id, RECORD, ANSWER, NEXT],
        ),
        Handoff::Failed | Handoff::Cancelled => {
            check_native_fork(warm, replay, ANSWER);
            check_lookup_response(replay, RECORD);
            assert_eq!(user_inputs(replay), ["Look up xyz.", NEXT]);
        }
    }
    assert!(client_declarations(replay).any(|d| d["name"] == "mcp_ide-tools_lookup"));
    assert_eq!(
        resumed["labels"]["cascade_id"],
        replay["labels"]["cascade_id"]
    );
    for request in [replay, resumed] {
        let contents = request["contents"].to_string();
        for stale in [HANDOFF, DRAFT, BLOCKED, "Respond with text only."] {
            assert!(!contents.contains(stale), "leaked handoff: {stale}");
        }
    }
    let result = batch_response(resumed, "call-b", "mcp_ide-tools_lookup");
    assert_eq!(result, &json!({"output":SECOND}));
    Ok(())
}

#[tokio::test]
async fn mcp_failed_live_handoff_replays_original_context_with_tools() -> Result<()> {
    check_handoff_recovery(Handoff::Failed).await
}

#[tokio::test]
async fn mcp_cancelled_live_handoff_replays_original_context_with_tools() -> Result<()> {
    check_handoff_recovery(Handoff::Cancelled).await
}

#[tokio::test]
async fn mcp_omitted_live_handoff_replays_original_context_with_tools() -> Result<()> {
    check_handoff_recovery(Handoff::Omitted).await
}

#[tokio::test]
async fn mcp_parked_worker_handoff_reuses_live_cascade_and_blocks_tools() -> Result<()> {
    const RECORD: &str = "xyz: shipment 173";
    const HANDOFF: &str = "Write a handoff using the completed lookup.";
    const FOLLOW_UP: &str = "Shorten that handoff.";
    let none = json!({"toolChoice":"none"});

    // Part A: parked worker answers pending MCP call, steers handoff + text-only
    // suffix on the same cascade, and rejects tool attempts on follow-up.
    let g = Fixture::start(|n| match n {
        1 => lookup("call-a", "STOP"),
        2 => text_response("Parked handoff for shipment 173."),
        3 => finished("STOP", &[keyed_lookup("call-b", "blocked")]),
        _ => text_response("Unexpected."),
    })
    .await?;
    let mut context = with_lookup_result(&g, RECORD).await?;
    context["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role":"user","content":HANDOFF}));
    let handoff = g.turn_with_options(&context, "stop", none.clone()).await?;
    assert_eq!(
        handoff["content"],
        json!([{"type":"text","text":"Parked handoff for shipment 173."}])
    );
    context["messages"]
        .as_array_mut()
        .unwrap()
        .extend([handoff, json!({"role":"user","content":FOLLOW_UP})]);
    let error = g.turn_with_options(&context, "error", none.clone()).await?;
    assert_eq!(error["content"], json!([]), "disabled tool reached omp");
    assert!(
        error["errorMessage"]
            .as_str()
            .is_some_and(|m| m.contains("toolChoice=none")),
        "{error}"
    );
    let requests = g.finish_session()?;
    assert_eq!(requests.len(), 3);
    for (i, req) in requests.iter().enumerate() {
        assert!(
            client_declarations(req).any(|d| d["name"] == "mcp_ide-tools_lookup"),
            "req {i} dropped full tool menu"
        );
    }
    assert_eq!(
        batch_response(&requests[1], "call-a", "mcp_ide-tools_lookup"),
        &json!({"output":RECORD})
    );
    let parked_inputs = user_inputs(&requests[1]);
    assert_eq!(parked_inputs.len(), 2);
    assert_eq!(parked_inputs[0], "Look up xyz.");
    assert!(parked_inputs[1].contains(HANDOFF));
    assert!(parked_inputs[1].contains("Respond with text only. Do not call any tools."));
    assert!(
        !parked_inputs[1].contains(RECORD),
        "replayed tool result in steered handoff"
    );
    assert!(
        !parked_inputs[1].contains("Look up xyz."),
        "replayed history in steered handoff"
    );
    let follow_prompt = prompt(&requests[2]).context("missing follow-up prompt")?;
    assert!(follow_prompt.contains(FOLLOW_UP));
    assert!(follow_prompt.contains("Respond with text only."));

    // Part B: tool attempt during a parked-worker handoff is rejected before
    // publishing to omp, and omitting the failed handoff recovers cleanly with tools.
    let g = Fixture::start(|n| match n {
        1 => lookup("call-a", "STOP"),
        2 => finished("STOP", &[keyed_lookup("denied", "secret-key")]),
        3 => finished("STOP", &[keyed_lookup("call-b", "abc")]),
        _ => text_response("Recovered cleanly."),
    })
    .await?;
    let mut original = with_lookup_result(&g, RECORD).await?;
    let mut draft = original.clone();
    draft["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role":"user","content":HANDOFF}));
    let rejected = g.turn_with_options(&draft, "error", none.clone()).await?;
    assert_eq!(rejected["content"], json!([]), "disabled tool reached omp");
    assert!(
        rejected["errorMessage"]
            .as_str()
            .is_some_and(|m| m.contains("toolChoice=none")),
        "{rejected}"
    );
    original["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role":"user","content":"Continue with abc."}));
    let tool = g.turn(&original, "toolUse").await?;
    answer_tool(
        &mut original,
        tool,
        "lookup",
        &json!({"key":"abc"}),
        "abc: shipment 984",
    )?;
    let done = g.turn(&original, "stop").await?;
    assert_eq!(done["content"][0]["text"], "Recovered cleanly.");
    let requests = g.finish();
    assert_eq!(requests.len(), 4);
    assert_eq!(
        requests[1]["labels"]["cascade_id"],
        requests[0]["labels"]["cascade_id"]
    );
    check_fork_envelope(&requests[1], &requests[2]);
    let history = requests[1]["contents"].as_array().unwrap();
    let call = history
        .iter()
        .position(|entry| {
            entry["parts"]
                .as_array()
                .unwrap()
                .iter()
                .any(|p| p["functionCall"]["id"] == "call-a")
        })
        .context("missing native lookup call")?;
    assert!(
        requests[2]["contents"]
            .as_array()
            .unwrap()
            .starts_with(&history[..=call])
    );
    let recovered_contents = requests[2]["contents"].to_string();
    for item in ["Look up xyz.", RECORD, "Continue with abc."] {
        assert_eq!(
            recovered_contents.matches(item).count(),
            1,
            "lost or repeated {item}"
        );
    }
    assert_eq!(
        requests[3]["labels"]["cascade_id"],
        requests[2]["labels"]["cascade_id"]
    );
    assert!(client_declarations(&requests[2]).any(|d| d["name"] == "mcp_ide-tools_lookup"));
    for req in [&requests[2], &requests[3]] {
        let contents = req["contents"].to_string();
        for stale in [HANDOFF, "secret-key", "Respond with text only."] {
            assert!(!contents.contains(stale), "leaked failed handoff: {stale}");
        }
    }

    // Part C: mismatched pending tool call ID must NOT reuse the parked worker.
    let g = Fixture::start(|n| match n {
        1 => lookup("call-a", "STOP"),
        _ => text_response("Cold mismatched handoff."),
    })
    .await?;
    let mut mismatched = with_lookup_result(&g, RECORD).await?;
    mismatched["messages"][1]["content"][0]["id"] = json!("wrong-call-id");
    mismatched["messages"][2]["toolCallId"] = json!("wrong-call-id");
    mismatched["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role":"user","content":HANDOFF}));
    let cold = g
        .turn_with_options(&mismatched, "stop", none.clone())
        .await?;
    assert_eq!(cold["content"][0]["text"], "Cold mismatched handoff.");
    let requests = g.finish();
    assert_eq!(requests.len(), 2);
    check_cold(
        &requests[0],
        &requests[1],
        &["Look up xyz.", RECORD, HANDOFF],
    );
    assert!(
        requests[1]["tools"].is_null() || client_declarations(&requests[1]).next().is_none(),
        "mismatched cold handoff unexpectedly carried client tools"
    );

    // Part D: toolChoice=none directly after a parked tool result (no trailing
    // user prompt) still steers the text-only suffix on the same cascade.
    let g = Fixture::start(|n| match n {
        1 => lookup("call-a", "STOP"),
        _ => text_response("Text-only answer after tool result."),
    })
    .await?;
    let bare = with_lookup_result(&g, RECORD).await?;
    let answer = g.turn_with_options(&bare, "stop", none).await?;
    assert_eq!(
        answer["content"][0]["text"],
        "Text-only answer after tool result."
    );
    let requests = g.finish_session()?;
    assert_eq!(requests.len(), 2);
    assert_eq!(
        batch_response(&requests[1], "call-a", "mcp_ide-tools_lookup"),
        &json!({"output":RECORD})
    );
    let inputs = user_inputs(&requests[1]);
    assert_eq!(
        inputs,
        [
            "Look up xyz.",
            "Respond with text only. Do not call any tools."
        ]
    );
    Ok(())
}

#[tokio::test]
async fn mcp_parked_multi_call_batch_handoff_declines_parked_worker_with_siblings() -> Result<()> {
    const RECORD_ONE: &str = "one: first batch item";
    const RECORD_TWO: &str = "two: second batch item";
    const HANDOFF: &str = "Write a handoff summary after the first sibling.";
    let none = json!({"toolChoice":"none"});

    let g = Fixture::start(|n| match n {
        1 => finished(
            "STOP",
            &[keyed_lookup("call-1", "one"), keyed_lookup("call-2", "two")],
        ),
        2 => text_response("Fallback handoff summary."),
        _ => text_response("Completed both siblings."),
    })
    .await?;

    let mut ctx = lookup_context();
    let first_tool = g.turn(&ctx, "toolUse").await?;
    answer_tool(
        &mut ctx,
        first_tool,
        "lookup",
        &json!({"key": "one"}),
        RECORD_ONE,
    )?;

    // Mid-batch toolChoice=none handoff must NOT take the parked multi-call
    // worker (whose sibling call-2 would trip text_only rejection).
    let mut handoff_ctx = ctx.clone();
    handoff_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role":"user","content":HANDOFF}));
    let handoff = g.turn_with_options(&handoff_ctx, "stop", none).await?;
    assert_eq!(handoff["content"][0]["text"], "Fallback handoff summary.");

    // The original parked worker must remain intact so normal continuation
    // still publishes sibling call-2 and finishes on the original cascade.
    let second_tool = g.turn(&ctx, "toolUse").await?;
    answer_tool(
        &mut ctx,
        second_tool,
        "lookup",
        &json!({"key": "two"}),
        RECORD_TWO,
    )?;
    let done = g.turn(&ctx, "stop").await?;
    assert_eq!(done["content"][0]["text"], "Completed both siblings.");

    let requests = g.finish();
    assert_eq!(requests.len(), 3);
    check_cold(
        &requests[0],
        &requests[1],
        &["Look up xyz.", RECORD_ONE, HANDOFF],
    );
    assert_eq!(
        requests[2]["labels"]["cascade_id"], requests[0]["labels"]["cascade_id"],
        "original parked multi-call worker must resume on its original cascade"
    );
    Ok(())
}

#[tokio::test]
async fn mcp_evicted_full_key_handoff_restores_checkpoint_without_clobbering() -> Result<()> {
    const RECORD: &str = "xyz: shipment 173";
    const ANSWER: &str = "Lookup complete.";
    const HANDOFF: &str = "Write an evicted handoff summary.";
    const DRAFT: &str = "Evicted handoff draft for shipment 173.";
    const NEXT: &str = "Look up abc.";
    let none = json!({"toolChoice":"none"});
    let state = tempfile::tempdir()?;

    // Engine 1 completes Turn 1 with full tools, persists checkpoint T1,
    // and exits (simulating idle eviction / process restart).
    let first_engine = Fixture::start_stateful(state.path(), |n| match n {
        1 => lookup("call-a", "STOP"),
        _ => text_response(ANSWER),
    })
    .await?;
    let mut original = with_lookup_result(&first_engine, RECORD).await?;
    let done = first_engine.turn(&original, "stop").await?;
    assert_eq!(done["content"][0]["text"], ANSWER);
    original["messages"].as_array_mut().unwrap().push(done);
    let first_reqs = first_engine.finish_pair()?;
    let tip_cascade = first_reqs[0]["labels"]["cascade_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let tip_session = first_reqs[0]["sessionId"].as_str().unwrap().to_owned();

    // Engine 2 (empty in-memory pool) runs a same-session toolChoice=none
    // handoff, then receives a subsequent tool turn omitting the handoff.
    let second_engine = Fixture::start_stateful(state.path(), |n| match n {
        1 => text_response(DRAFT),
        2 => finished("STOP", &[keyed_lookup("call-b", "abc")]),
        _ => text_response("Second lookup after omitted handoff."),
    })
    .await?;
    let mut handoff_ctx = original.clone();
    handoff_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role":"user","content":HANDOFF}));
    let handoff = second_engine
        .turn_with_options(&handoff_ctx, "stop", none.clone())
        .await?;
    assert_eq!(handoff["content"][0]["text"], DRAFT);

    // omp omits the handoff and continues original history with tools.
    // The durable full_key checkpoint T1 must still be intact and unlocked.
    let mut resumed_ctx = original.clone();
    resumed_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role":"user","content":NEXT}));
    let tool = second_engine.turn(&resumed_ctx, "toolUse").await?;
    answer_tool(
        &mut resumed_ctx,
        tool,
        "lookup",
        &json!({"key":"abc"}),
        "abc: shipment 984",
    )?;
    let final_ans = second_engine.turn(&resumed_ctx, "stop").await?;
    assert_eq!(
        final_ans["content"][0]["text"],
        "Second lookup after omitted handoff."
    );
    let second_reqs = second_engine.finish();
    assert_eq!(second_reqs.len(), 3);

    // Handoff restored full_key checkpoint on same cascade_id & tool menu.
    let handoff_req = &second_reqs[0];
    assert_eq!(
        handoff_req["labels"]["cascade_id"], tip_cascade,
        "evicted handoff lost cascade_id"
    );
    assert_eq!(handoff_req["sessionId"], tip_session);
    assert!(
        client_declarations(handoff_req).any(|d| d["name"] == "mcp_ide-tools_lookup"),
        "evicted handoff dropped full tool menu"
    );
    check_lookup_response(handoff_req, RECORD);
    let handoff_inputs = user_inputs(handoff_req);
    assert_eq!(handoff_inputs.len(), 2);
    assert_eq!(handoff_inputs[0], "Look up xyz.");
    assert!(handoff_inputs[1].contains(HANDOFF));
    assert!(handoff_inputs[1].contains("Respond with text only. Do not call any tools."));
    assert!(!handoff_inputs[1].contains(ANSWER), "replayed history");

    // Omitted handoff did not clobber T1: resumed Turn 2 loaded T1 cleanly
    // on the same cascade_id with zero handoff leakage.
    let resumed_req = &second_reqs[1];
    assert_eq!(
        resumed_req["labels"]["cascade_id"], tip_cascade,
        "omitted handoff clobbered durable checkpoint"
    );
    assert_eq!(resumed_req["sessionId"], tip_session);
    assert_eq!(user_inputs(resumed_req), ["Look up xyz.", NEXT]);
    for req in [&second_reqs[1], &second_reqs[2]] {
        let contents = req["contents"].to_string();
        for stale in [HANDOFF, DRAFT, "Respond with text only."] {
            assert!(!contents.contains(stale), "leaked {stale}");
        }
    }

    // Engine 3: a mismatched history (edited tool result) must NOT restore T1.
    let third_engine =
        Fixture::start_stateful(state.path(), |_| text_response("Mismatched cold handoff."))
            .await?;
    let mut tampered = original;
    tampered["messages"][2]["content"][0]["text"] = json!("Tampered record");
    tampered["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role":"user","content":HANDOFF}));
    let mismatch = third_engine
        .turn_with_options(&tampered, "stop", none)
        .await?;
    assert_eq!(mismatch["content"][0]["text"], "Mismatched cold handoff.");
    let third_reqs = third_engine.finish();
    assert_eq!(third_reqs.len(), 1);
    check_cold(
        &first_reqs[1],
        &third_reqs[0],
        &["Tampered record", ANSWER, HANDOFF],
    );
    assert!(
        third_reqs[0]["tools"].is_null() || client_declarations(&third_reqs[0]).next().is_none(),
        "mismatched handoff unexpectedly loaded full tools"
    );
    Ok(())
}

#[tokio::test]
async fn mcp_marked_elision_preserves_history_but_a_corrected_result_replays() -> Result<()> {
    const DRAFT: &str = "record: draft";
    const SETTLED: &str = "record: settled";
    let g = Fixture::start(|n| match n {
        1 => lookup("call-a", "STOP"),
        _ => text_response("Noted."),
    })
    .await?;
    let mut context = with_lookup_result(&g, DRAFT).await?;
    let mut answer = g.turn(&context, "stop").await?;
    let original = context["messages"][2].clone();
    let edits = [
        (
            Some(("prunedAt", json!(1_780_000_000_000_u64))),
            "[output pruned]",
            "After pruning?",
        ),
        (None, DRAFT, "After restoring the original?"),
        (
            Some(("compactedAt", json!(1_780_000_000_000_u64))),
            "record: [… omitted …]",
            "After compaction?",
        ),
        (
            Some(("collapsedStub", json!(true))),
            "lookup: collapsed",
            "After collapse?",
        ),
        (None, SETTLED, "After correcting the record?"),
    ];
    for (marker, text, question) in &edits {
        // Replace only the result body and optional marker, retaining the same call ID.
        let mut result = original.clone();
        result["content"][0]["text"] = json!(text);
        if let Some((key, value)) = marker {
            result[key] = value.clone();
        }
        let messages = context["messages"].as_array_mut().unwrap();
        messages[2] = result;
        messages.extend([answer, json!({"role":"user","content":question})]);
        answer = g.turn(&context, "stop").await?;
    }
    let requests = g.finish();
    assert_eq!(requests.len(), edits.len() + 2);
    let cascade = requests[0]["labels"]["cascade_id"].as_str().unwrap();
    assert_eq!(requests[1]["labels"]["cascade_id"], cascade);
    check_lookup_response(&requests[1], DRAFT);
    for (request, (_, text, question)) in requests[2..].iter().zip(&edits) {
        let id = request["labels"]["cascade_id"].as_str().unwrap();
        if *text == SETTLED {
            assert_ne!(id, cascade, "kept stale tool output after correction");
            let replay = request["contents"].to_string();
            assert!(replay.contains(SETTLED) && replay.contains(question));
            assert!(!replay.contains(DRAFT), "stale result in corrected history");
        } else {
            assert_eq!(id, cascade, "{question}");
            assert_eq!(prompt(request), Some(*question));
            check_lookup_response(request, DRAFT);
        }
    }
    Ok(())
}

#[tokio::test]
async fn mcp_image_budget_omission_preserves_cascade_but_edits_replay() -> Result<()> {
    // Valid 1x1 PNGs with distinct payloads.
    const PNG_USER: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGP4z8DwHwAFAAH/iZk9HQAAAABJRU5ErkJggg==";
    const PNG_A: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGNgYGAAAAAEAAH2FzhVAAAAAElFTkSuQmCC";
    const PNG_B: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4//8/AAX+Av4N70a4AAAAAElFTkSuQmCC";
    let img = |data: &str| json!({"type":"image","mimeType":"image/png","data":data});

    let g = Fixture::start(|n| match n {
        1 => lookup("call-a", "STOP"),
        _ => text_response("Noted."),
    })
    .await?;
    let mut context = lookup_context();
    context["messages"] = json!([{
        "role": "user",
        "content": [
            {"type": "text", "text": "Look up xyz."},
            img(PNG_USER)
        ]
    }]);
    let tool_msg = g.turn(&context, "toolUse").await?;
    let id = tool_msg["content"][0]["id"]
        .as_str()
        .context("missing lookup id")?
        .to_owned();
    let result = json!({
        "role": "toolResult",
        "toolCallId": id,
        "toolName": "lookup",
        "isError": false,
        "content": [
            {"type": "text", "text": "screenshot record"},
            img(PNG_A),
            img(PNG_B)
        ]
    });
    context["messages"]
        .as_array_mut()
        .unwrap()
        .extend([tool_msg, result]);
    let answer1 = g.turn(&context, "stop").await?;

    // Turn 2: omit 1 of the 2 toolResult images.
    context["messages"][2]["content"] = json!([
        {"type": "text", "text": "screenshot record"},
        img(PNG_B),
        {"type": "text", "text": "[1 image omitted: provider image limit]"}
    ]);
    context["messages"].as_array_mut().unwrap().extend([
        answer1,
        json!({"role":"user","content":"After omitting one?"}),
    ]);
    let answer2 = g.turn(&context, "stop").await?;

    // Turn 3: omit both toolResult images AND the user message's image.
    context["messages"][0]["content"] = json!([
        {"type": "text", "text": "Look up xyz."},
        {"type": "text", "text": "[1 image omitted: provider image limit]"}
    ]);
    context["messages"][2]["content"] = json!([
        {"type": "text", "text": "screenshot record"},
        {"type": "text", "text": "[2 images omitted: provider image limit]"}
    ]);
    context["messages"].as_array_mut().unwrap().extend([
        answer2,
        json!({"role":"user","content":"After omitting all?"}),
    ]);
    let answer3 = g.turn(&context, "stop").await?;

    // Turn 4: alter the tool result's text while keeping the omission marker -> must cold replay.
    context["messages"][2]["content"] = json!([
        {"type": "text", "text": "edited record"},
        {"type": "text", "text": "[2 images omitted: provider image limit]"}
    ]);
    context["messages"].as_array_mut().unwrap().extend([
        answer3,
        json!({"role":"user","content":"After editing text?"}),
    ]);
    g.turn(&context, "stop").await?;

    let requests = g.finish();
    assert_eq!(requests.len(), 5);
    let cascade = requests[0]["labels"]["cascade_id"].as_str().unwrap();
    assert_eq!(requests[1]["labels"]["cascade_id"], cascade);
    assert_eq!(
        requests[2]["labels"]["cascade_id"], cascade,
        "cold replayed after 1-image omission"
    );
    assert_eq!(prompt(&requests[2]), Some("After omitting one?"));
    assert_eq!(
        requests[3]["labels"]["cascade_id"], cascade,
        "cold replayed after omitting all images"
    );
    assert_eq!(prompt(&requests[3]), Some("After omitting all?"));
    assert_ne!(
        requests[4]["labels"]["cascade_id"], cascade,
        "kept stale cascade after editing tool result text"
    );
    let replay = requests[4]["contents"].to_string();
    assert!(replay.contains("edited record") && replay.contains("After editing text?"));
    assert!(
        !replay.contains("screenshot record"),
        "stale result in replayed history"
    );
    Ok(())
}

#[tokio::test]
async fn ephemeral_side_turns_do_not_evict_scoped_sessions() -> Result<()> {
    let g = Fixture::start(|_| text_response("Counted.")).await?;
    let mut context = json!({"messages":[{"role":"user","content":"Count the files."}]});
    let main_opts = json!({"sessionId":"main-parent"});
    let first = g
        .turn_with_options(&context, "stop", main_opts.clone())
        .await?;

    // Run 50 one-shot :side: turns (> IDLE_LIMIT = 48) in concurrent batches of 10.
    for batch in 0..5 {
        let base = batch * 10 + 1;
        let side = |offset: usize| {
            g.turn_with_options(
                &context,
                "stop",
                json!({"sessionId":format!("main-parent:side:{}", base + offset)}),
            )
        };
        let (r0, r1, r2, r3, r4, r5, r6, r7, r8, r9) = tokio::join!(
            side(0),
            side(1),
            side(2),
            side(3),
            side(4),
            side(5),
            side(6),
            side(7),
            side(8),
            side(9),
        );
        for res in [r0, r1, r2, r3, r4, r5, r6, r7, r8, r9] {
            assert_eq!(res?["content"][0]["text"], "Counted.");
        }
    }

    context["messages"]
        .as_array_mut()
        .unwrap()
        .extend([first, json!({"role":"user","content":"Which were empty?"})]);
    g.turn_with_options(&context, "stop", main_opts).await?;
    let requests = g.finish();
    assert_eq!(
        prompt(resumed_after_wave(&requests)),
        Some("Which were empty?")
    );
    Ok(())
}

fn resumed_after_wave(requests: &[Value]) -> &Value {
    let original = &requests[0];
    // Unanswered children may send cancellation follow-ups as workers retire.
    let cascade = original["labels"]["cascade_id"].as_str().unwrap();
    let mut turns = requests[1..]
        .iter()
        .filter(|r| r["labels"]["cascade_id"] == cascade);
    let resumed = turns.next().expect("original cascade was evicted");
    assert!(turns.next().is_none(), "unexpected extra parent generation");
    assert_eq!(resumed["sessionId"], original["sessionId"]);
    let prefix = original["contents"].as_array().unwrap();
    assert!(
        resumed["contents"].as_array().unwrap().starts_with(prefix),
        "lost original ACP prefix"
    );
    resumed
}

#[tokio::test]
async fn mcp_capacity_terminal_child_yields_do_not_displace_a_parked_parent() -> Result<()> {
    const TASK: &str = "Submit the result.";
    const FOLLOW_UP: &str = "Explain the first child's result.";
    let g = Fixture::start(|n| match n {
        1 => lookup("call-a", "STOP"),
        2..=13 => finished(
            "STOP",
            &[json!({"functionCall":{
                "id":format!("yield-{n}"),"name":"mcp_ide-tools_yield",
                "args":{"data":"finished","toolSummary":"Submit child result"}
            }})],
        ),
        _ => text_response("Parent complete."),
    })
    .await?;
    let parent = with_lookup_result(&g, "parent record").await?;
    let submit = client_tool("yield", json!({"data":{"type":"string"}}), &["data"]);
    let mut child = json!({"tools":[submit],"messages":[{"role":"user","content":TASK}]});
    let mut first = None;
    for i in 0..12 {
        let options = json!({"sessionId":format!("agent/child-{i}")});
        let message = g
            .turn_with_options(&child, "toolUse", options.clone())
            .await?;
        let id = message["content"][0]["id"]
            .as_str()
            .context("missing yield id")?;
        assert_eq!(
            message["content"],
            json!([{
                "type":"toolCall","id":id,"name":"yield","arguments":{"data":"finished"}
            }])
        );
        // A terminal yield ends the child without an immediate provider request.
        if i == 0 {
            let receipt = tool_result(id, "yield", "first result accepted");
            first = Some((options, message, receipt));
        }
    }
    let answer = g.turn(&parent, "stop").await?;
    assert_eq!(answer["content"][0]["text"], "Parent complete.");
    let (options, message, receipt) = first.unwrap();
    child["messages"].as_array_mut().unwrap().extend([
        message,
        receipt,
        json!({"role":"user","content":FOLLOW_UP}),
    ]);
    g.turn_with_options(&child, "stop", options).await?;
    let requests = g.finish();
    check_lookup_response(resumed_after_wave(&requests), "parent record");
    let resumed = resumed_after_wave(&requests[1..]);
    let receipt = batch_response(resumed, "yield-2", "mcp_ide-tools_yield");
    assert_eq!(receipt, &json!({"output":"first result accepted"}));
    let text: String = parts(resumed).filter_map(|p| p["text"].as_str()).collect();
    assert_eq!(text.matches(TASK).count(), 1, "replayed child history");
    assert_eq!(
        text.matches(FOLLOW_UP).count(),
        1,
        "lost or repeated follow-up"
    );
    Ok(())
}

#[tokio::test]
async fn mcp_capacity_identical_retry_does_not_evict_an_unrelated_completion() -> Result<()> {
    let g = Fixture::start(|_| text_response("Counted.")).await?;
    let mut context = json!({"messages":[{"role":"user","content":"Count the files."}]});
    let first = g.turn(&context, "stop").await?;
    // Forty-eight distinct sessions including the first (IDLE_LIMIT); retry the newest, not the oldest.
    for key in (1..48).chain([47]) {
        let options = json!({"sessionId":format!("completed-{key}")});
        let answer = g.turn_with_options(&context, "stop", options).await?;
        assert_eq!(answer["content"][0]["text"], "Counted.");
    }
    context["messages"]
        .as_array_mut()
        .unwrap()
        .extend([first, json!({"role":"user","content":"Which were empty?"})]);
    g.turn(&context, "stop").await?;
    let requests = g.finish();
    assert_eq!(
        prompt(resumed_after_wave(&requests)),
        Some("Which were empty?")
    );
    Ok(())
}

#[tokio::test]
async fn mcp_reordered_schema_keys_resume_the_parked_lookup_without_replay() -> Result<()> {
    let g = Fixture::start(|n| match n {
        1 => lookup("call-a", "STOP"),
        _ => text_response("Lookup complete."),
    })
    .await?;
    let mut context = lookup_context();
    context["tools"][0]["parameters"]["properties"]["scope"] = json!({"type":"string"});
    answer_lookup(&g, &mut context, "record 17", 1).await?;
    context["tools"][0]["parameters"] = json!({
        "required":["key"],"properties":{"scope":{"type":"string"},"key":{"type":"string"}},
        "type":"object"
    });
    g.turn(&context, "stop").await?;
    let requests = g.finish_pair()?;
    check_lookup_response(&requests[1], "record 17");
    Ok(())
}

fn batch_response<'a>(request: &'a Value, id: &str, name: &str) -> &'a Value {
    let reply = responses(request)
        .find(|r| r["id"] == id)
        .unwrap_or_else(|| panic!("missing MCP response for {id}"));
    assert_eq!(reply["name"], name);
    &reply["response"]
}

#[tokio::test]
async fn mcp_reversed_tool_inventory_preserves_both_parked_lookups() -> Result<()> {
    let g = Fixture::start(|n| match n {
        1 => finished("STOP", &[lookup_part("call-a"), lookup_part("call-b")]),
        _ => text_response("Both lookups complete."),
    })
    .await?;
    let mut context = lookup_context();
    let tools = context["tools"].as_array_mut().unwrap();
    tools.push(client_tool(
        "read",
        json!({"path":{"type":"string"}}),
        &["path"],
    ));
    let first = answer_lookup(&g, &mut context, "matched xyz", 1).await?;
    context["tools"].as_array_mut().unwrap().reverse();
    let second = answer_lookup(&g, &mut context, "matched xyz", 1).await?;
    assert_ne!(first, second);
    let answer = g.turn(&context, "stop").await?;
    // Both calls came from one planner generation, not one per MCP result.
    assert_eq!(billed(&context["messages"][1]), [20, 80, 10, 110]);
    assert_eq!(billed(&context["messages"][3]), [0, 0, 0, 0]);
    assert_eq!(billed(&answer), [200, 4800, 13, 5013]);
    let requests = g.finish_pair()?;
    assert_eq!(responses(&requests[1]).count(), 2);
    for id in ["call-a", "call-b"] {
        let response = batch_response(&requests[1], id, "mcp_ide-tools_lookup");
        assert_eq!(response, &json!({"output":"matched xyz"}));
    }
    Ok(())
}

#[tokio::test]
async fn mcp_reversed_read_range_errors_only_the_invalid_batch_member() -> Result<()> {
    let g = Fixture::start(|n| {
        let read = |id: &str, start: u32, end: u32| {
            json!({"functionCall":{
                "id":id,"name":"mcp_ide-tools_read_file","args":{"AbsolutePath":"/repo/a.ts",
                    "StartLine":start,"EndLine":end,"toolSummary":"Read selected lines"}
            }})
        };
        match n {
            1 => finished("STOP", &[read("bad", 10, 5), read("good", 5, 10)]),
            _ => text_response("Read complete."),
        }
    })
    .await?;
    let read = client_tool("read", json!({"path":{"type":"string"}}), &["path"]);
    let mut context = json!({"tools":[read],"messages":[{"role":"user","content":"Read a.ts."}]});
    let message = g.turn(&context, "toolUse").await?;
    answer_tool(
        &mut context,
        message,
        "read",
        &json!({"path":"/repo/a.ts:5-10"}),
        "valid lines",
    )?;
    g.turn(&context, "stop").await?;
    let requests = g.finish_pair()?;
    assert_eq!(responses(&requests[1]).count(), 2);
    let bad = batch_response(&requests[1], "bad", "mcp_ide-tools_read_file");
    let error = bad["error"].as_str().context("missing range error")?;
    assert!(
        error.contains("EndLine") || error.contains("range"),
        "{error}"
    );
    assert!(bad.get("output").is_none());
    let good = batch_response(&requests[1], "good", "mcp_ide-tools_read_file");
    assert_eq!(good, &json!({"output":"valid lines"}));
    Ok(())
}

// agy adds a required toolSummary to every tool and rejects a call without it.
fn lookup_without_summary(id: &str) -> Value {
    let mut part = lookup_part(id);
    let args = part["functionCall"]["args"].as_object_mut().unwrap();
    args.remove("toolSummary");
    part
}

#[tokio::test]
async fn mcp_call_without_summary_returns_to_the_model_instead_of_ending_the_turn() -> Result<()> {
    let g = Fixture::start(|n| match n {
        1 => finished("STOP", &[lookup_without_summary("bad")]),
        2 => lookup("good", "STOP"),
        _ => text_response("Found it."),
    })
    .await?;
    let mut context = lookup_context();
    let message = g.turn(&context, "toolUse").await?;
    assert_eq!(message["content"].as_array().unwrap().len(), 1, "{message}");
    answer_tool(
        &mut context,
        message,
        "lookup",
        &json!({"key":"xyz"}),
        "value",
    )?;
    g.turn(&context, "stop").await?;
    let requests = g.finish();
    assert_eq!(requests.len(), 3);
    let bad = batch_response(&requests[1], "bad", "mcp_ide-tools_lookup");
    let error = bad["error"].as_str().context("missing argument error")?;
    assert!(error.contains("toolSummary"), "{error}");
    // The rejected call must not cost the conversation its live session.
    let prefix = requests[1]["contents"].as_array().unwrap();
    let next = requests[2]["contents"].as_array().unwrap();
    assert!(next.starts_with(prefix), "lost ACP prefix");
    let good = batch_response(&requests[2], "good", "mcp_ide-tools_lookup");
    assert_eq!(good, &json!({"output":"value"}));
    Ok(())
}

#[tokio::test]
async fn mcp_call_without_summary_does_not_stop_its_valid_sibling() -> Result<()> {
    let g = Fixture::start(|n| match n {
        1 => finished(
            "STOP",
            &[lookup_without_summary("bad"), lookup_part("good")],
        ),
        _ => text_response("Found it."),
    })
    .await?;
    let mut context = lookup_context();
    let message = g.turn(&context, "toolUse").await?;
    answer_tool(
        &mut context,
        message,
        "lookup",
        &json!({"key":"xyz"}),
        "value",
    )?;
    g.turn(&context, "stop").await?;
    let requests = g.finish_pair()?;
    let bad = batch_response(&requests[1], "bad", "mcp_ide-tools_lookup");
    assert!(bad["error"].as_str().unwrap().contains("toolSummary"));
    let good = batch_response(&requests[1], "good", "mcp_ide-tools_lookup");
    assert_eq!(good, &json!({"output":"value"}));
    Ok(())
}

#[tokio::test]
async fn mcp_call_that_is_never_corrected_ends_the_turn() -> Result<()> {
    let g = Fixture::start(|n| {
        let id = format!("bad-{n}");
        finished("STOP", &[lookup_without_summary(&id)])
    })
    .await?;
    let error = g.turn(&lookup_context(), "error").await?;
    let message = error["errorMessage"].as_str().context("missing error")?;
    assert!(message.contains("toolSummary"), "{message}");
    // agy may start one more generation before the worker is dropped.
    let generations = g.finish().len();
    assert!((10..=11).contains(&generations), "{generations}");
    Ok(())
}

fn client_declarations(request: &Value) -> impl Iterator<Item = &Value> {
    request["tools"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|t| t["functionDeclarations"].as_array().into_iter().flatten())
        .filter(|d| d["name"].as_str().unwrap().starts_with("mcp_ide-tools_"))
}

fn client_tool(name: &str, properties: Value, required: &[&str]) -> Value {
    json!({"name":name,"description":format!("omp {name}"),"parameters":{
        "type":"object","properties":properties,"required":required
    }})
}

fn alias_tools() -> Vec<Value> {
    let s = json!({"type":"string"});
    let b = json!({"type":"boolean"});
    let n = json!({"type":"number"});
    vec![
        client_tool("read", json!({"path":s}), &["path"]),
        client_tool(
            "grep",
            json!({"pattern":s,"path":s,"case":b,"skip":n,"gitignore":b}),
            &["pattern"],
        ),
        client_tool("glob", json!({"path":s,"limit":n}), &[]),
        client_tool("write", json!({"path":s,"content":s}), &["path", "content"]),
        client_tool(
            "edit",
            json!({"path":s,"old_string":s,"new_string":s,"replace_all":b}),
            &["path", "old_string", "new_string"],
        ),
        client_tool("bash", json!({"command":s,"timeout":n}), &["command"]),
        client_tool("web_search", json!({"query":s}), &["query"]),
        client_tool(
            "todo",
            json!({"items":{"type":"array","items":s}}),
            &["items"],
        ),
    ]
}

// Each row is one model generation, followed by its expected native omp call.
type ToolCase = (&'static str, Value, &'static str, Value);

fn check_declarations(request: &Value, cases: &[ToolCase]) {
    let declarations: Vec<_> = client_declarations(request).collect();
    assert_eq!(
        declarations.len(),
        cases.len(),
        "extra or missing client tools"
    );
    for (alias, args, ..) in cases {
        let name = format!("mcp_ide-tools_{alias}");
        let declaration = declarations
            .iter()
            .find(|d| d["name"] == name)
            .unwrap_or_else(|| panic!("missing declaration for {name}"));
        let schema = &declaration["parameters"];
        for (key, value) in args.as_object().unwrap() {
            if key == "skip" {
                let ty = schema["properties"][key]["type"].as_str();
                assert!(
                    matches!(ty, Some("INTEGER" | "NUMBER")),
                    "{name}.skip: {ty:?}"
                );
                continue;
            }
            let ty = match value {
                Value::String(_) => "STRING",
                Value::Number(_) => "INTEGER",
                Value::Bool(_) => "BOOLEAN",
                Value::Array(_) => "ARRAY",
                _ => panic!("unexpected fixture argument {value}"),
            };
            assert_eq!(schema["properties"][key]["type"], ty, "{name}.{key}");
        }
        for key in schema["required"].as_array().unwrap() {
            assert!(key != "skip" && key != "gitignore", "{name} requires {key}");
            assert!(
                key == "toolSummary" || args.get(key.as_str().unwrap()).is_some(),
                "{name} requires {key}"
            );
        }
    }
}

async fn check_aliases(
    tools: Vec<Value>,
    options: impl Fn(usize) -> Value,
    cases: &[ToolCase],
) -> Result<()> {
    check_aliases_with_flags(tools, options, cases, &[AGENT, MCP]).await
}

async fn check_aliases_with_flags(
    tools: Vec<Value>,
    options: impl Fn(usize) -> Value,
    cases: &[ToolCase],
    flags: &'static [&'static str],
) -> Result<()> {
    let mut context =
        json!({"tools":tools,"messages":[{"role":"user","content":"Update the project."}]});
    let calls: Vec<_> = cases
        .iter()
        .enumerate()
        .map(|(i, (alias, args, _, _))| {
            let mut args = args.clone();
            args["toolSummary"] = json!("Inspect the project");
            json!({"functionCall":{"id":format!("raw-{i}"),"name":format!("mcp_ide-tools_{alias}"),"args":args}})
        })
        .collect();
    let g = Fixture::start(move |n| match calls.get(n - 1) {
        Some(call) => finished("STOP", std::slice::from_ref(call)),
        None => text_response("Project updated."),
    })
    .await?;
    g.cloud.lock().unwrap().flags = flags;

    let mut ids = std::collections::HashSet::new();
    for (i, (alias, _, name, args)) in cases.iter().enumerate() {
        let message = g.turn_with_options(&context, "toolUse", options(i)).await;
        // A late MCP load can yield a clean stop after skipping every call.
        // Check the menu that the model actually saw before accepting the turn.
        {
            let cloud = g.cloud.lock().unwrap();
            if let Some(request) = cloud.requests.get(i) {
                check_declarations(request, cases);
            }
            assert_eq!(cloud.requests.len(), i + 1, "{alias}: {message:?}");
        }
        let id = answer_tool(&mut context, message?, name, args, &format!("result {i}"))?;
        assert!(ids.insert(id), "reused omp id for {alias}");
    }
    let answer = g
        .turn_with_options(&context, "stop", options(cases.len()))
        .await?;
    let requests = g.finish_session()?;
    assert_eq!(answer["content"][0]["text"], "Project updated.");
    assert_eq!(requests.len(), cases.len() + 1);
    check_declarations(&requests[cases.len()], cases);
    for (i, (alias, args, ..)) in cases.iter().enumerate() {
        let name = format!("mcp_ide-tools_{alias}");
        let next = &requests[i + 1];
        let call = parts(next)
            .filter_map(|p| p.get("functionCall"))
            .next_back()
            .context("missing model call")?;
        assert_eq!(call["id"], format!("raw-{i}"), "{alias}");
        assert_eq!(call["name"], name);
        let mut original = call["args"].clone();
        original.as_object_mut().unwrap().remove("toolSummary");
        assert_eq!(&original, args, "{alias}");
        let response = responses(next).next_back().context("missing MCP reply")?;
        assert_eq!(response["id"], call["id"]);
        assert_eq!(response["name"], call["name"]);
        assert_eq!(
            response["response"],
            json!({"output":format!("result {i}")})
        );
    }
    Ok(())
}

#[tokio::test]
async fn mcp_aliases_translate_to_omp_and_resume_as_the_original_model_calls() -> Result<()> {
    let todo = json!({"items":["fix","verify"]});
    check_aliases(alias_tools(), |_| json!({}), &[
        ("todo", todo.clone(), "todo", todo),
        ("read_file", json!({"AbsolutePath":"/repo/a.ts","StartLine":3,"EndLine":7}), "read", json!({"path":"/repo/a.ts:3-7"})),
        ("list_dir", json!({"DirectoryPath":"/repo"}), "read", json!({"path":"/repo"})),
        ("read_url_content", json!({"Url":"https://example.org/a"}), "read", json!({"path":"https://example.org/a"})),
        ("grep_search", json!({"SearchPath":"/repo","Query":"f(x).+","IsRegex":false,"CaseInsensitive":true,
            "Includes":["!**/vendor/*","*.ts","src/*.js"],"skip":20,"gitignore":false}),
            "grep", json!({"pattern":r"f\(x\)\.\+","path":"/repo/**/*.ts;/repo/src/*.js;!**/vendor/*",
                "case":false,"skip":20,"gitignore":false})),
        ("find_by_name", json!({"SearchDirectory":"/repo","Pattern":"*.toml"}), "glob", json!({"path":"/repo/**/*.toml"})),
        ("write_file", json!({"TargetFile":"/repo/a.ts","CodeContent":"x\n"}), "write", json!({"path":"/repo/a.ts","content":"x\n"})),
        ("edit_file", json!({"TargetFile":"/repo/a.ts","Target":"x\n","Replacement":"y\n","AllowMultiple":true}),
            "edit", json!({"path":"/repo/a.ts","old_string":"x\n","new_string":"y\n","replace_all":true})),
        ("run_command", json!({"CommandLine":"test -f a || ls","Cwd":"/repo/it's here"}),
            "bash", json!({"command":"cd '/repo/it'\\''s here' && {\ntest -f a || ls\n}"})),
        ("search_web", json!({"query":"bun test","domain":"bun.sh"}), "web_search", json!({"query":"bun test site:bun.sh"})),
    ]).await
}

#[tokio::test]
async fn mcp_aliases_keep_native_patch_input_and_incompatible_grep() -> Result<()> {
    let tools = vec![
        client_tool("edit", json!({"input":{"type":"string"}}), &["input"]),
        client_tool(
            "grep",
            json!({"pattern":{"type":"string"},"path":{"type":"string"}}),
            &["pattern"],
        ),
    ];
    let patch = json!({"input":"*** Begin Patch\n[a.ts#A1B2]\nPUT >1:\n+two\n*** End Patch\n"});
    let grep = json!({"pattern":"a.*b","path":"/repo"});
    check_aliases(
        tools,
        |_| json!({}),
        &[
            ("grep", grep.clone(), "grep", grep),
            ("edit_file", patch.clone(), "edit", patch),
        ],
    )
    .await
}

fn read_cases() -> [ToolCase; 3] {
    [
        (
            "read_file",
            json!({"AbsolutePath":"/repo/a.ts","EndLine":9}),
            "read",
            json!({"path":"/repo/a.ts:1-9"}),
        ),
        (
            "list_dir",
            json!({"DirectoryPath":"/repo/src"}),
            "read",
            json!({"path":"/repo/src"}),
        ),
        (
            "read_url_content",
            json!({"Url":"https://example.org/"}),
            "read",
            json!({"path":"https://example.org/"}),
        ),
    ]
}

fn force_read() -> Value {
    json!({"toolChoice":{"type":"function","name":"read"}})
}

#[tokio::test]
async fn mcp_first_read_with_non_blocking_turn_load() -> Result<()> {
    let read = client_tool("read", json!({"path":{"type":"string"}}), &["path"]);
    check_aliases_with_flags(
        vec![read],
        |_| json!({}),
        &read_cases(),
        &[AGENT, MCP, NON_BLOCKING],
    )
    .await
}

#[tokio::test]
async fn mcp_first_read_without_mcp_customization_reports_an_error_instead_of_text() -> Result<()> {
    let g = Fixture::start(|_| text_response("The file is empty.")).await?;
    g.cloud.lock().unwrap().flags = &[AGENT];
    let read = client_tool("read", json!({"path":{"type":"string"}}), &["path"]);
    let context = json!({"tools":[read],"messages":[{"role":"user","content":"Read a.ts."}]});
    let error = g.turn(&context, "error").await?;
    assert_eq!(error["content"], json!([]));
    let message = error["errorMessage"].as_str().context("missing error")?;
    assert!(message.contains("MCP"), "{error}");
    Ok(())
}

#[tokio::test]
async fn mcp_aliases_forced_read_offers_only_its_three_aliases() -> Result<()> {
    check_aliases(alias_tools(), |_| force_read(), &read_cases()).await
}

#[tokio::test]
async fn mcp_forced_read_resumes_under_auto_with_the_same_read_only_inventory() -> Result<()> {
    let options = |i| {
        if i == 0 {
            force_read()
        } else {
            json!({"toolChoice":"auto"})
        }
    };
    let read = client_tool("read", json!({"path":{"type":"string"}}), &["path"]);
    check_aliases(vec![read], options, &read_cases()).await
}

#[tokio::test]
async fn mcp_forced_read_batch_resumes_under_auto_and_expands_on_next_user_turn() -> Result<()> {
    let g = Fixture::start(|n| {
        let read = |id: &str, path: &str| {
            json!({"functionCall":{
                "id":id,"name":"mcp_ide-tools_read_file",
                "args":{"AbsolutePath":path,"toolSummary":"Read source file"}
            }})
        };
        match n {
            1 => finished(
                "STOP",
                &[read("read-a", "/repo/a"), read("read-b", "/repo/b")],
            ),
            2 => text_response("Read both files."),
            3 => finished(
                "STOP",
                &[json!({"functionCall":{
                    "id":"search","name":"mcp_ide-tools_grep_search",
                    "args":{"SearchPath":"/repo","Query":"needle","toolSummary":"Search for needle"}
                }})],
            ),
            _ => text_response("Search complete."),
        }
    })
    .await?;
    let mut tools = alias_tools();
    tools.retain(|t| t["name"] == "read" || t["name"] == "grep");
    let mut context =
        json!({"tools":tools,"messages":[{"role":"user","content":"Read both files."}]});
    let auto = json!({"toolChoice":"auto"});
    let mut options = force_read();
    let mut reads = std::collections::HashMap::from([("/repo/a", "alpha"), ("/repo/b", "beta")]);
    while !reads.is_empty() {
        let message = g.turn_with_options(&context, "toolUse", options).await?;
        options = auto.clone();
        let mut results = Vec::new();
        for call in message["content"].as_array().unwrap() {
            assert_eq!(call["type"], "toolCall");
            assert_eq!(call["name"], "read");
            let id = call["id"].as_str().context("missing read id")?;
            let path = call["arguments"]["path"]
                .as_str()
                .context("missing read path")?;
            let output = reads.remove(path).context("unexpected or repeated read")?;
            results.push(tool_result(id, "read", output));
        }
        assert!(!results.is_empty(), "missing sibling read");
        let messages = context["messages"].as_array_mut().unwrap();
        messages.push(message);
        messages.extend(results);
    }
    let done = g.turn_with_options(&context, "stop", auto.clone()).await?;
    assert_eq!(done["content"][0]["text"], "Read both files.");
    context["messages"]
        .as_array_mut()
        .unwrap()
        .extend([done, json!({"role":"user","content":"Search for needle."})]);
    let search = g
        .turn_with_options(&context, "toolUse", auto.clone())
        .await?;
    answer_tool(
        &mut context,
        search,
        "grep",
        &json!({"pattern":"needle","path":"/repo"}),
        "a:1:needle",
    )?;
    let done = g.turn_with_options(&context, "stop", auto).await?;
    assert_eq!(done["content"][0]["text"], "Search complete.");

    let requests = g.finish_session()?;
    assert_eq!(requests.len(), 4);
    check_declarations(&requests[0], &read_cases());
    assert_eq!(responses(&requests[1]).count(), 2);
    for (id, text) in [("read-a", "alpha"), ("read-b", "beta")] {
        let reply = batch_response(&requests[1], id, "mcp_ide-tools_read_file");
        assert_eq!(reply, &json!({"output":text}));
    }
    // agy snapshots the menu for an active prompt. Only the next prompt must expand.
    assert_eq!(prompt(&requests[2]), Some("Search for needle."));
    assert!(client_declarations(&requests[2]).any(|d| d["name"] == "mcp_ide-tools_grep_search"));
    let result = batch_response(&requests[3], "search", "mcp_ide-tools_grep_search");
    assert_eq!(result, &json!({"output":"a:1:needle"}));
    Ok(())
}

const FAILED: &str = "Job FAILED.";
const SUCCEEDED: &str = "Job succeeded.";

async fn check_text_recovery(reason: &'static str) -> Result<()> {
    let g = Fixture::start(move |n| match n {
        1 => finished(reason, &[json!({"text":FAILED})]),
        2 => text_response(SUCCEEDED),
        _ => text_response("No more jobs."),
    })
    .await?;
    let mut context = json!({"messages":[{"role":"user","content":"Job status?"}]});
    let answer = g.turn(&context, "stop").await?;
    assert_eq!(
        answer["content"],
        json!([{"type":"text","text":SUCCEEDED}]),
        "{reason}"
    );
    // The discarded generation still counts towards usage, not window occupancy.
    assert_eq!(answer["usage"]["totalTokens"], 2 * 5013);
    assert_eq!(answer["usage"]["contextTokens"], 5013);
    context["messages"]
        .as_array_mut()
        .unwrap()
        .extend([answer, json!({"role":"user","content":"Any more?"})]);
    for session in ["agent", "cold"] {
        let next = g
            .turn_with_options(&context, "stop", json!({"sessionId":session}))
            .await?;
        assert_eq!(
            next["content"],
            json!([{"type":"text","text":"No more jobs."}])
        );
    }
    let requests = g.finish();
    assert_eq!(requests.len(), 4, "expected one internal recovery");
    let cascade = requests[0]["labels"]["cascade_id"].as_str().unwrap();
    assert_eq!(requests[1]["labels"]["cascade_id"], cascade);
    assert_eq!(requests[2]["labels"]["cascade_id"], cascade);
    assert_ne!(
        requests[3]["labels"]["cascade_id"].as_str().unwrap(),
        cascade
    );
    assert_eq!(prompt(&requests[2]), Some("Any more?"));
    for request in &requests[2..] {
        let history = request["contents"].to_string();
        assert_eq!(history.matches(SUCCEEDED).count(), 1, "{history}");
        assert!(!history.contains(FAILED), "{history}");
    }
    Ok(())
}

#[tokio::test]
async fn agy_recovery_discards_max_tokens_text() -> Result<()> {
    check_text_recovery("MAX_TOKENS").await
}

#[tokio::test]
async fn agy_recovery_discards_malformed_function_call_text() -> Result<()> {
    check_text_recovery("MALFORMED_FUNCTION_CALL").await
}

#[tokio::test]
async fn agy_recovery_separates_message_text_but_not_thoughts() -> Result<()> {
    let g = Fixture::start(|n| {
        let (reason, thought, text) = match n {
            1 => ("MAX_TOKENS", "discarded\n\n", "discarded text\n\n"),
            _ => ("STOP", "current", "\n\nActual"),
        };
        finished(
            reason,
            &[json!({"thought":true,"text":thought}), json!({"text":text})],
        )
    })
    .await?;
    let context = json!({"messages":[{"role":"user","content":"Job status?"}]});
    let answer = g.turn(&context, "stop").await?;
    assert_eq!(g.finish_session()?.len(), 2);
    assert_eq!(
        answer["content"],
        json!([
            {"type":"thinking","thinking":"current","summary":true},
            {"type":"text","text":"\n\nActual"}
        ])
    );
    Ok(())
}

#[tokio::test]
async fn agy_recovery_preserves_a_successful_multi_paragraph_answer() -> Result<()> {
    let g = Fixture::start(|_| {
        finished(
            "STOP",
            &[
                json!({"text":FAILED}),
                json!({"text":"\n\n"}),
                json!({"text":SUCCEEDED}),
            ],
        )
    })
    .await?;
    let context = json!({"messages":[{"role":"user","content":"Report both jobs."}]});
    let answer = g.turn(&context, "stop").await?;
    assert_eq!(g.finish().len(), 1);
    assert_eq!(
        answer["content"],
        json!([{"type":"text","text":"Job FAILED.\n\nJob succeeded."}])
    );
    Ok(())
}

async fn check_recovered_lookup(g: Fixture, lookup_generation: usize) -> Result<()> {
    let mut context = lookup_context();
    answer_lookup(&g, &mut context, "matched xyz", lookup_generation).await?;
    let answer = g.turn(&context, "stop").await?;
    let requests = g.finish_session()?;
    assert_eq!(requests.len(), 3);
    for request in &requests[lookup_generation..] {
        check_lookup_response(request, "matched xyz");
        assert!(!request["contents"].to_string().contains(FAILED));
    }
    assert_eq!(answer["content"], json!([{"type":"text","text":SUCCEEDED}]));
    // The discarded generation is billable whether it preceded or followed the tool.
    let tool = billed(&context["messages"][1]);
    let stop = billed(&answer);
    let total = std::array::from_fn(|i| tool[i] + stop[i]);
    assert_eq!(total, [420, 9680, 36, 5013 + 110 + 5013]);
    assert_eq!(answer["usage"]["contextTokens"], 5013);
    Ok(())
}

#[tokio::test]
async fn agy_recovery_discards_text_before_a_successful_lookup() -> Result<()> {
    let g = Fixture::start(|n| match n {
        1 => finished("MALFORMED_FUNCTION_CALL", &[json!({"text":FAILED})]),
        2 => lookup("call-a", "STOP"),
        _ => text_response(SUCCEEDED),
    })
    .await?;
    check_recovered_lookup(g, 2).await
}

#[tokio::test]
async fn agy_recovery_discards_text_after_a_lookup_result() -> Result<()> {
    let g = Fixture::start(|n| match n {
        1 => lookup("call-a", "STOP"),
        2 => finished("MAX_TOKENS", &[json!({"text":FAILED})]),
        _ => text_response(SUCCEEDED),
    })
    .await?;
    check_recovered_lookup(g, 1).await
}

#[tokio::test]
async fn diagnostics_export_generation_usage_without_prompts_or_credentials() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let g = Fixture::start_configured(
        |n| match n {
            1 => lookup("call-a", "STOP"),
            2 => finished("MAX_TOKENS", &[json!({"text":FAILED})]),
            _ => text_response(SUCCEEDED),
        },
        vec!["--diag-dir".into(), dir.path().into()],
    )
    .await?;
    let mut context = lookup_context();
    context["systemPrompt"] = json!(["Private system directive"]);
    answer_lookup(&g, &mut context, "Private lookup result", 1).await?;
    g.turn(&context, "stop").await?;
    let oauth = g.oauth_token()?;
    let requests = g.finish_session()?;
    let mut rows = Vec::new();
    for entry in fs::read_dir(dir.path())? {
        let path = entry?.path();
        assert!(path.extension().is_some_and(|ext| ext == "jsonl"));
        let export = fs::read_to_string(path)?;
        for secret in [
            "Private system directive",
            "Look up xyz.",
            "Private lookup result",
            FAILED,
            SUCCEEDED,
            &oauth,
        ] {
            assert!(!export.contains(secret), "sensitive diagnostic output");
        }
        for line in export.lines() {
            rows.push(serde_json::from_str::<Value>(line)?);
        }
    }
    assert_eq!(requests.len(), 3);
    assert_eq!(
        rows.len(),
        requests.len(),
        "missing or duplicate generation"
    );
    for (i, request) in requests.iter().enumerate() {
        let labels = &request["labels"];
        let id = labels["request_id"]
            .as_str()
            .context("missing request id")?;
        let row = rows
            .iter()
            .find(|r| r["request_id"] == id)
            .context("missing generation")?;
        assert_eq!(row["cascade_id"], labels["cascade_id"]);
        assert_eq!(row["sessionID"], request["sessionId"]);
        let counts = if i == 0 {
            [20, 80, 10, 110]
        } else {
            [200, 4800, 13, 5013]
        };
        assert_eq!(billed(row), counts);
    }
    assert!(rows.iter().any(|row| row["discardedAttempt"] == true));
    Ok(())
}

#[tokio::test]
async fn steer_usage_accounting_isolates_cancelled_and_steered_prompts() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let g = Fixture::start_configured(
        |n| match n {
            1 => lookup("call-a", "STOP"),
            2 => finished("STOP", &[keyed_lookup("call-b", "abc")]),
            _ => text_response("Steered lookup complete."),
        },
        vec!["--diag-dir".into(), dir.path().into()],
    )
    .await?;
    let mut context = lookup_context();
    answer_lookup(&g, &mut context, "record xyz", 1).await?;
    assert_eq!(billed(&context["messages"][1]), [20, 80, 10, 110]);

    // Append a steering user message while call-a was parked, then invoke a second tool.
    context["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role":"user","content":"Also look up abc."}));
    let second = g.turn(&context, "toolUse").await?;
    assert_eq!(
        billed(&second),
        [20, 80, 10, 110],
        "steered prompt must bill only its own generation without double-counting"
    );
    answer_tool(
        &mut context,
        second,
        "lookup",
        &json!({"key":"abc"}),
        "record abc",
    )?;
    let answer = g.turn(&context, "stop").await?;
    assert_eq!(answer["content"][0]["text"], "Steered lookup complete.");
    assert_eq!(
        billed(&answer),
        [200, 4800, 13, 5013],
        "steered prompt completion must not under-subtract or blend across prompts"
    );

    let requests = g.finish_session()?;
    assert_eq!(requests.len(), 3);
    let mut rows = Vec::new();
    for entry in fs::read_dir(dir.path())? {
        let export = fs::read_to_string(entry?.path())?;
        for line in export.lines() {
            rows.push(serde_json::from_str::<Value>(line)?);
        }
    }
    let wave_rows: Vec<_> = rows
        .iter()
        .filter(|r| r.get("request_id").is_some())
        .collect();
    assert_eq!(wave_rows.len(), requests.len());
    for request in &requests {
        let id = request["labels"]["request_id"]
            .as_str()
            .context("missing request id")?;
        assert!(
            wave_rows.iter().any(|r| r["request_id"] == id),
            "missing diagnostic row for steered request {id}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn diagnostics_distinguish_sibling_tool_turns_and_seed_chunks() -> Result<()> {
    // Part 1: parallel sibling tool calls emit sibling: true on turn 2.
    let sibling_dir = tempfile::tempdir()?;
    let g = Fixture::start_configured(
        |n| match n {
            1 => finished("STOP", &[lookup_part("call-a"), lookup_part("call-b")]),
            _ => text_response("Both lookups complete."),
        },
        vec!["--diag-dir".into(), sibling_dir.path().into()],
    )
    .await?;
    let mut context = lookup_context();
    answer_lookup(&g, &mut context, "matched a", 1).await?;
    answer_lookup(&g, &mut context, "matched b", 1).await?;
    let answer = g.turn(&context, "stop").await?;
    assert_eq!(billed(&context["messages"][1]), [20, 80, 10, 110]);
    assert_eq!(billed(&context["messages"][3]), [0, 0, 0, 0]);
    assert_eq!(billed(&answer), [200, 4800, 13, 5013]);
    let _ = g.finish_pair()?;

    let mut sibling_rows = Vec::new();
    for entry in fs::read_dir(sibling_dir.path())? {
        for line in fs::read_to_string(entry?.path())?.lines() {
            sibling_rows.push(serde_json::from_str::<Value>(line)?);
        }
    }
    assert!(
        sibling_rows.iter().any(|r| r["sibling"] == true
            && r["sibling_of_generation"] == 0
            && r["boundary"] == "toolUse"
            && r["usage"]["totalTokens"] == 0),
        "expected sibling diagnostic row: {sibling_rows:?}"
    );
    assert_eq!(
        sibling_rows
            .iter()
            .filter(|r| r["sibling"] == false && r.get("request_id").is_some())
            .count(),
        2
    );

    // Part 2: multi-chunk cold replay marks seed=true chunks in diagnostics.
    let seed_dir = tempfile::tempdir()?;
    let g = Fixture::start_configured(
        |n| match n {
            1 => text_response("Acknowledged chunk."),
            _ => text_response("Final replay answer."),
        },
        vec!["--diag-dir".into(), seed_dir.path().into()],
    )
    .await?;
    let large = "a".repeat(200_000);
    let context = json!({"messages":[{"role":"user","content":large}]});
    let answer = g.turn(&context, "stop").await?;
    assert_eq!(answer["content"][0]["text"], "Final replay answer.");
    let requests = g.finish_session()?;
    assert!(requests.len() >= 2, "expected multi-chunk seed replay");

    let mut seed_rows = Vec::new();
    for entry in fs::read_dir(seed_dir.path())? {
        for line in fs::read_to_string(entry?.path())?.lines() {
            seed_rows.push(serde_json::from_str::<Value>(line)?);
        }
    }
    assert!(
        seed_rows
            .iter()
            .any(|r| r["seed"] == true && r["boundary"] == "seed"),
        "expected seed=true diagnostic row: {seed_rows:?}"
    );
    assert!(
        seed_rows
            .iter()
            .any(|r| r["seed"] == false && r["boundary"] == "end"),
        "expected final seed=false diagnostic row: {seed_rows:?}"
    );
    Ok(())
}

#[tokio::test]
async fn agy_recovery_keeps_both_segments_of_a_successful_continuation() -> Result<()> {
    let g = Fixture::start(|n| match n {
        1 => finished("CONTINUATION", &[json!({"text":"Job suc"})]),
        _ => text_response("ceeded."),
    })
    .await?;
    let context = json!({"messages":[{"role":"user","content":"Job status?"}]});
    let answer = g.turn(&context, "stop").await?;
    let requests = g.finish_session()?;
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[1]["continuationToken"], "next");
    assert_eq!(answer["content"], json!([{"type":"text","text":SUCCEEDED}]));
    assert_eq!(answer["usage"]["totalTokens"], 5000 + 13 + 13);
    Ok(())
}

#[tokio::test]
async fn max_tokens_call_never_dispatches_before_text_recovery() -> Result<()> {
    let g = Fixture::start(|n| match n {
        1 => lookup("call-a", "MAX_TOKENS"),
        _ => text_response("Recovered without executing."),
    })
    .await?;
    let answer = g.turn(&lookup_context(), "stop").await?;
    let requests = g.finish();
    assert!(requests.len() >= 2, "missing recovery generation");
    assert_eq!(
        answer["content"],
        json!([{"type":"text","text":"Recovered without executing."}])
    );
    Ok(())
}

#[tokio::test]
async fn repeated_agy_call_id_resumes_without_dispatching_lookup_twice() -> Result<()> {
    let g = Fixture::start(|n| match n {
        1 | 2 => lookup("call-a", "STOP"),
        _ => text_response("Resolved once."),
    })
    .await?;
    let context = with_lookup_result(&g, "matched xyz").await?;
    let answer = g.turn(&context, "stop").await?;
    let requests = g.finish_session()?;
    assert_eq!(answer["content"][0]["text"], "Resolved once.");
    assert!(requests.len() >= 3, "duplicate did not reach recovery");
    let mut responses = responses(requests.last().unwrap());
    let first = responses
        .next()
        .context("lost the original lookup result")?;
    assert_eq!(first["id"], "call-a");
    assert_eq!(first["name"], "mcp_ide-tools_lookup");
    assert_eq!(first["response"], json!({"output":"matched xyz"}));
    // agy may append a cancellation error for the duplicate, but never a second success.
    assert!(
        responses.all(|r| r["response"].get("output").is_none()),
        "duplicate lookup returned another result"
    );
    Ok(())
}

fn segmented_lookup(n: usize, second_id: &str) -> Response {
    match n {
        1 => lookup("call-a", "CONTINUATION"),
        2 => lookup(second_id, "STOP"),
        _ => text_response("All lookups complete."),
    }
}

async fn check_segments(g: Fixture, expected: &[(&str, &str)]) -> Result<()> {
    let completed = timeout(Duration::from_secs(20), async {
        let mut context = lookup_context();
        let mut ids = Vec::new();
        for &(_, result) in expected {
            let id = answer_lookup(&g, &mut context, result, 2).await?;
            assert!(!ids.contains(&id), "reused client call ID {id}");
            ids.push(id);
        }
        g.turn(&context, "stop").await
    })
    .await;
    let requests = g.finish_session()?;
    let answer = completed.context("stalled after segmented lookup")??;
    assert_eq!(
        answer["content"],
        json!([{"type":"text","text":"All lookups complete."}])
    );
    assert_eq!(requests[1]["continuationToken"], "next");

    // Cancellation records are not successful tool executions. Match results by ID,
    // irrespective of how agy orders the response parts.
    let mut outputs: Vec<_> = responses(requests.last().unwrap())
        .filter_map(|r| {
            let text = r["response"]["output"].as_str()?;
            assert_eq!(r["name"], "mcp_ide-tools_lookup");
            Some((r["id"].as_str().unwrap(), text))
        })
        .collect();
    outputs.sort_unstable();
    assert_eq!(outputs.as_slice(), expected);
    Ok(())
}

#[tokio::test]
async fn repeated_lookup_id_across_continuation_segments_executes_once() -> Result<()> {
    let g = Fixture::start(|n| segmented_lookup(n, "call-a")).await?;
    check_segments(g, &[("call-a", "first result")]).await
}

#[tokio::test]
async fn identical_lookups_with_distinct_segment_ids_execute_independently() -> Result<()> {
    let g = Fixture::start(|n| segmented_lookup(n, "call-b")).await?;
    check_segments(
        g,
        &[("call-a", "first result"), ("call-b", "second result")],
    )
    .await
}

fn large_input() -> String {
    format!(
        "〔始〕{}〔中〕{}〔終〕",
        "東京é".repeat(15_001),
        "大阪ß".repeat(15_001)
    )
}

async fn check_chunks(g: Fixture, context: Value, text: &str) -> Result<()> {
    let answer = g.turn(&context, "stop").await?;
    let requests = g.finish_session()?;
    assert!(
        requests.len() >= 2,
        "input was not split across ACP prompts"
    );
    assert_eq!(
        answer["content"],
        json!([{"type":"text","text":format!("chunk {}",requests.len())}])
    );
    // Each reply is ASCII, as are chunk instructions and the optional tool heading.
    // Check the final model context, not just fragments observed across requests.
    let received: String = requests.last().unwrap()["contents"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(user_input)
        .map(|s| s.trim_matches(|ch: char| ch.is_ascii()))
        .collect();
    assert!(
        received == text,
        "changed or missing UTF-8 input: {} of {} bytes",
        received.len(),
        text.len()
    );
    Ok(())
}

#[tokio::test]
async fn large_utf8_prompt_arrives_intact_and_only_the_final_answer_streams() -> Result<()> {
    let g = Fixture::start(|n| text_response(format!("chunk {n}"))).await?;
    let text = large_input();
    let context = json!({"messages":[{"role":"user","content":text}]});
    check_chunks(g, context, &text).await
}

#[tokio::test]
async fn oversized_lookup_result_stays_on_mcp_excerpt_without_steering() -> Result<()> {
    let g = Fixture::start(|n| match n {
        1 => lookup("call-a", "STOP"),
        _ => text_response("Oversized log received."),
    })
    .await?;
    let text = large_input();
    let context = with_lookup_result(&g, &text).await?;
    let answer = g.turn(&context, "stop").await?;
    assert_eq!(answer["content"][0]["text"], "Oversized log received.");
    // Verify the host spill file while the worker still owns its temporary directory.
    let request = g.cloud.lock().unwrap().requests[1].clone();
    let reply = batch_response(&request, "call-a", "mcp_ide-tools_lookup");
    let output = reply["output"].as_str().context("missing MCP excerpt")?;
    check_excerpt(output, &text, None)?;
    assert!(output.starts_with("〔始〕") && output.ends_with("〔終〕"));
    assert_eq!(
        user_inputs(&request),
        ["Look up xyz."],
        "unexpected steering prompt"
    );
    let contents = request["contents"].to_string();
    assert!(!contents.contains("〔中〕"), "steered full 240 KiB log");
    for marker in ["<truncated ", "output was truncated", "/output.txt"] {
        assert!(!contents.contains(marker), "agy spill: {marker}");
    }
    g.finish_pair()?;
    Ok(())
}

async fn answer_lookup_batch<'a>(
    g: &Fixture,
    keys: &[&str],
    mut output: impl FnMut(&str) -> &'a str,
) -> Result<Value> {
    let mut context = lookup_context();
    let mut pending: std::collections::HashSet<_> = keys.iter().copied().collect();
    let mut ids = std::collections::HashSet::new();
    // Siblings can arrive in one message or on successive turns.
    while !pending.is_empty() {
        let message = g.turn(&context, "toolUse").await?;
        let mut replies = Vec::new();
        for call in message["content"].as_array().unwrap() {
            assert_eq!(call["type"], "toolCall");
            assert_eq!(call["name"], "lookup");
            let id = call["id"].as_str().context("missing lookup id")?;
            assert!(ids.insert(id.to_owned()), "duplicate client id {id}");
            let key = call["arguments"]["key"].as_str().context("missing key")?;
            assert!(pending.remove(key), "unexpected or repeated lookup {key}");
            replies.push(tool_result(id, "lookup", output(key)));
        }
        assert!(!replies.is_empty(), "missing batch sibling");
        let messages = context["messages"].as_array_mut().unwrap();
        messages.push(message);
        messages.extend(replies);
    }
    g.turn(&context, "stop").await
}

fn sized_log(kib: usize, middle: &str) -> String {
    const STATUS: &str = "\n[exit code 23]";
    let head = "東京".repeat(kib * 1024 / 2 / "東京".len());
    let mut text = format!("log {kib}: {head}{middle}");
    let remaining = kib * 1024 - text.len() - STATUS.len();
    text.push_str(&"大阪".repeat(remaining / "大阪".len()));
    text.push_str(&"x".repeat(remaining % "大阪".len()));
    text.push_str(STATUS);
    text
}

fn check_excerpt(output: &str, original: &str, local: Option<&str>) -> Result<()> {
    assert!(output.len() <= 8192, "{} inline bytes", output.len());
    let (head, rest) = output
        .split_once("[... omitted ")
        .context("missing count")?;
    let (count, rest) = rest
        .split_once(" bytes; full output: ")
        .context("missing recovery pointer")?;
    let (path, tail) = rest.split_once(" ...]").context("incomplete pointer")?;
    if let Some(local) = local {
        assert!(output.contains(local), "lost the original omp log pointer");
    }
    if path.starts_with("local://") {
        assert_eq!(Some(path), local);
    } else {
        assert!(Path::new(path).is_absolute(), "{path}");
        assert!(fs::read(path)? == original.as_bytes(), "bad spill: {path}");
    }
    let head = head.trim_end_matches('\n');
    let tail = tail.trim_start_matches('\n');
    let tail = local
        .and_then(|uri| tail.strip_prefix(uri))
        .unwrap_or(tail)
        .trim_start_matches('\n');
    assert!(head.contains("東京") && original.starts_with(head));
    assert!(tail.contains("大阪") && original.ends_with(tail));
    assert_eq!(
        count.parse::<usize>()?,
        original.len() - head.len() - tail.len()
    );
    Ok(())
}

#[tokio::test]
async fn mcp_medium_results_keep_utf8_and_recovery_pointers_without_steering() -> Result<()> {
    let logs = [
        ("twelve", sized_log(12, "private middle"), None),
        (
            "thirty-two",
            sized_log(32, "[raw output: local://72.log]"),
            Some("local://72.log"),
        ),
        (
            "hundred",
            sized_log(100, "over-46k middle [raw output: local://99.log]"),
            Some("local://99.log"),
        ),
        ("exact", sized_log(8, "unchanged sibling"), None),
    ];
    let keys = logs.each_ref().map(|(key, ..)| *key);
    let g = Fixture::start(move |n| match n {
        1 => finished("STOP", &keys.map(|key| keyed_lookup(key, key))),
        _ => text_response("Logs received."),
    })
    .await?;
    answer_lookup_batch(&g, &keys, |key| {
        &logs.iter().find(|row| row.0 == key).unwrap().1
    })
    .await?;
    // Read host pointers while the worker still owns its temporary directory.
    let request = g.cloud.lock().unwrap().requests[1].clone();
    assert_eq!(responses(&request).count(), logs.len());
    for (key, original, local) in logs {
        let reply = batch_response(&request, key, "mcp_ide-tools_lookup");
        let output = reply["output"].as_str().context("missing inline output")?;
        if original.len() == 8192 {
            assert!(output == original, "changed the 8 KiB sibling");
        } else {
            check_excerpt(output, &original, local)?;
        }
    }
    assert_eq!(
        user_inputs(&request),
        ["Look up xyz."],
        "unexpected steering prompt"
    );
    let contents = request["contents"].to_string();
    assert!(!contents.contains("private middle"), "steered full log");
    assert!(!contents.contains("over-46k middle"), "steered >46 KiB log");
    for marker in ["<truncated ", "output was truncated", "/output.txt"] {
        assert!(!contents.contains(marker), "agy spill: {marker}");
    }
    g.finish_pair()?;
    Ok(())
}

#[tokio::test]
async fn mcp_oversized_first_result_preserves_its_batch_sibling_and_tail() -> Result<()> {
    const TAIL: &str = "end of oversized record";
    const SIBLING: &str = "sibling record: 2031";
    let large = format!("{}{TAIL}", "x".repeat(55 * 1024 - TAIL.len()));
    let g = Fixture::start(|n| match n {
        1 => finished(
            "STOP",
            &[lookup_part("call-a"), keyed_lookup("call-b", "abc")],
        ),
        _ => text_response("Both records received."),
    })
    .await?;
    let mut outputs = [large.as_str(), SIBLING].into_iter();
    let completed = timeout(
        Duration::from_secs(15),
        answer_lookup_batch(&g, &["xyz", "abc"], |_| outputs.next().unwrap()),
    )
    .await;
    let answer = completed.context("stalled on oversized result in a batch")??;
    assert_eq!(answer["content"][0]["text"], "Both records received.");
    // Verify host spill file while the worker still owns its temporary directory.
    let request = g.cloud.lock().unwrap().requests[1].clone();
    assert_eq!(
        user_inputs(&request),
        ["Look up xyz."],
        "unexpected steering prompt for 55 KiB text result"
    );
    let first = batch_response(&request, "call-a", "mcp_ide-tools_lookup")["output"]
        .as_str()
        .context("missing first batch excerpt")?;
    assert!(first.len() <= 8192, "{} inline bytes", first.len());
    assert!(first.ends_with(TAIL), "lost tail in 55 KiB excerpt");
    let (_, rest) = first
        .split_once(" bytes; full output: ")
        .context("missing recovery pointer")?;
    let (path, _) = rest.split_once(" ...]").context("incomplete pointer")?;
    assert!(Path::new(path).is_absolute(), "{path}");
    assert!(
        fs::read(path)? == large.as_bytes(),
        "bad 55 KiB spill: {path}"
    );
    let second = batch_response(&request, "call-b", "mcp_ide-tools_lookup")["output"]
        .as_str()
        .context("missing sibling output")?;
    assert_eq!(second, SIBLING, "missing or altered sibling result");
    g.finish_pair()?;
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn non_excerptable_lookup_result_steers_in_full_on_the_same_cascade() -> Result<()> {
    use std::os::unix::fs::PermissionsExt;

    struct RestorePermissions(PathBuf);
    impl Drop for RestorePermissions {
        fn drop(&mut self) {
            let _ = fs::set_permissions(&self.0, fs::Permissions::from_mode(0o700));
        }
    }

    let g = Fixture::start(|n| match n {
        1 => lookup("call-a", "STOP"),
        2 => finished("STOP", &[keyed_lookup("call-b", "second")]),
        _ => text_response(format!("chunk {n}")),
    })
    .await?;
    // Turn 1: get an excerpted result so we can locate worker.dir.
    let first_log = sized_log(12, "discover dir");
    let mut context = with_lookup_result(&g, &first_log).await?;
    let second_call = g.turn(&context, "toolUse").await?;
    let worker_dir = {
        let req = g.cloud.lock().unwrap().requests[1].clone();
        let out = batch_response(&req, "call-a", "mcp_ide-tools_lookup")["output"]
            .as_str()
            .context("missing initial excerpt")?
            .to_owned();
        let (_, rest) = out
            .split_once(" bytes; full output: ")
            .context("missing spill path")?;
        let (path, _) = rest.split_once(" ...]").context("incomplete spill path")?;
        Path::new(path)
            .parent()
            .context("missing worker dir")?
            .to_path_buf()
    };
    // Make worker.dir read-only so excerpt() cannot create result-*.log.
    // Subdirectories (antigravity-cli/) remain writable for agy.
    let _restore = RestorePermissions(worker_dir.clone());
    fs::set_permissions(&worker_dir, fs::Permissions::from_mode(0o500))?;
    let id = second_call["content"][0]["id"]
        .as_str()
        .context("missing second lookup id")?
        .to_owned();
    let text = large_input();
    context["messages"]
        .as_array_mut()
        .unwrap()
        .extend([second_call, tool_result(&id, "lookup", &text)]);
    let answer = g.turn(&context, "stop").await?;
    drop(_restore);
    let requests = g.finish_session()?;
    assert!(
        requests.len() >= 3,
        "expected steering fallback continuation, got {} requests",
        requests.len()
    );
    assert_eq!(
        answer["content"],
        json!([{"type":"text","text":format!("chunk {}", requests.len())}])
    );
    let last = requests.last().unwrap();
    let steered_chunks = user_inputs(last)
        .into_iter()
        .filter(|s| s.starts_with("Client input "))
        .count();
    assert!(
        steered_chunks >= 2,
        "expected multi-chunk steering, got {steered_chunks} chunks"
    );
    let mcp_placeholder = batch_response(last, "call-b", "mcp_ide-tools_lookup")["output"]
        .as_str()
        .context("missing call-b placeholder")?;
    assert!(
        mcp_placeholder.contains("Full tool result supplied separately in the client input"),
        "unexpected MCP output: {mcp_placeholder}"
    );
    let received: String = user_inputs(last)
        .into_iter()
        .map(|s| s.trim_matches(|ch: char| ch.is_ascii()))
        .collect();
    assert!(
        received == text,
        "steered UTF-8 mismatch: {} of {} bytes",
        received.len(),
        text.len()
    );
    Ok(())
}

#[tokio::test]
async fn oversized_tool_image_steers_via_acp_on_the_same_cascade() -> Result<()> {
    use base64::Engine;
    const PNG_A: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGNgYGAAAAAEAAH2FzhVAAAAAElFTkSuQmCC";
    let raw = base64::engine::general_purpose::STANDARD.decode(PNG_A)?;
    let mut crc = 0xffff_ffffu32;
    let pad = 64 * 1024usize;
    let mut chunk = Vec::with_capacity(4 + pad);
    chunk.extend_from_slice(b"tEXt");
    chunk.extend_from_slice(b"k\0");
    chunk.resize(4 + pad, b'x');
    for &b in &chunk {
        crc ^= u32::from(b);
        for _ in 0..8 {
            crc = if crc & 1 != 0 {
                (crc >> 1) ^ 0xedb8_8320
            } else {
                crc >> 1
            };
        }
    }
    let mut png = raw[..raw.len() - 12].to_vec();
    png.extend_from_slice(&(pad as u32).to_be_bytes());
    png.extend_from_slice(&chunk);
    png.extend_from_slice(&(!crc).to_be_bytes());
    png.extend_from_slice(&raw[raw.len() - 12..]);
    let b64 = base64::engine::general_purpose::STANDARD.encode(png);

    let g = Fixture::start(|n| match n {
        1 => lookup("call-a", "STOP"),
        _ => text_response("Image received."),
    })
    .await?;
    let mut context = lookup_context();
    let tool_msg = g.turn(&context, "toolUse").await?;
    let id = tool_msg["content"][0]["id"]
        .as_str()
        .context("missing lookup id")?
        .to_owned();
    let result = json!({
        "role": "toolResult",
        "toolCallId": id,
        "toolName": "lookup",
        "isError": false,
        "content": [
            {"type": "text", "text": "screenshot"},
            {"type": "image", "mimeType": "image/png", "data": b64}
        ]
    });
    context["messages"]
        .as_array_mut()
        .unwrap()
        .extend([tool_msg, result]);
    let answer = g.turn(&context, "stop").await?;
    assert_eq!(answer["content"][0]["text"], "Image received.");
    let requests = g.finish_session()?;
    let last = requests.last().unwrap();
    let placeholder = batch_response(last, "call-a", "mcp_ide-tools_lookup")["output"]
        .as_str()
        .context("missing MCP placeholder")?;
    assert!(
        placeholder.contains("Full tool result supplied separately in the client input"),
        "expected steering fallback for oversized inline image, got: {placeholder}"
    );
    assert!(
        parts(last).any(|p| p["inlineData"]["data"].as_str() == Some(b64.as_str())),
        "oversized inline image was not delivered intact via ACP steering"
    );
    Ok(())
}

#[tokio::test]
async fn mid_park_user_steer_chunks_large_input_while_keeping_mcp_result() -> Result<()> {
    let g = Fixture::start(|n| match n {
        1 => lookup("call-a", "STOP"),
        _ => text_response(format!("chunk {n}")),
    })
    .await?;
    let mut context = with_lookup_result(&g, "matched xyz").await?;
    let text = large_input();
    context["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role": "user", "content": text}));
    let answer = g.turn(&context, "stop").await?;
    let requests = g.finish_session()?;
    assert!(
        requests.len() >= 2,
        "expected mid-park user steering continuation, got {} requests",
        requests.len()
    );
    assert_eq!(
        answer["content"],
        json!([{"type":"text","text":format!("chunk {}", requests.len())}])
    );
    let last = requests.last().unwrap();
    let steered_chunks = user_inputs(last)
        .into_iter()
        .filter(|s| s.starts_with("Client input "))
        .count();
    assert!(
        steered_chunks >= 2,
        "expected multi-chunk user steering, got {steered_chunks} chunks"
    );
    assert_eq!(
        batch_response(last, "call-a", "mcp_ide-tools_lookup")["output"],
        "matched xyz"
    );
    let received: String = user_inputs(last)
        .into_iter()
        .map(|s| s.trim_matches(|ch: char| ch.is_ascii()))
        .collect();
    assert!(
        received == text,
        "steered user input mismatch: {} of {} bytes",
        received.len(),
        text.len()
    );
    Ok(())
}

#[tokio::test]
async fn completed_subagent_fanout_does_not_evict_primary_parent() -> Result<()> {
    let g = Fixture::start(|_| text_response("Counted.")).await?;
    let mut parent = json!({"messages":[{"role":"user","content":"Start parent."}]});
    let main_opts = json!({"sessionId":"main-parent"});
    let first = g
        .turn_with_options(&parent, "stop", main_opts.clone())
        .await?;

    // Run 50 completed subagent workers (> IDLE_LIMIT = 48) in concurrent batches of 10.
    let child = json!({"messages":[{"role":"user","content":"Subagent work."}]});
    for batch in 0..5 {
        let base = batch * 10 + 1;
        let sub = |offset: usize| {
            g.turn_with_options(
                &child,
                "stop",
                json!({"sessionId":format!("main-parent/child-{}", base + offset)}),
            )
        };
        let (r0, r1, r2, r3, r4, r5, r6, r7, r8, r9) = tokio::join!(
            sub(0),
            sub(1),
            sub(2),
            sub(3),
            sub(4),
            sub(5),
            sub(6),
            sub(7),
            sub(8),
            sub(9),
        );
        for res in [r0, r1, r2, r3, r4, r5, r6, r7, r8, r9] {
            assert_eq!(res?["content"][0]["text"], "Counted.");
        }
    }

    parent["messages"]
        .as_array_mut()
        .unwrap()
        .extend([first, json!({"role":"user","content":"Parent still warm?"})]);
    g.turn_with_options(&parent, "stop", main_opts).await?;
    let requests = g.finish();
    assert_eq!(
        prompt(resumed_after_wave(&requests)),
        Some("Parent still warm?")
    );
    Ok(())
}

#[tokio::test]
async fn cold_replay_elides_only_large_reads_repeated_verbatim() -> Result<()> {
    let g = Fixture::start(|_| text_response("Reviewed.")).await?;
    let old_body = format!("OLD_READ_V1_{}", "a".repeat(5000));
    let new_body = format!("NEW_READ_V2_{}", "b".repeat(5000));
    let read = client_tool("read", json!({"path":{"type":"string"}}), &["path"]);
    let context = json!({
        "tools": [read],
        "messages": [
            {"role":"user","content":"Inspect src/lib.rs."},
            {"role":"assistant","content":[{"type":"toolCall","id":"r1","name":"read","arguments":{"path":"src/lib.rs:1-50"}}]},
            {"role":"toolResult","toolCallId":"r1","toolName":"read","isError":false,"content":[{"type":"text","text":old_body}]},
            {"role":"assistant","content":[{"type":"toolCall","id":"r2","name":"read","arguments":{"path":"src/lib.rs:1-50"}}]},
            {"role":"toolResult","toolCallId":"r2","toolName":"read","isError":false,"content":[{"type":"text","text":new_body}]},
            {"role":"assistant","content":[{"type":"toolCall","id":"r3","name":"read","arguments":{"path":"src/lib.rs:1-50"}}]},
            {"role":"toolResult","toolCallId":"r3","toolName":"read","isError":false,"content":[{"type":"text","text":new_body}]},
            {"role":"assistant","content":[{"type":"text","text":"Checked both."}]},
            {"role":"user","content":"Summarize."}
        ]
    });
    let answer = g.turn(&context, "stop").await?;
    assert_eq!(answer["content"][0]["text"], "Reviewed.");
    let requests = g.finish();
    assert_eq!(requests.len(), 1);
    let payload = requests[0]["contents"].to_string();
    assert!(
        payload.contains("OLD_READ_V1_"),
        "a changed read replaced the earlier version"
    );
    assert!(
        payload.contains("identical to the later read id=r3"),
        "missing omission marker"
    );
    assert_eq!(payload.matches("NEW_READ_V2_").count(), 1);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn side_conversation_honors_idle_ttl() -> Result<()> {
    async fn idle(seconds: u64) {
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(seconds)).await;
        tokio::time::resume();
    }

    // With --idle-ttl-secs=0, :side:conversation: expires immediately
    // (proving it uses idle_ttl rather than a hardcoded 155s TTL).
    let expired = Fixture::start_configured(
        |n| match n {
            1 => text_response("Side turn 1."),
            _ => text_response("Side turn 2."),
        },
        vec!["--idle-ttl-secs=0".into()],
    )
    .await?;
    let side_opts = json!({"sessionId": "ttl-parent:side:conversation:btw:9:0"});
    let mut ctx = json!({"messages": [{"role": "user", "content": "Side question 1."}]});
    let r1 = expired
        .turn_with_options(&ctx, "stop", side_opts.clone())
        .await?;
    ctx["messages"].as_array_mut().unwrap().push(r1);
    ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role": "user", "content": "Side question 2."}));
    let _r2 = expired
        .turn_with_options(&ctx, "stop", side_opts.clone())
        .await?;
    let expired_reqs = expired.finish();
    assert_eq!(expired_reqs.len(), 2);
    check_cold(
        &expired_reqs[0],
        &expired_reqs[1],
        &["Side question 1.", "Side turn 1.", "Side question 2."],
    );

    // With default idle_ttl (3600s), :side:conversation: stays warm past the 155s
    // anonymous TTL and expires once idle_ttl elapses.
    let warm = Fixture::start(|n| match n {
        1 => text_response("Side turn 1."),
        2 => text_response("Side turn 2."),
        _ => text_response("Side turn 3."),
    })
    .await?;
    let mut warm_ctx = json!({"messages": [{"role": "user", "content": "Side question 1."}]});
    let w1 = warm
        .turn_with_options(&warm_ctx, "stop", side_opts.clone())
        .await?;
    warm_ctx["messages"].as_array_mut().unwrap().push(w1);
    idle(160).await;
    warm_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role": "user", "content": "Side question 2."}));
    let w2 = warm
        .turn_with_options(&warm_ctx, "stop", side_opts.clone())
        .await?;
    warm_ctx["messages"].as_array_mut().unwrap().push(w2);
    idle(3601).await;
    warm_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role": "user", "content": "Side question 3."}));
    let _w3 = warm.turn_with_options(&warm_ctx, "stop", side_opts).await?;
    let warm_reqs = warm.finish();
    assert_eq!(warm_reqs.len(), 3);
    assert_eq!(
        warm_reqs[0]["labels"]["cascade_id"],
        warm_reqs[1]["labels"]["cascade_id"]
    );
    assert_eq!(
        user_inputs(&warm_reqs[1]),
        ["Side question 1.", "Side question 2."]
    );
    check_cold(
        &warm_reqs[1],
        &warm_reqs[2],
        &[
            "Side question 1.",
            "Side turn 1.",
            "Side question 2.",
            "Side turn 2.",
            "Side question 3.",
        ],
    );
    Ok(())
}

#[tokio::test]
async fn client_abort_salvages_warm_worker_without_cold_replay() -> Result<()> {
    let (entered_tx, mut entered_rx) = mpsc::channel(1);
    let g = Fixture::start(move |n| match n {
        1 => text_response("First warm answer."),
        2 => {
            let (hold, body) = oneshot::channel::<Bytes>();
            entered_tx.try_send(hold).unwrap();
            let thought = json!({"response":{"candidates":[{
                "content":{"role":"model","parts":[{"thought":true,"text":"Draft thinking before ESC"}]}
            }]}});
            let prefix = futures_util::stream::once(async move {
                Ok::<_, std::io::Error>(Bytes::from(format!("data: {thought}\n\n")))
            });
            let tail = futures_util::stream::once(async move {
                match body.await {
                    Ok(b) => Ok(b),
                    Err(_) => Ok(Bytes::new()),
                }
            });
            (
                [(CONTENT_TYPE, "text/event-stream")],
                Body::from_stream(futures_util::StreamExt::chain(prefix, tail)),
            )
                .into_response()
        }
        3 => text_response("Follow-up after ESC."),
        _ => text_response("Fourth turn still warm."),
    })
    .await?;

    let mut context = json!({"messages":[{"role":"user","content":"First question."}]});
    let first = g.turn(&context, "stop").await?;
    assert_eq!(first["content"][0]["text"], "First warm answer.");

    context["messages"].as_array_mut().unwrap().extend([
        first,
        json!({"role":"user","content":"Second question aborted."}),
    ]);
    let response = g.request(&context, json!({})).await?;
    assert_eq!(response.status(), StatusCode::OK);
    let mut hold = timeout(Duration::from_secs(20), entered_rx.recv())
        .await
        .context("agy never started second turn")?
        .context("missing hold sender")?;
    assert!(!hold.is_closed(), "stream ended before client abort");
    // Give agy a brief moment to ingest the thinking chunk before ESC.
    tokio::time::sleep(Duration::from_millis(50)).await;
    // Simulate client ESC by dropping the SSE body, then immediately send the
    // follow-up without sleeping so Pool::wait_cancelling synchronizes salvage.
    drop(response.into_body());
    context["messages"].as_array_mut().unwrap().extend([
        json!({"role":"assistant","content":[],"stopReason":"aborted"}),
        json!({"role":"user","content":"Third follow-up."}),
    ]);
    let third = g.turn(&context, "stop").await?;
    assert_eq!(third["content"][0]["text"], "Follow-up after ESC.");
    timeout(Duration::from_secs(10), hold.closed())
        .await
        .context("session/cancel did not close the aborted upstream stream")?;

    context["messages"]
        .as_array_mut()
        .unwrap()
        .extend([third, json!({"role":"user","content":"Fourth question."})]);
    let fourth = g.turn(&context, "stop").await?;
    assert_eq!(fourth["content"][0]["text"], "Fourth turn still warm.");

    let requests = g.finish();
    assert_eq!(requests.len(), 4);
    let cascade = requests[0]["labels"]["cascade_id"].as_str().unwrap();
    let session_id = &requests[0]["sessionId"];
    for (i, req) in requests.iter().enumerate() {
        assert_eq!(
            req["labels"]["cascade_id"], cascade,
            "request {i} lost warm cascade_id"
        );
        assert_eq!(
            &req["sessionId"], session_id,
            "request {i} lost warm sessionId"
        );
    }
    assert_eq!(prompt(&requests[2]), Some("Third follow-up."));
    assert!(
        !requests[2]["contents"]
            .to_string()
            .contains("Draft thinking before ESC"),
        "aborted thinking leaked into salvaged session"
    );
    assert_eq!(prompt(&requests[3]), Some("Fourth question."));
    Ok(())
}

#[tokio::test]
async fn transient_upstream_error_salvages_warm_worker_for_retry() -> Result<()> {
    let g = Fixture::start(|n| match n {
        1 => text_response("Initial warm reply."),
        2 => failure(
            StatusCode::TOO_MANY_REQUESTS,
            "RESOURCE_EXHAUSTED",
            "Individual quota reached.\nResets in twelve minutes.",
        ),
        3 => text_response("Recovered on retry."),
        _ => text_response("Subsequent warm reply."),
    })
    .await?;

    let mut context = json!({"messages":[{"role":"user","content":"Initial question."}]});
    let first = g.turn(&context, "stop").await?;
    assert_eq!(first["content"][0]["text"], "Initial warm reply.");

    context["messages"].as_array_mut().unwrap().extend([
        first,
        json!({"role":"user","content":"Retryable question."}),
    ]);
    let error = g.turn(&context, "error").await?;
    assert_eq!(error["errorStatus"], 429, "{error}");

    // Retry the exact same request after 429: must reuse the live worker.
    let recovered = g.turn(&context, "stop").await?;
    assert_eq!(recovered["content"][0]["text"], "Recovered on retry.");

    context["messages"].as_array_mut().unwrap().extend([
        recovered,
        json!({"role":"user","content":"Next question after recovery."}),
    ]);
    let next = g.turn(&context, "stop").await?;
    assert_eq!(next["content"][0]["text"], "Subsequent warm reply.");

    let requests = g.finish();
    assert_eq!(requests.len(), 4);
    let cascade = requests[0]["labels"]["cascade_id"].as_str().unwrap();
    let session_id = &requests[0]["sessionId"];
    for (i, req) in requests.iter().enumerate() {
        assert_eq!(
            req["labels"]["cascade_id"], cascade,
            "request {i} lost warm cascade_id"
        );
        assert_eq!(
            &req["sessionId"], session_id,
            "request {i} lost warm sessionId"
        );
    }
    let retry_contents = requests[2]["contents"].to_string();
    assert_eq!(
        retry_contents.matches("Retryable question.").count(),
        1,
        "retry duplicated the user prompt or cold-replayed: {retry_contents}"
    );
    assert_eq!(prompt(&requests[3]), Some("Next question after recovery."));
    Ok(())
}

#[tokio::test]
async fn divergent_abort_without_state_dir_drops_worker_and_replays() -> Result<()> {
    let (entered_tx, mut entered_rx) = mpsc::channel(1);
    let g = Fixture::start(move |n| match n {
        1 => text_response("Ephemeral first answer."),
        2 => finished(
            "STOP",
            &[json!({"functionCall":{"id":"div-2","name":"nonexistent_builtin","args":{}}})],
        ),
        3 => {
            let (hold, body) = oneshot::channel::<Bytes>();
            entered_tx.try_send(hold).unwrap();
            (
                [(CONTENT_TYPE, "text/event-stream")],
                Body::from_stream(futures_util::stream::once(body)),
            )
                .into_response()
        }
        _ => text_response("Cold replay after divergent abort."),
    })
    .await?;

    let mut context = json!({"messages":[{"role":"user","content":"First prompt."}]});
    let first = g.turn(&context, "stop").await?;
    assert_eq!(first["content"][0]["text"], "Ephemeral first answer.");
    context["messages"]
        .as_array_mut()
        .unwrap()
        .extend([first, json!({"role":"user","content":"Divergent prompt."})]);

    let response = g.request(&context, json!({})).await?;
    assert_eq!(response.status(), StatusCode::OK);
    let mut hold = timeout(Duration::from_secs(20), entered_rx.recv())
        .await
        .context("agy never reached second generation after tool step")?
        .context("missing hold sender")?;
    assert!(!hold.is_closed(), "stream ended before client abort");
    drop(response.into_body());
    timeout(Duration::from_secs(10), hold.closed())
        .await
        .context("abort did not close upstream stream")?;

    context["messages"].as_array_mut().unwrap().extend([
        json!({"role":"assistant","content":[],"stopReason":"aborted"}),
        json!({"role":"user","content":"Follow-up after divergent abort."}),
    ]);
    let done = g.turn(&context, "stop").await?;
    assert_eq!(
        done["content"][0]["text"],
        "Cold replay after divergent abort."
    );

    let requests = g.finish();
    assert_eq!(requests.len(), 4);
    check_fork_envelope(&requests[0], &requests[3]);
    assert!(
        requests[3]["contents"]
            .as_array()
            .unwrap()
            .starts_with(requests[0]["contents"].as_array().unwrap()),
        "lost native Turn 1 prefix on divergent abort fork"
    );
    let contents = requests[3]["contents"].to_string();
    for item in [
        "First prompt.",
        "Ephemeral first answer.",
        "Divergent prompt.",
        "Follow-up after divergent abort.",
    ] {
        assert_eq!(contents.matches(item).count(), 1, "lost or repeated {item}");
    }
    assert!(
        !requests[3]["contents"]
            .to_string()
            .contains("nonexistent_builtin"),
        "divergent tool step leaked into cold replay"
    );
    Ok(())
}

async fn start_with_sandbox(
    sandbox: bool,
    mut extra: Vec<OsString>,
    reply: impl Fn(usize) -> Response + Send + 'static,
) -> Result<Fixture> {
    extra.push(format!("--unsafe={}", usize::from(!sandbox)).into());
    let cloud = Cloud {
        flags: &[AGENT, MCP],
        requests: Vec::new(),
        oauth_token: None,
        reply: Box::new(reply),
    };
    let app = Router::new().fallback(post(cloud_code));
    Fixture::with_cloud(cloud, app, "--acp-fixture-port", extra).await
}

#[tokio::test]
#[ignore = "requires working bubblewrap"]
async fn warm_fork_from_live_idle_worker_preserves_session_id_and_parent_independence() -> Result<()>
{
    let g = start_with_sandbox(true, vec![], |n| match n {
        1 => lookup("call-a", "STOP"),
        2 => text_response("Parent turn 1 done."),
        3 => text_response("Side answer 1."),
        4 => text_response("Side answer 2."),
        5 => text_response("Nested side answer."),
        6 => text_response("Second side answer."),
        _ => text_response("Parent turn 2 done."),
    })
    .await?;

    let parent_opts = json!({"sessionId": "parent-main"});
    let side_opts = json!({"sessionId": "parent-main:side:conversation:1"});
    let mut parent_ctx = lookup_context();
    let tool = g
        .turn_with_options(&parent_ctx, "toolUse", parent_opts.clone())
        .await?;
    answer_tool(
        &mut parent_ctx,
        tool,
        "lookup",
        &json!({"key": "xyz"}),
        "Original record",
    )?;
    let parent_done = g
        .turn_with_options(&parent_ctx, "stop", parent_opts.clone())
        .await?;
    assert_eq!(parent_done["content"][0]["text"], "Parent turn 1 done.");
    parent_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(parent_done);

    let mut side_ctx = parent_ctx.clone();
    side_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role": "user", "content": "Side question about the record?"}));
    let side_1 = g
        .turn_with_options(&side_ctx, "stop", side_opts.clone())
        .await?;
    assert_eq!(side_1["content"][0]["text"], "Side answer 1.");
    assert_eq!(billed(&side_1), [200, 4800, 13, 5013]);

    side_ctx["messages"].as_array_mut().unwrap().extend([
        side_1,
        json!({"role": "user", "content": "Side follow-up?"}),
    ]);
    let side_2 = g.turn_with_options(&side_ctx, "stop", side_opts).await?;
    assert_eq!(side_2["content"][0]["text"], "Side answer 2.");
    assert_eq!(billed(&side_2), [200, 4800, 13, 5013]);
    let mut nested_side_ctx = side_ctx.clone();
    nested_side_ctx["messages"].as_array_mut().unwrap().extend([
        side_2,
        json!({"role": "user", "content": "Nested side question?"}),
    ]);
    let nested_side = g
        .turn_with_options(
            &nested_side_ctx,
            "stop",
            json!({"sessionId": "parent-main:side:conversation:3"}),
        )
        .await?;
    assert_eq!(nested_side["content"][0]["text"], "Nested side answer.");
    assert_eq!(billed(&nested_side), [200, 4800, 13, 5013]);

    let mut second_side_ctx = parent_ctx.clone();
    second_side_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role": "user", "content": "Second side question?"}));
    let second_side = g
        .turn_with_options(
            &second_side_ctx,
            "stop",
            json!({"sessionId": "parent-main:side:conversation:2"}),
        )
        .await?;
    assert_eq!(second_side["content"][0]["text"], "Second side answer.");
    assert_eq!(billed(&second_side), [200, 4800, 13, 5013]);

    parent_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role": "user", "content": "Parent follow-up?"}));
    let parent_2 = g
        .turn_with_options(&parent_ctx, "stop", parent_opts)
        .await?;
    assert_eq!(parent_2["content"][0]["text"], "Parent turn 2 done.");
    assert_eq!(billed(&parent_2), [200, 4800, 13, 5013]);

    let requests = g.finish();
    assert_eq!(requests.len(), 7);
    let cascade = requests[0]["labels"]["cascade_id"].as_str().unwrap();
    let gemini_session = requests[0]["sessionId"].as_str().unwrap();
    assert!(gemini_session.parse::<i64>().is_ok(), "{gemini_session}");
    for (i, req) in requests.iter().enumerate() {
        assert_eq!(req["labels"]["cascade_id"], cascade, "req {i} cascade_id");
        assert_eq!(req["sessionId"], gemini_session, "req {i} sessionId");
    }
    let request_ids = requests
        .iter()
        .map(|req| req["labels"]["request_id"].as_str().unwrap())
        .collect::<std::collections::HashSet<_>>();
    assert_eq!(
        request_ids.len(),
        requests.len(),
        "generation request ID collided"
    );
    assert_ne!(
        requests[0]["labels"]["trajectory_id"],
        requests[2]["labels"]["trajectory_id"]
    );
    assert_ne!(
        requests[0]["labels"]["trajectory_id"],
        requests[4]["labels"]["trajectory_id"]
    );
    assert_ne!(
        requests[2]["labels"]["trajectory_id"],
        requests[4]["labels"]["trajectory_id"]
    );
    assert_ne!(
        requests[0]["labels"]["trajectory_id"],
        requests[5]["labels"]["trajectory_id"]
    );
    assert_ne!(
        requests[2]["labels"]["trajectory_id"],
        requests[5]["labels"]["trajectory_id"]
    );
    assert_ne!(
        requests[4]["labels"]["trajectory_id"],
        requests[5]["labels"]["trajectory_id"]
    );
    assert_eq!(
        requests[2]["labels"]["trajectory_id"], requests[3]["labels"]["trajectory_id"],
        "clone continuation changed its trajectory"
    );
    for (i, req) in requests.iter().enumerate() {
        assert_eq!(req["tools"], requests[0]["tools"], "req {i} tools");
        assert_eq!(
            req["systemInstruction"], requests[0]["systemInstruction"],
            "req {i} system instruction"
        );
    }
    for idx in [2, 5] {
        assert!(
            requests[idx]["contents"]
                .as_array()
                .unwrap()
                .starts_with(requests[0]["contents"].as_array().unwrap()),
            "clone request {idx} changed the parent contents prefix"
        );
    }
    assert!(
        requests[3]["contents"]
            .as_array()
            .unwrap()
            .starts_with(requests[2]["contents"].as_array().unwrap()),
        "clone-of-clone changed its parent's contents prefix"
    );
    assert!(
        requests[4]["contents"]
            .as_array()
            .unwrap()
            .starts_with(requests[3]["contents"].as_array().unwrap()),
        "clone-of-clone changed its parent's contents prefix"
    );

    // Fork Turn 1 cloned the DB and loaded the same cascade without replaying history.
    let fork_req1 = &requests[2];
    assert_eq!(
        user_inputs(fork_req1),
        ["Look up xyz.", "Side question about the record?"]
    );
    check_lookup_response(fork_req1, "Original record");
    let fork_prompt1 = user_inputs(fork_req1)[1];
    assert!(
        !fork_prompt1.contains("Original record"),
        "replayed tool output"
    );
    assert!(
        !fork_prompt1.contains("Parent turn 1 done."),
        "replayed parent answer"
    );
    // Fork Turn 2 stayed warm on the fork's own worker.
    let fork_req2 = &requests[3];
    assert_eq!(
        user_inputs(fork_req2),
        [
            "Look up xyz.",
            "Side question about the record?",
            "Side follow-up?"
        ]
    );

    // Parent Turn 2 continued independently on its own worker with zero fork leakage.
    let parent_req2 = &requests[6];
    assert_eq!(
        user_inputs(parent_req2),
        ["Look up xyz.", "Parent follow-up?"]
    );
    let parent_contents = parent_req2["contents"].to_string();
    for leaked in [
        "Side question",
        "Side answer",
        "Side follow-up",
        "Second side",
        "Nested side",
    ] {
        assert!(
            !parent_contents.contains(leaked),
            "fork leaked into parent: {leaked}"
        );
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires working bubblewrap"]
async fn warm_fork_text_only_preserves_full_tool_menu_and_blocks_tool_calls() -> Result<()> {
    let g = start_with_sandbox(true, vec![], |n| match n {
        1 => lookup("call-a", "STOP"),
        2 => text_response("Lookup finished."),
        3 => text_response("Text-only summary."),
        4 => finished("STOP", &[keyed_lookup("call-blocked", "nope")]),
        _ => text_response("Parent continues cleanly."),
    })
    .await?;

    let parent_opts = json!({"sessionId": "parent-tools"});
    let mut parent_ctx = lookup_context();
    let tool = g
        .turn_with_options(&parent_ctx, "toolUse", parent_opts.clone())
        .await?;
    answer_tool(
        &mut parent_ctx,
        tool,
        "lookup",
        &json!({"key": "xyz"}),
        "Record 173",
    )?;
    let parent_done = g
        .turn_with_options(&parent_ctx, "stop", parent_opts.clone())
        .await?;
    parent_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(parent_done);

    let mut btw_ctx = parent_ctx.clone();
    btw_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role": "user", "content": "Summarize without tools."}));
    let btw = g
        .turn_with_options(
            &btw_ctx,
            "stop",
            json!({"sessionId": "parent-tools:side:1", "toolChoice": "none"}),
        )
        .await?;
    assert_eq!(btw["content"][0]["text"], "Text-only summary.");

    let mut blocked_ctx = parent_ctx.clone();
    blocked_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role": "user", "content": "Try calling lookup anyway."}));
    let blocked = g
        .turn_with_options(
            &blocked_ctx,
            "error",
            json!({"sessionId": "parent-tools:side:2", "toolChoice": "none"}),
        )
        .await?;
    assert_eq!(blocked["content"], json!([]), "disabled tool reached omp");
    assert!(
        blocked["errorMessage"]
            .as_str()
            .is_some_and(|m| m.contains("toolChoice=none")),
        "{blocked}"
    );

    parent_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role": "user", "content": "Parent follow-up."}));
    let parent_next = g
        .turn_with_options(&parent_ctx, "stop", parent_opts)
        .await?;
    assert_eq!(
        parent_next["content"][0]["text"],
        "Parent continues cleanly."
    );

    let requests = g.finish();
    assert_eq!(requests.len(), 5);
    let cascade = requests[0]["labels"]["cascade_id"].as_str().unwrap();
    let gemini_session = requests[0]["sessionId"].as_str().unwrap();
    for (i, req) in requests.iter().enumerate() {
        assert_eq!(req["labels"]["cascade_id"], cascade, "req {i} cascade_id");
        assert_eq!(req["sessionId"], gemini_session, "req {i} sessionId");
        assert!(
            client_declarations(req).any(|d| d["name"] == "mcp_ide-tools_lookup"),
            "req {i} dropped full tool menu"
        );
    }
    let btw_inputs = user_inputs(&requests[2]);
    assert_eq!(btw_inputs.len(), 2);
    assert_eq!(btw_inputs[0], "Look up xyz.");
    assert!(btw_inputs[1].contains("Summarize without tools."));
    assert!(btw_inputs[1].contains("Respond with text only."));
    assert!(!btw_inputs[1].contains("Record 173"), "replayed history");
    assert!(
        !btw_inputs[1].contains("Lookup finished."),
        "replayed answer"
    );
    assert_eq!(
        user_inputs(&requests[4]),
        ["Look up xyz.", "Parent follow-up."]
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires working bubblewrap"]
async fn warm_fork_while_parent_parked_on_tool_use_clones_last_stop_snapshot() -> Result<()> {
    let g = start_with_sandbox(true, vec![], |n| match n {
        1 => lookup("call-a", "STOP"),
        2 => text_response("Turn 1 complete."),
        3 => finished("STOP", &[keyed_lookup("call-b", "abc")]),
        4 => text_response("Subagent answer."),
        5 => text_response("Side answer while parked."),
        _ => text_response("Turn 2 complete."),
    })
    .await?;

    let parent_opts = json!({"sessionId": "parked-parent"});
    let mut parent_ctx = lookup_context();
    let tool1 = g
        .turn_with_options(&parent_ctx, "toolUse", parent_opts.clone())
        .await?;
    answer_tool(
        &mut parent_ctx,
        tool1,
        "lookup",
        &json!({"key": "xyz"}),
        "First record",
    )?;
    let turn1_done = g
        .turn_with_options(&parent_ctx, "stop", parent_opts.clone())
        .await?;
    assert_eq!(turn1_done["content"][0]["text"], "Turn 1 complete.");
    parent_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(turn1_done);

    let stop_tip_ctx = parent_ctx.clone();

    // Parent begins Turn 2 and parks on a second tool call.
    parent_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role": "user", "content": "Now check second record."}));
    let tool2 = g
        .turn_with_options(&parent_ctx, "toolUse", parent_opts.clone())
        .await?;

    // Fork 1 (subagent with tools) clones while parent is parked on toolUse.
    let mut subagent_ctx = stop_tip_ctx.clone();
    subagent_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role": "user", "content": "Subagent question on first record?"}));
    let subagent = g
        .turn_with_options(
            &subagent_ctx,
            "stop",
            json!({"sessionId": "parked-parent/subagent-1"}),
        )
        .await?;
    assert_eq!(subagent["content"][0]["text"], "Subagent answer.");

    // Fork 2 (text_only side turn) also clones from the same Tier 2 snapshot while parent stays parked.
    let mut side_ctx = stop_tip_ctx;
    side_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role": "user", "content": "Quick side question?"}));
    let side = g
        .turn_with_options(
            &side_ctx,
            "stop",
            json!({"sessionId": "parked-parent:side:1", "toolChoice": "none"}),
        )
        .await?;
    assert_eq!(side["content"][0]["text"], "Side answer while parked.");

    // Parent answers its parked tool call and completes Turn 2 cleanly.
    answer_tool(
        &mut parent_ctx,
        tool2,
        "lookup",
        &json!({"key": "abc"}),
        "Second record",
    )?;
    let turn2_done = g
        .turn_with_options(&parent_ctx, "stop", parent_opts)
        .await?;
    assert_eq!(turn2_done["content"][0]["text"], "Turn 2 complete.");

    let requests = g.finish();
    assert_eq!(requests.len(), 6);
    let cascade = requests[0]["labels"]["cascade_id"].as_str().unwrap();
    let gemini_session = requests[0]["sessionId"].as_str().unwrap();
    for (i, req) in requests.iter().enumerate() {
        assert_eq!(req["labels"]["cascade_id"], cascade, "req {i} cascade_id");
        assert_eq!(req["sessionId"], gemini_session, "req {i} sessionId");
    }

    for (req, expected_prompt) in [
        (&requests[3], "Subagent question on first record?"),
        (
            &requests[4],
            "Quick side question?\nRespond with text only. Do not call any tools.",
        ),
    ] {
        assert_eq!(user_inputs(req), ["Look up xyz.", expected_prompt]);
        check_lookup_response(req, "First record");
        let contents = req["contents"].to_string();
        assert!(
            !contents.contains("Now check second record."),
            "fork observed parent's in-flight tool turn"
        );
    }

    // Parent resumed its parked tool call without seeing either fork.
    let parent_resumed = &requests[5];
    let result = batch_response(parent_resumed, "call-b", "mcp_ide-tools_lookup");
    assert_eq!(result, &json!({"output": "Second record"}));
    let parent_contents = parent_resumed["contents"].to_string();
    for leaked in ["Subagent", "Quick side question", "Side answer"] {
        assert!(!parent_contents.contains(leaked), "fork leaked: {leaked}");
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires working bubblewrap"]
async fn warm_fork_while_parent_is_busy_clones_last_stop_snapshot() -> Result<()> {
    let (started_tx, mut started_rx) = mpsc::channel::<oneshot::Sender<Bytes>>(1);
    let g = start_with_sandbox(true, vec![], move |n| match n {
        1 => text_response("Busy parent turn 1."),
        2 => {
            let (hold_tx, hold_rx) = oneshot::channel::<Bytes>();
            started_tx.try_send(hold_tx).unwrap();
            (
                [(CONTENT_TYPE, "text/event-stream")],
                Body::from_stream(futures_util::stream::once(hold_rx)),
            )
                .into_response()
        }
        _ => text_response("Fork completed while parent busy."),
    })
    .await?;

    let parent_opts = json!({"sessionId": "busy-parent"});
    let mut parent_ctx = json!({"messages": [{"role": "user", "content": "Initial busy prompt."}]});
    let first = g
        .turn_with_options(&parent_ctx, "stop", parent_opts.clone())
        .await?;
    assert_eq!(first["content"][0]["text"], "Busy parent turn 1.");
    parent_ctx["messages"].as_array_mut().unwrap().push(first);

    let mut fork_ctx = parent_ctx.clone();
    fork_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role": "user", "content": "Concurrent fork question?"}));

    parent_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role": "user", "content": "Slow parent turn 2."}));

    {
        // Start parent Turn 2 and wait until its upstream request is actively in flight.
        let parent_fut = g.turn_with_options(&parent_ctx, "stop", parent_opts);
        tokio::pin!(parent_fut);
        let hold_tx = tokio::select! {
            res = &mut parent_fut => anyhow::bail!("parent finished early: {res:?}"),
            tx = timeout(Duration::from_secs(20), started_rx.recv()) => {
                tx.context("timed out waiting for busy parent")?.context("missing hold channel")?
            }
        };

        // While parent is actively streaming (checked out, not in Pool.idle), run a fork.
        let fork_ans = g
            .turn_with_options(
                &fork_ctx,
                "stop",
                json!({"sessionId": "busy-parent:side:1"}),
            )
            .await?;
        assert_eq!(
            fork_ans["content"][0]["text"],
            "Fork completed while parent busy."
        );

        // Release parent Turn 2 so it finishes cleanly.
        let frame = json!({"response":{"candidates":[{
            "content":{"role":"model","parts":[{"text":"Busy parent turn 2."}]},
            "finishReason":"STOP"
        }],"usageMetadata":{"promptTokenCount":5000,"cachedContentTokenCount":4800,
            "candidatesTokenCount":13,"totalTokenCount":5013}}});
        let _ = hold_tx.send(Bytes::from(format!("data: {frame}\n\n")));
        let second = parent_fut.await?;
        assert_eq!(second["content"][0]["text"], "Busy parent turn 2.");
    }

    let requests = g.finish();
    assert_eq!(requests.len(), 3);
    let cascade = requests[0]["labels"]["cascade_id"].as_str().unwrap();
    let gemini_session = requests[0]["sessionId"].as_str().unwrap();
    for (i, req) in requests.iter().enumerate() {
        assert_eq!(req["labels"]["cascade_id"], cascade, "req {i} cascade_id");
        assert_eq!(req["sessionId"], gemini_session, "req {i} sessionId");
    }
    assert_eq!(
        user_inputs(&requests[2]),
        ["Initial busy prompt.", "Concurrent fork question?"]
    );
    assert!(
        !requests[2]["contents"]
            .to_string()
            .contains("Slow parent turn 2.")
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires working bubblewrap"]
async fn warm_fork_from_saved_checkpoint_works_across_restart_and_while_parent_holds_lease()
-> Result<()> {
    let state = tempfile::tempdir()?;
    let state_args = || vec!["--state-dir".into(), state.path().into()];

    let parent_fixture = start_with_sandbox(true, state_args(), |n| match n {
        1 => lookup("call-a", "STOP"),
        2 => text_response("Durable turn 1."),
        3 => finished("STOP", &[keyed_lookup("call-b", "abc")]),
        _ => text_response("Durable turn 2."),
    })
    .await?;

    let parent_opts = json!({"sessionId": "durable-parent"});
    let mut parent_ctx = lookup_context();
    let tool1 = parent_fixture
        .turn_with_options(&parent_ctx, "toolUse", parent_opts.clone())
        .await?;
    answer_tool(
        &mut parent_ctx,
        tool1,
        "lookup",
        &json!({"key": "xyz"}),
        "Persisted record",
    )?;
    let turn1_done = parent_fixture
        .turn_with_options(&parent_ctx, "stop", parent_opts.clone())
        .await?;
    parent_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(turn1_done);
    let tip1_ctx = parent_ctx.clone();

    // Parent enters Turn 2 and parks on toolUse while holding its checkpoint Lease flock.
    parent_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role": "user", "content": "Parent turn 2 tool check."}));
    let tool2 = parent_fixture
        .turn_with_options(&parent_ctx, "toolUse", parent_opts.clone())
        .await?;

    // A separate engine (empty in-memory pool) forks from the saved checkpoint
    // while the parent still holds the exclusive per-session Lease flock.
    let cross_proc =
        start_with_sandbox(true, state_args(), |_| text_response("Cross-proc fork ok.")).await?;
    let mut cross_ctx = tip1_ctx;
    cross_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role": "user", "content": "Cross-proc fork question?"}));
    let cross_ans = cross_proc
        .turn_with_options(&cross_ctx, "stop", json!({"sessionId": "cross-proc-fork"}))
        .await?;
    assert_eq!(cross_ans["content"][0]["text"], "Cross-proc fork ok.");
    let cross_reqs = cross_proc.finish();
    assert_eq!(cross_reqs.len(), 1);

    // Parent finishes Turn 2 and shuts down (updating its saved checkpoint to Turn 2).
    answer_tool(
        &mut parent_ctx,
        tool2,
        "lookup",
        &json!({"key": "abc"}),
        "Second persisted record",
    )?;
    let turn2_done = parent_fixture
        .turn_with_options(&parent_ctx, "stop", parent_opts)
        .await?;
    assert_eq!(turn2_done["content"][0]["text"], "Durable turn 2.");
    parent_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(turn2_done);
    let parent_reqs = parent_fixture.finish();
    assert_eq!(parent_reqs.len(), 4);

    // After full restart (empty in-memory pool), a new session forks from Turn 2's checkpoint.
    let post_restart = start_with_sandbox(true, state_args(), |_| {
        text_response("Post-restart fork ok.")
    })
    .await?;
    let mut restart_ctx = parent_ctx;
    restart_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role": "user", "content": "Post-restart fork question?"}));
    let restart_ans = post_restart
        .turn_with_options(
            &restart_ctx,
            "stop",
            json!({"sessionId": "post-restart-fork"}),
        )
        .await?;
    assert_eq!(restart_ans["content"][0]["text"], "Post-restart fork ok.");
    let restart_reqs = post_restart.finish();
    assert_eq!(restart_reqs.len(), 1);
    let parent_request_ids = parent_reqs
        .iter()
        .map(|req| req["labels"]["request_id"].as_str().unwrap())
        .collect::<std::collections::HashSet<_>>();
    assert!(
        !parent_request_ids.contains(cross_reqs[0]["labels"]["request_id"].as_str().unwrap()),
        "disk clone reused a parent generation request ID"
    );
    assert!(
        !parent_request_ids.contains(restart_reqs[0]["labels"]["request_id"].as_str().unwrap()),
        "post-restart clone reused a parent generation request ID"
    );

    let cascade = parent_reqs[0]["labels"]["cascade_id"].as_str().unwrap();
    let gemini_session = parent_reqs[0]["sessionId"].as_str().unwrap();

    // Cross-process fork (while parent held Lease flock) warm-cloned Turn 1 tip.
    assert_eq!(cross_reqs[0]["labels"]["cascade_id"], cascade);
    assert_eq!(cross_reqs[0]["sessionId"], gemini_session);
    assert_eq!(
        user_inputs(&cross_reqs[0]),
        ["Look up xyz.", "Cross-proc fork question?"]
    );
    check_lookup_response(&cross_reqs[0], "Persisted record");

    // Post-restart fork warm-cloned Turn 2 tip.
    assert_eq!(restart_reqs[0]["labels"]["cascade_id"], cascade);
    assert_eq!(restart_reqs[0]["sessionId"], gemini_session);
    assert_eq!(
        user_inputs(&restart_reqs[0]),
        [
            "Look up xyz.",
            "Parent turn 2 tool check.",
            "Post-restart fork question?"
        ]
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires working bubblewrap"]
async fn unsandboxed_mode_and_clone_errors_fall_back_cleanly_to_worker_launch() -> Result<()> {
    // Part A: unsandboxed (--unsafe) must never share a cascade_id across workers.
    let g = start_with_sandbox(false, vec![], |n| match n {
        1 => text_response("Unsandboxed parent turn 1."),
        2 => text_response("Unsandboxed fork answer."),
        _ => text_response("Unsandboxed parent turn 2."),
    })
    .await?;
    let parent_opts = json!({"sessionId": "unsandboxed-parent"});
    let mut ctx = json!({"messages": [{"role": "user", "content": "Start unsandboxed."}]});
    let first = g
        .turn_with_options(&ctx, "stop", parent_opts.clone())
        .await?;
    ctx["messages"].as_array_mut().unwrap().push(first);

    let mut fork_ctx = ctx.clone();
    fork_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role": "user", "content": "Unsandboxed fork?"}));
    let fork_ans = g
        .turn_with_options(
            &fork_ctx,
            "stop",
            json!({"sessionId": "unsandboxed-parent:side:conversation:1"}),
        )
        .await?;
    assert_eq!(fork_ans["content"][0]["text"], "Unsandboxed fork answer.");

    ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role": "user", "content": "Unsandboxed parent next."}));
    let second = g.turn_with_options(&ctx, "stop", parent_opts).await?;
    assert_eq!(second["content"][0]["text"], "Unsandboxed parent turn 2.");

    let reqs = g.finish();
    assert_eq!(reqs.len(), 3);
    assert_ne!(
        reqs[1]["labels"]["cascade_id"],
        reqs[0]["labels"]["cascade_id"]
    );
    assert_eq!(
        user_inputs(&reqs[1]),
        ["Start unsandboxed.", "Unsandboxed fork?"]
    );
    check_no_side_leak(&reqs[2], &["Unsandboxed fork?", "Unsandboxed fork answer."]);
    assert_eq!(
        reqs[2]["labels"]["cascade_id"],
        reqs[0]["labels"]["cascade_id"]
    );

    // Part B: corrupted saved checkpoint DB fails clone and falls back cleanly to Worker::launch.
    let state = tempfile::tempdir()?;
    let state_args = || vec!["--state-dir".into(), state.path().into()];
    let saved =
        start_with_sandbox(true, state_args(), |_| text_response("Saved parent reply.")).await?;
    let mut corrupt_ctx = json!({"messages": [{"role": "user", "content": "Save me."}]});
    let saved_ans = saved
        .turn_with_options(&corrupt_ctx, "stop", json!({"sessionId": "corrupt-parent"}))
        .await?;
    corrupt_ctx["messages"].as_array_mut().unwrap().extend([
        saved_ans,
        json!({"role": "user", "content": "Fork after corruption?"}),
    ]);
    let saved_reqs = saved.finish();

    // Corrupt only conversation.db so list_forks finds the manifest but restore_fork fails.
    let mut corrupted = false;
    for path in state_files(state.path())? {
        if path.file_name().is_some_and(|n| n == "conversation.db") {
            fs::write(&path, b"not a sqlite database")?;
            corrupted = true;
        }
    }
    assert!(corrupted, "missing persisted conversation.db");

    let fallback = start_with_sandbox(true, state_args(), |_| {
        text_response("Recovered via launch.")
    })
    .await?;
    let recovered = fallback
        .turn_with_options(&corrupt_ctx, "stop", json!({"sessionId": "corrupt-fork"}))
        .await?;
    assert_eq!(recovered["content"][0]["text"], "Recovered via launch.");
    let fallback_reqs = fallback.finish();
    assert_eq!(fallback_reqs.len(), 1);
    check_cold(
        &saved_reqs[0],
        &fallback_reqs[0],
        &["Save me.", "Saved parent reply.", "Fork after corruption?"],
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires working bubblewrap"]
async fn warm_fork_btw_while_parent_streaming_partial_assistant_clones_stop_snapshot() -> Result<()>
{
    let (started_tx, mut started_rx) = mpsc::channel::<oneshot::Sender<Bytes>>(1);
    let g = start_with_sandbox(true, vec![], move |n| match n {
        1 => text_response("Streaming parent turn 1."),
        2 => {
            let (hold_tx, hold_rx) = oneshot::channel::<Bytes>();
            started_tx.try_send(hold_tx).unwrap();
            (
                [(CONTENT_TYPE, "text/event-stream")],
                Body::from_stream(futures_util::stream::once(hold_rx)),
            )
                .into_response()
        }
        _ => text_response("Btw answer while streaming."),
    })
    .await?;

    let parent_opts = json!({"sessionId": "streaming-parent"});
    let mut parent_ctx =
        json!({"messages": [{"role": "user", "content": "Initial streaming prompt."}]});
    let first = g
        .turn_with_options(&parent_ctx, "stop", parent_opts.clone())
        .await?;
    assert_eq!(first["content"][0]["text"], "Streaming parent turn 1.");
    parent_ctx["messages"].as_array_mut().unwrap().push(first);

    // Parent begins Turn 2.
    parent_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role": "user", "content": "Long working prompt."}));

    // omp's #buildEphemeralSnapshot includes Turn 2's user prompt, partial streaming
    // assistant text, a developer reminder, and the /btw question.
    let mut btw_ctx = parent_ctx.clone();
    btw_ctx["messages"].as_array_mut().unwrap().extend([
        json!({"role": "assistant", "content": [{"type": "text", "text": "Halfway through analysis..."}]}),
        json!({"role": "developer", "content": "Side-channel reminder."}),
        json!({"role": "user", "content": "Quick /btw while streaming?"}),
    ]);

    {
        let parent_fut = g.turn_with_options(&parent_ctx, "stop", parent_opts);
        tokio::pin!(parent_fut);
        let hold_tx = tokio::select! {
            res = &mut parent_fut => anyhow::bail!("parent finished early: {res:?}"),
            tx = timeout(Duration::from_secs(20), started_rx.recv()) => {
                tx.context("timed out waiting for busy parent")?.context("missing hold channel")?
            }
        };

        let btw_ans = g
            .turn_with_options(
                &btw_ctx,
                "stop",
                json!({"sessionId": "streaming-parent:side:conversation:btw:1:0"}),
            )
            .await?;
        assert_eq!(btw_ans["content"][0]["text"], "Btw answer while streaming.");

        let frame = json!({"response":{"candidates":[{
            "content":{"role":"model","parts":[{"text":"Streaming parent turn 2."}]},
            "finishReason":"STOP"
        }],"usageMetadata":{"promptTokenCount":5000,"cachedContentTokenCount":4800,
            "candidatesTokenCount":13,"totalTokenCount":5013}}});
        let _ = hold_tx.send(Bytes::from(format!("data: {frame}\n\n")));
        let parent_turn2 = parent_fut.await?;
        assert_eq!(
            parent_turn2["content"][0]["text"],
            "Streaming parent turn 2."
        );
    }

    let requests = g.finish();
    assert_eq!(requests.len(), 3);
    let cascade = requests[0]["labels"]["cascade_id"].as_str().unwrap();
    let gemini_session = requests[0]["sessionId"].as_str().unwrap();
    for (i, req) in requests.iter().enumerate() {
        assert_eq!(req["labels"]["cascade_id"], cascade, "req {i} cascade_id");
        assert_eq!(req["sessionId"], gemini_session, "req {i} sessionId");
    }
    let btw_inputs = user_inputs(&requests[2]);
    assert_eq!(btw_inputs.len(), 2, "expected cloned turn 1 + delta tail");
    assert_eq!(btw_inputs[0], "Initial streaming prompt.");
    assert!(btw_inputs[1].contains("Long working prompt."));
    assert!(btw_inputs[1].contains("Halfway through analysis..."));
    assert!(btw_inputs[1].contains("Side-channel reminder."));
    assert!(btw_inputs[1].contains("Quick /btw while streaming?"));
    assert!(
        !btw_inputs[1].contains("Initial streaming prompt."),
        "cold-replayed turn 1 user prompt"
    );
    assert!(
        !btw_inputs[1].contains("Streaming parent turn 1."),
        "cold-replayed turn 1 answer"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires working bubblewrap"]
async fn warm_fork_btw_while_parent_parked_on_tool_use_with_inflight_turn_clones_stop_snapshot()
-> Result<()> {
    let g = start_with_sandbox(true, vec![], |n| match n {
        1 => lookup("call-a", "STOP"),
        2 => text_response("Turn 1 complete."),
        3 => finished("STOP", &[keyed_lookup("call-b", "abc")]),
        4 => text_response("Btw answer while parked on tool."),
        _ => text_response("Turn 2 complete."),
    })
    .await?;

    let parent_opts = json!({"sessionId": "parked-btw-parent"});
    let mut parent_ctx = lookup_context();
    let tool1 = g
        .turn_with_options(&parent_ctx, "toolUse", parent_opts.clone())
        .await?;
    answer_tool(
        &mut parent_ctx,
        tool1,
        "lookup",
        &json!({"key": "xyz"}),
        "First record",
    )?;
    let turn1_done = g
        .turn_with_options(&parent_ctx, "stop", parent_opts.clone())
        .await?;
    assert_eq!(turn1_done["content"][0]["text"], "Turn 1 complete.");
    parent_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(turn1_done);

    // Parent begins Turn 2 and parks on call-b.
    parent_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role": "user", "content": "Now check second record."}));
    let tool2 = g
        .turn_with_options(&parent_ctx, "toolUse", parent_opts.clone())
        .await?;

    // Real omp /btw snapshot while main is executing call-b includes user_2 + assistant(call-b).
    let mut btw_ctx = parent_ctx.clone();
    btw_ctx["messages"].as_array_mut().unwrap().extend([
        tool2.clone(),
        json!({"role": "developer", "content": "Side-channel reminder."}),
        json!({"role": "user", "content": "What was the first record?"}),
    ]);
    let btw_ans = g
        .turn_with_options(
            &btw_ctx,
            "stop",
            json!({"sessionId": "parked-btw-parent:side:conversation:btw:2:0"}),
        )
        .await?;
    assert_eq!(
        btw_ans["content"][0]["text"],
        "Btw answer while parked on tool."
    );

    // Parent resumes call-b cleanly without leakage from /btw.
    answer_tool(
        &mut parent_ctx,
        tool2,
        "lookup",
        &json!({"key": "abc"}),
        "Second record",
    )?;
    let turn2_done = g
        .turn_with_options(&parent_ctx, "stop", parent_opts)
        .await?;
    assert_eq!(turn2_done["content"][0]["text"], "Turn 2 complete.");

    let requests = g.finish();
    assert_eq!(requests.len(), 5);
    let cascade = requests[0]["labels"]["cascade_id"].as_str().unwrap();
    let gemini_session = requests[0]["sessionId"].as_str().unwrap();
    for (i, req) in requests.iter().enumerate() {
        assert_eq!(req["labels"]["cascade_id"], cascade, "req {i} cascade_id");
        assert_eq!(req["sessionId"], gemini_session, "req {i} sessionId");
    }

    let btw_req = &requests[3];
    check_lookup_response(btw_req, "First record");
    let btw_inputs = user_inputs(btw_req);
    assert_eq!(btw_inputs.len(), 2, "expected cloned turn 1 + delta tail");
    assert_eq!(btw_inputs[0], "Look up xyz.");
    assert!(btw_inputs[1].contains("Now check second record."));
    assert!(btw_inputs[1].contains("What was the first record?"));
    assert!(
        !btw_inputs[1].contains("First record"),
        "replayed turn 1 tool output"
    );
    assert!(
        !btw_inputs[1].contains("Turn 1 complete."),
        "replayed turn 1 answer"
    );

    let parent_resumed = &requests[4];
    let result = batch_response(parent_resumed, "call-b", "mcp_ide-tools_lookup");
    assert_eq!(result, &json!({"output": "Second record"}));
    assert!(
        !parent_resumed["contents"]
            .to_string()
            .contains("What was the first record?"),
        "/btw leaked into parent"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires working bubblewrap"]
async fn warm_fork_btw_followup_after_tool_use_clones_parent_and_selects_longest_prefix()
-> Result<()> {
    let g = start_with_sandbox(true, vec![], |n| match n {
        // short-parent completes Turn 1 only (prefix len 2).
        1 => text_response("Turn 1 shared answer."),
        // main-parent completes Turn 1 and Turn 2 (prefix len 4).
        2 => text_response("Turn 1 shared answer."),
        3 => text_response("Turn 2 main answer."),
        // /btw Turn 1 invokes lookup, receives result, then answers.
        4 => lookup("btw-call-1", "STOP"),
        5 => text_response("Btw answer from lookup."),
        // /btw Turn 2 strips Turn 1's tool call into text-only saved history.
        _ => text_response("Btw follow-up answer."),
    })
    .await?;

    // Populate a shorter-prefix candidate with the exact same fork_key (same tools/model/instructions).
    let short_opts = json!({"sessionId": "short-parent"});
    let mut short_ctx = lookup_context();
    let short_turn1 = g.turn_with_options(&short_ctx, "stop", short_opts).await?;
    assert_eq!(short_turn1["content"][0]["text"], "Turn 1 shared answer.");
    short_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(short_turn1);

    // Populate main-parent with Turn 1 (identical) + Turn 2 (longer prefix = 4).
    let main_opts = json!({"sessionId": "main-parent"});
    let mut main_ctx = lookup_context();
    let main_turn1 = g
        .turn_with_options(&main_ctx, "stop", main_opts.clone())
        .await?;
    main_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(main_turn1);
    main_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role": "user", "content": "Second parent question."}));
    let main_turn2 = g.turn_with_options(&main_ctx, "stop", main_opts).await?;
    assert_eq!(main_turn2["content"][0]["text"], "Turn 2 main answer.");
    main_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(main_turn2);

    // /btw Turn 1 clones main-parent (prefix len 4), calls lookup, then answers.
    let btw_opts = json!({"sessionId": "main-parent:side:conversation:btw:42:0"});
    let mut btw_turn1_ctx = main_ctx.clone();
    btw_turn1_ctx["messages"].as_array_mut().unwrap().extend([
        json!({"role": "developer", "content": "Side-channel read tools reminder."}),
        json!({"role": "user", "content": "First /btw question."}),
    ]);
    let btw_tool = g
        .turn_with_options(&btw_turn1_ctx, "toolUse", btw_opts.clone())
        .await?;
    answer_tool(
        &mut btw_turn1_ctx,
        btw_tool,
        "lookup",
        &json!({"key": "xyz"}),
        "Side lookup record",
    )?;
    let btw_turn1_done = g
        .turn_with_options(&btw_turn1_ctx, "stop", btw_opts.clone())
        .await?;
    assert_eq!(
        btw_turn1_done["content"][0]["text"],
        "Btw answer from lookup."
    );

    // /btw Turn 2 (omp regular follow-up) strips Turn 1's tool call/result into text-only history.
    let mut btw_turn2_ctx = main_ctx.clone();
    btw_turn2_ctx["messages"].as_array_mut().unwrap().extend([
        json!({"role": "developer", "content": "Side-channel read tools reminder."}),
        json!({"role": "user", "content": "First /btw question."}),
        json!({"role": "assistant", "content": [{"type": "text", "text": "Btw answer from lookup."}]}),
        json!({"role": "user", "content": "Second /btw follow-up?"}),
    ]);
    let btw_turn2_done = g
        .turn_with_options(&btw_turn2_ctx, "stop", btw_opts)
        .await?;
    assert_eq!(
        btw_turn2_done["content"][0]["text"],
        "Btw follow-up answer."
    );

    let requests = g.finish();
    assert_eq!(requests.len(), 6);
    let short_cascade = requests[0]["labels"]["cascade_id"].as_str().unwrap();
    let main_cascade = requests[1]["labels"]["cascade_id"].as_str().unwrap();
    let main_session = requests[1]["sessionId"].as_str().unwrap();
    assert_ne!(short_cascade, main_cascade);

    // Both /btw Turn 1 and /btw Turn 2 must clone main-parent (prefix len 4), not short-parent (len 2).
    for idx in [3, 4, 5] {
        assert_eq!(
            requests[idx]["labels"]["cascade_id"], main_cascade,
            "req {idx} must clone longest-prefix main-parent"
        );
        assert_eq!(requests[idx]["sessionId"], main_session);
    }
    let turn2_inputs = user_inputs(&requests[5]);
    assert_eq!(
        turn2_inputs.len(),
        3,
        "expected cloned Turn 1 + Turn 2 + delta /btw follow-up"
    );
    assert_eq!(turn2_inputs[0], "Look up xyz.");
    assert_eq!(turn2_inputs[1], "Second parent question.");
    assert!(turn2_inputs[2].contains("First /btw question."));
    assert!(turn2_inputs[2].contains("Btw answer from lookup."));
    assert!(turn2_inputs[2].contains("Second /btw follow-up?"));
    assert!(
        !turn2_inputs[2].contains("Turn 2 main answer."),
        "replayed parent turn 2"
    );
    assert!(
        !turn2_inputs[2].contains("Turn 1 shared answer."),
        "replayed parent turn 1"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires working bubblewrap"]
async fn warm_fork_same_session_handoff_uses_stop_snapshot_and_checkpoint() -> Result<()> {
    const HANDOFF: &str = "Branching handoff from Turn 1 tip.";
    let none = json!({"toolChoice":"none"});

    // Part A: Sandboxed without state-dir; parent is parked on Turn 2 while a
    // same-session toolChoice=none handoff arrives at Turn 1's tip (different tail).
    let g = start_with_sandbox(true, vec![], |n| match n {
        1 => lookup("call-a", "STOP"),
        2 => text_response("Turn 1 complete."),
        3 => finished("STOP", &[keyed_lookup("call-b", "abc")]),
        4 => text_response("Warm-forked same-session handoff."),
        5 => finished("STOP", &[keyed_lookup("call-blocked", "nope")]),
        _ => text_response("Turn 2 complete."),
    })
    .await?;
    let parent_opts = json!({"sessionId": "same-sess-handoff"});
    let mut parent_ctx = lookup_context();
    let tool1 = g
        .turn_with_options(&parent_ctx, "toolUse", parent_opts.clone())
        .await?;
    answer_tool(
        &mut parent_ctx,
        tool1,
        "lookup",
        &json!({"key": "xyz"}),
        "First record",
    )?;
    let turn1_done = g
        .turn_with_options(&parent_ctx, "stop", parent_opts.clone())
        .await?;
    parent_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(turn1_done);
    let tip1_ctx = parent_ctx.clone();

    // Parent begins Turn 2 (capturing StopSnapshot at T1) and parks on call-b.
    parent_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role": "user", "content": "Check second record."}));
    let tool2 = g
        .turn_with_options(&parent_ctx, "toolUse", parent_opts.clone())
        .await?;

    // Same-session toolChoice=none handoff at T1 warm-forks from StopSnapshot.
    let mut handoff_ctx = tip1_ctx.clone();
    handoff_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role": "user", "content": HANDOFF}));
    let handoff = g
        .turn_with_options(
            &handoff_ctx,
            "stop",
            json!({"sessionId": "same-sess-handoff", "toolChoice": "none"}),
        )
        .await?;
    assert_eq!(
        handoff["content"][0]["text"],
        "Warm-forked same-session handoff."
    );

    // Tool attempts on a StopSnapshot-cloned same-session handoff are blocked.
    let mut blocked_ctx = tip1_ctx;
    blocked_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role": "user", "content": "Attempt tool in handoff."}));
    let blocked = g
        .turn_with_options(
            &blocked_ctx,
            "error",
            json!({"sessionId": "same-sess-handoff", "toolChoice": "none"}),
        )
        .await?;
    assert_eq!(blocked["content"], json!([]), "disabled tool reached omp");
    assert!(
        blocked["errorMessage"]
            .as_str()
            .is_some_and(|m| m.contains("toolChoice=none")),
        "{blocked}"
    );

    // Parent answers its parked call-b and completes Turn 2 undisturbed.
    answer_tool(
        &mut parent_ctx,
        tool2,
        "lookup",
        &json!({"key": "abc"}),
        "Second record",
    )?;
    let turn2_done = g
        .turn_with_options(&parent_ctx, "stop", parent_opts)
        .await?;
    assert_eq!(turn2_done["content"][0]["text"], "Turn 2 complete.");

    let reqs = g.finish();
    assert_eq!(reqs.len(), 6);
    let cascade = reqs[0]["labels"]["cascade_id"].as_str().unwrap();
    let gemini_session = reqs[0]["sessionId"].as_str().unwrap();
    for (i, req) in reqs.iter().enumerate() {
        assert_eq!(req["labels"]["cascade_id"], cascade, "req {i} cascade_id");
        assert_eq!(req["sessionId"], gemini_session, "req {i} sessionId");
        assert!(
            client_declarations(req).any(|d| d["name"] == "mcp_ide-tools_lookup"),
            "req {i} dropped full tool menu"
        );
    }
    let handoff_inputs = user_inputs(&reqs[3]);
    assert_eq!(handoff_inputs.len(), 2);
    assert_eq!(handoff_inputs[0], "Look up xyz.");
    assert!(handoff_inputs[1].contains(HANDOFF));
    assert!(handoff_inputs[1].contains("Respond with text only. Do not call any tools."));
    assert!(
        !reqs[3]["contents"]
            .to_string()
            .contains("Check second record.")
    );
    assert_eq!(
        batch_response(&reqs[5], "call-b", "mcp_ide-tools_lookup"),
        &json!({"output": "Second record"})
    );
    assert!(!reqs[5]["contents"].to_string().contains(HANDOFF));

    // Part B: Sandboxed with state-dir; cross-process handoff (both same-session
    // and branching session) warm-clones T1 while parent still holds Lease(full_key).
    let state = tempfile::tempdir()?;
    let state_args = || vec!["--state-dir".into(), state.path().into()];
    let parent = start_with_sandbox(true, state_args(), |n| match n {
        1 => lookup("call-a", "STOP"),
        2 => text_response("Persisted turn 1."),
        3 => finished("STOP", &[keyed_lookup("call-b", "abc")]),
        _ => text_response("Persisted turn 2."),
    })
    .await?;
    let locked_opts = json!({"sessionId": "locked-handoff"});
    let mut p_ctx = lookup_context();
    let pt1 = parent
        .turn_with_options(&p_ctx, "toolUse", locked_opts.clone())
        .await?;
    answer_tool(
        &mut p_ctx,
        pt1,
        "lookup",
        &json!({"key": "xyz"}),
        "Saved record",
    )?;
    let pd1 = parent
        .turn_with_options(&p_ctx, "stop", locked_opts.clone())
        .await?;
    p_ctx["messages"].as_array_mut().unwrap().push(pd1);
    let saved_tip = p_ctx.clone();
    p_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role": "user", "content": "Parent turn 2."}));
    let pt2 = parent
        .turn_with_options(&p_ctx, "toolUse", locked_opts.clone())
        .await?;

    let cross = start_with_sandbox(true, state_args(), |n| match n {
        1 => text_response("Cross-proc same-session handoff."),
        _ => text_response("Cross-proc branching handoff."),
    })
    .await?;
    let mut cross_ctx = saved_tip;
    cross_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role": "user", "content": HANDOFF}));
    let same_ans = cross
        .turn_with_options(
            &cross_ctx,
            "stop",
            json!({"sessionId": "locked-handoff", "toolChoice": "none"}),
        )
        .await?;
    assert_eq!(
        same_ans["content"][0]["text"],
        "Cross-proc same-session handoff."
    );
    let branch_ans = cross
        .turn_with_options(
            &cross_ctx,
            "stop",
            json!({"sessionId": "locked-handoff:handoff:1", "toolChoice": "none"}),
        )
        .await?;
    assert_eq!(
        branch_ans["content"][0]["text"],
        "Cross-proc branching handoff."
    );
    let cross_reqs = cross.finish();
    assert_eq!(cross_reqs.len(), 2);

    answer_tool(
        &mut p_ctx,
        pt2,
        "lookup",
        &json!({"key": "abc"}),
        "Second saved",
    )?;
    let pd2 = parent
        .turn_with_options(&p_ctx, "stop", locked_opts)
        .await?;
    assert_eq!(pd2["content"][0]["text"], "Persisted turn 2.");
    let parent_reqs = parent.finish();
    let parent_cascade = parent_reqs[0]["labels"]["cascade_id"].as_str().unwrap();
    let parent_gemini_session = parent_reqs[0]["sessionId"].as_str().unwrap();
    for (i, req) in cross_reqs.iter().enumerate() {
        assert_eq!(req["labels"]["cascade_id"], parent_cascade, "cross {i}");
        assert_eq!(req["sessionId"], parent_gemini_session, "cross {i}");
        assert!(
            client_declarations(req).any(|d| d["name"] == "mcp_ide-tools_lookup"),
            "cross {i} dropped full tool menu"
        );
        let inputs = user_inputs(req);
        assert_eq!(inputs.len(), 2);
        assert!(inputs[1].contains(HANDOFF));
        assert!(inputs[1].contains("Respond with text only. Do not call any tools."));
    }

    // Part C: Unsandboxed fallback (--unsafe without state-dir) falls back
    // cleanly to a tool-free cold launch without disturbing the parked parent.
    let unsandboxed = start_with_sandbox(false, vec![], |n| match n {
        1 => lookup("call-a", "STOP"),
        2 => text_response("Unsandboxed turn 1."),
        3 => finished("STOP", &[keyed_lookup("call-b", "abc")]),
        4 => text_response("Unsandboxed cold handoff."),
        _ => text_response("Unsandboxed turn 2."),
    })
    .await?;
    let u_opts = json!({"sessionId": "unsandboxed-handoff"});
    let mut u_ctx = lookup_context();
    let ut1 = unsandboxed
        .turn_with_options(&u_ctx, "toolUse", u_opts.clone())
        .await?;
    answer_tool(&mut u_ctx, ut1, "lookup", &json!({"key": "xyz"}), "Rec 1")?;
    let ud1 = unsandboxed
        .turn_with_options(&u_ctx, "stop", u_opts.clone())
        .await?;
    u_ctx["messages"].as_array_mut().unwrap().push(ud1);
    let u_tip = u_ctx.clone();
    u_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role": "user", "content": "Unsandboxed turn 2."}));
    let ut2 = unsandboxed
        .turn_with_options(&u_ctx, "toolUse", u_opts.clone())
        .await?;

    let mut u_handoff_ctx = u_tip;
    u_handoff_ctx["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({"role": "user", "content": HANDOFF}));
    let mut u_none = none;
    u_none["sessionId"] = json!("unsandboxed-handoff");
    let uh = unsandboxed
        .turn_with_options(&u_handoff_ctx, "stop", u_none)
        .await?;
    assert_eq!(uh["content"][0]["text"], "Unsandboxed cold handoff.");

    answer_tool(&mut u_ctx, ut2, "lookup", &json!({"key": "abc"}), "Rec 2")?;
    let ud2 = unsandboxed
        .turn_with_options(&u_ctx, "stop", u_opts)
        .await?;
    assert_eq!(ud2["content"][0]["text"], "Unsandboxed turn 2.");
    let u_reqs = unsandboxed.finish();
    assert_eq!(u_reqs.len(), 5);
    check_cold(&u_reqs[1], &u_reqs[3], &["Look up xyz.", "Rec 1", HANDOFF]);
    assert!(
        u_reqs[3]["tools"].is_null() || client_declarations(&u_reqs[3]).next().is_none(),
        "unsandboxed cold handoff should not expose tools"
    );
    assert_eq!(
        u_reqs[4]["labels"]["cascade_id"],
        u_reqs[0]["labels"]["cascade_id"]
    );
    Ok(())
}

#[cfg(target_os = "linux")]
mod sandbox {
    use super::*;
    use std::{collections::HashMap, os::unix::fs::PermissionsExt};
    use tempfile::{NamedTempFile, TempDir};

    const LOGIN: &str = "{\"fixture\":true}\n";
    const SESSION: &str = "5eaf8123-084e-4332-b613-cda8c86708bf";

    // This runs without --acp-fixture-port: that mode already replaces HOME and
    // clears the environment, which could hide a missing sandbox.
    const PROBE: &str = r#"
set -eu
if [ -f "$root/calls" ]; then printf 'called\n' >> "$root/calls"; fi
visible=''
[ ! -e "$root/home/private" ] && [ ! -e "$HOME/private" ] || visible="$visible home"
[ ! -e "$root/home/.gemini/antigravity-cli/sibling" ] &&
    [ ! -e "$HOME/.gemini/antigravity-cli/sibling" ] || visible="$visible profile"
[ ! -e "$root/checkout/project" ] && [ ! -e ./project ] || visible="$visible checkout"
[ ! -e "$root/bin/sibling" ] && [ ! -e "${0%/*}/sibling" ] || visible="$visible bin"
[ ! -e "$unrelated" ] || visible="$visible tmp"
[ ! -e "$root/scratch/sibling" ] && [ ! -e "${TMPDIR:-/tmp}/sibling" ] || visible="$visible scratch"
[ ! -e "/proc/$parent/status" ] || visible="$visible pid"
[ -z "${PROBE_SECRET+x}" ] || visible="$visible secret"
if [ "${1:-}" = "-p" ] && [ "${2:-}" = "/usage" ]; then
    if [ -n "$visible" ]; then
        printf 'visible:%s\n' "$visible" >&2
        exit 1
    fi
    [ -r /proc/self/status ] || exit 1
    token="$HOME/.gemini/antigravity-cli/antigravity-oauth-token"
    IFS= read -r login < "$token"
    [ "$login" = '{"fixture":true}' ] || exit 1
    printf '%s\n' '{"fixture":"refreshed"}' > "$token"
    printf 'Gemini Models\tWeekly Limit Remaining\t79%%\t2027-01-01T14:08:27Z\n'
    exit 0
fi
IFS= read -r init
if [ -n "$visible" ]; then
    printf '{"jsonrpc":"2.0","id":1,"error":{"code":-32603,"message":"visible:%s"}}\n' "$visible"
    exit 0
fi
[ -r /proc/self/status ] || exit 1
token="$HOME/.gemini/antigravity-cli/antigravity-oauth-token"
IFS= read -r login < "$token"
[ "$login" = '{"fixture":true}' ] || exit 1
printf '%s\n' '{"fixture":"refreshed"}' > "$token"
# Both workers must be able to create the same files without seeing each other's copies.
set -C
: > "$HOME/${root##*/}.home"
: > "${TMPDIR:-/tmp}/${root##*/}.scratch"
printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentCapabilities":{"_meta":{"antigravity":{"systemPrompt":{"append":true}}}}}}'
IFS= read -r session
printf '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"%s","configOptions":[{"id":"model","currentValue":"gemini-4-neon-high","options":[{"value":"gemini-4-neon-high"}]}]}}\n' "$id"
IFS= read -r prompt || exit 0
logs="$HOME/.gemini/antigravity-cli/brain/$id/.system_generated/logs"
printf '%s\n' '{"type":"PLANNER_RESPONSE","step_index":1,"status":"DONE","content":"Private worker"}' > "$logs/transcript_full.jsonl"
printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"%s","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Private worker"}}}}\n' "$id"
printf '%s\n' '{"jsonrpc":"2.0","id":3,"result":{"stopReason":"max_tokens"}}'
"#;

    struct Probe {
        root: TempDir,
        login: PathBuf,
        _unrelated: NamedTempFile,
    }

    impl Probe {
        fn new() -> Result<Self> {
            let root = tempfile::tempdir_in("/tmp")?;
            let unrelated = NamedTempFile::new_in("/tmp")?;
            let dir = root.path();
            let profile = dir.join("home/.gemini/antigravity-cli");
            fs::create_dir_all(&profile)?;
            let login = profile.join("antigravity-oauth-token");
            fs::write(&login, LOGIN)?;
            fs::write(profile.join("sibling"), "other profile data")?;
            fs::write(dir.join("home/private"), "private")?;
            fs::create_dir(dir.join("checkout"))?;
            fs::write(dir.join("checkout/project"), "project")?;
            fs::create_dir(dir.join("bin"))?;
            fs::write(dir.join("bin/sibling"), "not the CLI")?;
            fs::create_dir(dir.join("scratch"))?;
            fs::write(dir.join("scratch/sibling"), "caller temporary data")?;
            fs::write(dir.join("calls"), "")?;
            let script = format!(
                "#!/bin/sh\nroot='{}'\nunrelated='{}'\nparent={}\nid={SESSION}\n{PROBE}",
                dir.display(),
                unrelated.path().display(),
                std::process::id()
            );
            let agy = dir.join("bin/agy");
            fs::write(&agy, script)?;
            fs::set_permissions(agy, fs::Permissions::from_mode(0o700))?;
            Ok(Self {
                root,
                login,
                _unrelated: unrelated,
            })
        }

        fn invoked(&self) -> Result<bool> {
            Ok(!fs::read(self.root.path().join("calls"))?.is_empty())
        }

        fn start(&self, setting: Option<&str>, hide_bwrap: bool) -> Result<Native<()>> {
            let dir = self.root.path();
            if !hide_bwrap {
                // The private root has /bin/sh but no mkdir. Prepare only the
                // empty log directory in the worker's scratch cwd, then exec
                // the real bwrap with its original arguments and mounts.
                let setup = dir.join("bwrap");
                let script = format!(
                    r#"#!/bin/sh
set -eu
if [ -d antigravity-cli/brain ]; then
    mkdir -p antigravity-cli/brain/{SESSION}/.system_generated/logs
fi
exec "$(command -pv bwrap)" "$@"
"#
                );
                fs::write(&setup, script)?;
                fs::set_permissions(setup, fs::Permissions::from_mode(0o700))?;
            }
            let path = if hide_bwrap {
                dir.join("bin")
            } else {
                dir.to_owned()
            };
            let env = HashMap::from([
                ("HOME".into(), dir.join("home").display().to_string()),
                ("TMPDIR".into(), dir.join("scratch").display().to_string()),
                ("PATH".into(), path.display().to_string()),
                ("PROBE_SECRET".into(), "synthetic".into()),
            ]);
            let mut args = vec!["--agy".into(), dir.join("bin/agy").into_os_string()];
            if let Some(option) = setting {
                args.push(option.into());
            }
            Native::new((), args, env)
        }
    }

    #[tokio::test]
    async fn unsafe_runs_directly_and_exposes_the_probe_markers() -> Result<()> {
        for setting in [Some("--unsafe"), Some("--unsafe=1"), Some("--unsafe=true")] {
            let probe = Probe::new()?;
            let g = probe.start(setting, true)?;
            let (status, body) = g.models().await?;
            assert!(status.is_server_error(), "{setting:?}: {body}");
            assert!(
                body["error"]["message"].as_str().is_some_and(|s| {
                    s.contains("visible: home profile checkout bin tmp scratch pid secret")
                }),
                "{setting:?}: {body}"
            );
            assert!(probe.invoked()?, "{setting:?}: missed a direct launch");
            let (status, body) = g.usage().await?;
            assert!(status.is_server_error(), "{setting:?}: {body}");
            assert!(
                body["error"]["message"].as_str().is_some_and(|s| {
                    s.contains("visible: home profile checkout bin tmp scratch pid secret")
                }),
                "{setting:?}: {body}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn usage_requires_file_login_without_invoking_agy() -> Result<()> {
        let probe = Probe::new()?;
        fs::remove_file(&probe.login)?;
        let g = probe.start(None, false)?;
        let (status, body) = g.usage().await?;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
        assert!(
            body["error"]["message"]
                .as_str()
                .is_some_and(|s| s.contains("agy file login required for the sandbox")),
            "{body}"
        );
        assert!(!probe.invoked()?, "ran agy without file login");
        Ok(())
    }

    #[tokio::test]
    async fn direct_usage_succeeds_without_file_login_and_maps_errors() -> Result<()> {
        let root = tempfile::tempdir_in("/tmp")?;
        let dir = root.path();
        let home = dir.join("home");
        fs::create_dir_all(&home)?;
        let mode = dir.join("mode");
        let agy = dir.join("agy");
        let script = format!(
            r#"#!/bin/sh
set -eu
[ "${{1:-}}" = "-p" ] && [ "${{2:-}}" = "/usage" ]
case "$(cat '{}')" in
    ok)
        printf 'Gemini Models\tWeekly Limit Remaining\t79%%\t2027-01-01T14:08:27Z\n'
        ;;
    auth)
        printf 'not signed in\nhttps://accounts.example/sign-in\n' >&2
        exit 1
        ;;
    err)
        printf 'backend unavailable\nsecond line\n' >&2
        exit 2
        ;;
esac
"#,
            mode.display()
        );
        fs::write(&agy, script)?;
        fs::set_permissions(&agy, fs::Permissions::from_mode(0o700))?;
        let env = HashMap::from([
            ("HOME".into(), home.display().to_string()),
            ("PATH".into(), "/usr/bin:/bin".into()),
        ]);
        let g = Native::new(
            (),
            vec!["--unsafe".into(), "--agy".into(), agy.into_os_string()],
            env,
        )?;

        fs::write(&mode, "ok")?;
        let (status, body) = g.usage().await?;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert!(
            body["output"]
                .as_str()
                .is_some_and(|s| s.contains("Gemini Models\tWeekly Limit Remaining\t79%")),
            "{body}"
        );

        fs::write(&mode, "auth")?;
        let (status, body) = g.usage().await?;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
        let msg = body["error"]["message"].as_str().unwrap_or("");
        assert!(msg.contains("not signed in"), "{body}");
        assert!(!msg.contains("https://"), "{body}");

        fs::write(&mode, "err")?;
        let (status, body) = g.usage().await?;
        assert_eq!(status, StatusCode::BAD_GATEWAY, "{body}");
        let msg = body["error"]["message"].as_str().unwrap_or("");
        assert!(msg.contains("backend unavailable"), "{body}");
        assert!(!msg.contains("second line"), "{body}");
        Ok(())
    }

    #[tokio::test]
    async fn missing_bwrap_rejects_the_request_without_invoking_agy() -> Result<()> {
        let probe = Probe::new()?;
        for setting in [None, Some("--unsafe=0"), Some("--unsafe=false")] {
            let error = match probe.start(setting, true) {
                Err(err) => format!("{err:#}"),
                Ok(g) => {
                    let (status, body) = g.models().await?;
                    assert!(status.is_server_error(), "{setting:?}: {body}");
                    body["error"]["message"]
                        .as_str()
                        .context("missing sandbox error")?
                        .to_owned()
                }
            };
            assert!(!probe.invoked()?, "{setting:?}: ran agy without bwrap");
            let message = error.to_ascii_lowercase();
            assert!(
                !message.contains("unexpected argument")
                    && ["bwrap", "bubblewrap", "sandbox"]
                        .into_iter()
                        .any(|name| message.contains(name)),
                "{setting:?}: {error}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires working bubblewrap"]
    async fn sandbox_isolates_discovery_and_prompt_workers() -> Result<()> {
        for setting in [None, Some("--unsafe=0")] {
            let probe = Probe::new()?;
            let g = probe.start(setting, false)?;
            let (status, body) = g.models().await?;
            assert_eq!(status, StatusCode::OK, "{setting:?}: {body}");
            assert_eq!(
                body["models"][0]["id"], "gemini-4-neon",
                "{setting:?}: {body}"
            );
            assert_eq!(body["models"][0]["thinking"]["efforts"], json!(["high"]));
            assert_eq!(
                fs::read_to_string(&probe.login)?,
                LOGIN,
                "{setting:?}: discovery"
            );

            let (status, body) = g.usage().await?;
            assert_eq!(status, StatusCode::OK, "{setting:?}: {body}");
            assert!(
                body["output"]
                    .as_str()
                    .is_some_and(|s| s.contains("Gemini Models\tWeekly Limit Remaining\t79%")),
                "{setting:?}: {body}"
            );
            assert_eq!(
                fs::read_to_string(&probe.login)?,
                LOGIN,
                "{setting:?}: usage"
            );

            // The shell reports a length-limited answer. The real-CLI tests
            // above exercise full MCP initialization and end_turn.
            let context = json!({"messages":[{"role":"user","content":"Probe the worker."}]});
            let answer = g.turn(&context, "length").await?;
            assert_eq!(answer["content"][0]["text"], "Private worker");
            drop(g);
            assert_eq!(
                fs::read_to_string(&probe.login)?,
                LOGIN,
                "{setting:?}: prompt"
            );
        }
        Ok(())
    }
}

#[tokio::test]
async fn mcp_permuted_schema_arrays_reuse_warm_worker_without_replay() -> Result<()> {
    let g = Fixture::start(|n| match n {
        1 => text_response("First turn done."),
        _ => text_response("Second turn done."),
    })
    .await?;
    let schema_a = json!({
        "type": "object",
        "required": ["mode", "key"],
        "properties": {
            "key": {"type": "string"},
            "mode": {"type": "string", "enum": ["fast", "full"]},
            "filter": {
                "anyOf": [
                    {"type": "string"},
                    {"type": "integer"}
                ]
            },
            "selector": {
                "oneOf": [
                    {"type": "boolean"},
                    {"type": "number"}
                ]
            }
        }
    });
    let schema_b = json!({
        "type": "object",
        "required": ["key", "mode", "key"],
        "properties": {
            "selector": {
                "oneOf": [
                    {"type": "number"},
                    {"type": "boolean"}
                ]
            },
            "filter": {
                "anyOf": [
                    {"type": "integer"},
                    {"type": "string"}
                ]
            },
            "mode": {"enum": ["full", "fast"], "type": "string"},
            "key": {"type": "string"}
        }
    });
    let mut context = json!({
        "tools": [{"name": "query", "description": "Query records.", "parameters": schema_a}],
        "messages": [{"role": "user", "content": "First question."}]
    });
    let first = g.turn(&context, "stop").await?;
    context["tools"][0]["parameters"] = schema_b;
    context["messages"].as_array_mut().unwrap().extend([
        first,
        json!({"role": "user", "content": "Second question."}),
    ]);
    let second = g.turn(&context, "stop").await?;
    assert_eq!(second["content"][0]["text"], "Second turn done.");
    let requests = g.finish_session()?;
    assert_eq!(requests.len(), 2);
    assert_eq!(prompt(&requests[1]), Some("Second question."));
    Ok(())
}

#[tokio::test]
async fn mcp_warm_forced_tool_choice_reuses_full_menu_and_rejects_disallowed_tool() -> Result<()> {
    let g = Fixture::start(|n| match n {
        1 => text_response("Ready."),
        2 => lookup("call-forced", "STOP"),
        3 => text_response("Lookup complete."),
        4 => finished(
            "STOP",
            &[json!({"functionCall":{
                "id": "call-read",
                "name": "mcp_ide-tools_read_file",
                "args": {"AbsolutePath": "/repo/a.rs", "toolSummary": "Read file"}
            }})],
        ),
        5 => text_response("Read complete."),
        // Disobey forced toolChoice=lookup by attempting read_file.
        6 => finished(
            "STOP",
            &[json!({"functionCall":{
                "id": "call-disallowed",
                "name": "mcp_ide-tools_read_file",
                "args": {"AbsolutePath": "/repo/secret.rs", "toolSummary": "Disallowed read"}
            }})],
        ),
        _ => text_response("Unexpected."),
    })
    .await?;

    let read = client_tool("read", json!({"path": {"type": "string"}}), &["path"]);
    let mut context = lookup_context();
    context["tools"].as_array_mut().unwrap().push(read);
    context["messages"] = json!([{"role": "user", "content": "Warm up under auto."}]);

    let auto = json!({"toolChoice": "auto"});
    let force_lookup = json!({"toolChoice": {"type": "tool", "name": "lookup"}});

    // Turn 1 (auto): establishes warm full-menu worker.
    let t1 = g.turn_with_options(&context, "stop", auto.clone()).await?;
    assert_eq!(t1["content"][0]["text"], "Ready.");

    // Turn 2 (forced lookup): reuses the warm full-menu worker without replay or menu filtering.
    context["messages"]
        .as_array_mut()
        .unwrap()
        .extend([t1, json!({"role": "user", "content": "Force lookup xyz."})]);
    let t2 = g
        .turn_with_options(&context, "toolUse", force_lookup.clone())
        .await?;
    answer_tool(
        &mut context,
        t2,
        "lookup",
        &json!({"key": "xyz"}),
        "shipment 42",
    )?;

    // Turn 3 (auto): resumes the parked full-menu worker seamlessly.
    let t3 = g.turn_with_options(&context, "stop", auto.clone()).await?;
    assert_eq!(t3["content"][0]["text"], "Lookup complete.");

    // Turn 4 (auto): full menu is still available without notifications/tools/list_changed.
    context["messages"]
        .as_array_mut()
        .unwrap()
        .extend([t3, json!({"role": "user", "content": "Now read a.rs."})]);
    let t4 = g
        .turn_with_options(&context, "toolUse", auto.clone())
        .await?;
    answer_tool(
        &mut context,
        t4,
        "read",
        &json!({"path": "/repo/a.rs"}),
        "fn main() {}",
    )?;
    let t5 = g.turn_with_options(&context, "stop", auto).await?;
    assert_eq!(t5["content"][0]["text"], "Read complete.");

    // Turn 5 (forced lookup): unauthorized tool attempt is rejected pre-dispatch.
    context["messages"].as_array_mut().unwrap().extend([
        t5,
        json!({"role": "user", "content": "Force lookup again."}),
    ]);
    let err = g.turn_with_options(&context, "error", force_lookup).await?;
    assert_eq!(err["content"], json!([]), "disallowed tool reached omp");

    let requests = g.finish_session()?;
    assert_eq!(requests.len(), 6);
    let initial_decls: Vec<_> = client_declarations(&requests[0])
        .map(|d| d["name"].as_str().unwrap().to_owned())
        .collect();
    assert!(initial_decls.contains(&"mcp_ide-tools_lookup".to_owned()));
    assert!(initial_decls.contains(&"mcp_ide-tools_read_file".to_owned()));
    for (idx, req) in requests.iter().enumerate() {
        let decls: Vec<_> = client_declarations(req)
            .map(|d| d["name"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(decls, initial_decls, "tool menu drifted at request {idx}");
    }
    let forced_prompt = prompt(&requests[1]).context("missing forced turn prompt")?;
    assert!(forced_prompt.contains("Force lookup xyz."));
    assert!(forced_prompt.contains("mcp_ide-tools_lookup"));
    assert!(!forced_prompt.contains("Warm up under auto."));
    assert_eq!(prompt(&requests[3]), Some("Now read a.rs."));
    Ok(())
}

#[tokio::test]
async fn unspecified_effort_and_explicit_default_effort_reuse_warm_worker() -> Result<()> {
    let g = Fixture::start(|n| match n {
        1 => text_response("Answer 1."),
        2 => text_response("Answer 2."),
        _ => text_response("Answer 3."),
    })
    .await?;
    async fn send_turn(g: &Fixture, context: &Value, options: Value) -> Result<Value> {
        let mut events = common::events(g.send(context, options).await?).await?;
        let done = events.pop().context("missing done event")?;
        anyhow::ensure!(done["type"] == "done" && done["reason"] == "stop", "{done}");
        Ok(done["message"].clone())
    }

    let mut context = json!({"messages": [{"role": "user", "content": "Turn one."}]});
    let a1 = send_turn(&g, &context, json!({"sessionId": "effort-norm"})).await?;
    context["messages"]
        .as_array_mut()
        .unwrap()
        .extend([a1, json!({"role": "user", "content": "Turn two."})]);
    let a2 = send_turn(
        &g,
        &context,
        json!({"sessionId": "effort-norm", "reasoning": "high"}),
    )
    .await?;
    context["messages"]
        .as_array_mut()
        .unwrap()
        .extend([a2, json!({"role": "user", "content": "Turn three."})]);
    let a3 = send_turn(&g, &context, json!({"sessionId": "effort-norm"})).await?;
    assert_eq!(a3["content"][0]["text"], "Answer 3.");

    let requests = g.finish_session()?;
    assert_eq!(requests.len(), 3);
    assert_eq!(prompt(&requests[1]), Some("Turn two."));
    assert_eq!(prompt(&requests[2]), Some("Turn three."));
    Ok(())
}

#[tokio::test]
async fn unsandboxed_checkpoint_restore_preserves_stable_session_and_cwd() -> Result<()> {
    let state = tempfile::tempdir()?;
    let state_args = || vec!["--state-dir".into(), state.path().into()];
    let mut context = json!({"messages": [{"role": "user", "content": "Start unsandboxed tip."}]});

    let g1 = Fixture::start_with_sandbox(false, state_args(), |_| text_response("Turn 1 saved."))
        .await?;
    let a1 = g1
        .turn_with_options(&context, "stop", json!({"sessionId": "unsandboxed-cwd"}))
        .await?;
    let req1 = g1.finish().pop().context("missing request 1")?;

    context["messages"].as_array_mut().unwrap().extend([
        a1,
        json!({"role": "user", "content": "Restore unsandboxed tip."}),
    ]);
    let g2 =
        Fixture::start_with_sandbox(false, state_args(), |_| text_response("Turn 2 restored."))
            .await?;
    let a2 = g2
        .turn_with_options(&context, "stop", json!({"sessionId": "unsandboxed-cwd"}))
        .await?;
    assert_eq!(a2["content"][0]["text"], "Turn 2 restored.");
    let req2 = g2.finish().pop().context("missing request 2")?;

    assert_eq!(req1["labels"]["cascade_id"], req2["labels"]["cascade_id"]);
    assert_eq!(
        user_inputs(&req2),
        ["Start unsandboxed tip.", "Restore unsandboxed tip."]
    );
    let extract_worker_dir = |req: &Value| -> Option<String> {
        let text = req.to_string();
        let start = text.find("/s-")?;
        let tail = &text[start + 1..];
        let end = tail
            .find(|c: char| !c.is_ascii_alphanumeric() && c != '-')
            .unwrap_or(tail.len());
        Some(tail[..end].to_owned())
    };
    if let (Some(d1), Some(d2)) = (extract_worker_dir(&req1), extract_worker_dir(&req2)) {
        assert_eq!(d1, d2, "unsandboxed ACP cwd drifted across restore");
    }
    Ok(())
}
