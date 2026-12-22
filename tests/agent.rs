#![cfg(debug_assertions)] // --acp-fixture-port runs the production ACP path with a synthetic login.

use anyhow::{Context, Result};
use axum::{
    Json, Router,
    body::Bytes,
    extract::State,
    http::{StatusCode, Uri, header::CONTENT_TYPE},
    response::{IntoResponse, Response},
    routing::post,
};
use reqwest::Client;
use serde_json::{Value, json};
use std::{
    process::Stdio,
    sync::{Arc, Mutex},
    time::Duration,
};
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    net::TcpListener,
    process::{Child, Command},
    time::timeout,
};
use uuid::Uuid;

const CLOUD_MODEL: &str = "gemini-4-neon-high";
const WARNING: &str = "\u{26a0}\u{fe0f} The cached reading may be stale.";

struct Cloud {
    requests: Vec<Value>,
    reply: fn(usize) -> Response,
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
    json!({"functionCall":{"id":id,"name":"mcp_ide-tools_lookup",
        "args":{"key":"xyz","toolSummary":"Look up key"}}})
}

fn lookup(id: &str, reason: &str) -> Response {
    finished(reason, &[lookup_part(id)])
}

async fn cloud_code(State(cloud): State<Arc<Mutex<Cloud>>>, uri: Uri, body: Bytes) -> Response {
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
        "/v1internal:listExperiments" => Json(json!({"flags":[
            {"name":"enable-customization-kind-agent","boolValue":true},
            {"name":"enable-customization-kind-mcp","boolValue":true}
        ]})).into_response(),
        "/v1internal:streamGenerateContent" => {
            let mut envelope: Value = serde_json::from_slice(&body).unwrap();
            if envelope["requestType"] != "custom_agent" {
                return text_response("Fixture title");
            }
            let mut cloud = cloud.lock().unwrap();
            cloud.requests.push(envelope["request"].take());
            (cloud.reply)(cloud.requests.len())
        }
        _ => Json(json!({})).into_response(),
    }
}

struct Gateway {
    child: Child,
    _home: TempDir,
    client: Client,
    url: String,
    token: String,
    cloud: Arc<Mutex<Cloud>>,
}

impl Gateway {
    async fn start(reply: fn(usize) -> Response) -> Result<Self> {
        Self::start_with(reply, |cmd, port| {
            cmd.args(["--acp-fixture-port", &port.to_string()]);
            if let Some(value) = std::env::var_os("PI_NATIVE_AGY_SANDBOX") {
                cmd.env("PI_NATIVE_AGY_SANDBOX", value);
            }
        })
        .await
    }

    async fn start_with(
        reply: fn(usize) -> Response,
        configure: impl FnOnce(&mut Command, u16),
    ) -> Result<Self> {
        let cloud = Arc::new(Mutex::new(Cloud {
            requests: Vec::new(),
            reply,
        }));
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await?;
        let port = listener.local_addr()?.port();
        let app = Router::new()
            .fallback(post(cloud_code))
            .with_state(cloud.clone());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let home = tempfile::tempdir()?;
        let token = Uuid::new_v4().to_string();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_pi-native-agy"));
        cmd.env_clear()
            .env(
                "PATH",
                std::env::var_os("PATH").context("agy requires PATH")?,
            )
            .env("HOME", home.path())
            .env("TMPDIR", home.path())
            .env("PI_NATIVE_AGY_TOKEN", &token)
            .current_dir(home.path())
            .args(["--port", "0"])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .kill_on_drop(true);
        configure(&mut cmd, port);
        let mut child = cmd.spawn()?;
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let Some(line) = timeout(Duration::from_secs(10), lines.next_line()).await?? else {
            let output = timeout(Duration::from_secs(10), child.wait_with_output()).await??;
            assert!(!output.status.success(), "gateway exited before binding");
            anyhow::bail!(
                "gateway exited before binding ({}): {}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
            );
        };
        let port: u16 = line
            .strip_prefix("pi-native-agy listening on http://127.0.0.1:")
            .context("expected a loopback listener")?
            .parse()?;
        Ok(Self {
            child,
            _home: home,
            client: Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(75))
                .build()?,
            url: format!("http://127.0.0.1:{port}/v1/pi"),
            token,
            cloud,
        })
    }

    fn request(&self, context: &Value, mut options: Value) -> reqwest::RequestBuilder {
        options["sessionId"] = json!("agent");
        options["reasoning"] = json!("high");
        self.client
            .post(format!("{}/stream", self.url))
            .bearer_auth(&self.token)
            .json(&json!({"modelId":"gemini-4-neon","context":context,"options":options}))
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
        let body = self
            .request(context, options)
            .send()
            .await?
            .error_for_status()?
            .text()
            .await?;
        let mut frames = body.lines().filter_map(|line| line.strip_prefix("data:"));
        assert_eq!(frames.next_back().map(str::trim), Some("[DONE]"), "{body}");
        let mut events = frames
            .map(serde_json::from_str::<Value>)
            .collect::<serde_json::Result<Vec<_>>>()?;
        let mut done = events.pop().context("missing terminal event")?;
        let (kind, field) = if reason == "error" {
            ("error", "error")
        } else {
            ("done", "message")
        };
        assert_eq!(done["type"], kind, "{done}");
        assert_eq!(done["reason"], reason, "{done}");
        let message = done[field].take();
        assert_eq!(message["stopReason"], reason);
        let mut text = String::new();
        let mut blocks = Vec::new();
        for mut event in events {
            if reason == "stop" {
                assert!(
                    !event["type"].as_str().unwrap().starts_with("toolcall_"),
                    "{event}"
                );
                assert!(
                    event["partial"]["content"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .all(|b| b["type"] != "toolCall"),
                    "executable call in snapshot: {event}"
                );
            }
            match event["type"].as_str() {
                Some("text_delta") => text.push_str(event["delta"].as_str().unwrap()),
                Some("text_end") => {
                    blocks.push(json!({"type":"text","text":std::mem::take(&mut text)}));
                }
                Some("toolcall_end") => blocks.push(event["toolCall"].take()),
                Some("done" | "error") => panic!("intermediate terminal event: {event}"),
                _ => {}
            }
        }
        assert!(text.is_empty(), "missing text_end: {text}");
        assert_eq!(message["content"], Value::Array(blocks));
        Ok(message)
    }

    async fn finish(mut self) -> Result<Vec<Value>> {
        let pid = self.child.id().context("gateway exited")?;
        let signal = Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status()
            .await?;
        assert!(signal.success());
        let status = timeout(Duration::from_secs(10), self.child.wait()).await??;
        assert!(status.success(), "gateway exited with {status}");

        Ok(std::mem::take(&mut self.cloud.lock().unwrap().requests))
    }

    async fn finish_session(self) -> Result<Vec<Value>> {
        let requests = self.finish().await?;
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

    async fn finish_pair(self) -> Result<Vec<Value>> {
        let requests = self.finish_session().await?;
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
async fn unsupported_controls_fail_before_generation_but_inert_options_pass() -> Result<()> {
    let g = Gateway::start(|_| text_response("Accepted.")).await?;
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
        let response = g.request(&context, json!({(name):value})).send().await?;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{name}");
        let body: Value = response.json().await?;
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
    assert_eq!(g.finish().await?.len(), 1);
    Ok(())
}

#[tokio::test]
async fn generated_one_line_quota_warning_is_visible_text() -> Result<()> {
    const PROSE: &str = "\u{26a0}\u{fe0f} Storage quota reached. Archive older files.";
    let g = Gateway::start(|_| text_response(PROSE)).await?;
    let context = json!({"messages":[{"role":"user","content":"Write a storage warning."}]});
    let answer = g.turn(&context, "stop").await?;
    assert_eq!(answer["content"], json!([{"type":"text","text":PROSE}]));
    g.finish().await?;
    Ok(())
}

async fn upstream_error(reply: fn(usize) -> Response) -> Result<Value> {
    let g = Gateway::start(reply).await?;
    let context = json!({"messages":[{"role":"user","content":"Read the gauge."}]});
    let result = timeout(Duration::from_secs(20), g.turn(&context, "error")).await;
    let requests = g.finish().await?;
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
    let g = Gateway::start(|n| text_response(format!("answer {n}"))).await?;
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
    let requests = g.finish_pair().await?;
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
    let g = Gateway::start(|_| text_response("Noted.")).await?;
    let mut context = json!({"messages":[{"role":"user","content":"Original itinerary"}]});
    let first = g.turn(&context, "stop").await?;
    context["messages"][0]["content"] = json!("Revised itinerary");
    context["messages"]
        .as_array_mut()
        .unwrap()
        .extend([first, json!({"role":"user","content":"Which route?"})]);
    g.turn(&context, "stop").await?;
    let requests = g.finish().await?;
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
    let g = Gateway::start(|n| match n {
        1 => finished("STOP", &[json!({"text":WARNING}), lookup_part("call-a")]),
        _ => text_response("Lookup complete."),
    })
    .await?;
    let answer = g.turn(&lookup_context(), "toolUse").await?;
    let requests = g.finish().await?;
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

async fn with_lookup_result(g: &Gateway, result: &str) -> Result<Value> {
    let mut context = lookup_context();
    answer_lookup(g, &mut context, result, 1).await?;
    Ok(context)
}

async fn answer_lookup(
    g: &Gateway,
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
    let id = message["content"][0]["id"]
        .as_str()
        .context("missing call id")?
        .to_owned();
    assert!(!id.is_empty());
    assert_eq!(
        message["content"],
        json!([{
            "type":"toolCall","id":id,"name":"lookup","arguments":{"key":"xyz"}
        }])
    );
    let reply = json!({"role":"toolResult","toolCallId":id,"toolName":"lookup","isError":false,
        "content":[{"type":"text","text":result}]});
    context["messages"]
        .as_array_mut()
        .unwrap()
        .extend([message, reply]);
    Ok(id)
}

fn responses(request: &Value) -> impl DoubleEndedIterator<Item = &Value> {
    request["contents"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|entry| entry["parts"].as_array().unwrap())
        .filter_map(|part| part.get("functionResponse"))
}

fn check_lookup_response(request: &Value, expected: &str) {
    let response = responses(request)
        .next_back()
        .expect("missing lookup response");
    assert_eq!(response["id"], "call-a");
    assert_eq!(response["name"], "mcp_ide-tools_lookup");
    assert_eq!(response["response"], json!({"output":expected}));
}

#[tokio::test]
async fn mcp_lookup_waits_for_omp_and_resumes_the_same_generation_history() -> Result<()> {
    let g = Gateway::start(|n| match n {
        1 => lookup("call-a", "STOP"),
        _ => text_response("Lookup complete."),
    })
    .await?;
    let result = "xyz: 東京\nsecond line\nend of record";
    let context = with_lookup_result(&g, result).await?;
    let answer = g.turn(&context, "stop").await?;
    assert_eq!(answer["content"][0]["text"], "Lookup complete.");
    let usage = &answer["usage"];
    assert_eq!(usage["input"], 220);
    assert_eq!(usage["cacheRead"], 4880);
    assert_eq!(usage["output"], 23);
    assert_eq!(usage["totalTokens"], 5123);
    assert_eq!(usage["contextTokens"], 5013);

    let requests = g.finish_pair().await?;
    assert_eq!(prompt(&requests[0]), Some("Look up xyz."));
    let tools = requests[0]["tools"].as_array().unwrap();
    assert!(
        tools
            .iter()
            .flat_map(|t| t["functionDeclarations"].as_array().unwrap())
            .any(|t| t["name"] == "mcp_ide-tools_lookup")
    );
    check_lookup_response(&requests[1], result);
    Ok(())
}

#[tokio::test]
async fn max_tokens_call_never_dispatches_before_text_recovery() -> Result<()> {
    let g = Gateway::start(|n| match n {
        1 => lookup("call-a", "MAX_TOKENS"),
        _ => text_response("Recovered without executing."),
    })
    .await?;
    let answer = g.turn(&lookup_context(), "stop").await?;
    let requests = g.finish().await?;
    assert!(requests.len() >= 2, "missing recovery generation");
    assert_eq!(
        answer["content"],
        json!([{"type":"text","text":"Recovered without executing."}])
    );
    Ok(())
}

#[tokio::test]
async fn repeated_agy_call_id_resumes_without_dispatching_lookup_twice() -> Result<()> {
    let g = Gateway::start(|n| match n {
        1 | 2 => lookup("call-a", "STOP"),
        _ => text_response("Resolved once."),
    })
    .await?;
    let context = with_lookup_result(&g, "matched xyz").await?;
    let answer = g.turn(&context, "stop").await?;
    let requests = g.finish_session().await?;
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

async fn check_segments(g: Gateway, expected: &[(&str, &str)]) -> Result<()> {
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
    let requests = g.finish_session().await?;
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
    let g = Gateway::start(|n| segmented_lookup(n, "call-a")).await?;
    check_segments(g, &[("call-a", "first result")]).await
}

#[tokio::test]
async fn identical_lookups_with_distinct_segment_ids_execute_independently() -> Result<()> {
    let g = Gateway::start(|n| segmented_lookup(n, "call-b")).await?;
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

async fn check_chunks(g: Gateway, context: Value, text: &str) -> Result<()> {
    let answer = g.turn(&context, "stop").await?;
    let requests = g.finish_session().await?;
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
    let g = Gateway::start(|n| text_response(format!("chunk {n}"))).await?;
    let text = large_input();
    let context = json!({"messages":[{"role":"user","content":text}]});
    check_chunks(g, context, &text).await
}

#[tokio::test]
async fn oversized_lookup_result_continues_in_full_on_the_same_cascade() -> Result<()> {
    let g = Gateway::start(|n| match n {
        1 => lookup("call-a", "STOP"),
        _ => text_response(format!("chunk {n}")),
    })
    .await?;
    let text = large_input();
    let context = with_lookup_result(&g, &text).await?;
    check_chunks(g, context, &text).await
}

#[cfg(target_os = "linux")]
mod sandbox {
    use super::*;
    use std::{fs, os::unix::fs::PermissionsExt, path::PathBuf};
    use tempfile::NamedTempFile;

    const LOGIN: &str = "{\"fixture\":true}\n";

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
[ -z "${PI_NATIVE_AGY_TOKEN+x}" ] || visible="$visible bearer"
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
printf '%s\n' '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"probe","configOptions":[{"id":"model","currentValue":"gemini-4-neon-high","options":[{"value":"gemini-4-neon-high"}]}]}}'
IFS= read -r prompt || exit 0
printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"probe","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Private worker"}}}}'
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
                "#!/bin/sh\nroot='{}'\nunrelated='{}'\nparent={}\n{PROBE}",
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

        async fn start(&self, setting: Option<&str>, hide_bwrap: bool) -> Result<Gateway> {
            let dir = self.root.path();
            Gateway::start_with(
                |_| unreachable!("the probe does not use Cloud Code"),
                |cmd, _| {
                    cmd.arg("--agy")
                        .arg(dir.join("bin/agy"))
                        .env("HOME", dir.join("home"))
                        .env("TMPDIR", dir.join("scratch"))
                        .env("PROBE_SECRET", "synthetic")
                        .current_dir(dir.join("checkout"));
                    if hide_bwrap {
                        cmd.env("PATH", dir.join("bin")).stderr(Stdio::piped());
                    }
                    if let Some(value) = setting {
                        if value.starts_with("--") {
                            cmd.arg(value);
                        } else {
                            cmd.env("PI_NATIVE_AGY_SANDBOX", value);
                        }
                    }
                },
            )
            .await
        }
    }

    async fn models(g: &Gateway) -> Result<(StatusCode, Value)> {
        let response = g
            .client
            .get(format!("{}/models", g.url))
            .bearer_auth(&g.token)
            .send()
            .await?;
        Ok((response.status(), response.json().await?))
    }

    #[tokio::test]
    async fn disabled_or_unset_runs_directly_and_exposes_the_probe_markers() -> Result<()> {
        for setting in [None, Some("0"), Some("false")] {
            let probe = Probe::new()?;
            let g = probe.start(setting, true).await?;
            let (status, body) = models(&g).await?;
            g.finish().await?;
            assert!(status.is_server_error(), "{setting:?}: {body}");
            assert!(
                body["error"]["message"].as_str().is_some_and(|s| {
                    s.contains("visible: home profile checkout bin tmp scratch pid secret")
                }),
                "{setting:?}: {body}"
            );
            assert!(probe.invoked()?, "{setting:?}: missed a direct launch");
        }
        Ok(())
    }

    #[tokio::test]
    async fn missing_bwrap_rejects_the_request_without_invoking_agy() -> Result<()> {
        let probe = Probe::new()?;
        for setting in ["--sandbox", "--bwrap", "1", "true"] {
            let error = match probe.start(Some(setting), true).await {
                Err(err) => format!("{err:#}"),
                Ok(g) => {
                    let (status, body) = models(&g).await?;
                    g.finish().await?;
                    assert!(status.is_server_error(), "{setting}: {body}");
                    body["error"]["message"]
                        .as_str()
                        .context("missing sandbox error")?
                        .to_owned()
                }
            };
            assert!(!probe.invoked()?, "{setting}: ran agy without bwrap");
            let message = error.to_ascii_lowercase();
            assert!(
                !message.contains("unexpected argument")
                    && ["bwrap", "bubblewrap", "sandbox"]
                        .into_iter()
                        .any(|name| message.contains(name)),
                "{setting}: {error}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires working bubblewrap"]
    async fn sandbox_isolates_discovery_and_prompt_workers() -> Result<()> {
        for setting in ["--sandbox", "1"] {
            let probe = Probe::new()?;
            let g = probe.start(Some(setting), false).await?;
            let (status, body) = models(&g).await?;
            assert_eq!(status, StatusCode::OK, "{setting}: {body}");
            assert_eq!(
                body["models"][0]["id"], "gemini-4-neon",
                "{setting}: {body}"
            );
            assert_eq!(body["models"][0]["thinking"]["efforts"], json!(["high"]));
            assert_eq!(
                fs::read_to_string(&probe.login)?,
                LOGIN,
                "{setting}: discovery"
            );

            // The shell reports a length-limited answer. The real-CLI tests
            // above exercise full MCP initialization and end_turn.
            let context = json!({"messages":[{"role":"user","content":"Probe the worker."}]});
            let answer = g.turn(&context, "length").await?;
            assert_eq!(answer["content"][0]["text"], "Private worker");
            g.finish().await?;
            assert_eq!(
                fs::read_to_string(&probe.login)?,
                LOGIN,
                "{setting}: prompt"
            );
        }
        Ok(())
    }
}
