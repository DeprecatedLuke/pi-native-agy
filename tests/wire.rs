#![cfg(debug_assertions)] // --fixture-port is deliberately unavailable in release builds.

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
    collections::VecDeque,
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

const MODEL: &str = "gemini-4-neon";
const CLOUD_MODEL: &str = "gemini-4-neon-high";

struct Cloud {
    replies: VecDeque<Response>,
    requests: Vec<Value>,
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
        "/v1internal:streamGenerateContent" => {
            let mut cloud = cloud.lock().unwrap();
            cloud.requests.push(serde_json::from_slice(&body).unwrap());
            cloud.replies.pop_front().unwrap_or_else(|| StatusCode::BAD_GATEWAY.into_response())
        }
        _ => Json(json!({})).into_response(),
    }
}

fn sse(frames: &[Value]) -> Response {
    let data: String = frames
        .iter()
        .map(|r| format!("data: {}\n\n", json!({"response":r})))
        .collect();
    ([(CONTENT_TYPE, "text/event-stream")], data).into_response()
}

fn failure(code: StatusCode, status: &str, message: &str) -> Response {
    (
        code,
        Json(json!({"error":{"code":code.as_u16(),"status":status,"message":message}})),
    )
        .into_response()
}

struct Gateway {
    _child: Child,
    _home: TempDir,
    client: Client,
    url: String,
    token: String,
    cloud: Arc<Mutex<Cloud>>,
}

impl Gateway {
    async fn start(replies: impl IntoIterator<Item = Response>) -> Result<Self> {
        let cloud = Arc::new(Mutex::new(Cloud {
            replies: replies.into_iter().collect(),
            requests: Vec::new(),
        }));
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await?;
        let port = listener.local_addr()?.port();
        let app = Router::new()
            .fallback(post(cloud_code))
            .with_state(cloud.clone());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let home = tempfile::tempdir()?;
        let token = Uuid::new_v4().to_string();
        let mut child = Command::new(env!("CARGO_BIN_EXE_pi-native-agy"))
            .env_clear()
            .env(
                "PATH",
                std::env::var_os("PATH").context("agy requires PATH")?,
            )
            .env("HOME", home.path())
            .env("TMPDIR", home.path())
            .env("PI_NATIVE_AGY_TOKEN", &token)
            .current_dir(home.path())
            .args(["--port", "0", "--fixture-port", &port.to_string()])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let line = timeout(Duration::from_secs(10), lines.next_line())
            .await??
            .context("gateway exited before binding")?;
        let port: u16 = line
            .strip_prefix("pi-native-agy listening on http://127.0.0.1:")
            .context("expected a loopback listener")?
            .parse()?;
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(75))
            .build()?;
        Ok(Self {
            _child: child,
            _home: home,
            client,
            token,
            cloud,
            url: format!("http://127.0.0.1:{port}/v1/pi"),
        })
    }

    async fn stream(&self, context: &Value, expected: &[&str]) -> Result<Vec<Value>> {
        let response = self.client.post(format!("{}/stream", self.url))
            .bearer_auth(&self.token)
            .json(&json!({"modelId":MODEL,"options":{"sessionId":"wire","reasoning":"high"},"context":context}))
            .send().await?.error_for_status()?;
        assert_eq!(response.headers()[CONTENT_TYPE], "text/event-stream");
        let body = response.text().await?;
        let mut frames: Vec<_> = body
            .split_terminator("\n\n")
            .filter(|f| !f.starts_with(':'))
            .map(|f| {
                f.strip_prefix("data:")
                    .map(str::trim_start)
                    .context("expected SSE data")
            })
            .collect::<Result<_>>()?;
        assert_eq!(frames.pop(), Some("[DONE]"), "{body}");
        let mut events = Vec::new();
        for frame in frames {
            events.push(serde_json::from_str::<Value>(frame)?);
        }
        let types: Vec<_> = events.iter().map(|e| e["type"].as_str().unwrap()).collect();
        assert_eq!(types, expected, "{body}");
        Ok(events)
    }

    fn requests(&self, expected: usize) -> Vec<Value> {
        let mut cloud = self.cloud.lock().unwrap();
        assert_eq!(cloud.requests.len(), expected, "generation attempts");
        for request in &cloud.requests {
            assert!(
                !request.to_string().contains("pi-native-agy:"),
                "leaked ACP marker"
            );
        }
        std::mem::take(&mut cloud.requests)
    }
}

#[tokio::test]
async fn both_routes_require_bearer_and_discovery_advertises_native_api() -> Result<()> {
    let g = Gateway::start([]).await?;
    let models = format!("{}/models", g.url);
    for request in [
        g.client.get(&models),
        g.client
            .post(format!("{}/stream", g.url))
            .bearer_auth("wrong")
            .json(&json!({})),
    ] {
        let res = request.send().await?;
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            res.json::<Value>().await?["error"]["type"],
            "authentication_error"
        );
    }
    let catalog = g
        .client
        .get(models)
        .bearer_auth(&g.token)
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    let model = catalog["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["id"] == MODEL)
        .unwrap();
    assert_eq!(model["provider"], "antigravity-cli");
    assert_eq!(model["api"], "pi-native-agy");
    Ok(())
}

const TEXT: &[&str] = &["start", "text_start", "text_delta", "text_end", "done"];

#[tokio::test]
async fn retry_preserves_large_utf8_input_and_replaces_cli_context() -> Result<()> {
    let g = Gateway::start([
        failure(StatusCode::NOT_FOUND, "NOT_FOUND", "warming up"),
        sse(&[json!({"candidates":[{"content":{"parts":[{"text":"received"}]},"finishReason":"STOP"}]})]),
    ]).await?;
    let text = format!("begin:{}:end", "東京é".repeat(26_000));
    let context = json!({"systemPrompt":["Be precise.", "Réponds en français."],
        "messages":[{"role":"user","content":text}]});
    let events = g.stream(&context, TEXT).await?;
    assert_eq!(events[2]["delta"], "received");
    assert_eq!(events[4]["reason"], "stop");
    let requests = g.requests(2);
    assert!(
        requests[0] == requests[1],
        "retry changed the generation envelope"
    );
    let request = &requests[0]["request"];
    assert!(
        request["contents"] == json!([{"role":"user","parts":[{"text":text}]}]),
        "user input was altered"
    );
    assert_eq!(
        request["systemInstruction"],
        json!({"role":"user","parts":[
            {"text":"Be precise."},{"text":"Réponds en français."}
        ]})
    );
    assert!(request.get("tools").is_none(), "inherited CLI tools");
    Ok(())
}

#[tokio::test]
async fn signed_parallel_calls_replay_with_turn_local_results_in_call_order() -> Result<()> {
    let calls = json!([
        {"functionCall":{"name":"lookup","id":"a","args":{"key":"x"}},"thoughtSignature":"c2lnQQ=="},
        {"functionCall":{"name":"lookup","id":"b","args":{"key":"y"}},"thoughtSignature":"c2lnQg=="}
    ]);
    let g = Gateway::start([
        sse(&[
            json!({"candidates":[{"content":{"parts":[{"thought":true,"text":"check both"}]}}],
                "usageMetadata":{"promptTokenCount":100,"thoughtsTokenCount":1,"totalTokenCount":101}}),
            json!({"candidates":[{"content":{"parts":[{"text":"","thoughtSignature":"cGxhbg=="}]}}]}),
            json!({"candidates":[{"content":{"parts":calls},"finishReason":"STOP"}],
                "usageMetadata":{"promptTokenCount":100,"cachedContentTokenCount":40,
                    "candidatesTokenCount":5,"thoughtsTokenCount":3,"totalTokenCount":108}}),
        ]),
        sse(&[json!({"candidates":[{"content":{"parts":[{"text":"all done"}]},"finishReason":"STOP"}]})]),
    ]).await?;
    let schema = json!({"type":"object","properties":{"key":{"type":"string"}}});
    let mut context = json!({
        "tools":[{"name":"lookup","description":"Find a key","parameters":schema}],
        "messages":[
            {"role":"user","content":"prior"},
            {"role":"assistant","content":[{"type":"toolCall","id":"a","name":"lookup","arguments":{"key":"old"}}]},
            {"role":"toolResult","toolCallId":"a","content":[{"type":"text","text":"previous"}]},
            {"role":"user","content":"check x and y"}
        ]
    });
    let events = g
        .stream(
            &context,
            &[
                "start",
                "thinking_start",
                "thinking_delta",
                "thinking_end",
                "toolcall_start",
                "toolcall_delta",
                "toolcall_end",
                "toolcall_start",
                "toolcall_delta",
                "toolcall_end",
                "done",
            ],
        )
        .await?;
    let done = &events[10];
    assert_eq!(done["reason"], "toolUse");
    let message = &done["message"];
    assert_eq!(message["stopReason"], "toolUse");
    assert_eq!(events[2]["delta"], "check both");
    assert_eq!(message["content"][0]["thinkingSignature"], "cGxhbg==");
    for (i, start) in [4, 7].into_iter().enumerate() {
        let call = &calls[i]["functionCall"];
        for event in &events[start..start + 3] {
            assert_eq!(event["contentIndex"], i + 1);
        }
        let args: Value = serde_json::from_str(events[start + 1]["delta"].as_str().unwrap())?;
        assert_eq!(args, call["args"]);
        let block = &events[start + 2]["toolCall"];
        assert_eq!(
            block,
            &json!({"type":"toolCall","id":call["id"],"name":"lookup",
            "arguments":call["args"],"thoughtSignature":calls[i]["thoughtSignature"]})
        );
        assert_eq!(block, &message["content"][i + 1]);
    }
    let usage = &message["usage"];
    assert_eq!(usage["input"], 60);
    assert_eq!(usage["cacheRead"], 40);
    assert_eq!(usage["output"], 8);
    assert_eq!(usage["reasoningTokens"], 3);
    assert_eq!(usage["totalTokens"], 108);
    assert_eq!(usage["contextTokens"], 108);

    context["messages"].as_array_mut().unwrap().extend([
        message.clone(),
        json!({"role":"toolResult","toolCallId":"b","isError":true,"content":[{"type":"text","text":"missing"}]}),
        json!({"role":"toolResult","toolCallId":"a","content":[{"type":"text","text":"found"}]}),
    ]);
    let reply = g.stream(&context, TEXT).await?;
    assert_eq!(reply[4]["message"]["content"][0]["text"], "all done");
    let requests = g.requests(2);
    assert_eq!(
        requests[0]["request"]["tools"],
        json!([{"functionDeclarations":[{
            "name":"lookup", "description":"Find a key", "parametersJsonSchema":schema
        }]}])
    );
    let contents = &requests[1]["request"]["contents"];
    assert_eq!(
        contents[2]["parts"][0]["functionResponse"]["response"],
        json!({"output":"previous"})
    );
    assert_eq!(
        &contents.as_array().unwrap()[4..],
        &[
            json!({"role":"model","parts":[
                {"thought":true,"text":"check both","thoughtSignature":"cGxhbg=="}, calls[0], calls[1]
            ]}),
            json!({"role":"user","parts":[
                {"functionResponse":{"id":"a","name":"lookup","response":{"output":"found"}}},
                {"functionResponse":{"id":"b","name":"lookup","response":{"error":"missing"}}}
            ]}),
        ]
    );
    Ok(())
}

fn prompt() -> Value {
    json!({"messages":[{"role":"user","content":"hello"}]})
}

#[tokio::test]
async fn quota_error_keeps_status_and_detail_without_retry() -> Result<()> {
    let g = Gateway::start([failure(
        StatusCode::TOO_MANY_REQUESTS,
        "RESOURCE_EXHAUSTED",
        "daily limit",
    )])
    .await?;
    let events = g.stream(&prompt(), &["start", "error"]).await?;
    let error = &events[1]["error"];
    assert_eq!(error["stopReason"], "error");
    assert_eq!(error["errorStatus"], 429);
    assert!(
        error["errorMessage"]
            .as_str()
            .unwrap()
            .contains("daily limit")
    );
    g.requests(1);
    Ok(())
}

#[tokio::test]
async fn persistent_not_found_stops_after_one_retry() -> Result<()> {
    let g = Gateway::start([
        failure(StatusCode::NOT_FOUND, "NOT_FOUND", "first miss"),
        failure(StatusCode::NOT_FOUND, "NOT_FOUND", "second miss"),
    ])
    .await?;
    let events = g.stream(&prompt(), &["start", "error"]).await?;
    let error = &events[1]["error"];
    assert_eq!(error["errorStatus"], 404);
    assert!(
        error["errorMessage"]
            .as_str()
            .unwrap()
            .contains("second miss")
    );
    g.requests(2);
    Ok(())
}

#[tokio::test]
async fn eof_without_finish_preserves_partial_text_but_fails_the_turn() -> Result<()> {
    let g = Gateway::start([sse(&[
        json!({"candidates":[{"content":{"parts":[{"text":"cut off"}]}}]}),
    ])])
    .await?;
    let events = g
        .stream(
            &prompt(),
            &["start", "text_start", "text_delta", "text_end", "error"],
        )
        .await?;
    assert_eq!(events[2]["delta"], "cut off");
    let error = &events[4]["error"];
    assert_eq!(error["stopReason"], "error");
    assert_eq!(error["content"][0]["text"], "cut off");
    assert!(
        error["errorMessage"]
            .as_str()
            .unwrap()
            .contains("finish reason")
    );
    g.requests(1);
    Ok(())
}

#[tokio::test]
async fn not_found_after_a_tool_call_never_replays_the_turn() -> Result<()> {
    let g = Gateway::start([sse(&[
        json!({"candidates":[{"content":{"parts":[{"functionCall":{"id":"once","name":"lookup","args":{}}}]}}]}),
        json!({"error":{"code":404,"status":"NOT_FOUND","message":"lost stream"}}),
    ])])
    .await?;
    let events = g
        .stream(
            &prompt(),
            &[
                "start",
                "toolcall_start",
                "toolcall_delta",
                "toolcall_end",
                "error",
            ],
        )
        .await?;
    assert_eq!(events[3]["toolCall"]["id"], "once");
    assert_eq!(events[4]["error"]["errorStatus"], 404);
    g.requests(1);
    Ok(())
}
