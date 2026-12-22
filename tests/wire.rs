#![cfg(debug_assertions)] // --fixture-port is deliberately unavailable in release builds.

use anyhow::{Context, Result};
use axum::{
    Json, Router,
    body::{Body, Bytes},
    extract::State,
    http::{StatusCode, Uri, header::CONTENT_TYPE},
    response::{IntoResponse, Response},
    routing::post,
};
use futures_util::{StreamExt, stream};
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

fn open_after_done(frames: &[Value]) -> Response {
    sse(frames).map(|body| {
        let marker = Bytes::from_static(b"data: [DONE]\n\n");
        Body::from_stream(
            body.into_data_stream()
                .chain(stream::iter([Ok(marker)]))
                .chain(stream::pending()),
        )
    })
}

fn finished(reason: &str, parts: Value) -> Response {
    sse(&[json!({"candidates":[{"content":{"parts":parts},"finishReason":reason}]})])
}

fn lookup(id: &str, key: &str) -> Value {
    json!({"functionCall":{"id":id,"name":"lookup","args":{"key":key}}})
}

fn pending_call(token: &str) -> Response {
    sse(&[json!({"candidates":[{
        "content":{"parts":[lookup("a", "x")]},
        "finishReason":"CONTINUATION","continuationToken":token
    }]})])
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
        let events = self
            .events(context, json!({"sessionId":"wire","reasoning":"high"}))
            .await?;
        let types: Vec<_> = events.iter().map(|e| e["type"].as_str().unwrap()).collect();
        assert_eq!(types, expected, "{events:?}");
        Ok(events)
    }

    async fn events(&self, context: &Value, options: Value) -> Result<Vec<Value>> {
        let response = self
            .client
            .post(format!("{}/stream", self.url))
            .bearer_auth(&self.token)
            .json(&json!({"modelId":MODEL,"options":options,"context":context}))
            .send()
            .await?
            .error_for_status()?;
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
        // A consumer can also dispatch from a rolling snapshot or terminal block.
        for event in events.iter().take_while(|e| e["type"] != "toolcall_start") {
            for field in ["partial", "message", "error"] {
                if let Some(blocks) = event[field]["content"].as_array() {
                    assert!(
                        blocks.iter().all(|b| b["type"] != "toolCall"),
                        "uncommitted tool call in {field}: {event}"
                    );
                }
            }
        }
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
    let models = catalog["models"].as_array().unwrap();
    assert_eq!(models.len(), 1, "fixture account only offers {CLOUD_MODEL}");
    let model = &models[0];
    assert_eq!(model["id"], MODEL);
    assert_eq!(model["provider"], "antigravity-cli");
    assert_eq!(model["api"], "pi-native-agy");

    let events = g.events(&prompt(), json!({"reasoning":"xhigh"})).await?;
    let error = &events.last().unwrap()["error"];
    assert_eq!(error["stopReason"], "error");
    assert!(error["errorMessage"].as_str().unwrap().contains("xhigh"));
    g.requests(0);
    Ok(())
}

const TEXT: &[&str] = &["start", "text_start", "text_delta", "text_end", "done"];

#[tokio::test]
async fn cache_key_alone_reuses_the_session_and_cascade_only_for_that_key() -> Result<()> {
    let keys = ["alpha", "alpha", "beta"];
    let g = Gateway::start(keys.map(|_| finished("STOP", json!([{"text":"ok"}])))).await?;
    for key in keys {
        let options = json!({"promptCacheKey":key,"reasoning":"high"});
        let events = g.events(&prompt(), options).await?;
        assert_eq!(events.last().unwrap()["reason"], "stop");
    }
    let requests = g.requests(3);
    for path in ["/request/sessionId", "/request/labels/cascade_id"] {
        let ids: Vec<_> = requests
            .iter()
            .map(|r| r.pointer(path).unwrap().as_str().unwrap())
            .collect();
        assert_eq!(ids[0], ids[1], "{path} changed for the same key");
        assert_ne!(ids[0], ids[2], "{path} crossed cache keys");
    }
    Ok(())
}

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

#[tokio::test]
async fn interrupted_calls_keep_their_own_results_even_after_another_assistant() -> Result<()> {
    let g = Gateway::start([finished("STOP", json!([{"text":"resumed"}]))]).await?;
    let context = json!({"messages":[
        {"role":"user","content":"first"},
        {"role":"assistant","stopReason":"aborted","content":[
            {"type":"toolCall","id":"a","name":"lookup","arguments":{"key":"x"}},
            {"type":"toolCall","id":"not-run","name":"lookup","arguments":{}}
        ]},
        {"role":"toolResult","toolCallId":"a","content":[{"type":"text","text":"first result"}]},
        {"role":"user","content":"second"},
        {"role":"assistant","stopReason":"error","content":[
            {"type":"toolCall","id":"a","name":"lookup","arguments":{"key":"y"}}
        ]},
        {"role":"assistant","content":[{"type":"text","text":"waiting"}]},
        {"role":"toolResult","toolCallId":"a","content":[{"type":"text","text":"late result"}]},
        {"role":"user","content":"resume"}
    ]});
    g.stream(&context, TEXT).await?;
    let turns = &g.requests(1)[0]["request"]["contents"];
    for (i, key, output) in [(1, "x", "first result"), (4, "y", "late result")] {
        assert_eq!(turns[i], json!({"role":"model","parts":[lookup("a",key)]}));
        assert_eq!(
            turns[i + 1],
            json!({"role":"user","parts":[
                {"functionResponse":{"id":"a","name":"lookup","response":{"output":output}}}
            ]})
        );
    }
    assert_eq!(turns[6]["parts"][0]["text"], "waiting");
    Ok(())
}

#[tokio::test]
async fn replay_keeps_visible_summaries_and_media_without_unusable_signatures() -> Result<()> {
    let g = Gateway::start([finished("STOP", json!([{"text":"ok"}]))]).await?;
    let audio = json!({"type":"audio","mimeType":"audio/wav","data":"YXVkaW8="});
    let context = json!({"messages":[
        {"role":"user","content":[audio,
            {"type":"video","videoId":"clip","mimeType":"video/mp4","sourcePath":"clip.mp4",
             "preview":{"type":"image","mimeType":"image/png","data":"cGlj"}}
        ]},
        {"role":"assistant","api":"pi-native-agy","provider":"antigravity-cli","model":"gemini-4-argon",
            "content":[
                {"type":"thinking","summary":true,"thinking":"visible plan","thinkingSignature":"c2lnQQ=="},
                {"type":"thinking","thinking":"not a public summary"},
                {"type":"text","text":"prior answer"}
            ]},
        {"role":"user","content":"check"},
        {"role":"assistant","api":"pi-native-agy","provider":"antigravity-cli","model":MODEL,
            "content":[{"type":"toolCall","id":"a","name":"lookup","arguments":{"key":"x"},
                "thoughtSignature":"not base64!"}]},
        {"role":"toolResult","toolCallId":"a","content":[audio,
            {"type":"video","videoId":"other","mimeType":"video/mp4","sourcePath":"other.mp4"}
        ]}
    ]});
    g.stream(&context, TEXT).await?;
    let turns = &g.requests(1)[0]["request"]["contents"];
    let input = &turns[0]["parts"];
    assert!(input[0]["text"].as_str().unwrap().contains("audio"));
    assert_eq!(
        input[1]["inlineData"],
        json!({"mimeType":"image/png","data":"cGlj"})
    );
    assert_eq!(
        turns[1]["parts"],
        json!([{"text":"visible plan"},{"text":"prior answer"}])
    );
    assert_eq!(turns[3]["parts"][0], lookup("a", "x"));
    let output = turns[4]["parts"][0]["functionResponse"]["response"]["output"]
        .as_str()
        .unwrap();
    assert!(
        output.contains("audio") && output.contains("video"),
        "{output}"
    );
    Ok(())
}

fn prompt() -> Value {
    json!({"messages":[{"role":"user","content":"hello"}]})
}

#[tokio::test]
async fn upstream_errors_preserve_quota_tail_and_retry_after_without_retry() -> Result<()> {
    let quota = format!("daily limit: {} Please retry in 31s.", "東京".repeat(4096));
    let g = Gateway::start([
        failure(StatusCode::TOO_MANY_REQUESTS, "RESOURCE_EXHAUSTED", &quota),
        (
            [("retry-after", "12")],
            failure(StatusCode::SERVICE_UNAVAILABLE, "UNAVAILABLE", "busy"),
        )
            .into_response(),
    ])
    .await?;
    let events = g.stream(&prompt(), &["start", "error"]).await?;
    let error = &events[1]["error"];
    assert_eq!(error["stopReason"], "error");
    assert_eq!(error["errorStatus"], 429);
    let message = error["errorMessage"].as_str().unwrap();
    assert!(message.contains("daily limit") && message.contains("retry in 31s"));
    g.requests(1);

    let events = g.stream(&prompt(), &["start", "error"]).await?;
    let error = &events[1]["error"];
    assert_eq!(error["errorStatus"], 503);
    assert!(
        error["errorMessage"]
            .as_str()
            .unwrap()
            .contains("retry-after-ms=12000"),
        "{error}"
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
    let g = Gateway::start([
        sse(&[
            json!({"candidates":[{"content":{"parts":[lookup("once","x")]}}]}),
            json!({"error":{"code":404,"status":"NOT_FOUND","message":"lost stream"}}),
        ]),
        pending_call("next"),
        failure(StatusCode::NOT_FOUND, "NOT_FOUND", "lost continuation"),
    ])
    .await?;
    for attempts in [1, 2] {
        let events = g.stream(&prompt(), &["start", "error"]).await?;
        assert_eq!(events[1]["error"]["errorStatus"], 404);
        g.requests(attempts);
    }
    Ok(())
}

#[tokio::test]
async fn incomplete_calls_end_at_length_without_dispatch() -> Result<()> {
    let g = Gateway::start([
        finished("MAX_TOKENS", json!([lookup("a", "x")])),
        finished(
            "CONTINUATION",
            json!([lookup("a", "x"), {"text":"partial"}]),
        ),
    ])
    .await?;
    for expected in [&["start", "done"][..], TEXT] {
        let events = g.stream(&prompt(), expected).await?;
        let done = events.last().unwrap();
        assert_eq!(done["reason"], "length");
        assert_eq!(done["message"]["stopReason"], "length");
        g.requests(1);
    }
    Ok(())
}

#[tokio::test]
async fn invalid_continuations_and_unfinished_calls_fail_without_dispatch_or_replay() -> Result<()>
{
    let eof = sse(&[json!({"candidates":[{"content":{"parts":[lookup("a","x")]}}]})]);
    let conflict = finished("STOP", json!([lookup("a", "changed")]));
    let malformed = finished("MALFORMED_FUNCTION_CALL", json!([lookup("a", "x")]));
    let late_error = sse(&[
        json!({"candidates":[{"content":{"parts":[lookup("a","x")]},"finishReason":"STOP"}]}),
        json!({"error":{"code":500,"message":"invalid trailing frame"}}),
    ]);
    let g = Gateway::start([]).await?;
    for (case, replies) in [
        ("missing finish", vec![eof]),
        ("error after STOP", vec![late_error]),
        ("malformed after call", vec![malformed]),
        ("empty token", vec![pending_call("")]),
        (
            "token cycle",
            vec![
                pending_call("one"),
                pending_call("two"),
                pending_call("one"),
            ],
        ),
        ("conflicting id", vec![pending_call("one"), conflict]),
    ] {
        let attempts = replies.len();
        g.cloud.lock().unwrap().replies.extend(replies);
        let events = g.stream(&prompt(), &["start", "error"]).await?;
        assert_eq!(events[1]["error"]["stopReason"], "error", "{case}");
        g.requests(attempts);
    }
    Ok(())
}

#[tokio::test]
async fn resumed_calls_commit_once_per_id_with_their_trailing_signature() -> Result<()> {
    let g = Gateway::start([
        pending_call("next"),
        sse(&[
            json!({"candidates":[{"content":{"parts":[lookup("a","x"),lookup("b","x")]}}]}),
            json!({"candidates":[{"content":{"parts":[{"thoughtSignature":"c2lnQg=="}]},
                "finishReason":"STOP"}]}),
        ]),
    ])
    .await?;
    let events = g
        .stream(
            &prompt(),
            &[
                "start",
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
    let calls = json!([
        {"type":"toolCall","id":"a","name":"lookup","arguments":{"key":"x"}},
        {"type":"toolCall","id":"b","name":"lookup","arguments":{"key":"x"},"thoughtSignature":"c2lnQg=="}
    ]);
    assert_eq!(events[3]["toolCall"], calls[0]);
    assert_eq!(events[6]["toolCall"], calls[1]);
    assert_eq!(events[7]["reason"], "toolUse");
    assert_eq!(events[7]["message"]["content"], calls);
    assert_eq!(g.requests(2)[1]["request"]["continuationToken"], "next");
    Ok(())
}

#[tokio::test]
async fn sparse_usage_merges_per_segment_and_zero_resets_only_the_reported_fields() -> Result<()> {
    let g = Gateway::start([
        sse(&[
            json!({"usageMetadata":{"promptTokenCount":100,"cachedContentTokenCount":80,
                "cacheWriteTokenCount":5,"thoughtsTokenCount":2,
                "candidatesTokenCount":8,"totalTokenCount":110}}),
            json!({"usageMetadata":{"candidatesTokenCount":11,"totalTokenCount":113}}),
            json!({"usageMetadata":{},"candidates":[{"finishReason":"CONTINUATION",
                "continuationToken":"next"}]}),
        ]),
        sse(&[
            json!({"usageMetadata":{"promptTokenCount":113,"cachedContentTokenCount":40,
                "cacheWriteTokenCount":10,"thoughtsTokenCount":3,
                "candidatesTokenCount":4,"totalTokenCount":120}}),
            json!({"usageMetadata":{"cachedContentTokenCount":0,"cacheWriteTokenCount":0,
                "thoughtsTokenCount":0,
                "totalTokenCount":117},"candidates":[{"content":{"parts":[{"text":"ok"}]},
                "finishReason":"STOP"}]}),
        ]),
    ])
    .await?;
    let events = g.stream(&prompt(), TEXT).await?;
    let usage = &events[4]["message"]["usage"];
    assert_eq!(usage["input"], 128);
    assert_eq!(usage["cacheRead"], 80);
    assert_eq!(usage["cacheWrite"], 5);
    assert_eq!(usage["output"], 17);
    assert_eq!(usage["reasoningTokens"], 2);
    assert_eq!(usage["totalTokens"], 230);
    assert_eq!(usage["contextTokens"], 117);
    g.requests(2);
    Ok(())
}

#[tokio::test]
async fn empty_and_malformed_turns_recover_only_within_the_retry_budget() -> Result<()> {
    for (finish, attempts) in [
        ("STOP", 3),
        ("MALFORMED_FUNCTION_CALL", 2),
        ("MALFORMED_RESPONSE", 2),
    ] {
        let failures = |n| (0..n).map(move |_| finished(finish, json!([])));
        let recovered = finished("STOP", json!([{"text":"recovered"}]));
        let g = Gateway::start(
            failures(attempts - 1)
                .chain([recovered])
                .chain(failures(attempts)),
        )
        .await?;
        let events = g.stream(&prompt(), TEXT).await?;
        assert_eq!(events[2]["delta"], "recovered", "{finish}");
        assert_eq!(events[4]["reason"], "stop");
        g.requests(attempts);

        let events = g.stream(&prompt(), &["start", "error"]).await?;
        let error = &events[1]["error"];
        assert_eq!(error["stopReason"], "error", "{finish}");
        if finish != "STOP" {
            assert!(error["errorMessage"].as_str().unwrap().contains(finish));
        }
        g.requests(attempts);
    }
    Ok(())
}

#[tokio::test]
async fn done_marker_ends_an_open_body_but_does_not_replace_a_finish_reason() -> Result<()> {
    let g = Gateway::start([
        open_after_done(&[json!({"candidates":[{"content":{"parts":[
            {"text":"preview"},{"inlineData":{"mimeType":"image/png","data":"cGlj"}}
        ]},"finishReason":"STOP"}]})]),
        open_after_done(&[json!({"candidates":[{"content":{"parts":[lookup("a","x")]}}]})]),
    ])
    .await?;
    let expected = [
        "start",
        "text_start",
        "text_delta",
        "text_end",
        "image_end",
        "done",
    ];
    let events = timeout(Duration::from_secs(15), g.stream(&prompt(), &expected))
        .await
        .context("gateway waited for EOF after [DONE]")??;
    let image = json!({"type":"image","mimeType":"image/png","data":"cGlj"});
    assert_eq!(events[4]["contentIndex"], 1);
    assert_eq!(events[4]["content"], image);
    assert_eq!(events[5]["reason"], "stop");
    assert_eq!(
        events[5]["message"]["content"],
        json!([{"type":"text","text":"preview"}, image])
    );

    let events = timeout(
        Duration::from_secs(15),
        g.stream(&prompt(), &["start", "error"]),
    )
    .await
    .context("gateway waited for EOF on an incomplete turn")??;
    assert!(
        events[1]["error"]["errorMessage"]
            .as_str()
            .unwrap()
            .contains("finish reason")
    );
    g.requests(2);
    Ok(())
}

#[tokio::test]
async fn burst_coalescing_preserves_every_utf8_delta_and_rolling_snapshot() -> Result<()> {
    let mut frames = Vec::new();
    let mut expected = String::new();
    for i in 0..256 {
        let piece = format!("東京/{i}|");
        expected.push_str(&piece);
        frames.push(json!({"candidates":[{"content":{"parts":[{"text":piece}]}}]}));
    }
    frames.push(json!({"candidates":[{"finishReason":"STOP"}]}));
    let g = Gateway::start([sse(&frames)]).await?;
    let events = g.events(&prompt(), json!({"reasoning":"high"})).await?;
    let mut received = String::new();
    let mut count = 0;
    for event in events.iter().filter(|e| e["type"] == "text_delta") {
        received.push_str(event["delta"].as_str().unwrap());
        assert_eq!(event["partial"]["content"][0]["text"], received);
        count += 1;
    }
    assert!(count < 256, "emitted one snapshot per upstream chunk");
    assert_eq!(received, expected);
    let done = events.last().unwrap();
    assert_eq!(done["reason"], "stop");
    assert_eq!(done["message"]["content"][0]["text"], expected);
    g.requests(1);
    Ok(())
}
