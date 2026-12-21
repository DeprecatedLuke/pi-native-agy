use crate::{Grant, acp::Pool, now_ms, relay::Route, request::Input};
use anyhow::{Context, Result, bail, ensure};
use axum::response::sse::Event;
use futures_util::TryStreamExt;
use reqwest::{Client, StatusCode};
use serde_json::{Value, json};
use std::{
    convert::Infallible,
    io,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    sync::mpsc,
};
use tokio_util::io::StreamReader;
use uuid::Uuid;

type Sender = mpsc::Sender<Result<Event, Infallible>>;

#[derive(Default, Clone, Copy)]
struct Counts {
    input: u64,
    output: u64,
    thoughts: u64,
    cache: u64,
    total: u64,
    context: u64,
}
impl Counts {
    // Frames report cumulative usage within a segment, not deltas. A resumed
    // segment is billed separately but already includes its prefix in context.
    fn with_segment(self, m: &Value) -> Self {
        let n = |key: &str| m[key].as_u64().unwrap_or(0);
        let thoughts = n("thoughtsTokenCount");
        let output = n("candidatesTokenCount") + thoughts;
        let prompt = match n("promptTokenCount") {
            0 => n("totalTokenCount").saturating_sub(output),
            count => count,
        };
        let cache = prompt.min(n("cachedContentTokenCount"));
        let context = match n("totalTokenCount") {
            0 => prompt + output,
            count => count,
        };
        Self {
            input: self.input + prompt - cache,
            output: self.output + output,
            thoughts: self.thoughts + thoughts,
            cache: self.cache + cache,
            total: self.total + context,
            context,
        }
    }
    fn usage(&self, price: &Value) -> Value {
        let cost =
            |key: &str, n: u64| price[key].as_f64().unwrap_or_default() * n as f64 / 1_000_000.0;
        let input = cost("input", self.input);
        let output = cost("output", self.output);
        let read = cost("cacheRead", self.cache);
        json!({
            "input": self.input,
            "cacheRead": self.cache,
            "cacheWrite": 0,
            "output": self.output,
            "reasoningTokens": self.thoughts,
            "contextTokens": self.context,
            "totalTokens": self.total,
            "cost": {
                "input": input, "output": output, "cacheRead": read, "cacheWrite": 0,
                "total": input + output + read
            }
        })
    }
}

// pi-native requires a full rolling snapshot on each delta. Borrow it so
// serializing a delta doesn't also deep-copy the cumulative response.
#[derive(serde::Serialize)]
struct WireEvent<'a> {
    #[serde(flatten)]
    fields: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    partial: Option<&'a Value>,
}

struct Turn<'a> {
    tx: Option<&'a Sender>,
    message: Value,
    started: Instant,
    open: Option<&'static str>,
    finish: Option<String>,
    continuation: Option<String>,
    usage: Counts,
    prior: Counts,
    price: Value,
}
impl Turn<'_> {
    async fn emit(&self, event: Value) -> Result<()> {
        if let Some(tx) = self.tx {
            let terminal = matches!(event["type"].as_str(), Some("done" | "error"));
            let wire = WireEvent {
                fields: event,
                partial: (!terminal).then_some(&self.message),
            };
            tx.send(Ok(Event::default().json_data(wire)?))
                .await
                .map_err(|_| anyhow::anyhow!("Client disconnected"))?;
        }
        Ok(())
    }
    async fn close_block(&mut self) -> Result<()> {
        if let Some(kind) = self.open.take() {
            let i = self.message["content"].as_array().unwrap().len() - 1;
            self.emit(json!({
                "type": format!("{kind}_end"),
                "contentIndex": i,
                "content": self.message["content"][i][kind]
            }))
            .await?;
        }
        Ok(())
    }
    async fn part(&mut self, p: &Value) -> Result<()> {
        let sig = p["thoughtSignature"].as_str().filter(|s| !s.is_empty());
        if let Some(call) = p.get("functionCall") {
            self.close_block().await?;
            ensure!(
                !call["willContinue"].as_bool().unwrap_or(false)
                    && call.get("partialArgs").is_none(),
                "Unexpected partial agy function call"
            );
            let name = call["name"]
                .as_str()
                .filter(|name| !name.is_empty())
                .context("Function call omitted its name")?;
            let args = call
                .get("args")
                .filter(|a| !a.is_null())
                .cloned()
                .unwrap_or_else(|| json!({}));
            ensure!(args.is_object(), "Invalid function arguments");
            let blocks = self.message["content"].as_array_mut().unwrap();
            let i = blocks.len();
            let id = call["id"]
                .as_str()
                .filter(|s| !s.is_empty() && !blocks.iter().any(|b| b["id"] == *s))
                .map(str::to_owned)
                .unwrap_or_else(|| Uuid::new_v4().to_string());
            let mut block = json!({"type":"toolCall","id":id,"name":name,"arguments":args});
            if let Some(s) = sig {
                block["thoughtSignature"] = json!(s);
            }
            blocks.push(block.clone());
            self.emit(json!({"type":"toolcall_start","contentIndex":i}))
                .await?;
            self.emit(json!({"type":"toolcall_delta","contentIndex":i,"delta":args.to_string()}))
                .await?;
            return self
                .emit(json!({"type":"toolcall_end","contentIndex":i,"toolCall":block}))
                .await;
        }
        let text = p["text"].as_str().unwrap_or_default();
        if text.is_empty() {
            let Some(sig) = sig else { return Ok(()) };
            // An unmarked trailing signature signs the preceding part. Opening
            // an empty text block here would detach it from the thought.
            if p["thought"] != true {
                if let Some(kind) = self.open {
                    let block = self.message["content"]
                        .as_array_mut()
                        .unwrap()
                        .last_mut()
                        .unwrap();
                    block[format!("{kind}Signature")] = json!(sig);
                }
                return Ok(());
            }
        }
        let kind = if p["thought"] == true {
            "thinking"
        } else {
            "text"
        };
        let new = self.open != Some(kind);
        if new {
            self.close_block().await?;
            self.open = Some(kind);
        }
        let blocks = self.message["content"].as_array_mut().unwrap();
        if new {
            let mut block = json!({"type":kind,(kind):""});
            if kind == "thinking" {
                block["summary"] = json!(true);
            }
            blocks.push(block);
        }
        let i = blocks.len() - 1;
        if let Some(s) = sig {
            blocks[i][format!("{kind}Signature")] = json!(s);
        }
        if new {
            self.emit(json!({"type":format!("{kind}_start"),"contentIndex":i}))
                .await?;
        }
        if !text.is_empty() {
            if let Value::String(value) = &mut self.message["content"][i][kind] {
                value.push_str(text);
            }
            self.emit(json!({"type":format!("{kind}_delta"),"contentIndex":i,"delta":text}))
                .await?;
        }
        Ok(())
    }
    async fn frame(&mut self, data: &str) -> Result<()> {
        if data.trim().is_empty() || data.trim() == "[DONE]" {
            return Ok(());
        }
        let frame: Value = serde_json::from_str(data).context("Invalid agy SSE JSON")?;
        let r = frame.get("response").unwrap_or(&frame);
        if let Some(e) = frame.get("error").or_else(|| r.get("error")) {
            let status = e["code"]
                .as_u64()
                .and_then(|n| u16::try_from(n).ok())
                .and_then(|n| StatusCode::from_u16(n).ok())
                .unwrap_or(StatusCode::BAD_GATEWAY);
            return Err(upstream_error(status, e));
        }
        if let Some(id) = r["responseId"].as_str() {
            self.message["responseId"] = json!(id);
        }
        if let Some(reason) = r["promptFeedback"]["blockReason"].as_str() {
            bail!("agy prompt blocked: {reason}");
        }
        if let Some(m) = r.get("usageMetadata") {
            self.usage = self.prior.with_segment(m);
            self.message["usage"] = self.usage.usage(&self.price);
        }
        let c = &r["candidates"][0];
        if let Some(parts) = c["content"]["parts"].as_array() {
            if !parts.is_empty() && self.message["ttft"].is_null() {
                self.message["ttft"] = json!(self.started.elapsed().as_millis());
            }
            for p in parts {
                self.part(p).await?;
            }
        }
        if let Some(reason) = c["finishReason"].as_str() {
            match reason {
                "CONTINUATION" if c["continuationToken"].is_string() => {
                    self.continuation = c["continuationToken"].as_str().map(str::to_owned)
                }
                "STOP" => self.finish = Some("stop".into()),
                "CONTINUATION" | "MAX_TOKENS" => self.finish = Some("length".into()),
                _ => bail!("agy generation failed: {reason}"),
            }
        }
        Ok(())
    }

    async fn generate(
        &mut self,
        client: &Client,
        mut route: Route,
        accept_empty: bool,
    ) -> Result<()> {
        for _ in 0..32 {
            let response = post(client, &route).await?;
            let bytes = response.bytes_stream().map_err(io::Error::other);
            let mut lines = BufReader::new(StreamReader::new(bytes)).lines();
            let mut data = String::new();
            while let Some(line) = lines.next_line().await? {
                if line.is_empty() {
                    self.frame(&data).await?;
                    data.clear();
                } else if let Some(value) = line.strip_prefix("data:") {
                    if !data.is_empty() {
                        data.push('\n');
                    }
                    data.push_str(value.trim_start());
                }
            }
            self.frame(&data).await?;
            if let Some(token) = self.continuation.take() {
                self.prior = self.usage;
                route.envelope["request"]["continuationToken"] = json!(token);
                continue;
            }
            self.close_block().await?;
            let mut reason = self
                .finish
                .take()
                .context("agy stream ended without a finish reason")?;
            let blocks = self.message["content"].as_array().unwrap();
            if blocks.iter().any(|b| b["type"] == "toolCall") {
                reason = "toolUse".into();
            }
            if reason == "stop" && !accept_empty {
                ensure!(
                    blocks
                        .iter()
                        .any(|b| b["text"].as_str().is_some_and(|s| !s.trim().is_empty())),
                    "agy returned no text or tool calls"
                );
            }
            self.message["stopReason"] = json!(reason);
            return Ok(());
        }
        bail!("Too many agy continuation segments")
    }
}

fn upstream_error(status: StatusCode, error: &Value) -> anyhow::Error {
    let code = error["status"].as_str().unwrap_or("HTTP");
    let message = error["message"]
        .as_str()
        .or_else(|| status.canonical_reason())
        .unwrap_or("Upstream error");
    anyhow::anyhow!(
        "agy {code}: {}",
        message.chars().take(2048).collect::<String>()
    )
    .context(status)
}

async fn post(client: &Client, route: &Route) -> Result<reqwest::Response> {
    let body = axum::body::Bytes::from(serde_json::to_vec(&route.envelope)?);
    for attempt in 0..=1 {
        let res = client
            .post(&route.url)
            .headers(route.headers.clone())
            .body(body.clone())
            .send()
            .await?;
        let status = res.status();
        if status.is_success() {
            ensure!(
                res.headers()
                    .get("content-type")
                    .and_then(|h| h.to_str().ok())
                    .is_some_and(|s| s.starts_with("text/event-stream")),
                "Expected agy SSE response"
            );
            return Ok(res);
        }
        let error = res.json::<Value>().await.unwrap_or_default();
        // Retry a transient NOT_FOUND only before streaming. Replaying partial
        // output could duplicate a tool call already accepted by the client.
        if attempt == 0
            && status == StatusCode::NOT_FOUND
            && error["error"]["status"] == "NOT_FOUND"
        {
            tokio::time::sleep(Duration::from_millis(350)).await;
        } else {
            return Err(upstream_error(status, &error["error"]));
        }
    }
    unreachable!()
}

pub async fn run(
    pool: &Pool,
    grant: Option<Grant>,
    model: Value,
    input: Input,
    session: String,
    tx: Option<&Sender>,
) -> Value {
    let usage = Counts::default();
    let mut turn = Turn {
        tx,
        started: Instant::now(),
        open: None,
        finish: None,
        continuation: None,
        usage,
        prior: usage,
        price: model["cost"].clone(),
        message: json!({
            "role": "assistant",
            "content": [],
            "api": model["api"],
            "provider": model["provider"],
            "model": model["id"],
            "usage": usage.usage(&model["cost"]),
            "stopReason": "stop",
            "timestamp": now_ms()
        }),
    };
    let generated: Result<()> = async {
        turn.emit(json!({"type":"start"})).await?;
        let route = pool
            .route(
                grant.as_ref(),
                &session,
                model["id"].as_str().unwrap(),
                &input.effort,
            )
            .await?;
        let mut route = route.apply(input.body)?;
        if input.hide_thinking
            && let Some(cfg) = route
                .envelope
                .pointer_mut("/request/generationConfig/thinkingConfig")
        {
            cfg["includeThoughts"] = json!(false);
        }
        turn.generate(&pool.client, route, input.accept_empty).await
    }
    .await;
    turn.message["duration"] = json!(turn.started.elapsed().as_millis());
    if let Err(err) = generated {
        if let Some(status) = err.downcast_ref::<StatusCode>() {
            turn.message["errorStatus"] = json!(status.as_u16());
        }
        turn.message["stopReason"] = json!("error");
        turn.message["errorMessage"] = json!(format!("{err:#}"));
        let _ = turn
            .emit(json!({"type":"error","reason":"error","error":turn.message}))
            .await;
    } else {
        let _ = turn
            .emit(json!({"type":"done","reason":turn.message["stopReason"],"message":turn.message}))
            .await;
    }
    if let Some(tx) = tx {
        let _ = tx.send(Ok(Event::default().data("[DONE]"))).await;
    }
    turn.message
}
