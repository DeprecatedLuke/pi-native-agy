use crate::{acp::Pool, now_ms, request::Input, usage::Usage};
use anyhow::{Context, Result, bail};
use axum::{http::StatusCode, response::sse::Event};
use serde_json::{Value, json};
use std::{convert::Infallible, time::Duration};
use tokio::{sync::mpsc, time::Instant};

#[cfg(all(debug_assertions, feature = "fixtures"))]
use {
    crate::{
        request::signature,
        upstream::{self, Route},
    },
    anyhow::ensure,
    futures_util::TryStreamExt,
    reqwest::Client,
    std::collections::{HashMap, HashSet},
    tokio::io::{AsyncBufReadExt, BufReader},
    tokio_util::io::StreamReader,
    uuid::Uuid,
};

pub(crate) type Sender = mpsc::Sender<Result<Event, Infallible>>;
#[cfg(all(debug_assertions, feature = "fixtures"))]
const MAX_SEGMENTS: usize = 32;
const FLUSH_INTERVAL: Duration = Duration::from_millis(50);

#[derive(serde::Serialize)]
struct WireEvent<'a> {
    #[serde(flatten)]
    fields: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    partial: Option<&'a Value>,
}

#[cfg(all(debug_assertions, feature = "fixtures"))]
enum Finish {
    Stop,
    Length,
    Resume(String),
    Malformed(String),
}

pub struct Turn<'a> {
    tx: &'a Sender,
    pub message: Value,
    pub started: Instant,
    open: Option<&'static str>,
    sent: usize,
    pub flush_at: Option<Instant>,
    pub usage: Usage,
    pub price: &'a Value,
    pub hide_thinking: bool,
    // Everything from the first call onwards is private until the upstream
    // commits the turn. Even a partial snapshot can trigger early dispatch.
    #[cfg(all(debug_assertions, feature = "fixtures"))]
    staged: Vec<Value>,
    #[cfg(all(debug_assertions, feature = "fixtures"))]
    calls: HashMap<String, usize>,
    #[cfg(all(debug_assertions, feature = "fixtures"))]
    last_call: Option<usize>,
}

impl Turn<'_> {
    pub fn is_cancelled(&self) -> bool {
        self.tx.is_closed()
    }

    pub async fn cancelled(&self) {
        self.tx.closed().await
    }

    pub fn has_published(&self) -> bool {
        self.message["content"]
            .as_array()
            .is_some_and(|blocks| !blocks.is_empty())
    }

    pub(crate) fn cancel_handle(&self) -> Sender {
        self.tx.clone()
    }

    async fn emit(&self, fields: Value) -> Result<()> {
        let terminal = matches!(fields["type"].as_str(), Some("done" | "error"));
        let event = WireEvent {
            fields,
            partial: (!terminal).then_some(&self.message),
        };
        self.tx
            .send(Ok(Event::default().json_data(event)?))
            .await
            .map_err(|_| anyhow::anyhow!("Client disconnected"))
    }

    pub async fn flush(&mut self) -> Result<()> {
        self.flush_at = None;
        let Some(kind) = self.open else { return Ok(()) };
        let i = self.message["content"].as_array().unwrap().len() - 1;
        let text = self.message["content"][i][kind].as_str().unwrap();
        if self.sent < text.len() {
            self.emit(
                json!({"type":format!("{kind}_delta"),"contentIndex":i,"delta":&text[self.sent..]}),
            )
            .await?;
            self.sent = text.len();
        }
        Ok(())
    }

    pub async fn close_block(&mut self) -> Result<()> {
        self.flush().await?;
        if let Some(kind) = self.open.take() {
            let i = self.message["content"].as_array().unwrap().len() - 1;
            self.emit(json!({"type":format!("{kind}_end"),"contentIndex":i,"content":self.message["content"][i][kind]})).await?;
        }
        Ok(())
    }

    pub async fn publish(&mut self, mut block: Value) -> Result<()> {
        let kind = match block["type"].as_str() {
            Some("thinking") => "thinking",
            Some("text") => "text",
            Some("image") => "image",
            Some("toolCall") => "toolCall",
            _ => bail!("Unsupported output block"),
        };
        if self.open != Some(kind) {
            self.close_block().await?;
        }
        let blocks = self.message["content"].as_array_mut().unwrap();
        let i = blocks.len();
        if kind == "toolCall" {
            blocks.push(block.clone());
            self.emit(json!({"type":"toolcall_start","contentIndex":i}))
                .await?;
            self.emit(json!({"type":"toolcall_delta","contentIndex":i,"delta":block["arguments"].to_string()})).await?;
            return self
                .emit(json!({"type":"toolcall_end","contentIndex":i,"toolCall":block}))
                .await;
        }
        if kind == "image" {
            blocks.push(block);
            return self.emit(json!({"type":"image_end","contentIndex":i,"content":self.message["content"][i]})).await;
        }
        let first = self.open.is_none();
        if first {
            self.open = Some(kind);
            self.sent = 0;
            let mut start = json!({"type":kind,(kind):""});
            if kind == "thinking" {
                start["summary"] = json!(true);
            }
            blocks.push(start);
            self.emit(json!({"type":format!("{kind}_start"),"contentIndex":i}))
                .await?;
        }
        let last = self.message["content"]
            .as_array_mut()
            .unwrap()
            .last_mut()
            .unwrap();
        let sig = format!("{kind}Signature");
        if let Some(v) = block.get_mut(&sig) {
            last[&sig] = v.take();
        }
        let Value::String(text) = &mut last[kind] else {
            unreachable!()
        };
        text.push_str(block[kind].as_str().unwrap());
        // pi-native requires a full snapshot per event. Send the first token
        // immediately, then group bursts by growth or time, whichever is first.
        if first || text.len() - self.sent >= 1024.max(self.sent / 8) {
            self.flush().await?;
        } else if text.len() > self.sent {
            self.flush_at
                .get_or_insert_with(|| Instant::now() + FLUSH_INTERVAL);
        }
        Ok(())
    }
}

#[cfg(all(debug_assertions, feature = "fixtures"))]
impl Turn<'_> {
    fn stage_call(&mut self, call: &Value, sig: Option<&str>) -> Result<()> {
        ensure!(
            call["willContinue"] != true && call.get("partialArgs").is_none(),
            "Unexpected partial agy function call"
        );
        let name = call["name"]
            .as_str()
            .filter(|s| !s.trim().is_empty())
            .context("Function call omitted its name")?;
        let args = call
            .get("args")
            .filter(|a| !a.is_null())
            .cloned()
            .unwrap_or_else(|| json!({}));
        ensure!(args.is_object(), "Invalid function arguments");
        let id = call["id"]
            .as_str()
            .filter(|v| !v.trim().is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| Uuid::new_v4().to_string());
        let index = if let Some(&i) = self.calls.get(&id) {
            let previous = &self.staged[i];
            ensure!(
                previous["name"] == name && previous["arguments"] == args,
                "Conflicting tool call id {id}"
            );
            i
        } else {
            let i = self.staged.len();
            self.staged
                .push(json!({"type":"toolCall","id":id,"name":name,"arguments":args}));
            self.calls.insert(id, i);
            i
        };
        self.last_call = Some(index);
        if let Some(sig) = sig {
            self.staged[index]["thoughtSignature"] = json!(sig);
        }
        Ok(())
    }

    async fn part(&mut self, p: &Value) -> Result<()> {
        let sig = signature(&p["thoughtSignature"]);
        if let Some(call) = p.get("functionCall") {
            self.close_block().await?;
            return self.stage_call(call, sig);
        }
        let text = p["text"].as_str().unwrap_or_default();
        let thought = p["thought"] == true;
        if !thought
            && text.is_empty()
            && let Some(sig) = sig
            && p.get("inlineData").is_none()
            && p.get("fileData").is_none()
        {
            if let Some(i) = self.last_call {
                self.staged[i]["thoughtSignature"] = json!(sig);
            } else if let Some(last) = self
                .staged
                .last_mut()
                .or_else(|| self.message["content"].as_array_mut()?.last_mut())
            {
                let field = match last["type"].as_str() {
                    Some("text") => "textSignature",
                    Some("thinking") => "thinkingSignature",
                    _ => "thoughtSignature",
                };
                last[field] = json!(sig);
            }
            return Ok(());
        }
        self.last_call = None;
        let mut block = if let Some(data) = p.get("inlineData").or_else(|| p.get("fileData")) {
            let mime = data["mimeType"]
                .as_str()
                .context("Output omitted MIME type")?;
            ensure!(
                mime.starts_with("image/"),
                "Unsupported output media type {mime}"
            );
            let mut b = json!({"type":"image","mimeType":mime});
            if let Some(s) = data["data"].as_str().filter(|s| !s.is_empty()) {
                b["data"] = json!(s);
            } else {
                b["url"] = json!(data["fileUri"].as_str().context("Missing image output")?);
            }
            b
        } else {
            if thought && self.hide_thinking {
                return Ok(());
            }
            if text.is_empty() && sig.is_none() {
                ensure!(
                    p.get("text").is_some() || p.get("thoughtSignature").is_some(),
                    "Unsupported agy response part"
                );
                return Ok(());
            }
            if thought {
                json!({"type":"thinking","thinking":text,"summary":true})
            } else {
                json!({"type":"text","text":text})
            }
        };
        if let Some(sig) = sig {
            let field = match block["type"].as_str() {
                Some("text") => "textSignature",
                Some("thinking") => "thinkingSignature",
                _ => "thoughtSignature",
            };
            block[field] = json!(sig);
        }
        if self.staged.is_empty() {
            self.publish(block).await
        } else {
            self.staged.push(block);
            Ok(())
        }
    }

    async fn frame(&mut self, data: &str, finish: &mut Option<Finish>) -> Result<bool> {
        if data.trim().is_empty() {
            return Ok(false);
        }
        if data.trim() == "[DONE]" {
            return Ok(true);
        }
        let frame: Value = serde_json::from_str(data).context("Invalid agy SSE JSON")?;
        let r = frame.get("response").unwrap_or(&frame);
        if let Some(e) = frame.get("error").or_else(|| r.get("error")) {
            let status = e["code"]
                .as_u64()
                .and_then(|n| u16::try_from(n).ok())
                .and_then(|n| StatusCode::from_u16(n).ok())
                .unwrap_or(StatusCode::BAD_GATEWAY);
            return Err(upstream::error(status, e, None));
        }
        if let Some(id) = r["responseId"].as_str() {
            self.message["responseId"] = json!(id);
        }
        if let Some(reason) = r["promptFeedback"]["blockReason"].as_str() {
            bail!("agy prompt blocked: {reason}")
        }
        if let Some(m) = r.get("usageMetadata") {
            self.usage.merge(m);
            self.message["usage"] = self.usage.snapshot(self.price);
        }
        let c = &r["candidates"][0];
        if let Some(parts) = c["content"]["parts"].as_array().filter(|p| !p.is_empty()) {
            ensure!(finish.is_none(), "Content after agy finish reason");
            if self.message["ttft"].is_null() {
                self.message["ttft"] = json!(self.started.elapsed().as_millis());
            }
            for p in parts {
                self.part(p).await?;
            }
        }
        if let Some(reason) = c["finishReason"].as_str() {
            ensure!(finish.is_none(), "Multiple agy finish reasons");
            *finish = Some(match reason {
                "STOP" => Finish::Stop,
                "MAX_TOKENS" => Finish::Length,
                "CONTINUATION" if c["continuationToken"].is_null() => Finish::Length,
                "CONTINUATION" => Finish::Resume(
                    c["continuationToken"]
                        .as_str()
                        .context("Invalid agy continuation token")?
                        .to_owned(),
                ),
                "MALFORMED_RESPONSE" | "MALFORMED_FUNCTION_CALL" => {
                    Finish::Malformed(reason.to_owned())
                }
                _ => bail!("agy generation failed with finish reason: {reason}"),
            });
        }
        Ok(false)
    }

    async fn segment(&mut self, res: reqwest::Response) -> Result<Finish> {
        let stream = res.bytes_stream().map_err(std::io::Error::other);
        let mut lines = BufReader::new(StreamReader::new(stream)).lines();
        let mut data = String::new();
        let mut finish = None;
        loop {
            let next = if let Some(deadline) = self.flush_at {
                match tokio::time::timeout_at(deadline, lines.next_line()).await {
                    Ok(line) => line?,
                    Err(_) => {
                        self.flush().await?;
                        continue;
                    }
                }
            } else {
                lines.next_line().await?
            };
            match next.as_deref() {
                None | Some("") => {
                    if self.frame(&data, &mut finish).await? || next.is_none() {
                        break;
                    }
                    data.clear();
                }
                Some(line) => {
                    if let Some(v) = line.strip_prefix("data:") {
                        if !data.is_empty() {
                            data.push('\n');
                        }
                        data.push_str(v.trim_start());
                    }
                }
            }
        }
        finish.context("agy stream ended without a finish reason")
    }

    async fn generate(
        &mut self,
        client: &Client,
        mut route: Route,
        accept_empty: bool,
    ) -> Result<()> {
        let mut tokens = HashSet::new();
        let mut retries = 0;
        for leg in 0..MAX_SEGMENTS {
            let response = upstream::post(client, &route, leg == 0).await?;
            let finish = self.segment(response).await?;
            let blocks = self.message["content"].as_array().unwrap();
            let replayable = blocks.is_empty() && self.staged.is_empty() && tokens.is_empty();
            let complete = match finish {
                Finish::Resume(token) => {
                    ensure!(!token.trim().is_empty(), "Empty agy continuation token");
                    ensure!(
                        tokens.insert(token.clone()),
                        "Repeated agy continuation token"
                    );
                    route.envelope["request"]["continuationToken"] = json!(token);
                    self.usage.advance();
                    continue;
                }
                Finish::Malformed(reason) if !replayable || retries >= 1 => {
                    bail!("agy generation failed with finish reason: {reason}")
                }
                Finish::Stop
                    if !accept_empty
                        && self.calls.is_empty()
                        && !blocks.iter().any(|b| {
                            b["type"] == "image"
                                || b["text"].as_str().is_some_and(|s| !s.trim().is_empty())
                        }) =>
                {
                    ensure!(
                        replayable && retries < 2,
                        "agy returned no text or tool calls"
                    );
                    None
                }
                Finish::Malformed(_) => None,
                Finish::Stop => Some(true),
                Finish::Length => Some(false),
            };
            let Some(complete) = complete else {
                retries += 1;
                self.usage.advance();
                tokio::time::sleep(Duration::from_millis(150 * retries)).await;
                continue;
            };
            for block in std::mem::take(&mut self.staged) {
                if complete || block["type"] != "toolCall" {
                    self.publish(block).await?;
                }
            }
            self.close_block().await?;
            self.message["stopReason"] = json!(if !complete {
                "length"
            } else if self.calls.is_empty() {
                "stop"
            } else {
                "toolUse"
            });
            return Ok(());
        }
        bail!("Too many agy continuation segments")
    }
}

pub async fn run(pool: &Pool, model: Value, input: Input, session: String, tx: &Sender) {
    let usage = Usage::default();
    let mut turn = Turn {
        tx,
        started: Instant::now(),
        open: None,
        sent: 0,
        flush_at: None,
        price: &model["cost"],
        hide_thinking: input.hide_thinking,
        #[cfg(all(debug_assertions, feature = "fixtures"))]
        staged: Vec::new(),
        #[cfg(all(debug_assertions, feature = "fixtures"))]
        calls: HashMap::new(),
        #[cfg(all(debug_assertions, feature = "fixtures"))]
        last_call: None,
        message: json!({"role":"assistant","content":[],"api":model["api"],"provider":model["provider"],
            "model":model["id"],"usage":usage.snapshot(&model["cost"]),"stopReason":"stop","timestamp":now_ms()}),
        usage,
    };
    let generated: Result<()> = async {
        turn.emit(json!({"type":"start"})).await?;
        let _permit = pool
            .slots
            .try_acquire()
            .context("All agy dispatchers are busy")
            .context(StatusCode::SERVICE_UNAVAILABLE)?;
        let id = model["id"].as_str().context("Missing catalog ID")?;
        #[cfg(all(debug_assertions, feature = "fixtures"))]
        if let Some(port) = pool.wire_port {
            return tokio::select! {
                _ = tx.closed() => Ok(()),
                res = async {
                    let (client, route) = upstream::fixture(
                        pool,
                        port,
                        &session,
                        id,
                        input.body,
                        &input.effort,
                        input.effort_explicit,
                    )
                    .await?;
                    turn.generate(&client, route, input.accept_empty).await
                } => res,
            };
        }
        crate::agent::run(pool, &session, id, input, &mut turn).await
    }
    .await;
    if tx.is_closed() {
        return;
    }
    turn.message["duration"] = json!(turn.started.elapsed().as_millis());
    if let Err(err) = generated {
        let _ = turn.close_block().await;
        if let Some(status) = err.downcast_ref::<StatusCode>() {
            turn.message["errorStatus"] = json!(status.as_u16());
            // agy meters each model family on its own. The login still serves the others.
            if *status == StatusCode::TOO_MANY_REQUESTS {
                turn.message["errorModelScoped"] = json!(true);
            }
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
    let _ = tx.send(Ok(Event::default().data("[DONE]"))).await;
}
