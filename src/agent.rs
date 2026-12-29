use crate::{
    acp::{Pool, Worker},
    attempts,
    checkpoint::Tip,
    conversation::Source,
    mcp::{self, Call},
    prompt::{self, Fingerprint, MediaShape},
    request::{Input, ResultStamp},
    stream::Turn,
    tools,
};
use anyhow::{Context, Result, bail, ensure};
use axum::http::StatusCode;
use serde_json::{Value, json};
use std::{
    collections::{HashMap, VecDeque},
    time::Duration,
};
use tokio::time::{Instant, sleep_until, timeout};
use uuid::Uuid;

struct Announcement {
    id: String,
    name: String,
    args: Value,
}

impl Announcement {
    fn args(update: &Value) -> Value {
        let mut args = update
            .get("rawInput")
            .or_else(|| update.get("args"))
            .cloned()
            .unwrap_or_else(|| json!({}));
        if let Some(o) = args.as_object_mut() {
            o.remove("toolSummary");
        }
        args
    }
}

enum Hold {
    Permission(Value),
    Mcp(Call),
}

struct Pending {
    client_id: String,
    client_name: String,
    tool: Announcement,
    hold: Hold,
}

// agy lets a model repeat an invalid call without limit, one generation each.
const MAX_REJECTED: usize = 10;

#[derive(Default)]
pub struct State {
    prefix: Vec<Fingerprint>,
    results: Vec<Fingerprint>,
    turn_media: HashMap<usize, MediaShape>,
    result_media: HashMap<usize, MediaShape>,
    pending: Option<Pending>,
    automatic: Option<Fingerprint>,
    text_only: bool,
    announced: VecDeque<Announcement>,
    answered: HashMap<String, (Fingerprint, Value)>,
    occupied: Option<u64>,
    confirmed_step: Option<u64>,
    /// Calls agy rejected for bad arguments since the last valid one.
    rejected: usize,
}

impl From<Tip> for State {
    fn from(tip: Tip) -> Self {
        Self {
            prefix: tip.prefix,
            results: tip.results,
            turn_media: tip.turn_media,
            result_media: tip.result_media,
            confirmed_step: Some(tip.confirmed_step),
            ..Self::default()
        }
    }
}

impl State {
    pub fn parked(&self) -> bool {
        self.pending.is_some()
    }

    pub fn can_expand(&self, key: Fingerprint) -> bool {
        self.parked() && self.automatic == Some(key)
    }

    pub fn connected(&self) -> bool {
        self.pending
            .as_ref()
            .is_none_or(|p| !matches!(&p.hold, Hold::Mcp(c) if c.reply.is_closed()))
    }

    pub fn mcp_in_flight(&self) -> bool {
        self.pending
            .as_ref()
            .is_some_and(|p| matches!(p.hold, Hold::Mcp(_)))
    }

    pub fn yielded(&self) -> bool {
        self.pending
            .as_ref()
            .is_some_and(|p| p.client_name == "yield")
    }

    pub fn prefix_len(&self) -> usize {
        self.prefix.len()
    }

    pub fn same_completion(&self, other: &Self) -> bool {
        !self.parked()
            && !other.parked()
            && self.prefix == other.prefix
            && self.results == other.results
    }

    pub fn tip(&self, session: &str) -> Option<Tip> {
        Some(Tip {
            session: session.to_owned(),
            prefix: self.prefix.clone(),
            results: self.results.clone(),
            turn_media: self.turn_media.clone(),
            result_media: self.result_media.clone(),
            confirmed_step: self.confirmed_step?,
        })
    }

    fn answer(&mut self, id: String, call: Call, output: Value) -> Result<()> {
        let identity = prompt::digest(&(&call.name, &call.args))?;
        self.answered.insert(id, (identity, output.clone()));
        call.reply
            .send(output)
            .map_err(|_| anyhow::anyhow!("agy abandoned the MCP request"))
    }

    fn matches_prefix(
        &self,
        history: &[Fingerprint],
        entries: &[Value],
        defused: bool,
        results: &[ResultStamp],
        turn_media: &HashMap<usize, MediaShape>,
    ) -> bool {
        let Some((answer, prior)) = self.prefix.split_last() else {
            return false;
        };
        if history.len() <= self.prefix.len() {
            return false;
        }
        for (i, expected) in prior.iter().enumerate() {
            if history[i] != *expected
                && !self
                    .turn_media
                    .get(&i)
                    .zip(turn_media.get(&i))
                    .is_some_and(|(old, new)| old.matches_image_omission(new))
            {
                return false;
            }
        }
        if results.len() < self.results.len()
            || self
                .results
                .iter()
                .zip(results)
                .enumerate()
                .any(|(i, (old, new))| {
                    *old != new.digest
                        && !new.elided
                        && !self
                            .result_media
                            .get(&i)
                            .zip(new.media.as_ref())
                            .is_some_and(|(old, new)| old.matches_image_omission(new))
                })
        {
            return false;
        }
        if history[prior.len()] != *answer
            && !(defused && prompt::matches_rewritten_answer(&entries[prior.len()], answer))
        {
            return false;
        }
        true
    }

    fn accepts(
        &self,
        history: &[Fingerprint],
        entries: &[Value],
        defused: bool,
        results: &[ResultStamp],
        turn_media: &HashMap<usize, MediaShape>,
    ) -> bool {
        if !self.matches_prefix(history, entries, defused, results, turn_media) {
            return false;
        }
        let tail = &entries[self.prefix.len()..];
        if !tail.iter().all(|e| e["role"] == "user") {
            return false;
        }
        let reply = &tail[0]["parts"][0]["functionResponse"];
        match &self.pending {
            Some(p) => {
                reply["id"] == p.client_id && reply["name"] == p.client_name && self.connected()
            }
            None => reply.is_null(),
        }
    }

    // Warm forks clone a completed stop tip and replay only the unseen suffix
    // via prompt::prompts. Unlike direct worker resume, the suffix may include
    // intermediate model/tool turns (e.g. mid-turn /btw while main is streaming
    // or parked on toolUse, or a follow-up whose saved history dropped tools).
    fn accepts_fork(
        &self,
        history: &[Fingerprint],
        entries: &[Value],
        defused: bool,
        results: &[ResultStamp],
        turn_media: &HashMap<usize, MediaShape>,
    ) -> bool {
        if self.parked() {
            return false;
        }
        if !self.matches_prefix(history, entries, defused, results, turn_media) {
            return false;
        }
        let tail = &entries[self.prefix.len()..];
        !tail.is_empty()
            && !tail[0]["parts"]
                .as_array()
                .is_some_and(|parts| parts.iter().any(|p| p.get("functionResponse").is_some()))
    }
}

fn reported_status(text: &str) -> Option<StatusCode> {
    let (_, tail) = text.trim_start().lines().next()?.split_once("(code ")?;
    let (code, _) = tail.split_once(')')?;
    StatusCode::from_bytes(code.as_bytes())
        .ok()
        .filter(|c| c.is_client_error() || c.is_server_error())
}

fn failure(text: &str) -> anyhow::Error {
    let lower = text.to_ascii_lowercase();
    let code = if let Some(status) = reported_status(text) {
        Some(status)
    } else if lower.contains("resource_exhausted")
        || lower.contains("quota reached")
        || lower.contains("code 429")
    {
        Some(StatusCode::TOO_MANY_REQUESTS)
    } else if lower.contains("unauthenticated")
        || lower.contains("not logged in")
        || lower.contains("code 401")
    {
        Some(StatusCode::UNAUTHORIZED)
    } else if lower.contains("not_found") || lower.contains("code 404") {
        Some(StatusCode::NOT_FOUND)
    } else if lower.contains("code 503") || lower.contains("unavailable (code") {
        Some(StatusCode::SERVICE_UNAVAILABLE)
    } else {
        None
    };
    let error = anyhow::anyhow!("agy: {text}");
    match code {
        Some(c) => error.context(c),
        None => error,
    }
}

// agy 1.5.25 sends failures as a newline-framed message, sometimes with
// multiple lines of detail, followed by end_turn. An ordinary model reply
// can quote that exact message. A subsequent usage update or tool call
// identifies it as output; the final usage can include *earlier* tool legs.
#[derive(Default)]
struct Output {
    held: String,
    staged: Vec<Value>,
    visible: bool,
}

impl Output {
    fn text(&mut self, s: &str, seed: bool) {
        const RETRY: &str = "API error (attempt ";
        if s.starts_with("\n\u{26a0}") || self.held.ends_with('\n') && !self.held.trim().is_empty()
        {
            self.release(seed);
        }
        self.held.push_str(s);
        let line = self.held.trim_start();
        if line.starts_with('\u{26a0}') || RETRY.starts_with(line) || line.starts_with(RETRY) {
            return;
        }
        self.release(seed);
    }

    fn check_terminal(&self) -> Result<()> {
        let text = self.held.trim();
        let warning = text.strip_prefix('\u{26a0}');
        let detail = warning
            .unwrap_or(text)
            .trim_start_matches('\u{fe0f}')
            .trim_start();
        let retry = detail
            .strip_prefix("API error (attempt ")
            .and_then(|s| s.split_once("):"))
            .is_some_and(|(n, _)| n.parse::<u32>().is_ok());
        let framed = self.held.starts_with('\n') && self.held.ends_with('\n');
        if retry || (warning.is_some() && (framed || reported_status(detail).is_some())) {
            return Err(failure(text));
        }
        Ok(())
    }

    fn release(&mut self, seed: bool) {
        let text = std::mem::take(&mut self.held);
        if !seed && !text.is_empty() {
            self.staged.push(json!({"type":"text","text":text}));
        }
    }

    async fn finish(&mut self, worker: &mut Worker, turn: &mut Turn<'_>) -> Result<()> {
        self.release(false);
        if !self.staged.is_empty() {
            // Neither usage nor an ACP chunk is a commit point. A partial
            // snapshot is irreversible once an omp consumer has seen it.
            let (step, blocks, rejected) = attempts::confirm(
                worker,
                worker.state.confirmed_step,
                turn.hide_thinking,
                std::mem::take(&mut self.staged),
            )
            .await?;
            worker.state.confirmed_step = Some(step);
            worker.meter.rejected |= rejected;
            for block in blocks {
                self.visible |= block["type"] == "image"
                    || block["text"].as_str().is_some_and(|s| !s.trim().is_empty());
                turn.publish(block).await?;
            }
        }
        turn.close_block().await
    }
}

impl Worker {
    // Session-supplied servers have a fixed 180 s MCP deadline. Defer the
    // one-shot permission response until omp has finished, before that clock
    // starts. The permission and the later MCP request must match the same
    // announced tool; the actual operation is still validated and run by omp.
    fn permission(&mut self, msg: &Value) -> Option<(Announcement, Hold)> {
        let params = &msg["params"];
        if msg["method"] != "session/request_permission" || params["sessionId"] != self.session {
            return None;
        }
        let request = &params["toolCall"];
        let name = mcp::client_tool(request["name"].as_str()?)?;
        self.bridge.as_ref()?.routes.get(name)?;
        let option = params["options"]
            .as_array()?
            .iter()
            .find(|o| o["kind"] == "allow_once")?["optionId"]
            .as_str()?;
        let args = Announcement::args(request);
        let index = self
            .state
            .announced
            .iter()
            .position(|a| a.id == request["toolCallId"] && a.name == name && a.args == args)?;
        let grant = json!({"jsonrpc":"2.0","id":msg["id"],"result":{
            "outcome":{"outcome":"selected","optionId":option}
        }});
        Some((self.state.announced.remove(index)?, Hold::Permission(grant)))
    }

    async fn obtain_call(&mut self, tool: &Announcement, hold: Hold) -> Result<Call> {
        let call = match hold {
            Hold::Mcp(call) => call,
            Hold::Permission(grant) => {
                self.send(grant).await?;
                let bridge = self.bridge.as_mut().context("Missing MCP bridge")?;
                timeout(Duration::from_secs(10), bridge.next())
                    .await
                    .context("agy did not start the approved MCP call")??
            }
        };
        ensure!(
            call.session.as_deref().is_none_or(|id| id == self.session)
                && call.name == tool.name
                && call.args == tool.args,
            "MCP call did not match the approved tool and session"
        );
        Ok(call)
    }

    async fn reject_request(&mut self, msg: &Value) -> Result<()> {
        let id = &msg["id"];
        let reply = if msg["method"] == "session/request_permission" {
            json!({"jsonrpc":"2.0","id":id,"result":{"outcome":{"outcome":"cancelled"}}})
        } else {
            json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"Client operation unavailable"}})
        };
        self.send(reply).await
    }

    async fn begin_prompt(&mut self, blocks: Vec<Value>) -> Result<()> {
        let source = crate::conversation::Source::of(self);
        self.meter
            .begin(source, self.state.confirmed_step.is_none())
            .await;
        self.serial += 1;
        self.state.announced.clear();
        self.state.answered.clear();
        self.state.occupied = None;
        self.state.rejected = 0;
        self.send_prompt(blocks).await
    }

    async fn send_prompt(&mut self, blocks: Vec<Value>) -> Result<()> {
        self.bridge
            .as_mut()
            .context("Missing MCP bridge")?
            .ready()
            .await?;
        let mut msg = json!({"jsonrpc":"2.0","id":self.serial,"method":"session/prompt","params":{"sessionId":self.session}});
        msg["params"]["prompt"] = Value::Array(blocks);
        self.send(msg).await
    }

    // agy accepts steering by settling the previous prompt. Keep MCP held
    // until that acknowledgement so neither the tool result nor a sibling
    // can trigger another generation before the new input arrives.
    async fn steer(&mut self, blocks: Vec<Value>, turn: &mut Turn<'_>) -> Result<()> {
        let previous = self.serial;
        self.serial += 1;
        self.send_prompt(blocks).await?;
        self.drain(previous, turn).await
    }

    async fn interrupt(&mut self, turn: &mut Turn<'_>) -> Result<()> {
        self.send(
            json!({"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":self.session}}),
        )
        .await?;
        self.drain(self.serial, turn).await
    }

    async fn drain(&mut self, id: u32, turn: &mut Turn<'_>) -> Result<()> {
        loop {
            let line = self
                .lines
                .next_line()
                .await?
                .context("agy closed before settling the previous prompt")?;
            let msg: Value = serde_json::from_str(&line)?;
            if msg.get("method").is_some() {
                if !msg["id"].is_null() {
                    self.reject_request(&msg).await?;
                }
            } else if msg["id"] == id {
                ensure!(
                    msg["result"]["stopReason"] == "cancelled"
                        || (id != self.serial && msg["result"]["stopReason"] == "end_turn"),
                    "agy did not settle the parked prompt: {}",
                    msg["result"]["stopReason"]
                );
                turn.usage.add(
                    self.meter.remaining(&msg["result"]["usage"]),
                    self.state.occupied,
                );
                turn.message["usage"] = turn.usage.snapshot(turn.price);
                return Ok(());
            }
        }
    }

    // agy 1.5.25 can suppress *both* tool_call and request_permission for
    // a repeated id. A quiet stream alone is not evidence of that deadlock:
    // inspect only the last unfinished planner batch of this conversation.
    async fn unannounced_call(&self) -> Option<(u64, Fingerprint)> {
        let root = self.profile.clone()?;
        let sandboxed = self.sandboxed;
        let path = attempts::path(&self.session).ok()?;
        tokio::task::spawn_blocking(move || {
            use std::io::{Read, Seek, SeekFrom};
            let mut file = crate::sandbox::open_profile_file(&root, &path, sandboxed)?;
            let start = file.metadata().ok()?.len().saturating_sub(128 * 1024);
            file.seek(SeekFrom::Start(start)).ok()?;
            let mut tail = Vec::new();
            file.take(128 * 1024).read_to_end(&mut tail).ok()?;
            let mut lines = tail.rsplit(|b| *b == b'\n').filter(|s| !s.is_empty());
            // A continuation can append the duplicate to the *same* planner
            // step. In that case the transcript ends in the first tool's
            // result, not in a new planner step. Count completed siblings.
            let mut completed = 0;
            let mut planner = loop {
                let entry: Value = serde_json::from_slice(lines.next()?).ok()?;
                if entry["status"] != "DONE" {
                    return None;
                }
                match entry["type"].as_str()? {
                    "GENERIC" => completed += 1,
                    "PLANNER_RESPONSE" => break entry,
                    _ => return None,
                }
            };
            if completed == 0 {
                let prior: Value = serde_json::from_slice(lines.next()?).ok()?;
                if prior["type"] != "GENERIC" || prior["status"] != "DONE" {
                    return None;
                }
            }
            let step = planner["step_index"].as_u64()?;
            let call = planner["tool_calls"].as_array_mut()?.get_mut(completed)?;
            call["args"].as_object_mut()?.remove("toolSummary");
            let name = mcp::client_tool(call["name"].as_str()?)?;
            Some((step, prompt::digest(&(name, &call["args"])).ok()?))
        })
        .await
        .ok()?
    }

    fn announce(&mut self, update: &Value) -> Result<()> {
        if let Some(name) = update["name"].as_str().and_then(mcp::client_tool) {
            let id = update["toolCallId"]
                .as_str()
                .context("Missing ACP tool ID")?;
            if update["status"] == "failed"
                && self
                    .bridge
                    .as_ref()
                    .is_some_and(|b| b.routes.contains_key(name))
            {
                let error = &update["rawOutput"];
                // agy checks arguments itself, including the toolSummary it adds
                // to every tool. It returns this error to the model, which can
                // correct the call. No MCP call follows, so omp never sees it.
                if error
                    .as_str()
                    .is_some_and(|e| e.starts_with("invalid arguments"))
                {
                    self.state.rejected += 1;
                    ensure!(
                        self.state.rejected < MAX_REJECTED,
                        "agy rejected {MAX_REJECTED} tool calls in a row, last {name}: {error}"
                    );
                    return Ok(());
                }
                bail!("agy could not load MCP tool {name}: {error}");
            }
            ensure!(
                self.state.announced.len() < 256,
                "Too many outstanding agy calls"
            );
            self.state.rejected = 0;
            self.state.announced.push_back(Announcement {
                id: id.to_owned(),
                name: name.to_owned(),
                args: Announcement::args(update),
            });
        }
        Ok(())
    }

    fn announced_call(&mut self, call: &Call) -> Result<Announcement> {
        ensure!(
            call.session.as_deref().is_none_or(|id| id == self.session),
            "MCP call belongs to a different agy session"
        );
        let list = &mut self.state.announced;
        let index = list
            .iter()
            .position(|a| a.name == call.name && a.args == call.args)
            .context("MCP call did not match any ACP tool announcement")?;
        Ok(list.remove(index).unwrap())
    }

    async fn park(
        &mut self,
        announcement: Announcement,
        hold: Hold,
        output: &mut Output,
        turn: &mut Turn<'_>,
    ) -> Result<bool> {
        ensure!(
            !self.state.text_only,
            "agy attempted a tool with toolChoice=none"
        );
        if let Some((key, answer)) = self.state.answered.get(&announcement.id) {
            ensure!(
                *key == prompt::digest(&(&announcement.name, &announcement.args))?,
                "Conflicting calls with the same agy ID"
            );
            let answer = answer.clone();
            let call = self.obtain_call(&announcement, hold).await?;
            call.reply
                .send(answer)
                .map_err(|_| anyhow::anyhow!("Expired duplicate MCP request"))?;
            return Ok(false);
        }
        // Correlate on agy's original arguments and ID. Only the call sent
        // to omp (and its matching result) uses the client's tool identity.
        let route = self
            .bridge
            .as_ref()
            .and_then(|b| b.routes.get(&announcement.name))
            .context("Unregistered MCP tool")?;
        let (name, arguments) = match route.translate(&announcement.name, &announcement.args) {
            Ok(translated) => translated,
            Err(error) => {
                // A bad argument belongs to this call, not to its siblings.
                let failure = json!({
                    "content":[{"type":"text","text":error.to_string()}],
                    "isError":true
                });
                let call = self.obtain_call(&announcement, hold).await?;
                self.state.answer(announcement.id, call, failure)?;
                return Ok(false);
            }
        };
        let name = name.to_owned();
        output.finish(self, turn).await?;
        let id = Uuid::new_v4().to_string();
        let wave = self.meter.collect("toolUse").await;
        turn.usage.add(wave, self.state.occupied);
        turn.message["usage"] = turn.usage.snapshot(turn.price);
        turn.publish(json!({"type":"toolCall","id":id,"name":name,"arguments":arguments}))
            .await?;
        self.state.pending = Some(Pending {
            client_id: id,
            client_name: name,
            tool: announcement,
            hold,
        });
        turn.message["stopReason"] = json!("toolUse");
        Ok(true)
    }

    async fn drive(
        &mut self,
        turn: &mut Turn<'_>,
        seed: bool,
        require: bool,
        accept_empty: bool,
    ) -> Result<()> {
        let mut output = Output::default();
        let interval = Duration::from_millis(1500);
        let mut probe = Instant::now() + interval;
        let mut suspect = None;
        let mut recovered = false;
        let mut idle = Instant::now() + Duration::from_secs(300);
        loop {
            let line = tokio::select! {
                // Read ready ACP announcements before an already-queued MCP call.
                biased;
                _=sleep_until(idle)=>return Err(anyhow::anyhow!("Timed out waiting for agy").context(StatusCode::GATEWAY_TIMEOUT)),
                line=self.lines.next_line()=>line?.context("agy closed before completing the prompt")?,
                call=self.bridge.as_mut().context("Missing MCP bridge")?.next()=>{
                    let call=call?;
                    ensure!(!seed,"agy requested a tool before receiving the complete prompt");
                    let tool = self.announced_call(&call)?;
                    if self.park(tool,Hold::Mcp(call),&mut output,turn).await?{return Ok(());}
                    continue;
                }
                _=sleep_until(probe), if !self.state.answered.is_empty() && self.state.announced.is_empty()=>{
                    // The transcript can land before the corresponding ACP
                    // frame. Require the same stalled step on two probes.
                    let observed = self.unannounced_call().await;
                    let previous = std::mem::replace(&mut suspect, observed);
                    probe = Instant::now() + interval;
                    if let Some((_, key)) = observed.filter(|_| previous == observed) {
                        ensure!(
                            self.state.answered.values().any(|(old,_)| *old == key),
                            "agy stalled on an unannounced tool with conflicting arguments"
                        );
                        ensure!(!recovered, "agy repeated an already completed tool after recovery");
                        timeout(Duration::from_secs(10), self.interrupt(turn))
                            .await.context("agy could not drain a repeated tool call")??;
                        let prompt=json!({"type":"text","text":"Continue using the completed tool result. Do not repeat the completed action."});
                        let answers=std::mem::take(&mut self.state.answered);
                        self.begin_prompt(vec![prompt]).await?;
                        self.state.answered=answers;
                        recovered = true;
                        suspect = None;
                    }
                    continue;
                }
            };
            idle = Instant::now() + Duration::from_secs(300);
            let mut msg: Value = serde_json::from_str(&line).context("Invalid ACP frame")?;
            if msg.get("method").is_none() {
                if msg["id"] != self.serial {
                    continue;
                }
                if let Some(message) = msg["error"]["message"].as_str() {
                    return Err(failure(message));
                }
                let r = &msg["result"];
                turn.usage
                    .add(self.meter.remaining(&r["usage"]), self.state.occupied);
                turn.message["usage"] = turn.usage.snapshot(turn.price);
                if r["stopReason"] == "end_turn" {
                    output.check_terminal()?;
                }
                if seed {
                    ensure!(
                        r["stopReason"] == "end_turn",
                        "agy stopped during input delivery: {}",
                        r["stopReason"]
                    );
                    self.meter.finish().await;
                    return Ok(());
                }
                let reason = match r["stopReason"].as_str() {
                    Some("end_turn") => {
                        // The session preload alone cannot certify agent tool access.
                        self.bridge
                            .as_mut()
                            .context("Missing MCP bridge")?
                            .check_agent()
                            .await?;
                        ensure!(!require, "agy did not invoke the required client tool");
                        "stop"
                    }
                    Some("max_tokens" | "max_turn_requests") => "length",
                    Some("cancelled") => bail!("agy cancelled the request"),
                    reason => bail!("Unexpected agy stop reason: {reason:?}"),
                };
                output.finish(self, turn).await?;
                self.meter.finish().await;
                ensure!(
                    reason == "length" || output.visible || accept_empty,
                    "agy returned no text or tool calls"
                );
                turn.message["stopReason"] = json!(reason);
                return Ok(());
            }
            if !msg["id"].is_null() {
                if !seed && let Some((tool, hold)) = self.permission(&msg) {
                    if self.park(tool, hold, &mut output, turn).await? {
                        return Ok(());
                    }
                } else {
                    self.reject_request(&msg).await?;
                }
                continue;
            }
            if msg["method"] != "session/update" || msg["params"]["sessionId"] != self.session {
                continue;
            }
            let update = &mut msg["params"]["update"];
            match update["sessionUpdate"].as_str() {
                Some("usage_update") => {
                    if let Some(n) = update["used"].as_u64() {
                        self.state.occupied = Some(n);
                        output.release(seed);
                    }
                }
                Some("tool_call") => self.announce(update)?,
                Some("agent_message_chunk" | "agent_thought_chunk") => {
                    let thinking = update["sessionUpdate"] == "agent_thought_chunk";
                    if thinking && (seed || turn.hide_thinking) {
                        continue;
                    }
                    let content = update["content"].take();
                    match content["type"].as_str() {
                        Some("text") => {
                            let text =
                                content["text"].as_str().context("Invalid ACP text block")?;
                            if thinking {
                                output.release(false);
                                output
                                    .staged
                                    .push(json!({"type":"thinking","thinking":text}));
                            } else {
                                output.text(text, seed);
                            }
                        }
                        Some("image") if !seed => {
                            output.release(false);
                            output.staged.push(content);
                        }
                        _ if seed => (),
                        other => bail!("Unsupported agy output: {other:?}"),
                    }
                }
                _ => (),
            }
        }
    }
}

async fn spawn_cloned(
    pool: &Pool,
    candidate: crate::checkpoint::CloneSource,
    tools: &[tools::Tool],
    instructions: &str,
    model: &str,
    effort: &str,
) -> Option<Worker> {
    let tip = candidate.tip.clone();
    let dir = tokio::task::spawn_blocking(move || {
        crate::checkpoint::clone_to_scratch(&candidate.source, &candidate.tip)
    })
    .await
    .ok()?
    .ok()?;
    let session = tip.session.clone();
    let state = State::from(tip);
    let mut w = Worker::spawn(pool, Some(tools), instructions.to_owned(), dir, None).ok()?;
    w.session = session;
    w.state = state;
    // Never retry a generation, only a failed load before prompting.
    timeout(Duration::from_secs(60), w.configure(model, effort))
        .await
        .ok()?
        .ok()?;
    Some(w)
}

enum ForkCandidate {
    Pool(Box<crate::checkpoint::CloneSource>),
    Disk(std::path::PathBuf, usize),
}

impl ForkCandidate {
    fn prefix_len(&self) -> usize {
        match self {
            Self::Pool(c) => c.tip.prefix.len(),
            Self::Disk(_, len) => *len,
        }
    }

    fn tier_rank(&self) -> u8 {
        match self {
            Self::Pool(c) if c.is_live() => 2,
            Self::Pool(_) => 1,
            Self::Disk(_, _) => 0,
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn try_clone_fork(
    pool: &Pool,
    fork_key: Fingerprint,
    tools: &[tools::Tool],
    instructions: &str,
    model: &str,
    effort: &str,
    entries: &[Value],
    min_prefix: usize,
    accepts: &(impl Fn(&State) -> bool + Sync),
) -> Option<Worker> {
    if !pool.sandboxed() {
        return None;
    }
    let matches = |state: &State| state.prefix_len() >= min_prefix && accepts(state);
    let pool_candidates = pool.clone_sources(fork_key, matches);
    // If a live/snapshot pool candidate already covers every model turn in the
    // transcript (user-only tail), no disk checkpoint can have a longer prefix;
    // defer scanning disk unless every pool candidate fails.
    let exact_in_pool = pool_candidates.first().is_some_and(|c| {
        entries[c.tip.prefix.len()..]
            .iter()
            .all(|e| e["role"] == "user")
    });
    let mut candidates: Vec<ForkCandidate> = pool_candidates
        .into_iter()
        .map(|c| ForkCandidate::Pool(Box::new(c)))
        .collect();
    let mut scanned_disk = false;
    if !exact_in_pool && let Some(store) = &pool.store {
        scanned_disk = true;
        for (dir, tip) in store.list_forks(fork_key).await {
            let len = tip.prefix.len();
            if matches(&State::from(tip)) {
                candidates.push(ForkCandidate::Disk(dir, len));
            }
        }
    }
    candidates.sort_by_key(|c| std::cmp::Reverse((c.prefix_len(), c.tier_rank())));

    for candidate in candidates {
        match candidate {
            ForkCandidate::Pool(source) => {
                let was_live = source.is_live();
                let live_len = source.tip.prefix.len();
                if let Some(w) =
                    spawn_cloned(pool, *source, tools, instructions, model, effort).await
                {
                    return Some(w);
                }
                // If a live idle worker concurrently began its next turn, retry
                // once from the Tier 2 stop snapshot it captured before advancing.
                if was_live {
                    for snap in
                        pool.clone_snapshots(fork_key, |s| s.prefix_len() >= live_len && matches(s))
                    {
                        if let Some(w) =
                            spawn_cloned(pool, snap, tools, instructions, model, effort).await
                        {
                            return Some(w);
                        }
                    }
                }
            }
            ForkCandidate::Disk(dir, _) => {
                let Some(store) = &pool.store else { continue };
                let Some((scratch, restored_tip)) = store.restore_fork(dir, fork_key).await else {
                    continue;
                };
                let session = restored_tip.session.clone();
                let restored_state = State::from(restored_tip);
                if !matches(&restored_state) {
                    continue;
                }
                let Ok(mut w) =
                    Worker::spawn(pool, Some(tools), instructions.to_owned(), scratch, None)
                else {
                    continue;
                };
                w.session = session;
                w.state = restored_state;
                if let Ok(Ok(())) =
                    timeout(Duration::from_secs(60), w.configure(model, effort)).await
                {
                    return Some(w);
                }
            }
        }
    }
    if !scanned_disk && let Some(store) = &pool.store {
        for (dir, tip) in store.list_forks(fork_key).await {
            if !matches(&State::from(tip)) {
                continue;
            }
            let Some((scratch, restored_tip)) = store.restore_fork(dir, fork_key).await else {
                continue;
            };
            let session = restored_tip.session.clone();
            let restored_state = State::from(restored_tip);
            if !matches(&restored_state) {
                continue;
            }
            let Ok(mut w) =
                Worker::spawn(pool, Some(tools), instructions.to_owned(), scratch, None)
            else {
                continue;
            };
            w.session = session;
            w.state = restored_state;
            if let Ok(Ok(())) = timeout(Duration::from_secs(60), w.configure(model, effort)).await {
                return Some(w);
            }
        }
    }
    None
}

pub async fn run(
    pool: &Pool,
    session: &str,
    model: &str,
    mut input: Input,
    turn: &mut Turn<'_>,
) -> Result<()> {
    let body = &mut input.body;
    let entries = body["contents"].as_array().context("Missing transcript")?;
    let history = entries
        .iter()
        .map(prompt::fingerprint)
        .collect::<Result<Vec<_>>>()?;
    let instructions = body["systemInstruction"]["parts"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|p| p["text"].as_str())
        .collect::<Vec<_>>()
        .join("\n\n");
    let policy = &body["toolConfig"]["functionCallingConfig"];
    let required = policy["mode"] == "ANY";
    let text_only = policy["mode"] == "NONE";
    let allowed = policy["allowedFunctionNames"].as_array();
    let declarations = body["tools"][0]["functionDeclarations"]
        .as_array()
        .into_iter()
        .flatten();
    let tools = tools::bridge(
        declarations
            .clone()
            .filter(|t| !text_only && allowed.is_none_or(|a| a.contains(&t["name"]))),
    );
    // A forced choice applies to one generation, not the lifetime of the
    // worker. The exposed inventory, not the one-shot hint, determines reuse.
    let mut hint = String::new();
    if required {
        hint.push_str("\nInvoke a client tool before answering. Available client tools: ");
        for t in &tools {
            hint.push_str(mcp::TOOL_PREFIX);
            hint.push_str(&t.name);
            hint.push(' ');
        }
    }
    let identity = |owner: &str, menu: &[tools::Tool]| {
        prompt::digest(&(owner, model, &input.effort, &instructions, menu))
    };
    let mut key = identity(session, &tools)?;
    let fork_identity =
        |menu: &[tools::Tool]| prompt::digest(&(model, &input.effort, &instructions, menu));
    let mut fork_key = fork_identity(&tools)?;
    // A named choice temporarily hides the other tools. Permit only the
    // original full inventory to resume it, never a remapped alias.
    let mut automatic = None;
    if allowed.is_some() {
        let full = tools::bridge(declarations.clone());
        if full.len() > tools.len() && tools.iter().all(|t| full.contains(t)) {
            automatic = Some(identity(session, &full)?);
        }
    }
    let accepts = |state: &State| {
        state.accepts(
            &history,
            entries,
            input.markup_defused,
            &input.results,
            &input.turn_media,
        )
    };
    let accepts_fork = |state: &State| {
        state.accepts_fork(
            &history,
            entries,
            input.markup_defused,
            &input.results,
            &input.turn_media,
        )
    };
    let store = pool.store.as_ref().filter(|_| is_scoped_session(session));
    // A handoff is a text-only turn over a completed conversation. Keeping
    // its existing MCP menu preserves the warm prefix. Enforce "none" at
    // park() before granting permission or publishing any tool to omp.
    let full = text_only.then(|| tools::bridge(declarations));
    let full_keys = if let Some(menu) = &full
        && !menu.is_empty()
    {
        Some((identity(session, menu)?, fork_identity(menu)?))
    } else {
        None
    };
    let handoff = if let Some((full_key, full_fork_key)) = full_keys
        && !session.is_empty()
    {
        pool.take(full_key, |w| !w.state.parked() && accepts(&w.state))
            .inspect(|_| {
                key = full_key;
                fork_key = full_fork_key;
            })
    } else {
        None
    };
    let mut worker = if let Some(w) = handoff.or_else(|| pool.take(key, |w| accepts(&w.state))) {
        w
    } else {
        let mut loaded = None;
        let mut lease = match store {
            Some(store) => store.acquire(key).await,
            None => None,
        };
        if let Some(lease) = &lease
            && let Some((dir, tip)) = lease.load().await
        {
            let session_id = tip.session.clone();
            let state = State::from(tip);
            if accepts(&state) {
                let mut w = Worker::spawn(pool, Some(&tools), instructions.clone(), dir, None)?;
                w.session = session_id;
                w.state = state;
                // Never retry a generation, only a failed load before prompting.
                if let Ok(Ok(())) =
                    timeout(Duration::from_secs(60), w.configure(model, &input.effort)).await
                {
                    loaded = Some(w);
                }
            }
        }
        // The owner is the host's main session, never a shared cache key.
        // A fork gets a fresh ACP identity and bridge, not the parent's
        // permission channel or its in-flight generation.
        let parent = session.split_once(":side:").map_or(session, |(id, _)| id);
        let branch_menu = full.as_deref().unwrap_or(&tools);
        let branch_candidate = if loaded.is_none()
            && !parent.is_empty()
            && let Some(point) = pool.branches.get(identity(parent, branch_menu)?)
        {
            let state = State::from(point.tip.clone());
            if state.matches_prefix(
                &history,
                entries,
                input.markup_defused,
                &input.results,
                &input.turn_media,
            ) {
                Some((point, state))
            } else {
                None
            }
        } else {
            None
        };
        let branch_tail_has_result = branch_candidate.as_ref().is_some_and(|(p, _)| {
            entries.get(p.tip.prefix.len()).is_some_and(|e| {
                e["parts"].as_array().is_some_and(|parts| {
                    parts.iter().any(|part| {
                        part.get("functionResponse").is_some_and(|fr| {
                            fr["response"]["error"] != "Tool execution interrupted"
                        })
                    })
                })
            })
        });
        // When a parked branch has no client-supplied tool result in the tail
        // (e.g. /btw while main is still executing the tool), prefer a sandboxed
        // StopSnapshot clone (same cascade_id + sessionId, delta tail) over session/fork.
        let min_clone_prefix = branch_candidate.as_ref().map_or(0, |(p, _)| {
            if p.parked && !branch_tail_has_result {
                0
            } else {
                p.tip.prefix.len()
            }
        });
        if loaded.is_none() && pool.sandboxed() {
            if let Some((full_key, full_fork_key)) = full_keys
                && let Some(full) = &full
                && let Some(w) = try_clone_fork(
                    pool,
                    full_fork_key,
                    full,
                    &instructions,
                    model,
                    &input.effort,
                    entries,
                    min_clone_prefix,
                    &accepts_fork,
                )
                .await
            {
                key = full_key;
                fork_key = full_fork_key;
                lease = None;
                loaded = Some(w);
            }
            if loaded.is_none() {
                loaded = try_clone_fork(
                    pool,
                    fork_key,
                    &tools,
                    &instructions,
                    model,
                    &input.effort,
                    entries,
                    min_clone_prefix,
                    &accepts_fork,
                )
                .await;
            }
        }
        if loaded.is_none()
            && let Some((point, state)) = branch_candidate
            && let Ok(mut w) = point
                .fork(pool, branch_menu, &instructions, model, &input.effort)
                .await
        {
            if point.parked {
                if branch_tail_has_result {
                    hint.push_str("\nThe fork closed the pending tool locally. Use the client-supplied result above, not the fork's cancellation notice.");
                } else {
                    hint.push_str("\nThe fork closed the pending tool locally. Answer the user's question directly without waiting for that tool.");
                }
            }
            let next_key = identity(session, branch_menu)?;
            if next_key != key {
                key = next_key;
                fork_key = fork_identity(branch_menu)?;
                lease = if !text_only && let Some(store) = store {
                    store.acquire(key).await
                } else {
                    None
                };
            }
            w.state = state;
            loaded = Some(w);
        }
        let mut worker = if let Some(w) = loaded {
            w
        } else {
            let mut w = Worker::launch(pool, Some(&tools), instructions)?;
            timeout(Duration::from_secs(60), w.configure(model, &input.effort))
                .await
                .context(StatusCode::GATEWAY_TIMEOUT)??;
            w
        };
        worker.lease = lease;
        worker
    };
    if worker.state.can_expand(key) {
        let bridge = worker.bridge.as_mut().context("Missing MCP bridge")?;
        bridge.expand(&tools).await?;
        if let Some(store) = store {
            worker.lease = store.acquire(key).await;
        }
    }
    if text_only && worker.bridge.as_ref().is_some_and(|b| !b.routes.is_empty()) {
        hint.push_str("\nRespond with text only. Do not call any tools.");
    }
    worker.state.automatic = automatic;
    worker.state.text_only = text_only;
    let tail = &entries[worker.state.prefix.len()..];
    let mut resumed = false;
    if let Some(pending) = worker.state.pending.take() {
        let reply = &tail[0]["parts"][0]["functionResponse"];
        let output = prompt::mcp_reply(reply, worker.dir.path())?;
        let call = worker.obtain_call(&pending.tool, pending.hold).await?;
        let steer = if output.is_some() { &tail[1..] } else { tail };
        if !steer.is_empty() {
            for blocks in prompt::prompts(steer, "")? {
                timeout(Duration::from_secs(15), worker.steer(blocks, turn))
                    .await
                    .context("agy steering timed out")??;
            }
        }
        let output = output.unwrap_or_else(|| json!({
                "content":[{"type":"text","text":format!("Full tool result supplied separately in the client input, id={}.",pending.client_id)}],
                "isError": reply["response"].get("error").is_some()
            }));
        worker.state.answer(pending.tool.id, call, output)?;
        resumed = true;
    }
    // Preserve original image-bearing fingerprints and media shapes across
    // provider image-budget clamping, while updating the just-emitted answer
    // in case omp defused its markup when storing history.
    let retained_prefix = worker.state.prefix.len();
    if retained_prefix > 0 {
        worker.state.prefix[retained_prefix - 1] = history[retained_prefix - 1];
    }
    // Capture a Tier 2 immutable stop snapshot before this worker advances past
    // its last completed stop tip so concurrent forks can still warm-clone while
    // the parent is busy or parked on toolUse.
    if pool.sandboxed()
        && !resumed
        && !worker.state.parked()
        && let (Some(source), Some(tip)) = (Source::of(&worker), worker.state.tip(&worker.session))
    {
        let snapshot_key = fork_key;
        if let Ok(Ok(snapshot)) = tokio::task::spawn_blocking(move || {
            crate::checkpoint::StopSnapshot::capture(snapshot_key, &source, tip)
        })
        .await
        {
            let snapshot = std::sync::Arc::new(snapshot);
            pool.register_snapshot(&snapshot);
            worker.stop_snapshot = Some(snapshot);
        }
    }
    worker
        .state
        .prefix
        .extend(history.into_iter().skip(retained_prefix));
    worker.state.turn_media.extend(
        input
            .turn_media
            .into_iter()
            .filter(|(idx, _)| *idx >= retained_prefix),
    );
    // A pruning notice on a warm turn never replaces what agy was given.
    let retained_results = worker.state.results.len();
    for (i, stamp) in input.results.into_iter().enumerate().skip(retained_results) {
        worker.state.results.push(stamp.digest);
        if let Some(media) = stamp.media {
            worker.state.result_media.insert(i, media);
        }
    }
    if resumed {
        worker.drive(turn, false, false, input.accept_empty).await?;
    } else {
        let mut prompts = prompt::prompts(tail, &hint)?.into_iter().peekable();
        while let Some(blocks) = prompts.next() {
            worker.begin_prompt(blocks).await?;
            worker
                .drive(turn, prompts.peek().is_some(), required, input.accept_empty)
                .await?;
        }
    }
    let ephemeral_side = is_ephemeral_side(session);
    if ((!session.is_empty() && !ephemeral_side) || worker.state.parked())
        && let Some(id) = prompt::assistant(&turn.message)?
    {
        worker.state.prefix.push(id);
        let parked = worker.state.parked();
        if !parked && turn.message["stopReason"] == "stop" {
            worker.stop_snapshot = None;
        }
        if is_scoped_session(session)
            && (parked
                || (turn.message["stopReason"] == "stop" && worker.state.confirmed_step.is_some()))
            && let Some(source) = Source::of(&worker)
        {
            let tip = Tip {
                session: worker.session.clone(),
                prefix: worker.state.prefix.clone(),
                results: worker.state.results.clone(),
                turn_media: worker.state.turn_media.clone(),
                result_media: worker.state.result_media.clone(),
                confirmed_step: worker.state.confirmed_step.unwrap_or_default(),
            };
            if !parked && let Some(lease) = &worker.lease {
                lease.save(source.clone(), fork_key, tip.clone()).await;
            }
            let ttl = if parked {
                crate::acp::PARKED_TTL
            } else {
                pool.idle_ttl
            };
            pool.branches.remember(key, source, tip, parked, ttl).await;
        }
        pool.put(key, fork_key, worker, is_scoped_session(session));
    }
    Ok(())
}

fn is_ephemeral_side(session: &str) -> bool {
    session.contains(":side:") && !session.contains(":side:conversation:")
}

fn is_scoped_session(session: &str) -> bool {
    !session.is_empty() && !session.contains(":side:")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn side_session_classification() {
        assert!(!is_ephemeral_side("main-parent"));
        assert!(is_scoped_session("main-parent"));

        assert!(is_ephemeral_side("main-parent:side:1"));
        assert!(!is_scoped_session("main-parent:side:1"));

        assert!(!is_ephemeral_side("main-parent:side:conversation:1"));
        assert!(!is_scoped_session("main-parent:side:conversation:1"));

        assert!(!is_ephemeral_side(""));
        assert!(!is_scoped_session(""));
    }

    fn build_input(messages: Value) -> Result<(Input, Vec<Fingerprint>)> {
        let model = json!({
            "api": "google-generative-ai",
            "provider": "antigravity-cli",
            "id": "gemini-4-neon",
            "input": ["text", "image"]
        });
        let input =
            crate::request::build(&json!({"messages": messages}), &json!({}), &model, false)?;
        let entries = input.body["contents"].as_array().unwrap();
        let history = entries
            .iter()
            .map(prompt::fingerprint)
            .collect::<Result<Vec<_>>>()?;
        Ok((input, history))
    }

    #[test]
    fn state_accepts_media_omission_and_collapsed_stub_and_rejects_edits() -> Result<()> {
        let img = |data: &str| json!({"type": "image", "mimeType": "image/png", "data": data});
        let base = json!([
            {"role": "user", "content": [{"type": "text", "text": "Inspect"}, img("dXNlcg==")]},
            {"role": "assistant", "content": [{"type": "toolCall", "id": "call-1", "name": "lookup", "arguments": {"key": "x"}}]},
            {"role": "toolResult", "toolCallId": "call-1", "toolName": "lookup", "isError": false, "content": [
                {"type": "text", "text": "screenshot"},
                img("aW1nMQ=="),
                img("aW1nMg==")
            ]},
            {"role": "assistant", "content": [{"type": "text", "text": "Done."}]}
        ]);
        let (initial, initial_history) = build_input(base.clone())?;
        let mut state = State {
            prefix: initial_history,
            turn_media: initial.turn_media,
            ..State::default()
        };
        for (i, stamp) in initial.results.into_iter().enumerate() {
            state.results.push(stamp.digest);
            if let Some(media) = stamp.media {
                state.result_media.insert(i, media);
            }
        }

        let check = |mut msgs: Value| -> Result<bool> {
            msgs.as_array_mut()
                .unwrap()
                .push(json!({"role": "user", "content": "Follow up?"}));
            let (next, history) = build_input(msgs)?;
            let entries = next.body["contents"].as_array().unwrap();
            Ok(state.accepts(&history, entries, false, &next.results, &next.turn_media))
        };

        // Partial omission of 1 image in toolResult
        let mut one_omitted = base.clone();
        one_omitted[2]["content"] = json!([
            {"type": "text", "text": "screenshot"},
            img("aW1nMg=="),
            {"type": "text", "text": "[1 image omitted: provider image limit]"}
        ]);
        assert!(check(one_omitted)?);

        // Full omission of both toolResult images + user image
        let mut all_omitted = base.clone();
        all_omitted[0]["content"] = json!([
            {"type": "text", "text": "Inspect"},
            {"type": "text", "text": "[1 image omitted: provider image limit]"}
        ]);
        all_omitted[2]["content"] = json!([
            {"type": "text", "text": "screenshot"},
            {"type": "text", "text": "[2 images omitted: provider image limit]"}
        ]);
        assert!(check(all_omitted.clone())?);

        // Flipping isError on toolResult must still fail history matching
        let mut flipped_error = all_omitted.clone();
        flipped_error[2]["isError"] = json!(true);
        assert!(!check(flipped_error)?);

        // Editing toolResult text while keeping omission marker must fail
        let mut edited_text = all_omitted;
        edited_text[2]["content"][0]["text"] = json!("altered");
        assert!(!check(edited_text)?);

        // collapsedStub: true marks toolResult elided
        let mut collapsed = base;
        collapsed[2]["collapsedStub"] = json!(true);
        collapsed[2]["content"] = json!([{"type": "text", "text": "lookup: collapsed"}]);
        assert!(check(collapsed)?);

        // Image-only user turn replaced with single-block omission placeholder
        let img_only_base = json!([
            {"role": "user", "content": [img("dXNlcg==")]},
            {"role": "assistant", "content": [{"type": "text", "text": "Saw it."}]}
        ]);
        let (init_only, hist_only) = build_input(img_only_base.clone())?;
        let only_state = State {
            prefix: hist_only,
            turn_media: init_only.turn_media,
            ..State::default()
        };
        let mut clamped_only = img_only_base;
        clamped_only[0]["content"] = json!("[image omitted: provider image limit]");
        clamped_only
            .as_array_mut()
            .unwrap()
            .push(json!({"role": "user", "content": "Next?"}));
        let (next_only, next_hist) = build_input(clamped_only)?;
        let next_entries = next_only.body["contents"].as_array().unwrap();
        assert!(only_state.accepts(
            &next_hist,
            next_entries,
            false,
            &next_only.results,
            &next_only.turn_media
        ));

        // Checkpoint Tip roundtrip and backward-compat deserialization
        let tip = crate::checkpoint::Tip {
            session: Uuid::new_v4().to_string(),
            prefix: state.prefix.clone(),
            results: state.results.clone(),
            turn_media: state.turn_media.clone(),
            result_media: state.result_media.clone(),
            confirmed_step: 7,
        };
        let encoded = serde_json::to_vec(&tip)?;
        let decoded: crate::checkpoint::Tip = serde_json::from_slice(&encoded)?;
        assert_eq!(decoded.turn_media, state.turn_media);
        assert_eq!(decoded.result_media, state.result_media);

        let legacy = json!({
            "session": tip.session,
            "prefix": tip.prefix,
            "results": tip.results,
            "confirmed_step": 7
        });
        let legacy_tip: crate::checkpoint::Tip = serde_json::from_value(legacy)?;
        assert!(legacy_tip.turn_media.is_empty());
        assert!(legacy_tip.result_media.is_empty());
        Ok(())
    }

    #[test]
    fn accepts_fork_allows_delta_model_and_tool_tails_while_accepts_stays_strict() -> Result<()> {
        let base_messages = json!([
            {"role": "user", "content": "Look up xyz."},
            {"role": "assistant", "content": [
                {"type": "toolCall", "id": "c1", "name": "lookup", "arguments": {"key": "xyz"}}
            ]},
            {"role": "toolResult", "toolCallId": "c1", "toolName": "lookup",
             "content": [{"type": "text", "text": "Record 173"}]},
            {"role": "assistant", "content": [{"type": "text", "text": "Turn 1 complete."}]}
        ]);
        let (base_input, base_hist) = build_input(base_messages.clone())?;
        let completed = State {
            prefix: base_hist,
            results: base_input.results.iter().map(|r| r.digest).collect(),
            turn_media: base_input.turn_media,
            confirmed_step: Some(15),
            ..State::default()
        };

        let eval = |state: &State, messages: Value| -> Result<(bool, bool)> {
            let (next, hist) = build_input(messages)?;
            let entries = next.body["contents"].as_array().unwrap();
            let direct = state.accepts(
                &hist,
                entries,
                next.markup_defused,
                &next.results,
                &next.turn_media,
            );
            let fork = state.accepts_fork(
                &hist,
                entries,
                next.markup_defused,
                &next.results,
                &next.turn_media,
            );
            Ok((direct, fork))
        };

        // 1. Mid-turn /btw while main is streaming partial assistant text.
        let mut streaming = base_messages.clone();
        streaming.as_array_mut().unwrap().extend([
            json!({"role": "user", "content": "Turn 2 prompt."}),
            json!({"role": "assistant", "content": [{"type": "text", "text": "Working on it..."}]}),
            json!({"role": "developer", "content": "Side-channel reminder."}),
            json!({"role": "user", "content": "Quick /btw question?"}),
        ]);
        assert_eq!(eval(&completed, streaming)?, (false, true));

        // 2. Mid-turn /btw while main is parked on an unanswered tool call.
        let mut parked_tool = base_messages.clone();
        parked_tool.as_array_mut().unwrap().extend([
            json!({"role": "user", "content": "Check second record."}),
            json!({"role": "assistant", "content": [
                {"type": "toolCall", "id": "c2", "name": "lookup", "arguments": {"key": "abc"}}
            ]}),
            json!({"role": "developer", "content": "Side-channel reminder."}),
            json!({"role": "user", "content": "What was xyz?"}),
        ]);
        assert_eq!(eval(&completed, parked_tool)?, (false, true));

        // 3. Normal /btw follow-up whose Turn 1 answer appears in tail as assistant text.
        let mut followup = base_messages.clone();
        followup.as_array_mut().unwrap().extend([
            json!({"role": "developer", "content": "Side-channel reminder."}),
            json!({"role": "user", "content": "First /btw question?"}),
            json!({"role": "assistant", "content": [{"type": "text", "text": "First /btw answer."}]}),
            json!({"role": "user", "content": "Follow-up /btw question?"}),
        ]);
        assert_eq!(eval(&completed, followup)?, (false, true));

        // 4. Rejects empty tail or diverged prefix.
        assert!(!eval(&completed, base_messages.clone())?.1);
        let mut diverged = base_messages;
        diverged[0] = json!({"role": "user", "content": "Different Turn 1."});
        diverged
            .as_array_mut()
            .unwrap()
            .push(json!({"role": "user", "content": "Side?"}));
        assert!(!eval(&completed, diverged)?.1);

        // 5. Rejects tail starting directly with a functionResponse (unfinished tool call at tip).
        let call_tip_messages = json!([
            {"role": "user", "content": "Look up xyz."},
            {"role": "assistant", "content": [
                {"type": "toolCall", "id": "c1", "name": "lookup", "arguments": {"key": "xyz"}}
            ]},
            {"role": "toolResult", "toolCallId": "c1", "toolName": "lookup",
             "content": [{"type": "text", "text": "Record 173"}]}
        ]);
        let (call_input, call_hist) = build_input(call_tip_messages)?;
        let call_only = State {
            prefix: call_hist[..2].to_vec(),
            confirmed_step: Some(15),
            ..State::default()
        };
        let entries = call_input.body["contents"].as_array().unwrap();
        assert!(!call_only.accepts_fork(
            &call_hist,
            entries,
            call_input.markup_defused,
            &call_input.results,
            &call_input.turn_media,
        ));
        Ok(())
    }
}
