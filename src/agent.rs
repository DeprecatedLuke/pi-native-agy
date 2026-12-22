use crate::{
    acp::{Pool, Worker},
    attempts,
    mcp::{self, Call},
    prompt::{self, Fingerprint},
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

#[derive(Default)]
pub struct State {
    prefix: Vec<Fingerprint>,
    results: Vec<Fingerprint>,
    pending: Option<Pending>,
    automatic: Option<Fingerprint>,
    text_only: bool,
    announced: VecDeque<Announcement>,
    answered: HashMap<String, (Fingerprint, Value)>,
    occupied: Option<u64>,
    confirmed_step: Option<u64>,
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

    pub fn same_completion(&self, other: &Self) -> bool {
        !self.parked()
            && !other.parked()
            && self.prefix == other.prefix
            && self.results == other.results
    }

    fn answer(&mut self, id: String, call: Call, output: Value) -> Result<()> {
        let identity = prompt::digest(&(&call.name, &call.args))?;
        self.answered.insert(id, (identity, output.clone()));
        call.reply
            .send(output)
            .map_err(|_| anyhow::anyhow!("agy abandoned the MCP request"))
    }

    fn accepts(
        &self,
        history: &[Fingerprint],
        entries: &[Value],
        defused: bool,
        results: &[ResultStamp],
    ) -> bool {
        let Some((answer, prior)) = self.prefix.split_last() else {
            return false;
        };
        if history.len() <= self.prefix.len() || !history.starts_with(prior) {
            return false;
        }
        if results.len() < self.results.len()
            || self
                .results
                .iter()
                .zip(results)
                .any(|(old, new)| !new.elided && *old != new.digest)
        {
            return false;
        }
        if history[prior.len()] != *answer
            && !(defused && prompt::matches_rewritten_answer(&entries[prior.len()], answer))
        {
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
            ensure!(
                update["status"] != "failed"
                    || !self
                        .bridge
                        .as_ref()
                        .is_some_and(|b| b.routes.contains_key(name)),
                "agy could not load MCP tool {name}: {}",
                update["rawOutput"]
            );
            ensure!(
                self.state.announced.len() < 256,
                "Too many outstanding agy calls"
            );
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
    let identity = |menu: &[tools::Tool]| {
        prompt::digest(&(session, model, &input.effort, &instructions, menu))
    };
    let mut key = identity(&tools)?;
    // A named choice temporarily hides the other tools. Permit only the
    // original full inventory to resume it, never a remapped alias.
    let mut automatic = None;
    if allowed.is_some() {
        let full = tools::bridge(declarations.clone());
        if full.len() > tools.len() && tools.iter().all(|t| full.contains(t)) {
            automatic = Some(identity(&full)?);
        }
    }
    let accepts =
        |state: &State| state.accepts(&history, entries, input.markup_defused, &input.results);
    let store = pool
        .store
        .as_ref()
        .filter(|_| !session.is_empty() && !session.contains(":side:"));
    // A handoff is a text-only turn over a completed conversation. Keeping
    // its existing MCP menu preserves the warm prefix. Enforce "none" at
    // park() before granting permission or publishing any tool to omp.
    let handoff = if text_only && !session.is_empty() {
        let full_key = identity(&tools::bridge(declarations))?;
        pool.take(full_key, |w| !w.state.parked() && accepts(&w.state))
            .inspect(|_| {
                key = full_key;
                hint.push_str("\nRespond with text only. Do not call any tools.");
            })
    } else {
        None
    };
    let mut worker = if let Some(w) = handoff.or_else(|| pool.take(key, |w| accepts(&w.state))) {
        w
    } else {
        let lease = match store {
            Some(store) => store.acquire(key).await,
            None => None,
        };
        let mut loaded = None;
        if let Some(lease) = &lease
            && let Some((dir, tip)) = lease.load().await
        {
            let state = State {
                prefix: tip.prefix,
                results: tip.results,
                confirmed_step: Some(tip.confirmed_step),
                ..State::default()
            };
            if accepts(&state) {
                let mut w = Worker::spawn(pool, Some(&tools), instructions.clone(), dir)?;
                w.session = tip.session;
                w.state = state;
                // Never retry a generation, only a failed load before prompting.
                if let Ok(Ok(())) =
                    timeout(Duration::from_secs(60), w.configure(model, &input.effort)).await
                {
                    loaded = Some(w);
                }
            }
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
    worker.state.prefix = history;
    // A pruning notice on a warm turn never replaces what agy was given.
    let retained = worker.state.results.len();
    worker.state.results.extend(
        input
            .results
            .into_iter()
            .skip(retained)
            .map(|stamp| stamp.digest),
    );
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
    if (!session.is_empty() || worker.state.parked())
        && let Some(id) = prompt::assistant(&turn.message)?
    {
        worker.state.prefix.push(id);
        if turn.message["stopReason"] == "stop"
            && !worker.state.parked()
            && let (Some(lease), Some(confirmed_step), Some(source)) = (
                &worker.lease,
                worker.state.confirmed_step,
                crate::conversation::Source::of(&worker),
            )
        {
            lease
                .save(
                    source,
                    crate::checkpoint::Tip {
                        session: worker.session.clone(),
                        prefix: worker.state.prefix.clone(),
                        results: worker.state.results.clone(),
                        confirmed_step,
                    },
                )
                .await;
        }
        pool.put(key, worker, !session.is_empty());
    }
    Ok(())
}
