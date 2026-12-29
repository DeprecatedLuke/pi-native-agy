use crate::{
    acp::{Pool, Scratch, SessionClass, Worker},
    attempts,
    checkpoint::{self, CloneSource, Tip},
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
    collections::{HashMap, HashSet, VecDeque},
    path::PathBuf,
    time::Duration,
};
use tokio::time::{Instant, sleep_until, timeout};
use uuid::Uuid;

const SALVAGE_TIMEOUT: Duration = Duration::from_secs(4);
const SALVAGE_WAIT: Duration = Duration::from_secs(5);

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
    has_siblings: bool,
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
    allowed_tools: Option<HashSet<String>>,
    announced: VecDeque<Announcement>,
    answered: HashMap<String, (Fingerprint, Value)>,
    occupied: Option<u64>,
    confirmed_step: Option<u64>,
    /// Calls agy rejected for bad arguments since the last valid one.
    rejected: usize,
    unanswered_user: bool,
}

struct StateSnapshot {
    prefix: Vec<Fingerprint>,
    results: Vec<Fingerprint>,
    turn_media: HashMap<usize, MediaShape>,
    result_media: HashMap<usize, MediaShape>,
    automatic: Option<Fingerprint>,
    text_only: bool,
    occupied: Option<u64>,
    confirmed_step: Option<u64>,
    unanswered_user: bool,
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

    pub fn has_siblings(&self) -> bool {
        !self.announced.is_empty() || self.pending.as_ref().is_some_and(|p| p.has_siblings)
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

    pub fn context_tokens(&self) -> u64 {
        self.occupied.unwrap_or(0)
    }

    pub fn prefix_len(&self) -> usize {
        self.prefix.len()
    }

    pub fn unanswered_user(&self) -> bool {
        self.unanswered_user
    }

    pub fn same_completion(&self, other: &Self) -> bool {
        !self.parked()
            && !other.parked()
            && self.unanswered_user == other.unanswered_user
            && self.prefix == other.prefix
            && self.results == other.results
    }

    pub fn tip(&self, session: &str) -> Option<Tip> {
        if self.unanswered_user {
            return None;
        }
        let confirmed_step = if self.parked() {
            self.confirmed_step.unwrap_or_default()
        } else {
            self.confirmed_step?
        };
        Some(Tip {
            session: session.to_owned(),
            prefix: self.prefix.clone(),
            results: self.results.clone(),
            turn_media: self.turn_media.clone(),
            result_media: self.result_media.clone(),
            confirmed_step,
        })
    }

    fn snapshot(&self) -> StateSnapshot {
        StateSnapshot {
            prefix: self.prefix.clone(),
            results: self.results.clone(),
            turn_media: self.turn_media.clone(),
            result_media: self.result_media.clone(),
            automatic: self.automatic,
            text_only: self.text_only,
            occupied: self.occupied,
            confirmed_step: self.confirmed_step,
            unanswered_user: self.unanswered_user,
        }
    }

    fn restore_pre_turn(&mut self, snap: StateSnapshot) {
        self.prefix = snap.prefix;
        self.results = snap.results;
        self.turn_media = snap.turn_media;
        self.result_media = snap.result_media;
        self.pending = None;
        self.automatic = snap.automatic;
        self.text_only = snap.text_only;
        self.announced.clear();
        self.answered.clear();
        self.occupied = snap.occupied;
        self.confirmed_step = snap.confirmed_step;
        self.unanswered_user = snap.unanswered_user;
        self.rejected = 0;
    }

    fn restore_unanswered(&mut self, snap: &StateSnapshot) {
        self.pending = None;
        self.automatic = snap.automatic;
        self.text_only = false;
        self.announced.clear();
        self.answered.clear();
        self.occupied = snap.occupied;
        self.confirmed_step = snap.confirmed_step;
        self.unanswered_user = true;
        self.rejected = 0;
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
        if self.unanswered_user {
            if history.len() < self.prefix.len() {
                return false;
            }
        } else if history.len() <= self.prefix.len() {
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
            && !(!self.unanswered_user
                && defused
                && prompt::matches_rewritten_answer(&entries[prior.len()], answer))
            && !(self.unanswered_user
                && self
                    .turn_media
                    .get(&prior.len())
                    .zip(turn_media.get(&prior.len()))
                    .is_some_and(|(old, new)| old.matches_image_omission(new)))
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
        if tail.is_empty() {
            return self.unanswered_user && self.pending.is_none();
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

enum DriveOutcome {
    Completed,
    Cancelled,
}

enum DriveError {
    /// Prompt is still in flight on agy (e.g. idle timeout); cancel before salvage.
    InFlight(anyhow::Error),
    /// agy returned a terminal response/error for the prompt without publishing to omp.
    Settled(anyhow::Error),
    /// Worker state or protocol is unrecoverable; drop without salvage.
    Fatal(anyhow::Error),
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
        let source = Source::of(self);
        let cursor = self.meter.prepare_steer(source.clone()).await;
        self.send_prompt(blocks).await?;
        self.drain(previous, turn).await?;
        self.meter.begin_steered(source, cursor);
        Ok(())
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
                let boundary = if id == self.serial {
                    "cancelled"
                } else {
                    "steered"
                };
                self.meter.finish_boundary(boundary).await;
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

    // Check whether the planner step that produced the currently parked tool
    // call has unpublished sibling calls still queued in agy or announced over
    // ACP. Fail closed if the transcript cannot be read cleanly.
    async fn has_unpublished_siblings(&self) -> bool {
        if !self.state.announced.is_empty() {
            return true;
        }
        let Some(root) = self.profile.clone() else {
            return true;
        };
        let Ok(path) = attempts::path(&self.session) else {
            return true;
        };
        let sandboxed = self.sandboxed;
        tokio::task::spawn_blocking(move || {
            use std::io::{Read, Seek, SeekFrom};
            for attempt in 0..4 {
                if attempt > 0 {
                    std::thread::sleep(Duration::from_millis(10));
                }
                let Some(mut file) = crate::sandbox::open_profile_file(&root, &path, sandboxed)
                else {
                    continue;
                };
                let Ok(meta) = file.metadata() else {
                    continue;
                };
                let start = meta.len().saturating_sub(128 * 1024);
                if file.seek(SeekFrom::Start(start)).is_err() {
                    continue;
                }
                let mut tail = Vec::new();
                if file.take(128 * 1024).read_to_end(&mut tail).is_err() {
                    continue;
                }
                let mut completed = 0usize;
                for line in tail.rsplit(|b| *b == b'\n').filter(|s| !s.is_empty()) {
                    let Ok(entry) = serde_json::from_slice::<Value>(line) else {
                        return true;
                    };
                    if entry["status"] != "DONE" {
                        continue;
                    }
                    match entry["type"].as_str() {
                        Some("GENERIC") => completed += 1,
                        Some("PLANNER_RESPONSE") => {
                            return entry["tool_calls"]
                                .as_array()
                                .is_none_or(|calls| calls.len() > completed + 1);
                        }
                        _ => break,
                    }
                }
            }
            true
        })
        .await
        .unwrap_or(true)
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
        if let Some(allowed) = &self.state.allowed_tools {
            ensure!(
                allowed.contains(&announcement.name),
                "agy attempted disallowed tool {} with forced toolChoice",
                announcement.name
            );
        }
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
        let has_siblings = self.has_unpublished_siblings().await;
        self.state.pending = Some(Pending {
            client_id: id,
            client_name: name,
            tool: announcement,
            hold,
            has_siblings,
        });
        turn.message["stopReason"] = json!("toolUse");
        Ok(true)
    }

    async fn cancel_for_salvage(&mut self) -> Result<()> {
        timeout(SALVAGE_TIMEOUT, async {
            self.send(json!({
                "jsonrpc": "2.0",
                "method": "session/cancel",
                "params": {"sessionId": self.session}
            }))
            .await?;
            loop {
                let line = self
                    .lines
                    .next_line()
                    .await?
                    .context("agy closed before settling session/cancel")?;
                let msg: Value = serde_json::from_str(&line).context("Invalid ACP frame")?;
                if msg.get("method").is_some() {
                    if !msg["id"].is_null() {
                        self.reject_request(&msg).await?;
                    }
                    continue;
                }
                if msg["id"] == self.serial {
                    ensure!(
                        msg["result"]["stopReason"] == "cancelled",
                        "agy did not cancel the prompt: {}",
                        msg["result"]["stopReason"]
                    );
                    self.meter.finish().await;
                    return Ok(());
                }
            }
        })
        .await
        .context("Timed out waiting for agy to settle session/cancel")?
    }

    async fn drive(
        &mut self,
        turn: &mut Turn<'_>,
        seed: bool,
        require: bool,
        accept_empty: bool,
    ) -> std::result::Result<DriveOutcome, DriveError> {
        self.meter.seed = seed;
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
                _ = turn.cancelled() => return Ok(DriveOutcome::Cancelled),
                _ = sleep_until(idle) => {
                    return Err(DriveError::InFlight(
                        anyhow::anyhow!("Timed out waiting for agy")
                            .context(StatusCode::GATEWAY_TIMEOUT),
                    ));
                }
                line = self.lines.next_line() => {
                    line.map_err(|e| DriveError::Fatal(e.into()))?
                        .context("agy closed before completing the prompt")
                        .map_err(DriveError::Fatal)?
                }
                call = self.bridge.as_mut().context("Missing MCP bridge").map_err(DriveError::Fatal)?.next() => {
                    let call = call.map_err(DriveError::Fatal)?;
                    if seed {
                        return Err(DriveError::Fatal(anyhow::anyhow!(
                            "agy requested a tool before receiving the complete prompt"
                        )));
                    }
                    let tool = self.announced_call(&call).map_err(DriveError::Fatal)?;
                    let cancel = turn.cancel_handle();
                    let parked = tokio::select! {
                        biased;
                        _ = cancel.closed() => return Err(DriveError::Fatal(anyhow::anyhow!("Client disconnected during tool dispatch"))),
                        result = self.park(tool, Hold::Mcp(call), &mut output, turn) => result.map_err(DriveError::Fatal)?,
                    };
                    if parked {
                        return Ok(DriveOutcome::Completed);
                    }
                    continue;
                }
                _ = sleep_until(probe), if !self.state.answered.is_empty() && self.state.announced.is_empty() => {
                    // The transcript can land before the corresponding ACP
                    // frame. Require the same stalled step on two probes.
                    let observed = self.unannounced_call().await;
                    let previous = std::mem::replace(&mut suspect, observed);
                    probe = Instant::now() + interval;
                    if let Some((_, key)) = observed.filter(|_| previous == observed) {
                        if !self.state.answered.values().any(|(old, _)| *old == key) {
                            return Err(DriveError::Fatal(anyhow::anyhow!(
                                "agy stalled on an unannounced tool with conflicting arguments"
                            )));
                        }
                        if recovered {
                            return Err(DriveError::Fatal(anyhow::anyhow!(
                                "agy repeated an already completed tool after recovery"
                            )));
                        }
                        timeout(Duration::from_secs(10), self.interrupt(turn))
                            .await
                            .context("agy could not drain a repeated tool call")
                            .map_err(DriveError::Fatal)?
                            .map_err(DriveError::Fatal)?;
                        let prompt = json!({"type":"text","text":"Continue using the completed tool result. Do not repeat the completed action."});
                        let answers = std::mem::take(&mut self.state.answered);
                        self.begin_prompt(vec![prompt]).await.map_err(DriveError::Fatal)?;
                        self.state.answered = answers;
                        recovered = true;
                        suspect = None;
                    }
                    continue;
                }
            };
            idle = Instant::now() + Duration::from_secs(300);
            let mut msg: Value = serde_json::from_str(&line)
                .context("Invalid ACP frame")
                .map_err(DriveError::Fatal)?;
            if msg.get("method").is_none() {
                if msg["id"] != self.serial {
                    continue;
                }
                if let Some(message) = msg["error"]["message"].as_str() {
                    let err = failure(message);
                    if err.downcast_ref::<StatusCode>() == Some(&StatusCode::UNAUTHORIZED) {
                        return Err(DriveError::Fatal(err));
                    }
                    return Err(DriveError::Settled(err));
                }
                let r = &msg["result"];
                turn.usage
                    .add(self.meter.remaining(&r["usage"]), self.state.occupied);
                turn.message["usage"] = turn.usage.snapshot(turn.price);
                if r["stopReason"] == "end_turn"
                    && let Err(err) = output.check_terminal()
                {
                    if err.downcast_ref::<StatusCode>() == Some(&StatusCode::UNAUTHORIZED) {
                        return Err(DriveError::Fatal(err));
                    }
                    return Err(DriveError::Settled(err));
                }
                if seed {
                    if r["stopReason"] != "end_turn" {
                        return Err(DriveError::Fatal(anyhow::anyhow!(
                            "agy stopped during input delivery: {}",
                            r["stopReason"]
                        )));
                    }
                    self.meter.finish().await;
                    return Ok(DriveOutcome::Completed);
                }
                let reason = match r["stopReason"].as_str() {
                    Some("end_turn") => {
                        // The session preload alone cannot certify agent tool access.
                        self.bridge
                            .as_mut()
                            .context("Missing MCP bridge")
                            .map_err(DriveError::Fatal)?
                            .check_agent()
                            .await
                            .map_err(DriveError::Fatal)?;
                        if require {
                            return Err(DriveError::Fatal(anyhow::anyhow!(
                                "agy did not invoke the required client tool"
                            )));
                        }
                        "stop"
                    }
                    Some("max_tokens" | "max_turn_requests") => "length",
                    Some("cancelled") => {
                        return Err(DriveError::Settled(anyhow::anyhow!(
                            "agy cancelled the request"
                        )));
                    }
                    reason => {
                        return Err(DriveError::Fatal(anyhow::anyhow!(
                            "Unexpected agy stop reason: {reason:?}"
                        )));
                    }
                };
                output.finish(self, turn).await.map_err(DriveError::Fatal)?;
                self.meter.finish().await;
                if !(reason == "length" || output.visible || accept_empty) {
                    let err = anyhow::anyhow!("agy returned no text or tool calls");
                    return Err(if turn.has_published() {
                        DriveError::Fatal(err)
                    } else {
                        DriveError::Settled(err)
                    });
                }
                turn.message["stopReason"] = json!(reason);
                return Ok(DriveOutcome::Completed);
            }
            if !msg["id"].is_null() {
                if !seed && let Some((tool, hold)) = self.permission(&msg) {
                    if self
                        .park(tool, hold, &mut output, turn)
                        .await
                        .map_err(DriveError::Fatal)?
                    {
                        return Ok(DriveOutcome::Completed);
                    }
                } else {
                    self.reject_request(&msg).await.map_err(DriveError::Fatal)?;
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
                Some("tool_call") => self.announce(update).map_err(DriveError::Fatal)?,
                Some("agent_message_chunk" | "agent_thought_chunk") => {
                    let thinking = update["sessionUpdate"] == "agent_thought_chunk";
                    if thinking && (seed || turn.hide_thinking) {
                        continue;
                    }
                    let content = update["content"].take();
                    match content["type"].as_str() {
                        Some("text") => {
                            let text = content["text"]
                                .as_str()
                                .context("Invalid ACP text block")
                                .map_err(DriveError::Fatal)?;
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
                        other => {
                            return Err(DriveError::Fatal(anyhow::anyhow!(
                                "Unsupported agy output: {other:?}"
                            )));
                        }
                    }
                }
                _ => (),
            }
        }
    }
}

struct SalvageContext<'a> {
    key: Fingerprint,
    fork_key: Fingerprint,
    session: &'a str,
    pre_state: StateSnapshot,
    pre_max_step: Option<u64>,
    resumed: bool,
    eligible: bool,
}

async fn try_salvage(
    pool: &Pool,
    mut worker: Worker,
    ctx: SalvageContext<'_>,
    needs_cancel: bool,
    turn: &Turn<'_>,
) {
    if !ctx.eligible || turn.has_published() || !worker.state.announced.is_empty() {
        return;
    }
    let Some(pre_max) = ctx.pre_max_step else {
        return;
    };
    let Some(source) = Source::of(&worker) else {
        return;
    };
    if needs_cancel {
        if worker.cancel_for_salvage().await.is_err() {
            return;
        }
    } else {
        worker.meter.finish().await;
    }
    if !worker.is_alive() {
        return;
    }
    match attempts::verify_salvage(source, pre_max, ctx.resumed).await {
        attempts::SalvageOutcome::PreTurn if !ctx.resumed => {
            worker.state.restore_pre_turn(ctx.pre_state);
            pool.put(ctx.key, ctx.fork_key, worker, session_class(ctx.session));
        }
        attempts::SalvageOutcome::UnansweredInput => {
            worker.state.restore_unanswered(&ctx.pre_state);
            pool.put(ctx.key, ctx.fork_key, worker, session_class(ctx.session));
        }
        attempts::SalvageOutcome::PreTurn | attempts::SalvageOutcome::Divergent => {
            // Drop worker cleanly so Lease lock is released without invalidating prior checkpoints.
        }
    }
}

/// What a cloned worker needs besides the conversation it resumes.
struct CloneSetup<'a> {
    pool: &'a Pool,
    fork_key: Fingerprint,
    tools: &'a [tools::Tool],
    instructions: &'a str,
    model: &'a str,
    effort: &'a str,
    effort_explicit: bool,
}

impl CloneSetup<'_> {
    async fn resume(&self, dir: Scratch, tip: Tip) -> Option<Worker> {
        let mut w = Worker::spawn(
            self.pool,
            Some(self.tools),
            self.instructions.to_owned(),
            dir,
            None,
        )
        .ok()?;
        w.session = tip.session.clone();
        w.state = State::from(tip);
        // Never retry a generation, only a failed load before prompting.
        timeout(
            Duration::from_secs(60),
            w.configure(self.model, self.effort, self.effort_explicit),
        )
        .await
        .ok()?
        .ok()?;
        Some(w)
    }

    async fn clone_worker(&self, candidate: CloneSource) -> Option<Worker> {
        let tip = candidate.tip.clone();
        let dir = tokio::task::spawn_blocking(move || {
            checkpoint::clone_to_scratch(&candidate.source, &candidate.tip)
        })
        .await
        .ok()?
        .ok()?;
        self.resume(dir, tip).await
    }

    async fn clone_disk(
        &self,
        store: &checkpoint::Store,
        dir: PathBuf,
        matches: &impl Fn(&State) -> bool,
    ) -> Option<Worker> {
        let (scratch, tip) = store.restore_fork(dir, self.fork_key).await?;
        if !matches(&State::from(tip.clone())) {
            return None;
        }
        self.resume(scratch, tip).await
    }
}

enum ForkCandidate {
    Pool(Box<CloneSource>),
    Disk(PathBuf, usize),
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

async fn try_clone_fork(
    setup: CloneSetup<'_>,
    entries: &[Value],
    min_prefix: usize,
    accepts: &(impl Fn(&State) -> bool + Sync),
) -> Option<Worker> {
    let CloneSetup { pool, fork_key, .. } = setup;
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
    let mut unscanned = pool.store.as_ref();
    if !exact_in_pool && let Some(store) = unscanned.take() {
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
                if let Some(w) = setup.clone_worker(*source).await {
                    return Some(w);
                }
                // If a live idle worker concurrently began its next turn, retry
                // once from the Tier 2 stop snapshot it captured before advancing.
                if was_live {
                    for snap in
                        pool.clone_snapshots(fork_key, |s| s.prefix_len() >= live_len && matches(s))
                    {
                        if let Some(w) = setup.clone_worker(snap).await {
                            return Some(w);
                        }
                    }
                }
            }
            ForkCandidate::Disk(dir, _) => {
                if let Some(store) = &pool.store
                    && let Some(w) = setup.clone_disk(store, dir, &matches).await
                {
                    return Some(w);
                }
            }
        }
    }
    if let Some(store) = unscanned {
        for (dir, tip) in store.list_forks(fork_key).await {
            if matches(&State::from(tip))
                && let Some(w) = setup.clone_disk(store, dir, &matches).await
            {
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
    let identity = |owner: &str, menu: &[tools::Tool]| {
        prompt::digest(&(owner, model, &input.effort, &instructions, menu))
    };
    let mut key = identity(session, &tools)?;
    let fork_identity =
        |menu: &[tools::Tool]| prompt::digest(&(model, &input.effort, &instructions, menu));
    let mut fork_key = fork_identity(&tools)?;
    // A named choice or text-only turn temporarily narrows the allowed tools.
    // Permit reusing or expanding against the full inventory only when every
    // filtered tool keeps its exact full-menu identity (never a remapped alias).
    let full_tools = (text_only || allowed.is_some())
        .then(|| tools::bridge(declarations))
        .filter(|full| {
            !full.is_empty()
                && (text_only
                    || (full.len() > tools.len() && tools.iter().all(|t| full.contains(t))))
        });
    let full_keys = match &full_tools {
        Some(full) => Some((identity(session, full)?, fork_identity(full)?)),
        None => None,
    };
    let full_key = full_keys.map(|(key, _)| key);
    let mut automatic = if allowed.is_some() { full_key } else { None };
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
    if let Some(full_key) = full_key {
        pool.wait_cancelling(full_key, SALVAGE_WAIT, turn.cancelled())
            .await;
        if turn.is_cancelled() {
            return Ok(());
        }
    }
    pool.wait_cancelling(key, SALVAGE_WAIT, turn.cancelled())
        .await;
    if turn.is_cancelled() {
        return Ok(());
    }
    // Declared before `worker` so Rust drops `worker` (releasing any Lease lock
    // or finishing `pool.put`) before notifying waiters blocked in `wait_cancelling`.
    let mut _active = None;
    // Keeping a warm worker's full MCP menu across toolChoice="none" or a named
    // choice preserves the prompt prefix without menu churn. The prompt states
    // the restriction and park() enforces it before granting any permission.
    let mut reused_full = false;
    let mut forked_parked = None;
    let warm_full = if let Some((full_key, full_fork_key)) = full_keys
        && !session.is_empty()
    {
        pool.take(full_key, |w| !w.state.parked() && accepts(&w.state))
            .or_else(|| {
                // A text-only turn can also answer a parked call, unless a
                // sibling of that call is still unpublished.
                text_only
                    .then(|| {
                        pool.take(full_key, |w| {
                            w.state.parked() && !w.state.has_siblings() && accepts(&w.state)
                        })
                    })
                    .flatten()
            })
            .inspect(|_| {
                key = full_key;
                automatic = None;
                reused_full = true;
                fork_key = full_fork_key;
            })
    } else {
        None
    };
    let mut worker = if let Some(w) = warm_full.or_else(|| pool.take(key, |w| accepts(&w.state))) {
        w
    } else {
        // If a salvaged worker with an unanswered user turn for this key did not
        // match (e.g. the user replaced the aborted prompt), drop it before
        // acquiring the durable checkpoint lease so the prior completed stop
        // checkpoint on disk can be loaded cleanly.
        if store.is_some() {
            pool.drop_unanswered(key);
            if let Some(full_key) = full_key {
                pool.drop_unanswered(full_key);
            }
        }
        let load_worker = async {
            let mut lease = None;
            let mut loaded = None;
            // The session's own checkpoint comes before any fork: resuming it
            // continues the same conversation under its lease. A text-only
            // handoff restores the full menu without clobbering the durable
            // tip in case the handoff is omitted or cancelled.
            if let Some((full_key, full_fork_key)) = full_keys
                && let Some(full) = &full_tools
                && let Some(store) = store
            {
                let restored = if !text_only {
                    match store.acquire(full_key).await {
                        Some(held) => held.load().await.map(|(dir, tip)| (dir, tip, Some(held))),
                        None => None,
                    }
                } else if store
                    .peek_key(full_key)
                    .await
                    .is_some_and(|tip| accepts(&State::from(tip)))
                {
                    store.restore_key(full_key).await
                } else {
                    None
                };
                if let Some((dir, tip, held)) = restored
                    && accepts(&State::from(tip.clone()))
                {
                    let setup = CloneSetup {
                        pool,
                        fork_key: full_fork_key,
                        tools: full,
                        instructions: &instructions,
                        model,
                        effort: &input.effort,
                        effort_explicit: input.effort_explicit,
                    };
                    loaded = setup.resume(dir, tip).await;
                    if loaded.is_some() {
                        key = full_key;
                        fork_key = full_fork_key;
                        automatic = None;
                        reused_full = true;
                        lease = held;
                    }
                }
            }
            if loaded.is_none()
                && let Some(store) = store
            {
                lease = store.acquire(key).await;
                if let Some(held) = &lease
                    && let Some((dir, tip)) = held.load().await
                    && accepts(&State::from(tip.clone()))
                {
                    let setup = CloneSetup {
                        pool,
                        fork_key,
                        tools: &tools,
                        instructions: &instructions,
                        model,
                        effort: &input.effort,
                        effort_explicit: input.effort_explicit,
                    };
                    loaded = setup.resume(dir, tip).await;
                }
            }
            // The owner is the host's main session, never a shared cache key.
            // A fork gets a fresh ACP identity and bridge, not the parent's
            // permission channel or its in-flight generation.
            let parent = session.split_once(":side:").map_or(session, |(id, _)| id);
            let menus = || {
                let full = full_tools.as_deref().map(|menu| (menu, true));
                full.into_iter().chain([(tools.as_slice(), false)])
            };
            let mut branches = Vec::new();
            if loaded.is_none() && !parent.is_empty() {
                for (menu, is_full) in menus() {
                    if let Some(point) = pool.branches.get(identity(parent, menu)?) {
                        let state = State::from(point.tip.clone());
                        if state.matches_prefix(
                            &history,
                            entries,
                            input.markup_defused,
                            &input.results,
                            &input.turn_media,
                        ) {
                            // omp fills an unanswered call with a synthetic error.
                            let answered = entries.get(point.tip.prefix.len()).is_some_and(|e| {
                                e["parts"].as_array().into_iter().flatten().any(|part| {
                                    part.get("functionResponse").is_some_and(|reply| {
                                        reply["response"]["error"] != "Tool execution interrupted"
                                    })
                                })
                            });
                            branches.push((point, state, menu, is_full, answered));
                        }
                    }
                }
            }
            let mut full_fork = false;
            if loaded.is_none() && pool.sandboxed() {
                // When a parked branch has no client-supplied tool result in the
                // tail (e.g. /btw while main is still executing the tool), prefer
                // a StopSnapshot clone with a delta tail over session/fork.
                let min_prefix = branches.first().map_or(0, |(point, _, _, _, answered)| {
                    if point.parked && !answered {
                        0
                    } else {
                        point.tip.prefix.len()
                    }
                });
                for (menu, is_full) in menus() {
                    let setup = CloneSetup {
                        pool,
                        fork_key: fork_identity(menu)?,
                        tools: menu,
                        instructions: &instructions,
                        model,
                        effort: &input.effort,
                        effort_explicit: input.effort_explicit,
                    };
                    loaded = try_clone_fork(setup, entries, min_prefix, &accepts_fork).await;
                    if loaded.is_some() {
                        full_fork = is_full;
                        break;
                    }
                }
            }
            if loaded.is_none() {
                for (point, state, menu, is_full, answered) in branches {
                    if let Ok(mut w) = point
                        .fork(
                            pool,
                            menu,
                            &instructions,
                            model,
                            &input.effort,
                            input.effort_explicit,
                        )
                        .await
                    {
                        forked_parked = point.parked.then_some(answered);
                        full_fork = is_full;
                        w.state = state;
                        loaded = Some(w);
                        break;
                    }
                }
            }
            // A fork on the full menu belongs to the full-menu checkpoint, not
            // the filtered cold-start one. A text-only handoff never writes it.
            if full_fork && let Some((full_key, full_fork_key)) = full_keys {
                key = full_key;
                fork_key = full_fork_key;
                automatic = None;
                reused_full = true;
                lease = match store {
                    Some(store) if !text_only => store.acquire(key).await,
                    _ => None,
                };
            }
            let mut worker = if let Some(w) = loaded {
                w
            } else {
                let dir = match (&lease, pool.sandboxed()) {
                    (Some(lease), false) => Scratch::stable(lease.cwd_tag())?,
                    _ => Scratch::new()?,
                };
                let mut w = Worker::spawn(pool, Some(&tools), instructions.clone(), dir, None)?;
                timeout(
                    Duration::from_secs(60),
                    w.configure(model, &input.effort, input.effort_explicit),
                )
                .await
                .context(StatusCode::GATEWAY_TIMEOUT)??;
                w
            };
            worker.lease = lease;
            Ok::<_, anyhow::Error>(worker)
        };
        tokio::select! {
            biased;
            _ = turn.cancelled() => return Ok(()),
            res = load_worker => res?,
        }
    };
    let full_handoff = text_only && reused_full;
    let ephemeral_side = is_ephemeral_side(session);
    if !session.is_empty() && !ephemeral_side && !worker.state.prefix.is_empty() {
        _active = Some(pool.track_active(key, turn.cancel_handle()));
    }
    if worker.state.can_expand(key) {
        let expanded = full_tools
            .as_deref()
            .filter(|_| reused_full)
            .unwrap_or(&tools);
        let bridge = worker.bridge.as_mut().context("Missing MCP bridge")?;
        tokio::select! {
            biased;
            _ = turn.cancelled() => return Ok(()),
            res = bridge.expand(expanded) => res?,
        }
        if let Some(store) = store
            && (!full_handoff || !store.is_isolated())
        {
            worker.lease = store.acquire(key).await;
        }
    }
    if full_handoff {
        // Drop an inherited write lease only when the worker owns an isolated
        // scratch copy so a text-only handoff never overwrites or blocks
        // recovery of the durable full_key checkpoint. In real unsandboxed
        // host-profile mode, keep or acquire the exclusive lease for `key` so
        // no concurrent engine can race on the shared profile DB.
        if let Some(store) = store {
            if store.is_isolated() || worker.profile.as_deref() == Some(worker.dir.path()) {
                worker.lease = None;
            } else if worker.lease.is_none() {
                worker.lease = store.acquire(key).await;
            }
        } else {
            worker.lease = None;
        }
    } else if !text_only
        && worker.lease.is_none()
        && let Some(store) = store
    {
        worker.lease = store.acquire(key).await;
    }
    let mut hint = String::new();
    if text_only && worker.bridge.as_ref().is_some_and(|b| !b.routes.is_empty()) {
        hint.push_str("\nRespond with text only. Do not call any tools.");
    } else if required {
        if reused_full && allowed.is_some() {
            if tools.len() == 1 {
                hint.push_str("\nInvoke a client tool before answering. Call only ");
                hint.push_str(mcp::TOOL_PREFIX);
                hint.push_str(&tools[0].name);
                hint.push_str(". Do not call any other tool.");
            } else {
                hint.push_str(
                    "\nInvoke a client tool before answering. Call only one of these allowed client tools and do not call any other tool: ",
                );
                for t in &tools {
                    hint.push_str(mcp::TOOL_PREFIX);
                    hint.push_str(&t.name);
                    hint.push(' ');
                }
            }
        } else {
            hint.push_str("\nInvoke a client tool before answering. Available client tools: ");
            for t in &tools {
                hint.push_str(mcp::TOOL_PREFIX);
                hint.push_str(&t.name);
                hint.push(' ');
            }
        }
    }
    match forked_parked {
        Some(true) => hint.push_str("\nThe fork closed the pending tool locally. Use the client-supplied result above, not the fork's cancellation notice."),
        Some(false) => hint.push_str("\nThe fork closed the pending tool locally. Answer the user's question directly without waiting for that tool."),
        None => (),
    }
    let base_eligible = !session.is_empty()
        && !ephemeral_side
        && !text_only
        && hint.is_empty()
        && !worker.state.prefix.is_empty();
    let pre_max_step = if base_eligible && let Some(source) = Source::of(&worker) {
        attempts::max_step(source).await
    } else {
        None
    };
    let pre_state = worker.state.snapshot();
    worker.state.automatic = automatic;
    worker.state.text_only = text_only;
    worker.state.allowed_tools = allowed
        .is_some()
        .then(|| tools.iter().map(|t| t.name.clone()).collect());
    let tail = &entries[worker.state.prefix.len()..];
    let mut resumed = false;
    let mut steered = false;
    let had_pending_siblings = !worker.state.announced.is_empty();
    if let Some(pending) = worker.state.pending.take() {
        let reply = &tail[0]["parts"][0]["functionResponse"];
        let output = prompt::mcp_reply(reply, worker.dir.path())?;
        let call = tokio::select! {
            biased;
            _ = turn.cancelled() => return Ok(()),
            res = worker.obtain_call(&pending.tool, pending.hold) => res?,
        };
        let steer = if output.is_some() { &tail[1..] } else { tail };
        let steer_hint = if text_only { hint.as_str() } else { "" };
        let steer = if !steer.is_empty() {
            prompt::prompts(steer, steer_hint)?
        } else if !steer_hint.is_empty() {
            vec![vec![json!({"type":"text","text":steer_hint.trim_start()})]]
        } else {
            Vec::new()
        };
        for blocks in steer {
            steered = true;
            let cancel = turn.cancel_handle();
            let step = timeout(Duration::from_secs(45), worker.steer(blocks, turn));
            tokio::select! {
                biased;
                _ = cancel.closed() => return Ok(()),
                res = step => res.context("agy steering timed out")??,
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
    if retained_prefix > 0 && !worker.state.unanswered_user {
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
        let salvage = SalvageContext {
            key,
            fork_key,
            session,
            pre_state,
            pre_max_step,
            resumed: true,
            eligible: base_eligible && !steered && !had_pending_siblings,
        };
        match worker.drive(turn, false, false, input.accept_empty).await {
            Ok(DriveOutcome::Completed) => {}
            Ok(DriveOutcome::Cancelled) => {
                try_salvage(pool, worker, salvage, true, turn).await;
                return Ok(());
            }
            Err(DriveError::InFlight(err)) => {
                try_salvage(pool, worker, salvage, true, turn).await;
                return Err(err);
            }
            Err(DriveError::Settled(err)) => {
                try_salvage(pool, worker, salvage, false, turn).await;
                return Err(err);
            }
            Err(DriveError::Fatal(err)) => return Err(err),
        }
    } else {
        let prompts = if tail.is_empty() {
            let text = if hint.is_empty() {
                "Continue.".to_owned()
            } else {
                format!("Continue.{hint}")
            };
            vec![vec![json!({"type": "text", "text": text})]]
        } else {
            prompt::prompts(tail, &hint)?
        };
        let salvageable = base_eligible && prompts.len() == 1;
        let mut prompts = prompts.into_iter().peekable();
        while let Some(blocks) = prompts.next() {
            if turn.is_cancelled() {
                if salvageable && !turn.has_published() {
                    worker.state.restore_pre_turn(pre_state);
                    pool.put(key, fork_key, worker, session_class(session));
                }
                return Ok(());
            }
            tokio::select! {
                biased;
                _ = turn.cancelled() => return Ok(()),
                res = worker.begin_prompt(blocks) => res?,
            }
            match worker
                .drive(turn, prompts.peek().is_some(), required, input.accept_empty)
                .await
            {
                Ok(DriveOutcome::Completed) => {}
                Ok(DriveOutcome::Cancelled) => {
                    let salvage = SalvageContext {
                        key,
                        fork_key,
                        session,
                        pre_state,
                        pre_max_step,
                        resumed: false,
                        eligible: salvageable,
                    };
                    try_salvage(pool, worker, salvage, true, turn).await;
                    return Ok(());
                }
                Err(DriveError::InFlight(err)) => {
                    let salvage = SalvageContext {
                        key,
                        fork_key,
                        session,
                        pre_state,
                        pre_max_step,
                        resumed: false,
                        eligible: salvageable,
                    };
                    try_salvage(pool, worker, salvage, true, turn).await;
                    return Err(err);
                }
                Err(DriveError::Settled(err)) => {
                    let salvage = SalvageContext {
                        key,
                        fork_key,
                        session,
                        pre_state,
                        pre_max_step,
                        resumed: false,
                        eligible: salvageable,
                    };
                    try_salvage(pool, worker, salvage, false, turn).await;
                    return Err(err);
                }
                Err(DriveError::Fatal(err)) => return Err(err),
            }
        }
    }
    worker.state.unanswered_user = false;
    if ((!session.is_empty() && !ephemeral_side) || worker.state.parked())
        && let Some(id) = prompt::assistant(&turn.message)?
    {
        worker.state.prefix.push(id);
        let parked = worker.state.parked();
        if !parked && turn.message["stopReason"] == "stop" {
            worker.stop_snapshot = None;
        }
        if is_scoped_session(session)
            && (parked || turn.message["stopReason"] == "stop")
            && let Some(tip) = worker.state.tip(&worker.session)
            && let Some(source) = Source::of(&worker)
        {
            if !parked
                && !full_handoff
                && let Some(lease) = &worker.lease
            {
                lease
                    .save(
                        source.clone(),
                        fork_key,
                        tip.clone(),
                        worker.dir.stable_tag(),
                    )
                    .await;
            }
            let ttl = if parked {
                crate::acp::PARKED_TTL
            } else {
                pool.idle_ttl
            };
            pool.branches.remember(key, source, tip, parked, ttl).await;
        }
        pool.put(key, fork_key, worker, session_class(session));
    }
    Ok(())
}

fn is_ephemeral_side(session: &str) -> bool {
    session.contains(":side:") && !session.contains(":side:conversation:")
}

fn is_scoped_session(session: &str) -> bool {
    !session.is_empty() && !session.contains(":side:")
}

fn is_primary_session(session: &str) -> bool {
    is_scoped_session(session) && !session.contains('/') && !session.contains(":subagent:")
}

fn session_class(session: &str) -> SessionClass {
    if is_primary_session(session) {
        SessionClass::Primary
    } else if is_scoped_session(session) {
        SessionClass::Subagent
    } else if session.contains(":side:conversation:") {
        SessionClass::SideConversation
    } else {
        SessionClass::Anonymous
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn side_session_classification() {
        assert!(!is_ephemeral_side("main-parent"));
        assert!(is_scoped_session("main-parent"));
        assert!(is_primary_session("main-parent"));
        assert_eq!(session_class("main-parent"), SessionClass::Primary);

        assert!(!is_ephemeral_side("main-parent/child-1"));
        assert!(is_scoped_session("main-parent/child-1"));
        assert!(!is_primary_session("main-parent/child-1"));
        assert_eq!(session_class("main-parent/child-1"), SessionClass::Subagent);

        assert!(!is_ephemeral_side("main-parent:subagent:1"));
        assert!(is_scoped_session("main-parent:subagent:1"));
        assert!(!is_primary_session("main-parent:subagent:1"));
        assert_eq!(
            session_class("main-parent:subagent:1"),
            SessionClass::Subagent
        );

        assert!(is_ephemeral_side("main-parent:side:1"));
        assert!(!is_scoped_session("main-parent:side:1"));
        assert!(!is_primary_session("main-parent:side:1"));
        assert_eq!(session_class("main-parent:side:1"), SessionClass::Anonymous);

        assert!(!is_ephemeral_side("main-parent:side:conversation:1"));
        assert!(!is_scoped_session("main-parent:side:conversation:1"));
        assert!(!is_primary_session("main-parent:side:conversation:1"));
        assert_eq!(
            session_class("main-parent:side:conversation:1"),
            SessionClass::SideConversation
        );

        assert!(!is_ephemeral_side(""));
        assert!(!is_scoped_session(""));
        assert!(!is_primary_session(""));
        assert_eq!(session_class(""), SessionClass::Anonymous);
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
    fn unanswered_user_state_accepts_retry_and_followup_and_rejects_replacement() -> Result<()> {
        let initial = json!([
            {"role": "user", "content": "Turn 1"},
            {"role": "assistant", "content": [{"type": "text", "text": "Answer 1."}]},
            {"role": "user", "content": "Turn 2"}
        ]);
        let (init_input, init_hist) = build_input(initial.clone())?;
        let state = State {
            prefix: init_hist,
            turn_media: init_input.turn_media,
            confirmed_step: Some(1),
            unanswered_user: true,
            ..State::default()
        };
        // Unanswered state must never advertise a completed stop tip.
        assert!(state.tip(&Uuid::new_v4().to_string()).is_none());

        let check = |messages: Value| -> Result<bool> {
            let (next, hist) = build_input(messages)?;
            let entries = next.body["contents"].as_array().unwrap();
            Ok(state.accepts(
                &hist,
                entries,
                next.markup_defused,
                &next.results,
                &next.turn_media,
            ))
        };

        // Exact retry of Turn 2 (same user prompt) is accepted.
        assert!(check(initial.clone())?);

        // Retry with an aborted/error assistant stub in history is accepted (request.rs drops it).
        let mut with_aborted = initial.clone();
        with_aborted.as_array_mut().unwrap().push(json!({
            "role": "assistant",
            "content": [{"type": "text", "text": "partial"}],
            "stopReason": "aborted"
        }));
        assert!(check(with_aborted.clone())?);

        // Follow-up Turn 3 after aborted Turn 2 is accepted.
        with_aborted
            .as_array_mut()
            .unwrap()
            .push(json!({"role": "user", "content": "Turn 3"}));
        assert!(check(with_aborted)?);

        // Replacing Turn 2 with a different prompt is rejected so Turn 2 never leaks.
        let replaced = json!([
            {"role": "user", "content": "Turn 1"},
            {"role": "assistant", "content": [{"type": "text", "text": "Answer 1."}]},
            {"role": "user", "content": "Different prompt"}
        ]);
        assert!(!check(replaced)?);

        // Shorter history is rejected.
        let shorter = json!([
            {"role": "user", "content": "Turn 1"},
            {"role": "assistant", "content": [{"type": "text", "text": "Answer 1."}]}
        ]);
        assert!(!check(shorter)?);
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
