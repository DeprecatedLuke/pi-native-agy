use crate::{agent, mcp::Bridge, sandbox, tools::Tool};
use anyhow::{Context, Result, bail, ensure};
use axum::http::StatusCode;
use serde_json::{Value, json};
#[cfg(all(debug_assertions, feature = "fixtures"))]
use std::os::unix::fs::OpenOptionsExt;
use std::{
    collections::{HashMap, VecDeque},
    fs::{self, File},
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
    process::Stdio,
    sync::{
        Arc, Mutex, Once,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines},
    process::{Child, ChildStdin, ChildStdout},
    sync::{Semaphore, watch},
    time::{Instant, timeout},
};

pub struct Scratch {
    dir: TempDir,
    _lease: File,
}

impl Scratch {
    pub fn new() -> Result<Self> {
        let uid = rustix::process::geteuid().as_raw();
        let root = std::env::temp_dir().join(format!("pna-{uid}"));
        crate::conversation::private_dir(&root)?;
        let meta = root.symlink_metadata()?;
        ensure!(
            meta.uid() == uid && meta.mode() & 0o077 == 0,
            "Expected a private worker directory at {}",
            root.display()
        );
        // RPC clients can terminate Bun without running exit handlers. Only
        // recover marked workers whose owner no longer holds the directory lock.
        static SWEEP: Once = Once::new();
        SWEEP.call_once(|| {
            if let Ok(entries) = fs::read_dir(&root) {
                for entry in entries.flatten() {
                    let path = entry.path();
                    if entry.file_name().as_encoded_bytes().starts_with(b"w-")
                        && entry.file_type().is_ok_and(|ty| ty.is_dir())
                        && path.join(".pi-native-agy").is_file()
                        && let Ok(lease) = File::open(&path)
                        && lease.try_lock().is_ok()
                    {
                        let _ = fs::remove_dir_all(path);
                    }
                }
            }
        });
        let dir = tempfile::Builder::new()
            .prefix("w-")
            .permissions(fs::Permissions::from_mode(0o700))
            .tempdir_in(root)?;
        let lease = File::open(dir.path())?;
        lease.try_lock()?;
        File::create_new(dir.path().join(".pi-native-agy"))?;
        Ok(Self { dir, _lease: lease })
    }

    pub fn path(&self) -> &Path {
        self.dir.path()
    }
}

pub struct Worker {
    process: Child,
    stdin: ChildStdin,
    pub lines: Lines<BufReader<ChildStdout>>,
    pub bridge: Option<Bridge>,
    pub state: agent::State,
    pub meter: crate::generation::Meter,
    pub lease: Option<Arc<crate::checkpoint::Lease>>,
    instructions: String,
    pub dir: Scratch,
    pub sandboxed: bool,
    pub profile: Option<PathBuf>,
    pub session: String,
    fork_from: Option<String>,
    pub serial: u32,
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.meter.abort();
    }
}

impl Worker {
    pub fn launch(pool: &Pool, tools: Option<&[Tool]>, instructions: String) -> Result<Self> {
        Self::spawn(pool, tools, instructions, Scratch::new()?, None)
    }

    pub fn spawn(
        pool: &Pool,
        tools: Option<&[Tool]>,
        instructions: String,
        dir: Scratch,
        fork_from: Option<String>,
    ) -> Result<Self> {
        let sandboxed = pool.launcher.sandboxed();
        let bridge = tools
            .map(|t| Bridge::install(dir.path(), t, sandboxed, &pool.helper))
            .transpose()?;
        let profile = pool.profile.clone();
        #[cfg(all(debug_assertions, feature = "fixtures"))]
        let fixture = pool.wire_port.or(pool.acp_fixture_port);
        #[cfg(all(debug_assertions, feature = "fixtures"))]
        let profile = if fixture.is_some() {
            let file = dir.path().join("antigravity-cli/antigravity-oauth-token");
            fs::create_dir_all(file.parent().unwrap())?;
            let expiry = (time::OffsetDateTime::now_utc() + time::Duration::hours(1))
                .format(&time::format_description::well_known::Rfc3339)?;
            let sink = fs::OpenOptions::new()
                .create_new(true)
                .write(true)
                .mode(0o600)
                .open(file)?;
            serde_json::to_writer(
                sink,
                &json!({
                    "auth_method": "consumer",
                    "token": {"access_token": uuid::Uuid::new_v4().to_string(), "token_type": "Bearer", "expiry": expiry}
                }),
            )?;
            Some(dir.path().to_owned())
        } else {
            profile
        };
        let mut cmd = pool.launcher.command(
            dir.path(),
            profile.as_deref(),
            bridge.as_ref().map(|_| pool.helper.as_path()),
            &pool.env,
        )?;
        cmd.arg("acp")
            .arg("--include-default-customizations=false")
            .current_dir(dir.path())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        if bridge.is_some() {
            cmd.args(["--agent", "pi-native-agy"]);
        }
        // Fork only the pinned copy. Pointing session/fork at the live
        // profile would race later prompts and could include a failed draft.
        let profile = if !sandboxed && fork_from.is_some() && profile.as_deref() != Some(dir.path())
        {
            let login = Path::new("antigravity-cli/antigravity-oauth-token");
            if let Some(root) = &profile
                && root.join(login).is_file()
            {
                std::os::unix::fs::symlink(root.join(login), dir.path().join(login))?;
            }
            cmd.arg("--gemini-dir").arg(dir.path());
            Some(dir.path().to_owned())
        } else {
            profile
        };
        #[cfg(all(debug_assertions, feature = "fixtures"))]
        if let Some(port) = fixture {
            if !sandboxed {
                cmd.arg("--gemini-dir")
                    .arg(dir.path())
                    .env_clear()
                    .env("HOME", dir.path())
                    .env("PATH", pool.env.get("PATH").context("agy requires PATH")?);
            }
            let endpoint = format!("http://127.0.0.1:{port}");
            cmd.arg("--cloud_code_endpoint")
                .arg(&endpoint)
                .arg("--disable-telemetry")
                .env("HTTPS_PROXY", &endpoint)
                .env("HTTP_PROXY", &endpoint)
                .env("NO_PROXY", "127.0.0.1,localhost")
                .env("SSH_TTY", "pi-native-agy");
        }
        cmd.env("AGY_CLI_DISABLE_AUTO_UPDATE", "1");
        let profile = if sandboxed {
            Some(dir.path().to_owned())
        } else {
            profile
        };
        let mut process = cmd.spawn().context(if sandboxed {
            "Cannot start agy in the bwrap sandbox"
        } else {
            "Cannot start agy acp; install agy or set PI_NATIVE_AGY_BIN"
        })?;
        let stdin = process.stdin.take().unwrap();
        let lines = BufReader::new(process.stdout.take().unwrap()).lines();
        Ok(Self {
            process,
            stdin,
            lines,
            dir,
            sandboxed,
            profile,
            bridge,
            instructions,
            state: agent::State::default(),
            meter: crate::generation::Meter::new(pool.diag_dir.clone()),
            lease: None,
            session: String::new(),
            fork_from,
            serial: 0,
        })
    }

    pub async fn send(&mut self, msg: Value) -> Result<()> {
        let mut bytes = serde_json::to_vec(&msg)?;
        bytes.push(b'\n');
        self.stdin.write_all(&bytes).await?;
        Ok(())
    }

    pub fn is_alive(&mut self) -> bool {
        matches!(self.process.try_wait(), Ok(None))
    }
    async fn rpc(&mut self, method: &str, params: Value) -> Result<Value> {
        self.serial += 1;
        self.send(json!({"jsonrpc":"2.0","method":method,"id":self.serial,"params":params}))
            .await?;
        while let Some(line) = self.lines.next_line().await? {
            let mut msg: Value = serde_json::from_str(&line).context("Invalid ACP message")?;
            if let Some(method) = msg["method"].as_str() {
                if !msg["id"].is_null() {
                    let reply = if method == "session/request_permission" {
                        json!({"result":{"outcome":{"outcome":"cancelled"}}})
                    } else {
                        json!({"error":{"code":-32601,"message":"Client operation unavailable"}})
                    };
                    let mut reply = reply;
                    reply["jsonrpc"] = json!("2.0");
                    reply["id"] = msg["id"].take();
                    self.send(reply).await?;
                }
                continue;
            }
            if msg["id"] != self.serial {
                continue;
            }
            if let Some(e) = msg["error"]["message"].as_str() {
                if msg["error"]["code"] == -32000 {
                    let reason = if self.sandboxed {
                        "agy file login required for the sandbox; run SSH_TTY=pi-native-agy agy acp --login"
                    } else {
                        "agy authentication required"
                    };
                    return Err(anyhow::anyhow!(reason).context(StatusCode::UNAUTHORIZED));
                }
                bail!("agy {method}: {e}");
            }
            return Ok(msg["result"].take());
        }
        bail!("agy exited during {method}")
    }

    async fn initialize(&mut self) -> Result<Value> {
        let init = self
            .rpc(
                "initialize",
                json!({
                    "protocolVersion": 1,
                    "clientCapabilities": {
                        "terminal": false,
                        "fs": {"readTextFile": false, "writeTextFile": false}
                    }
                }),
            )
            .await;
        let init = if self.sandboxed {
            init.context("agy bwrap sandbox initialization failed; check bubblewrap and unprivileged user namespaces")?
        } else {
            init?
        };
        let cwd = if self.sandboxed {
            std::path::Path::new(sandbox::CWD)
        } else {
            self.dir.path()
        };
        let servers = self
            .bridge
            .as_ref()
            .map_or(&[][..], |b| b.session_servers.as_slice());
        let mut params = json!({"cwd":cwd,"mcpServers":servers});
        if !self.instructions.is_empty() {
            ensure!(
                init["agentCapabilities"]["_meta"]["antigravity"]["systemPrompt"]["append"] == true,
                "This agy build does not support ACP prompt extensions"
            );
            params["_meta"] = json!({"antigravity":{"systemPrompt":{"append":std::mem::take(&mut self.instructions)}}});
        }
        let session = if self.session.is_empty() {
            let parent = self.fork_from.take();
            let created = if let Some(id) = &parent {
                ensure!(
                    init["agentCapabilities"]["sessionCapabilities"]["fork"].is_object(),
                    "agy does not support session/fork"
                );
                params["sessionId"] = json!(id);
                self.rpc("session/fork", params).await?
            } else {
                self.rpc("session/new", params).await?
            };
            self.session = created["sessionId"]
                .as_str()
                .context("Missing ACP sessionId")?
                .to_owned();
            if let Some(id) = parent {
                ensure!(
                    self.session != id && uuid::Uuid::parse_str(&self.session).is_ok(),
                    "agy did not create an independent fork"
                );
            }
            created
        } else {
            params["sessionId"] = json!(self.session);
            let loaded = self.rpc("session/load", params).await?;
            ensure!(
                loaded["sessionId"].is_null() || loaded["sessionId"] == self.session,
                "agy loaded a different conversation"
            );
            loaded
        };
        if let Some(bridge) = &mut self.bridge {
            bridge.ready().await?;
        }
        option(&session, "model").context("agy supplied no model list")?;
        Ok(session)
    }

    async fn select(&mut self, mut session: Value, value: &str) -> Result<Value> {
        if option(&session, "model").context("Missing agy model selection")?["currentValue"]
            != value
        {
            session = self
                .rpc(
                    "session/set_config_option",
                    json!({"sessionId":self.session,"configId":"model","value":value}),
                )
                .await?;
        }
        ensure!(
            option(&session, "model").is_some_and(|o| o["currentValue"] == value),
            "agy did not select requested model {value}"
        );
        Ok(session)
    }

    pub async fn configure(&mut self, model: &str, effort: &str) -> Result<()> {
        let session = self.initialize().await?;
        let models = option(&session, "model").unwrap();
        let value = select_model(models, model, effort)
            .with_context(|| format!("agy does not offer {model} at {effort} for this login"))?;
        let session = self.select(session, &value).await?;
        // A suffixed model already represents the exact effort. Do not turn
        // an explicit off into low, or accept an ignored level as a success.
        if value == model && !effort.is_empty() {
            let levels = option(&session, "thought_level").with_context(|| {
                format!("agy does not expose adjustable effort for {model} (requested {effort})")
            })?;
            let level = choices(levels)
                .find(|v| normalize_level(v) == normalize_level(effort))
                .with_context(|| format!("agy does not offer {model} at {effort}"))?;
            if levels["currentValue"] != level {
                let updated = self
                    .rpc(
                        "session/set_config_option",
                        json!({"sessionId":self.session,"configId":"thought_level","value":level}),
                    )
                    .await?;
                ensure!(
                    option(&updated, "thought_level").is_some_and(|o| o["currentValue"] == level),
                    "agy did not select {model} at {effort}"
                );
            }
        }
        Ok(())
    }

    async fn catalog(&mut self, manifest: &[Value]) -> Result<Vec<Value>> {
        let mut session = self.initialize().await?;
        let models = option(&session, "model").unwrap().clone();
        let mut roster = Vec::new();
        for model in manifest {
            let id = model["id"].as_str().context("Invalid manifest id")?;
            let Some(value) = select_model(&models, id, "") else {
                continue;
            };
            let mut row = model.clone();
            let mut levels = Vec::new();
            let mut current = None;
            if value == id {
                session = self.select(session, id).await?;
                if let Some(o) = option(&session, "thought_level") {
                    levels.extend(choices(o).map(|s| normalize_level(s).to_owned()));
                    current = o["currentValue"]
                        .as_str()
                        .map(|s| normalize_level(s).to_owned());
                }
            }
            for key in choices(&models) {
                if let Some(s) = variant(key, id)
                    && !levels.iter().any(|v| v == s)
                {
                    levels.push(s.to_owned());
                }
            }
            if model["thinking"].is_object() {
                if levels.is_empty() {
                    row.as_object_mut().unwrap().remove("thinking");
                } else {
                    levels.sort_by_key(|s| EFFORTS.iter().position(|v| v == s));
                    let default = current
                        .as_deref()
                        .or(model["thinking"]["defaultLevel"].as_str())
                        .filter(|s| levels.iter().any(|v| v == s))
                        .unwrap_or(&levels[0]);
                    row["thinking"]["defaultLevel"] = json!(default);
                    row["thinking"]["efforts"] = json!(levels);
                }
            }
            roster.push(row);
        }
        Ok(roster)
    }
}

fn option<'a>(result: &'a Value, name: &str) -> Option<&'a Value> {
    result["configOptions"]
        .as_array()?
        .iter()
        .find(|o| o["id"] == name)
}

const EFFORTS: &[&str] = &["off", "minimal", "low", "medium", "high", "xhigh", "max"];

fn normalize_level(s: &str) -> &str {
    match s {
        "none" => "off",
        "extra" => "xhigh",
        other => other,
    }
}
fn choices(option: &Value) -> impl Iterator<Item = &str> {
    option["options"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|o| o["value"].as_str())
}
fn variant<'a>(value: &'a str, model: &str) -> Option<&'a str> {
    let level = normalize_level(value.strip_prefix(model)?.strip_prefix('-')?);
    EFFORTS.contains(&level).then_some(level)
}
fn select_model(models: &Value, model: &str, effort: &str) -> Option<String> {
    let exact = choices(models).find(|s| variant(s, model) == Some(normalize_level(effort)));
    let base = choices(models).find(|s| *s == model);
    let chosen = exact.or(base).or_else(|| {
        if !effort.is_empty() {
            return None;
        }
        choices(models)
            .filter(|s| variant(s, model).is_some())
            .max_by_key(|s| models["currentValue"] == **s)
    })?;
    Some(chosen.to_owned())
}

pub const PARKED_TTL: Duration = Duration::from_secs(30 * 60);
const CAPACITY: usize = 12;
pub const IDLE_LIMIT: usize = 2 * CAPACITY;

struct Idle {
    key: [u8; 32],
    scoped: bool,
    until: Instant,
    worker: Worker,
}

impl Idle {
    fn live(&mut self) -> bool {
        self.until > Instant::now()
            && self.worker.state.connected()
            && matches!(self.worker.process.try_wait(), Ok(None))
    }

    // Reclaim borrowed slots before cutting into the other class's share.
    // A terminal yield needs its parked MCP call only if the child wakes.
    fn priority(&self, crowded_parked: bool) -> (bool, bool, bool) {
        (
            self.scoped,
            self.worker.state.parked() != crowded_parked,
            !self.worker.state.yielded(),
        )
    }
}

struct ActiveEntry {
    id: u64,
    tx: crate::stream::Sender,
    done: watch::Receiver<bool>,
}

#[derive(Default)]
struct ActiveTracker {
    next_id: AtomicU64,
    entries: Arc<Mutex<HashMap<[u8; 32], Vec<ActiveEntry>>>>,
}

pub struct ActiveGuard {
    entries: Arc<Mutex<HashMap<[u8; 32], Vec<ActiveEntry>>>>,
    key: [u8; 32],
    id: u64,
    done: watch::Sender<bool>,
}

impl Drop for ActiveGuard {
    fn drop(&mut self) {
        {
            let mut map = self.entries.lock().unwrap();
            if let Some(list) = map.get_mut(&self.key) {
                list.retain(|e| e.id != self.id);
                if list.is_empty() {
                    map.remove(&self.key);
                }
            }
        }
        let _ = self.done.send(true);
    }
}

impl ActiveTracker {
    fn track(&self, key: [u8; 32], tx: crate::stream::Sender) -> ActiveGuard {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (done_tx, done_rx) = watch::channel(false);
        self.entries
            .lock()
            .unwrap()
            .entry(key)
            .or_default()
            .push(ActiveEntry {
                id,
                tx,
                done: done_rx,
            });
        ActiveGuard {
            entries: Arc::clone(&self.entries),
            key,
            id,
            done: done_tx,
        }
    }

    async fn wait_cancelling(
        &self,
        key: [u8; 32],
        max_wait: Duration,
        cancelled: impl Future<Output = ()>,
    ) {
        let deadline = Instant::now() + max_wait;
        tokio::pin!(cancelled);
        loop {
            let wait = {
                let map = self.entries.lock().unwrap();
                map.get(&key).and_then(|list| {
                    list.iter()
                        .find(|e| e.tx.is_closed())
                        .map(|e| e.done.clone())
                })
            };
            let Some(mut done) = wait else {
                return;
            };
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return;
            }
            tokio::select! {
                biased;
                _ = &mut cancelled => return,
                _ = tokio::time::sleep(remaining) => return,
                _ = done.wait_for(|&settled| settled) => {}
            }
        }
    }
}

pub struct Pool {
    #[cfg(all(debug_assertions, feature = "fixtures"))]
    pub wire_port: Option<u16>,
    #[cfg(all(debug_assertions, feature = "fixtures"))]
    acp_fixture_port: Option<u16>,
    env: HashMap<String, String>,
    profile: Option<PathBuf>,
    helper: PathBuf,
    launcher: sandbox::Launcher,
    diag_dir: Option<PathBuf>,
    pub idle_ttl: Duration,
    pub branches: Arc<crate::branch::Cache>,
    pub store: Option<crate::checkpoint::Store>,
    pub slots: Semaphore,
    idle: Arc<Mutex<VecDeque<Idle>>>,
    active: ActiveTracker,
}

impl Pool {
    pub fn new(
        config: crate::Config,
        helper: PathBuf,
        env: HashMap<String, String>,
    ) -> Result<Self> {
        let crate::Config {
            agy,
            sandbox: sandboxed,
            diag_dir,
            idle_ttl_secs,
            state,
            #[cfg(all(debug_assertions, feature = "fixtures"))]
                fixture_port: wire_port,
            #[cfg(all(debug_assertions, feature = "fixtures"))]
            acp_fixture_port,
        } = config;
        let helper = helper
            .canonicalize()
            .context("Cannot locate pi-native-agy-mcp; run task release")?;
        let profile = env.get("HOME").map(|home| Path::new(home).join(".gemini"));
        let launcher = sandbox::Launcher::new(agy, sandboxed, env.get("PATH").map(String::as_str))?;
        if let Some(path) = &diag_dir {
            crate::conversation::private_dir(path)?;
        }
        #[cfg(all(debug_assertions, feature = "fixtures"))]
        let fixture = acp_fixture_port.is_some() || wire_port.is_some();
        #[cfg(not(all(debug_assertions, feature = "fixtures")))]
        let fixture = false;
        let store = crate::checkpoint::Store::new(state, sandboxed, fixture, profile.clone())?;
        let idle = Arc::new(Mutex::new(VecDeque::<Idle>::new()));
        let weak = Arc::downgrade(&idle);
        let branches = Arc::new(crate::branch::Cache::default());
        let weak_branches = Arc::downgrade(&branches);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(10)).await;
                let Some(queue) = weak.upgrade() else { break };
                queue.lock().unwrap().retain_mut(Idle::live);
                let Some(branches) = weak_branches.upgrade() else {
                    break;
                };
                branches.prune();
            }
        });
        Ok(Self {
            #[cfg(all(debug_assertions, feature = "fixtures"))]
            wire_port,
            #[cfg(all(debug_assertions, feature = "fixtures"))]
            acp_fixture_port,
            env,
            profile,
            helper,
            launcher,
            diag_dir,
            idle_ttl: Duration::from_secs(idle_ttl_secs),
            branches,
            store,
            slots: Semaphore::new(CAPACITY),
            idle,
            active: ActiveTracker::default(),
        })
    }

    pub async fn catalog(&self, manifest: &[Value]) -> Result<Vec<Value>> {
        let _slot = self
            .slots
            .try_acquire()
            .context(StatusCode::SERVICE_UNAVAILABLE)?;
        let mut worker = Worker::launch(self, None, String::new())?;
        timeout(Duration::from_secs(60), worker.catalog(manifest))
            .await
            .context(StatusCode::GATEWAY_TIMEOUT)?
    }

    // Check out the whole conversation atomically. A parallel request never
    // writes to a prompt or consumes a tool reply owned by another request.
    pub fn take(&self, key: [u8; 32], matches: impl Fn(&Worker) -> bool) -> Option<Worker> {
        let mut q = self.idle.lock().unwrap();
        q.retain_mut(Idle::live);
        let i = q.iter().rposition(|w| {
            (w.key == key || w.worker.state.can_expand(key)) && matches(&w.worker)
        })?;
        Some(q.remove(i)?.worker)
    }

    pub fn drop_unanswered(&self, key: [u8; 32]) {
        let mut q = self.idle.lock().unwrap();
        q.retain(|w| !(w.key == key && w.worker.state.unanswered_user()));
    }

    pub(crate) fn track_active(&self, key: [u8; 32], tx: crate::stream::Sender) -> ActiveGuard {
        self.active.track(key, tx)
    }

    pub async fn wait_cancelling(
        &self,
        key: [u8; 32],
        max_wait: Duration,
        cancelled: impl Future<Output = ()>,
    ) {
        self.active.wait_cancelling(key, max_wait, cancelled).await;
    }

    pub fn put(&self, key: [u8; 32], worker: Worker, scoped: bool) {
        let mut q = self.idle.lock().unwrap();
        let now = Instant::now();
        q.retain_mut(|w| {
            w.live() && !(w.key == key && w.worker.state.same_completion(&worker.state))
        });
        let parked = worker.state.parked();
        // Auto-approved calls skip ACP permission and are already on agy's
        // three-minute MCP clock. Retire them before a timeout can run ahead.
        let ttl = if !scoped || worker.state.mcp_in_flight() {
            Duration::from_secs(155)
        } else if parked {
            PARKED_TTL
        } else {
            self.idle_ttl
        };
        let entry = Idle {
            key,
            scoped,
            worker,
            until: now + ttl,
        };
        if !entry.worker.state.connected() {
            return;
        }
        // Waiting and completed sessions can each use the other's spare
        // slots. A waiting parent plus twelve yields fits in the same budget.
        // Anonymous calls never borrow, or displace a scoped conversation.
        if !scoped && q.iter().filter(|w| !w.scoped).count() >= CAPACITY {
            let i = q.iter().position(|w| !w.scoped).unwrap();
            q.remove(i);
        } else if q.len() >= IDLE_LIMIT {
            let waiting = q.iter().filter(|w| w.worker.state.parked()).count();
            let crowded_parked = waiting + usize::from(parked) > CAPACITY;
            let (i, victim) = q
                .iter()
                .enumerate()
                .min_by_key(|(_, w)| w.priority(crowded_parked))
                .unwrap();
            if victim.priority(crowded_parked) > entry.priority(crowded_parked) {
                return;
            }
            q.remove(i);
        }
        q.push_back(entry);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn active_tracker_waits_only_for_cancelled_turn_and_wakes_on_drop() {
        let tracker = ActiveTracker::default();
        let key = [42u8; 32];
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let guard = tracker.track(key, tx);

        // Non-cancelled active request must not block a concurrent waiter.
        let start = Instant::now();
        tracker
            .wait_cancelling(key, Duration::from_secs(5), std::future::pending())
            .await;
        assert!(start.elapsed() < Duration::from_millis(200));

        // Dropping rx marks the active request cancelled; waiter must block until guard drops.
        drop(rx);
        let flag = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag_bg = Arc::clone(&flag);
        let releaser = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(25)).await;
            flag_bg.store(true, Ordering::SeqCst);
            drop(guard);
        });
        tracker
            .wait_cancelling(key, Duration::from_secs(5), std::future::pending())
            .await;
        assert!(flag.load(Ordering::SeqCst));
        releaser.await.unwrap();
    }
}
