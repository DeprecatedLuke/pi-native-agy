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
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader, Lines},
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
            Some(dir.path()),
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
pub const DEFAULT_IDLE_TTL_SECS: u64 = 60 * 60;
const MAX_IDLE_TTL_SECS: u64 = 365 * 24 * 60 * 60;
const CAPACITY: usize = 12;
pub const IDLE_LIMIT: usize = 4 * CAPACITY;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SessionClass {
    Primary,
    Subagent,
    SideConversation,
    Anonymous,
}

impl SessionClass {
    pub fn scoped(self) -> bool {
        matches!(self, Self::Primary | Self::Subagent)
    }

    pub fn primary(self) -> bool {
        matches!(self, Self::Primary)
    }

    pub fn preserves_idle_ttl(self) -> bool {
        !matches!(self, Self::Anonymous)
    }
}

#[derive(Clone, Copy, Debug)]
struct EvictionMeta {
    scoped: bool,
    parked: bool,
    yielded: bool,
    primary: bool,
    context_tokens: u64,
    prefix_len: usize,
}

impl EvictionMeta {
    // Reclaim borrowed slots before cutting into the other class's share.
    // Terminal yields yield to active waiting parents, and completed subagents
    // yield to primary completed sessions.
    fn class_priority(self, crowded_parked: bool) -> (bool, bool, bool, bool) {
        (
            self.scoped,
            self.parked != crowded_parked,
            !self.yielded,
            self.parked || self.primary,
        )
    }

    // Within the lowest evictable class, evict smaller-context / shorter-history
    // sessions before large warm sessions (ties broken FIFO by VecDeque order).
    fn eviction_key(self, crowded_parked: bool) -> (bool, bool, bool, bool, u64, usize) {
        let (scoped, share, active, primary) = self.class_priority(crowded_parked);
        (
            scoped,
            share,
            active,
            primary,
            self.context_tokens,
            self.prefix_len,
        )
    }
}

fn select_eviction_victim(
    queue: impl Iterator<Item = EvictionMeta>,
    incoming: EvictionMeta,
) -> Option<usize> {
    let mut waiting = 0usize;
    let entries: Vec<_> = queue
        .inspect(|m| {
            if m.parked {
                waiting += 1;
            }
        })
        .collect();
    let crowded_parked = waiting + usize::from(incoming.parked) > CAPACITY;
    let (i, victim) = entries
        .iter()
        .enumerate()
        .min_by_key(|(_, m)| m.eviction_key(crowded_parked))?;
    if victim.class_priority(crowded_parked) > incoming.class_priority(crowded_parked) {
        return None;
    }
    Some(i)
}

struct Idle {
    key: [u8; 32],
    scoped: bool,
    primary: bool,
    until: Instant,
    worker: Worker,
}

impl Idle {
    fn live(&mut self) -> bool {
        self.until > Instant::now()
            && self.worker.state.connected()
            && matches!(self.worker.process.try_wait(), Ok(None))
    }

    fn meta(&self) -> EvictionMeta {
        EvictionMeta {
            scoped: self.scoped,
            parked: self.worker.state.parked(),
            yielded: self.worker.state.yielded(),
            primary: self.primary,
            context_tokens: self.worker.state.context_tokens(),
            prefix_len: self.worker.state.prefix_len(),
        }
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
    usage_slots: Semaphore,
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
            idle_ttl: clamp_idle_ttl(idle_ttl_secs),
            branches,
            store,
            slots: Semaphore::new(CAPACITY),
            usage_slots: Semaphore::new(4),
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

    pub async fn usage(&self) -> Result<String> {
        const MAX_USAGE_STDOUT: u64 = 256 * 1024;
        const MAX_USAGE_STDERR: u64 = 64 * 1024;

        let sandboxed = self.launcher.sandboxed();
        if sandboxed {
            let has_login = self
                .profile
                .as_ref()
                .is_some_and(|p| p.join("antigravity-cli/antigravity-oauth-token").is_file());
            if !has_login {
                return Err(anyhow::anyhow!(
                    "agy file login required for the sandbox; run SSH_TTY=pi-native-agy agy acp --login"
                )
                .context(StatusCode::UNAUTHORIZED));
            }
        }

        async fn read_bounded(mut reader: impl AsyncRead + Unpin, limit: u64) -> Result<Vec<u8>> {
            let mut buf = Vec::new();
            AsyncReadExt::take(&mut reader, limit)
                .read_to_end(&mut buf)
                .await?;
            Ok(buf)
        }

        timeout(Duration::from_secs(60), async {
            let _slot = self
                .usage_slots
                .acquire()
                .await
                .context("usage semaphore closed")?;
            let mut cmd = self
                .launcher
                .command(None, self.profile.as_deref(), None, &self.env)?;
            cmd.args(["-p", "/usage"])
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .kill_on_drop(true);
            let mut child = cmd.spawn().context(if sandboxed {
                "Cannot start agy in the bwrap sandbox"
            } else {
                "Cannot start agy; install agy or set PI_NATIVE_AGY_BIN"
            })?;
            let stdout = child.stdout.take().unwrap();
            let stderr = child.stderr.take().unwrap();
            let (stdout, stderr) = tokio::try_join!(
                read_bounded(stdout, MAX_USAGE_STDOUT),
                read_bounded(stderr, MAX_USAGE_STDERR),
            )?;
            let status = child.wait().await?;
            if !status.success() {
                let stderr_text = String::from_utf8_lossy(&stderr);
                let first_line: String = stderr_text
                    .lines()
                    .map(str::trim)
                    .find(|line| !line.is_empty())
                    .unwrap_or("")
                    .chars()
                    .take(200)
                    .collect();
                let lower = stderr_text.to_ascii_lowercase();
                let http_status = if [
                    "not signed in",
                    "sign in",
                    "login",
                    "unauthorized",
                    "unauthenticated",
                ]
                .iter()
                .any(|needle| lower.contains(needle))
                {
                    StatusCode::UNAUTHORIZED
                } else {
                    StatusCode::BAD_GATEWAY
                };
                let code = status
                    .code()
                    .map_or_else(|| status.to_string(), |c| c.to_string());
                return Err(anyhow::anyhow!("agy /usage failed ({code}): {first_line}")
                    .context(http_status));
            }
            Ok(String::from_utf8_lossy(&stdout).into_owned())
        })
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

    fn worker_ttl(&self, class: SessionClass, parked: bool, mcp_in_flight: bool) -> Duration {
        worker_ttl_for(self.idle_ttl, class, parked, mcp_in_flight)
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

    pub fn put(&self, key: [u8; 32], worker: Worker, class: SessionClass) {
        let mut q = self.idle.lock().unwrap();
        let now = Instant::now();
        q.retain_mut(|w| {
            w.live() && !(w.key == key && w.worker.state.same_completion(&worker.state))
        });
        let scoped = class.scoped();
        let primary = class.primary();
        let parked = worker.state.parked();
        let ttl = self.worker_ttl(class, parked, worker.state.mcp_in_flight());
        let entry = Idle {
            key,
            scoped,
            primary,
            worker,
            until: idle_deadline(now, ttl),
        };
        if !entry.worker.state.connected() {
            return;
        }
        // Waiting and completed sessions can each use the other's spare
        // slots. A waiting parent plus twelve yields fits in the same budget.
        // Unscoped calls (interactive side conversations, anonymous waits)
        // never borrow, or displace a scoped conversation.
        if !scoped && q.iter().filter(|w| !w.scoped).count() >= CAPACITY {
            let i = q.iter().position(|w| !w.scoped).unwrap();
            q.remove(i);
        } else if q.len() >= IDLE_LIMIT {
            let Some(i) = select_eviction_victim(q.iter().map(Idle::meta), entry.meta()) else {
                return;
            };
            q.remove(i);
        }
        q.push_back(entry);
    }
}

fn worker_ttl_for(
    idle_ttl: Duration,
    class: SessionClass,
    parked: bool,
    mcp_in_flight: bool,
) -> Duration {
    // Auto-approved calls skip ACP permission and are already on agy's
    // three-minute MCP clock. Retire them before a timeout can run ahead.
    if !class.preserves_idle_ttl() || mcp_in_flight {
        Duration::from_secs(155)
    } else if parked {
        PARKED_TTL
    } else {
        idle_ttl
    }
}

fn clamp_idle_ttl(secs: u64) -> Duration {
    Duration::from_secs(secs.min(MAX_IDLE_TTL_SECS))
}

fn idle_deadline(now: Instant, ttl: Duration) -> Instant {
    let clamped = ttl.min(Duration::from_secs(MAX_IDLE_TTL_SECS));
    now.checked_add(clamped)
        .unwrap_or_else(|| now + Duration::from_secs(DEFAULT_IDLE_TTL_SECS))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn completed(primary: bool, context_tokens: u64, prefix_len: usize) -> EvictionMeta {
        EvictionMeta {
            scoped: true,
            parked: false,
            yielded: false,
            primary,
            context_tokens,
            prefix_len,
        }
    }

    fn parked(yielded: bool, primary: bool) -> EvictionMeta {
        EvictionMeta {
            scoped: true,
            parked: true,
            yielded,
            primary,
            context_tokens: 5_000,
            prefix_len: 2,
        }
    }

    fn unscoped() -> EvictionMeta {
        EvictionMeta {
            scoped: false,
            parked: false,
            yielded: false,
            primary: false,
            context_tokens: 500_000,
            prefix_len: 50,
        }
    }

    #[test]
    fn completed_subagents_evict_before_primary_parent() {
        let mut queue = vec![completed(true, 5_000, 2)];
        for _ in 1..IDLE_LIMIT {
            queue.push(completed(false, 80_000, 16));
        }
        let victim = select_eviction_victim(queue.into_iter(), completed(false, 10_000, 2));
        assert_eq!(
            victim,
            Some(1),
            "oldest subagent should be evicted, not parent"
        );
    }

    #[test]
    fn larger_context_primary_survives_smaller_flat_session_fanout() {
        let mut queue = vec![completed(true, 250_000, 20)];
        for _ in 1..IDLE_LIMIT {
            queue.push(completed(true, 10_000, 2));
        }
        let victim = select_eviction_victim(queue.into_iter(), completed(true, 10_000, 2));
        assert_eq!(
            victim,
            Some(1),
            "smaller flat session should be evicted before larger-context parent"
        );
    }

    #[test]
    fn fresh_turn_one_primary_admits_when_pool_full_of_larger_primaries() {
        let queue = vec![completed(true, 200_000, 20); IDLE_LIMIT];
        let victim = select_eviction_victim(queue.into_iter(), completed(true, 5_000, 2));
        assert_eq!(
            victim,
            Some(0),
            "fresh primary session must still be cached by evicting oldest equal-class primary"
        );
    }

    #[test]
    fn completed_subagent_and_unscoped_cannot_displace_primary_only_pool() {
        let queue = vec![completed(true, 5_000, 2); IDLE_LIMIT];
        assert_eq!(
            select_eviction_victim(queue.iter().copied(), completed(false, 500_000, 40)),
            None
        );
        assert_eq!(select_eviction_victim(queue.into_iter(), unscoped()), None);
    }

    #[test]
    fn terminal_yields_evict_before_active_waiting_parent() {
        let mut queue = vec![parked(false, true)];
        for _ in 0..CAPACITY {
            queue.push(parked(true, false));
        }
        while queue.len() < IDLE_LIMIT {
            queue.push(completed(true, 10_000, 2));
        }
        let victim = select_eviction_victim(queue.into_iter(), completed(true, 10_000, 2));
        assert_eq!(
            victim,
            Some(1),
            "oldest terminal yield should reclaim borrowed parked slot"
        );
    }

    #[test]
    fn longer_prefix_primary_survives_when_occupied_tokens_tie() {
        let mut queue = vec![completed(true, 5_000, 6)];
        for _ in 1..IDLE_LIMIT {
            queue.push(completed(true, 5_000, 2));
        }
        let victim = select_eviction_victim(queue.into_iter(), completed(true, 5_000, 2));
        assert_eq!(
            victim,
            Some(1),
            "shorter-history flat session should evict before multi-turn parent on equal tokens"
        );
    }

    #[test]
    fn huge_idle_ttl_clamps_without_overflowing_instant() {
        let now = Instant::now();
        for secs in [i64::MAX as u64, u64::MAX] {
            let ttl = clamp_idle_ttl(secs);
            assert_eq!(ttl, Duration::from_secs(MAX_IDLE_TTL_SECS));
            let until = idle_deadline(now, ttl);
            assert!(until >= now);
        }
        assert!(idle_deadline(now, Duration::MAX) >= now);
    }

    #[test]
    fn side_conversation_uses_idle_ttl_while_staying_unscoped() {
        assert!(SessionClass::Primary.scoped());
        assert!(SessionClass::Primary.primary());
        assert!(SessionClass::Subagent.scoped());
        assert!(!SessionClass::Subagent.primary());
        assert!(!SessionClass::SideConversation.scoped());
        assert!(!SessionClass::SideConversation.primary());
        assert!(SessionClass::SideConversation.preserves_idle_ttl());
        assert!(!SessionClass::Anonymous.scoped());
        assert!(!SessionClass::Anonymous.preserves_idle_ttl());

        let custom = Duration::from_secs(2400);
        assert_eq!(
            worker_ttl_for(custom, SessionClass::SideConversation, false, false),
            custom
        );
        assert_eq!(
            worker_ttl_for(custom, SessionClass::SideConversation, true, false),
            PARKED_TTL
        );
        assert_eq!(
            worker_ttl_for(custom, SessionClass::SideConversation, true, true),
            Duration::from_secs(155)
        );
        assert_eq!(
            worker_ttl_for(custom, SessionClass::Anonymous, false, false),
            Duration::from_secs(155)
        );
        assert_eq!(
            worker_ttl_for(custom, SessionClass::Anonymous, true, false),
            Duration::from_secs(155)
        );
        assert_eq!(
            worker_ttl_for(custom, SessionClass::Primary, false, false),
            custom
        );
        assert_eq!(
            worker_ttl_for(custom, SessionClass::Subagent, true, false),
            PARKED_TTL
        );
    }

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
