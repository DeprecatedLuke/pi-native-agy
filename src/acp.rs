use crate::{
    Grant, now_ms,
    relay::{Relay, Route},
};
use anyhow::{Context, Result, bail, ensure};
use reqwest::{Client, StatusCode};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::VecDeque,
    fs,
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    process::Stdio,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines},
    process::{Child, ChildStdin, ChildStdout, Command},
    sync::Semaphore,
    time::timeout,
};

struct Worker {
    process: Child,
    stdin: ChildStdin,
    lines: Lines<BufReader<ChildStdout>>,
    relay: Relay,
    dir: TempDir,
    session: String,
    notice: String,
    serial: u32,
}

impl Worker {
    async fn launch(pool: &Pool, grant: Option<&Grant>) -> Result<Self> {
        let dir = tempfile::Builder::new()
            .prefix("pi-native-agy-")
            .permissions(fs::Permissions::from_mode(0o700))
            .tempdir()?;
        let relay = Relay::start(pool.client.clone(), pool.origin.clone()).await?;
        let mut cmd = Command::new(&pool.binary);
        cmd.arg("acp")
            .arg("--cloud_code_endpoint")
            .arg(&relay.endpoint)
            .args([
                "--disable-telemetry",
                "--include-default-customizations=false",
            ])
            .env_remove("PI_NATIVE_AGY_TOKEN")
            .env("AGY_CLI_DISABLE_AUTO_UPDATE", "1")
            .current_dir(dir.path())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        if let Some(grant) = grant {
            let file = token_file(dir.path());
            fs::create_dir(file.parent().unwrap())?;
            let expiry = time::OffsetDateTime::from_unix_timestamp_nanos(
                i128::from(grant.expires_at) * 1_000_000,
            )?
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
                    "token": {"access_token": grant.token, "token_type": "Bearer", "expiry": expiry}
                }),
            )?;
            cmd.arg("--gemini-dir")
                .arg(dir.path())
                .env_clear()
                .env("HOME", dir.path())
                .env("SSH_TTY", "pi-native-agy")
                .env("PATH", std::env::var_os("PATH").unwrap_or_default())
                .env("AGY_CLI_DISABLE_AUTO_UPDATE", "1");
        }
        let mut process = cmd
            .spawn()
            .context("Cannot start agy acp; install agy or set PI_NATIVE_AGY_BIN")?;
        let stdin = process.stdin.take().unwrap();
        let lines = BufReader::new(process.stdout.take().unwrap()).lines();
        Ok(Self {
            process,
            stdin,
            lines,
            dir,
            relay,
            session: String::new(),
            serial: 0,
            notice: String::new(),
        })
    }

    async fn send(&mut self, msg: Value) -> Result<()> {
        let mut bytes = serde_json::to_vec(&msg)?;
        bytes.push(b'\n');
        self.stdin.write_all(&bytes).await?;
        Ok(())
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
                } else if method == "session/update"
                    && msg["params"]["update"]["sessionUpdate"] == "agent_message_chunk"
                    && let Some(text) = msg["params"]["update"]["content"]["text"].as_str()
                {
                    self.notice.push_str(text);
                    ensure!(
                        self.notice.len() <= 1024 * 1024,
                        "ACP diagnostic exceeded 1 MiB"
                    );
                }
                continue;
            }
            if msg["id"] != self.serial {
                continue;
            }
            if let Some(e) = msg["error"]["message"].as_str() {
                if msg["error"]["code"] == -32000 {
                    return Err(anyhow::anyhow!("agy authentication required")
                        .context(StatusCode::UNAUTHORIZED));
                }
                bail!("agy {method}: {e}");
            }
            return Ok(msg["result"].take());
        }
        bail!("agy exited during {method}")
    }

    async fn initialize(&mut self) -> Result<Value> {
        self.rpc(
            "initialize",
            json!({
                "protocolVersion": 1,
                "clientCapabilities": {
                    "terminal": false,
                    "fs": {"readTextFile": false, "writeTextFile": false}
                }
            }),
        )
        .await?;
        let session = self
            .rpc(
                "session/new",
                json!({"cwd":self.dir.path(),"mcpServers":[]}),
            )
            .await?;
        let file = token_file(self.dir.path());
        if file.exists() {
            fs::remove_file(file)?;
        }
        self.session = session["sessionId"]
            .as_str()
            .context("Missing ACP sessionId")?
            .to_owned();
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

    async fn configure(&mut self, model: &str, effort: &str) -> Result<()> {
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

    async fn dispatch(&mut self, model: &str, effort: &str) -> Result<Route> {
        if self.session.is_empty() {
            self.configure(model, effort).await?;
        }
        self.notice.clear();
        let marker = self.relay.begin();
        self.rpc(
            "session/prompt",
            json!({"sessionId":self.session,"prompt":[{"type":"text","text":marker}]}),
        )
        .await?;
        self.relay.take(&self.notice)
    }
}

fn token_file(dir: &Path) -> PathBuf {
    dir.join("antigravity-cli/antigravity-oauth-token")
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

struct Idle {
    key: [u8; 32],
    until: Instant,
    worker: Worker,
}
pub struct Pool {
    pub client: Client,
    origin: String,
    binary: PathBuf,
    slots: Semaphore,
    idle: Arc<Mutex<VecDeque<Idle>>>,
}

impl Pool {
    pub fn new(binary: PathBuf, origin: String) -> Result<Self> {
        let binary = if binary.is_relative() && binary.components().count() > 1 {
            binary.canonicalize()?
        } else {
            binary
        };
        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(15))
            .read_timeout(Duration::from_secs(300))
            .build()?;
        let idle = Arc::new(Mutex::new(VecDeque::<Idle>::new()));
        let weak = Arc::downgrade(&idle);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(10)).await;
                let Some(queue) = weak.upgrade() else { break };
                queue.lock().unwrap().retain_mut(|w| {
                    w.until > Instant::now() && matches!(w.worker.process.try_wait(), Ok(None))
                });
            }
        });
        Ok(Self {
            client,
            origin,
            binary,
            slots: Semaphore::new(12),
            idle,
        })
    }

    pub async fn catalog(&self, grant: Option<&Grant>, manifest: &[Value]) -> Result<Vec<Value>> {
        let _slot = self
            .slots
            .try_acquire()
            .context(StatusCode::SERVICE_UNAVAILABLE)?;
        let mut worker = Worker::launch(self, grant).await?;
        let result = timeout(Duration::from_secs(60), worker.catalog(manifest))
            .await
            .context(StatusCode::GATEWAY_TIMEOUT)?;
        if let Some(status) = worker.relay.status() {
            return Err(anyhow::anyhow!("agy account discovery failed").context(status));
        }
        result
    }

    pub async fn route(
        &self,
        grant: Option<&Grant>,
        session: &str,
        model: &str,
        effort: &str,
    ) -> Result<Route> {
        let _slot = self
            .slots
            .try_acquire()
            .context("All agy dispatchers are busy")
            .context(StatusCode::SERVICE_UNAVAILABLE)?;
        let key: [u8; 32] = Sha256::digest(serde_json::to_vec(&(
            grant.map(|g| &g.token),
            session,
            model,
            effort,
        ))?)
        .into();
        // No mutex crosses an await. Overlapping requests cannot steal each
        // other's marker, even when they share an omp session id.
        let cached = {
            let mut q = self.idle.lock().unwrap();
            q.iter()
                .position(|w| w.key == key)
                .and_then(|i| q.remove(i))
        };
        let mut worker = if let Some(mut w) = cached
            && w.until > Instant::now()
            && w.worker.process.try_wait()?.is_none()
        {
            w.worker
        } else {
            Worker::launch(self, grant).await?
        };
        let result = timeout(Duration::from_secs(60), worker.dispatch(model, effort)).await;
        let route = match result {
            Ok(Ok(r)) => r,
            _ if worker.relay.status().is_some() => {
                return Err(anyhow::anyhow!("agy account discovery failed")
                    .context(worker.relay.status().unwrap()));
            }
            Ok(Err(e)) => return Err(e),
            Err(_) => {
                return Err(anyhow::anyhow!("agy negotiation timed out")
                    .context(StatusCode::GATEWAY_TIMEOUT));
            }
        };
        // The lease is over before inference starts. No ACP call ever waits for
        // a user tool, and anonymous side requests don't pin a process.
        if !session.is_empty() && worker.serial < 68 {
            let mut q = self.idle.lock().unwrap();
            if !q.iter().any(|w| w.key == key) {
                if q.len() >= 6 {
                    q.pop_front();
                }
                let ttl = grant.map_or(180_000, |g| (g.expires_at - now_ms()).clamp(0, 180_000));
                q.push_back(Idle {
                    key,
                    worker,
                    until: Instant::now() + Duration::from_millis(ttl as u64),
                });
            }
        }
        Ok(route)
    }
}
