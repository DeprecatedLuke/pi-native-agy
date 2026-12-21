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
                    && self.notice.len() < 2048
                {
                    self.notice.extend(text.chars().take(1024));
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

    async fn configure(&mut self, model: &str, effort: &str) -> Result<()> {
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
        let mut session = self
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
        let models = option(&session, "model").context("agy supplied no model list")?;
        let value = if offers(models, model) {
            model.to_owned()
        } else {
            format!("{model}-{effort}")
        };
        ensure!(
            offers(models, &value),
            "agy does not offer {value} for this login"
        );
        if models["currentValue"] != value {
            session = self
                .rpc(
                    "session/set_config_option",
                    json!({"sessionId":self.session,"configId":"model","value":value}),
                )
                .await?;
        }
        if value == model
            && !effort.is_empty()
            && let Some(levels) = option(&session, "thought_level")
            && levels["currentValue"] != effort
        {
            ensure!(
                offers(levels, effort),
                "agy does not offer {model} at {effort}"
            );
            self.rpc(
                "session/set_config_option",
                json!({"sessionId":self.session,"configId":"thought_level","value":effort}),
            )
            .await?;
        }
        Ok(())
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
fn offers(option: &Value, value: &str) -> bool {
    option["options"]
        .as_array()
        .is_some_and(|a| a.iter().any(|o| o["value"] == value))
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
