//! Stream pi-native responses into Bun without callbacks from Rust threads.
use clap::Parser;
use napi::{Error, Result, bindgen_prelude::Buffer};
use napi_derive::napi;
use pi_native_agy::{Config, Engine};
use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Arc, LazyLock, Once, PoisonError, Weak},
    time::{Duration, Instant},
};
use tokio::{
    runtime::{Builder, Handle, Runtime},
    sync::{Mutex, mpsc, oneshot},
    task::AbortHandle,
};
use tokio_stream::StreamExt;

#[napi_derive::module_init]
fn init() {
    static INIT: Once = Once::new();
    INIT.call_once(|| {
        // Keep napi's own per-env promise bridge runtime minimal.
        let runtime = Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("pi-native-agy-napi")
            .enable_all()
            .build()
            .expect("Cannot start the agy napi runtime");
        napi::bindgen_prelude::create_custom_tokio_runtime(runtime);
        #[cfg(unix)]
        {
            unsafe extern "C" {
                fn atexit(cb: extern "C" fn()) -> std::ffi::c_int;
            }
            unsafe {
                atexit(shutdown_all_engines);
            }
        }
    });
}

// Dedicated process-wide runtime for pooled Engine/ACP/MCP I/O. napi-rs shuts
// down its own Tokio runtime whenever the active N-API environment count drops
// to zero (e.g. a transient Bun subagent Worker exits while the main thread
// never loaded this addon); owning this runtime keeps pooled ACP workers alive.
static ENGINE_RUNTIME: LazyLock<Runtime> = LazyLock::new(|| {
    Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("pi-native-agy")
        .enable_all()
        .build()
        .expect("Cannot start the agy engine runtime")
});

const RETENTION_GRACE: Duration = Duration::from_secs(60);
const REAPER_INTERVAL: Duration = Duration::from_secs(30);

type EngineKey = (PathBuf, Config, Vec<(String, String)>);

struct EngineEntry {
    weak: Weak<Engine>,
    /// Retain the shared Engine across transient Bun worker thread exits so
    /// warm pooled ACP workers survive even when no NativeEngine wrapper is
    /// currently held (e.g. main thread uses a non-agy model while subagent
    /// workers come and go).
    retained: Option<Arc<Engine>>,
    last_used: Instant,
}

static ENGINES: LazyLock<std::sync::Mutex<HashMap<EngineKey, EngineEntry>>> =
    LazyLock::new(Default::default);

fn parse_boolish(value: &str) -> Option<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "t" | "yes" | "y" | "on" => Some(true),
        "0" | "false" | "f" | "no" | "n" | "off" => Some(false),
        _ => None,
    }
}

fn normalize_env_for_key(env: &HashMap<String, String>) -> Vec<(String, String)> {
    let mut pairs = Vec::with_capacity(env.len());
    for (key, value) in env {
        match key.as_str() {
            "PI_NATIVE_AGY_SANDBOX" => match parse_boolish(value) {
                // Sandbox is disabled by default when unset.
                Some(false) => continue,
                Some(true) => pairs.push((key.clone(), "1".to_owned())),
                None => pairs.push((key.clone(), value.trim().to_owned())),
            },
            "PI_NATIVE_AGY_DEBUG" => match parse_boolish(value) {
                // Debug is disabled by default when unset.
                Some(false) => continue,
                Some(true) => pairs.push((key.clone(), "1".to_owned())),
                None => pairs.push((key.clone(), value.trim().to_owned())),
            },
            _ => pairs.push((key.clone(), value.clone())),
        }
    }
    pairs.sort_unstable();
    pairs
}

fn build_engine_key(
    helper: &str,
    args: &[String],
    env: &HashMap<String, String>,
) -> Result<(Config, EngineKey)> {
    let config = Config::try_parse_from(
        std::iter::once("pi-native-agy".to_owned()).chain(args.iter().cloned()),
    )
    .map_err(|e| Error::from_reason(e.to_string()))?;
    let helper_path = PathBuf::from(helper);
    let canonical_helper = helper_path.canonicalize().unwrap_or(helper_path);
    let key = (canonical_helper, config.clone(), normalize_env_for_key(env));
    Ok((config, key))
}

fn reap_idle_engines(grace: Duration) {
    let expired: Vec<Arc<Engine>> = {
        let mut guard = ENGINES.lock().unwrap_or_else(PoisonError::into_inner);
        let mut dropped = Vec::new();
        guard.retain(|_, entry| {
            if let Some(arc) = &entry.retained
                && Arc::strong_count(arc) == 1
                && !arc.has_warm_workers()
                && entry.last_used.elapsed() >= grace
            {
                dropped.push(entry.retained.take().unwrap());
            }
            entry.weak.strong_count() > 0
        });
        dropped
    };
    drop(expired);
}

fn ensure_reaper(handle: &Handle) {
    static REAPER: Once = Once::new();
    REAPER.call_once(|| {
        handle.spawn(async {
            loop {
                tokio::time::sleep(REAPER_INTERVAL).await;
                reap_idle_engines(RETENTION_GRACE);
            }
        });
    });
}

extern "C" fn shutdown_all_engines() {
    let retained: Vec<Arc<Engine>> = {
        let mut guard = ENGINES.lock().unwrap_or_else(PoisonError::into_inner);
        let mut dropped = Vec::new();
        guard.retain(|_, entry| {
            if let Some(arc) = entry.retained.take() {
                dropped.push(arc);
            }
            entry.weak.strong_count() > 0
        });
        dropped
    };
    drop(retained);
}

#[napi]
pub fn shutdown_engines() {
    shutdown_all_engines();
}

#[napi]
pub struct NativeEngine {
    key: Option<EngineKey>,
    engine: Option<Arc<Engine>>,
    runtime: Handle,
}

impl NativeEngine {
    fn release_handle(&mut self) {
        let dropped = self.engine.take();
        if let Some(key) = self.key.take() {
            let mut guard = ENGINES.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(entry) = guard.get_mut(&key) {
                entry.last_used = Instant::now();
            }
        }
        drop(dropped);
    }
}

impl Drop for NativeEngine {
    fn drop(&mut self) {
        self.release_handle();
    }
}

#[napi]
pub async fn create_engine(
    helper: String,
    args: Vec<String>,
    env: HashMap<String, String>,
) -> Result<NativeEngine> {
    let runtime = ENGINE_RUNTIME.handle().clone();
    ensure_reaper(&runtime);
    let (config, key) = build_engine_key(&helper, &args, &env)?;

    {
        let mut guard = ENGINES.lock().unwrap_or_else(PoisonError::into_inner);
        guard.retain(|_, entry| entry.weak.strong_count() > 0);
        if let Some(entry) = guard.get_mut(&key)
            && let Some(engine) = entry.weak.upgrade()
        {
            entry.retained = Some(Arc::clone(&engine));
            entry.last_used = Instant::now();
            return Ok(NativeEngine {
                key: Some(key),
                engine: Some(engine),
                runtime,
            });
        }
    }

    let created = {
        let _enter = runtime.enter();
        Engine::new(config, helper.into(), env).map_err(|e| Error::from_reason(format!("{e:#}")))?
    };

    let engine = {
        let mut guard = ENGINES.lock().unwrap_or_else(PoisonError::into_inner);
        guard.retain(|_, entry| entry.weak.strong_count() > 0);
        if let Some(entry) = guard.get_mut(&key)
            && let Some(existing) = entry.weak.upgrade()
        {
            entry.retained = Some(Arc::clone(&existing));
            entry.last_used = Instant::now();
            existing
        } else {
            guard.insert(
                key.clone(),
                EngineEntry {
                    weak: Arc::downgrade(&created),
                    retained: Some(Arc::clone(&created)),
                    last_used: Instant::now(),
                },
            );
            created
        }
    };
    Ok(NativeEngine {
        key: Some(key),
        engine: Some(engine),
        runtime,
    })
}

#[napi]
impl NativeEngine {
    #[napi]
    pub fn request(&self, method: String, body: String) -> Result<NativeRequest> {
        let engine = self
            .engine
            .clone()
            .ok_or_else(|| Error::from_reason("agy engine closed"))?;
        let (head, status) = oneshot::channel();
        let (tx, rx) = mpsc::channel(1);
        let task = self.runtime.spawn(async move {
            let response = match method.as_str() {
                "models" => engine.models().await,
                "stream" => engine.turn(body.into()).await,
                "usage" => engine.usage().await,
                _ => return,
            };
            if head.send(response.status().as_u16()).is_err() {
                return;
            }
            let mut stream = response.into_body().into_data_stream();
            while let Some(chunk) = stream.next().await {
                let bytes = chunk.map(|b| b.to_vec()).map_err(|e| e.to_string());
                if tx.send(bytes).await.is_err() {
                    break;
                }
            }
        });
        Ok(NativeRequest {
            status: Mutex::new(Some(status)),
            rx: Mutex::new(rx),
            task: task.abort_handle(),
        })
    }

    #[napi]
    pub fn close(&mut self) {
        self.release_handle();
    }
}

type Chunk = std::result::Result<Vec<u8>, String>;

#[napi]
pub struct NativeRequest {
    status: Mutex<Option<oneshot::Receiver<u16>>>,
    rx: Mutex<mpsc::Receiver<Chunk>>,
    task: AbortHandle,
}

#[napi]
impl NativeRequest {
    #[napi]
    pub async fn status(&self) -> Result<u32> {
        let rx = self
            .status
            .lock()
            .await
            .take()
            .ok_or_else(|| Error::from_reason("Status already read"))?;
        rx.await
            .map(u32::from)
            .map_err(|_| Error::from_reason("agy request cancelled before headers"))
    }

    #[napi]
    pub async fn read(&self) -> Result<Option<Buffer>> {
        self.rx
            .lock()
            .await
            .recv()
            .await
            .transpose()
            .map(|b| b.map(Buffer::from))
            .map_err(Error::from_reason)
    }

    #[napi]
    pub fn cancel(&self) {
        // Aborting drops the response body immediately even when JS isn't polling it,
        // closing the SSE channel so Engine::turn cooperatively sends session/cancel
        // and salvages an uncorrupted ACP worker back to the shared pool.
        self.task.abort();
    }
}

impl Drop for NativeRequest {
    fn drop(&mut self) {
        self.cancel();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn equivalent_boolean_flags_and_env_produce_identical_engine_key() {
        let base_env = HashMap::from([
            ("PATH".to_owned(), "/usr/bin".to_owned()),
            ("HOME".to_owned(), "/accounts/a@example.com".to_owned()),
        ]);

        let (_, unset) = build_engine_key("/bin/sh", &[], &base_env).unwrap();
        for falsy in ["0", "false", "FALSE", "no", "off", "f", "n"] {
            let args = vec![format!("--sandbox={falsy}")];
            let (_, key) = build_engine_key("/bin/sh", &args, &base_env).unwrap();
            assert_eq!(key, unset, "falsy --sandbox={falsy} should match default");
        }

        let (_, enabled) =
            build_engine_key("/bin/sh", &["--sandbox=1".to_owned()], &base_env).unwrap();
        assert_ne!(enabled, unset);
        for truthy in ["1", "true", "TRUE", "yes", "on", "t", "y"] {
            let args = vec![format!("--sandbox={truthy}")];
            let (_, key) = build_engine_key("/bin/sh", &args, &base_env).unwrap();
            assert_eq!(
                key, enabled,
                "truthy --sandbox={truthy} should match --sandbox=1"
            );
        }

        let mut env_sandbox_false = base_env.clone();
        env_sandbox_false.insert("PI_NATIVE_AGY_SANDBOX".to_owned(), " false ".to_owned());
        let (_, key_sandbox_false) = build_engine_key("/bin/sh", &[], &env_sandbox_false).unwrap();
        assert_eq!(key_sandbox_false, unset);

        let mut env_sandbox_one = base_env.clone();
        env_sandbox_one.insert("PI_NATIVE_AGY_SANDBOX".to_owned(), "1".to_owned());
        let mut env_sandbox_yes = base_env.clone();
        env_sandbox_yes.insert("PI_NATIVE_AGY_SANDBOX".to_owned(), " YES ".to_owned());
        assert_eq!(
            build_engine_key("/bin/sh", &[], &env_sandbox_one)
                .unwrap()
                .1,
            build_engine_key("/bin/sh", &[], &env_sandbox_yes)
                .unwrap()
                .1
        );
        assert_ne!(
            build_engine_key("/bin/sh", &[], &env_sandbox_one)
                .unwrap()
                .1,
            unset
        );

        let mut env_debug_off = base_env.clone();
        env_debug_off.insert("PI_NATIVE_AGY_DEBUG".to_owned(), "off".to_owned());
        assert_eq!(
            build_engine_key("/bin/sh", &[], &env_debug_off).unwrap().1,
            unset
        );

        let mut env_debug_1 = base_env.clone();
        env_debug_1.insert("PI_NATIVE_AGY_DEBUG".to_owned(), "1".to_owned());
        let mut env_debug_true = base_env.clone();
        env_debug_true.insert("PI_NATIVE_AGY_DEBUG".to_owned(), "TRUE".to_owned());
        assert_eq!(
            build_engine_key("/bin/sh", &[], &env_debug_1).unwrap().1,
            build_engine_key("/bin/sh", &[], &env_debug_true).unwrap().1
        );
        assert_ne!(
            build_engine_key("/bin/sh", &[], &env_debug_1).unwrap().1,
            unset
        );

        // Distinct account HOME directories remain isolated.
        let mut other_home = base_env;
        other_home.insert("HOME".to_owned(), "/accounts/b@example.com".to_owned());
        assert_ne!(
            build_engine_key("/bin/sh", &[], &other_home).unwrap().1,
            unset
        );
    }
}
