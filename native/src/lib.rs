//! The addon shares the pi-native response encoder with the standalone CLI.
//! No HTTP server, global request registry, or callback into JS from Rust threads.
use clap::Parser;
use napi::{Error, Result, bindgen_prelude::Buffer};
use napi_derive::napi;
use pi_native_agy::{Config, Engine, Host};
use std::{collections::HashMap, sync::Arc};
use tokio::{
    runtime::{Builder, Handle},
    sync::{Mutex, mpsc, oneshot},
    task::AbortHandle,
};
use tokio_stream::StreamExt;

#[napi_derive::module_init]
fn init() {
    // Match the CLI instead of allocating one extra omp thread per logical CPU.
    let runtime = Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("pi-native-agy")
        .enable_all()
        .build()
        .expect("Cannot start the agy runtime");
    napi::bindgen_prelude::create_custom_tokio_runtime(runtime);
}

#[napi]
pub struct NativeEngine {
    engine: Option<Arc<Engine>>,
    runtime: Handle,
}

#[napi]
pub async fn create_engine(
    helper: String,
    args: Vec<String>,
    env: HashMap<String, String>,
) -> Result<NativeEngine> {
    let config = Config::try_parse_from(std::iter::once("pi-native-agy".to_owned()).chain(args))
        .map_err(|e| Error::from_reason(e.to_string()))?;
    let host = Host::Plugin {
        helper: helper.into(),
        env,
    };
    let engine = Engine::new(config, host).map_err(|e| Error::from_reason(format!("{e:#}")))?;
    Ok(NativeEngine {
        engine: Some(engine),
        runtime: Handle::current(),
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
        self.engine.take();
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
        // Aborting drops the body even when JS isn't polling it. The shared
        // engine then drops, rather than caches, an in-flight ACP worker.
        self.task.abort();
    }
}

impl Drop for NativeRequest {
    fn drop(&mut self) {
        self.cancel();
    }
}
