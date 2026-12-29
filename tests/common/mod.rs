use std::{
	collections::HashMap,
	ffi::OsString,
	sync::{Arc, Mutex},
	time::Duration,
};

use anyhow::{Context, Result};
use axum::{
	Router,
	body::to_bytes,
	http::{StatusCode, header::CONTENT_TYPE},
	response::Response,
};
use clap::Parser;
use pi_native_agy::{Config, Engine};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::{net::TcpListener, task::JoinHandle, time::timeout};

pub const MODEL: &str = "gemini-4-neon";
const TIMEOUT: Duration = Duration::from_secs(75);

struct Upstream {
	server: JoinHandle<()>,
	_home:  TempDir,
}

impl Drop for Upstream {
	fn drop(&mut self) {
		self.server.abort();
	}
}

pub struct Native<C> {
	engine:    Arc<Engine>,
	pub cloud: Arc<Mutex<C>>,
	_upstream: Option<Upstream>,
}

impl<C: Send + 'static> Native<C> {
	#[allow(dead_code, reason = "only the agent suite runs without a model server")]
	pub fn new(cloud: C, args: Vec<OsString>, env: HashMap<String, String>) -> Result<Self> {
		Self::build(Arc::new(Mutex::new(cloud)), args, env, None)
	}

	fn build(
		cloud: Arc<Mutex<C>>,
		args: Vec<OsString>,
		env: HashMap<String, String>,
		upstream: Option<Upstream>,
	) -> Result<Self> {
		let config = Config::try_parse_from(std::iter::once(OsString::from("test")).chain(args))?;
		let helper = env!("CARGO_BIN_EXE_pi-native-agy-mcp").into();
		Ok(Self { engine: Engine::new(config, helper, env)?, cloud, _upstream: upstream })
	}

	pub async fn with_cloud(
		cloud: C,
		app: Router<Arc<Mutex<C>>>,
		port_option: &str,
		mut args: Vec<OsString>,
	) -> Result<Self> {
		let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await?;
		args.push(format!("{port_option}={}", listener.local_addr()?.port()).into());
		if let Some(agy) = std::env::var_os("PI_NATIVE_AGY_BIN") {
			args.extend(["--agy".into(), agy]);
		}
		let home = tempfile::tempdir()?;
		let path = home.path().to_str().context("invalid fixture HOME")?;
		let env = HashMap::from([
			("HOME".into(), path.to_owned()),
			("TMPDIR".into(), path.to_owned()),
			("PATH".into(), std::env::var("PATH").context("agy requires PATH")?),
		]);
		let cloud = Arc::new(Mutex::new(cloud));
		let app = app.with_state(cloud.clone());
		let upstream = Upstream {
			server: tokio::spawn(async move { axum::serve(listener, app).await.unwrap() }),
			_home:  home,
		};
		Self::build(cloud, args, env, Some(upstream))
	}

	pub async fn models(&self) -> Result<(StatusCode, Value)> {
		json_response(timeout(TIMEOUT, self.engine.models()).await?).await
	}

	#[allow(dead_code, reason = "only the agent suite reads usage")]
	pub async fn usage(&self) -> Result<(StatusCode, Value)> {
		json_response(timeout(TIMEOUT, self.engine.usage()).await?).await
	}

	pub fn send(&self, context: &Value, options: Value) -> Result<Response> {
		let request = json!({"modelId":MODEL,"context":context,"options":options});
		let body = serde_json::to_vec(&request)?.into();
		Ok(self.engine.clone().turn(body))
	}
}

pub async fn json_response(response: Response) -> Result<(StatusCode, Value)> {
	let status = response.status();
	let body = timeout(TIMEOUT, to_bytes(response.into_body(), usize::MAX)).await??;
	Ok((status, serde_json::from_slice(&body)?))
}

pub async fn events(response: Response) -> Result<Vec<Value>> {
	let (parts, body) = response.into_parts();
	let bytes = timeout(TIMEOUT, to_bytes(body, usize::MAX)).await??;
	let body = std::str::from_utf8(&bytes)?;
	assert_eq!(parts.status, StatusCode::OK, "{body}");
	assert_eq!(parts.headers[CONTENT_TYPE], "text/event-stream");
	let mut frames = body
		.split_terminator("\n\n")
		.filter(|f| !f.starts_with(':'))
		.map(|frame| {
			frame
				.strip_prefix("data:")
				.map(str::trim_start)
				.context("expected SSE data")
		})
		.collect::<Result<Vec<_>>>()?;
	assert_eq!(frames.pop(), Some("[DONE]"), "{body}");
	Ok(frames
		.into_iter()
		.map(serde_json::from_str)
		.collect::<serde_json::Result<_>>()?)
}
