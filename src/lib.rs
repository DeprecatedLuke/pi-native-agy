mod acp;
mod agent;
mod attempts;
mod branch;
mod checkpoint;
mod conversation;
mod generation;
mod mcp;
mod prompt;
mod request;
mod sandbox;
mod stream;
mod tools;
#[cfg(all(debug_assertions, feature = "fixtures"))]
mod upstream;
mod usage;

use anyhow::Result;
use axum::{
    Json,
    body::Bytes,
    http::StatusCode,
    response::{IntoResponse, Response, Sse},
};
use clap::Parser;
pub use mcp::stdio;
use serde_json::{Value, json};
use std::{collections::HashMap, path::PathBuf, sync::Arc};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

const MAX_BODY: usize = 128 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Hash, Parser)]
pub struct Config {
    #[arg(long, default_value = "agy")]
    agy: PathBuf,
    /// Write per-generation counters and request IDs, without prompts or credentials.
    #[arg(long)]
    diag_dir: Option<PathBuf>,
    /// Retain completed scoped conversations for up to one hour by default.
    #[arg(long, default_value_t = acp::DEFAULT_IDLE_TTL_SECS, value_parser = clap::value_parser!(u64).range(0..=86400))]
    idle_ttl_secs: u64,
    /// Idle agy processes kept for later turns. Each can hold several hundred MiB.
    #[arg(long, default_value_t = acp::IDLE_LIMIT as u16, value_parser = clap::value_parser!(u16).range(1..=1024))]
    idle_limit: u16,
    #[command(flatten)]
    state: checkpoint::Options,
    /// Run agy directly, with its own profile and full access to the user's files.
    /// Without this it always runs in Linux bubblewrap and never falls back.
    #[arg(
        long = "unsafe",
        action = clap::ArgAction::Set, num_args = 0..=1, require_equals = true,
        default_missing_value = "true", default_value_t = false,
        value_parser = clap::builder::BoolishValueParser::new()
    )]
    direct: bool,
    /// Test the low-level SSE decoder against a loopback wire fixture.
    #[cfg(all(debug_assertions, feature = "fixtures"))]
    #[arg(long, conflicts_with = "acp_fixture_port")]
    fixture_port: Option<u16>,
    /// Test the complete ACP agent with an isolated, synthetic CLI login.
    #[cfg(all(debug_assertions, feature = "fixtures"))]
    #[arg(long)]
    acp_fixture_port: Option<u16>,
}

pub struct Engine {
    pool: acp::Pool,
    models: Vec<Value>,
}

fn now_ms() -> i64 {
    (time::OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000) as i64
}

fn error(status: StatusCode, msg: &str) -> Response {
    let kind = if status == StatusCode::UNAUTHORIZED {
        "authentication_error"
    } else {
        "invalid_request_error"
    };
    (status, Json(json!({"error":{"type":kind,"message":msg}}))).into_response()
}

impl Engine {
    pub fn new(config: Config, helper: PathBuf, env: HashMap<String, String>) -> Result<Arc<Self>> {
        Ok(Arc::new(Self {
            pool: acp::Pool::new(config, helper, env)?,
            models: serde_json::from_str(include_str!("../models.json"))?,
        }))
    }

    pub fn has_warm_workers(&self) -> bool {
        self.pool.has_warm_workers()
    }

    pub async fn models(&self) -> Response {
        match self.pool.catalog(&self.models).await {
            Ok(rows) => Json(json!({"models":rows})).into_response(),
            Err(err) => error(
                err.downcast_ref::<StatusCode>()
                    .copied()
                    .unwrap_or(StatusCode::BAD_GATEWAY),
                &format!("{err:#}"),
            ),
        }
    }

    pub async fn usage(&self) -> Response {
        match self.pool.usage().await {
            Ok(output) => Json(json!({"output": output})).into_response(),
            Err(err) => error(
                err.downcast_ref::<StatusCode>()
                    .copied()
                    .unwrap_or(StatusCode::BAD_GATEWAY),
                &format!("{err:#}"),
            ),
        }
    }

    pub async fn turn(self: Arc<Self>, body: Bytes) -> Response {
        if body.len() > MAX_BODY {
            return error(StatusCode::PAYLOAD_TOO_LARGE, "Request exceeds 128 MiB");
        }
        let Ok(mut req) = serde_json::from_slice::<Value>(&body) else {
            return error(StatusCode::BAD_REQUEST, "Expected a JSON object");
        };
        drop(body);
        let Some(id) = [&req["modelId"], &req["model"], &req["model"]["id"]]
            .into_iter()
            .filter_map(Value::as_str)
            .find(|id| !id.is_empty())
        else {
            return error(StatusCode::BAD_REQUEST, "Missing modelId");
        };
        let Some(model) = self
            .models
            .iter()
            .find(|m| m["id"] == id.strip_prefix("antigravity-cli/").unwrap_or(id))
            .cloned()
        else {
            return error(StatusCode::NOT_FOUND, "Unknown Antigravity model");
        };
        let options = req["options"].take();
        #[cfg(all(debug_assertions, feature = "fixtures"))]
        let wire_fixture = self.pool.wire_port.is_some();
        #[cfg(not(all(debug_assertions, feature = "fixtures")))]
        let wire_fixture = false;
        let session = options["sessionId"].as_str().unwrap_or_default();
        let affinity = if session.is_empty() {
            options["promptCacheKey"].as_str().unwrap_or_default()
        } else {
            session
        }
        .to_owned();
        let input = match request::build(&req["context"], &options, &model, wire_fixture) {
            Ok(v) => v,
            Err(e) => return error(StatusCode::BAD_REQUEST, &e.to_string()),
        };
        drop(req);
        let (tx, rx) = mpsc::channel(8);
        tokio::spawn(async move {
            // Cooperative cancellation: let stream::run / agent::run detect
            // tx.closed(), send session/cancel, and salvage an uncorrupted worker.
            stream::run(&self.pool, model, input, affinity, &tx).await;
        });
        Sse::new(ReceiverStream::new(rx)).into_response()
    }
}
