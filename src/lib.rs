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

#[derive(Debug, PartialEq, Eq, Parser)]
pub struct Config {
    #[arg(long, default_value = "agy")]
    agy: PathBuf,
    /// Write per-generation counters and request IDs, without prompts or credentials.
    #[arg(long)]
    diag_dir: Option<PathBuf>,
    /// Retain completed scoped conversations for up to one hour by default.
    #[arg(long, default_value_t = 3600, value_parser = clap::value_parser!(u64).range(0..=86400))]
    idle_ttl_secs: u64,
    #[command(flatten)]
    state: checkpoint::Options,
    /// Bubblewrap isolation is mandatory on Linux and cannot be disabled.
    #[arg(
        long,
        visible_alias = "bwrap",
        action = clap::ArgAction::Set,
        num_args = 0..=1,
        require_equals = true,
        default_missing_value = "true",
        default_value_t = true,
        value_parser = parse_mandatory_sandbox
    )]
    sandbox: bool,
    /// Test the low-level SSE decoder against a loopback wire fixture.
    #[cfg(all(debug_assertions, feature = "fixtures"))]
    #[arg(long, conflicts_with = "acp_fixture_port")]
    fixture_port: Option<u16>,
    /// Test the complete ACP agent with an isolated, synthetic CLI login.
    #[cfg(all(debug_assertions, feature = "fixtures"))]
    #[arg(long)]
    acp_fixture_port: Option<u16>,
}

fn parse_mandatory_sandbox(value: &str) -> std::result::Result<bool, String> {
    match value.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "t" | "yes" | "y" | "on" => Ok(true),
        _ => Err(
            "sandboxing is mandatory and cannot be disabled (PI_NATIVE_AGY_SANDBOX=0 is not supported)"
                .to_owned(),
        ),
    }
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
            // Cancelling the native request drops its body and checked-out worker.
            tokio::select! {
                _ = tx.closed() => (),
                _ = stream::run(&self.pool, model, input, affinity, &tx) => (),
            }
        });
        Sse::new(ReceiverStream::new(rx)).into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_rejects_disabling_sandbox_and_accepts_truthy_forms() {
        let default = Config::try_parse_from(["pi-native-agy"]).unwrap();
        for flag in [
            "--sandbox",
            "--bwrap",
            "--sandbox=1",
            "--sandbox=true",
            "--bwrap=yes",
        ] {
            let parsed = Config::try_parse_from(["pi-native-agy", flag]).unwrap();
            assert_eq!(parsed, default, "flag {flag} should match default");
        }
        for flag in [
            "--sandbox=0",
            "--sandbox=false",
            "--bwrap=0",
            "--sandbox=no",
            "--sandbox=off",
        ] {
            let err = Config::try_parse_from(["pi-native-agy", flag])
                .unwrap_err()
                .to_string();
            assert!(
                err.contains("sandboxing is mandatory"),
                "expected mandatory sandbox error for {flag}, got: {err}"
            );
        }
    }
}
