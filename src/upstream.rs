//! Low-level wire regression harness. This module is not compiled in release
//! builds. It can only address a loopback fixture and has no credentials.
use crate::acp::{Pool, SessionClass, Worker};
use anyhow::{Context, Result, ensure};
use axum::body::Bytes;
use reqwest::{Client, StatusCode, header::HeaderMap};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::time::{Duration, SystemTime};

pub struct Route {
    url: String,
    pub envelope: Value,
}

pub async fn fixture(
    pool: &Pool,
    port: u16,
    session: &str,
    model: &str,
    mut body: Value,
    effort: &str,
    explicit_effort: bool,
) -> Result<(Client, Route)> {
    let key = Sha256::digest(serde_json::to_vec(&(session, model, effort))?).into();
    let worker = match pool.take(key, |_| true) {
        Some(w) => w,
        None => {
            let mut w = Worker::launch(pool, None, String::new())?;
            tokio::time::timeout(
                Duration::from_secs(60),
                w.configure(model, effort, explicit_effort),
            )
            .await??;
            w
        }
    };
    body["labels"] = serde_json::json!({"cascade_id":worker.session});
    if !session.is_empty() {
        pool.put(key, key, worker, SessionClass::Primary);
    }
    let client = Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .read_timeout(Duration::from_secs(300))
        .build()?;
    let route = Route {
        url: format!("http://127.0.0.1:{port}/v1internal:streamGenerateContent?alt=sse"),
        envelope: serde_json::json!({"model":model,"request":body}),
    };
    Ok((client, route))
}

fn millis(value: &str, scale: f64) -> Option<u64> {
    let n = value.trim().parse::<f64>().ok()? * scale;
    (n.is_finite() && n >= 0.0 && n < u64::MAX as f64).then(|| n.ceil() as u64)
}

fn retry_delay(headers: &HeaderMap) -> Option<u64> {
    let value = |key: &str| headers.get(key)?.to_str().ok();
    let after = value("retry-after").and_then(|v| {
        millis(v, 1000.0).or_else(|| {
            let date = httpdate::parse_http_date(v).ok()?;
            Some(
                date.duration_since(SystemTime::now())
                    .unwrap_or_default()
                    .as_millis() as u64,
            )
        })
    });
    let ms = value("retry-after-ms").and_then(|v| millis(v, 1.0));
    [after, ms].into_iter().flatten().max()
}

pub fn error(status: StatusCode, data: &Value, delay: Option<u64>) -> anyhow::Error {
    let code = data["status"].as_str().unwrap_or("HTTP");
    let msg = data["message"]
        .as_str()
        .or_else(|| status.canonical_reason())
        .unwrap_or("Upstream error");
    let detail = data["details"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|d| millis(d["retryDelay"].as_str()?.strip_suffix('s')?, 1000.0))
        .max();
    let mut text = if msg.len() > 16 * 1024 {
        let first = msg.floor_char_boundary(8192);
        let last = msg.ceil_char_boundary(msg.len() - 8192);
        format!(
            "{} [truncated {} bytes] {}",
            &msg[..first],
            last - first,
            &msg[last..]
        )
    } else {
        msg.to_owned()
    };
    if let Some(ms) = delay.max(detail) {
        text.push_str(&format!(" retry-after-ms={ms}"));
    }
    anyhow::anyhow!("agy {code}: {text}").context(status)
}

pub async fn post(client: &Client, route: &Route, can_retry: bool) -> Result<reqwest::Response> {
    let body = Bytes::from(serde_json::to_vec(&route.envelope)?);
    let mut retry = can_retry;
    loop {
        let res = client.post(&route.url).body(body.clone()).send().await?;
        let status = res.status();
        if status.is_success() {
            ensure!(
                res.headers()
                    .get("content-type")
                    .and_then(|h| h.to_str().ok())
                    .is_some_and(|s| s.starts_with("text/event-stream")),
                "Expected agy SSE response"
            );
            return Ok(res);
        }
        let delay = retry_delay(res.headers());
        let mut bytes = Vec::new();
        let mut response = res;
        while let Some(chunk) = response.chunk().await.context(status)? {
            if bytes.len() + chunk.len() > 1024 * 1024 {
                return Err(
                    anyhow::anyhow!("agy error body exceeds 1 MiB (truncated)").context(status)
                );
            }
            bytes.extend_from_slice(&chunk);
        }
        let parsed: Value = serde_json::from_slice(&bytes).unwrap_or_default();
        let e = parsed.get("error").unwrap_or(&parsed);
        if retry && status == StatusCode::NOT_FOUND && e["status"] == "NOT_FOUND" && delay.is_none()
        {
            retry = false;
            tokio::time::sleep(Duration::from_millis(350)).await;
            continue;
        }
        if e["message"].is_null() && !bytes.is_empty() {
            let body = String::from_utf8_lossy(&bytes);
            return Err(error(status, &serde_json::json!({"message":body}), delay));
        }
        return Err(error(status, e, delay));
    }
}
