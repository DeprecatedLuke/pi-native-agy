use anyhow::{Context, Result, ensure};
use axum::{
    Router,
    body::Bytes,
    extract::State,
    http::{HeaderMap, StatusCode, Uri, header},
    response::{IntoResponse, Response},
};
use reqwest::Client;
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use tokio::{net::TcpListener, task::JoinHandle};
use uuid::Uuid;

pub struct Route {
    pub url: String,
    pub headers: HeaderMap,
    pub envelope: Value,
}

#[derive(Default)]
struct Dispatch {
    marker: Option<String>,
    route: Option<Route>,
    failure: Option<StatusCode>,
}

struct Inner {
    client: Client,
    origin: String,
    prefix: String,
    turn: Mutex<Dispatch>,
}

/// Each process has an independent endpoint. Only the last user entry of an
/// agent request can claim a dispatch: title/checkpoint calls carry the same marker.
pub struct Relay {
    pub endpoint: String,
    inner: Arc<Inner>,
    server: JoinHandle<()>,
}

impl Relay {
    pub async fn start(client: Client, origin: String) -> Result<Self> {
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await?;
        let prefix = format!("/{}/v1internal:", Uuid::new_v4());
        let endpoint = format!(
            "http://{}{}",
            listener.local_addr()?,
            prefix.trim_end_matches("/v1internal:")
        );
        let inner = Arc::new(Inner {
            client,
            origin,
            prefix,
            turn: Mutex::default(),
        });
        let app = Router::new()
            .fallback(axum::routing::post(receive))
            .with_state(inner.clone());
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Ok(Self {
            endpoint,
            inner,
            server,
        })
    }
    pub fn begin(&self) -> String {
        let marker = format!("pi-native-agy:{}", Uuid::new_v4());
        self.inner.turn.lock().unwrap().marker = Some(marker.clone());
        marker
    }
    pub fn take(&self, notice: &str) -> Result<Route> {
        let mut turn = self.inner.turn.lock().unwrap();
        turn.marker = None;
        let route = turn
            .route
            .take()
            .with_context(|| format!("agy did not issue an agent request: {}", notice.trim()))?;
        turn.failure = None;
        Ok(route)
    }
    pub fn status(&self) -> Option<StatusCode> {
        self.inner.turn.lock().unwrap().failure
    }
}
impl Drop for Relay {
    fn drop(&mut self) {
        self.server.abort();
    }
}

async fn receive(
    State(inner): State<Arc<Inner>>,
    uri: Uri,
    mut headers: HeaderMap,
    body: Bytes,
) -> Response {
    let Some(method) = uri.path().strip_prefix(&inner.prefix) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    for key in [
        header::HOST,
        header::CONTENT_LENGTH,
        header::CONNECTION,
        header::TRANSFER_ENCODING,
        header::ACCEPT_ENCODING,
    ] {
        headers.remove(key);
    }
    let mut url = format!("{}/v1internal:{method}", inner.origin);
    if let Some(q) = uri.query() {
        url.push('?');
        url.push_str(q);
    }
    if method == "streamGenerateContent" {
        let Ok(envelope) = serde_json::from_slice::<Value>(&body) else {
            return StatusCode::BAD_REQUEST.into_response();
        };
        let mut turn = inner.turn.lock().unwrap();
        if envelope["requestType"] == "agent"
            && turn.route.is_none()
            && let Some(marker) = turn.marker.as_deref()
            && let Some(last) = envelope["request"]["contents"]
                .as_array()
                .and_then(|c| c.last())
            && last["role"] == "user"
            && last.to_string().contains(marker)
        {
            turn.route = Some(Route {
                url,
                headers,
                envelope,
            });
        }
        // Settle ACP locally. No upstream tool call is ever returned to agy.
        let receipt = json!({"response": {"candidates": [{
            "content": {"role": "model", "parts": [{"text": "OK"}]},
            "finishReason": "STOP"
        }]}});
        return (
            [(header::CONTENT_TYPE, "text/event-stream")],
            format!("data: {receipt}\n\n"),
        )
            .into_response();
    }
    if !matches!(
        method,
        "loadCodeAssist"
            | "listExperiments"
            | "fetchAdminControls"
            | "fetchAvailableModels"
            | "retrieveUserQuotaSummary"
            | "fetchUserInfo"
    ) {
        return StatusCode::NOT_FOUND.into_response();
    }
    let response = inner
        .client
        .post(url)
        .headers(headers)
        .body(body)
        .timeout(std::time::Duration::from_secs(30))
        .send()
        .await;
    let status = response
        .as_ref()
        .map(|res| res.status())
        .unwrap_or(StatusCode::BAD_GATEWAY);
    if !status.is_success() && matches!(method, "loadCodeAssist" | "fetchAvailableModels") {
        inner.turn.lock().unwrap().failure = Some(status);
    }
    if let Ok(res) = response
        && let Ok(bytes) = res.bytes().await
    {
        return (status, [(header::CONTENT_TYPE, "application/json")], bytes).into_response();
    }
    StatusCode::BAD_GATEWAY.into_response()
}

impl Route {
    pub fn apply(mut self, mut input: Value) -> Result<Self> {
        let cli = &mut self.envelope["request"];
        ensure!(cli.is_object(), "Incomplete agy envelope");
        input["labels"] = cli["labels"].take();
        if input.get("sessionId").is_none() {
            input["sessionId"] = cli["sessionId"].take();
        }
        if let Some(defaults) = cli["generationConfig"].as_object() {
            let config = input["generationConfig"]
                .as_object_mut()
                .context("Invalid generation options")?;
            for (key, value) in defaults {
                config.entry(key).or_insert_with(|| value.clone());
            }
        }
        *cli = input;
        Ok(self)
    }
}
