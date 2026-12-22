mod acp;
mod relay;
mod request;
mod stream;
mod upstream;
mod usage;

use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, State},
    http::{HeaderMap, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response, Sse, sse::KeepAlive},
    routing::{get, post},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use clap::Parser;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    io::{self, Read, Write},
    os::unix::fs::PermissionsExt,
    path::PathBuf,
    sync::Arc,
    time::Duration,
};
use tokio::{
    net::{TcpListener, UnixListener},
    process::Command,
    signal::unix::{SignalKind, signal},
    sync::mpsc,
};
use tokio_stream::wrappers::ReceiverStream;

#[derive(Parser)]
#[command(version, about = "Serve the Antigravity CLI over pi-native HTTP")]
struct Args {
    /// Private socket for the omp extension. Stop on stdin EOF.
    #[arg(long,conflicts_with_all=["port","grant_helper"])]
    child: bool,
    /// Listen on 127.0.0.1 (default 8791). Requires PI_NATIVE_AGY_TOKEN.
    #[arg(long)]
    port: Option<u16>,
    /// Executable returning {token, expiresAt} on stdout. Otherwise use agy's own login.
    #[arg(long)]
    grant_helper: Option<PathBuf>,
    #[arg(long, env = "PI_NATIVE_AGY_BIN", default_value = "agy")]
    agy: PathBuf,
    /// Offline development: use a loopback Cloud Code fixture with a synthetic grant.
    #[cfg(debug_assertions)]
    #[arg(long,conflicts_with_all=["child","grant_helper"])]
    fixture_port: Option<u16>,
}

struct App {
    pool: acp::Pool,
    models: Vec<Value>,
    token: Option<String>,
    helper: Option<PathBuf>,
    offline: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Grant {
    token: String,
    expires_at: i64,
}

fn now_ms() -> i64 {
    (time::OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000) as i64
}

impl App {
    async fn grant(&self, headers: &HeaderMap, session: &str) -> Result<Option<Grant>> {
        let bytes = if self.offline {
            return Ok(Some(Grant {
                token: "loopback-fixture".into(),
                expires_at: now_ms() + 3_600_000,
            }));
        } else if self.token.is_none() {
            STANDARD.decode(headers.get("x-agy-grant").context("Missing access grant")?)?
        } else if let Some(helper) = &self.helper {
            let output = tokio::time::timeout(
                Duration::from_secs(30),
                Command::new(helper)
                    .env_remove("PI_NATIVE_AGY_TOKEN")
                    .env("PI_NATIVE_AGY_SESSION", session)
                    .kill_on_drop(true)
                    .output(),
            )
            .await??;
            ensure!(output.status.success(), "Credential helper failed");
            output.stdout
        } else {
            return Ok(None);
        };
        let grant: Grant = serde_json::from_slice(&bytes)?;
        ensure!(
            !grant.token.is_empty() && grant.expires_at > now_ms(),
            "Expired access grant"
        );
        Ok(Some(grant))
    }
}

fn error(status: StatusCode, msg: &str) -> Response {
    let kind = if status == StatusCode::UNAUTHORIZED {
        "authentication_error"
    } else {
        "invalid_request_error"
    };
    (status, Json(json!({"error":{"type":kind,"message":msg}}))).into_response()
}

async fn authorize(
    State(app): State<Arc<App>>,
    req: axum::extract::Request,
    next: Next,
) -> Response {
    if let Some(token) = &app.token
        && req
            .headers()
            .get(header::AUTHORIZATION)
            .and_then(|h| h.to_str().ok())
            .and_then(|s| s.strip_prefix("Bearer "))
            != Some(token.as_str())
    {
        return error(StatusCode::UNAUTHORIZED, "Invalid pi-native-agy token");
    }
    let mut response = next.run(req).await;
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    response
}

async fn models(State(app): State<Arc<App>>, headers: HeaderMap) -> Response {
    let Ok(grant) = app.grant(&headers, "").await else {
        return error(StatusCode::UNAUTHORIZED, "Missing or expired agy login");
    };
    match app.pool.catalog(grant.as_ref(), &app.models).await {
        Ok(rows) => Json(json!({"models":rows})).into_response(),
        Err(err) => error(
            err.downcast_ref::<StatusCode>()
                .copied()
                .unwrap_or(StatusCode::BAD_GATEWAY),
            &format!("{err:#}"),
        ),
    }
}

async fn turn(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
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
    let Some(model) = app
        .models
        .iter()
        .find(|m| m["id"] == id.strip_prefix("antigravity-cli/").unwrap_or(id))
        .cloned()
    else {
        return error(StatusCode::NOT_FOUND, "Unknown Antigravity model");
    };
    let options = req["options"].take();
    let session = options["sessionId"].as_str().unwrap_or_default();
    let affinity = if session.is_empty() {
        options["promptCacheKey"].as_str().unwrap_or_default()
    } else {
        session
    }
    .to_owned();
    let input = match request::build(&req["context"], &options, &model) {
        Ok(v) => v,
        Err(e) => return error(StatusCode::BAD_REQUEST, &e.to_string()),
    };
    let streaming = req["stream"] != false;
    drop(req);
    let Ok(grant) = app.grant(&headers, session).await else {
        return error(
            StatusCode::UNAUTHORIZED,
            "Missing or expired agy login; use /login antigravity-cli",
        );
    };
    if !streaming {
        let message = stream::run(&app.pool, grant, model, input, affinity, None).await;
        return Json(json!({"message":message})).into_response();
    }
    let (tx, rx) = mpsc::channel(8);
    tokio::spawn(async move {
        // Dropping the HTTP body drops the request future, including the
        // upstream socket or a checked-out worker still negotiating a turn.
        tokio::select! {
            _=tx.closed()=>(),
            _=stream::run(&app.pool,grant,model,input,affinity,Some(&tx))=>(),
        }
    });
    Sse::new(ReceiverStream::new(rx))
        .keep_alive(
            KeepAlive::new()
                .interval(Duration::from_secs(15))
                .text("keepalive"),
        )
        .into_response()
}

async fn shutdown(child: bool) {
    let (tx, rx) = tokio::sync::oneshot::channel();
    if child {
        std::thread::spawn(move || {
            let _ = io::copy(&mut io::stdin().lock().take(u64::MAX), &mut io::sink());
            let _ = tx.send(());
        });
    }
    let mut term = signal(SignalKind::terminate()).expect("register SIGTERM");
    tokio::select! {_=tokio::signal::ctrl_c()=>(),_=term.recv()=>(),_=rx,if child=>()}
}

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<()> {
    let args = Args::parse();
    let token = if args.child {
        None
    } else {
        let token = std::env::var("PI_NATIVE_AGY_TOKEN")
            .context("Set PI_NATIVE_AGY_TOKEN to start the TCP gateway")?;
        ensure!(!token.trim().is_empty(), "Empty PI_NATIVE_AGY_TOKEN");
        Some(token.trim().to_owned())
    };
    #[cfg(debug_assertions)]
    let fixture = args.fixture_port;
    #[cfg(not(debug_assertions))]
    let fixture: Option<u16> = None;
    let origin = fixture
        .map(|port| format!("http://127.0.0.1:{port}"))
        .unwrap_or_else(|| "https://daily-cloudcode-pa.googleapis.com".into());
    let state = Arc::new(App {
        pool: acp::Pool::new(args.agy, origin)?,
        models: serde_json::from_str(include_str!("../models.json"))?,
        token,
        helper: args.grant_helper,
        offline: fixture.is_some(),
    });
    let app = Router::new()
        .route("/v1/pi/models", get(models))
        .route("/v1/pi/stream", post(turn))
        .layer(DefaultBodyLimit::max(128 * 1024 * 1024))
        .layer(middleware::from_fn_with_state(state.clone(), authorize))
        .with_state(state);
    if args.child {
        // Child mode has no bearer: the socket directory is its trust boundary.
        let dir = tempfile::Builder::new()
            .prefix("pna-")
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir()?;
        let path = dir.path().join("proxy.sock");
        let listener = UnixListener::bind(&path)?;
        println!("{}", path.display());
        io::stdout().flush()?;
        tokio::select! {res=axum::serve(listener,app)=>res?,_=shutdown(true)=>()}
    } else {
        let listener =
            TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, args.port.unwrap_or(8791))).await?;
        println!(
            "pi-native-agy listening on http://{}",
            listener.local_addr()?
        );
        tokio::select! {res=axum::serve(listener,app)=>res?,_=shutdown(false)=>()}
    }
    Ok(())
}
