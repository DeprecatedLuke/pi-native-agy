mod acp;
mod agent;
mod attempts;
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

use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, State},
    http::{StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response, Sse, sse::KeepAlive},
    routing::{get, post},
};
use clap::Parser;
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
    signal::unix::{SignalKind, signal},
    sync::mpsc,
};
use tokio_stream::wrappers::ReceiverStream;

#[derive(Parser)]
#[command(version, about = "Serve the Antigravity CLI over pi-native HTTP")]
struct Args {
    /// Private socket for the omp extension. Stop on stdin EOF.
    #[arg(long, conflicts_with = "port")]
    child: bool,
    /// Listen on 127.0.0.1 (default 8791). Requires PI_NATIVE_AGY_TOKEN.
    #[arg(long)]
    port: Option<u16>,
    /// Internal stdio transport for the CLI's per-session MCP server.
    #[arg(long, hide = true)]
    mcp: Option<PathBuf>,
    #[arg(long, env = "PI_NATIVE_AGY_BIN", default_value = "agy")]
    agy: PathBuf,
    /// Write per-generation counters and request IDs, without prompts or credentials.
    #[arg(long, env = "PI_NATIVE_AGY_DIAG_DIR")]
    diag_dir: Option<PathBuf>,
    #[command(flatten)]
    state: checkpoint::Options,
    /// Isolate agy with Linux bubblewrap. Never fall back to an unrestricted process.
    #[arg(
        long, visible_alias = "bwrap", env = "PI_NATIVE_AGY_SANDBOX",
        action = clap::ArgAction::Set, num_args = 0..=1, require_equals = true,
        default_missing_value = "true", default_value_t = false,
        value_parser = clap::builder::BoolishValueParser::new()
    )]
    sandbox: bool,
    /// Test the low-level SSE decoder against a loopback wire fixture.
    #[cfg(all(debug_assertions, feature = "fixtures"))]
    #[arg(long, conflicts_with_all=["child","acp_fixture_port"])]
    fixture_port: Option<u16>,
    /// Test the complete ACP agent with an isolated, synthetic CLI login.
    #[cfg(all(debug_assertions, feature = "fixtures"))]
    #[arg(long, conflicts_with = "child")]
    acp_fixture_port: Option<u16>,
}

struct App {
    pool: acp::Pool,
    models: Vec<Value>,
    token: Option<String>,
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

async fn models(State(app): State<Arc<App>>) -> Response {
    match app.pool.catalog(&app.models).await {
        Ok(rows) => Json(json!({"models":rows})).into_response(),
        Err(err) => error(
            err.downcast_ref::<StatusCode>()
                .copied()
                .unwrap_or(StatusCode::BAD_GATEWAY),
            &format!("{err:#}"),
        ),
    }
}

async fn turn(State(app): State<Arc<App>>, body: axum::body::Bytes) -> Response {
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
    #[cfg(all(debug_assertions, feature = "fixtures"))]
    let wire_fixture = app.pool.wire_port.is_some();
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
    let streaming = req["stream"] != false;
    drop(req);
    if !streaming {
        let message = stream::run(&app.pool, model, input, affinity, None).await;
        return Json(json!({"message":message})).into_response();
    }
    let (tx, rx) = mpsc::channel(8);
    tokio::spawn(async move {
        // Dropping the HTTP body drops the request future, including the
        // upstream socket or a checked-out worker still negotiating a turn.
        tokio::select! {
            _=tx.closed()=>(),
            _=stream::run(&app.pool,model,input,affinity,Some(&tx))=>(),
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
    if let Some(path) = args.mcp {
        return mcp::stdio(&path);
    }
    let token = if args.child {
        None
    } else {
        let token = std::env::var("PI_NATIVE_AGY_TOKEN")
            .context("Set PI_NATIVE_AGY_TOKEN to start the TCP gateway")?;
        ensure!(!token.trim().is_empty(), "Empty PI_NATIVE_AGY_TOKEN");
        Some(token.trim().to_owned())
    };
    let state = Arc::new(App {
        pool: acp::Pool::new(
            args.agy,
            args.sandbox,
            args.diag_dir,
            args.state,
            #[cfg(all(debug_assertions, feature = "fixtures"))]
            args.fixture_port,
            #[cfg(all(debug_assertions, feature = "fixtures"))]
            args.acp_fixture_port,
        )?,
        models: serde_json::from_str(include_str!("../models.json"))?,
        token,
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
