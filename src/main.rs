use anyhow::{Context, Result, ensure};
use axum::{
    Router,
    extract::{DefaultBodyLimit, State},
    http::{StatusCode, header},
    middleware::{self, Next},
    response::Response,
    routing::{get, post},
};
use clap::Parser;
use pi_native_agy::{Config, Engine, Host, MAX_BODY, error, stdio};
use std::{
    io::{self, Read, Write},
    os::unix::fs::PermissionsExt,
    path::PathBuf,
    sync::Arc,
};
use tokio::{
    net::{TcpListener, UnixListener},
    signal::unix::{SignalKind, signal},
    sync::mpsc,
};

#[derive(Parser)]
#[command(version, about = "Serve the Antigravity CLI over pi-native HTTP")]
struct Args {
    /// Private socket for older clients. Stop on stdin EOF.
    #[arg(long, conflicts_with = "port")]
    #[cfg_attr(all(debug_assertions, feature = "fixtures"), arg(conflicts_with_all=["fixture_port","acp_fixture_port"]))]
    child: bool,
    /// Listen on 127.0.0.1 (default 8791). Requires PI_NATIVE_AGY_TOKEN.
    #[arg(long)]
    port: Option<u16>,
    #[arg(long, hide = true)]
    mcp: Option<PathBuf>,
    #[command(flatten)]
    config: Config,
}

async fn authorize(
    State(token): State<Option<Arc<str>>>,
    req: axum::extract::Request,
    next: Next,
) -> Response {
    if let Some(token) = token
        && req
            .headers()
            .get(header::AUTHORIZATION)
            .and_then(|h| h.to_str().ok())
            .and_then(|s| s.strip_prefix("Bearer "))
            != Some(token.as_ref())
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

async fn shutdown(child: bool) {
    let (tx, mut rx) = mpsc::channel(1);
    if child {
        std::thread::spawn(move || {
            let _ = io::copy(&mut io::stdin().lock().take(u64::MAX), &mut io::sink());
            let _ = tx.blocking_send(());
        });
    }
    let mut term = signal(SignalKind::terminate()).expect("register SIGTERM");
    tokio::select! {_=tokio::signal::ctrl_c()=>(),_=term.recv()=>(),_=rx.recv(),if child=>()}
}

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<()> {
    let args = Args::parse();
    if let Some(path) = args.mcp {
        return stdio(&path);
    }
    let token: Option<Arc<str>> = if args.child {
        None
    } else {
        let token = std::env::var("PI_NATIVE_AGY_TOKEN")
            .context("Set PI_NATIVE_AGY_TOKEN to start the TCP gateway")?;
        ensure!(!token.trim().is_empty(), "Empty PI_NATIVE_AGY_TOKEN");
        Some(token.trim().into())
    };
    let engine = Engine::new(args.config, Host::Standalone)?;
    let app = Router::new()
        .route(
            "/v1/pi/models",
            get(|State(e): State<Arc<Engine>>| async move { e.models().await }),
        )
        .route(
            "/v1/pi/stream",
            post(|State(e): State<Arc<Engine>>, body| e.turn(body)),
        )
        .layer(DefaultBodyLimit::max(MAX_BODY))
        .layer(middleware::from_fn_with_state(token, authorize))
        .with_state(engine);
    if args.child {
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
