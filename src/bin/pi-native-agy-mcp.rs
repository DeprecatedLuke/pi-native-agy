//! agy launches this transport for stdio MCP. It never starts a gateway.
use anyhow::{Context, Result, ensure};
use std::path::PathBuf;

fn main() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    ensure!(
        args.next().as_deref() == Some("--mcp".as_ref()),
        "Expected --mcp SOCKET"
    );
    let path = PathBuf::from(args.next().context("Missing socket")?);
    ensure!(args.next().is_none(), "Unexpected MCP arguments");
    pi_native_agy::stdio(&path)
}
