//! agy launches this helper to bridge MCP stdio to the worker's private socket.
use std::path::PathBuf;

use anyhow::{Context, Result, ensure};

fn main() -> Result<()> {
	let mut args = std::env::args_os().skip(1);
	ensure!(args.next().as_deref() == Some("--mcp".as_ref()), "Expected --mcp SOCKET");
	let path = PathBuf::from(args.next().context("Missing socket")?);
	ensure!(args.next().is_none(), "Unexpected MCP arguments");
	pi_native_agy::stdio(&path)
}
