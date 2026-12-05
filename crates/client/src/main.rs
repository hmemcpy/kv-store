#![forbid(unsafe_code)]

mod console;

use anyhow::{Context, Result};
use clap::Parser;
use kv_client::Client;
use std::io::{self, BufWriter, IsTerminal, Write};
use std::net::SocketAddr;
use std::time::Duration;

#[derive(Parser)]
#[command(
    name = "kv-cli",
    version,
    about = "Interactive GET/SET console for kv-store",
    after_help = "Type HELP for console syntax. Piped stdin is supported; prompts appear only in an interactive terminal."
)]
struct Args {
    /// Server IP and port (use [::1]:6379 for IPv6)
    #[arg(long, default_value = "127.0.0.1:6379", value_name = "IP:PORT")]
    addr: SocketAddr,

    /// Timeout for connecting and each send or reply read
    #[arg(long, default_value_t = 5000, value_name = "MILLISECONDS", value_parser = clap::value_parser!(u64).range(1..))]
    timeout_ms: u64,
}

fn main() {
    if let Err(error) = run() {
        eprintln!("kv-cli: {error:#}");
        std::process::exit(1);
    }
}

fn run() -> Result<()> {
    let args = Args::parse();
    let timeout = Duration::from_millis(args.timeout_ms);
    let connect = || {
        Client::connect(args.addr, timeout)
            .with_context(|| format!("could not connect to {}", args.addr))
    };
    let client = connect()?;
    let stdin = io::stdin();
    let stdout = io::stdout();
    let interactive = stdin.is_terminal() && stdout.is_terminal();
    let mut output = BufWriter::new(stdout.lock());
    if interactive {
        writeln!(
            output,
            "Connected to {}. Type HELP for commands.",
            args.addr
        )?;
    }
    console::run(client, connect, stdin.lock(), &mut output, interactive)
        .context("console session failed")?;
    Ok(())
}
