#![forbid(unsafe_code)]

mod console;

use kv_client::Client;
use std::io::{self, BufWriter, IsTerminal, Write};
use std::net::SocketAddr;
use std::time::Duration;

const USAGE: &str = "Usage: kv-cli [--addr IP:PORT] [--timeout-ms MILLISECONDS]
Defaults: --addr 127.0.0.1:6379 --timeout-ms 5000
Use [::1]:6379 for IPv6. Type HELP for console syntax.
Piped stdin is supported; prompts appear only in an interactive terminal.";

fn main() {
    if let Err(error) = run() {
        eprintln!("kv-cli: {error}");
        std::process::exit(1);
    }
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let mut address: SocketAddr = "127.0.0.1:6379".parse()?;
    let mut timeout = Duration::from_secs(5);
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--help" | "-h" => {
                println!("{USAGE}");
                return Ok(());
            }
            "--addr" => address = args.next().ok_or("--addr needs IP:PORT")?.parse()?,
            "--timeout-ms" => {
                timeout = Duration::from_millis(
                    args.next().ok_or("--timeout-ms needs a number")?.parse()?,
                );
            }
            _ => return Err(format!("unknown argument: {arg}\n{USAGE}").into()),
        }
    }
    let mut client = Client::connect(address, timeout)?;
    let stdin = io::stdin();
    let stdout = io::stdout();
    let interactive = stdin.is_terminal() && stdout.is_terminal();
    let mut output = BufWriter::new(stdout.lock());
    if interactive {
        writeln!(output, "Connected to {address}. Type HELP for commands.")?;
    }
    console::run(&mut client, stdin.lock(), &mut output, interactive)?;
    Ok(())
}
