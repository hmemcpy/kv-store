#![forbid(unsafe_code)]

mod transport;

use anyhow::Context;

fn main() -> anyhow::Result<()> {
    let config = kv_store::Config::parse(std::env::args_os()).unwrap_or_else(|error| error.exit());
    transport::run(config).context("kv-tokio-server failed")
}
