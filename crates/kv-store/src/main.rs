#![forbid(unsafe_code)]

use anyhow::Context;

fn main() -> anyhow::Result<()> {
    let config = kv_store::Config::parse(std::env::args_os()).unwrap_or_else(|error| error.exit());
    kv_store::run(config).context("kv-server failed")
}
