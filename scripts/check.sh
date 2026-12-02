#!/usr/bin/env bash
set -euo pipefail
export PATH="$HOME/.cargo/bin:$PATH"
cargo fmt --all -- --check
cargo check --locked --workspace --all-targets --all-features
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo test --locked --workspace --all-features
cargo build --locked -p kv-store -p kv-tokio-server -p kv-client --bins
for binary in kv-server kv-tokio-server; do
  cargo run --locked -p kv-validation --bin kv-validate -- --server "$PWD/target/debug/$binary"
  for option in --experiment --control-dir --metrics-file --compaction-memory-bytes --compaction-min-reclaim-bytes; do
    if output=$("target/debug/$binary" --data-dir unused-data-dir "$option" unused 2>&1); then
      echo "$binary unexpectedly accepted $option" >&2
      exit 1
    fi
    grep -Fq -- "unknown option: $option" <<< "$output"
  done
done
