#!/usr/bin/env bash
set -euo pipefail
export PATH="$HOME/.cargo/bin:$PATH"
cargo fmt --all -- --check
cargo check --locked --workspace --all-targets --all-features
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo clippy --locked --workspace --all-targets --no-default-features -- -D warnings
cargo test --locked --workspace --all-features
cargo test --locked --workspace --no-default-features
cargo build --locked -p kv-store -p kv-tokio-server --all-features
cargo run --locked -p kv-validation --bin kv-validate -- --server "$PWD/target/debug/kv-server"
cargo run --locked -p kv-validation --bin kv-validate -- --server "$PWD/target/debug/kv-tokio-server"
for binary in kv-server kv-tokio-server; do
  if output=$("target/debug/$binary" --data-dir unused-data-dir --experiment publish-before-sync 2>&1); then
    echo "$binary unexpectedly accepted an experimental storage policy" >&2
    exit 1
  fi
  grep -Fq -- 'unknown option: --experiment' <<< "$output"
done
historical=.amp/in/orb-backup/historical-6ad7092
mkdir -p "$historical"
git archive 6ad709238830ed93f161b5e16146a2d0dc1068cb | tar -x -C "$historical"
cargo build --locked --manifest-path "$historical/Cargo.toml" \
  --target-dir "$PWD/target/historical" -p kv-store --features fault-injection --bin kv-server
cargo run --locked -p kv-validation --bin kv-compare -- \
  --baseline "$PWD/target/debug/kv-server" \
  --experiment "$PWD/target/debug/kv-experiment" \
  --storage-experiment "$PWD/target/debug/kv-experiment" \
  --tokio "$PWD/target/debug/kv-tokio-server" \
  --tokio-experiment "$PWD/target/debug/kv-tokio-experiment" \
  --historical-server "$PWD/target/historical/debug/kv-server" \
  --output ".amp/in/orb-backup/ci-comparison-$(date +%s)-$$"
cargo build --locked -p kv-store -p kv-tokio-server --no-default-features
for binary in kv-server kv-tokio-server; do
  if output=$("target/debug/$binary" --data-dir unused-data-dir --control-dir unused-controls 2>&1); then
    echo "$binary unexpectedly accepted fault controls in a normal build" >&2
    exit 1
  fi
  grep -Fq -- '--control-dir requires fault-injection' <<< "$output"
done
mkdir -p .amp/in/orb-backup
cargo run --locked -p kv-bench -- \
  --output ".amp/in/orb-backup/ci-bench-$(date +%s)-$$" --profile debug \
  --variant blocking "$PWD/target/debug/kv-server" "$(git rev-parse HEAD)" sync-before-ok \
  --variant tokio "$PWD/target/debug/kv-tokio-server" "$(git rev-parse HEAD)" sync-before-ok \
  --clients 2 --ops 32 --warmup 0 --trials 2 --seed 42
