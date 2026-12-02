#!/usr/bin/env bash
set -euo pipefail

cd -- "$(dirname -- "$0")/integration"
root=${1:?output directory required}
core=${2:?shared core revision required}
tokio=${3:?Tokio source revision required}
mkdir -- "$root"
{
  printf 'Shared core on both servers: %s\nTokio transport: %s\n' "$core" "$tokio"
  printf '%s\n' 'Validator: 0cdda8cb0febe5ec978865c314dea6cb77064218' \
    'Benchmark source archive SHA-256: 3f0b9e143c49e28381996dc82b12fe83cafa4973cea834d79a3097614bee8a96'
  sha256sum ../fault-target/release/{kv-server,kv-tokio-server,kv-validate}
  for label in baseline tokio; do
    printf '\n--- %s ---\n' "$label"
    grep -Fx '20 scenarios passed' "../$label-validation-release.log" >/dev/null
    cat "../$label-validation-release.log"
  done
} > "$root/validation.txt"

common=(--profile release --trials 4 --seed 42 --evidence "$root/validation.txt"
  --variant blocking target/release/kv-server "$core" sync-before-ok
  --variant tokio target/release/kv-tokio-server "$core+$tokio" sync-before-ok
  --server-arg --max-connections --server-arg 512
  --server-arg --io-timeout-ms --server-arg 30000)

for n in 0 32 128; do
  target/release/kv-bench "${common[@]}" --output "$root/idle-$n" \
    --workload hot --mode open --clients 1 --idle-clients "$n" --rate 100 --ops 400 --warmup 0
done
for n in 1 8 32; do
  target/release/kv-bench "${common[@]}" --output "$root/active-$n" \
    --workload hot --mode closed --clients "$n" --ops 10000 --warmup 1000
done
for n in 8 32; do
  target/release/kv-bench "${common[@]}" --output "$root/slow-$n" \
    --workload slow-readers --mode open --clients "$n" --slow-clients 2 --slow-ms 100 \
    --rate 400 --ops 1200 --warmup 100
done
target/release/kv-bench "${common[@]}" --output "$root/no-delay-32" \
  --workload slow-readers --mode open --clients 32 --slow-clients 0 \
  --rate 400 --ops 1200 --warmup 100
