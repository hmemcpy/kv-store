#!/usr/bin/env bash
# Exploration only. Runs the scratch load generator against one server binary.
#   run-e2e.sh SERVER_BINARY OUTPUT_FILE
# Each cell gets a fresh data directory with the stated number of prefilled keys.
# Large-value cells use fewer keys so the 512 MiB tenant quota is not hit.
set -euo pipefail
server=$1
out=$2
here=$(cd "$(dirname "$0")" && pwd)
bench=$here/kvexplore/target/release/e2e-bench
data=$here/data/e2e
row() { # keys label args...
  local keys=$1 label=$2
  shift 2
  rm -rf "$data"
  "$bench" "$server" "$data" "$keys" "$@" 2>/dev/null | tail -1 | sed "s/^| [a-z0-9 ]* |/| $label |/"
}
rm -rf "$data"
{
  echo "# $(basename "$server"), 16-byte values unless the label says otherwise"
  echo "| workload | connections | ops/s | p50 us | p99 us | errors | server user CPU us per op | server kernel CPU us per op | server context switches per op | request MiB/s |"
  echo "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
  for conns in 1 4 8 32 128 256; do row 20000 "GET" get "$conns" 4; done
  for cell in "1 16" "4 16" "1 128"; do
    read -r conns depth <<<"$cell"
    row 20000 "GET pipelined, depth $depth" getpipe "$conns" "$depth" 4
  done
  for conns in 1 8 64 128 256; do row 20000 "SET" set "$conns" 4 16; done
  row 4000 "SET, 64 KiB values" set 8 4 65536
  row 4000 "SET, 64 KiB values" set 32 4 65536
  row 1000 "SET, 256 KiB values" set 8 4 262144
  row 1000 "SET, 256 KiB values" set 32 4 262144
  row 20000 "mixed, 95% GET" mixed 8 4 95 16
  row 20000 "mixed, 95% GET" mixed 64 4 95 16
  row 20000 "mixed, 50% GET" mixed 64 4 50 16
} > "$out"
rm -rf "$data"
cat "$out"
