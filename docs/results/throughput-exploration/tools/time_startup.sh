#!/usr/bin/env bash
# Exploration only. Time from starting the server to its LISTENING line, which
# is printed after recovery. Runs twice on the same directory and reports both.
#   time_startup.sh SERVER_BINARY DATA_DIR
set -euo pipefail
server=$1
dir=$2
fifo=$(mktemp -u /tmp/kv-start-fifo.XXXXXX)
mkfifo "$fifo"
exec 3<>"$fifo"
for run in 1 2; do
  out=$(mktemp /tmp/kv-start-out.XXXXXX)
  start=$(date +%s%N)
  "$server" --data-dir "$dir" <"$fifo" >"$out" 2>&1 &
  pid=$!
  until grep -q LISTENING "$out"; do sleep 0.001; done
  end=$(date +%s%N)
  echo "startup run $run: $(( (end - start) / 1000000 )) ms to LISTENING" >&2
  echo shutdown >&3
  wait "$pid"
  rm -f "$out"
done
exec 3>&-
rm -f "$fifo"
