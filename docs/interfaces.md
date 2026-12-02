# Shared subprocess interface

Both `kv-server` (package `kv-store`) and `kv-tokio-server` use this interface and the same storage engine. See [storage format and options](storage-format.md) for the durable format, defaults, and error codes. Neither server has experimental modes or fault controls.

## Server

Start with `kv-server --data-dir DIR --bind 127.0.0.1:0 --tenant 1`. The server prints `LISTENING IP:PORT` to stdout only after recovery and durable initialization. Diagnostics go to stderr. Port zero lets the OS choose a free port; only loopback addresses are accepted.

Both servers use clap to parse options and generate help. Options accept `--max-connections 128` or `--max-connections=128`. `--help` and `--version` print to stdout and exit successfully without opening storage. Unknown, repeated, missing, or invalid options print to stderr and exit with status 2. [`Config::parse`](../crates/kv-store/src/config.rs) also checks the relationships between limits before startup:

| Area | Options |
| --- | --- |
| Connections and queue | `--max-connections`, `--queue-capacity` |
| Requests | `--max-key-bytes`, `--max-value-bytes`, `--max-request-bytes` |
| Memory | `--inflight-bytes`, `--tenant-quota-bytes`, `--node-quota-bytes` |
| Batching and deadlines | `--batch-bytes`, `--io-timeout-ms` |

Byte quotas count key plus value bytes. Fixed storage bounds are independent of configurable admission limits. [Defaults](storage-format.md#serving-limits-and-disk-space).

The shared [RESP2 codec](../crates/protocol/src/lib.rs) fixes headers at 64 bytes and arrays at eight arguments. These are code constants, not runtime options. Only flat arrays of bulk strings are accepted as requests. The request-size limit includes all RESP framing. The server charges both frame buffers and owned payload copies, and both read values and encoded replies, while they coexist.

Runtime failures exit with status 1. The server entry points use anyhow to report error context; the engine and transports retain typed errors and `io::Result`.

Both servers append to one unbounded `append.aof`. Neither performs compaction or rollover. Physical append or sync failure returns `OUTCOME_UNKNOWN` and disables later writes. No disk-budget option or rejection code is defined.

`--max-key-bytes` and `--max-value-bytes` limit new SETs. GET accepts keys up to the fixed format limit (1 MiB), so changing SET limits between restarts does not hide stored entries. GET still obeys request-size, header, connection, deadline, and in-flight byte limits. Stored values may exceed a lowered SET value limit, subject to the in-flight byte budget.

Fresh storage requires an empty directory. A newly created `LOCK` is allowed, but an existing `LOCK` without `append.aof` stops startup. The server uses the standard library's OS-backed file lock. See [creation and recovery](../crates/kv-store/src/disk.rs).

A line `shutdown` on stdin starts orderly shutdown. EOF alone does not stop serving. Shutdown stops admission, wakes or times out blocked connections, drains accepted writes, and joins workers. It does not impose a timeout on disk sync. See the [blocking connection loop](../crates/kv-store/src/server.rs) and [engine shutdown](../crates/kv-store/src/engine.rs).

Neither server exports metrics. Both reject `--metrics-file` as an unknown option. Admission byte accounting enforces resource limits.

## Validation

`tests/validation` contains the Rust subprocess harness and `kv-validate`. It takes `--server PATH` and optional `--scenario NAME`; without a scenario it runs every correctness scenario. `--list` shows the names. It launches ordinary server binaries on real loopback sockets with fresh storage. Histories distinguish committed, rejected, and uncertain write outcomes.

`tests/persistence-model` contains an independent stable-storage model and history checker. It checks required ordering, possible power-loss outcomes, and bad-order counterexamples. A model alone does not prove that the filesystem implementation follows it; integration checks and code review connect the two. [Current validation coverage](validation.md) states the remaining gaps.

Performance alternatives and their adoption or rejection are discussed in the [architecture Q&A](architecture.md). No benchmark or comparison runner is part of the supported interface.
