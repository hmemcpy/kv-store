# Shared subprocess interface

`kv-server` (package `kv-store`) and `kv-tokio-server` share the same options and storage engine. See [the storage format and defaults](storage-format.md).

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

Requests are flat arrays of bulk strings. The [RESP2 codec](../crates/protocol/src/lib.rs) caps headers at 64 bytes and arrays at eight arguments. The request-size limit includes the whole RESP message. The server counts both incoming bytes and their decoded copies against the in-flight budget. It also counts the value and encoded reply while sending.

Startup or fatal server errors exit with status 1. An append or sync error keeps the process running. Affected SETs return `OUTCOME_UNKNOWN`, later SETs return `WRITES_UNAVAILABLE`, and GET can still read the last published values. A subsequent successful shutdown exits with status 0.

Both servers append to one `append.aof`. Log size is limited by the filesystem and available disk space. There is no compaction or rollover.

`--max-key-bytes` and `--max-value-bytes` limit new SETs. GET accepts keys up to the fixed format limit (1 MiB), so changing SET limits between restarts does not hide stored entries. GET still obeys request-size, header, connection, deadline, and in-flight byte limits. Stored values may exceed a lowered SET value limit, subject to the in-flight byte budget.

Fresh storage requires an empty directory. A newly created `LOCK` is allowed, but an existing `LOCK` without `append.aof` stops startup. The server uses the standard library's OS-backed file lock. See [creation and recovery](../crates/kv-store/src/disk.rs).

Send a line containing `shutdown` to stdin to stop taking requests and let accepted writes finish. Blocked connections are woken or time out. A stuck disk sync can still delay exit. Closing stdin alone leaves the server running. On Unix, `SIGINT` and `SIGTERM` terminate the process without draining. A supervisor that needs a drain should keep stdin open and send `shutdown`. See the [blocking connection loop](../crates/kv-store/src/server.rs) and [engine shutdown](../crates/kv-store/src/engine.rs).

Both servers reject `--metrics-file` and have no metrics endpoint. The byte counters enforce limits.

## Validation

`tests/validation` contains the Rust subprocess harness and `kv-validate`. It takes `--server PATH` and optional `--scenario NAME`; without a scenario it runs every correctness scenario. `--list` shows the names. It launches ordinary server binaries on real loopback sockets with fresh storage. Histories distinguish committed, rejected, and uncertain write outcomes.

The [persistence model](persistence-model.md) explores which bytes could survive under its crash assumptions. The history checker looks for an order that could explain the replies and recovered values. See [what the real server tests cover](validation.md).

Performance alternatives and their adoption or rejection are discussed in the [architecture Q&A](architecture.md). No benchmark or comparison runner is part of the supported interface.
