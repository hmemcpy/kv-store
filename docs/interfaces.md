# Shared subprocess interface

Both `kv-server` (package `kv-store`) and `kv-tokio-server` use this interface and the same storage engine. See [storage format and options](storage-format.md) for the durable format, defaults, and error codes. Neither server has experimental modes or fault controls.

## Server

Start with `kv-server --data-dir DIR --bind 127.0.0.1:0 --tenant 1`. Print `LISTENING IP:PORT` to stdout only after recovery and durable initialization. Bind only loopback. Log diagnostics to stderr. Refuse nonempty uninitialized directories. An empty directory is eligible for initialization; a newly created ownership lock does not make it nonempty, but a pre-existing LOCK without a manifest fails closed. Use the standard library's OS-backed file locking.

Numeric options for limits: `--max-connections`, `--max-key-bytes`, `--max-value-bytes`, `--max-request-bytes`, `--max-header-bytes`, `--max-arguments`, `--queue-capacity`, `--inflight-bytes`, `--tenant-quota-bytes`, `--node-quota-bytes`, `--disk-budget-bytes`, `--batch-bytes`, `--segment-bytes`, `--compaction-memory-bytes`, `--compaction-min-reclaim-bytes`, and `--io-timeout-ms`. Byte quotas count key plus value bytes; log budgets count encoded bytes, including overwrites. Reject invalid configuration rather than silently normalizing it. Historical format limits are independent of current admission limits.

`--max-key-bytes` and `--max-value-bytes` limit new SETs. GET accepts keys up to the fixed format limit (1 MiB in v1), so lowering SET limits does not hide historical entries. GET still obeys request-size, header, connection, deadline, and in-flight byte limits. Historical replies may exceed the current SET value limit, subject to the in-flight byte budget.

For orderly shutdown, accept a line `shutdown` on stdin. EOF alone does not stop serving. Shutdown stops admission, wakes or times out blocked connections, drains accepted writes, and joins workers. Process kill is a separate test.

Optional `--metrics-file PATH` writes JSON on orderly shutdown. It must be outside the data directory. Counters cover operations, rejections, syncs, append time, publication time, queue wait, map locks, socket output, current/peak in-flight bytes, batch records/bytes, disk bytes, and compaction. These measurements are not latency distributions or physical device-I/O counts.

## Validation

`tests/validation` contains the Rust subprocess harness and `kv-validate`. It takes `--server PATH` and optional `--scenario NAME`; without a scenario it runs every correctness scenario. `--list` shows the names. It launches ordinary server binaries on real loopback sockets with fresh storage. Histories distinguish committed, rejected, and uncertain write outcomes.

`tests/persistence-model` contains an independent stable-storage model and history checker. It checks required ordering, possible power-loss outcomes, and bad-order counterexamples. A model alone does not prove that the filesystem implementation follows it; integration checks and code review connect the two. [Current validation coverage](validation.md) states the remaining gaps.

The old fault-control interface, experimental variants, and comparison harness remain in Git at [8680a87](https://github.com/hmemcpy/kv-store/commit/8680a87e253833354852798b693e5565fdb6b9a9). Historical guides and results describe those sources, not supported switches on current binaries.
