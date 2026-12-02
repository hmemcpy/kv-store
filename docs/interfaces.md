# Shared subprocess interface

This contract lets independent implementation and test threads work against the same program. The complete behavior and durability requirements remain in `design.md`.

## Server

Package `kv-store`, library `kv_store`, executable `kv-server`. Baseline code lives in `crates/kv-store`. The initial blocking baseline uses the Rust standard library. The owner also approved Tokio in tests, benchmarks, and the TCP connection layer; an async connection layer must retain the same writer and guarantees. `fault-injection` is an opt-in Cargo feature; fault controls must be rejected without it.

Start with `kv-server --data-dir DIR --bind 127.0.0.1:0 --tenant 1`. Print `LISTENING IP:PORT` to stdout only after recovery and durable initialization. Bind only loopback. Log diagnostics to stderr. Nonempty uninitialized directories must be refused. An empty directory is eligible for initialization; the ownership lock must not make the directory appear nonempty on its first initialization. Use the standard library's OS-backed file locking.

The defaults in the design apply. Numeric options for testable limits: `--max-connections`, `--max-key-bytes`, `--max-value-bytes`, `--max-request-bytes`, `--max-header-bytes`, `--max-arguments`, `--queue-capacity`, `--inflight-bytes`, `--tenant-quota-bytes`, `--node-quota-bytes`, `--disk-budget-bytes`, `--batch-bytes`, `--segment-bytes`, `--compaction-memory-bytes`, `--compaction-min-reclaim-bytes`, and `--io-timeout-ms`. Byte quotas count key plus value bytes; log budgets count encoded bytes, including overwrites. Reject invalid configuration, rather than silently normalizing it. Historical format limits are independent of current admission limits.

`--max-key-bytes` and `--max-value-bytes` limit new SETs. GET accepts keys up to the fixed format limit (1 MiB in v1), so lowering SET limits does not hide historical entries. GET still obeys request-size, header, connection, deadline, and in-flight byte limits. Historical replies may exceed the current SET value limit, subject to the in-flight byte budget.

For harness-controlled orderly shutdown, accept a line `shutdown` on stdin. EOF alone does not stop serving. The shutdown path stops admission, wakes or times out blocked connections, drains accepted writes, and joins workers. Process kill is a separate test. The core thread documents other supported control commands and the on-disk format in `docs/storage-format.md`.

Optional `--metrics-file PATH` writes a JSON object on orderly shutdown. Include operation and rejection counts, sync count/time, append time, publication time, queue wait, GET lock wait, socket output time, current/peak in-flight bytes, batch records/bytes, and disk bytes where measured. Clearly label unsupported measurements instead of inventing them. Histograms or raw samples may use a separate documented file.

## Controlled failure boundaries

With `--features fault-injection`, `--control-dir DIR` enables filesystem controls. For each point, create `POINT.hit` when reached. If `POINT.pause` exists, wait until it is removed. If `POINT.fail` exists, return an injected I/O error; consume the fail file so failures are single-shot. If `POINT.crash` exists, terminate the process without orderly shutdown. Controls operate only in the dedicated test directory.

Points: `before_append`, `after_append`, `before_sync`, `after_sync`, `before_publish`, `after_publish`, `rotation_before_manifest`, `manifest_after_rename`, `compaction_output_synced`, `compaction_before_manifest`, `compaction_after_manifest`, and `before_obsolete_delete`. A directory-sync failure at `manifest_after_rename` must retain every possibly referenced file and disable writes. `append_partial.fail` contains a decimal byte count: append that many bytes from the next encoded batch and then report an uncertain write failure. Add further precise points if needed, documenting their semantics and informing the validation owner.

For S07, `append_partial.enospc` and `compaction_output.enospc` are single-shot fault files containing a decimal byte count. They write up to that many bytes to the active log batch or temporary rewrite output, respectively, then fail with labeled `StorageFull` (injected ENOSPC, not a filled filesystem). The append reply is `OUTCOME_UNKNOWN`. The rewrite fails before replacing the manifest and disables new writes. To arm the rewrite fault deterministically, pause at `before_compaction_output`, which runs after sizing the output but before the late budget check and temporary file creation. Leave enough budget to reach the output write in the injected-failure case.

Fault-enabled admission observations append to `control-dir/events.log` as `SEQ EVENT CONNECTION REQUEST AMOUNT`. The sequence is monotonic across observations and restarts in that control directory. Connection IDs and per-connection request IDs start at 1. Events are `body_reserved` (after successful byte reservation, before consuming a bulk body; amount is its declared length), `queued_admission` (after successful SET submission; amount is encoded record bytes), and `admission_stopped 0 0 0` (no further connections or SETs can be admitted). Event I/O must not hold a map lock. Tests use these observations instead of timing guesses.

These hooks test the running server. They do not establish power-loss durability. A separate persistence model must represent file contents and directory entries that did or did not reach stable storage.

## Validation ownership

`crates/validation` contains the common Rust subprocess and real loopback client harness and its executable `kv-validate`. It takes `--server PATH` and optional `--scenario NAME`; without a scenario it runs every implemented correctness scenario. It exposes reusable helpers for experiments. Test histories use explicit invocation and completion times and distinct committed, rejected, and uncertain write outcomes.

`crates/persistence-model` contains an independent Rust stable-storage model and history checker. It must test the required order of durable operations, possible power-loss outcomes, and bad-order counterexamples. The model is not by itself proof that the real filesystem implementation follows it; integration hooks and code review must connect them.

Experimental variants remain separate from supported baseline options. Every required comparison has a reproducible command and results with its contract differences, measured conditions, and limitations. No variant or scenario is accepted merely because its name exists in a table.
