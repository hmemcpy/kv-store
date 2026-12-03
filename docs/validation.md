# Subprocess validation

The harness in `tests/validation` starts ordinary server processes, uses real TCP loopback, and gives each case fresh storage. Without `--scenario`, it runs every case and reports each failure before exiting nonzero. `--list` shows valid names. Run the complete final gate in an orb with `bash scripts/check.sh`; no GitHub Actions or other CI is used.

```sh
cargo build --locked -p kv-store -p kv-tokio-server -p kv-validation --bins
target/debug/kv-validate --server target/debug/kv-server
target/debug/kv-validate --server target/debug/kv-tokio-server
target/debug/kv-validate --server target/debug/kv-server --scenario io-failures
```

## Current checks

| Scenario | Pass condition |
| --- | --- |
| `protocol` | Binary, empty, missing, split CRLF, mixed-case commands, and pipelined replies are distinct. Semantic errors preserve the session; malformed framing closes it. Recovery preserves binary data. |
| `request-limits`, `configuration` | Each request limit rejects an isolated oversize case. Invalid configurations refuse startup, including non-loopback bind and an undersized batch cap. |
| `connection-limit`, `slow-reader`, `inflight-limit` | Excess connections close, expired uploads release slots, and a slow reader cannot block an overwrite. A 64-byte budget rejects a 65-byte frame before body upload, charges decoded copies and encoded replies, and releases reservations after completion. |
| `quota-order` | Tenant and node quotas apply ordered growth/shrink/growth decisions; rejected values remain absent after restart. |
| `visibility-and-session-order`, `lost-replies` | A pipelined SET/GET replies in order and reads the new value. A later peer GET agrees. Discarding an unread reply does not undo the write; retry overwrites an intervening value. |
| `ownership`, `graceful-shutdown` | A second process loses the directory lock; dead ownership releases it. Foreign nonempty and LOCK-only directories fail closed. Shutdown preserves completed writes and does not replay an incomplete upload. |
| `process-crash` | An acknowledged seed survives SIGKILL. An unacknowledged SET is either absent or complete; repeated restart preserves that result and later writes. |
| `io-failures` | A Unix/Bash file-size limit causes a real partial append followed by EFBIG. The reply is uncertain, the live value stays old, later writes are disabled, and restart truncates the incomplete record before allowing more writes. |
| `sync-order` | A preload shim logs every sync, append, and reply. First start and every restart sync the log file and then its directory before `LISTENING`. Each `+OK` follows the sync that covers its record, and no value goes out before that sync. A failed sync answers `OUTCOME_UNKNOWN`, earlier values stay readable, nothing is appended or synced afterwards, later SETs answer `WRITES_UNAVAILABLE`, and writes work after a restart. |
| `corruption-and-truncation`, `recovery-and-limits` | Independent log fixtures check damaged lengths, checksums, impossible lengths, and missing logs. Refusal leaves the log untouched. Every incomplete byte length of a fixture's final record repairs before serving and supports a new append plus another restart. Stored bytes and tenants survive lower admission limits. Later overwrites win and unrelated files are neither replayed nor deleted. |
| `append-history` | Three server runs append overwrites to the same file. Its bytes match independently encoded history exactly, latest values replay, and the only created files are `append.aof` and `LOCK`. |

Root `tests/kv-store` also checks read leases across overwrites, shared decoder byte accounting, every truncation of a request, release on cancellation and queue handoff, shutdown draining of accepted writes with a small batch cap, immutable payload types, and format parsing. The drain test checks persisted bytes, callbacks, and recovery. `tests/protocol.rs` checks independent RESP fixtures, decimal length boundaries, invalid nesting, malformed delimiters, and length limits. Root `tests/client` covers the client and console. The independent persistence model checks log creation, append, recovery, and bad-order counterexamples. The full gate includes the optional Tokio package and rejects unsupported metrics options on both servers.

## Coverage limits

The 17 subprocess scenarios do not fill the queue while the writer is paused. `sync-order` holds every sync, injects one failed `fdatasync`, and checks the order of syncs, appends, and replies. It does not inject a failed directory sync or a failed sync during recovery. Compaction and rollover are not implemented or part of the active test suite. The lost-reply check discards a reply after observing its write, rather than disconnecting before sync. The drain test checks callbacks, retained records, and replay, not exact batch grouping or sync count.

The persistence model checks ordering requirements, but is not a test of the real filesystem code. Ordinary process kills leave the OS page cache intact. Real EFBIG checks partial-write handling, not physical ENOSPC or failed fsync. The suite does not certify physical power-loss behavior. The 20-scenario fault-injection suite at [8680a87](https://github.com/hmemcpy/kv-store/commit/8680a87e253833354852798b693e5565fdb6b9a9) has different coverage; its [historical results](https://github.com/hmemcpy/kv-store/tree/19c58319a6da99b8634797ac86e9e78c1a4fb887/docs/results/final-orb-validation) apply to those sources, not the current binaries.

For `sync-order`, the validator compiles `tests/validation/sync_shim.c`, a small preload shim, and loads it into each server. The servers keep their rule of no fault controls. The shim needs Linux and a C compiler, `cc` or `gcc`. Elsewhere, or without a compiler, the scenario reports an error instead of skipping. If the shim cannot observe the server, the scenario fails. The scenario checks the order of calls and the error handling. It does not check physical persistence or a failed directory sync.

An independent client check used redis-py 8.2.0 in RESP2 mode against both servers. Binary and empty values, missing keys, mixed-case commands, ordered SET/GET pipelines, and restart reads passed. The console read the same stored values. This check is separate from the maintained gate.

Process waits are bounded to ten seconds by default; socket operations have deadlines. The real file-size failure scenario requires Unix and Bash. The `sync-order` scenario requires Linux and a C compiler. Each reports an error elsewhere rather than silently skipping.

## Reusing the harness

`Server::start(binary, data, args)` checks loopback readiness and exposes the address and PID. `start_with_timeout` adds a readiness timeout. `start_with_env` adds environment variables for the server process, which `sync-order` uses to preload its shim. Orderly shutdown is separate from process kill. `TestDir` owns disposable storage. The shared `kv-client` supplies typed GET/SET and raw `send`, `peek`, and `read_reply`; retain unread responses for slow-reader checks or combine frames for a pipeline. Keep client and server deadlines distinct.

`History::request` records a round trip; use `begin`/`finish` for pipelined calls and lost replies. Events record tenant, connection, invocation/completion times, and outcome. `History::check_key` checks one tenant/key and propagates search limits as errors. The end-of-observation or recovery boundary extends only uncertain SETs: a timeout may arrive before an accepted SET finishes or replay exposes it. Definite replies and GETs retain their actual completion times.
