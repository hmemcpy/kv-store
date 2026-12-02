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
| `connection-limit`, `slow-reader`, `inflight-limit` | Excess connections close, expired uploads release slots, a slow reader cannot block an overwrite, and a 64-byte budget accepts its exact boundary but rejects one byte over before body upload. |
| `quota-order`, `disk-budget` | Tenant and node quotas apply ordered growth/shrink/growth decisions; encoded overwrites exhaust disk budget without changing the last committed value. |
| `visibility-and-session-order`, `lost-replies` | A pipelined SET/GET replies in order and reads the new value. A later peer GET agrees. Discarding an unread reply does not undo the write; retry overwrites an intervening value. |
| `ownership`, `graceful-shutdown` | A second process loses the directory lock; dead ownership releases it. Foreign nonempty and LOCK-only directories fail closed. Shutdown preserves completed writes and does not replay an incomplete upload. |
| `process-crash` | An acknowledged seed survives SIGKILL. An unacknowledged SET is either absent or complete; repeated restart preserves that result and later writes. |
| `io-failures` | A Unix/Bash file-size limit causes a real partial append followed by EFBIG. The reply is uncertain, the live value stays old, later writes are disabled, and restart truncates the incomplete record before allowing more writes. |
| `corruption-and-truncation`, `historical-format-and-lowered-limits` | Independent v1 fixtures check bad headers, lengths, checksums, sealed truncation, missing files, and unsupported versions. Active short tails repair before serving. Historical bytes and tenants survive lower admission limits; unlisted files do not replay. |
| `rotation`, `compaction`, `compaction-memory-budget` | Rotation and compaction preserve values through restart. A real MANIFEST.tmp collision leaves the old manifest unchanged, disables writes, and prevents append into the uninstalled segment. Compaction retires obsolete sealed files, preserves cold data and an active overwrite; low memory defers it. |

Root `tests/kv-store` also checks read leases across overwrites, shared decoder byte accounting and release on cancellation, shutdown draining of accepted writes under an exact batch cap, immutable payload types, and format parsing. The batch test forces one batch per segment and checks persisted lengths, callbacks, and recovery; it no longer depends on metrics JSON. Root `tests/client` covers the client and console. The independent persistence model retains its stable-storage outcomes and bad-order counterexamples. The full gate explicitly includes the optional Tokio package and rejects the retired `--metrics-file` option on both servers.

## Coverage limits after removing fault hooks

These 19 subprocess scenarios replace the former 20 hook-driven scenarios; they are **not equivalent coverage**. No current test deterministically pauses the real writer before sync/publication, fills the queue while the writer is paused, or kills at each rotation/compaction boundary. Sync, publication, directory-sync, and compaction-output failures are no longer injected at named points. The lost-reply check discards a reply after observing its write, rather than disconnecting before sync. The batch test checks the cap, callbacks, draining, and replay, not a fixed two-record grouping while paused.

The persistence model still checks ordering requirements, but is not a test of the real filesystem code. Ordinary process kills leave the OS page cache intact. Real EFBIG checks partial-write handling, not physical ENOSPC or failed fsync. The current suite therefore does not certify physical power-loss behavior, nor does it reproduce the entire historical fault matrix. Old hook evidence remains in `docs/results/`; its source and comparison drivers are available at [8680a87](https://github.com/hmemcpy/kv-store/commit/8680a87e253833354852798b693e5565fdb6b9a9). Benchmark results remain historical; cleanup makes no new throughput claim.

Process waits are bounded to ten seconds by default; socket operations have deadlines. The real file-size failure scenario requires Unix and Bash and reports an error elsewhere rather than silently skipping.

## Reusing the harness

`Server::start(binary, data, args)` checks loopback readiness and exposes the address and PID. `start_with_timeout` adds a readiness timeout. Orderly shutdown is separate from process kill. `TestDir` owns disposable storage. The shared `kv-client` supplies typed GET/SET and raw `send`, `peek`, and `read_reply`; retain unread responses for slow-reader checks or combine frames for a pipeline. Keep client and server deadlines distinct.

`History::request` records a round trip; use `begin`/`finish` for pipelined calls and lost replies. Events record tenant, connection, invocation/completion times, and outcome. `History::check_key` checks one tenant/key and propagates search limits as errors. The end-of-observation or recovery boundary extends only uncertain SETs: a timeout may arrive before an accepted SET finishes or replay exposes it. Definite replies and GETs retain their actual completion times.
