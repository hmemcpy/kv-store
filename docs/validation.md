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
| `quota-order`, `disk-budget` | Tenant and node quotas apply ordered growth/shrink/growth decisions; encoded overwrites exhaust disk budget without changing the last committed value. The same overwrite stays rejected through two restarts while GET preserves that value. |
| `visibility-and-session-order`, `lost-replies` | A pipelined SET/GET replies in order and reads the new value. A later peer GET agrees. Discarding an unread reply does not undo the write; retry overwrites an intervening value. |
| `ownership`, `graceful-shutdown` | A second process loses the directory lock; dead ownership releases it. Foreign nonempty and LOCK-only directories fail closed. Shutdown preserves completed writes and does not replay an incomplete upload. |
| `process-crash` | An acknowledged seed survives SIGKILL. An unacknowledged SET is either absent or complete; repeated restart preserves that result and later writes. |
| `io-failures` | A Unix/Bash file-size limit causes a real partial append followed by EFBIG. The reply is uncertain, the live value stays old, later writes are disabled, and restart truncates the incomplete record before allowing more writes. |
| `corruption-and-truncation`, `historical-format-and-lowered-limits` | Independent v1 fixtures check bad headers, lengths, checksums, sealed truncation, missing files, and unsupported versions. Active short tails repair before serving. Historical bytes and tenants survive lower admission limits. A compacted layout with a higher sealed ID replays before its active overwrite; unlisted files do not replay and temporary rewrite output is cleaned up. |
| `rotation` | Rotation preserves values through restart. A real MANIFEST.tmp collision leaves the old manifest unchanged, disables writes, and prevents append into the uninstalled segment. |

Root `tests/kv-store` also checks read leases across overwrites, shared decoder byte accounting and release on cancellation, shutdown draining of accepted writes under an exact batch cap, immutable payload types, and format parsing. The batch test forces one batch per segment and checks persisted lengths, callbacks, and recovery. Root `tests/client` covers the client and console. The independent persistence model checks append, rotation, recovery, and bad-order counterexamples. The full gate includes the optional Tokio package and rejects unsupported metrics and compaction options on both servers.

## Coverage limits

The 17 subprocess scenarios do not deterministically pause the writer before sync/publication, fill the queue while the writer is paused, or kill at each rotation boundary. They do not inject sync, publication, or directory-sync failures at named points. Compaction is not implemented or part of the active test suite. The lost-reply check discards a reply after observing its write, rather than disconnecting before sync. The batch test checks the cap, callbacks, draining, and replay, not a fixed two-record grouping while paused.

The persistence model checks ordering requirements, but is not a test of the real filesystem code. Ordinary process kills leave the OS page cache intact. Real EFBIG checks partial-write handling, not physical ENOSPC or failed fsync. The suite does not certify physical power-loss behavior. The 20-scenario fault-injection suite at [8680a87](https://github.com/hmemcpy/kv-store/commit/8680a87e253833354852798b693e5565fdb6b9a9) has different coverage; its [historical results](https://github.com/hmemcpy/kv-store/tree/19c58319a6da99b8634797ac86e9e78c1a4fb887/docs/results/final-orb-validation) apply to those sources, not the current binaries.

Process waits are bounded to ten seconds by default; socket operations have deadlines. The real file-size failure scenario requires Unix and Bash and reports an error elsewhere rather than silently skipping.

## Reusing the harness

`Server::start(binary, data, args)` checks loopback readiness and exposes the address and PID. `start_with_timeout` adds a readiness timeout. Orderly shutdown is separate from process kill. `TestDir` owns disposable storage. The shared `kv-client` supplies typed GET/SET and raw `send`, `peek`, and `read_reply`; retain unread responses for slow-reader checks or combine frames for a pipeline. Keep client and server deadlines distinct.

`History::request` records a round trip; use `begin`/`finish` for pipelined calls and lost replies. Events record tenant, connection, invocation/completion times, and outcome. `History::check_key` checks one tenant/key and propagates search limits as errors. The end-of-observation or recovery boundary extends only uncertain SETs: a timeout may arrive before an accepted SET finishes or replay exposes it. Definite replies and GETs retain their actual completion times.
