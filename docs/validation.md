# Subprocess validation

Build a server with fault controls and run the independent harness against its binary. The harness starts a new server process per case, uses real TCP loopback, and gives each case fresh storage and a separate control directory. Without `--scenario`, it runs every case and reports each failure before exiting nonzero. `--list` shows valid names.

```sh
cargo build --release -p kv-store --features fault-injection --bin kv-server
cargo build --release -p kv-validation --bin kv-validate
target/release/kv-validate --server target/release/kv-server
target/release/kv-validate --server target/release/kv-server --scenario batch-boundary
```

| Scenario | Pass condition |
| --- | --- |
| `protocol` | Binary, empty, missing, split CRLF, mixed-case commands, and pipelined replies are distinct. Semantic errors preserve the session; malformed framing closes it. Recovery preserves the binary data. |
| `request-limits`, `configuration` | Each request limit rejects an isolated oversize case. Invalid configurations refuse startup, including a non-loopback bind and a batch cap that could not fit a legal record. |
| `connection-limit`, `slow-reader`, `inflight-limit` | Excess connections close, expired uploads release slots, a slow reader cannot block an overwrite, and the byte budget rejects before reading an unaffordable body. |
| `queue-and-quota-order`, `disk-budget` | A full queue fails immediately; tenant and node quotas each apply ordered growth/shrink/growth decisions; encoded overwrites exhaust disk budget without changing the last committed value. |
| `batch-boundary` | Two queued writes fit one exact-size batch, and a third carries over in order. A partial append replays only the complete prefix. |
| `visibility-and-session-order`, `lost-replies` | Independent GET stays live while sync is paused and sees the old value. The originating session gets its SET reply and then reads the new value. Disconnect after acceptance does not cancel the write; retry after a lost reply overwrites an intervening value. |
| `ownership`, `graceful-shutdown` | A second process loses the directory lock; dead ownership releases it. Foreign nonempty and LOCK-only directories fail closed. Shutdown stops admission, drains accepted writes, and does not replay an incomplete upload. |
| `crash-boundaries`, `io-failures` | Kill before/after append, sync, or publish; inject append/sync/publication errors and partial append. Check live and recovered values, definite versus uncertain outcomes, and repeated startup. |
| `corruption-and-truncation`, `historical-format-and-lowered-limits` | Independently encoded version-1 fixtures catch bad headers, lengths, checksums, sealed truncation, missing files, and unsupported versions. An incomplete active tail repairs before serving. Existing bytes and tenants survive smaller current limits; unlisted files are not replayed. Version 1 is the only published format, so there is no separate older decoder to exercise yet. |
| `rotation-boundaries`, `compaction-boundaries`, `compaction-memory-budget` | Rotate and compact across crash points and manifest directory-sync failure. Potentially referenced files remain available, an acknowledged active overwrite beats either sealed prefix, and low compaction memory defers work. |

The harness bounds process and hook waits to 10 seconds and uses socket deadlines. Admission ordering comes from the control log rather than sleeps. Subprocess kills do **not** discard the OS page cache and do not demonstrate power-loss durability. The separate persistence model covers their possible stable-storage outcomes. This suite does not make performance claims or compare alternative designs.

## Reuse in experiments

`kv_validation::Server::start` accepts a binary, data directory, optional control directory, and extra CLI arguments. It checks loopback readiness, exposes the bound address and PID, and can send orderly shutdown separately from process kill. `TestDir` owns a disposable directory. `Controls` arms and releases faults and observes ordered events. `Client` has typed GET/SET and raw `send`, `peek`, and `read_reply`; leave a reply unread to model a slow reader or combine command frames for a pipeline. Keep the client deadline and the server's tested deadline distinct.

`History::request` records a round trip; use `begin`/`finish` for pipelined calls and lost replies. An event records tenant, connection, wire invocation/completion timestamps, and outcome. `History::check_key` checks one tenant/key and propagates the independent checker's search limits as errors. The supplied end-of-observation or recovery boundary extends *only* uncertain SETs. A wire error or timeout may arrive before an accepted SET finishes, or the effect may first appear in replay. Definite replies and GETs retain actual completion times. These per-key checks complement, not replace, the queue order, batch-prefix, and recovery assertions.
