# Subprocess validation

The harness in `tests/validation` starts real server processes on loopback and gives each test a fresh data directory. Run the full check with `bash scripts/check.sh` in a Linux Amp orb. The validator runs every scenario by default, reports each failure, and exits with status 1 if any fail. Use `--list` to see the names or `--scenario` to run one.

```sh
cargo build --locked -p kv-store -p kv-tokio-server -p kv-validation --bins
target/debug/kv-validate --server target/debug/kv-server
target/debug/kv-validate --server target/debug/kv-tokio-server
target/debug/kv-validate --server target/debug/kv-server --scenario io-failures
```

## Current checks

| Scenario | What it checks |
| --- | --- |
| `protocol` | Binary data, empty values, missing keys, mixed-case commands, and CRLF split across reads. Pipelined replies stay in order. An unsupported command leaves the connection open. A malformed frame closes it. Binary values survive restart. |
| `request-limits`, `configuration` | Oversized requests are refused. The server refuses invalid settings, including a non-loopback bind and a batch cap smaller than one legal record. |
| `connection-limit`, `slow-reader`, `inflight-limit` | Excess connections close and timed-out uploads free slots. A slow reader does not block an overwrite. A 64-byte budget rejects a 65-byte frame before the body is sent. Decoded copies and encoded replies count toward the budget, and the bytes are freed when the request ends. |
| `quota-order` | Writes can grow, shrink, then grow the keyspace under the tenant and node quotas. Rejected values stay absent after restart. |
| `visibility-and-session-order`, `lost-replies` | A pipelined SET and GET reply in order, and both the GET and a later read from another connection see the new value. Dropping an unread reply leaves the write in place. Resending the SET can overwrite a newer value. |
| `ownership`, `graceful-shutdown` | A second server cannot lock the data directory. Killing the owner releases the lock. Foreign nonempty directories and LOCK-only directories fail to start. A completed write survives shutdown and an incomplete upload is discarded. |
| `process-crash` | An acknowledged seed survives SIGKILL. The pending SET is either absent or complete. A second restart preserves that result and later writes. |
| `io-failures` | A file-size limit causes a partial append and EFBIG. The SET gets an unknown outcome, the old value stays visible, and later writes are refused. Restart trims the incomplete record, and writes work again. |
| `sync-order` | On first start and restart, the server syncs the file and then the directory before `LISTENING`. Each `+OK` follows the sync for its record. Reads cannot see the new value while its sync is held. One injected failed sync returns `OUTCOME_UNKNOWN`. Earlier values stay readable, later SETs return `WRITES_UNAVAILABLE`, and no further append or sync occurs before shutdown. Writes work again after restart. |
| `corruption-and-truncation`, `recovery-and-limits` | Log fixtures exercise bad lengths, bad checksums, and missing logs. When recovery refuses a log, it leaves it unchanged. Every incomplete length of the final fixture record is trimmed, then the test appends and restarts again. Lower limits preserve stored bytes and tenants. The latest value wins, and unrelated files stay untouched. |
| `append-history` | Three runs append to the same file. The final bytes match an independently encoded log, the latest values replay, and only `append.aof` and `LOCK` are created. |

The Rust tests also check the codec, payload types, memory accounting, read leases, and draining accepted writes. Client tests cover binary round trips, piped input, and the interactive console's reconnect behavior. The console test checks that the next command gets its own connection attempt, a failed command is never resent, and only a lost SET reply carries a write-outcome warning. The full check also verifies that both servers reject the old experimental and metrics options.

## Coverage limits

- `sync-order` loads `tests/validation/sync_shim.c` into the ordinary server binary to observe system calls and inject one failed `fdatasync`. It needs Linux and `cc` or `gcc`. Missing tools or missing observations fail the scenario. The test does not inject a failed directory sync or a failed sync during recovery.
- The suite does not fill the queue while the writer is paused. The drain test checks callbacks, records, and replay. It does not count batches or syncs. The lost-reply test drops an unread reply after observing its write. It does not disconnect the client before sync.
- `io-failures` needs Unix and Bash. It exercises a file-size limit, not a full disk. A full-length record with a bad checksum is refused at startup. The suite checks that refusal using fixtures. See [manual recovery from a refused log](storage-format.md#when-recovery-refuses-the-log).
- A process kill leaves the OS page cache intact. The separate [persistence model](persistence-model.md) explores which bytes might survive under its assumptions. Neither test measures what a physical disk keeps when power is cut.

Process waits use a ten-second deadline by default. Socket operations have their own deadlines.

Two older checks are useful context. The [20-scenario fault-injection suite](https://github.com/hmemcpy/kv-store/commit/8680a87e253833354852798b693e5565fdb6b9a9) and its [recorded results](https://github.com/hmemcpy/kv-store/tree/19c58319a6da99b8634797ac86e9e78c1a4fb887/docs/results/final-orb-validation) apply to the revisions tested. A separate redis-py 8.2.0 check in RESP2 mode passed for binary and empty values, missing keys, mixed-case commands, ordered SET/GET pipelines, and restart reads on both transports. It is outside the maintained test suite.

## Reusing the harness

`Server::start(binary, data, args)` waits for readiness and exposes the address. Use `start_with_timeout` to change the readiness deadline and `start_with_env` to set the child's environment. Call `shutdown` for an orderly drain or `kill` to end the process immediately. `TestDir` owns the temporary directory. Use the shared client's `send`, `peek`, and `read_reply` to test pipelines and unread replies.

`History::request` records a round trip. Use `begin` and `finish` for pipelines and lost replies. The records include the tenant, connection, timing, and outcome. `History::check_key` checks one tenant and key and returns an error if the search hits its limit. Only an uncertain SET can get extra time up to the end of observation or recovery. A lost reply does not cancel an accepted write.
