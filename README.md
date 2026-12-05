# kv-store

A single-node Rust key-value store supporting binary `GET` and `SET` over RESP2 with durable persistence in one append-only log (`append.aof`). Current values live in RAM so reads stay fast and independent of disk syncs.

Read [docs/architecture.md](docs/architecture.md) for the full design document, inline code walkthroughs, storage layout, limits, validation summary, and Q&A on trade-offs.

## Highlights

- **Strict write promise:** `SET` returns `+OK` only after the record is appended, synced with `fdatasync`, and published to the in-memory map.
- **Non-blocking reads during disk sync:** `GET` takes a short read lock on `RwLock<HashMap<Key, Arc<Value>>>`, releases it immediately, and streams the shared value with vectored I/O (`writev`)—no reply copy and no disk wait.
- **Zero-dependency RESP2 codec & bounded memory:** A direct codec and slice-fed `FrameReader` decode bulk arguments straight into owned buffers under a shared in-flight byte budget (`Reservation` / `ReadLease`), with static slices for status and error replies.
- **Single writer with opportunistic batching:** One dedicated writer thread orders writes, shares one `fdatasync` across already-waiting requests (no artificial timer delay), and reuses its append buffer.
- **Honest failure semantics:** Definite rejections (`BUSY`, `QUOTA_EXCEEDED`, `TOO_LARGE`, `WRITES_UNAVAILABLE`) mean nothing reached the log; append/sync errors return `OUTCOME_UNKNOWN`, disable later writes, and keep serving reads from the last published map. Clients never auto-retry.
- **Safe startup & crash recovery:** An OS-backed `LOCK` file prevents competing servers; recovery verifies two CRC-32C checksums per record, trims an incomplete tail, and syncs the log and directory before serving.
- **Deliberately out of scope:** Log compaction, file rollover, format migration, authentication, and replication (discussed as extensions in [docs/architecture.md](docs/architecture.md#9-omissions-and-extensions)).

## Quick demo

Start the blocking server (`kv-server`) with a fresh empty directory:

```sh
demo_dir=$(mktemp -d)
cargo run --release -p kv-store --bin kv-server -- \
  --data-dir "$demo_dir" --bind 127.0.0.1:6379 --tenant 1 --io-timeout-ms 60000
```

Once it prints `LISTENING 127.0.0.1:6379`, connect the console ([client guide](crates/client/README.md)) in another terminal:

```sh
cargo run -p kv-client --bin kv-cli -- --addr 127.0.0.1:6379
```

```text
kv> SET greeting "hello world"
OK
kv> GET greeting
"hello world"
kv> GET missing
(nil)
```

Type `shutdown` in the server terminal to drain accepted writes and exit cleanly, then restart with the same `--data-dir`. The next `GET greeting` in the open console detects the disconnect (`kv (disconnected)>`), and entering `GET greeting` again reconnects and returns `"hello world"`.

<details>
<summary>Optional Tokio transport</summary>

`kv-tokio-server` (`crates/tokio-server`) uses async connection tasks over the same engine, decoder, limits, and dedicated writer thread. It is excluded from default `cargo build` (`cargo build --locked -p kv-tokio-server`) and validated alongside `kv-server` by `scripts/check.sh`.

</details>

## Build and validate

```sh
bash scripts/check.sh
```

`scripts/check.sh` runs `rustfmt`, `cargo check`, `cargo clippy -D warnings`, all unit/integration/model tests, and 17 TCP/subprocess scenarios (`tests/validation`) against both servers. The `sync-order` preload shim requires Linux.
