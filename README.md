# kv-store

A single-node key-value store in Rust. It supports binary `GET` and `SET` over Redis RESP2 and stores writes in one append-only file (`append.aof`). Current values stay in RAM so reads stay fast and do not wait for disk syncs.

See [docs/architecture.md](docs/architecture.md) for the full design doc, code walkthroughs, storage layout, limits, tests, and Q&A.

## Highlights

- **Durable writes:** `SET` replies `+OK` only after the server appends the record, syncs it with `fdatasync`, and updates the in-memory map.
- **Reads do not wait for disk:** `GET` takes a short read lock on `RwLock<HashMap<Key, Arc<Value>>>`, releases it right away, and sends the shared value with vectored I/O (`writev`) without copying it into a reply buffer.
- **Simple RESP2 codec and bounded memory:** A small, zero-dependency codec decodes requests straight into owned buffers under a shared in-flight byte limit (`Reservation` and `ReadLease`), and sends status and error replies from static byte slices.
- **One writer with zero-wait batching:** A dedicated writer thread orders all writes, shares one `fdatasync` across already-waiting requests (with no artificial wait timer), and reuses its append buffer.
- **Clear error rules:** Early rejections (`BUSY`, `QUOTA_EXCEEDED`, `TOO_LARGE`, `WRITES_UNAVAILABLE`) guarantee nothing reached the log. Disk write or sync errors return `OUTCOME_UNKNOWN`, turn off later writes, and keep serving reads from the last published map. Clients never retry automatically.
- **Safe startup and recovery:** An OS file lock (`LOCK`) stops two servers from sharing a data directory. On startup, recovery checks two CRC-32C checksums per record, trims an incomplete tail, and syncs both the file and directory before serving.
- **Left out on purpose:** Log compaction, file rollover, format migration, authentication, and replication (covered as next steps in [docs/architecture.md](docs/architecture.md#9-omissions-and-extensions)).

## Quick demo

Start the default blocking server (`kv-server`) with a fresh empty directory:

```sh
demo_dir=$(mktemp -d)
cargo run --release -p kv-store --bin kv-server -- \
  --data-dir "$demo_dir" --bind 127.0.0.1:6379 --tenant 1 --io-timeout-ms 60000
```

Once it prints `LISTENING 127.0.0.1:6379`, open the interactive client ([client guide](crates/client/README.md)) in another terminal:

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

Type `shutdown` in the server terminal to finish accepted writes and exit cleanly, then start it again with the same `--data-dir`. Running `GET greeting` in the open client detects the closed socket (`kv (disconnected)>`), and running `GET greeting` again reconnects and returns `"hello world"`.

<details>
<summary>Optional Tokio server</summary>

`kv-tokio-server` (`crates/tokio-server`) uses async connection tasks on top of the same engine, decoder, limits, and writer thread. It is left out of default `cargo build` (`cargo build --locked -p kv-tokio-server`), and `scripts/check.sh` tests it alongside `kv-server`.

</details>

## Build and test

```sh
bash scripts/check.sh
```

`scripts/check.sh` runs `rustfmt`, `cargo check`, `cargo clippy -D warnings`, all unit/integration/model tests, and 17 TCP and subprocess tests (`tests/validation`) against both servers. The `sync-order` preload test requires Linux.
