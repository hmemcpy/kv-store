# kv-store

A small Rust key-value store with GET, SET, and persistence across restart. Current values live in memory; writes go to one binary append-only file, `append.aof`.

The [architecture walkthrough](docs/architecture.md) explains how the store works and why it was built this way. The [demo below](#end-to-end-demo-blocking-server) uses the blocking server and console. These are the two packages built by `cargo build`.

The server and client are in `crates/`. Tests are in `tests/`. The architecture Q&A links to the benchmark code and results in Git history.

## Contract

- GET and SET use Redis's RESP2 wire format. They are the only supported commands. Keys and values are bytes, and an empty value is distinct from a missing key.
- The server replies `OK` after it syncs the file and updates the map. Another write may replace the value before the reply arrives.
- Connections run commands in order. Other connections can read committed values while the writer waits for disk.
- Clients are trusted and connect only over loopback. The live dataset fits in RAM.

Durability depends on the filesystem and disk honoring sync. If a SET loses its reply, the write may still have committed. The client never resends the failed command. Recovery trims an incomplete last record. Checksums can detect damage within a record. Deleting a whole record can go undetected. [Guarantees and limits](docs/design.md).

The AOF grows with each write. Compaction, rollover, format migration, authentication, and replication are outside the demo. If an append or sync fails, the server refuses new writes and keeps serving reads from the last map it published. [Omissions and possible extensions](docs/architecture.md#7-compaction).

## Documentation

- [Architecture](docs/architecture.md) walks through the code and explains the trade-offs.
- [Interview walkthrough](docs/interview-walkthrough.md) has a talk track, demo steps, and questions.
- [Interview questions by topic](docs/expectations-vs-reality.md) links to answers in the architecture guide.
- [Correctness requirements](docs/design.md) states what the server promises.
- [Validation](docs/validation.md) lists what the tests check and where coverage ends.

## Build and validate

Run the full check in a Linux Amp orb with Rust 1.91.1, rustfmt, and Clippy. On a fresh orb, `bash .agents/setup` installs the toolchain. GitHub hosts the code. The repository has no CI workflow.

```sh
bash scripts/check.sh
```

The script checks formatting, runs Clippy and the Rust tests, and runs 17 scenarios against each server over TCP. See [what those tests cover](docs/validation.md).

## End-to-end demo (blocking server)

Use the blocking `kv-server` for the demo. In the first terminal, start it with a new empty data directory:

```sh
demo_dir=$(mktemp -d)
cargo run --release -p kv-store --bin kv-server -- --data-dir "$demo_dir" --bind 127.0.0.1:6379 --tenant 1 --io-timeout-ms 60000
```

Only one server can use a data directory at a time. The server prints its address once the log is ready. Type `shutdown` in its terminal to let accepted writes finish before it exits. See [storage format and options](docs/storage-format.md) and [subprocess validation](docs/validation.md).

### Connect the console

The console uses the same Rust client as the tests. It works with either server. See the [client guide](crates/client/README.md) for reply types, timeouts, and byte escapes.

The demo's `--io-timeout-ms 60000` allows a minute to type each command; the server's default idle/request deadline remains five seconds. Start the console in a second terminal:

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

You can also pipe commands into the console. `QUIT` or EOF ends the console session.

To see recovery and reconnect in one session, leave the console open, type `shutdown` in the server terminal, then restart the server with the same address and data directory. The first `GET greeting` discovers the closed connection and shows `kv (disconnected)>`. Enter `GET greeting` again. The console opens a fresh connection and reads `"hello world"`.

The [process interface](docs/interfaces.md) lists startup options, readiness output, and shutdown behavior.

<details>
<summary>Optional Tokio transport (outside the default build)</summary>

The [Tokio server](crates/tokio-server/src/transport.rs) uses async tasks for connections. It shares the configuration, decoder, memory limits, writer, and recovery code with the blocking server. The writer still syncs the file on its own thread.

Build it explicitly with `cargo build --locked -p kv-tokio-server`. It accepts the same server options. `scripts/check.sh` always validates both transports, even though ordinary `cargo build` omits Tokio. The blocking server remains the demo path.

</details>
