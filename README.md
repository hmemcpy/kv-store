# kv-store

A small Rust key-value store with GET, SET, and persistence across restart. Current values live in memory; writes go to one binary append-only file, `append.aof`.

Start with the [architecture walkthrough](docs/architecture.md). It links each component to its code and keeps interview questions beside the relevant design choices. The [demo below](#end-to-end-demo-blocking-server) uses the blocking server and console. `cargo build` builds only those two packages.

Operational code lives in `crates/`. Correctness tests and the subprocess validator live in `tests/`. Performance comparisons are recorded in the architecture Q&A with links to Git history; benchmark code is not maintained here.

## Contract

- GET and SET use Redis's RESP2 wire format, but the server is not a full Redis implementation. Keys and values are bytes; empty differs from missing.
- OK follows file sync and the memory-map update. A later overwrite may replace the value before the reply arrives.
- Connections run commands in order. Other connections can read committed values while the writer waits for disk.
- Clients are trusted and connect only over loopback. The live dataset fits in RAM.

Durability assumes the filesystem and device honor sync. A lost reply leaves the write's outcome uncertain; the client does not retry automatically. Checksums detect damaged records, but not deletion of whole records. Recovery repairs only an incomplete final record. [Guarantees and limits](docs/design.md).

The AOF grows without a cap. There is no compaction, rollover, format migration, authentication, or replication. Use a fresh directory for the first run. Append or sync failure disables writes; GET can still read the last published map. [Omissions and possible extensions](docs/architecture.md#7-compaction).

## Documentation

- [Architecture](docs/architecture.md): contracts, ownership, request paths, recovery, compaction, limits, and improvement considerations, with inline reviewer questions and assignment quotes.
- [Expectations vs reality](docs/expectations-vs-reality.md): questions indexed by design topic.
- [Design specification](docs/design.md): invariants and correctness requirements.
- [Validation coverage](docs/validation.md): checks and their limits.

## Build and validate

GitHub hosts the repository only; there is no CI or GitHub Actions compute. Run tests at the end of implementation in an Amp orb. Install Rust 1.91.1 with rustfmt and Clippy, or run `bash .agents/setup` in a fresh Linux orb. For final validation, run:

```sh
bash scripts/check.sh
```

This checks formatting, compilation, Clippy, Rust tests, and 17 subprocess scenarios against each server, including Tokio. See [validation coverage and limits](docs/validation.md). Restart tests and the independent persistence model do not certify physical power-loss behavior.

## End-to-end demo (blocking server)

Use the blocking `kv-server` for the demo. In the first terminal, start it with a new empty data directory:

```sh
cargo run --release -p kv-store --bin kv-server -- --data-dir ./data --bind 127.0.0.1:6379 --tenant 1 --io-timeout-ms 60000
```

Run only one owner of a data directory. Type `shutdown` on the server's stdin for orderly draining. The server prints its bound address after durable initialization and recovery. See [storage format and options](docs/storage-format.md) and [subprocess validation](docs/validation.md).

### Connect the console

The standalone `kv-client` crate provides a blocking, binary-safe Rust client. Its console uses clap for options and anyhow for error context. Both server implementations use the same protocol; validation reuses this client. See [the client API and console guide](crates/client/README.md) for reply types, timeouts, error handling and byte escapes.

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
kv> QUIT
```

Commands can also come from piped stdin. `QUIT` and EOF close the client, not the server. The client never retries a write automatically; a lost acknowledgement may mean the write committed.

To check persistence, type `shutdown` in the server terminal, then rerun the same server command with the same data directory. Reconnect the console and run `GET greeting`; it should still return `"hello world"`.

The [process interface](docs/interfaces.md) lists startup options, readiness output, and shutdown behavior.

<details>
<summary>Optional Tokio transport (outside the default build)</summary>

The `kv-tokio-server` package changes only connection scheduling. Its [entry point](crates/tokio-server/src/main.rs) delegates to a private [transport module](crates/tokio-server/src/transport.rs). It uses the same configuration, decoder, byte accounting, writer, and recovery. Recovery and writer shutdown run outside the async runtime; file synchronization stays on dedicated threads.

Build it explicitly with `cargo build --locked -p kv-tokio-server`. It accepts the same server options. `scripts/check.sh` always validates both transports, even though ordinary `cargo build` omits Tokio. The blocking server remains the demo path.

</details>
