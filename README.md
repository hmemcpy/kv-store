# kv-store

A small durable Rust key-value store with a separate read path and one append-only file. The [server architecture](docs/architecture.md) explains the design and maps the assignment requirements to the implementation.

The main path is the blocking server and client/console. `cargo build` builds only those two packages. Only operational code lives in `crates/`; maintained tests, the subprocess validator, and the independent persistence model live in root `tests/`.

The architecture's **alternatives considered** Q&A records measured tradeoffs and the reasons for adopting or rejecting each approach. It links to historical evidence without retaining benchmark code, run guides, or timing outputs in this checkout. Current binaries have no experimental modes, fault controls, or metrics exporter.

## Contract

The server accepts the binary-safe RESP2 `GET key` and `SET key value` subset on trusted loopback connections. Empty keys and values are valid. A successful SET means its log record was synced and the map updated. A later overwrite may already have replaced it when the reply arrives. Missing is distinct from an empty value.

Disk durability assumes the local filesystem and device honor successful file and directory synchronization. A timeout or lost reply can mean an unknown outcome; retrying is another unconditional write. Checksum failures stop startup. Only an incomplete final record is repairable under the stated crash model; deletion of whole records cannot be detected.

The dataset fits in RAM. `append.aof` grows without a configured cap; overwrites retain history, and restart does not reclaim it. There is no compaction, rollover, versioning, or backward compatibility. Use a fresh data directory, not files from another layout. Physical write or sync failure disables writes; GET continues from the published map. [Offline compaction and rollover](docs/architecture.md#7-compaction) are proposed extensions, not available commands. Authentication, distribution, replication, and huge streamed values are also outside the supported baseline.

## Documentation

- [Architecture](docs/architecture.md): contracts, ownership, request paths, recovery, compaction, and limits, with inline reviewer questions and assignment quotes.
- [Expectations vs reality](docs/expectations-vs-reality.md): questions indexed by design topic.
- [Design specification](docs/design.md): invariants and correctness requirements.
- [Validation coverage](docs/validation.md): checks and their limits.

## Build and validate

GitHub hosts the repository only; there is no CI or GitHub Actions compute. Run tests at the end of implementation in an Amp orb. Install Rust 1.91.1 with rustfmt and Clippy, or run `bash .agents/setup` in a fresh Linux orb. For final validation, run:

```sh
bash scripts/check.sh
```

This runs compiler, formatting, lint, unit/integration and compile-fail tests, 16 subprocess scenarios against each server, and rejection of unsupported experiment, fault-control, and metrics flags. It uses the whole workspace, including the optional transport. No experimental binary or historical checkout is required. See [validation coverage and limits](docs/validation.md). Process kills and the persistence model do not certify physical power-loss behavior.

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

The common process interface is documented in [docs/interfaces.md](docs/interfaces.md). Neither server has fault controls or experimental modes. Killing a process leaves the OS cache intact; the separate persistence model checks possible stable-storage outcomes, not the behavior of a physical device.

<details>
<summary>Optional Tokio transport (outside the default build)</summary>

The `kv-tokio-server` package changes only connection scheduling. Its [entry point](crates/tokio-server/src/main.rs) delegates to a private [transport module](crates/tokio-server/src/transport.rs). It uses the same configuration, decoder, byte accounting, writer, and recovery. Recovery and writer shutdown run outside the async runtime; file synchronization stays on dedicated threads.

Build it explicitly with `cargo build --locked -p kv-tokio-server`. It accepts the same server options. `scripts/check.sh` always validates both transports, even though ordinary `cargo build` omits Tokio. The blocking server remains the demo path.

</details>
