# kv-store

A small durable Rust key-value store with a separate read path, an append-only log, and online compaction. This is an implementation of the specification in [docs/design.md](docs/design.md).

**The blocking and Tokio servers are implemented and pass the baseline checks. Comparative validation is still in progress.** Both TCP layers share the same parser, admission rules, writer, log, recovery, and compactor. The [comparison record](docs/comparison-matrix.md) keeps the remaining experiments explicit; passing the baseline suite does not complete that record.

## Contract

The server accepts the binary-safe RESP2 `GET key` and `SET key value` subset on trusted loopback connections. Empty keys and values are valid. A successful SET means its log record was synced and the map updated. A later overwrite may already have replaced it when the reply arrives. Missing is distinct from an empty value.

Disk durability assumes the local filesystem and device honor successful file and directory synchronization. A timeout or lost reply can mean an unknown outcome; retrying is another unconditional write. Corruption is not silently repaired. Only an incomplete active tail is repairable under the stated crash model.

The dataset fits in RAM. Authentication, distribution, replication, and huge streamed values are outside the supported baseline. See the design for quotas, disk headroom, recovery, and compaction requirements.

## Build and validate

Install Rust 1.91.1 with rustfmt and Clippy, or run `bash .agents/setup` in a fresh Linux orb. Then run:

```sh
bash scripts/check.sh
```

This runs compiler, formatting, lint, unit and compile-fail tests, all 20 subprocess scenarios against each TCP layer, the 28-row comparison correctness suite, rejection of fault controls in normal builds, and a small paired benchmark-driver check. The optional authenticated S13 alternative is deferred. The small benchmark run is a functionality check, not performance evidence. The comparison suite builds the genuine historical writer from commit `6ad7092`; use a full Git checkout, not a shallow clone.

Run either server with a new empty data directory:

```sh
cargo run --release -p kv-store --bin kv-server -- --data-dir ./data --bind 127.0.0.1:6379 --tenant 1
# Or use the same storage engine with Tokio connections:
cargo run --release -p kv-tokio-server --bin kv-tokio-server -- --data-dir ./data --bind 127.0.0.1:6379 --tenant 1
```

Run only one owner of a data directory. Type `shutdown` on the server's stdin for orderly draining. The server prints its bound address after durable initialization and recovery. See [storage format and options](docs/storage-format.md), [subprocess validation](docs/validation.md), and [benchmark method](docs/benchmarks.md).

The common process interface and opt-in fault controls are documented in [docs/interfaces.md](docs/interfaces.md). Fault controls must never be enabled in the normal server binary. Killing a process leaves the OS cache intact, so power-loss claims require the separate persistence model or a crash-capable storage environment.
