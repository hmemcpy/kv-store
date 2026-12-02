# kv-store

A small durable Rust key-value store with a separate read path, an append-only log, and online compaction. This is an implementation of the specification in [docs/design.md](docs/design.md).

**Implementation and validation are in progress.** The initial repository contains the design, shared interfaces, and build setup. Do not treat its existence or an individual passing check as completion of the specification.

## Contract

The server accepts the binary-safe RESP2 `GET key` and `SET key value` subset on trusted loopback connections. Empty keys and values are valid. A successful SET means its log record was synced and the map updated. A later overwrite may already have replaced it when the reply arrives. Missing is distinct from an empty value.

Disk durability assumes the local filesystem and device honor successful file and directory synchronization. A timeout or lost reply can mean an unknown outcome; retrying is another unconditional write. Corruption is not silently repaired. Only an incomplete active tail is repairable under the stated crash model.

The dataset fits in RAM. Authentication, distribution, replication, and huge streamed values are outside the supported baseline. See the design for quotas, disk headroom, recovery, and compaction requirements.

## Build and validate

Install Rust 1.91.1 with rustfmt and Clippy, or run `bash .agents/setup` in a fresh Linux orb. Then run:

```sh
bash scripts/check.sh
```

This command must pass compiler, formatting, lint, test, and real subprocess checks. The comparative experiments and recorded results are additional acceptance requirements; this command alone does not establish that every design decision has been validated.

The common process interface and opt-in fault controls are documented in [docs/interfaces.md](docs/interfaces.md). Fault controls must never be enabled in the normal server binary. Killing a process leaves the OS cache intact, so power-loss claims require the separate persistence model or a crash-capable storage environment.
