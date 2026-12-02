# Correctness requirements

The [architecture overview](architecture.md) explains the design and alternatives. This document states the rules the implementation preserves. The [validation guide](validation.md) separates tested behavior from remaining gaps.

## Scope and assumptions

- One node serves GET and unconditional SET over TCP, bound only to loopback.
- All local clients are trusted. Each server uses one configured tenant ID. Stored records retain their tenant IDs, and recovery rebuilds all tenants.
- Keys and values are bytes; empty is valid. The live dataset fits in RAM.
- Successful file and directory syncs must preserve data across restart or crash. Arbitrary later disk damage is outside that assumption.
- `append.aof` grows without an application cap. Compaction, rollover, format migration, authentication, replication, and automatic retries are not implemented.

The default transport uses blocking connection threads. The optional Tokio transport shares the same engine and contract; it is outside the default build. [Workspace packages](../Cargo.toml).

## API and ordering

GET returns a value, a missing result, or an error. An empty value differs from a missing key. SET replaces the value and returns OK only after its record is synced and the map is updated.

GET observes the map while holding its read lock. SET becomes visible when the writer updates the map after sync. A GET overlapping a SET may see the old or new value. A GET issued after a successful SET sees that write or a later overwrite.

Requests run in order on each connection. A worker waits for SET completion before handling the next command. Other connections can read committed values during disk sync. No map lock is held during disk or socket I/O.

Batching shares one sync among writes but does not make them a transaction. Writes to the same key keep their order, even when readers never see an intermediate value. Before acknowledgement, a crash may leave only a complete prefix of the appended records.

**Implementation:** [connection loop](../crates/kv-store/src/server.rs), [map access](../crates/kv-store/src/map.rs), [writer](../crates/kv-store/src/writer.rs).

## Ownership and completion

`Engine` owns recovery and the writer's lifetime. `Store` handles share the queue, limits, and configured tenant. Only the writer appends records or changes tenant values during normal operation.

Each queued `Job` owns its key, value, tenant handle, byte reservation, and completion callback. `Store::try_set` returns an admission decision; it does not wait for queue space or durability. On successful admission, the writer calls the callback once with the final result. The callback must not block the writer. Rejected admission does not call it.

The TCP adapters use a channel inside that callback to deliver the result to their connection worker. Dropping the receiver or disconnecting does not cancel the SET.

The OS-backed directory lock stays held through recovery and serving. A persistent `LOCK` file is not proof of ownership; the OS lock is. Orderly shutdown stops admission, releases idle connection workers, drains accepted jobs, and joins the writer. It can still wait for a stuck filesystem operation.

**Implementation:** [Engine and Store](../crates/kv-store/src/engine.rs), [Job and Writer](../crates/kv-store/src/writer.rs), [directory lock](../crates/kv-store/src/disk.rs).

## Protocol and types

The wire format is RESP2 arrays of bulk byte strings: `GET key` and `SET key value`. Command names are case-insensitive. Lengths use checked decimal parsing; delimiters are CRLF, including across partial reads. Newlines within a length-prefixed body are data.

A complete, bounded command with the wrong name or argument count receives `INVALID_REQUEST` and leaves the connection usable. Malformed or oversized framing closes the connection after an error where possible. Each complete frame and each reply has its own deadline. These deadlines do not limit an admitted SET's disk wait.

`Key` and `Value` have private boxed byte slices and checked constructors. `Command` carries the arguments needed by GET or SET. `VerifiedRecord` is constructed only after length and checksum checks. These types enforce structure, not successful persistence.

All crates forbid unsafe code. Workspace lints deny production `unwrap()` and `expect()`. Tests allow `unwrap()` where explicitly scoped. The writer checks I/O results before calling the completion callback with success.

**Implementation:** [domain and error types](../crates/kv-store/src/lib.rs), [shared RESP codec](../crates/protocol/src/lib.rs), [decoder and replies](../crates/kv-store/src/wire.rs), [record parser](../crates/kv-store/src/format.rs), [workspace lints](../Cargo.toml).

## Memory limits and batching

The reader checks lengths and reserves frame-buffer growth before allocating and reading payloads. It rejects nested arrays and caps headers and argument counts before Serde deserialization. Decoded fields borrow bytes from the frame. The server then checks field limits and reserves owned key/value copies before constructing domain types. The frame charge ends when the decoder drops; queued SETs keep the payload charge. The queue bounds waiting SET count; the shared in-flight budget bounds charged request and response bytes.

A `Reservation` releases its charge on drop. Queued SETs retain it through completion. GET returns an `Option<ReadLease>`; a present lease charges the retained value and, before encoding, its reply buffer. Both remain charged until sending ends. If the buffer does not fit, GET returns BUSY. Small status replies and bounded frame metadata are per-connection overhead. A slow reader can retain an old value without holding the map lock.

Tenant and node quotas count current key/value bytes separately from temporary reservations. The writer checks quota changes in order, including earlier accepted writes in the same batch. Overwrites replace the old value's charge. These counters do not cap total process memory: hash tables, thread stacks, and allocator overhead need headroom.

Before append, the writer prepares shared values and reserves map capacity for new keys. It then appends, flushes, syncs, publishes, and completes the requests. Publication does not need to grow the map. A detected map-integrity failure stops serving rather than reporting success.

Batching takes one job and drains already-waiting jobs up to the encoded-byte cap. It adds no timer delay. A job that does not fit stays reserved for the next batch. Defaults and valid overrides are defined in [Config](../crates/kv-store/src/config.rs); [storage limits](storage-format.md#serving-limits-and-disk-space) list their values.

**Implementation:** [Reservation](../crates/kv-store/src/budget.rs), [ReadLease](../crates/kv-store/src/engine.rs), [quota planning and batching](../crates/kv-store/src/writer.rs).

## Failure results

| Reply | Meaning |
| --- | --- |
| OK | Synced and published; a later write may already have replaced it. |
| INVALID_REQUEST or TOO_LARGE | Input was rejected before append. |
| QUOTA_EXCEEDED | Data quota or map-capacity reservation refused the write before append. |
| BUSY | Queue or temporary-byte admission refused the request before append. |
| WRITES_UNAVAILABLE | This attempt was not appended because writes are disabled or stopping. |
| OUTCOME_UNKNOWN | The attempted write may survive recovery. |

Append or sync errors disable later writes. Reads can continue from the last published map. A missing reply, timeout, or lost connection leaves the caller uncertain even if the server already finished. The client closes a failed stream so a delayed reply cannot be mistaken for a later request's result.

Retrying SET is another unconditional write and may overwrite another client's newer value. GET cannot prove which attempt committed. The client does not retry automatically.

**Implementation:** [writer errors](../crates/kv-store/src/writer.rs), [client errors](../crates/client/src/lib.rs).

## File creation and recovery

Fresh initialization requires an empty directory. A `LOCK` created by this startup is allowed; an existing `LOCK` without an AOF is an error. The server creates the file without replacing anything, syncs the file and directory, and only then serves requests. Creating a data directory also syncs its parent.

`append.aof` contains consecutive binary SET records with fixed-width, little-endian fields. The header checksum protects lengths before allocation. The record checksum covers header and payload. Native Rust layouts and pointers are never written. [Exact byte layout](storage-format.md).

Recovery reads only the AOF, checks records, and applies them in order. Later values replace earlier ones for the same tenant/key. Lowering admission limits does not discard stored data. Data above a new quota remains; writes that increase its excess are rejected. Other files are left untouched.

Only an incomplete final record is truncated. A checksum mismatch or impossible length stops startup without changing the log. Recovery syncs the file even when no tail was removed: a process crash can leave complete but unsynced records in the OS cache. A new append is not allowed until recovery sync succeeds.

Tail repair assumes acknowledged bytes survived their sync. Without a saved committed length, arbitrary truncation may look like an interrupted append. Checksums cannot detect deletion or reordering of whole valid records, and checksum collisions are possible. Missing storage is not silently replaced with an empty database. Interrupted initialization can require manual inspection.

There is one layout and no version detection, migration, or filename fallback. The [architecture Q&A](architecture.md#6-recovery) explains these limits; [future maintenance](architecture.md#7-compaction) describes compaction and rollover without implementing them.

**Implementation:** [Directory](../crates/kv-store/src/disk.rs), [record format](../crates/kv-store/src/format.rs), [replay](../crates/kv-store/src/writer.rs).

## Verification

[`scripts/check.sh`](../scripts/check.sh) runs formatting, compiler and lint checks, Rust tests, and real TCP/subprocess checks for both servers. The [validation guide](validation.md) lists the cases and gaps. Checks run in orbs; GitHub hosts the repository but runs no CI.

An [independent persistence model](persistence-model.md) separates issued bytes from synced bytes and tests deliberately wrong ordering. It is not a filesystem emulator. Process kills retain the OS cache, so restart tests alone do not prove power-loss safety. Historical performance results support design choices, not current throughput guarantees.
