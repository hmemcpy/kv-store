# Correctness requirements

These are the rules the server promises to follow. See [why it works this way](architecture.md) and [what the tests cover](validation.md).

## Scope and assumptions

- One node serves GET and unconditional SET over TCP, bound only to loopback.
- All local clients are trusted. Each server uses one configured tenant ID. Stored records retain their tenant IDs, and recovery loads the configured tenant's map while counting other tenants' live bytes toward the node quota.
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

`Engine` recovers the store, starts the writer, and stops it at shutdown. Connections get a `Store` handle for the configured tenant. The handles share the queue and limits. While the server runs, only the writer appends records and changes values.

A `QueuedSet` owns its key, value, memory reservation, and callback. `Store::try_set` returns immediately with either acceptance or rejection. If `try_set` rejects a SET, it skips the callback. Once a SET is queued, the writer calls the callback with the result, even if a later batch check rejects the SET. The callback must return without blocking the writer. The writer turns SETs that pass the batch checks into `WriteJob` values for append and sync.

The TCP adapters use a channel inside that callback to deliver the result to their connection worker. Dropping the receiver or disconnecting does not cancel the SET.

The OS-backed directory lock stays held through recovery and serving. A persistent `LOCK` file is not proof of ownership; the OS lock is. Orderly shutdown stops admission, releases idle connection workers, drains accepted jobs, and joins the writer. It can still wait for a stuck filesystem operation.

**Implementation:** [Engine and Store](../crates/kv-store/src/engine.rs), [QueuedSet, WriteJob, and Writer](../crates/kv-store/src/writer.rs), [directory lock](../crates/kv-store/src/disk.rs).

## Protocol and types

The wire format is RESP2 arrays of bulk byte strings: `GET key` and `SET key value`. Command names are case-insensitive. Lengths use checked decimal parsing; delimiters are CRLF, including across partial reads. Newlines within a length-prefixed body are data.

A complete, bounded command with the wrong name or argument count receives `INVALID_REQUEST` and leaves the connection usable. Malformed or oversized framing closes the connection after an error where possible. Each complete frame and each reply has its own deadline. These deadlines do not limit an admitted SET's disk wait.

`Key` and `Value` have private boxed byte slices and checked constructors. `Command` carries the arguments needed by GET or SET. `VerifiedRecord` is constructed only after length and checksum checks. These types enforce structure, not successful persistence.

All crates forbid unsafe code. Workspace lints deny production `unwrap()` and `expect()`. Tests allow `unwrap()` where explicitly scoped. The writer checks I/O results before calling the completion callback with success.

**Implementation:** [domain and error types](../crates/kv-store/src/lib.rs), [shared RESP codec](../crates/protocol/src/lib.rs), [decoder and replies](../crates/kv-store/src/wire.rs), [record parser](../crates/kv-store/src/format.rs), [workspace lints](../Cargo.toml).

## Memory limits and batching

Before reading a payload, the reader checks the lengths and reserves space for the frame against the shared in-flight budget. It caps header length and argument count, rejects nested arrays, and reads each bulk payload directly into its own buffer. Once the frame finishes, the server checks the field limits and moves the key and value out without copying them a second time. For a GET, the reservation is released with the decoder; for a SET, the reservation shrinks to the key and value bytes and travels with the queued write until completion. The queue limits how many SETs can wait, and the in-flight budget limits the temporary bytes the server counts.

A `Reservation` returns its bytes to the budget when dropped. Queued SETs keep a reservation through completion. A GET that finds a value returns a `ReadLease`, which holds the shared value and its byte reservation until sending finishes. Status and error replies use static byte slices, and value replies write the bulk header, shared value bytes, and trailer with vectored I/O without allocating a second copy. Small frame metadata adds a fixed amount of overhead per connection. A slow reader can keep old bytes alive after an overwrite without holding the map lock.

Tenant and node quotas track current key and value bytes. The writer checks each change in order, including earlier accepted changes in the batch. An overwrite replaces the old value's charge. Hash tables, thread stacks, and the allocator use additional memory.

The writer makes shared values and reserves map space for new keys before appending. It encodes the batch into a reusable buffer, writes it to the log, syncs the file, and moves the entries into the map before reporting success. The map already has room for the new entries. If the writer finds a poisoned map lock, the server stops.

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

Append or sync errors disable later writes. Reads can continue from the last published map. A SET with no complete reply may have finished on the server. The client closes a failed stream so a delayed reply cannot be mistaken for a later request's result.

Retrying SET is another unconditional write and may overwrite another client's newer value. GET cannot prove which attempt committed. The client never resends a failed command. In a terminal, `kv-cli` tries a fresh connection when the user enters the next GET or SET.

**Implementation:** [writer errors](../crates/kv-store/src/writer.rs), [client errors](../crates/client/src/lib.rs).

## File creation and recovery

Fresh initialization requires an empty directory. A `LOCK` created by this startup is allowed; an existing `LOCK` without an AOF is an error. The server creates the file without replacing anything, syncs the file and directory, and only then serves requests. Creating a data directory also syncs its parent.

`append.aof` contains consecutive binary SET records with fixed-width, little-endian fields. The header checksum protects lengths before allocation. The record checksum covers header and payload. Native Rust layouts and pointers are never written. [Exact byte layout](storage-format.md).

Recovery reads only the AOF, checks records, and applies them in order. Later values replace earlier ones for the same tenant/key. Lowering admission limits does not discard stored data. Data above a new quota remains; writes that increase its excess are rejected. Other files are left untouched.

Recovery truncates an incomplete last record. A bad checksum or impossible length stops startup and leaves the log untouched. A process crash can leave whole unsynced records in the OS cache, so recovery syncs the file even when it had nothing to trim. The server only starts accepting writes after that sync succeeds. See [what to do when recovery refuses the log](storage-format.md#when-recovery-refuses-the-log).

Tail repair assumes acknowledged bytes survived their sync. Without a saved committed length, arbitrary truncation may look like an interrupted append. Checksums cannot detect deletion or reordering of whole valid records, and checksum collisions are possible. Missing storage is not silently replaced with an empty database. Interrupted initialization can require manual inspection.

There is one layout and no version detection, migration, or filename fallback. The [architecture Q&A](architecture.md#6-recovery) explains these limits; [future maintenance](architecture.md#7-compaction) describes compaction and rollover without implementing them.

**Implementation:** [Directory](../crates/kv-store/src/disk.rs), [record format](../crates/kv-store/src/format.rs), [replay](../crates/kv-store/src/writer.rs).

## Verification

[`scripts/check.sh`](../scripts/check.sh) runs formatting, compiler and lint checks, Rust tests, and real TCP/subprocess checks for both servers. The [validation guide](validation.md) lists the cases and gaps. Checks run in orbs; GitHub hosts the repository but runs no CI.

The [persistence model](persistence-model.md) tracks bytes written and bytes synced. It shows what can go wrong when those steps are out of order. A process kill leaves the OS cache intact, so a restart test checks less than a power-loss test. The performance numbers describe the revisions and workloads tested.
