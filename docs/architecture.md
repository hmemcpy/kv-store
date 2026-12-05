# KV Store Architecture & Design

**`kv-store` keeps current values in memory and persists writes in one binary append-only file (`append.aof`). `SET` returns `OK` only after the record is appended, synced to disk, and published to the in-memory map.**

The default server ([`kv-server`](../crates/kv-store/src/server.rs)) uses blocking TCP connection threads. One dedicated writer thread orders writes and shares disk syncs across already-waiting requests. `GET` reads the in-memory map directly, so readers on other connections still see the previous committed value while a `SET` waits for disk.

This document covers the assignment design areas in plain English, with inline snippets from the implementation and Q&A on alternatives considered.

---

## 1. Requirements, assumptions, and wire contract

- **Scope:** Single node, trusted local clients over loopback (`127.0.0.1` / `::1`), dataset fits in RAM, persistence across clean restart or crash.
- **API:** Unconditional `SET <key> <value>` and `GET <key>` over Redis RESP2 arrays of bulk byte strings. Keys and values are arbitrary bytes; an empty value (`$0\r\n\r\n`) is distinct from a missing key (`$-1\r\n`).
- **Ordering:** Commands on a single connection run in order. A `GET` after a successful `SET` sees that value or a later overwrite; a `GET` overlapping a `SET` may see either the old or new value.
- **Durability assumption:** The filesystem and storage device honor file (`fdatasync`/`fsync`) and directory syncs. Arbitrary later disk corruption or silent deletion of whole records is outside that assumption.
- **Single configured tenant:** Every connection uses the server's configured `--tenant` ID. Records on disk store their tenant ID; recovery loads the configured tenant's map and counts other tenants' live bytes toward the node quota without keeping their values in RAM.
- **Deliberate omissions:** `append.aof` grows with every write. Compaction, file rollover, format versioning/migration, authentication, replication, and automatic retries are not implemented.

| Command | Wire request | Wire reply |
| --- | --- | --- |
| `SET <key> <value>` | `*3\r\n$3\r\nSET\r\n$<k>\r\n<key>\r\n$<v>\r\n<val>\r\n` | `+OK\r\n` or `-ERR <CODE>\r\n` |
| `GET <key>` | `*2\r\n$3\r\nGET\r\n$<k>\r\n<key>\r\n` | `$<v>\r\n<val>\r\n`, `$-1\r\n` (missing), or `-ERR <CODE>\r\n` |

Command names are case-insensitive. A complete, bounded command with an unknown name or wrong argument count receives `-ERR INVALID_REQUEST` and keeps the connection open. Malformed or oversized framing closes the connection after an error reply where possible.

### Q&A: protocol and framing

**Why RESP2 instead of a text line protocol?**
Each argument is length-prefixed, so arbitrary binary bytes, NULs, and newlines need no escaping. In an earlier comparison, a hex-encoded line format sent more bytes and was slower on large values ([protocol comparison][transport-study]).

**Why a direct codec instead of Serde?**
The wire format only has two request shapes (`GET`, `SET`) and three reply shapes (`OK`, bulk/null `VALUE`, `ERROR`). Direct `encode`/`decode` methods in [`crates/protocol/src/lib.rs`](../crates/protocol/src/lib.rs) take a few dozen lines with zero external dependencies. An earlier version used a custom Serde serializer/deserializer, which added hundreds of lines of trait plumbing without being generic.

**How does framing avoid over-reading pipelined commands and double-buffering?**
Both servers and [`kv-client`](../crates/client/src/lib.rs) wrap sockets in `BufReader` and pass slices straight into [`FrameReader::feed`](../crates/protocol/src/framing.rs). `feed` scans headers up to `\r\n`, checks bounds (64-byte header cap, 8-argument cap, `--max-request-bytes`, and the shared in-flight budget) *before* allocating, reads each bulk payload directly into its own `Vec<u8>`, and stops at the exact frame boundary so pipelined commands remain in `BufReader`. When a `SET` finishes decoding, key and value buffers move into `Key`/`Value` with no second copy, and the reservation shrinks from the framed size to `key.len() + value.len()`.

**Is this more than the assignment asked for?**
Yes—an in-memory map and single command loop would also fit the open-ended brief. Durable acknowledgements and non-blocking reads during disk sync account for most of the extra code.

---

## 2. High-level architecture and data structures

```mermaid
flowchart LR
    Client["Client (RESP2 over loopback TCP)"]
    Conn["Connection worker\n(BufReader + Decoder + SetWaiter)"]
    Map["Tenant index\nRwLock<HashMap<Key, Arc<Value>>>"]
    Queue["Bounded queue\nmpsc::sync_channel"]
    Writer["Single Writer thread\n(batch, quota, append_buf, fdatasync)"]
    Disk["append.aof + OS LOCK"]

    Client <-->|"GET / vectored reply"| Conn
    Conn -->|"GET: short read lock + ReadLease"| Map
    Conn -->|"SET: try_set (non-blocking)"| Queue
    Queue --> Writer
    Writer -->|"1. write_all + sync_data"| Disk
    Writer -->|"2. short write lock publish"| Map
    Writer -.->|"3. completion callback"| Conn
```

| Component | File | Responsibility |
| --- | --- | --- |
| Connection worker | [`server.rs`](../crates/kv-store/src/server.rs) | Reads frames via `Decoder`, runs `GET`, submits `SET` via `SetWaiter`, sends replies. |
| Wire decoder & replies | [`wire.rs`](../crates/kv-store/src/wire.rs) | Wraps `FrameReader` with `Reservation`; writes static status slices and vectored `GET` bodies. |
| `Engine` & `Store` | [`engine.rs`](../crates/kv-store/src/engine.rs) | Owns the OS `Directory` lock and writer thread; hands cloneable `Store` handles to connections. |
| `Writer` | [`writer.rs`](../crates/kv-store/src/writer.rs) | Drains queued `SET`s into batches, enforces quotas, appends, syncs, publishes, and invokes callbacks. |
| `Tenant` index | [`map.rs`](../crates/kv-store/src/map.rs) | Holds `RwLock<HashMap<Key, Arc<Value>>>` for the configured tenant. |
| `Budget` & `Reservation` | [`budget.rs`](../crates/kv-store/src/budget.rs) | Shared `AtomicU64` in-flight byte cap; RAII drop automatically releases reserved bytes. |
| `Directory` & record format | [`disk.rs`](../crates/kv-store/src/disk.rs), [`format.rs`](../crates/kv-store/src/format.rs) | Exclusive OS lock, durable creation, CRC-32C framing, replay, and incomplete-tail truncation. |

Key domain types ([`crates/kv-store/src/lib.rs`](../crates/kv-store/src/lib.rs)) wrap private `Box<[u8]>` slices with checked constructors (`Key`, `Value`), and temporary memory charges use RAII so early exits cannot leak budget:

```rust
// Shared between Store (readers) and the single Writer thread (engine.rs)
pub(crate) struct Shared {
    pub(crate) config: Config,
    pub(crate) tenant: Tenant,            // RwLock<HashMap<Key, Arc<Value>>>
    pub(crate) stop: StopSignal,          // AtomicBool + direct wakeup callback
    pub(crate) writes_disabled: AtomicBool, // fail-closed flag after disk error
}

// Holds a charge against the shared in-flight byte budget until dropped (budget.rs)
pub struct Reservation {
    budget: Arc<Budget>,
    reserved_bytes: u64,
}
impl Drop for Reservation {
    fn drop(&mut self) {
        self.budget.reserved_bytes.fetch_sub(self.reserved_bytes, Relaxed);
    }
}
```

### Q&A: data structures

**Why `HashMap<Key, Arc<Value>>` behind an `RwLock`?**
`GET` only needs exact-key lookup, not ordered range scans. Replacing the `RwLock` with a `Mutex` raised read-heavy `GET` p99 by 84% at 64 clients in earlier trials, and copying the whole map on update hurt write latency ([map comparisons][core-study]).

**Is the hash table the read bottleneck?**
In an earlier microbenchmark, a cache-hot lookup took ~0.25 µs (0.7 µs cold at 1M keys), whereas a full loopback `GET` round trip took ~37 µs—most time is in the kernel and socket path, not hashing. Under 8-thread contention the shared `RwLock` and single atomic counter became the bottleneck before the hash table did, yet end-to-end TCP still topped out around 1M GETs/s on the 4-core VM, so the simpler unsharded map stayed ([read paths][throughput-study]).

**Why `Box<[u8]>` instead of `Vec<u8>`?**
Keys and values are immutable once constructed. Dropping the unused `capacity` word shrinks each wrapper from 24 to 16 bytes on 64-bit platforms (~5.8% lower peak memory in a 65k-entry test), and converting an exact-capacity `Vec<u8>` from `FrameReader` via `into_boxed_slice()` is an O(1) move ([immutability study][immutability-study]).

**What happens when the hash map grows?**
`Writer::plan` calls `try_reserve(new_keys)` under the write lock *before* disk I/O so publication after sync cannot fail with OOM. A resize can briefly pause concurrent readers (measured ~98 ms at 1M keys on the test VM); incremental rehashing would be needed if tail-latency pauses during huge growth mattered.

---

## 3. SET commit path and concurrency control

For `SET greeting "hello"`:

1. **Read and enqueue:** `Decoder` checks limits, reserves frame bytes, reads key/value straight into owned `Vec<u8>`s, and shrinks the reservation to payload bytes. `Store::try_set` enqueues a `QueuedSet` onto the bounded `mpsc::sync_channel` without blocking (returning `BUSY` immediately if full). Each blocking connection reuses one completion channel (`SetWaiter`) across sequential `SET`s while transferring sole sender ownership to the callback so a writer panic cannot deadlock.
2. **Batch and plan:** `Writer::run` blocks on `rx.recv()` for one `QueuedSet`, then non-blockingly drains already-waiting jobs with `rx.try_recv()` up to `--batch-bytes` (no timer delay). `Writer::plan` evaluates tenant and node quotas in exact arrival order (accounting for earlier writes to the same key in the same batch) and pre-reserves map capacity for new keys. If `try_reserve` fails under memory pressure, existing-key overwrites that need no new slots still proceed.
3. **Append and sync:** Accepted `WriteJob`s are encoded into a reusable `append_buffer` (which grows up to `--batch-bytes` during encoding and is trimmed back to 64 KiB afterward), written to `append.aof` in one `write_all`, and durably flushed with `File::sync_data()` (`fdatasync`).
4. **Publish:** Under a short write lock, `Writer::publish` moves each `(Key, Arc<Value>)` directly into the map and drops its `Reservation`—no map lock is ever held during disk or socket I/O.
5. **Reply:** Only after publish succeeds does the writer invoke each completion callback with `Ok(())`. The connection writes `+OK\r\n` before decoding its next command.

```rust
// Core ordering in Writer::process (writer.rs)
let outcome = self.append().and_then(|()| {
    self.sync_log().map_err(|()| WriteError::OutcomeUnknown)?;
    if !self.publish() {
        return Err(WriteError::OutcomeUnknown);
    }
    self.tenant_live_bytes = plan.tenant_live_bytes;
    self.node_live_bytes = plan.node_live_bytes;
    Ok(())
});
// On error, release keys/values/reservations before notifying callers
for WriteJob { key, value, reservation, on_complete } in self.ready_writes.drain(..) {
    drop((key, value, reservation));
    self.pending_callbacks.push(on_complete);
}
for on_complete in self.pending_callbacks.drain(..) {
    notify_caller(on_complete, outcome);
}
```

Batching shares one sync, not a transaction: a crash before `+OK` may leave any complete prefix of the batch on disk. Two writes to the same key in one batch keep their exact order even if readers only observe the final value.

### Q&A: write coordination

**Why a dedicated writer thread instead of a mutex around the log?**
In earlier benchmarks, a log mutex was 14.8% faster with a single client, but lost ~87–88% of throughput at 64 clients because it grouped ~3 records per sync versus ~38–39 with the writer thread ([writer comparison][core-study]).

**Why not wait a couple milliseconds to fill larger batches?**
Adding a 2 ms batching delay hurt `SET` p99 latency across sparse, burst, and sustained tests. Draining only already-queued requests amortizes syncs under load with zero added delay when traffic is light ([batching trials][core-study]).

**Why not reply `OK` before `fdatasync`, or publish before sync?**
Either would violate the contract: a crash could lose an acknowledged write or let a `GET` observe data that disappears after restart.

**What does one sync cost, and would `mmap` help?**
On the test VM, appending a small record took ~0.7 µs, while `fdatasync` on a growing file took ~406 µs (~100 µs inside a pre-sized file because metadata/block allocation is avoided). Memory-mapped `msync` was similar or slower (~443 µs at 4 KiB, ~1,851 µs at 1 MiB) and turns I/O errors into signals instead of `io::Error`s we can report cleanly ([sync methods][throughput-study]).

**Can one connection execute pipelined commands concurrently?**
No—waiting for a `SET` to finish before handling the next command on that connection guarantees session order (`SET k v` followed by `GET k` on the same socket sees `v` or a later overwrite). Grouping consecutive pipelined `SET`s on one connection is a documented deferred optimization (see §9).

---

## 4. GET read path

`Store::get` takes a short read lock, reserves `value.len()` bytes against the shared in-flight budget, clones the `Arc<Value>`, and releases the lock before any socket I/O. The returned `ReadLease` keeps the value alive and charged until the socket write completes—so a slow reader never blocks an overwrite or holds the map lock, and `Reply::write_to` streams the bulk header, `lease.as_bytes()`, and `\r\n` directly with vectored I/O (`write_vectored`):

```rust
// Tenant::get (map.rs) — no value copy under the read lock
pub(crate) fn get(&self, key: &Key, reservation: &mut Reservation) -> Result<Option<SharedValue>, ReadError> {
    let entries = self.entries.read().map_err(|_| ReadError::Unavailable)?;
    let Some(value) = entries.get(key.as_bytes()) else { return Ok(None); };
    reservation.add(value.as_bytes().len()).map_err(|_| ReadError::Busy)?;
    Ok(Some(value.clone()))
}

// Reply::write_to (wire.rs) — static status slices, vectored bulk values
ReplyWire::Static(bytes) => out.write_all(bytes),
ReplyWire::Bulk { header, body } => {
    let mut slices = [
        IoSlice::new(header.as_bytes()), // stack-allocated "$<len>\r\n"
        IoSlice::new(body),              // Arc<Value> bytes, no app-level reply copy
        IoSlice::new(b"\r\n"),
    ];
    // loop out.write_vectored + IoSlice::advance_slices until drained
}
```

### Q&A: reads

**Why share `Arc<Value>` instead of copying under the read lock?**
Copying a 1 MiB value under the read lock raised lock hold time from 0.39 µs to 143 µs per `GET` in earlier measurements ([value-sharing trials][core-study]). Combining `Arc<Value>` with vectored writes eliminates both the copy under the lock and the application-level reply encoding buffer (halving the per-`GET` in-flight budget needed for a large value, though the kernel still copies from user space into socket buffers).

**Why a separate `ReadError` instead of reusing `Rejection`?**
`Store::get` can only fail with `ReadError::Busy` (in-flight budget exceeded) or `ReadError::Unavailable` (server stopping or poisoned map lock). Separating it ensures a `GET` racing with orderly shutdown closes cleanly instead of replying `-ERR WRITES_UNAVAILABLE`.

---

## 5. Storage format, recovery, and durability

The data directory contains two files:
- **`LOCK`:** Persistent file used for an exclusive OS file lock (`File::try_lock`). Presence of the file alone does not prove ownership; the OS lock does.
- **`append.aof`:** Consecutive binary `SET` records starting at byte 0 (unversioned, little-endian, CRC-32C Castagnoli).

| Byte offset | Field |
| ---: | --- |
| `0` | `u64` tenant ID |
| `8` | `u32` key length (format max: 1 MiB) |
| `12` | `u32` value length (format max: 64 MiB) |
| `16` | `u32` header CRC-32C (bytes `0..16`) |
| `20` | key bytes, immediately followed by value bytes |
| `20 + k + v` | `u32` full-record CRC-32C (bytes `0..20 + k + v`, chained from the header CRC state) |

Each record adds 24 bytes of framing overhead.

### Initialization and recovery (`Directory::recover`)

1. **Fresh directory:** Requires an empty directory. Creating the directory syncs its parent; a newly created `LOCK` is allowed, but a pre-existing `LOCK` or unrelated files without `append.aof` stop startup (preventing silent reset of an existing store). Creating `append.aof` uses `create_new(true)` and syncs both the file and directory before serving.
2. **Replay:** Reads `append.aof` sequentially (64 KiB `BufReader`), checking the header CRC before allocating for key/value and the full-record CRC before applying. Later records overwrite earlier ones. Only the configured tenant's map stays in memory; other tenants' live bytes are counted toward `node_quota` and discarded when replay ends. Lowering limits between restarts never discards stored data—over-quota data stays readable, while writes that increase excess are rejected.
3. **Tail repair vs. corruption:** An incomplete final header or short payload after a valid header is truncated (`set_len`) back to the last complete record. A bad checksum or out-of-bounds length stops startup and leaves the file untouched.
4. **Sync before serving:** Recovery always calls `file.sync_all()` and `dir.sync_all()` before accepting requests—even when nothing was trimmed—because a killed process can leave complete unsynced records in the OS page cache.

**Manual recovery when startup refuses a corrupt log:** Prefer restoring a backup. If you accept losing writes from the damaged record onward (potentially including acknowledged writes), stop any server using the directory, copy the directory, scan records from byte 0 using the table above, truncate the copy at the end of the last valid record, and start the server on the copy.

### Q&A: storage safety

**Why two checksums?**
The header checksum validates lengths *before* allocating key/value buffers; the trailing checksum validates the full record. In earlier measurements, byte-at-a-time CRC-32C ran at ~0.50 GB/s (~85% of CPU on 256 KiB `SET`s), while 8-byte slicing reached 1.96 GB/s and hardware `crc32c` reached 30 GB/s—speeding up large-record replay, though small-record replay remained dominated by allocation and hashing ([checksum speed][throughput-study]).

**What damage can go undetected?**
There is no separate committed-length manifest. Whole-record deletion, reordering of valid records, or clean truncation at an earlier record boundary can look valid to replay, and CRC-32C is not cryptographic.

---

## 6. Error handling and failure semantics

| Reply | Meaning | Connection state |
| --- | --- | --- |
| `+OK` | Synced to disk and published in memory (a later write may already have overwritten it). | Open |
| `-ERR INVALID_REQUEST` | Unsupported command/arity (open) or malformed RESP framing (closed). | Open / Closed |
| `-ERR TOO_LARGE` | Request, key, value, or record exceeds configured limits before append. | Closed |
| `-ERR QUOTA_EXCEEDED` | Tenant/node logical byte quota or map-capacity reservation refused the write before append. | Open |
| `-ERR BUSY` | Queue full or shared in-flight byte budget exceeded before append. | Open (or closed mid-frame) |
| `-ERR WRITES_UNAVAILABLE` | Write refused before append because writes are disabled or stopping. | Open |
| `-ERR OUTCOME_UNKNOWN` | Append, sync, or publication failed; the write may survive recovery. | Open |

- **Fail-closed writes, live reads:** Any append or sync failure sets `disabled = true`, returning `OUTCOME_UNKNOWN` for the affected batch and `WRITES_UNAVAILABLE` for subsequent `SET`s while `GET` continues serving the last published map. A poisoned map lock triggers `StopSignal` and shuts the server down.
- **No automatic retries:** A definite rejection guarantees nothing reached the log, whereas `OUTCOME_UNKNOWN`, a timeout, or a lost reply means the write may have committed. Resending an unconditional `SET` can overwrite another client's newer value, so [`kv-client`](../crates/client/src/lib.rs) closes any failed stream and never resends. In a terminal, `kv-cli` reconnects only when the user enters the next command.

---

## 7. Performance, resource limits, and process interface

| Option | Default | What it limits |
| --- | ---: | --- |
| `--data-dir DIR` | *(required)* | Directory holding `append.aof` and `LOCK` |
| `--bind IP:PORT` | `127.0.0.1:0` | Loopback bind address (`0` picks a free port) |
| `--tenant N` | `1` | Tenant ID served by all connections |
| `--max-connections` | `128` | Simultaneous active TCP connections |
| `--queue-capacity` | `128` | `SET`s waiting for the writer thread |
| `--max-key-bytes` | `1 KiB` | Max key bytes in a new `SET` (`GET` allows up to 1 MiB format max) |
| `--max-value-bytes` | `1 MiB` | Max value bytes in a new `SET` (format max: 64 MiB) |
| `--max-request-bytes` | `1 MiB + 2 KiB` | Max total RESP bytes in one request |
| `--inflight-bytes` | `64 MiB` | Shared byte budget for active frames, queued `SET`s, and `ReadLease`s |
| `--tenant-quota-bytes` | `512 MiB` | Current key + value bytes for the tenant |
| `--node-quota-bytes` | `512 MiB` | Current key + value bytes across all tenants in the log |
| `--batch-bytes` | `4 MiB` | Max encoded record bytes per sync (must fit one maximum legal `SET`) |
| `--io-timeout-ms` | `5000` | Per-frame read and per-reply write deadline (does not bound disk sync) |

- **Quotas are not a total process-memory cap:** `--tenant-quota-bytes`, `--node-quota-bytes`, and `--inflight-bytes` track logical key/value and temporary payload bytes only. Hash table overhead, thread stacks, allocator/entry metadata, per-connection 4 KiB read buffers, and `Writer::append_buffer` (which grows up to `--batch-bytes` while encoding a batch before trimming back to 64 KiB) use additional process memory.
- **Config separation:** [`Config`](../crates/kv-store/src/config.rs) is a plain struct (`Config::new(data_dir)`) validated by `Config::validate()`; CLI parsing uses a private `clap` wrapper (`Config::parse`). Invalid options exit with status 2 before touching storage; fatal startup/runtime errors exit with status 1.
- **Readiness & shutdown:** After recovery and durable initialization, the server prints `LISTENING IP:PORT` to stdout. Sending `shutdown` on stdin stops admission, wakes the blocking listener directly via `StopSignal` (no polling loop), shuts down idle connection reads, drains accepted writes, and exits with status 0. Closing stdin alone leaves the server running; `SIGINT`/`SIGTERM` terminate without draining.
- **Connection cleanup:** Each blocking worker tracks an `ActiveConnectionGuard` counter and calls `socket.shutdown(Shutdown::Both)` on exit, so clients see immediate EOF and freed connection slots without waiting for the accept loop to reap finished threads.

### Q&A: limits and transports

**Why limit both queue length and in-flight bytes?**
A small queue can still hold huge values: with 112 large-value clients, count-only admission held ~112 MiB while the 64 MiB byte budget capped reservations at ~63 MiB ([admission comparison][core-study]).

**What are the internal buffer sizes?**
A 4 KiB `BufReader` per connection, a 64 KiB `BufReader` for log recovery, and a reusable `Writer::append_buffer` (which temporarily grows up to `--batch-bytes` while encoding a batch and trims back to 64 KiB afterward). Both the listener and the writer block when idle with no polling timers.

<details>
<summary>Optional Tokio transport (`crates/tokio-server`)</summary>

[`crates/tokio-server`](../crates/tokio-server/src/transport.rs) runs async connection tasks over the same `Engine`, `Store`, `Decoder`, `ReplyWire`, and shared shutdown/disconnect helpers; disk sync still runs on the dedicated writer thread. In earlier tests, Tokio cut thread count for 128 idle connections (~11 vs. ~132 threads), while the blocking server had higher `GET` throughput on the 4-core VM (~0.92M vs. ~0.29M GETs/s at 256 connections, with both around 0.13–0.14M SETs/s) ([transport comparison][tokio-study], [throughput record][throughput-study]).

</details>

---

## 8. Testing and validation

`bash scripts/check.sh` runs formatting, compiler/Clippy checks (`#![forbid(unsafe_code)]`, `unwrap_used = "deny"`, `expect_used = "deny"` in production code), Rust unit/integration/doc tests, and 17 TCP/subprocess scenarios in [`tests/validation`](../tests/validation/src/main.rs) against both servers:

- **Protocol & admission:** `protocol`, `request-limits`, `configuration`, `connection-limit`, `slow-reader`, `inflight-limit`, `quota-order`.
- **Ordering & client errors:** `visibility-and-session-order`, `lost-replies`, plus `kv-client` / `kv-cli` unit tests verifying no-retry and interactive reconnect.
- **Ownership, durability, & recovery:** `ownership`, `graceful-shutdown`, `process-crash` (`SIGKILL`), `io-failures` (`EFBIG` partial append), `corruption-and-truncation` (bad checksums/lengths refused; every incomplete tail length trimmed), `recovery-and-limits`, `append-history`, and `sync-order` (Linux `LD_PRELOAD` shim verifying real `fdatasync`/dir-sync order, holding a sync to prove uncommitted values stay invisible, and injecting a failed sync).
- **Persistence & history model ([`tests/persistence-model`](../tests/persistence-model/src/lib.rs)):** Explores every crash byte-prefix between last sync and last write (including unsynced tail repair and restart without sync) and checks linearizability of client histories with uncertain outcomes.

**Coverage limits:** `sync-order` requires Linux and does not inject failed directory or recovery syncs; `io-failures` tests `EFBIG` rather than `ENOSPC`; process kills leave the OS page cache intact, so true power-loss durability still requires device-level testing.

---

## 9. Omissions and extensions

- **Log compaction (highest priority for production):**
  - *Offline:* Hold `LOCK`, replay `append.aof`, write latest live values to a temp file, `fsync` it, atomically `rename` over `append.aof`, and `fsync` the directory.
  - *Online:* Snapshot the map while retaining concurrent writes in a new segment, then atomically switch under writer coordination.
  - Earlier overwrite-heavy trials showed keeping full history used 20–25× more disk space and took 165–178 ms to replay vs. 4.7–7.2 ms with compaction ([compaction trials][storage-study]).
- **Log rollover:** Cap per-file size by syncing the active segment, creating/syncing the next, and recording the manifest durably before switching.
- **Security & replication:** Untrusted clients need TLS, authentication, and per-connection tenant binding. Replication requires choosing a quorum/acknowledgement contract (e.g., Raft or primary-backup).
- **Deferred small improvements:**
  1. *Wait out FD exhaustion (`EMFILE`/`ENFILE`):* Back off 50 ms on accept instead of exiting, rate-limiting stderr logs.
  2. *Reject impossibly small byte limits at startup:* Refuse `--max-request-bytes` or `--inflight-bytes` below `Request::Get(b"").encoded_len()` (19 bytes).
  3. *Share one sync across pipelined `SET`s on one connection:* Keep draining complete buffered `SET` frames from the same socket before waiting; a prototype cut a 16-`SET` pipeline from ~7.8 ms to ~1.0 ms ([throughput record][throughput-study]), deferred because it changes queue-full and shutdown drain behavior.

---

## 10. Coverage map to the assignment PDF

| PDF topic | Section | Key source files |
| --- | --- | --- |
| 1. Requirements and assumptions | §1 | [`config.rs`](../crates/kv-store/src/config.rs) |
| 2. High-level architecture | §2 | [`engine.rs`](../crates/kv-store/src/engine.rs), [`server.rs`](../crates/kv-store/src/server.rs) |
| 3. Clients and protocol | §1 | [`protocol/src/lib.rs`](../crates/protocol/src/lib.rs), [`framing.rs`](../crates/protocol/src/framing.rs), [`wire.rs`](../crates/kv-store/src/wire.rs), [`client/src/lib.rs`](../crates/client/src/lib.rs) |
| 4. Data structures | §2, §4 | [`map.rs`](../crates/kv-store/src/map.rs), [`kv-store/src/lib.rs`](../crates/kv-store/src/lib.rs), [`budget.rs`](../crates/kv-store/src/budget.rs) |
| 5. Storage and durability | §3, §5 | [`writer.rs`](../crates/kv-store/src/writer.rs), [`disk.rs`](../crates/kv-store/src/disk.rs), [`format.rs`](../crates/kv-store/src/format.rs) |
| 6. Concurrency control | §3, §4 | [`writer.rs`](../crates/kv-store/src/writer.rs), [`map.rs`](../crates/kv-store/src/map.rs), [`engine.rs`](../crates/kv-store/src/engine.rs) |
| 7. Error handling | §6 | [`kv-store/src/lib.rs`](../crates/kv-store/src/lib.rs), [`writer.rs`](../crates/kv-store/src/writer.rs), [`client/src/lib.rs`](../crates/client/src/lib.rs) |
| 8. Performance and limits | §7 (and inline Q&A) | [`config.rs`](../crates/kv-store/src/config.rs), [`budget.rs`](../crates/kv-store/src/budget.rs) |
| 9. Testing | §8 | [`scripts/check.sh`](../scripts/check.sh), [`tests/validation`](../tests/validation/src/main.rs), [`tests/persistence-model`](../tests/persistence-model/src/lib.rs) |
| 10. Extensions (optional) | §9 | Compaction, rollover, auth, replication, pipelining |

[core-study]: https://github.com/hmemcpy/kv-store/blob/19c58319a6da99b8634797ac86e9e78c1a4fb887/docs/core-sweeps.md
[transport-study]: https://github.com/hmemcpy/kv-store/blob/19c58319a6da99b8634797ac86e9e78c1a4fb887/docs/transport-experiments.md
[immutability-study]: https://github.com/hmemcpy/kv-store/blob/19c58319a6da99b8634797ac86e9e78c1a4fb887/docs/immutability.md
[storage-study]: https://github.com/hmemcpy/kv-store/blob/19c58319a6da99b8634797ac86e9e78c1a4fb887/docs/comparison-matrix.md#large-record-checksum-and-sustained-rewrite-follow-ups
[tokio-study]: https://github.com/hmemcpy/kv-store/blob/19c58319a6da99b8634797ac86e9e78c1a4fb887/docs/tokio-comparison.md
[throughput-study]: https://github.com/hmemcpy/kv-store/blob/539ea658af2f9fb808ae28c5128cb13e0b2a90a7/docs/results/throughput-exploration/README.md
