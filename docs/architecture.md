# KV Store Architecture & Design

**`kv-store` keeps current values in memory and saves writes in one binary append-only file (`append.aof`). `SET` replies `OK` only after the server appends the record, syncs it to disk, and updates the in-memory map.**

The default server ([`kv-server`](../crates/kv-store/src/server.rs)) uses one blocking thread per TCP connection. One writer thread orders all writes and shares disk syncs across requests that are already waiting. `GET` reads the in-memory map directly, so readers on other connections still see the previous committed value while a `SET` waits for disk.

This document walks through the design in plain English, with short code excerpts and Q&A on trade-offs.

---

## 1. Requirements, assumptions, and wire contract

- **Scope:** One node, trusted local clients over loopback (`127.0.0.1` / `::1`), dataset fits in RAM, data survives clean restarts and crashes.
- **API:** `SET <key> <value>` (always overwrites) and `GET <key>` over Redis RESP2 arrays of bulk byte strings. Keys and values can hold any bytes; an empty value (`$0\r\n\r\n`) is different from a missing key (`$-1\r\n`).
- **Order:** Commands on one connection run one after another. A `GET` after a successful `SET` sees that value or a later overwrite. A `GET` that overlaps a `SET` may see either the old or the new value.
- **Disk assumption:** The filesystem and disk honor file sync (`fdatasync`/`fsync`) and directory sync. Silent disk corruption later on or missing whole records are outside that assumption.
- **One active tenant:** Every connection uses the server's `--tenant` ID. Records on disk still store their tenant ID. On restart, recovery loads the configured tenant into memory and counts other tenants' live bytes toward the node quota without keeping their values in RAM.
- **Left out on purpose:** `append.aof` grows with every write. Compaction, file rollover, format versioning/migration, authentication, replication, and automatic retries are not built.

| Command | Wire request | Wire reply |
| --- | --- | --- |
| `SET <key> <value>` | `*3\r\n$3\r\nSET\r\n$<k>\r\n<key>\r\n$<v>\r\n<val>\r\n` | `+OK\r\n` or `-ERR <CODE>\r\n` |
| `GET <key>` | `*2\r\n$3\r\nGET\r\n$<k>\r\n<key>\r\n` | `$<v>\r\n<val>\r\n`, `$-1\r\n` (missing), or `-ERR <CODE>\r\n` |

Command names are case-insensitive. If a valid, bounded request has an unknown command or the wrong number of arguments, the server replies `-ERR INVALID_REQUEST` and keeps the connection open. Bad framing or an oversized request closes the connection after sending an error reply when possible.

### Q&A: protocol and framing

**Why RESP2 instead of a text line protocol?**
Every argument starts with its byte length, so binary bytes, NULs, and newlines need no escaping. In an earlier test, a hex-encoded line format sent more bytes and was slower on large values ([protocol comparison][transport-study]).

**Why a direct codec instead of Serde?**
There are only two request shapes (`GET`, `SET`) and three reply shapes (`OK`, bulk/null `VALUE`, `ERROR`). Direct `encode`/`decode` methods in [`crates/protocol/src/lib.rs`](../crates/protocol/src/lib.rs) take a few dozen lines and need no external crates. An earlier version used a custom Serde adapter, which added hundreds of lines of trait boilerplate without being truly generic.

**How does framing avoid double-buffering or eating the next pipelined command?**
Both servers and [`kv-client`](../crates/client/src/lib.rs) wrap sockets in `BufReader` and pass its buffered slices straight to [`FrameReader::feed`](../crates/protocol/src/framing.rs). `feed` reads headers up to `\r\n`, checks limits (64-byte header limit, 8-argument limit, `--max-request-bytes`, and the shared in-flight budget) *before* allocating, reads each bulk payload straight into its own `Vec<u8>`, and stops at the exact end of the frame so pipelined commands stay in `BufReader`. Once a `SET` decodes, the key and value buffers move into `Key` and `Value` with no extra copy, and the budget charge shrinks from the full frame size down to `key.len() + value.len()`.

**Is this more than the assignment asked for?**
Yes—an in-memory map and a single command loop would also fit the open brief. Most of the extra code comes from two goals: durable `SET` replies and letting `GET` run without waiting on disk syncs.

---

## 2. High-level architecture and data structures

```mermaid
flowchart LR
    Client["Client (RESP2 over loopback TCP)"]
    Conn["Connection worker\n(BufReader + Decoder + SetWaiter)"]
    Map["Tenant index\nRwLock<HashMap<Key, Arc<Value>>>"]
    Queue["Bounded queue\nmpsc::sync_channel"]
    Writer["Single Writer thread\n(batch, quota, append_buffer, fdatasync)"]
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
| Connection worker | [`server.rs`](../crates/kv-store/src/server.rs) | Reads requests via `Decoder`, runs `GET`, submits `SET` via `SetWaiter`, sends replies. |
| Wire decoder and replies | [`wire.rs`](../crates/kv-store/src/wire.rs) | Wraps `FrameReader` with `Reservation`; writes static status slices and vectored `GET` bodies. |
| `Engine` and `Store` | [`engine.rs`](../crates/kv-store/src/engine.rs) | Owns the OS `Directory` lock and writer thread; gives cloneable `Store` handles to connections. |
| `Writer` | [`writer.rs`](../crates/kv-store/src/writer.rs) | Groups waiting `SET`s into batches, checks quotas, appends, syncs, publishes, and wakes callers. |
| `Tenant` index | [`map.rs`](../crates/kv-store/src/map.rs) | Holds `RwLock<HashMap<Key, Arc<Value>>>` for the configured tenant. |
| `Budget` and `Reservation` | [`budget.rs`](../crates/kv-store/src/budget.rs) | Shared `AtomicU64` in-flight byte limit; dropping a `Reservation` frees its bytes automatically. |
| `Directory` and record format | [`disk.rs`](../crates/kv-store/src/disk.rs), [`format.rs`](../crates/kv-store/src/format.rs) | Exclusive OS lock, safe file creation, CRC-32C records, replay, and tail trimming. |

Core types ([`crates/kv-store/src/lib.rs`](../crates/kv-store/src/lib.rs)) wrap private `Box<[u8]>` slices with checked constructors (`Key`, `Value`). Dropping a `Reservation` always gives its bytes back to the shared budget, so early errors cannot leak budget:

```rust
// Shared between Store (readers) and the single Writer thread (engine.rs)
pub(crate) struct Shared {
    pub(crate) config: Config,
    pub(crate) tenant: Tenant,              // RwLock<HashMap<Key, Arc<Value>>>
    pub(crate) stop: StopSignal,            // AtomicBool + direct wakeup callback
    pub(crate) writes_disabled: AtomicBool, // stops later writes after a disk error
}

// Holds bytes against the shared in-flight budget until dropped (budget.rs)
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
`GET` only needs exact-key lookup, not sorted ranges. Switching the `RwLock` to a `Mutex` raised read-heavy `GET` p99 latency by 84% at 64 clients in earlier tests, and copying the whole map on writes hurt write latency ([map comparisons][core-study]).

**Is the hash table the read bottleneck?**
In an earlier microbenchmark, a cache-hot lookup took ~0.25 µs (0.7 µs cold at 1M keys), while a full loopback `GET` round trip took ~37 µs—most time is spent in the OS and socket layer, not hashing. Under 8-thread contention, the shared `RwLock` and single atomic counter hit a ceiling before the hash table did, but end-to-end TCP still reached ~1M GETs/s on the 4-core VM, so we kept one simple unsharded map ([read paths][throughput-study]).

**Why `Box<[u8]>` instead of `Vec<u8>`?**
Keys and values never change after creation. Dropping the unused `capacity` field shrinks each wrapper from 24 to 16 bytes on 64-bit systems (~5.8% lower peak memory in a 65k-entry test), and turning an exact-sized `Vec<u8>` from `FrameReader` into `Box<[u8]>` via `into_boxed_slice()` is an O(1) move ([immutability study][immutability-study]).

**What happens when the hash map grows?**
`Writer::plan` calls `try_reserve(new_keys)` under the write lock *before* disk I/O so publishing after sync cannot run out of memory. A resize can briefly pause readers (measured ~98 ms at 1M keys on the test VM). Incremental rehashing would be needed if pause spikes during huge growth mattered.

**Why not use `DashMap` (or a sharded map) up front?**
First, `std::collections::HashMap` provides fallible `try_reserve` before `fdatasync` so post-sync publish cannot fail with OOM (and can gracefully fall back to existing-key overwrites if memory is tight); `DashMap` does not expose per-shard fallible `try_reserve`. Second, loopback TCP saturated (~1M GETs/s) before the single `RwLock` did, and `Budget`'s shared `AtomicU64` would still contend next under heavy multi-core reads. Because the map is isolated behind `Tenant`, sharding later (e.g., 64 hash-sharded `RwLock<HashMap>` tables to shrink resize pauses at 10M+ keys) is a localized change.

---

## 3. SET write path and concurrency control

For `SET greeting "hello"`:

1. **Read and enqueue:** `Decoder` checks limits, reserves frame bytes, reads key and value straight into owned `Vec<u8>`s, and shrinks the reservation down to payload bytes. `Store::try_set` pushes a `QueuedSet` onto the bounded `mpsc::sync_channel` without blocking (returning `BUSY` right away if full). Each blocking connection reuses one completion channel (`SetWaiter`) across sequential `SET`s while handing the only sender to the callback so a writer panic cannot leave the connection stuck.
2. **Batch and plan:** `Writer::run` waits on `rx.recv()` for one `QueuedSet`, then pulls in any other jobs already waiting with `rx.try_recv()` up to `--batch-bytes` (no wait timer). `Writer::plan` checks tenant and node quotas in exact arrival order (accounting for earlier writes to the same key in the same batch) and reserves map space for new keys. If `try_reserve` fails under memory pressure, overwrites of existing keys that need no new slots still go through.
3. **Append and sync:** Accepted `WriteJob`s are encoded into a reusable `append_buffer` (which grows up to `--batch-bytes` while encoding and shrinks back to 64 KiB afterward), written to `append.aof` in one `write_all`, and synced to disk with `File::sync_data()` (`fdatasync`).
4. **Publish:** Under a short write lock, `Writer::publish` moves each `(Key, Arc<Value>)` straight into the map and drops its `Reservation`. No map lock is ever held during disk or socket I/O.
5. **Reply:** Only after publish finishes does the writer call each completion callback with `Ok(())`. The connection then writes `+OK\r\n` before decoding its next command.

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

Batching shares one disk sync, not an all-or-nothing transaction: a crash before `+OK` can leave any complete prefix of the batch on disk. Two writes to the same key in one batch still apply in order, even if readers only see the final value.

### Q&A: write coordination

**Why one writer thread instead of a mutex around the log?**
In earlier benchmarks, a log mutex was 14.8% faster with one client, but lost ~87–88% of throughput at 64 clients because it grouped ~3 records per sync instead of ~38–39 with the writer thread ([writer comparison][core-study]).

**Why not wait a couple milliseconds to build bigger batches?**
Adding a 2 ms wait hurt `SET` p99 latency across sparse, burst, and steady tests. Draining only requests that are already waiting shares syncs under load with zero added delay when traffic is light ([batching trials][core-study]).

**Why not reply `OK` before `fdatasync`, or publish before sync?**
Either would break the promise: a crash could lose a write the client thought succeeded, or a `GET` could read data that vanishes after restart.

**What does one sync cost, and would `mmap` help?**
On the test VM, appending a small record took ~0.7 µs, while `fdatasync` on a growing file took ~406 µs (~100 µs inside a pre-sized file because metadata and block allocation are skipped). Memory-mapped `msync` was similar or slower (~443 µs at 4 KiB, ~1,851 µs at 1 MiB) and turns I/O errors into signals instead of `io::Error` values we can handle cleanly ([sync methods][throughput-study]).

**Can one connection run pipelined commands at the same time?**
No—waiting for a `SET` to finish before handling the next command on that socket guarantees session order (`SET k v` followed by `GET k` on the same connection sees `v` or a later overwrite). Batching back-to-back pipelined `SET`s on one connection is listed as a deferred improvement in §9.

---

## 4. GET read path

`Store::get` takes a short read lock, reserves `value.len()` bytes from the shared in-flight budget, clones the `Arc<Value>`, and drops the lock before writing to the socket. The returned `ReadLease` keeps the value alive and charged until the socket write finishes, so a slow reader never blocks an overwrite or holds the map lock. `Reply::write_to` then sends the bulk header, `lease.as_bytes()`, and `\r\n` directly with vectored I/O (`write_vectored`):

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
Copying a 1 MiB value under the read lock raised lock hold time from 0.39 µs to 143 µs per `GET` in earlier measurements ([value-sharing trials][core-study]). Combining `Arc<Value>` with vectored writes removes both the copy under the lock and the reply encoding buffer in the server (cutting the per-`GET` in-flight byte budget in half for large values, though the kernel still copies from user space into socket buffers).

**Why a separate `ReadError` instead of reusing `Rejection`?**
`Store::get` can only fail with `ReadError::Busy` (in-flight budget full) or `ReadError::Unavailable` (server stopping or poisoned map lock). Keeping it separate ensures a `GET` that races with clean shutdown closes the socket instead of replying `-ERR WRITES_UNAVAILABLE`.

**Why not a single-threaded event loop like Redis?**
Default Redis avoids stalling `GET`s by relaxing durability: with `appendfsync everysec`, the main loop writes to the OS page cache and replies `+OK` immediately while a background thread calls `fsync` once per second (a power cut can lose up to ~1 second of acknowledged writes). Under our stricter contract (like Redis `appendfsync always`), syncing on the main loop blocks every `GET` behind every ~400 µs disk sync. Offloading `fdatasync` from a single event loop to a background writer thread avoids sync stalls and `RwLock`, but still caps all `GET` parsing, hashing, and socket I/O to one CPU core and requires an async reactor; worker threads + `RwLock` scale `GET`s across cores (~0.92M GETs/s on the 4-core VM).

---

## 5. Storage format, recovery, and durability

The data directory holds two files:
- **`LOCK`:** A persistent file locked with an exclusive OS lock (`File::try_lock`). The file existing on disk does not prove ownership; the OS lock does.
- **`append.aof`:** Back-to-back binary `SET` records starting at byte 0 (unversioned, little-endian, CRC-32C Castagnoli).

| Byte offset | Field |
| ---: | --- |
| `0` | `u64` tenant ID |
| `8` | `u32` key length (format max: 1 MiB) |
| `12` | `u32` value length (format max: 64 MiB) |
| `16` | `u32` header CRC-32C (bytes `0..16`) |
| `20` | key bytes, followed right away by value bytes |
| `20 + k + v` | `u32` full-record CRC-32C (bytes `0..20 + k + v`, chained from the header CRC state) |

Each record adds 24 bytes of framing overhead.

### Startup and recovery (`Directory::recover`)

1. **Fresh directory:** Must be empty. Creating the directory syncs its parent. A newly created `LOCK` is allowed, but an existing `LOCK` or unrelated files without `append.aof` stop startup so the server never silently wipes an existing store. `append.aof` is created with `create_new(true)`, and both the file and directory are synced before serving.
2. **Replay:** Reads `append.aof` from start to finish (64 KiB `BufReader`), checking the header CRC before allocating for key and value, and the full-record CRC before applying the write. Later records overwrite earlier ones. Only the configured tenant's map stays in RAM; other tenants' live bytes count toward `node_quota` and are dropped once replay ends. Lowering limits between restarts never deletes stored data—over-quota data stays readable, while writes that push usage further over quota are rejected.
3. **Tail trim vs. corruption:** A cut-off final header or short payload after a valid header is trimmed (`set_len`) back to the last complete record. A bad checksum or invalid length stops startup and leaves the file untouched.
4. **Sync before serving:** Recovery always calls `file.sync_all()` and `dir.sync_all()` before taking requests—even if nothing was trimmed—because a killed process can leave complete unsynced records sitting in the OS page cache.

**Manual recovery when startup refuses a corrupt log:** Restore a backup if you have one. If you can accept losing writes from the damaged record onward (which may include acknowledged writes), stop any server using that directory, copy the directory, scan records from byte 0 using the layout above, truncate the copy at the end of the last valid record, and start the server on the copy.

### Q&A: storage safety

**Why two checksums?**
The header checksum validates lengths *before* allocating buffers; the trailing checksum validates the whole record. In earlier measurements, byte-by-byte CRC-32C ran at ~0.50 GB/s (~85% of CPU on 256 KiB `SET`s), while 8-byte slicing reached 1.96 GB/s and hardware `crc32c` reached 30 GB/s—speeding up large-record replay, though small-record replay stayed limited by allocation and hashing ([checksum speed][throughput-study]).

**What damage can go undetected?**
There is no separate manifest storing the last committed length. Deleting whole records, reordering valid records, or cleanly truncating at an earlier record boundary still looks valid to replay, and CRC-32C is not a cryptographic hash.

---

## 6. Error handling and failure rules

| Reply | Meaning | Connection state |
| --- | --- | --- |
| `+OK` | Synced to disk and published in memory (a later write may have overwritten it already). | Open |
| `-ERR INVALID_REQUEST` | Unknown command or wrong argument count (open), or bad RESP framing (closed). | Open / Closed |
| `-ERR TOO_LARGE` | Request, key, value, or record exceeds limits before append. | Closed |
| `-ERR QUOTA_EXCEEDED` | Tenant/node byte quota or map-capacity reservation refused the write before append. | Open |
| `-ERR BUSY` | Queue full or shared in-flight byte budget full before append. | Open (or closed mid-frame) |
| `-ERR WRITES_UNAVAILABLE` | Write refused before append because writes are turned off or the server is stopping. | Open |
| `-ERR OUTCOME_UNKNOWN` | Append, sync, or publish failed; the write may still survive recovery. | Open |

- **Stop writes on disk errors, keep serving reads:** Any append or sync failure sets `writes_disabled = true`, returns `OUTCOME_UNKNOWN` for that batch, and rejects later `SET`s with `WRITES_UNAVAILABLE` while `GET` keeps serving the last published map. A poisoned map lock triggers `StopSignal` and shuts the server down.
- **No automatic retries:** An early rejection guarantees nothing reached the log. `OUTCOME_UNKNOWN`, a timeout, or a dropped reply means the write might have committed. Resending a plain `SET` could overwrite another client's newer value, so [`kv-client`](../crates/client/src/lib.rs) closes any failed connection and never resends. In interactive mode, `kv-cli` reconnects only when you enter the next command.

---

## 7. Performance, resource limits, and process interface

| Option | Default | What it limits |
| --- | ---: | --- |
| `--data-dir DIR` | *(required)* | Directory holding `append.aof` and `LOCK` |
| `--bind IP:PORT` | `127.0.0.1:0` | Loopback bind address (`0` picks a free port) |
| `--tenant N` | `1` | Tenant ID used by all connections |
| `--max-connections` | `128` | Max active TCP connections at once |
| `--queue-capacity` | `128` | Max `SET`s waiting for the writer thread |
| `--max-key-bytes` | `1 KiB` | Max key bytes in a new `SET` (`GET` allows up to the 1 MiB format max) |
| `--max-value-bytes` | `1 MiB` | Max value bytes in a new `SET` (format max: 64 MiB) |
| `--max-request-bytes` | `1 MiB + 2 KiB` | Max total RESP bytes in one request |
| `--inflight-bytes` | `64 MiB` | Shared byte budget for active frames, queued `SET`s, and `ReadLease`s |
| `--tenant-quota-bytes` | `512 MiB` | Current key + value bytes for the configured tenant |
| `--node-quota-bytes` | `512 MiB` | Current key + value bytes across all tenants in the log |
| `--batch-bytes` | `4 MiB` | Max encoded record bytes per sync (must fit one max legal `SET`) |
| `--io-timeout-ms` | `5000` | Read timeout per frame and write timeout per reply (does not bound disk sync) |

- **Quotas are not a total process-memory cap:** `--tenant-quota-bytes`, `--node-quota-bytes`, and `--inflight-bytes` count logical key/value and temporary payload bytes only. Hash table overhead, thread stacks, allocator and entry metadata, per-connection 4 KiB read buffers, and `Writer::append_buffer` (which grows up to `--batch-bytes` while encoding a batch before shrinking back to 64 KiB) use extra process memory.
- **Plain config struct:** [`Config`](../crates/kv-store/src/config.rs) is a plain struct (`Config::new(data_dir)`) checked by `Config::validate()`; CLI flags live in a private `clap` wrapper (`Config::parse`). Bad options exit with status 2 before touching disk; fatal startup or runtime errors exit with status 1.
- **Startup and shutdown:** After recovery and syncing files, the server prints `LISTENING IP:PORT` to stdout. Sending `shutdown` on stdin stops new work, wakes the blocking listener directly via `StopSignal` (no polling loop), closes idle connection reads, finishes accepted writes, and exits with status 0. Closing stdin alone keeps the server running; `SIGINT`/`SIGTERM` stop the process right away without draining.
- **Connection cleanup:** Each blocking worker holds an `ActiveConnectionGuard` and calls `socket.shutdown(Shutdown::Both)` on exit, so clients see EOF right away and connection slots open up without waiting for the accept loop to clean up finished threads.

### Q&A: limits and transports

**Why limit both queue length and in-flight bytes?**
A small queue can still hold huge values: with 112 clients sending large values, a count-only limit held ~112 MiB, while the 64 MiB byte budget capped reservations at ~63 MiB ([admission comparison][core-study]).

**What are the internal buffer sizes?**
A 4 KiB `BufReader` per connection, a 64 KiB `BufReader` for log recovery, and a reusable `Writer::append_buffer` (which grows up to `--batch-bytes` while encoding a batch and shrinks back to 64 KiB afterward). Both the listener and the writer sleep when idle, with no polling timers.

**How would you store a multi-GB file (e.g., 2 GB)?**
Single `SET` payloads default to 1 KiB key + 1 MiB value (hard format max: 1 MiB key + 64 MiB value). With this store as-is, raise tenant/node quotas above 2 GiB, upload fixed-size chunks under versioned keys (e.g., 2,048 × 1 MiB), wait for `+OK` on all chunks, and write one small manifest key last as the atomic publish point (noting that without `DELETE` and compaction, abandoned uploads or replaced versions remain in RAM and `append.aof`). Raising `MAX_VALUE` to 2 GB would stall the single writer for seconds (~4 s just for 0.50 GB/s CRC-32C plus write and `fdatasync`), double transient memory (~2 GB frame buffer + ~2 GB `append_buffer`), risk hitting the 5 s `io_timeout`, and force full-file retries on disconnect. If multi-GB blobs are a primary workload, stream them out-of-band to content-addressed files or object storage (`fsync` + atomic `rename`) and store only the metadata pointer (path/URL, size, SHA-256) in `kv-store`.

<details>
<summary>Optional Tokio server (`crates/tokio-server`)</summary>

[`crates/tokio-server`](../crates/tokio-server/src/transport.rs) runs async connection tasks over the same `Engine`, `Store`, `Decoder`, `ReplyWire`, and shutdown helpers; disk sync still runs on the dedicated writer thread. In earlier tests, Tokio used far fewer threads for 128 idle connections (~11 vs. ~132), while the blocking server reached higher `GET` throughput on the 4-core VM (~0.92M vs. ~0.29M GETs/s at 256 connections, with both around 0.13–0.14M SETs/s) ([transport comparison][tokio-study], [throughput record][throughput-study]).

</details>

---

## 8. Testing and validation

`bash scripts/check.sh` runs formatting, compiler and Clippy checks (`#![forbid(unsafe_code)]`, `unwrap_used = "deny"`, `expect_used = "deny"` in production code), Rust unit/integration/doc tests, and 17 TCP and subprocess scenarios in [`tests/validation`](../tests/validation/src/main.rs) against both servers:

- **Protocol and limits:** `protocol`, `request-limits`, `configuration`, `connection-limit`, `slow-reader`, `inflight-limit`, `quota-order`.
- **Ordering and client errors:** `visibility-and-session-order`, `lost-replies`, plus `kv-client` / `kv-cli` unit tests checking no-retry and interactive reconnect.
- **Locking, durability, and recovery:** `ownership`, `graceful-shutdown`, `process-crash` (`SIGKILL`), `io-failures` (`EFBIG` partial append), `corruption-and-truncation` (bad checksums/lengths refused; every short tail length trimmed), `recovery-and-limits`, `append-history`, and `sync-order` (Linux `LD_PRELOAD` shim checking real `fdatasync`/dir-sync order, holding a sync to prove uncommitted values stay hidden, and injecting a failed sync).
- **Persistence and history model ([`tests/persistence-model`](../tests/persistence-model/src/lib.rs)):** Tests every possible crash byte-prefix between the last sync and the last write (including tail repair and restart without sync), and checks that client histories with uncertain write outcomes match one valid serial order.

**What the tests do not cover:** `sync-order` only runs on Linux and does not inject failed directory or recovery syncs; `io-failures` triggers `EFBIG` rather than `ENOSPC`; killing a process leaves the OS page cache intact, so true power-loss testing still requires device-level fault injection.

---

## 9. Omissions and extensions

- **Log compaction (top priority for production):**
  - *Offline:* Hold `LOCK`, replay `append.aof`, write the latest live values to a temp file, `fsync` it, atomically `rename` over `append.aof`, and `fsync` the directory.
  - *Online:* Snapshot the map while keeping concurrent writes in a new file segment, then switch cleanly through the writer thread.
  - Earlier overwrite-heavy tests showed keeping full history used 20–25× more disk space and took 165–178 ms to replay vs. 4.7–7.2 ms with compaction ([compaction trials][storage-study]).
- **Log rollover:** Cap file size by syncing the current segment, creating and syncing the next, and recording the active segment list durably before switching.
- **Security and replication:** Untrusted clients need TLS, authentication, and per-connection tenant binding. Replication needs a clear quorum and acknowledgement rule (such as Raft or primary-backup).
- **Deferred small improvements:**
  1. *Wait out FD exhaustion (`EMFILE`/`ENFILE`):* Back off 50 ms on accept instead of exiting, with rate-limited stderr logs.
  2. *Reject impossibly small byte limits at startup:* Refuse `--max-request-bytes` or `--inflight-bytes` below `Request::Get(b"").encoded_len()` (19 bytes).
  3. *Share one sync across pipelined `SET`s on one connection:* Drain complete buffered `SET` frames from the same socket before waiting; a prototype cut a 16-`SET` pipeline from ~7.8 ms to ~1.0 ms ([throughput record][throughput-study]), deferred because it changes queue-full and shutdown drain behavior.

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
