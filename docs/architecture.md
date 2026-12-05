# KV server architecture

**The store keeps current values in memory and persists writes in one append-only file. It sends OK only after the file is synced and the memory map is updated.**

The default server uses blocking TCP connections. One writer thread orders writes and shares disk syncs between waiting requests. GET reads the memory map. A SET waiting for disk leaves the previous value available to readers on other connections.

For a code walkthrough, follow a request from the [blocking server](../crates/kv-store/src/server.rs) to [Engine and Store](../crates/kv-store/src/engine.rs) and the [writer](../crates/kv-store/src/writer.rs). The [interview walkthrough](interview-walkthrough.md) has code pointers and a restart demo.

## Assignment requirements

Source: **Candidate Design Task: Simple Key-Value Store**, November 5, 2026.

> “This is a design exercise only: no implementation is required.”
>
> “The scope is deliberately open.”
>
> “For each area, describe what you chose, the alternatives you considered, and why you picked one over the others.”

The assignment asks for GET and SET, with justified choices about storage, concurrency, limits, and testing. This implementation chooses one node, a dataset that fits in RAM, trusted local clients, and persistence across restart or crash.

**Is this more than the assignment requires?** Yes. An in-memory map and one command loop would also fit. Durable replies and reads during disk sync explain most of the extra code. Compaction, rollover, authentication, replication, and format migration are not implemented.

## 1. Contract

- Keys and values are bytes. Empty keys and values are valid. Missing differs from an empty value.
- SET replaces the value unconditionally. OK means the server synced the write and made it visible in the map.
- A GET after a successful SET sees that value or a later overwrite. A GET overlapping a SET may see the old or new value.
- Each connection runs commands in order. Different connections can work at the same time.
- The server binds only to loopback. All connections use one configured tenant ID; there is no authentication.

Durability depends on the filesystem and device honoring file and directory syncs. Later disk damage can still destroy data. Each command stands on its own. The client never resends a failed command.

**What is essential for durability?** Ordered records, sync before OK, exclusive file ownership, safe replay, and honest handling of failed I/O. Checksums add corruption detection. Batching, separate reads, and shared values improve how the store handles load; they are not prerequisites for persistence.

The PDF leaves the transport and encoding open:

> “Anything not specified here (key and value size limits, encoding, wire protocol, transport) is yours to define. State your assumptions.”

| PDF API wording | Implementation |
| --- | --- |
| SET: “Stores the value under the key, overwriting any existing value” | A new value replaces the old one. The reply is `+OK\r\n` or `-ERR CODE\r\n`. |
| GET: “Returns the value associated with the key”; “The value, `NULL` if the key does not exist, or `ERR <error>` on server error” | A length-prefixed byte string, a null reply (`$-1\r\n`), or an error. An empty value has length zero. |

### Alternatives considered: protocol

**Why RESP2 rather than a text line protocol?** Redis's RESP2 protocol gives each argument a length. Newlines, zero bytes, and arbitrary binary data need no escaping. The supported commands are GET and SET. The tested hexadecimal line format sent more bytes and was slower for large values; that result does not cover every possible text protocol. [Protocol comparison][transport-study].

**Why a direct codec instead of Serde?** The protocol has only two request shapes (`GET` and `SET`) and three reply shapes (`OK`, a bulk value or null, and an error line). Direct `encode` and `decode` methods on the shared [request and response enums](../crates/protocol/src/lib.rs) take a few dozen lines with no extra dependencies. An earlier version used a custom Serde serializer and deserializer, which added hundreds of lines of trait plumbing without making the wire format generic.

**What does the codec support?** Only the shapes needed by GET/SET and their replies. Command arguments are flat byte strings. OK uses a status line. `VALUE` holds bytes or marks a missing key. `ERROR` holds one line of text, with no CR or LF inside it.

**How are incoming frames validated?** The [frame reader](../crates/protocol/src/framing.rs) scans slices straight out of the connection's `BufReader`, consumes only up to the end of the current frame so pipelined commands stay intact, checks lengths and CRLF endings, limits headers to 64 bytes and arrays to eight arguments, rejects nested arrays, and reserves memory before reading each payload directly into its own `Vec<u8>`. Once a frame is complete, `into_request` matches the command name and argument count and moves the key and value buffers out without copying. An unknown command or the wrong argument count gets INVALID_REQUEST. Both servers and the client use this buffered slice feed, avoiding per-header-byte read loops and repeated timeout updates.

**What does buffering cost?** Each bulk argument is read directly into its final buffer and moved into `Key`/`Value` without a second copy, so a SET needs only its framed size plus a small per-connection read buffer. Once decoded, the reservation shrinks to the key and value bytes while the SET waits in the writer queue. For a reply, status and error lines come from static slices and value replies stream the shared `Arc<Value>` directly with vectored I/O, so GET charges only the retained value itself. Small frame metadata adds fixed per-connection overhead.

**Does a tenant ID provide security?** No. It separates stored names in the log, and every connection uses the configured ID. Recovery keeps only the configured tenant's values in memory and counts other tenants' live bytes toward the node quota before discarding them, so restarting with another tenant ID still finds its records on disk. Untrusted access would need authentication and a way to bind each connection to its tenant.

**Is there a client?** The [blocking client](../crates/client/src/lib.rs) connects over TCP and provides `get` and `set`. The [console](../crates/client/src/main.rs) uses clap and anyhow; its [command parser](../crates/client/src/console.rs) handles quotes and byte escapes. See the [client guide](../crates/client/README.md) for examples and error handling.

## 2. Components and ownership

| Component | Owns or does |
| --- | --- |
| [Connection worker](../crates/kv-store/src/server.rs) | Reads a request with the shared [decoder](../crates/kv-store/src/wire.rs), calls the store, and sends a reply. |
| [Engine](../crates/kv-store/src/engine.rs) | Recovers the database, starts the writer, and drains accepted writes at shutdown. |
| [Store](../crates/kv-store/src/engine.rs) | A shared handle for reads, byte reservations, and submitting SETs. `try_set` queues work without waiting for space. |
| [Writer](../crates/kv-store/src/writer.rs) | Consumes the queue, checks quotas, appends and syncs records, then updates the map and completes requests. |
| [Directory](../crates/kv-store/src/disk.rs) | Holds the OS file lock and handles file creation, replay, and incomplete-tail repair. |

The configured tenant has a `HashMap<Key, Arc<Value>>` behind an `RwLock`: several readers can hold the lock, or one writer can. `Arc` is a shared ownership handle. It lets a reply keep a value alive after releasing the map lock and stream its bytes straight to the socket with vectored I/O, with no copy under or outside the lock.

[`Key` and `Value`](../crates/kv-store/src/lib.rs) hold read-only boxed byte slices. Their constructors enforce fixed size bounds. A [`Reservation`](../crates/kv-store/src/budget.rs) charges temporary bytes to a shared budget and releases that charge when dropped. A [`ReadLease`](../crates/kv-store/src/engine.rs) holds a value and its response charge until sending finishes.

### Alternatives considered: data structures

**Why a hash map and read/write lock?** GET needs exact-key lookup, not sorted traversal. The tree and finer-locking trials did not show a clear general win. Replacing the read/write lock with a mutex raised GET p99 by 84% at 64 read-heavy clients. Copying the whole map on updates also hurt latency; that does not rule out persistent trees, which share parts of their structure. [Map comparisons][core-study]. Here and below, p99 is the time within which 99% of measured requests finished.

**Is the hash table what limits reads?** In the lookup benchmark, a key lookup took 0.25 microseconds in cache and 0.7 on a cold table of one million keys. The shared read lock and byte counter became the bottleneck as threads increased. The same table reached 32.4 million lookups per second on eight threads alone, 1.9 million with the lock and counter, 12.5 million with both split 64 ways, and 26.8 million through a shared immutable map. The separate TCP test topped out at 1.0 million GETs per second on that VM, so the simpler table stayed. The [Adaptive Radix Tree][art-paper] also supports sorted traversal. The [Masstree][masstree-paper] authors measured a hash table at 2.5 times Masstree’s throughput for point lookups. [Read paths][throughput-study].

**How much memory does a small entry take?** A 12-byte key and 16-byte value used about 170 bytes in the test. The key and value each have their own heap allocation. Storing small entries inside the table could cut that to about a third. That was an estimate. [Memory per entry][throughput-study].

**Why boxed bytes?** A boxed slice has no spare-capacity field. On x86-64, each wrapper fell from 24 to 16 bytes; sampled peak memory fell 5.8% with 65,536 small entries. The tests did not establish a general throughput improvement. Maps and I/O buffers still need mutation. [Immutability study][immutability-study].

**What do the types guarantee?** `Key` and `Value` enforce length limits. `Command` carries the arguments each operation needs. `Reservation` releases its byte charge on drop. The writer checks the sync result before updating the map. Moving checks out of the types showed no repeatable speed gain. [Type-boundary comparison][comparison-study].

## 3. SET commit path

For `SET greeting "hello"`:

1. **Read and queue.** The decoder checks lengths and reserves memory before reading the body. `Store::try_set` submits the request if the queue has room. At this point the write is still pending.
2. **Prepare.** The writer takes one request and gathers requests already waiting, up to the batch limit. It checks quotas in order and reserves map capacity before disk I/O.
3. **Append and sync.** The writer encodes the batch into a reusable append buffer, writes it to `append.aof`, and calls `File::sync_data()`. A batch shares one write buffer and one sync.
4. **Publish.** After sync succeeds, the writer updates the map under a short write lock. No map lock is held during disk I/O.
5. **Reply.** The writer releases temporary charges and calls each completion callback. The connection sends OK before reading its next command.

[`Writer::process`](../crates/kv-store/src/writer.rs) puts those steps in order. Two writes to the same key in a batch can both succeed even if readers only see the last value. A crash before acknowledgement can leave just the first few complete records from the batch.

### Alternatives considered: write coordination

**Why a writer thread instead of a log mutex?** The mutex alternative was 14.8% faster with one hot-key client, but lost about 87–88% of throughput with 64 clients. It grouped about three records per sync, versus 38–39 for the writer. The gain comes partly from batching, not just lock choice. [Writer comparison][core-study].

**Why not wait to fill a batch?** Waiting 2 ms increased SET p99 in sparse, burst, and sustained tests. Syncing every SET helped sparse traffic but hurt busier workloads. Taking only already-waiting work shares sync costs without adding a timer delay. [Batching trials][core-study].

**Do SETs pipelined on one connection share a sync?** The connection waits for each SET to finish before reading the next command, so those SETs need separate syncs. In the trace, two SETs took 1.26 ms from first append through the following GET reply. Three pipelined GETs finished sending within 34 microseconds of the first reply. On one connection, sending 16 commands at once took 7.6 to 7.8 ms for SET and 0.20 ms for GET. A prototype grouped SETs and cut the time to about 1.0 ms at depth 16 and 1.4 ms at depth 64. It passed 17 scenarios against each server. It stayed a prototype because it changes what happens at queue limits and shutdown. [Prototype details](#let-sets-pipelined-on-one-connection-share-one-sync) · [Pipelining trace][throughput-study].

**Would a custom queue or combining repeated keys help?** Neither gave a reliable improvement large enough to justify more code. The standard bounded channel and ordered map updates remain. [Queue and publication trials][core-study].

**Could OK come before sync?** That would change the promise: a successful reply could describe data lost in a crash. The faster early-OK experiment therefore was not an acceptable optimization. The same rule applies to GET visibility: unsynced values stay out of the map. [Durability comparison][comparison-study].

**What does one sync cost?** On the test VM, appending a small record took 0.7 microseconds and syncing a growing file took 406. Syncing writes inside a file that was already the right size took 100 microseconds. With 64 records per sync the times were 518 and 129 microseconds. Growing the file adds work to save its new size and blocks. [PostgreSQL][postgresql-wal] can write zeros into new WAL files up front. For this store, fixed-size files would need a way to mark the end of valid data, handle partial writes inside each file, and switch files safely. [Sync methods][throughput-study].

**Would a memory-mapped file make syncs cheaper?** For a growing file and 4 KiB records, mapped writes with `msync` took 443 microseconds and `write` plus `fdatasync` took 455. For 1 MiB records they took 1,851 and 1,452 microseconds, respectively. With `fallocate`, 4 KiB records took 427 microseconds, compared with 108 when the file already had its final size. A mapped access can also turn a disk error into a signal, while this store needs to report the error to its client. [SQLite's notes on mapped I/O][sqlite-mmap] · [Sync methods][throughput-study].

**Can one connection run commands concurrently?** No. The worker waits for SET completion before handling the next command. A tested version without that wait let a pipelined GET return the old value before the preceding SET's OK. An async transport does not remove this ordering requirement. [Session-order comparison][transport-study].

## 4. GET read path

[`Store::get`](../crates/kv-store/src/engine.rs) takes a short read lock, finds the value, reserves response bytes, and clones its shared handle. It releases the lock before socket output. GET does not access disk or join the writer queue.

During a SET's sync, GET can return the previous committed value. A slow client can keep those old bytes alive after an overwrite. Its `ReadLease` keeps the value charged to the temporary byte budget until sending ends, and vectored writes send the bulk header, value bytes, and CRLF trailer without copying the payload. If the value does not fit in the remaining budget, GET returns BUSY.

### Alternatives considered: reads

**Why not one command loop? Are reads lock-free?** A command loop is simpler, but a synchronous disk wait also stops reads. The paused-sync experiment demonstrated this, and normal read-heavy tests showed higher GET latency. Separate reads avoid that wait, but they can still wait for a map write lock during publication or growth. [Read-path comparison][core-study].

**Where does a GET's time go?** In a low-load run, the server spent 3.7 microseconds in its code and 16.7 in the kernel per GET. The round trip took 37 microseconds and the map lookup itself took 0.25. The blocking server made four kernel calls per ordinary GET: two timeout settings, a read, and a write. Pipelining brought that to about two calls per GET. The high-load runs reached 0.83 to 1.0 million GETs per second at 5 to 6.5 microseconds of server CPU per GET on the four-core VM. Grouping reply writes and setting timeouts less often are ideas from the measurements. Neither was tested. [GET cost][throughput-study].

**Why share values instead of copying under the lock?** Copying 1 MiB under the read lock increased measured lock hold time from 0.39 to 143 microseconds per GET. Sharing avoids copying under the lock, and sending the shared slice with vectored I/O avoids copying it into a reply buffer afterward, at the cost of reference counting and retaining old values while slow readers drain. The tests did not establish where tiny copies become cheaper. [Value-sharing trials][core-study].

## 5. Failure results

| Result | What the client knows |
| --- | --- |
| OK | The write was synced and published. Another write may already have replaced it. |
| Definite rejection, such as BUSY or QUOTA_EXCEEDED | This attempt was not appended. |
| OUTCOME_UNKNOWN, timeout, or lost reply | The write may survive. The client cannot assume it failed. |

Append or sync errors disable later writes. GET can still read the last published map. If the writer detects a poisoned map lock, it stops serving. A disconnected client does not cancel an accepted SET. See the [error types](../crates/kv-store/src/lib.rs) and [writer failure paths](../crates/kv-store/src/writer.rs).

### Alternatives considered: error handling

**Why not one generic error and automatic retry?** A rejection tells the client the write did not reach the log. An unknown outcome means it may have. Retrying a SET can overwrite another client’s newer value, and reading the value back usually cannot identify which attempt wrote it. A server that deduplicates writes would need request IDs and stored results. In a terminal, `kv-cli` reconnects for the next command after a connection failure. The failed command is never resent. [Client guide](../crates/client/README.md) · [Error comparison][comparison-study].

**Do socket deadlines bound SET latency?** No. They bound reading a frame and sending a reply, not the writer's disk sync. Shutdown can also wait for a stuck sync. If a rejection reply is lost during upload, the caller sees uncertainty even though the server did not queue the write.

## 6. Recovery

The data directory contains `LOCK` and `append.aof`. AOF means append-only file. It holds binary SET records in writer order, not Redis's on-disk format. Each record contains a tenant ID, key/value lengths, two checksums, and the bytes. There is no file header, version, manifest, or segment list.

Before serving, [`Directory::recover`](../crates/kv-store/src/disk.rs):

1. Runs under an exclusive OS lock. A leftover `LOCK` file alone does not mean another process owns the store.
2. Replays `append.aof` from the start. The latest record for each tenant/key wins.
3. Truncates an incomplete final record. Bad checksums or impossible lengths stop startup and leave the log untouched. See [manual recovery](storage-format.md#when-recovery-refuses-the-log).
4. Syncs the file and directory before serving, even when no tail needed repair.

New stores require an empty directory. Creation syncs the empty file and its directory; creating the directory also syncs its parent. A pre-existing `LOCK` without an AOF is an error, not permission to start an empty database. Interrupted initialization may need manual inspection. Unrelated files are neither replayed nor deleted.

Recovery retains all valid records even when current limits are lower. It builds the configured tenant's map and counts other tenants' live bytes toward the node quota without holding their values in memory after startup. Over-quota data stays readable, subject to request and response limits; writes that increase the excess are refused.

**Implementation:** [record encoding and checks](../crates/kv-store/src/format.rs), [replay into maps](../crates/kv-store/src/writer.rs), [byte layout](storage-format.md).

### Alternatives considered: storage safety

**Why two checksums and a lock?** One checksum protects lengths before allocation; the other checks the full record. The lock prevents two cooperating servers from owning the same directory. Removing these checks allowed damaged data or competing owners in the fault tests. [Storage comparisons][comparison-study].

**Are checksums cheap?** Not always. Removing them cut whole-process CPU per completion by about 65.8% for large values, but allowed corruption through. That measures the whole process, not checksum time alone. A faster checksum implementation could preserve detection; removing checks cannot. [Checksum trials][storage-study].

**How much faster could the same checksum be?** The byte-at-a-time CRC-32C ran at 0.50 GB/s. A safe Rust version handling eight bytes at a time reached 1.96 GB/s. The `crc32c` crate used a CPU instruction and reached 30 GB/s. All matched the standard test vector and 2,000 random buffers. The checksum accounted for about 85% of the server’s own CPU time on a 256 KiB SET. The two faster versions cut replay of a 500 MiB log with 256 KiB records from 1.38 seconds to 0.56 and 0.28 seconds. Four million small records took 2.0–2.3 seconds across all versions, including the run with checksums off. Allocation, hashing, and inserts dominate that case. The server still uses the original checksum. [Checksum speed][throughput-study].

**Why sync after replay?** A killed process can leave complete but unsynced records in the OS cache. Recovery syncs those records before exposing them to clients. It also syncs a repaired tail before accepting another append. [Recovery model and limits](persistence-model.md).

**What damage cannot be detected?** There is no separately saved committed length. Removing whole records is undetectable; truncating a committed record can look like an interrupted append. Checksums also cannot detect reordering of valid records. Tail repair assumes successful syncs preserved acknowledged bytes. Backup and stronger integrity metadata are future work.

**What about versioning?** Only this layout is supported. A future format would need explicit identification and a conversion procedure. There is no automatic migration or fallback to older filenames.

**How long does restart take?** It scans all history, not just live values. Historical warm-cache tests took about 11, 23, and 53–56 seconds at 4, 8, and 16 GiB. Those used a different storage layout; they are not timings for this binary. Cold-cache recovery remains unmeasured. [Sizing studies][sizing-study].

## 7. Compaction

Compaction removes overwritten history. It is deliberately omitted: every successful SET adds bytes to the same file, even when the new value is smaller. Neither restart nor rollover would reclaim that space. Disk capacity and the filesystem's maximum file size are the only log-size limits.

### Alternatives considered: reclaiming disk space

**What does omitting compaction cost?** In the tested overwrite workload, keeping all history used 20–25 times the log space. Replay took 165–178 ms versus 4.66–7.16 ms with online compaction after 16,000 operations. These are historical comparisons, not current capacity targets. The simpler append path accepts that space and recovery cost. [Compaction trials][storage-study].

**How would offline compaction work?** With the server stopped, a maintenance command would:

1. Hold the same directory lock, replay the AOF, and retain the latest value for every tenant/key.
2. Check there is enough memory and disk space for the old and replacement files to coexist.
3. Write the current values to a temporary file in the same directory and sync it.
4. Atomically rename it over `append.aof`, then sync the directory before allowing new writes. Either file must recover the same state if a crash interrupts the switch.

An uncertain switch would stop maintenance. Recovery and temporary-file cleanup would need tests around each sync and rename. This command does not exist today.

**What would online compaction add?** A snapshot of the current map, retention of writes accepted during the rewrite, and a writer-controlled switch. Tests would need to prove that an old snapshot cannot overwrite newer writes. Offline maintenance avoids that coordination but requires downtime.

**What about rollover?** Also omitted. To cap individual file sizes, the writer would sync the current batch, create and sync the next file, save its name and replay order durably, then append to it. Every handoff would need crash tests. All files would still be needed without compaction.

## 8. Resource limits

| Default | What it limits |
| --- | --- |
| 128 connections; 128 queued SETs | Connection workers and waiting requests |
| 1 KiB keys; 1 MiB values | New SET payloads |
| 64 MiB in-flight bytes | Request bodies, queued writes, and read replies |
| 512 MiB tenant and node quotas | Current key/value bytes |
| 4 MiB batches | Encoded bytes per sync |
| 5-second frame/reply deadlines | Idle connections, incomplete uploads, and slow replies |

The tests check that the server enforces these limits. Use workload measurements to size them for a deployment. Map overhead, thread stacks, and allocator overhead use additional RAM. The log grows separately on disk.

[`Config`](../crates/kv-store/src/config.rs) defines defaults and checked overrides. Both servers use clap derives for argument parsing and help, with explicit checks for store limits before startup. Their entry points use anyhow for runtime error context; engine errors stay typed. [Full limits](storage-format.md#serving-limits-and-disk-space) distinguish admission settings from fixed storage bounds. Internal knobs are a 4 KiB connection read buffer and a reusable append buffer trimmed back to 64 KiB after large batches. Both the listener and the writer block when idle and wake directly on shutdown.

### Alternatives considered: limits and connection handling

**Why limit both request count and bytes?** A small queue can still hold large values. With 112 large-value clients, count-only admission held about 112 MiB of reservations; the 64 MiB budget held about 63 MiB. The budget includes command and key bytes too. [Admission comparison][core-study].

**Were the defaults validated?** Boundary tests check enforcement, not optimal sizing. With one pending request per connection, 128 connections cannot fill 128 queue slots while another write runs. Queue-pressure experiments therefore raised the connection limit. Old disk-cap trials tested a policy this implementation no longer has. [Sizing studies][sizing-study].

**Where does throughput stop scaling?** The writer eventually spends all its time appending, syncing, and publishing. More clients then add waiting or rejection. Bigger batches reduce sync cost per record but can hold the map lock longer. Some high-rate trials exhausted the load generator, so they do not establish server capacity. [Load measurements][sizing-study].

**Would VRAM help?** The measurements point to the socket and disk paths first. A lookup already takes 0.25 microseconds. A request waits tens of microseconds for the kernel and hundreds for a sync. Moving the lookup to a GPU would add a bus crossing and a program launch for every batch. Published GPU key-value stores batch requests to pay for that; [MemcachedGPU][memcached-gpu] used about 512 per batch. GPU memory also forgets on a reset, so the log would stay on disk. Nothing was measured: the test machine has no GPU. [Limits][throughput-study].

<details>
<summary>Optional Tokio transport</summary>

Tokio is implemented but excluded from the default build and demo. Its [entry point](../crates/tokio-server/src/main.rs) delegates to a private [transport](../crates/tokio-server/src/transport.rs). It shares the engine, decoder, limits, and recovery. Recovery and shutdown run outside the async runtime; writes sync on the dedicated writer thread.

**Did it help?** The clear benefit was fewer threads: about 132 blocking threads versus 11 Tokio threads with 128 idle sockets and a probe. Hot-load throughput ranges overlapped. Both transports run the same correctness checks. [Transport comparison][tokio-study].

**Is it slower on GETs under load?** On the newer test machine it was. At 256 connections the Tokio server served 0.29 million GETs per second and used 13.7 microseconds of CPU per GET. The blocking server served 0.92 million with 6.4 microseconds. Both reached 0.13 to 0.14 million SETs per second. Each cell ran once for 4 seconds, and the load generator shared the four cores. This needs a matched run before anyone acts on it. [Transport load][throughput-study].

</details>

## Validation

[`scripts/check.sh`](../scripts/check.sh) runs formatting, compiler checks, Clippy, Rust tests, and 17 real TCP/subprocess scenarios against each transport. The [scenario list](../tests/validation/src/main.rs) covers protocol, limits, ordering, sync calls, ownership, restart, corruption, partial-write failure, and append history. Tests live under `tests/`; `crates/` contains operational code. Run the full check on a Linux Amp orb. The repository has no GitHub CI workflow.

**Do the tests prove durability?** The tests check order and recovery under specific assumptions. A process kill leaves the OS cache intact. The [persistence model](persistence-model.md) explores bytes that may survive under its assumptions. `sync-order` observes the real server’s startup and write syncs, checks that values become visible after sync, and injects one failed sync. Physical power-loss behavior still needs a device-level test. [Coverage and gaps](validation.md).

**How reliable are the performance comparisons?** The earlier trials ran pairs on the same host and varied run order. The records flag runs with too few latency samples or a saturated load generator. Treat the figures as evidence for those workloads and revisions. [Method][sizing-study] · [Comparison record][comparison-study].

**How were the newer numbers measured?** The December 2026 runs used one VM with four cores and one virtual disk. The load generator and server shared the CPUs. Most runs lasted four seconds and ran once per setting. The sync figures are medians of five runs. The tools, raw output, and prototype are in Git history. [Throughput record][throughput-study].

**Why keep tests but not benchmarks?** Correctness tests protect supported behavior. Benchmarks answered design questions; their code and measurements remain in Git history. A metrics exporter was also omitted. Removing its instrumentation gave no repeatable speedup, so the reason is scope rather than a performance claim. [Instrumentation comparison][instrumentation-study].

**What remains before real deployment?** Test the actual storage device, cold-cache replay, load, and memory use. Add backup/restore procedures and authentication before untrusted access. Replication needs a new acknowledgement contract. Datasets beyond RAM need a different storage path.

## Improvement considerations

These are ideas for later. Each starts with what the servers do now and describes how to test a change. The pipelined SET prototype and its results are in Git history.

### Wait out a shortage of file descriptors

Today a shortage of file descriptors loses connections. When `accept` fails because no descriptor is free, both servers stop serving, close every open connection, and exit with status 1. The Tokio server fails this way, because it uses one descriptor per connection. On Linux, one allowed 256 descriptors exited after 245 connections. The blocking server uses two per connection, so it fails in one of two ways. With no descriptor free, it stops the same way. One allowed 257 descriptors exited after 124 connections. With exactly one free, it fails while it copies the socket of the new connection. It then closes that connection and prints one error line per attempt, and its other connections keep working. One allowed 256 descriptors served 124 connections and then closed each new one.

**The change.** Treat the two errors that mean no descriptor is free, `EMFILE` and `ENFILE`, as a reason to wait, not to stop. Sleep 50 milliseconds, then accept again. The blocking server does the same when the copy fails. Connections already admitted keep working, and the next connection stays queued in the listener. Report the shortage on stderr at most once every five seconds, and again after a connection is admitted. The standard library has no error kind for these two errors, so match them by number: 24 and 23 on Linux, macOS, and the BSDs. Keep the shared logic in `kv-store`, because both servers need it.

**The check.** Add a `descriptor-limit` scenario to the validator. It runs each server through a Bash wrapper that lowers the limit with `ulimit -n`, with `--max-connections 2000`. It tries two limits one apart, so that the blocking server fails at `accept` with one of them and at the copy with the other. Limits of 23 and 24 worked in a Linux orb. The wrapper sets `TOKIO_WORKER_THREADS=2`, so that the Tokio runtime uses the same number of descriptors on every machine.

The scenario passes when at least five connections past the limit are closed or left unanswered for 300 milliseconds, and the admitted ones still answer. Closing some connections lets new ones in. Shutdown stays orderly, a write made under the limit survives a restart, and the log shows the shortage once or twice. The scenario needs Unix and Bash and reports an error elsewhere. A unit test in `tests/kv-store/engine.rs` checks the error match. Errors 24 and 23 are a shortage. `EBADF`, `EINTR`, `EAGAIN`, and `ECONNABORTED` are not.

`--max-connections` is not compared with the descriptor limit of the process. That check belongs with this change.

### Refuse byte limits that cannot fit a command

Today `--max-request-bytes` accepts 4 bytes and up, and `--inflight-bytes` accepts 1 byte and up. The smallest request is a GET with an empty key, which takes 19 bytes on the wire. Below that, the server starts, answers `-ERR TOO_LARGE` or `-ERR BUSY` to every command, and closes the connection. A request limit from 4 to 18 bytes gives `TOO_LARGE`. An in-flight limit from 1 to 18 bytes gives `BUSY`.

**The change.** Refuse both options at startup when they are below the framed size of a GET with an empty key. Compute that size with `Request::Get(b"").encoded_len()`, so that it cannot drift from the codec.

**The check.** Add `--max-request-bytes 18` and `--inflight-bytes 18` to the settings that the `configuration` scenario refuses. For each option, start the server with 19 bytes and check that a GET with an empty key is answered. Add an engine test in `tests/kv-store/engine.rs`. `Engine::start` must refuse a `Config` that was parsed without validation and holds 18 bytes, with `InvalidInput`, and it must leave the data directory empty. `read_leases_keep_old_bytes_charged_until_released` starts with a 12-byte in-flight budget. It then needs 19 bytes, and its reservation grows from 2 bytes to 10.

### Let SETs pipelined on one connection share one sync

Today a connection waits for each SET to complete before it decodes its next command. A client that sends 16 SETs before reading any replies waits for 16 syncs, about 7.8 ms on the test machine. A prototype of the change below passed the existing 17 scenarios on both servers and brought that to about 1.0 ms. It changes two things a client can see. A later SET in the same pipeline can answer BUSY when the queue is full, where it used to wait its turn. At shutdown, every SET already received is completed and answered, where only the one being processed was before.

**The change.** After a SET is submitted, keep decoding while complete frames are already in the connection's buffer. Submit each SET at once. Stop at the first frame that is not a SET, at the first refused SET, and at a frame that is only partly arrived. Then wait for every submitted SET, in request order, and reply in that order. A GET that ends the group runs after it. A partly arrived frame keeps its decoder and its deadline and starts the next request, so a slow sender cannot hold back earlier replies. The first frame of a request is still read from the socket as today. The change belongs in both connection loops, with a small shared helper in the decoder. `docs/design.md` says a worker waits for SET completion before handling the next command, so that sentence must change. Each reply keeps its own write and its own deadline.

**The check.** Add a `pipeline-sync` scenario to the validator. With the existing sync shim holding each sync, send 16 SETs in one write and read 16 `+OK`. The shim log must show one append and one fdatasync before the first `+OK`, and no second sync. Send SET, SET, GET on one key in one write and expect `+OK`, `+OK`, and the second value. Send a SET and half of the next frame; the first `+OK` must arrive before the rest is sent. With a one-slot queue and the writer inside a held sync, a pipeline of two SETs must answer `+OK` then `-ERR BUSY`, and the refused key must stay absent after restart. Start a shutdown while a 16-SET pipeline is inside its first sync; all 16 replies must be `+OK` and all 16 values must be durable after restart. A scratch script ran these cases on both servers with the prototype, and they passed. The scenario itself is not written. The patch and the script are in the [throughput record][throughput-study].

## Coverage map to the PDF

The PDF's “What your design should cover” headings map to these sections:

| PDF topic, quoted | Where to read | Code or evidence |
| --- | --- | --- |
| “Requirements and assumptions” | §1: contract and scope | [Configuration](../crates/kv-store/src/config.rs) |
| “High-level architecture” | §2–4: ownership, writes, reads | [Engine](../crates/kv-store/src/engine.rs), [server](../crates/kv-store/src/server.rs) |
| “Clients and protocol” | §1: RESP2 and client | [Codec](../crates/protocol/src/lib.rs), [decoder](../crates/kv-store/src/wire.rs), [client](../crates/client/src/lib.rs), [protocol tests](../tests/validation/src/admission.rs) |
| “Data structures” | §2: hash map, shared bytes, locks | [Map](../crates/kv-store/src/map.rs), [domain types](../crates/kv-store/src/lib.rs), [type tests](../tests/kv-store/doctests.rs) |
| “Storage and durability” | §3, §6–7: sync, replay, omissions | [Writer](../crates/kv-store/src/writer.rs), [recovery](../crates/kv-store/src/disk.rs), [storage tests](../tests/validation/src/storage.rs) |
| “Concurrency control” | §3–4: writer order and read locks | [Writer](../crates/kv-store/src/writer.rs), [map](../crates/kv-store/src/map.rs), [lease tests](../tests/kv-store/engine.rs) |
| “Error handling” | §5: rejection and uncertainty | [Error types](../crates/kv-store/src/lib.rs), [failure tests](../tests/validation/src/durability.rs) |
| “Performance and limits” | §8 and inline alternatives | [Configuration](../crates/kv-store/src/config.rs), [byte budget](../crates/kv-store/src/budget.rs) |
| “Testing” | Validation and its limits | [Full check](../scripts/check.sh), [coverage](validation.md), [persistence model](persistence-model.md) |
| “Extensions (optional)” | §7 and deployment questions | Compaction, rollover, authentication, and replication are proposals, not implemented features. |

## References

- [Design specification](design.md): correctness rules in more detail.
- [Storage format](storage-format.md): binary layout and size limits.
- [Process interface](interfaces.md): startup, options, readiness, and shutdown.
- [Client guide](../crates/client/README.md): API, console, and errors.
- [Interview questions by topic](expectations-vs-reality.md).
- [Interview walkthrough and demo](interview-walkthrough.md).

[comparison-study]: https://github.com/hmemcpy/kv-store/blob/19c58319a6da99b8634797ac86e9e78c1a4fb887/docs/comparison-matrix.md
[core-study]: https://github.com/hmemcpy/kv-store/blob/19c58319a6da99b8634797ac86e9e78c1a4fb887/docs/core-sweeps.md
[transport-study]: https://github.com/hmemcpy/kv-store/blob/19c58319a6da99b8634797ac86e9e78c1a4fb887/docs/transport-experiments.md
[immutability-study]: https://github.com/hmemcpy/kv-store/blob/19c58319a6da99b8634797ac86e9e78c1a4fb887/docs/immutability.md
[storage-study]: https://github.com/hmemcpy/kv-store/blob/19c58319a6da99b8634797ac86e9e78c1a4fb887/docs/comparison-matrix.md#large-record-checksum-and-sustained-rewrite-follow-ups
[sizing-study]: https://github.com/hmemcpy/kv-store/blob/19c58319a6da99b8634797ac86e9e78c1a4fb887/docs/benchmarks.md
[tokio-study]: https://github.com/hmemcpy/kv-store/blob/19c58319a6da99b8634797ac86e9e78c1a4fb887/docs/tokio-comparison.md
[instrumentation-study]: https://github.com/hmemcpy/kv-store/blob/19c58319a6da99b8634797ac86e9e78c1a4fb887/docs/instrumentation-overhead.md
[throughput-study]: https://github.com/hmemcpy/kv-store/blob/539ea658af2f9fb808ae28c5128cb13e0b2a90a7/docs/results/throughput-exploration/README.md
[art-paper]: https://www.db.in.tum.de/~leis/papers/ART.pdf
[masstree-paper]: https://dl.acm.org/doi/10.1145/2168836.2168855
[postgresql-wal]: https://www.postgresql.org/docs/current/runtime-config-wal.html
[sqlite-mmap]: https://sqlite.org/mmap.html
[memcached-gpu]: https://research.nvidia.com/sites/default/files/pubs/2016-10_MemcachedGPU%3A-Scaling-up-Scale-out//hetherington.socc2015.pdf
