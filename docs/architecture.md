# KV server architecture

**One writer makes writes durable and ordered. Reads use the last published in-memory state without waiting for disk I/O.**

This is the presentation guide for the current server. Walk through the sections in order, then use the source links for questions. The blocking server is the main path; storage details and historical measurements are supporting material.

## What the assignment actually requires

Source: **Candidate Design Task: Simple Key-Value Store**, November 5, 2026, the supplied PDF. Quotes below come from that assignment, not from our later `design.md`.

> “This is a design exercise only: no implementation is required.”

The implementation is supporting evidence beyond the assignment. The PDF does not mandate durability, multiple tenants, compaction, Rust, or a particular performance target. Those are choices we must justify.

> “The scope is deliberately open.”
>
> “For each area, describe what you chose, the alternatives you considered, and why you picked one over the others.”

The walkthrough explains those choices. The coverage map at the end connects every requested topic to the explanation, code, and available checks. It does not treat passing tests as proof that every design choice is optimal.

## 1. Start with the promise

“This is a single-node, in-memory key-value store with durable writes. It supports GET and unconditional SET over a small, binary-safe subset of Redis's RESP2 protocol.”

- Keys and values are bytes. Empty is valid; a missing key differs from an empty value.
- SET returns OK only after its log record is synced and its value is published in memory.
- Commands run in order on each connection. A SET followed by GET sees that write or a later overwrite.
- Clients are trusted and connect over loopback. All connections use one configured tenant ID; records preserve that ID across restarts.

The dataset must fit in RAM. Replication, authentication, distribution, transactions across keys, and exactly-once retries are outside the scope. Durability assumes the filesystem and device honor successful file and directory synchronization.

The PDF leaves the boundary open: “Anything not specified here (key and value size limits, encoding, wire protocol, transport) is yours to define. State your assumptions.” We choose length-prefixed RESP2 over TCP because arbitrary bytes need no escaping. Plain text lines would need escaping or restricted values. The [client API and console](../crates/client/README.md) provide a runnable caller; this is not a complete Redis implementation.

| PDF API wording | How this server fulfills it |
| --- | --- |
| SET: “Stores the value under the key, overwriting any existing value”; “`OK`, or `ERR <error>` on server error” | Unconditional replacement. RESP2 encodes success as `+OK\r\n` and errors as `-ERR CODE\r\n`. The `quota-order` and `lost-replies` scenarios check overwrite behavior. |
| GET: “Returns the value associated with the key”; “The value, `NULL` if the key does not exist, or `ERR <error>` on server error” | A bulk byte string, a null bulk reply (`$-1\r\n`), or an error. The `protocol` scenario distinguishes missing, empty, and binary values. Shared-decoder and read-lease tests cover byte accounting and refusal under pressure. |

## 2. Give each part one owner

| Part | Responsibility |
| --- | --- |
| TCP connection worker | Decode one request, call the store, and send one reply. Enforce framing and socket deadlines. |
| `Engine` and `Store` | `Engine` owns recovery and the writer's lifetime. Workers share `Store` handles for reads and write admission. |
| `Writer` | Own the write queue's consumer, append order, quota decisions, active log, and manifest changes. |
| `Directory` | Own the data-directory lock and implement file creation, replay, synchronization, and manifest installation. |

Each tenant has a `HashMap<Key, Arc<Value>>` behind an `RwLock`. The lock allows concurrent readers or one writer. `Arc` shares immutable value bytes so a response can outlive the map lock without copying the value.

`Key` and `Value` expose read-only byte slices with checked construction. `Reservation` owns a temporary byte charge and releases it on drop. `ReadLease` holds both a value and its charge until the response is finished.

HashMap suits exact-key access; an ordered tree adds ordering we do not use. Copying values would avoid shared ownership but would copy large payloads while holding the read lock. A full-copy immutable index would shorten reader coordination at the cost of rebuilding the index on writes. These alternatives were measured historically; none justified replacing this combination generally.

**Code stops:** [domain types](../crates/kv-store/src/lib.rs), [Engine and Store](../crates/kv-store/src/engine.rs), [tenant map](../crates/kv-store/src/map.rs).

## 3. Follow one SET through the commit path

Use `SET greeting "hello"` as the running example.

1. **Decode and admit.** The decoder checks lengths and reserves bytes before reading each body. `Store::try_set` checks the write's bounds and reservation, then tries the bounded queue. Queue admission is not a commit.
2. **Plan.** The writer takes one job and drains already waiting jobs up to the batch cap. It checks quota and disk changes in order, including earlier writes to the same key in that batch, and reserves map capacity before append.
3. **Append and sync.** It encodes accepted records into the active log and synchronizes the file. A batch shares one sync; sparse traffic is not deliberately delayed to fill it.
4. **Publish.** After sync succeeds, the writer briefly takes the tenant's write lock and updates the map in order. It holds no map lock during disk I/O.
5. **Complete and reply.** The writer releases temporary charges and invokes completion callbacks. The connection sends OK, then handles its next command.

Two writes to the same key in one batch can both succeed even if readers never see the intermediate value. Batching shares I/O; it does not make the batch a transaction. After a crash, unacknowledged records may survive as a prefix.

**Code stop:** [`Writer::process`](../crates/kv-store/src/writer.rs). Its central rule is **append, sync, publish, reply**.

One writer makes log order and batching explicit. A mutex-owned writer is a credible simpler alternative at low load, but moves disk work into connection workers and changes contention. Syncing each SET avoids batching logic; deliberately waiting for a batch can improve grouping but delays sparse writes. We keep a standard bounded channel and drain only work already waiting.

## 4. GET bypasses the writer

GET takes a short read lock, finds the value, reserves response bytes, and clones its shared handle. It releases the lock before writing to the socket. No disk access or writer-queue wait is needed.

While a SET is syncing, another connection can read the previous committed value. Once publication happens, it can read the new value. A slow reader can retain the old bytes after an overwrite, so those bytes remain charged until its `ReadLease` is dropped.

**Why not one command loop?** It would simplify map ownership, but synchronous disk work could stall reads. The chosen design pays for short map locks to keep committed reads independent of disk latency. Reads can still wait during map publication; they are not lock-free.

## 5. Separate rejection from uncertainty

| Result | What the client can conclude |
| --- | --- |
| OK | This write was synced and published. A later write may already have replaced it. |
| Definite rejection | This attempt was not logged: for example, invalid input, BUSY, a quota, or the disk budget. |
| OUTCOME_UNKNOWN, timeout, or lost reply | The write may survive. The client cannot infer that it failed. |

Append or sync errors disable further writes. Reads may continue from the published map while its integrity is known; a map-integrity failure stops serving. Disconnecting does not cancel an admitted SET. Retrying is a new unconditional write and can overwrite another client's newer value.

A generic failure reply would be simpler, but would erase the distinction between a definite refusal and a write that might have committed. The client therefore exposes server replies separately from transport failures and never retries automatically.

## 6. Rebuild memory from an explicit durable history

The append-only log is split into one writable **active segment** and older **sealed segments**. A checksummed **manifest** lists their replay order, the exact sealed lengths, and the active segment. It decides which files belong to the database; scanning filenames does not.

Before serving, the server:

1. Acquires an OS-backed exclusive lock on the directory. A leftover `LOCK` file alone does not establish ownership.
2. Validates the manifest and replays its sealed segments, then the active segment. Each record checks both its length header and its contents.
3. Repairs only an incomplete final active record. Bad checksums, missing listed files, and sealed-length mismatches stop startup.
4. Syncs the recovered active file before exposing values, even if no truncation was needed. A killed process may leave complete but unsynced bytes in the OS cache.

Recovery retains valid historical data even when current admission limits are lower. An over-quota store can keep its data and accept shrinking writes while refusing further growth. Initialization is allowed only for an empty directory.

An in-memory-only store would meet the PDF's open scope with much less code. We chose durable writes to make restart behavior explicit. Periodic background sync could acknowledge faster, but would weaken what OK promises. Replacing the entire data file on every SET would preserve a simple recovery shape at a much higher write cost.

**Code stop:** [`Directory::recover`](../crates/kv-store/src/disk.rs). [Storage format](storage-format.md) holds the byte-level details.

## 7. Rewrite old history while new writes continue

Repeated overwrites grow the log without growing the live map. Rotation seals the old active file and creates a new one. The writer installs a synced, atomically renamed manifest and syncs the directory before appending to the new active file.

A background compactor replays a fixed sealed prefix and writes its latest value for each tenant/key to a separate file. Normal writes continue in the active log. The worker builds and syncs output; **only the writer installs the replacement manifest**.

The new manifest replaces that prefix while retaining any newer sealed segments and the active segment. Old files are deleted only after the manifest switch is durable. If installation becomes uncertain, writes stop and potentially needed files remain for recovery to resolve.

Compaction needs extra RAM and disk space before it can reclaim either. It skips work that cannot fit its budgets. Reaching the disk limit can therefore require rejecting writes rather than completing a rewrite.

Appending forever is simpler but grows disk use and replay time. Pausing writes for a full rewrite is simpler than online compaction but interrupts service. Online compaction is a deliberate complexity cost, not an assignment requirement.

**Code stop:** [private compaction module](../crates/kv-store/src/writer/compaction.rs). File operations remain in `Directory`.

## 8. Bound the work and state the tradeoffs

| Default | What it bounds |
| --- | --- |
| 128 connections; 128 queued SETs | Connection workers and pending job count |
| 1 KiB keys; 1 MiB values | Newly admitted SET payloads |
| 64 MiB in-flight bytes | Uploads, queued writes, and read replies |
| 512 MiB tenant and node quotas | Current key/value bytes |
| 8 GiB log budget | Encoded log bytes, including overwrites |
| 4 MiB batches; 64 MiB segment target | Work per sync and rotation frequency |
| 1 GiB compaction memory; 256 MiB minimum reclaim | Rewrite memory and whether a rewrite is worthwhile |
| 5-second frame/reply deadlines | Incomplete uploads, idle sessions, and slow replies |

These are tuning defaults, not proven optimal sizes. Logical-byte quotas do not bound total process memory: maps, allocations, stacks, and compaction add overhead. A segment target is soft between batches; the disk budget remains enforced. Socket deadlines do not cancel an admitted write.

Defaults and checked overrides live in [Config](../crates/kv-store/src/config.rs). Overrides support boundary tests and operation; they cannot select weaker durability. Fixed internal knobs are 4 KiB connection buffers, a 64 KiB append buffer, a 10 ms idle compaction poll, and a 2 ms listener/shutdown poll. Compaction uses an 8 KiB I/O buffer and a conservative 256-byte per-entry allowance, not an exact memory bound.

Counting jobs alone would miss large requests and unfinished uploads. Byte reservations bound that payload separately. Rejecting excess work gives a bounded failure mode; an unlimited queue would turn overload into growing memory use and latency.

The dedicated writer limits write throughput; batching amortizes sync cost. Large batches can lengthen publication locks. Compaction competes for CPU, disk, and RAM. Historical comparisons supported these choices but did not establish a universal throughput winner.

## Close with what was verified

The last code-validation run passed formatting, compiler and lint checks, 39 tests, and 19 real TCP/subprocess scenarios against each supported transport. Checks include binary framing, limits, ordering, restart, corruption, real partial-write failure, rotation, and compaction. A separate persistence model checks possible stable-storage outcomes.

**Do not claim physical power-loss certification.** Process kills leave the OS cache intact. Precise fault hooks and benchmark machinery are retired; the current suite does not reproduce every historical failure boundary.

The blocking server is the presentation and demo path. Tokio remains an optional TCP adapter with the same engine and correctness checks, outside the default build. No async runtime enters the storage core.

Unit tests alone would miss socket framing, process ownership, and recovery effects. Real subprocess checks cover those boundaries; the independent model covers possible power-loss orderings that a process kill cannot reproduce. Neither approach proves the other correct.

## Coverage map to the PDF

The quoted names below are the PDF's numbered areas under “What your design should cover.” Code implements our selected answers; the PDF itself primarily requires their explanation and justification.

| PDF topic, quoted | Where to present our answer | Implementation and evidence |
| --- | --- | --- |
| “Requirements and assumptions” | §1: single node, RAM-sized dataset, trusted loopback, durable OK, explicit exclusions | [Config](../crates/kv-store/src/config.rs); `configuration` rejects non-loopback binding and inconsistent limits. |
| “High-level architecture” | §2–4: connection workers, shared Store, one writer, independent reads | [Engine](../crates/kv-store/src/engine.rs), [server](../crates/kv-store/src/server.rs); `visibility-and-session-order` checks session order and later peer reads. |
| “Clients and protocol” | §1 and the API table: RESP2 framing, binary bytes, missing versus empty, client/console | [Decoder and replies](../crates/kv-store/src/resp.rs), [client](../crates/client/src/lib.rs); `protocol`, `request-limits`, and [client tests](../tests/client/client.rs). |
| “Data structures” | §2: HashMap, short RwLock guards, immutable bytes, shared values and owned reservations | [Map](../crates/kv-store/src/map.rs), [budget](../crates/kv-store/src/budget.rs); [payload tests](../tests/kv-store/payload.rs), [read-lease tests](../tests/kv-store/engine.rs), and compile-fail checks. |
| “Storage and durability” | §3, §6–7: sync before publication, checksummed log, manifest, recovery, compaction | [Writer](../crates/kv-store/src/writer.rs), [Directory](../crates/kv-store/src/disk.rs); `process-crash`, `io-failures`, `corruption-and-truncation`, `rotation`, and `compaction`. Physical power loss remains unverified. |
| “Concurrency control” | §3–4: serialized writes, ordered sessions, reads without disk waits, lock lifetimes | [Writer loop](../crates/kv-store/src/writer.rs), [map](../crates/kv-store/src/map.rs); `visibility-and-session-order`, `slow-reader`, and lease tests. Current tests do not deterministically pause sync. |
| “Error handling” | §5: rejection versus uncertainty, disabled writes, no automatic retry | [Error types](../crates/kv-store/src/lib.rs), [client](../crates/client/src/lib.rs); `io-failures`, `lost-replies`, and client framing/timeout tests. |
| “Performance and limits” | §8: batching, bounded work, memory/disk headroom, competing costs | [Config](../crates/kv-store/src/config.rs), [budget](../crates/kv-store/src/budget.rs); connection, request, in-flight, quota, disk, batch, and compaction-memory checks. Timings are historical, not guarantees. |
| “Testing” | Closing section: real server processes plus an independent storage model, with stated gaps | [Full gate](../scripts/check.sh), [subprocess tests](../tests/validation/src/main.rs), [persistence model](../tests/persistence-model/src/persistence.rs), [coverage limits](validation.md). No CI compute. |
| “Extensions (optional)” | Deferred: authentication before untrusted access; replication with a new acknowledgement contract; streamed storage for datasets or values beyond RAM | These extensions are not implemented or claimed as fulfilled features. The tenant ID leaves a place for future identity binding; it does not provide authentication. |

The format guidance says, “Aim for something a teammate could read in 15 to 20 minutes.” Use the main walkthrough for that discussion and open the linked details only when asked. It also says, “You may use AI assistants, but the answers are solely yours.” The implementation and this mapping support the explanation; the presenter still needs to own and defend every decision.

## Keep these references for follow-up questions

- [README demo](../README.md#end-to-end-demo-blocking-server): console SET, GET, shutdown, and restart.
- [Configuration](../crates/kv-store/src/config.rs) and [full limits](storage-format.md#serving-limits-and-disk-space): knobs and validation rules.
- [Current validation and gaps](validation.md): what the maintained checks actually establish.
- [Expectations vs reality](expectations-vs-reality.md): interview Q&A and historical performance tradeoffs.
- [Our later design proposal](design.md): the fuller design and original experiment plan. This is not the assignment PDF or a guide to today's build targets.

Source baseline: [6bbe7e0](https://github.com/hmemcpy/kv-store/commit/6bbe7e03944298ba348a36ecc9fea768a72f6bb2). This overview maps the assignment PDF to the implemented choices, condenses the supporting docs, and introduces no server behavior change. Test results above refer to that baseline's completed orb run; writing this document is not a new test run.
