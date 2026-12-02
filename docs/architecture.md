# KV server architecture

**One writer makes writes durable and ordered. Reads use the last published in-memory state without waiting for disk I/O.**

The blocking TCP server uses a shared in-memory index and one durable writer. A single append file retains all writes, including overwritten records. There is no rollover, compaction, or configured disk cap.

The alternatives considered below explain each choice using measured results and correctness checks. Benchmarks are not part of the maintained implementation. Measurements apply to the source revisions and Linux-orb workloads linked with each result, not to production hardware. “p99” is the latency at which 99% of measured requests finished.

## Assignment requirements

Source: **Candidate Design Task: Simple Key-Value Store**, November 5, 2026.

> “This is a design exercise only: no implementation is required.”

The assignment requires a justified design for GET and SET. Durability, multiple tenants, compaction, Rust, and performance targets are discretionary choices.

> “The scope is deliberately open.”
>
> “For each area, describe what you chose, the alternatives you considered, and why you picked one over the others.”

**Is this overbuilt for the assignment?** An in-memory HashMap and a simple command loop would be a valid smaller answer. Durable acknowledgements and reads during disk waits account for much of the extra code. The PDF explicitly says: “You decide what the system guarantees (in-memory or durable, single node or distributed, and so on).” Its “Storage and durability,” “Performance and limits,” and “Testing” headings ask for reasoned choices. They do not require compaction, rollover, checksums, versioning, disk budgets, crash recovery, or fsync.

**What is the implementation's scope?** A local blocking server and console must demonstrate SET, GET, overwrite, missing and empty values, concurrent clients, and recovery after restart. Keep the chosen durability and resource-safety guarantees. Use documented defaults rather than add tuning modes. Compaction, authentication, replication, automatic retries, monitoring infrastructure, and further performance experiments are outside this implementation. The optional Tokio adapter is not part of the presentation path. Only the current storage format is supported; backward compatibility and migration machinery are outside the assignment.

## 1. Contract

The single-node store keeps its live data in memory and makes writes durable. It supports GET and unconditional SET over a binary-safe subset of Redis's RESP2 protocol.

- Keys and values are bytes. Empty is valid; a missing key differs from an empty value.
- SET returns OK only after its log record is synced and its value is published in memory.
- Commands run in order on each connection. A SET followed by GET sees that write or a later overwrite.
- Clients are trusted and connect over loopback. All connections use one configured tenant ID; records preserve that ID across restarts.

The dataset must fit in RAM. Compaction, replication, authentication, distribution, transactions across keys, and exactly-once retries are outside the scope. Durability assumes the filesystem and device honor successful file and directory synchronization.

**What is essential for durability, and what is an improvement?** The guarantee needs a durable representation of accepted writes, an unambiguous replay order, sync before OK, exclusive storage ownership, safe recovery, and honest handling of uncertain I/O. This implementation also forbids exposing unsynced values. These requirements do not dictate a particular thread or container design.

| Layer | What it provides | Could a smaller store omit it? |
| --- | --- | --- |
| Validated record framing, checksums, sync, replay, tail repair, directory lock, uncertain-write handling | Durable acknowledgements and corruption detection under the stated failure assumptions | Not without replacing the mechanism or weakening its guarantee |
| Durable log creation and directory sync | Preserve the log's name as well as its contents | File sync alone does not make a newly created name durable |
| One writer thread, queue, batching, RwLocks, shared values, independent GET path | Ordered writes with batching and reads during disk waits | A single command loop could be durable, but would give up read progress during sync; batching is an optimization |
| Request bounds, byte admission, quotas, deadlines | Bound admitted work and live payload bytes | These policies protect memory and connections; log growth is deliberately unbounded |
| Tenant registry, RESP2/TCP, console, optional Tokio adapter | Namespacing, interoperability, access, connection scheduling | Not intrinsic to durability; these define the supported access and namespacing contract |

The assignment states: “Anything not specified here (key and value size limits, encoding, wire protocol, transport) is yours to define. State your assumptions.” The wire protocol is length-prefixed RESP2 over TCP, supported by a [client API and console](../crates/client/README.md).

| PDF API wording | How this server fulfills it |
| --- | --- |
| SET: “Stores the value under the key, overwriting any existing value”; “`OK`, or `ERR <error>` on server error” | Unconditional replacement. RESP2 encodes success as `+OK\r\n` and errors as `-ERR CODE\r\n`. The `quota-order` and `lost-replies` scenarios check overwrite behavior. |
| GET: “Returns the value associated with the key”; “The value, `NULL` if the key does not exist, or `ERR <error>` on server error” | A bulk byte string, a null bulk reply (`$-1\r\n`), or an error. The `protocol` scenario distinguishes missing, empty, and binary values. Shared-decoder and read-lease tests cover byte accounting and refusal under pressure. |

### Alternatives considered: protocol

**Why RESP2 bytes rather than strings or a line protocol? Is this Redis-compatible?** Length framing preserves embedded newlines, zero bytes, and empty values without escaping or UTF-8 validation. The hexadecimal line alternative expanded data and was slower for large payloads; that measured one parser and encoding, not all line protocols. Only GET/SET is supported: clients that send Redis setup commands need adjustment. [Protocol comparison][transport-study].

**Does a tenant ID provide isolation or authentication?** No authentication is implemented. Every accepted connection uses the configured tenant; loopback assumes all local clients are trusted. Persisted tenant IDs preserve ownership across restarts but do not establish a caller's identity. Untrusted access would require authenticated identity binding before admission.

## 2. Components and ownership

| Part | Responsibility |
| --- | --- |
| TCP connection worker | Decode one request, call the store, and send one reply. Enforce framing and socket deadlines. |
| `Engine` and `Store` | `Engine` owns recovery and the writer's lifetime. Workers share `Store` handles for reads and write admission. |
| `Writer` | Own the write queue's consumer, append order, quota decisions, and log handle. |
| `Directory` | Own the data-directory lock and implement durable log creation, replay, and tail repair. |

Each tenant has a `HashMap<Key, Arc<Value>>` behind an `RwLock`. The lock allows concurrent readers or one writer. `Arc` shares immutable value bytes so a response can outlive the map lock without copying the value.

`Key` and `Value` expose read-only byte slices with checked construction. `Reservation` owns a temporary byte charge and releases it on drop. `ReadLease` holds both a value and its charge until the response is finished.

**Implementation:** [domain types](../crates/kv-store/src/lib.rs), [Engine and Store](../crates/kv-store/src/engine.rs), [tenant map](../crates/kv-store/src/map.rs).

### Alternatives considered: data structures

**Why HashMap and RwLock rather than a tree, mutex, or immutable index?** Exact-key access needs no ordering. BTreeMap and finer locking did not establish a qualifying general benefit; replacing RwLock with Mutex raised GET p99 by 84% at 64 read-heavy clients. A full-copy index raised GET/SET p99 by 78%/131% at 4,096 keys. That experiment copied a HashMap and shared values; it says nothing conclusive about persistent trees. Revisit the choice when measured contention justifies its copying or coordination costs. [Map comparisons][core-study].

**Did boxed bytes help, or is “immutable” just style?** The public wrappers were already read-only. `Box<[u8]>` reduced each wrapper from 24 to 16 bytes on x86-64; at 65,536 small entries, sampled peak process memory fell 5.8%, reproduced by boxing keys alone. Small workloads and initial latency results were mixed; longer runs and identical-binary controls did not establish a general speed change. Boxing can reallocate spare capacity. Buffers, indexes, and writer state still need local mutation. [Immutability study][immutability-study].

**What do the types actually prove?** Private fields and checked construction preserve structural facts, such as valid command arguments and owned reservation lifetimes. They do not prove that sync happened, quota remains available, or bytes survived a crash. Those need runtime coordination and evidence. Moving validation later into handlers showed no stable speed benefit. [Boundary comparisons][comparison-study].

## 3. SET commit path

For `SET greeting "hello"`:

1. **Decode and admit.** The decoder checks lengths and reserves bytes before reading each body. `Store::try_set` checks the write's bounds and reservation, then tries the bounded queue. Queue admission is not a commit.
2. **Plan.** The writer takes one job and drains already waiting jobs up to the batch cap. It checks quota changes in order, including earlier writes to the same key in that batch, and reserves map capacity before append.
3. **Append and sync.** It encodes accepted records into `append.aof` and synchronizes the file. A batch shares one sync; sparse traffic is not deliberately delayed to fill it.
4. **Publish.** After sync succeeds, the writer briefly takes the tenant's write lock and updates the map in order. It holds no map lock during disk I/O.
5. **Complete and reply.** The writer releases temporary charges and invokes completion callbacks. The connection sends OK, then handles its next command.

Two writes to the same key in one batch can both succeed even if readers never see the intermediate value. Batching shares I/O; it does not make the batch a transaction. After a crash, unacknowledged records may survive as a prefix.

**Implementation:** [`Writer::process`](../crates/kv-store/src/writer.rs): **append, sync, publish, reply**.

### Alternatives considered: write coordination

**Why not let callers take a log mutex?** That alternative was 14.8% faster with one hot-key client, but lost roughly 87–88% throughput at 64 clients. It formed about three records per sync versus 38–39 for the dedicated writer. This changed batching as well as contention; calling it pure mutex overhead would be wrong. The exact crossover is unknown. [Writer comparison][core-study].

**Why drain immediately instead of waiting for a bigger batch?** A 2 ms batching window raised SET p99 by 147%, 77%, and 327% in qualified sparse, burst, and sustained comparisons. Syncing each SET improved sparse p99 by 19.9% but worsened burst and sustained tails. The sparse result cleared its noise control, yet both arms synced once per record: it is not proof of less work. Opportunistic batching avoids a deliberate delay while sharing sync under load. [Batching trials][core-study].

**Could a custom queue or coalescing repeated keys help?** The custom queue's 2.7–7.0% median gains missed the preselected 10% threshold; its high-contention range crossed zero. Coalescing cut map assignments and lock hold time but gave no reliable throughput win (+4.3%, with a range crossing zero). Keep the standard bounded channel and ordered assignments until those phases justify extra code. Neither comparison isolated every internal wakeup or allocation cost. [Queue and publication trials][core-study].

**Why not publish or acknowledge before sync?** Publishing early exposes a value that the power-loss model can discard. Early acknowledgement was faster (+217% throughput in one 64-client case) but abandoned durable OK. That timing run measured exposure, not observed data loss; a separate fault case and storage model established the ordering risk. These are weaker contracts, not optimizations of this one. [Durability comparisons][comparison-study].

**Can commands on one connection run concurrently?** Not without more ordering machinery. The unfenced alternative let a pipelined GET return old data before the preceding SET's OK while publication was paused. The current worker waits for SET completion before the next command. Multiple connections still overlap; an asynchronous API would not remove the need to await a dependent SET. [Session-order comparison][transport-study].

## 4. GET read path

GET takes a short read lock, finds the value, reserves response bytes, and clones its shared handle. It releases the lock before writing to the socket. No disk access or writer-queue wait is needed.

While a SET is syncing, another connection can read the previous committed value. Once publication happens, it can read the new value. A slow reader can retain the old bytes after an overwrite, so those bytes remain charged until its `ReadLease` is dropped.

### Alternatives considered: reads

**Why not one command loop? Are these reads lock-free?** One loop simplifies map ownership, but the paused-sync comparison prevented its independent GET from completing. Normal read-heavy GET p99 also rose 47% with one client and 406% with 64 clients. The separate path avoids disk waits, not all waits: publication and map growth still hold write locks. The current suite does not deterministically pause sync. [Read-path comparison][core-study].

**Is Arc sharing always cheaper than copying?** No, reference counting costs work and tiny copies can be cheap. But copying 1 MiB under the read lock raised measured lock hold time from 0.39 to 143 µs per GET. Slow-client delay often hid that difference in response latency; some large-value p99 samples were too small for selection. Sharing retains old values, which is why read leases must keep charging them. Allocation counts and a crossover favoring copies were not established. [Value-sharing trials][core-study].

## 5. Failure results

| Result | What the client can conclude |
| --- | --- |
| OK | This write was synced and published. A later write may already have replaced it. |
| Definite rejection | This attempt was not logged: for example, invalid input, BUSY, or a memory quota. |
| OUTCOME_UNKNOWN, timeout, or lost reply | The write may survive. The client cannot infer that it failed. |

Append or sync errors disable further writes. Reads may continue from the published map while its integrity is known; a map-integrity failure stops serving. Disconnecting does not cancel an admitted SET.

### Alternatives considered: error handling

**Why not one generic failure and an automatic retry?** Generic failure erased known rejection without a repeatable speed benefit. Retrying is another unconditional write and can overwrite a peer's newer value; GET cannot prove which attempt committed. Exactly-once retries would need request IDs, retained deduplication state, and a retention policy. The client separates server replies from transport failures and never retries automatically. [Error comparison][comparison-study].

**Can a rejected request still look uncertain to its caller?** Yes. A byte-budget refusal can close the connection while the client is uploading. If the reply is lost, the caller cannot infer rejection from the transport error. Historical controlled fixtures proved non-admission; load-test timing logs could not classify every lost reply. A configured socket deadline also does not cancel an admitted write or bound a stuck filesystem sync.

## 6. Recovery

`append.aof` is a sequence of SET records in writer order. Each record contains a tenant ID, key/value lengths, a header checksum, the bytes, and a record checksum. There is no file header, version, manifest, or segment list. `LOCK` provides exclusive ownership; unrelated files are neither replayed nor deleted.

Before serving, the server:

1. Acquires an OS-backed exclusive lock on the directory. A leftover `LOCK` file alone does not establish ownership.
2. Replays `append.aof` from the beginning. Each record checks both its length header and its contents; the latest record for each tenant/key wins.
3. Truncates only an incomplete final record. Bad checksums, impossible lengths, or a missing log in an established directory stop startup.
4. Syncs the recovered file before exposing values, even if no truncation was needed. A killed process may leave complete but unsynced bytes in the OS cache. The directory is also synced before serving.

Recovery retains valid data when admission limits change between restarts. An over-quota store can keep its data and accept shrinking writes while refusing further growth. Initialization is allowed only for an empty directory; a pre-existing `LOCK` without a log fails closed. Creation syncs the empty log and its directory before serving. Interrupted initialization can require manual inspection; it never silently resets an established store.

**Implementation:** [`Directory::recover`](../crates/kv-store/src/disk.rs), [storage format](storage-format.md).

### Alternatives considered: storage safety

**Why two checksums and a lock?** The header checksum protects lengths before replay trusts them; the record checksum detects payload damage. The OS lock excludes competing owners. Historical alternatives discarded a damaged record as a short tail, returned corrupted bytes, or served stale data from two owners. A leftover LOCK file alone proves nothing. [Storage comparisons][comparison-study].

**Is checksumming free beside disk sync?** No. Removing all checksums cut whole-process CPU per completion by about 65.8% for large values, but accepted corrupted data. Removing just the header checksum saved four bytes without a material large-record speed gain. A faster verified checksum is a possible optimization; deleting detection changes the promise. These measurements do not isolate checksum CPU alone. [Checksum trials][storage-study].

**Why sync during recovery, even without a repaired tail?** A process kill can leave complete unsynced records in the OS cache. Recovery must make those bytes durable before serving them. The storage model demonstrates possible loss without this sync. Ordinary restart success does not establish persistence. [Recovery evidence and limits](persistence-model.md).

**What about compatibility and versioning?** They are deliberately omitted. The decoder assumes this one documented layout; it does not identify or migrate another format. A future format change would need explicit format identification and a separate conversion procedure with recovery tests. Use a fresh directory for this implementation rather than reusing a database from a different layout.

**Can every short tail be repaired safely?** Repair assumes interrupted writes, not arbitrary later damage. A short header or a short body after an intact header is repairable; a checksum mismatch stops startup. There is no separately recorded committed length, so removing whole final records is undetectable, and truncating a committed record can resemble an interrupted append. Checksums do not detect deletion or reordering of whole valid records. Durability depends on successful sync preserving acknowledged bytes; backup and stronger integrity metadata are separate hardening work.

**How long is restart?** Recovery scans the whole log, not just the live values. In the historical no-reclaim diagnostic, warm-cache replay took about 11/23/53–56 seconds at 4/8/16 GiB. Those measurements used their recorded storage layout, not this single-file binary. The harness's readiness timeout is separate from request deadlines. Cold-cache recovery remains unmeasured. [Sizing studies][sizing-study].

## 7. Compaction

**Why omit compaction?** It controls accumulated history, not whether an acknowledged SET survives a crash. Omitting it avoids a rewrite worker, a second map, rewrite budgets, and coordination between file replacement and ongoing writes. This is an assignment-sized store, not an indefinitely running overwrite service.

Every successful SET adds encoded bytes to the same file, even when it replaces a value with a smaller one. There is no configured disk budget or automatic reclaim. The filesystem's available space and maximum file size are the physical limits. An append or sync failure reports `OUTCOME_UNKNOWN` for the attempted batch, disables later writes, and leaves GET serving the last published map. Restart replays retained history; it does not free space.

**What about rollover?** It is deliberately omitted along with manifests and segment bookkeeping. Rollover bounds individual file sizes, not total history. If needed, the writer would finish and sync a batch, create and sync the next file and its directory entry, durably install ordered replay metadata, and only then append to the new file. Every handoff would need interruption tests. Without compaction or retention rules, all rolled files would still be required.

### Alternatives considered: reclaiming disk space

**What does the omission cost?** In the measured overwrite workload, retaining all records used 20–25 times as many log bytes; replay took 165–178 ms versus 4.66–7.16 ms with online compaction after 16,000 operations. These source-pinned experiments establish a space/recovery tradeoff, not a benchmark of the current binary or a production capacity target. We accept this cost to keep the assignment implementation small. [Compaction trials][storage-study].

**How would offline compaction work?** A separate maintenance command, with the server stopped, would:

1. Hold the same exclusive directory lock, replay the log, and keep the latest value for every tenant/key, including tenants not currently served.
2. Ensure enough memory and disk space for the old and replacement files to coexist. If space is insufficient, leave the database intact.
3. Write the latest values as checksummed records to a new temporary file in the same directory and sync it.
4. Atomically rename the replacement over `append.aof`, then sync the directory. Before that sync, either complete log must recover the same state. Do not resume writes until installation is durable.
5. On an uncertain installation, stop maintenance and inspect recovery state. Temporary-file ownership and cleanup would belong to that command, not the normal append path.

This command is not implemented. Validation would need interruption tests around file sync, rename, and directory sync, repeated restart, multi-tenant retention, and memory/disk failures.

**What would online compaction add?** It would need a stable snapshot and a way to retain writes accepted during the rewrite, followed by a writer-coordinated switch. That likely introduces multiple files and replay metadata. It also needs memory/disk budgets and tests proving that newer writes cannot be replaced by stale snapshot values. Offline maintenance avoids this concurrency at the cost of downtime.

## 8. Resource limits

| Default | What it bounds |
| --- | --- |
| 128 connections; 128 queued SETs | Connection workers and pending job count |
| 1 KiB keys; 1 MiB values | Newly admitted SET payloads |
| 64 MiB in-flight bytes | Uploads, queued writes, and read replies |
| 512 MiB tenant and node quotas | Current key/value bytes |
| 4 MiB batches | Work per sync |
| 5-second frame/reply deadlines | Incomplete uploads, idle sessions, and slow replies |

These are tuning defaults, not proven optimal sizes. They do not bound log growth or total process memory.

Defaults and checked overrides live in [Config](../crates/kv-store/src/config.rs). Overrides support boundary tests and operation; they cannot select weaker durability. Fixed internal knobs are 4 KiB connection buffers, a 64 KiB append buffer, and a 2 ms listener/shutdown poll. The writer blocks on its queue when idle.

### Alternatives considered: limits and connection handling

**Why keep both job and byte limits? Is 512 MiB a process-memory cap?** Count-only admission reached about 112 MiB of reservations with 112 maximum-value clients; the 64 MiB arm held about 63 MiB. Command and key bytes explain why it did not fit 64 maximum-value writes. These are payload charges, not total process memory: map capacity, allocations, stacks, and old reader-held bytes need separate headroom. [Admission comparisons][core-study].

**Did the defaults actually bind? Why keep overrides?** With one pending command per connection, 128 connections cannot fill 128 queue slots while another write is active. Queue-pressure tests raised the connection limit. Overrides let ordinary binaries test memory and connection boundaries and recovery under lowered limits without weaker durability modes. Historical 4/8/16 GiB disk-cap trials measured a policy not present in this unbounded log. Enforcement measurements do not establish optimal sizing. [Default-size studies][sizing-study].

**Where does throughput stop scaling?** A rough write ceiling is records per batch divided by append, sync, and publication time. More clients add waiting or rejection once the writer is saturated. Bigger batches can delay readers; checksums and copying may dominate before disk sync does. Production saturation rates and precise crossovers are unestablished: some high-rate runs saturated the load generator instead. [Load methodology][sizing-study].

**Would Tokio make it faster?** Its clear measured benefit was fewer threads: about 132 blocking threads versus 11 Tokio threads with 128 idle sockets plus a probe. Hot-load throughput ranges overlapped, so the blocking server remains the default. Tokio is an optional TCP adapter outside the default build; it shares the engine and full checks. File sync runs on dedicated threads, not async runtime workers. [Transport comparison][tokio-study].

## Validation

The full validation gate runs formatting, compiler and lint checks, unit/integration and compile-fail tests, and 16 real TCP/subprocess scenarios against each supported transport. Checks include binary framing, limits, ordering, restart, corruption, real partial-write failure, and retained append history. A separate persistence model checks possible stable-storage outcomes for log creation, append, and recovery.

**Which tradeoffs do the results support?** A dedicated writer batches well under contention, but a mutex won at low load. Integrity work was expensive for large values; Tokio mainly saved threads. The design preserves the chosen guarantees without winning every workload. The measurements do not establish optimal defaults.

**Do these tests prove durability?** No physical power-loss certification is claimed. Process kills leave the OS cache intact; the independent persistence model is not the filesystem implementation. Real subprocess tests cover framing, ownership, recovery, and a partial append failure. Separate syscall tracing checked sync-before-OK and an injected write-sync failure on both transports. The maintained suite does not inject sync or directory-sync failures or pause publication deterministically. [Exact coverage limits](validation.md).

**How did you avoid convenient benchmark results?** The comparisons paired alternatives on the same host/revision, alternated order, used noise controls, and separated unsent load, refusal, uncertainty, and completed latency. Scheduled arrivals exposed demand that waiting clients hide, but an overloaded generator could not establish server capacity. Undersampled p99 results were excluded from selection. Removing instrumentation gave no repeatable speedup across 64 trials, not proof it was free; the exporter was omitted because the assignment does not need it. The historical comparison suite's passing alternatives and deliberate weaker-contract examples establish only their tested cases. [Method][sizing-study], [instrumentation control][instrumentation-study], [comparison record][comparison-study].

**Why keep correctness tests but not benchmarks?** Correctness tests protect the supported protocol, admission, ordering, and recovery guarantees as code changes. The performance comparisons answered design questions; they are evidence for the choices above, not a maintained product or release gate. Their sources and raw measurements remain available in Git history.

**What remains before real deployment?** Test the actual device/filesystem, cold-cache replay, representative load, memory budgets, and backup/restore procedures. Define recovery-time goals and authenticate untrusted callers. Replication needs a new acknowledgement/failover contract; values or datasets beyond RAM need a different storage path. These are deferred work, not implemented features. All present validation runs in orbs, with no GitHub CI compute.

## Coverage map to the PDF

Assignment section: “What your design should cover.”

| PDF topic, quoted | Design section | Implementation and evidence |
| --- | --- | --- |
| “Requirements and assumptions” | §1: single node, RAM-sized dataset, trusted loopback, durable OK, explicit exclusions | [Config](../crates/kv-store/src/config.rs); `configuration` rejects non-loopback binding and inconsistent limits. |
| “High-level architecture” | §2–4: connection workers, shared Store, one writer, independent reads | [Engine](../crates/kv-store/src/engine.rs), [server](../crates/kv-store/src/server.rs); `visibility-and-session-order` checks session order and later peer reads. |
| “Clients and protocol” | §1 and the API table: RESP2 framing, binary bytes, missing versus empty, client/console | [Decoder and replies](../crates/kv-store/src/resp.rs), [client](../crates/client/src/lib.rs); `protocol`, `request-limits`, and [client tests](../tests/client/client.rs). |
| “Data structures” | §2: HashMap, short RwLock guards, immutable bytes, shared values and owned reservations | [Map](../crates/kv-store/src/map.rs), [budget](../crates/kv-store/src/budget.rs); [payload tests](../tests/kv-store/payload.rs), [read-lease tests](../tests/kv-store/engine.rs), and compile-fail checks. |
| “Storage and durability” | §3, §6–7: sync before publication, checksummed append file, recovery; compaction and rollover deliberately omitted | [Writer](../crates/kv-store/src/writer.rs), [Directory](../crates/kv-store/src/disk.rs); `process-crash`, `io-failures`, `corruption-and-truncation`, and `append-history`. Physical power loss remains unverified. |
| “Concurrency control” | §3–4: serialized writes, ordered sessions, reads without disk waits, lock lifetimes | [Writer loop](../crates/kv-store/src/writer.rs), [map](../crates/kv-store/src/map.rs); `visibility-and-session-order`, `slow-reader`, and lease tests. Current tests do not deterministically pause sync. |
| “Error handling” | §5: rejection versus uncertainty, disabled writes, no automatic retry | [Error types](../crates/kv-store/src/lib.rs), [client](../crates/client/src/lib.rs); `io-failures`, `lost-replies`, and client framing/timeout tests. |
| “Performance and limits” | §8: batching, bounded work, memory limits, unbounded log growth, competing costs | [Config](../crates/kv-store/src/config.rs), [budget](../crates/kv-store/src/budget.rs); connection, request, in-flight, quota, and batch checks. Timings are historical, not guarantees. |
| “Testing” | Validation: real server processes plus an independent storage model, with stated gaps | [Full gate](../scripts/check.sh), [subprocess tests](../tests/validation/src/main.rs), [persistence model](../tests/persistence-model/src/persistence.rs), [coverage limits](validation.md). No CI compute. |
| “Extensions (optional)” | Deferred: offline compaction (§7); authentication before untrusted access; replication with a new acknowledgement contract; streamed storage for datasets or values beyond RAM | These extensions are not implemented or claimed as fulfilled features. The tenant ID leaves a place for future identity binding; it does not provide authentication. |

## References

- [README demo](../README.md#end-to-end-demo-blocking-server): console SET, GET, shutdown, and restart.
- [Configuration](../crates/kv-store/src/config.rs) and [full limits](storage-format.md#serving-limits-and-disk-space): knobs and validation rules.
- [Current validation and gaps](validation.md): what the maintained checks actually establish.
- [Comparison record][comparison-study]: historical source pins and evidence, including decisions whose scope has since changed. The choices in this overview define the current implementation.
- [Design specification](design.md): invariants and correctness requirements.

[comparison-study]: https://github.com/hmemcpy/kv-store/blob/19c58319a6da99b8634797ac86e9e78c1a4fb887/docs/comparison-matrix.md
[core-study]: https://github.com/hmemcpy/kv-store/blob/19c58319a6da99b8634797ac86e9e78c1a4fb887/docs/core-sweeps.md
[transport-study]: https://github.com/hmemcpy/kv-store/blob/19c58319a6da99b8634797ac86e9e78c1a4fb887/docs/transport-experiments.md
[immutability-study]: https://github.com/hmemcpy/kv-store/blob/19c58319a6da99b8634797ac86e9e78c1a4fb887/docs/immutability.md
[storage-study]: https://github.com/hmemcpy/kv-store/blob/19c58319a6da99b8634797ac86e9e78c1a4fb887/docs/comparison-matrix.md#large-record-checksum-and-sustained-rewrite-follow-ups
[sizing-study]: https://github.com/hmemcpy/kv-store/blob/19c58319a6da99b8634797ac86e9e78c1a4fb887/docs/benchmarks.md
[tokio-study]: https://github.com/hmemcpy/kv-store/blob/19c58319a6da99b8634797ac86e9e78c1a4fb887/docs/tokio-comparison.md
[instrumentation-study]: https://github.com/hmemcpy/kv-store/blob/19c58319a6da99b8634797ac86e9e78c1a4fb887/docs/instrumentation-overhead.md
