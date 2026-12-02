# A small, durable key-value store

**Historical design proposal, not the assignment PDF.** Start with the [current architecture walkthrough](architecture.md) for the presentation and the mapping to the PDF's requirements. This document preserves the original choices and experiment plan; benchmark drivers and fault hooks have since been retired. Use [current validation coverage](validation.md) and [expectations vs reality](expectations-vs-reality.md) for what was implemented and measured, including gaps.

## Scope and assumptions

This is an interview design for a single-node store exposing GET and SET. The goal is a small implementation whose concurrency and recovery rules I can explain and test. Performance matters within those guarantees.

The server runs on one machine and binds to loopback. All local clients are trusted and share one configured, stable tenant ID. Internally, a tenant registry maps IDs to stores, and persisted records contain that ID. Multiple authenticated tenants and distribution are future extensions. The live dataset fits in RAM. Keys and values are byte sequences.

The initial baseline uses Rust's standard library, blocking TCP connections, a dedicated writer thread, and a background compactor. The owner subsequently approved Tokio in tests, benchmarks, and the TCP connection layer. The blocking baseline remains a comparison reference, and an async connection layer retains the dedicated writer and the same guarantees. Suggested numeric limits below are starting assumptions. No throughput or latency claims have been measured.

The durability promise assumes a local filesystem and storage device that honor successful file and directory synchronization. Later storage damage is a separate failure mode. Checksums detect accidental corruption with finite probability.

## API and guarantees

GET returns the current value or a missing result. An empty value is distinct from missing. SET inserts or unconditionally replaces a value. A successful SET means its log record has been synced and its effect published in memory. A later SET may already have superseded it by the time its client receives the reply.

Each operation has a single visibility point. GET observes the map while holding its read lock. SET becomes visible when the writer updates the map after synchronization. A GET overlapping a SET can see the previous value or the new value. A GET issued after a successful SET sees that value or a subsequent overwrite.

Requests execute in order on each connection. A connection waits for its SET result before executing its next command. Other connections can read committed values during disk synchronization.

Two writes to the same key in one batch can both succeed. Applying them under one tenant write lock can hide the intermediate value from readers. Initially, replay and publication retain their accepted order. Coalescing redundant map assignments is an optional optimization.

A batch shares a synchronization operation. Each SET retains its own guarantee. An unacknowledged batch can leave a recoverable prefix after a crash.

## Components and ownership

```mermaid
flowchart LR
  Clients --> Listener[Loopback listener]
  Listener --> Connections[Bounded connection threads]
  Connections -->|GET| Maps[Tenant maps with read/write locks]
  Connections -->|SET| Queue[Bounded write queue]
  Queue --> Writer[Single writer thread]
  Writer -->|append and sync| AOF[Active AOF segment]
  Writer -->|publish| Maps
  Writer -->|result| Connections
  Sealed[Sealed AOF segments] --> Compactor
  Compactor --> Replacement[Compacted segment]
  Writer --> Manifest[Manifest installation]
```

A tenant map is a heap-allocated HashMap behind an RwLock, shared through Arc. GET clones an Arc to immutable value bytes and releases the lock before socket output. The writer exclusively owns the active log handle and is the only normal-operation mutator of tenant maps. The listener acquires a connection slot before creating a thread.

The writer queue uses a bounded multi-producer, single-consumer channel. Each job carries a typed command, its tenant handle, resource reservations, and a reply channel. A dropped reply receiver does not cancel an accepted write. The writer continues its normal durability sequence.

A dedicated process-level exclusive lock protects the data directory throughout recovery and serving. A persistent marker file alone is insufficient because crashes leave stale markers. The implementation must use an OS-backed lock available on the selected Rust/platform target.

On graceful shutdown, stop admission, finish accepted writes, finish or abandon compaction safely, and join worker threads. Crash recovery remains necessary even with orderly shutdown support.

## Why this concurrency model

One writer provides an explicit append order and makes batching straightforward. Per-tenant locks allow reads while synchronization is in progress. No map lock is held during disk or network I/O. Applying a large batch or growing a HashMap can still hold a write lock long enough to affect read latency.

The strongest simpler alternative is a Redis-style command loop owning all maps. That removes concurrent map access, but synchronous durability can delay command execution, including reads. The separate read path is justified by the chosen requirement to continue serving committed values during slow synchronization.

ArcSwap and persistent maps could reduce reader lock contention. They introduce snapshot construction and retention costs. Per-key atomic slots still need a strategy for concurrent insertion into the key index. I would revisit those choices only after measuring publication contention.

Blocking connection threads are adequate for the initial bounded local workload. Tokio is an alternative if many idle connections make that model costly. It could replace network scheduling while the dedicated writer keeps its role. Rayon supplies CPU parallelism that this baseline does not require.

## Protocol and types

Use RESP2 arrays of bulk strings for GET key and SET key value. Match command names case-insensitively and preserve key/value bytes exactly. Require CRLF in protocol delimiters, including when split across socket reads. Consume payloads by byte length, so CRLF inside a value is ordinary data.

Replies are +OK, a bulk byte string, a null bulk string for missing, or an error beginning with -ERR. Empty keys and values are valid, following Redis byte-string semantics. This corrects the earlier proposed empty-key rejection, which had no workload justification.

The reader handles bounded headers, checked decimal arithmetic, exact body lengths, partial reads, and unread bytes for subsequent requests. A command decoder constructs Get or Set only after its argument structure is valid. A complete bounded unsupported command gets an error and the connection can continue. Malformed or oversized requests close the connection after an error where practical. Socket read/write deadlines limit incomplete requests and slow replies.

Types own invariants. Key and Value have private representations and checked constructors. The storage interface accepts typed operations and returns store results. RESP request types, socket errors, and memory reservations live in the surrounding server layers. An admitted job owns its reservation until memory is released or transferred to stored-data accounting. Verified AOF records can only be constructed after checksum and structural checks.

The protocol is a documented GET/SET subset. Redis clients that automatically send additional setup commands may require configuration. Redis's RESP2 format supplies interoperability for these request shapes, while our durability contract and storage format are explicitly our own.

## Rust design requirements

Use idiomatic safe Rust throughout the server, integration harness, and benchmark variants. Forbid unsafe code in project crates with `#![forbid(unsafe_code)]`. Prohibit `unwrap()` and `expect()` in production and benchmark code. The owner subsequently permitted `unwrap()` in tests, with any Clippy allowance scoped to test code; `expect()` remains prohibited. Use Clippy's `unwrap_used` and `expect_used` deny lints alongside formatting and compiler checks. Test functions can return Result and use assertions to describe expected behavior. Production control flow must handle invalid input, channel closure, poisoned locks, and I/O failure explicitly. Avoid unchecked indexing, lossy length conversions, and panic-based handling of expected failures.

The type-driven approach follows Alexis King's “Parse, don't validate”. Boundary functions preserve established facts in their return types. A successful check followed by returning the original unrestricted representation loses that information. Private fields, fallible constructors, and exhaustive matching carry the invariant into subsequent operations. [Parse, don't validate](https://lexi-lambda.github.io/blog/2019/11/05/parse-don-t-validate/)

| Invariant | Rust representation and responsibility |
|---|---|
| Command arguments match the operation | An enum with Get containing a Key and Set containing a Key and Value. Each variant owns exactly its required fields. |
| Identifiers cannot be confused | Distinct TenantId, SegmentId, and ManifestGeneration newtypes. |
| Input satisfies structural bounds | Key and Value have private fields and checked construction. Empty byte strings remain valid. Policy-dependent admission stays explicit. |
| A batch contains work | A batch owns its first job plus remaining jobs, giving direct access to the first job without optional extraction. |
| A manifest has exactly one active segment | A required active field and an ordered sealed collection. Parsing checks uniqueness and supported format versions. |
| A segment permits the appropriate operations | Active and sealed segment types expose append and replay capabilities respectively. Sealing consumes active ownership. |
| A resource reservation is released once | An owned, non-Clone reservation moves with the job and releases its charge through Drop. Explicit transfer handles committed storage accounting. |
| Acknowledgement follows the required operations | Private completion types are created by the successful sync/publication path. Rejected and outcome-unknown errors are separate enum variants. |
| Missing differs from an empty value | Option<Value> for lookup, with Some containing an empty value allowed. |

Use ownership and borrowing to express resource lifetimes. Move a SET's owned bytes into its job and eventually into storage. Borrow slices for encoding and lookup. Clone Arc handles where a reader must outlive the map lock. Hold lock guards in short lexical scopes. Keep filesystem and socket operations outside map locks. Prefer safe standard-library synchronization over custom atomic pointer or memory-reclamation implementations.

Keep transformations such as command parsing, record encoding, quota calculations, and manifest construction pure where practical. Put network, disk, clock, and synchronization effects behind small interfaces that support the planned integration fault injection. Introduce traits where there is an actual alternative or boundary to substitute. Use ordinary structs, enums, methods, iterators, and explicit loops as appropriate, with abstractions proportional to the invariant they enforce.

Represent fallible operations with Result and typed error enums, implement Display and std::error::Error, and propagate failures with context. Preserve the distinction between a definite rejection and an uncertain outcome through every layer. Types constrain legal transitions, while runtime I/O results and integration tests establish that effects happened. Quotas, available disk space, and filesystem state change over time and require coordinated runtime checks.

Review gates include cargo fmt, cargo check, and cargo clippy across all targets with unsafe forbidden and unwrap/expect denied except the owner's test-only unwrap allowance. Compile-fail tests check selected public construction and state-transition restrictions. Integration tests cover observable invariants and failure paths. Benchmark variants follow these safety rules as well. A speed advantage obtained by weakening safety or durability must be identified as a changed contract.

## Admission, batching, and failure results

Starting configurable limits are 128 active connections, 1 KiB keys, and 1 MiB values. Cap header length, argument count, total request size, queued job count, and total in-flight bytes. Reserve memory before reading a declared body. Configure tenant and node logical-data quotas, with additional process headroom for map overhead, connection stacks, reader-retained values, and compaction.

The writer checks quota changes in accepted order, including earlier accepted writes in its current batch. Before append, prepare the owned values and reserve any required map capacity where feasible. A successful disk sync must not be followed by an avoidable allocation failure during publication. Unexpected fatal publication failure ends serving and relies on replay.

Opportunistic batching starts with one queued SET, drains already waiting jobs up to a byte cap, and syncs immediately. It adds no deliberate waiting window. The cap includes encoded record overhead and accommodates one maximum legal record. A job that exceeds the remaining batch space stays reserved and becomes the first job of the next batch.

| Outcome | Client reply | Meaning |
|---|---|---|
| Committed | OK | Synced and published |
| Invalid or oversized request | ERR INVALID_REQUEST / TOO_LARGE | Rejected before logging |
| Memory or data quota exceeded | ERR QUOTA_EXCEEDED | Rejected before logging |
| Temporary admission capacity exhausted | ERR BUSY | Rejected before logging |
| Disk budget exhausted | ERR DISK_LIMIT | Rejected before logging |
| Writes already disabled | ERR WRITES_UNAVAILABLE | This attempt was never logged |
| Append or sync result uncertain | ERR OUTCOME_UNKNOWN | May survive recovery |

A full queue causes immediate BUSY after the request has been read. If the byte reservation fails before the body is read, return BUSY where practical and close. Excess connections are closed promptly. Disk write or sync failure disables further writes. Continue serving the published map only while its integrity is known.

A timeout or lost reply is an unknown outcome. Retrying is another unconditional write and can overwrite an intervening client's value. GET cannot establish whether the original attempt committed. Exactly-once execution would require additional identifiers and retained deduplication state.

## AOF and recovery

Each segment begins with a checksummed file header containing magic bytes, format version, and segment identity. All records in a segment use that version. One SET record contains a fixed-size header with tenant ID and key/value lengths, followed by key and value bytes and a record checksum.

There are two checksums per record. A header checksum protects the lengths before recovery trusts them. A record checksum covers header and payload. CRC32C is the proposed algorithm. Integers have explicit widths and byte order. Neither native Rust layout nor pointer values are persisted.

Recovery verifies the manifest, opens exactly its files, and replays records in order. Checksums and format bounds are validated before constructing replayable records. Historical format limits must remain readable even if current admission limits are lowered. If recovered data exceeds a new quota, retain it and reject growth until usage is acceptable.

A valid active segment can end in an incomplete final record. Truncate that tail to the last valid boundary and sync the truncation before appending. A complete header or record with a checksum failure stops recovery. Sealed segments must match the byte lengths recorded in the manifest and contain only complete records. This detects truncation even when it happens exactly at a record boundary.

A short active tail can also result from later damage. Automatic repair relies on the stated crash model. Successful synchronization is assumed to preserve acknowledged bytes. The file alone cannot prove that an arbitrary truncation removed only unacknowledged data.

New binaries retain decoders for supported older versions. Unknown versions stop startup. A format upgrade can rewrite recovered state into the new format and durably switch the manifest. Downgrades require explicit compatibility support. Restoring an old backup would discard subsequent writes.

## Manifest, rotation, and online compaction

The checksummed manifest contains its format version, generation, an ordered list of sealed segment identities and exact lengths, and one active segment identity. Filenames are unique and never reused. Exactly one coordinator, the writer, installs manifests. The compactor proposes a completed replacement.

To rotate, finish and sync the current batch, create the next active segment, sync its header, and sync its directory entry. Write a temporary manifest, sync it, atomically rename it over the current manifest, and sync the directory. Only then append to the new segment. An uncertain directory-sync result pauses writes and retains all potentially referenced files.

To compact, replay the entire sealed prefix and keep the latest value per tenant/key. Write one SET for each resulting entry into a new segment. The writer continues appending to the active segment. Sync the replacement and its directory entry, then replace the sealed prefix in the manifest while retaining the same active segment. Delete obsolete files only after the new manifest is durable.

| Crash boundary | Recovery |
|---|---|
| Before rotation manifest replacement | Old manifest, new unlisted segment ignored |
| Rotation rename before directory sync | Either manifest, with identical data because new segment is still empty |
| During compacted output creation | Original sealed prefix plus active segment |
| Compaction rename before directory sync | Either sealed prefix, followed by the same active segment |
| During obsolete-file deletion | New manifest, leftover unlisted files ignored |

Startup cleanup considers only recognizable unreferenced files in the owned data directory after validating the manifest. A missing manifest in an existing data directory is an error. Fresh initialization is permitted only for a new empty directory and durably installs the first segment and manifest before serving.

Compaction requires memory as well as disk. Replaying the sealed prefix builds an additional map that can approach the live dataset's size. This baseline reserves a separate compaction memory budget and delays compaction if it cannot fit. Persistent maps or external-memory compaction are alternatives with greater implementation cost. Disk pressure may then require rejecting writes.

Allow one compaction at a time. Start after meaningful reclaimable space accumulates, initially around twice the estimated compacted size with at least 256 MiB reclaimable. Those thresholds are tuning assumptions. Reserve disk for current segments, compacted output, writes accepted during the rewrite, and filesystem headroom. Charge encoded append bytes even for same-sized overwrites. All actual disk failures still follow the uncertain-outcome contract.

## Verification and performance

Integration tests run the server as a subprocess with a temporary data directory and real loopback clients. Controlled hooks pause or terminate it at append, synchronization, publication, rotation, and manifest installation boundaries. Fault injection covers partial writes, append errors, sync failures, and directory-sync failures.

Verify every acknowledged write after restart, allowing later overwrites. Verify incomplete active tails, corrupted lengths, payload corruption, truncated sealed files, missing files, and unsupported versions. Repeat restart after tail repair and after compaction. Write a newer value into the active segment while compacting its older value and verify that recovery returns the newer one under either manifest.

Exercise binary payloads, empty keys and values, split delimiters, pipelining, limits, BUSY, quota rejection, lost replies, and a second process attempting to use the data directory. Pause synchronization and verify other connections can read the old value while the originating connection preserves SET/GET order.

Killing a process leaves the OS page cache intact. Power-loss testing must separately model which file contents and directory changes became durable, including both possible manifest outcomes before directory synchronization.

Measure throughput alongside p50/p99 latency and rejection rate. Split SET latency into queue wait, append/sync, and publication. Measure GET lock wait and socket output time. Compare a hot-key workload, many distinct keys, read-heavy traffic, large overwrites, slow clients, and compaction running concurrently. Track process memory, retained values, queue bytes, disk bytes, batch size, and restart time.

Expected write limits are synchronization latency and disk bandwidth. Large batches can increase publication lock time. Compaction competes for disk, CPU, and memory. Checksumming, hashing, allocation, and byte copies may become visible for large payloads. These are measurement hypotheses.

## Required comparative validation

Every design decision must have an integration scenario comparing it with a credible alternative. This includes the writer, data structures, synchronization, channels, execution model, persistence, protocol, admission, and recovery policies. A decision is provisional until its comparison has been run and its results recorded. Benchmarks establish advantages within measured conditions. Correctness comes from explicit invariants, history checks, and recovery tests, with the fault model stated.

Use a common subprocess and loopback-client harness. Each alternative must exercise the complete request path and preserve the same workload, resource budget, and guarantees wherever possible. Where an alternative changes guarantees, report that difference alongside its timings. Comparison variants can be separate experimental binaries or narrow interchangeable components. They need not become supported runtime modes. A few variants can cover several related decisions, with individual experiments isolating one change at a time.

### Architecture comparison matrix

| Decision | Alternative to exercise | Integration scenario and evidence |
|---|---|---|
| One writer owning the log | Several submitting workers serialized by a log mutex | Concurrent writes to shared and disjoint keys. Check recovered order and completed-operation histories. Measure throughput, queueing, contention, and sync count under an equivalent batching policy. |
| Reads independent of the writer | A single command loop owning the maps | Pause sync and issue GETs from other connections. Verify returned values and whether reads complete. Benchmark normal disk behavior separately from injected stalls. |
| RwLock per tenant | Mutex per tenant | Read-heavy, write-heavy, and mixed traffic. Compare GET/SET tails, lock wait, publication time, and throughput. Include low contention where a simpler mutex may win. |
| Lock scope | One global map lock or several key partitions per tenant | Compare one hot tenant, several tenants, and one hot key. Confirm isolation and ordering. Measure the benefit and bookkeeping cost of finer locking. The test fixture binds trusted listeners to configured tenants. |
| Mutable maps with locks | Immutable snapshots with atomic publication | Read-heavy workloads with overwrite and insertion separately. Check readers observe committed values. Measure snapshot construction, allocation, peak memory, and read tails. Specify the map representation so publication and copying costs are attributable. |
| HashMap | BTreeMap | Exact-key requests with short/long keys and growing datasets. Check equivalent results and recovery. Measure lookup/update latency, allocation, memory, and growth-related pauses. |
| Arc-shared values | Copying a value while holding the read lock | Sweep value sizes and slow readers. Measure lock hold time, bytes copied, allocation, and old-value retention. |
| Bounded MPSC job channel | A bounded Mutex/Condvar queue | Hold the writer, fill each queue, and disconnect senders. Assert definite rejection and correct completion of accepted jobs. Measure queue overhead and throughput at increasing connection counts. |
| Message count plus byte admission | Message count alone | Send maximum-sized values and incomplete uploads while storage is paused. Measure peak memory and rejection behavior. Verify rejected writes are absent after restart. |
| Blocking connection threads | Async connection tasks with the same writer | Sweep idle connections, active connections, and slow clients. Record threads, CPU, RSS, latency, and rejection rate. Tokio has been explicitly approved for this comparison and for the TCP connection layer. |
| Opportunistic batching | Sync per SET and a short timed batching window | Light traffic, bursts, and sustained load. Measure syncs per write, throughput, and latency from scheduled arrival. Confirm the same durability guarantees. |
| Ordered batch publication | Coalescing repeated keys within a batch | Repeated-key and distinct-key batches. Check histories and recovered final values. Compare map work, allocation, and lock hold time. |
| Publish after sync | Publish before sync | Delay or fail sync and issue a concurrent GET. Demonstrate which values become observable and whether an observed value can disappear after a modeled crash. Record the semantic difference. |
| Sync before OK | Periodic/background sync | Compare write latency and throughput, then crash in the acknowledgement-to-sync window. Quantify acknowledged data at risk. Label the weaker durability contract explicitly. |
| Sequential commands per connection | Concurrent dispatch on one connection | Pipeline SET followed by GET and delay SET publication. Verify which design preserves session order and what coordination concurrent dispatch requires. |

### Storage and boundary comparison matrix

| Decision | Alternative to exercise | Integration scenario and evidence |
|---|---|---|
| Two record checksums | One trailing checksum | Corrupt a length so it remains below the size cap but points past EOF. Restart and compare fail-closed behavior with accidental tail truncation. Measure checksum CPU and record overhead on normal traffic. |
| Checksummed records | Length-only records | Flip a payload byte and restart. Verify whether silent value corruption is detected. Record normal encoding and recovery cost. |
| Exact sealed lengths | Record checksums alone | Remove complete records from the end of a sealed segment. Verify detection despite the remaining records being individually valid. |
| Repair incomplete active tails | Fail startup on every short tail | Interrupt final-record writes. Compare automatic availability and manual intervention while recording the assumptions each policy makes about storage damage. |
| Ordered manifest | Discover segments by scanning filenames | Leave complete orphan outputs and interrupted rotations. Verify which files are replayed and whether acknowledged values survive. Exercise missing files and uncertain manifest installation. |
| Online sealed-prefix compaction | Pause writes for a full rewrite and append forever | Run sustained overwrites. Measure write interruption, GET/SET tails, disk growth, rewrite bytes, peak memory, and restart time. Check writes arriving during compaction survive every switch boundary. |
| Compaction headroom | Trigger near the hard disk limit | Constrain the test filesystem or inject space exhaustion. Verify rejection before append where budgeted and uncertain outcomes where the filesystem fails. Demonstrate whether compaction can complete. |
| One AOF format per file with version dispatch | A decoder that assumes the latest format | Restart newer binaries against older fixtures, unsupported versions, and lowered admission limits. Verify readable historical data and explicit refusal of incompatible data. |
| Exclusive data-directory ownership | Unprotected startup | Start two processes against disposable data. Confirm the protected variant refuses the second owner. Use controlled interleavings to demonstrate the competing-writer failure mode. |
| RESP2 length-prefixed bytes | Line-delimited commands | Exercise embedded LF/CRLF, zero bytes, empty values, split reads, and pipelining. Document escaping or representation restrictions required by the alternative. |
| Typed construction at boundaries | Raw byte vectors and repeated validation in handlers | Run the same malformed-input corpus through both paths. Verify no mutation occurs. Supplement with compile-fail checks for illegal construction, since runtime integration tests cannot establish compile-time restrictions. |
| Explicit rejected/unknown outcomes | A generic failure response | Inject failure before append and after sync, then retry around another client's overwrite. Demonstrate what the client can infer and which retries can replace newer data. |
| Trusted loopback binding | Certificate-authenticated tenant binding | Verify all accepted local connections share the configured tenant. In an optional authenticated prototype, exercise unmapped identities and renewal. Record provisioning cost and the different trust assumptions. |

### Benchmark method and acceptance

Run correctness and crash tests for every comparable variant before interpreting its performance. Collect invocation/completion histories and check per-key linearizability, including overlapping calls and uncertain outcomes. After restart, every acknowledged write must be represented or superseded. Definite rejections must have no effect.

Use identical datasets, key distributions, payload sizes, connection counts, quota budgets, build profiles, and hardware. Record Rust version, OS, filesystem, storage device, CPU, memory, and configured synchronization policy. Pin variant source revisions and workload seeds. Run warmup and repeated trials, alternate variant order, and report variability. Distinguish warm-cache and cold-start results.

Use both request/response clients and an open-loop load generator with scheduled arrivals. Include queueing and client-side delay in latency reporting so saturation does not disappear when clients slow their sending. Report offered, accepted, completed, and rejected operations separately, with p50/p95/p99 latency and enough samples to support the reported percentiles. Identify when the load generator itself saturates.

Sweep load until latency grows or admission rejects work. Include sparse traffic, bursts, read-heavy and write-heavy mixes, hot keys, distinct inserts, maximum-size values, slow readers, and concurrent compaction. Record CPU, peak RSS, disk bytes, sync latency/count, allocation/copying where observable, queue occupancy, and lock hold/wait time. Instrumentation used for attribution should be applied consistently, and its overhead checked.

A comparative result must state the workload, prediction, measured outcome, crossover point, and consequence for the decision. The chosen design may lose on low-load latency, memory, or implementation simplicity. If its intended advantage does not appear, revisit the decision. Numeric performance thresholds will be chosen after an initial baseline on the target machine and recorded before subsequent tuning comparisons.

The deliverable for each decision is a runnable integration scenario, the alternative variant or controlled policy substitution, reproducible commands, and a short result table. Fault-injected demonstrations establish behavior under specified events. Subprocess kills establish process recovery. Power-loss claims require a persistence model or a crash-capable environment that can discard unsynced file and directory updates. No measurements have been performed yet.

## Deferred extensions and references

Whole-tenant placement across nodes is the first distribution option. Splitting a tenant by key becomes useful when one tenant outgrows a node. Replication requires a separate acknowledgement and failover contract. Multi-GB values would require streamed disk blobs and a different memory/storage policy. Certificate-based tenant binding could replace the current trusted-loopback assignment.

The design follows the assignment's requirements for assumptions, architecture, protocol, data structures, durability, concurrency, errors, limits, and testing. Online compaction and the tenant abstraction are deliberate design choices. Their costs are included above.

- [Redis protocol specification](https://redis.io/docs/latest/develop/reference/protocol-spec/)
- [Redis persistence and group commit](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/)
- [LevelDB log format](https://github.com/google/leveldb/blob/main/doc/log_format.md)
- [Rust standard threads](https://doc.rust-lang.org/std/thread/)
