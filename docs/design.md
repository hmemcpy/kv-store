# A small, durable key-value store

The [architecture overview](architecture.md) describes the implementation, alternatives considered, measured tradeoffs, and assignment requirements. This specification defines the correctness requirements. See [validation coverage](validation.md) for supported checks and gaps.

## Scope and assumptions

The single-node store exposes GET and SET. Explicit concurrency and recovery guarantees constrain performance choices.

The server runs on one machine and binds to loopback. All local clients are trusted and share one configured, stable tenant ID. Internally, a tenant registry maps IDs to stores, and persisted records contain that ID. Multiple authenticated tenants and distribution are future extensions. The live dataset fits in RAM. Keys and values are byte sequences.

The baseline uses Rust's standard library, blocking TCP connections, and a dedicated writer thread. One append file grows without a configured cap. Rollover and compaction are omitted. The optional Tokio connection layer uses the same writer and guarantees and is outside the default build. Numeric limits below are starting assumptions; the [resource-limit Q&A](architecture.md#8-resource-limits) gives measurements and their limits.

Durability means persistence across restart or crash: a SET acknowledged with OK must survive, unless superseded by a later write. The promise assumes a local filesystem and storage device that honor successful file and directory synchronization. Later storage damage is a separate failure mode. Checksums detect accidental byte corruption with finite probability, not deletion or reordering of whole records.

## API and guarantees

GET returns the current value or a missing result. An empty value is distinct from missing. SET inserts or unconditionally replaces a value. A successful SET means its log record has been synced and its effect published in memory. A later SET may already have superseded it by the time its client receives the reply.

Each operation has a single visibility point. GET observes the map while holding its read lock. SET becomes visible when the writer updates the map after synchronization. A GET overlapping a SET can see the previous value or the new value. A GET issued after a successful SET sees that value or a subsequent overwrite.

Requests execute in order on each connection. A connection waits for its SET result before executing its next command. Other connections can read committed values during disk synchronization.

Two writes to the same key in one batch can both succeed. Applying them under one tenant write lock can hide the intermediate value from readers. Replay and publication retain their accepted order.

A batch shares a synchronization operation. Each SET retains its own guarantee. An unacknowledged batch can leave a recoverable prefix after a crash.

## Components and ownership

Connection workers send SET jobs to a bounded queue and read directly from tenant maps for GET. One writer consumes the queue, appends records to `append.aof`, syncs it, publishes map updates, and completes the jobs.

A tenant map is a heap-allocated HashMap behind an RwLock, shared through Arc. GET clones an Arc to immutable value bytes and releases the lock before socket output. The writer exclusively owns the append handle and is the only normal-operation mutator of tenant maps. The listener acquires a connection slot before creating a thread.

The writer queue uses a bounded multi-producer, single-consumer channel. Each job carries a typed command, its tenant handle, resource reservations, and a reply channel. A dropped reply receiver does not cancel an accepted write. The writer continues its normal durability sequence.

A dedicated process-level exclusive lock protects the data directory throughout recovery and serving. A persistent marker file alone is insufficient because crashes leave stale markers. The implementation must use an OS-backed lock available on the selected Rust/platform target.

On graceful shutdown, stop admission, finish accepted writes, and join worker threads. Crash recovery remains necessary even with orderly shutdown support.

## Why this concurrency model

One writer provides an explicit append order and makes batching straightforward. Per-tenant locks allow reads while synchronization is in progress. No map lock is held during disk or network I/O. Applying a large batch or growing a HashMap can still hold a write lock long enough to affect read latency.

The strongest simpler alternative is a Redis-style command loop owning all maps. That removes concurrent map access, but synchronous durability can delay command execution, including reads. The separate read path is justified by the chosen requirement to continue serving committed values during slow synchronization.

ArcSwap and persistent maps could reduce reader lock contention. They introduce snapshot construction and retention costs. Per-key atomic slots still need a strategy for concurrent insertion into the key index. Measured publication contention would justify reconsidering these choices.

Blocking connection threads are adequate for the initial bounded local workload. Tokio is an alternative if many idle connections make that model costly. It could replace network scheduling while the dedicated writer keeps its role. Rayon supplies CPU parallelism that this baseline does not require.

## Protocol and types

Use RESP2 arrays of bulk strings for GET key and SET key value. Match command names case-insensitively and preserve key/value bytes exactly. Require CRLF in protocol delimiters, including when split across socket reads. Consume payloads by byte length, so CRLF inside a value is ordinary data.

Replies are +OK, a bulk byte string, a null bulk string for missing, or an error beginning with -ERR. Empty keys and values are valid, following Redis byte-string semantics.

The reader handles bounded headers, checked decimal arithmetic, exact body lengths, partial reads, and unread bytes for subsequent requests. A command decoder constructs Get or Set only after its argument structure is valid. A complete bounded unsupported command gets an error and the connection can continue. Malformed or oversized requests close the connection after an error where practical. Socket read/write deadlines limit incomplete requests and slow replies.

Types own invariants. Key and Value have private representations and checked constructors. The storage interface accepts typed operations and returns store results. RESP request types, socket errors, and memory reservations live in the surrounding server layers. An admitted job owns its reservation until memory is released or transferred to stored-data accounting. Verified AOF records can only be constructed after checksum and structural checks.

The protocol is a documented GET/SET subset. Redis clients that automatically send additional setup commands may require configuration. Redis's RESP2 format supplies interoperability for these request shapes, while our durability contract and storage format are explicitly our own.

## Rust design requirements

Use idiomatic safe Rust throughout the server and integration harness. Forbid unsafe code in project crates with `#![forbid(unsafe_code)]`. Prohibit `unwrap()` and `expect()` in production code. Tests may use `unwrap()` with Clippy allowances scoped to test code; `expect()` is prohibited. Use Clippy's `unwrap_used` and `expect_used` deny lints alongside formatting and compiler checks. Test functions can return Result and use assertions to describe expected behavior. Production control flow must handle invalid input, channel closure, poisoned locks, and I/O failure explicitly. Avoid unchecked indexing, lossy length conversions, and panic-based handling of expected failures.

The type-driven approach follows Alexis King's “Parse, don't validate”. Boundary functions preserve established facts in their return types. A successful check followed by returning the original unrestricted representation loses that information. Private fields, fallible constructors, and exhaustive matching carry the invariant into subsequent operations. [Parse, don't validate](https://lexi-lambda.github.io/blog/2019/11/05/parse-don-t-validate/)

| Invariant | Rust representation and responsibility |
|---|---|
| Command arguments match the operation | An enum with Get containing a Key and Set containing a Key and Value. Each variant owns exactly its required fields. |
| Tenant identity is explicit | A TenantId newtype in maps and records. |
| Input satisfies structural bounds | Key and Value have private fields and checked construction. Empty byte strings remain valid. Policy-dependent admission stays explicit. |
| A batch contains work | A batch owns its first job plus remaining jobs, giving direct access to the first job without optional extraction. |
| Only the writer appends | The recovered append handle moves into the writer. |
| A resource reservation is released once | An owned, non-Clone reservation moves with the job and releases its charge through Drop. Explicit transfer handles committed storage accounting. |
| Acknowledgement follows the required operations | Private completion types are created by the successful sync/publication path. Rejected and outcome-unknown errors are separate enum variants. |
| Missing differs from an empty value | Option<Value> for lookup, with Some containing an empty value allowed. |

Use ownership and borrowing to express resource lifetimes. Move a SET's owned bytes into its job and eventually into storage. Borrow slices for encoding and lookup. Clone Arc handles where a reader must outlive the map lock. Hold lock guards in short lexical scopes. Keep filesystem and socket operations outside map locks. Prefer safe standard-library synchronization over custom atomic pointer or memory-reclamation implementations.

Keep transformations such as command parsing, record encoding, and quota calculations pure where practical. Keep network and disk effects in their owning modules. Introduce traits only where the supported implementation needs substitution. Use ordinary structs, enums, methods, iterators, and explicit loops as appropriate, with abstractions proportional to the invariant they enforce.

Represent fallible operations with Result and typed error enums, implement Display and std::error::Error, and propagate failures with context. Preserve the distinction between a definite rejection and an uncertain outcome through every layer. Types constrain legal transitions, while runtime I/O results and integration tests establish that effects happened. Quotas, available disk space, and filesystem state change over time and require coordinated runtime checks.

Review gates include cargo fmt, cargo check, and cargo clippy across all targets with unsafe forbidden and unwrap/expect denied except the test-only unwrap allowance. Compile-fail tests check selected public construction and state-transition restrictions. Integration tests cover observable invariants and failure paths. A speed advantage obtained by weakening safety or durability must be identified as a changed contract.

## Admission, batching, and failure results

Starting configurable limits are 128 active connections, 1 KiB keys, and 1 MiB values. Cap header length, argument count, total request size, queued job count, and total in-flight bytes. Reserve memory before reading a declared body. Configure tenant and node logical-data quotas, with additional process headroom for map overhead, connection stacks, and reader-retained values.

The writer checks quota changes in accepted order, including earlier accepted writes in its current batch. Before append, prepare the owned values and reserve any required map capacity where feasible. A successful disk sync must not be followed by an avoidable allocation failure during publication. Unexpected fatal publication failure ends serving and relies on replay.

Opportunistic batching starts with one queued SET, drains already waiting jobs up to a byte cap, and syncs immediately. It adds no deliberate waiting window. The cap includes encoded record overhead and accommodates one maximum legal record. A job that exceeds the remaining batch space stays reserved and becomes the first job of the next batch.

| Outcome | Client reply | Meaning |
|---|---|---|
| Committed | OK | Synced and published |
| Invalid or oversized request | ERR INVALID_REQUEST / TOO_LARGE | Rejected before logging |
| Memory or data quota exceeded | ERR QUOTA_EXCEEDED | Rejected before logging |
| Temporary admission capacity exhausted | ERR BUSY | Rejected before logging |
| Writes already disabled | ERR WRITES_UNAVAILABLE | This attempt was never logged |
| Append or sync result uncertain | ERR OUTCOME_UNKNOWN | May survive recovery |

A full queue causes immediate BUSY after the request has been read. If the byte reservation fails before the body is read, return BUSY where practical and close. Excess connections are closed promptly. Disk write or sync failure disables further writes. Continue serving the published map only while its integrity is known.

A timeout or lost reply is an unknown outcome. Retrying is another unconditional write and can overwrite an intervening client's value. GET cannot establish whether the original attempt committed. Exactly-once execution would require additional identifiers and retained deduplication state.

## AOF and recovery

`append.aof` contains consecutive SET records with no file header or version. A record contains a fixed-size header with tenant ID and key/value lengths, followed by key and value bytes and a record checksum. The log grows with every accepted append, including overwrites.

There are two CRC32C checksums per record. A header checksum protects the lengths before recovery trusts them. A record checksum covers header and payload. Integers have explicit widths and byte order. Neither native Rust layout nor pointer values are persisted.

Recovery opens only `append.aof` and replays records in order. Checksums and format bounds are validated before constructing replayable records. Changing admission settings does not discard stored data. If recovered data exceeds a new quota, retain it and reject growth until usage is acceptable. Unrelated files are left untouched.

A log can end in an incomplete final record. Truncate that tail to the last valid boundary and sync before appending or serving. A complete header or record with a checksum failure stops recovery. Sync the recovered log even without truncation: complete records may still be in the OS cache after a process crash.

A short tail can also result from later damage. Automatic repair relies on the stated crash model. Successful synchronization is assumed to preserve acknowledged bytes. There is no separate saved length: the file cannot prove that an arbitrary truncation removed only unacknowledged data or detect deletion of whole final records.

There is one decoder and no format identification, backward compatibility, versioning, or automatic migration. Future changes require an explicit conversion plan. See the [architecture Q&A](architecture.md#6-recovery).

## Initialization and log growth

Fresh initialization requires an empty directory. A lock created by this startup is allowed; a pre-existing `LOCK` without a log is an error. Create the log without replacing an existing file, sync it, and sync its directory before serving. Sync a newly created data directory's parent as well. Interrupted initialization may require manual inspection. Recovery never silently substitutes an empty log for a missing one.

Compaction, rollover, manifests, and disk-budget accounting are omitted. Growth is unbounded by the application, but limited by filesystem capacity and maximum file size. Write or sync failures disable writes and return an uncertain outcome for the attempted batch. Restart does not reclaim history. [Future maintenance](architecture.md#7-compaction) describes offline replacement and rollover without implementing them.

## Verification and performance

Maintained integration tests run the server as a subprocess with a temporary data directory and real loopback clients. They cover protocol handling, admission, ordering, restart, corruption, process termination, partial append failure, and retained append history across restarts. Both transports share the same checks. See [validation coverage](validation.md) for the exact scenarios and limitations.

Verify acknowledged writes after restart, allowing later overwrites. Check every incomplete tail length in a fixture record, corrupted lengths, payload corruption, and missing logs. Repeat restart after tail repair and a physical partial-write failure. Fixtures verify that later overwrites win, other tenants survive replay, and unrelated files are neither replayed nor deleted.

Exercise binary payloads, empty keys and values, split delimiters, pipelining, limits, BUSY, quota rejection, lost replies, and a second process attempting to use the data directory. Current binaries have no fault hooks; deterministic sync/publication pauses and injected sync failures belong to the source-pinned comparison suite, not current subprocess coverage.

Killing a process leaves the OS page cache intact. The independent persistence model separates issued and stable bytes, durable file creation, and truncation before a new append. It does not certify actual power-loss recovery on a storage device.

Expected write limits are synchronization latency and disk bandwidth. Large batches can increase publication lock time. Checksumming, hashing, allocation, and byte copies may become visible for large payloads. Performance results are historical measurements, not current acceptance thresholds or hardware capacity guarantees.

## Deferred extensions and references

Whole-tenant placement across nodes is the first distribution option. Splitting a tenant by key becomes useful when one tenant outgrows a node. Replication requires a separate acknowledgement and failover contract. Multi-GB values would require streamed disk blobs and a different memory/storage policy. Certificate-based tenant binding could replace the current trusted-loopback assignment.

The design covers the assignment's assumptions, architecture, protocol, data structures, durability, concurrency, errors, limits, and testing. Offline compaction, authenticated tenants, and distribution remain extensions rather than requirements for the working demonstration.

- [Redis protocol specification](https://redis.io/docs/latest/develop/reference/protocol-spec/)
- [Redis persistence and group commit](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/)
- [LevelDB log format](https://github.com/google/leveldb/blob/main/doc/log_format.md)
- [Rust standard threads](https://doc.rust-lang.org/std/thread/)
