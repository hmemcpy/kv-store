# KV server architecture

**One writer makes writes durable and ordered. Reads use the last published in-memory state without waiting for disk I/O.**

This is the current design and presentation guide. Follow one SET and one GET, then discuss recovery and limits. Reviewer questions and the former expectations-versus-reality Q&A sit beside the decisions they challenge. The blocking server remains the main path.

**Reading the evidence:** measurements below are historical Linux-orb comparisons, not fresh benchmarks of the cleaned code or production targets. Each links to its fuller record. “p99” is the latency at which 99% of measured requests finished. Current test coverage is stated separately near the end.

## What the assignment actually requires

Source: **Candidate Design Task: Simple Key-Value Store**, November 5, 2026, the supplied PDF. Quotes below come from that assignment, not from our later `design.md`.

> “This is a design exercise only: no implementation is required.”

The implementation is supporting evidence beyond the assignment. The PDF does not mandate durability, multiple tenants, compaction, Rust, or a particular performance target. Those are choices we must justify.

> “The scope is deliberately open.”
>
> “For each area, describe what you chose, the alternatives you considered, and why you picked one over the others.”

The coverage map at the end connects every requested topic to the explanation, code, and available checks. Passing tests do not establish that every design choice is optimal.

**Is this overbuilt for the assignment?** An in-memory HashMap and a simple command loop would be a valid smaller answer. Durable acknowledgements, reads during disk waits, and bounded log growth are choices that account for most of our extra code. We removed experiments, fault hooks, metrics, and a writer wrapper for the walkthrough; we did not remove the ordering or resource checks that support those promises. Compaction is an optional scope choice, not something every two-command store needs.

## 1. Start with the promise

“This is a single-node, in-memory key-value store with durable writes. It supports GET and unconditional SET over a small, binary-safe subset of Redis's RESP2 protocol.”

- Keys and values are bytes. Empty is valid; a missing key differs from an empty value.
- SET returns OK only after its log record is synced and its value is published in memory.
- Commands run in order on each connection. A SET followed by GET sees that write or a later overwrite.
- Clients are trusted and connect over loopback. All connections use one configured tenant ID; records preserve that ID across restarts.

The dataset must fit in RAM. Replication, authentication, distribution, transactions across keys, and exactly-once retries are outside the scope. Durability assumes the filesystem and device honor successful file and directory synchronization.

The PDF leaves the boundary open: “Anything not specified here (key and value size limits, encoding, wire protocol, transport) is yours to define. State your assumptions.” We choose length-prefixed RESP2 over TCP. The [client API and console](../crates/client/README.md) provide a runnable caller.

| PDF API wording | How this server fulfills it |
| --- | --- |
| SET: “Stores the value under the key, overwriting any existing value”; “`OK`, or `ERR <error>` on server error” | Unconditional replacement. RESP2 encodes success as `+OK\r\n` and errors as `-ERR CODE\r\n`. The `quota-order` and `lost-replies` scenarios check overwrite behavior. |
| GET: “Returns the value associated with the key”; “The value, `NULL` if the key does not exist, or `ERR <error>` on server error” | A bulk byte string, a null bulk reply (`$-1\r\n`), or an error. The `protocol` scenario distinguishes missing, empty, and binary values. Shared-decoder and read-lease tests cover byte accounting and refusal under pressure. |

**Why RESP2 bytes rather than strings or a line protocol? Is this Redis-compatible?** Length framing preserves embedded newlines, zero bytes, and empty values without escaping or UTF-8 validation. Our hexadecimal line alternative expanded data and was slower for large payloads; that measured one parser and encoding, not all line protocols. Only GET/SET is supported: clients that send Redis setup commands need adjustment. [Protocol comparison](transport-experiments.md).

**Does a tenant ID provide isolation or authentication?** No authentication is implemented. Every accepted connection uses the configured tenant; loopback assumes all local clients are trusted. Persisted tenant IDs preserve ownership across restarts but do not establish a caller's identity. Untrusted access would require authenticated identity binding before admission.

## 2. Give each part one owner

| Part | Responsibility |
| --- | --- |
| TCP connection worker | Decode one request, call the store, and send one reply. Enforce framing and socket deadlines. |
| `Engine` and `Store` | `Engine` owns recovery and the writer's lifetime. Workers share `Store` handles for reads and write admission. |
| `Writer` | Own the write queue's consumer, append order, quota decisions, active log, and manifest changes. |
| `Directory` | Own the data-directory lock and implement file creation, replay, synchronization, and manifest installation. |

Each tenant has a `HashMap<Key, Arc<Value>>` behind an `RwLock`. The lock allows concurrent readers or one writer. `Arc` shares immutable value bytes so a response can outlive the map lock without copying the value.

`Key` and `Value` expose read-only byte slices with checked construction. `Reservation` owns a temporary byte charge and releases it on drop. `ReadLease` holds both a value and its charge until the response is finished.

**Code stops:** [domain types](../crates/kv-store/src/lib.rs), [Engine and Store](../crates/kv-store/src/engine.rs), [tenant map](../crates/kv-store/src/map.rs).

**Why HashMap and RwLock rather than a tree, mutex, or immutable index?** Exact-key access needs no ordering. BTreeMap and finer locking did not establish a qualifying general benefit; replacing RwLock with Mutex raised GET p99 by 84% at 64 read-heavy clients. A full-copy index raised GET/SET p99 by 78%/131% at 4,096 keys. That experiment copied a HashMap and shared values; it says nothing conclusive about persistent trees. Revisit the choice when measured contention justifies its copying or coordination costs. [Map comparisons](core-sweeps.md).

**Did boxed bytes help, or is “immutable” just style?** The public wrappers were already read-only. `Box<[u8]>` reduced each wrapper from 24 to 16 bytes on x86-64; at 65,536 small entries, sampled peak process memory fell 5.8%, reproduced by boxing keys alone. Small workloads and initial latency results were mixed; longer runs and identical-binary controls did not establish a general speed change. Boxing can reallocate spare capacity. Buffers, indexes, and writer state still need local mutation. [Immutability study](immutability.md).

**What do the types actually prove?** Private fields and checked construction preserve structural facts, such as valid command arguments and owned reservation lifetimes. They do not prove that sync happened, quota remains available, or bytes survived a crash. Those need runtime coordination and evidence. Moving validation later into handlers showed no stable speed benefit. [Boundary comparisons](comparison-matrix.md).

## 3. Follow one SET through the commit path

Use `SET greeting "hello"` as the running example.

1. **Decode and admit.** The decoder checks lengths and reserves bytes before reading each body. `Store::try_set` checks the write's bounds and reservation, then tries the bounded queue. Queue admission is not a commit.
2. **Plan.** The writer takes one job and drains already waiting jobs up to the batch cap. It checks quota and disk changes in order, including earlier writes to the same key in that batch, and reserves map capacity before append.
3. **Append and sync.** It encodes accepted records into the active log and synchronizes the file. A batch shares one sync; sparse traffic is not deliberately delayed to fill it.
4. **Publish.** After sync succeeds, the writer briefly takes the tenant's write lock and updates the map in order. It holds no map lock during disk I/O.
5. **Complete and reply.** The writer releases temporary charges and invokes completion callbacks. The connection sends OK, then handles its next command.

Two writes to the same key in one batch can both succeed even if readers never see the intermediate value. Batching shares I/O; it does not make the batch a transaction. After a crash, unacknowledged records may survive as a prefix.

**Code stop:** [`Writer::process`](../crates/kv-store/src/writer.rs). Its central rule is **append, sync, publish, reply**.

**Why not let callers take a log mutex?** That alternative was 14.8% faster with one hot-key client, but lost roughly 87–88% throughput at 64 clients. It formed about three records per sync versus 38–39 for the dedicated writer. This changed batching as well as contention; calling it pure mutex overhead would be wrong. The exact crossover is unknown. [Writer comparison](core-sweeps.md).

**Why drain immediately instead of waiting for a bigger batch?** A 2 ms batching window raised SET p99 by 147%, 77%, and 327% in qualified sparse, burst, and sustained comparisons. Syncing each SET improved sparse p99 by 19.9% but worsened burst and sustained tails. The sparse result cleared its noise control, yet both arms synced once per record: it is not proof of less work. Opportunistic batching avoids a deliberate delay while sharing sync under load. [Batching trials](core-sweeps.md).

**Could a custom queue or coalescing repeated keys help?** The custom queue's 2.7–7.0% median gains missed the preselected 10% threshold; its high-contention range crossed zero. Coalescing cut map assignments and lock hold time but gave no reliable throughput win (+4.3%, with a range crossing zero). Keep the standard bounded channel and ordered assignments until those phases justify extra code. Neither comparison isolated every internal wakeup or allocation cost. [Queue and publication trials](core-sweeps.md).

**Why not publish or acknowledge before sync?** Publishing early exposes a value that the power-loss model can discard. Early acknowledgement was faster (+217% throughput in one 64-client case) but abandoned durable OK. That timing run measured exposure, not observed data loss; a separate fault case and storage model established the ordering risk. These are weaker contracts, not optimizations of this one. [Durability comparisons](comparison-matrix.md).

**Can commands on one connection run concurrently?** Not without more ordering machinery. The unfenced alternative let a pipelined GET return old data before the preceding SET's OK while publication was paused. The current worker waits for SET completion before the next command. Multiple connections still overlap; an asynchronous API would not remove the need to await a dependent SET. [Session-order comparison](transport-experiments.md).

## 4. GET bypasses the writer

GET takes a short read lock, finds the value, reserves response bytes, and clones its shared handle. It releases the lock before writing to the socket. No disk access or writer-queue wait is needed.

While a SET is syncing, another connection can read the previous committed value. Once publication happens, it can read the new value. A slow reader can retain the old bytes after an overwrite, so those bytes remain charged until its `ReadLease` is dropped.

**Why not one command loop? Are these reads lock-free?** One loop simplifies map ownership, but the historical paused-sync check prevented its independent GET from completing. Normal read-heavy GET p99 also rose 47% with one client and 406% with 64 clients. The separate path avoids disk waits, not all waits: publication and map growth still hold write locks. The current suite no longer has that deterministic pause hook. [Read-path comparison](core-sweeps.md).

**Is Arc sharing always cheaper than copying?** No, reference counting costs work and tiny copies can be cheap. But copying 1 MiB under the read lock raised measured lock hold time from 0.39 to 143 µs per GET. Slow-client delay often hid that difference in response latency; some large-value p99 samples were too small for selection. Sharing retains old values, which is why read leases must keep charging them. Allocation counts and a crossover favoring copies were not established. [Value-sharing trials](core-sweeps.md).

## 5. Separate rejection from uncertainty

| Result | What the client can conclude |
| --- | --- |
| OK | This write was synced and published. A later write may already have replaced it. |
| Definite rejection | This attempt was not logged: for example, invalid input, BUSY, a quota, or the disk budget. |
| OUTCOME_UNKNOWN, timeout, or lost reply | The write may survive. The client cannot infer that it failed. |

Append or sync errors disable further writes. Reads may continue from the published map while its integrity is known; a map-integrity failure stops serving. Disconnecting does not cancel an admitted SET.

**Why not one generic failure and an automatic retry?** Generic failure erased known rejection without a repeatable speed benefit. Retrying is another unconditional write and can overwrite a peer's newer value; GET cannot prove which attempt committed. Exactly-once retries would need request IDs, retained deduplication state, and a retention policy. The client separates server replies from transport failures and never retries automatically. [Error comparison](comparison-matrix.md).

**Can a rejected request still look uncertain to its caller?** Yes. A byte-budget refusal can close the connection while the client is uploading. If the reply is lost, the caller cannot infer rejection from the transport error. Historical controlled fixtures proved non-admission; load-test timing logs could not classify every lost reply. A configured socket deadline also does not cancel an admitted write or bound a stuck filesystem sync.

## 6. Rebuild memory from an explicit durable history

The append-only log is split into one writable **active segment** and older **sealed segments**. A checksummed **manifest** lists their replay order, the exact sealed lengths, and the active segment. It decides which files belong to the database; scanning filenames does not.

Before serving, the server:

1. Acquires an OS-backed exclusive lock on the directory. A leftover `LOCK` file alone does not establish ownership.
2. Validates the manifest and replays its sealed segments, then the active segment. Each record checks both its length header and its contents.
3. Repairs only an incomplete final active record. Bad checksums, missing listed files, and sealed-length mismatches stop startup.
4. Syncs the recovered active file before exposing values, even if no truncation was needed. A killed process may leave complete but unsynced bytes in the OS cache.

Recovery retains valid historical data even when current admission limits are lower. An over-quota store can keep its data and accept shrinking writes while refusing further growth. Initialization is allowed only for an empty directory.

**Code stop:** [`Directory::recover`](../crates/kv-store/src/disk.rs). [Storage format](storage-format.md) holds the byte-level details.

**Why two checksums, exact lengths, a manifest, and a lock?** They protect different facts. The header checksum protects lengths before replay trusts them; the record checksum detects payload damage. Exact sealed lengths catch removal of whole valid records. The manifest excludes orphan output and requires listed files; the OS lock excludes competing owners. Historical alternatives respectively discarded a damaged record as a short tail, returned corrupted bytes, replayed the wrong files, or served stale data from two owners. A leftover LOCK file alone proves nothing. [Storage comparisons](comparison-matrix.md).

**Is checksumming free beside disk sync?** No. Removing all checksums cut whole-process CPU per completion by about 65.8% for large values, but accepted corrupted data. Removing just the header checksum saved four bytes without a material large-record speed gain. A faster verified checksum is a possible optimization; deleting detection changes the promise. These measurements do not isolate checksum CPU alone. [Checksum trials](comparison-matrix.md#large-record-checksum-and-sustained-rewrite-follow-ups).

**Why sync during recovery, even without a repaired tail?** This was an implementation correction. A process kill can leave complete unsynced records in the OS cache. Recovery must make those bytes durable before serving them or rolling over the format. The separate storage model exposed the bad ordering; syscall traces connected it to the real path. Ordinary restart success would have missed the risk. [Recovery evidence](persistence-model.md).

**Can every short tail be repaired safely? How long is restart?** Repair assumes incomplete writes, not arbitrary later damage; damaging truncation may look identical. Checksums and sealed-length errors stop startup. In the no-reclaim diagnostic, warm-cache replay took about 11/23/53–56 seconds at 4/8/16 GiB, exceeding the harness's old ten-second readiness wait. The harness gained an explicit startup timeout, not relaxed request deadlines. Cold-cache recovery remains unmeasured. [Sizing studies](benchmarks.md).

## 7. Rewrite old history while new writes continue

Repeated overwrites grow the log without growing the live map. Rotation seals the old active file and creates a new one. The writer installs a synced, atomically renamed manifest and syncs the directory before appending to the new active file.

A background compactor replays a fixed sealed prefix and writes its latest value for each tenant/key to a separate file. Normal writes continue in the active log. The worker builds and syncs output; **only the writer installs the replacement manifest**.

The new manifest replaces that prefix while retaining any newer sealed segments and the active segment. Old files are deleted only after the manifest switch is durable. If installation becomes uncertain, writes stop and potentially needed files remain for recovery to resolve.

**Code stop:** [private compaction module](../crates/kv-store/src/writer/compaction.rs). File operations remain in `Directory`.

**Does online compaction earn its complexity?** In the tested overwrite workload, pausing writes for a full rewrite raised SET p99 by roughly 139–210%. Appending forever retained 20–25 times as many log bytes; replay took 165–178 ms versus 4.66–7.16 ms online after 16,000 operations. The price is a second map, disk headroom, CPU/I/O competition, and more recovery states. Foreground manifest installation still takes writer time. [Compaction trials](comparison-matrix.md#large-record-checksum-and-sustained-rewrite-follow-ups).

**Why not delete old segments right after rename?** Before directory sync, either manifest may survive modeled power loss. Keep the files needed by both until the switch is durable. A rewrite of older sealed data must also preserve newer sealed and active data; otherwise it could resurrect an overwritten value.

**What if there is no room to compact?** Defer it and refuse SETs that exceed the log budget, including same-size overwrites. Output needs space before old files can be deleted; triggering near the disk limit failed to finish a controlled rewrite. With 1.125 GiB live data and raised quotas, 0.5/1 GiB memory budgets installed no rewrites; a paced 2 GiB arm did. A faster workload installed none at any budget, so timing also mattered. Raising live quotas requires revisiting headroom; this does not by itself disprove the default 1 GiB budget. [Memory and disk studies](benchmarks.md).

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

These are tuning defaults, not proven optimal sizes. A segment target is soft between batches; the disk budget remains enforced.

Defaults and checked overrides live in [Config](../crates/kv-store/src/config.rs). Overrides support boundary tests and operation; they cannot select weaker durability. Fixed internal knobs are 4 KiB connection buffers, a 64 KiB append buffer, a 10 ms idle compaction poll, and a 2 ms listener/shutdown poll. Compaction uses an 8 KiB I/O buffer and a conservative 256-byte per-entry allowance, not an exact memory bound.

**Why keep both job and byte limits? Is 512 MiB a process-memory cap?** Count-only admission reached about 112 MiB of reservations with 112 maximum-value clients; the 64 MiB arm held about 63 MiB. Command and key bytes explain why it did not fit 64 maximum-value writes. These are payload charges, not total process memory: map capacity, allocations, stacks, old reader-held bytes, and compaction need separate headroom. [Admission comparisons](core-sweeps.md).

**Did the defaults actually bind? Why keep overrides?** With one pending command per connection, 128 connections cannot fill 128 queue slots while another write is active. Queue-pressure tests raised the connection limit. Actual 4/8/16 GiB disk trials reached their caps; encoded overhead and prefill mean raw value counts differ from nominal capacity. Overrides let ordinary binaries test these boundaries and recovery under lowered limits without weaker storage modes. Enforcement is measured; optimal sizing is not. [Default-size studies](benchmarks.md).

**Where does throughput stop scaling?** A rough write ceiling is records per batch divided by append, sync, and publication time. More clients add waiting or rejection once the writer is saturated. Bigger batches can delay readers; checksums and compaction may dominate before disk sync does. We did not locate a trustworthy production saturation rate or precise crossovers: some high-rate runs saturated the load generator instead. [Load methodology](benchmarks.md).

**Would Tokio make it faster?** Its clear measured benefit was fewer threads: about 132 blocking threads versus 11 Tokio threads with 128 idle sockets plus a probe in the earlier comparison. Hot-load throughput ranges overlapped. Tokio stays an optional TCP adapter outside the default walkthrough/build; it shares the engine and full checks. File sync remains on dedicated threads, not async runtime workers. [Transport comparison](tokio-comparison.md).

## Close with what was verified

The last code-validation run passed formatting, compiler and lint checks, 39 tests, and 19 real TCP/subprocess scenarios against each supported transport. Checks include binary framing, limits, ordering, restart, corruption, real partial-write failure, rotation, and compaction. A separate persistence model checks possible stable-storage outcomes.

**Did the plan survive contact with implementation?** Mostly: the main ownership and durability rules held, but a mutex won at low load, integrity work was expensive for large values, and Tokio mainly saved threads. Recovery needed an extra sync; large logs exceeded the original test startup wait. Neither every prediction nor every default was confirmed. The retained design preserves the chosen guarantees without claiming to win every workload.

**Do these tests prove durability? What did cleanup remove?** No physical power-loss certification is claimed. Process kills leave the OS cache intact; the independent persistence model is not the filesystem implementation. Real subprocess tests cover framing, ownership, recovery, and a partial append failure. Precise pause, failed-sync, and directory-sync hooks are retired, so current coverage is narrower than the historical 20-scenario suite. The current count is 19 per server. [Exact coverage limits](validation.md).

**How did you avoid convenient benchmark results?** Pair alternatives on the same host/revision, alternate order, retain noise controls, and separate unsent load, refusal, uncertainty, and completed latency. Scheduled arrivals expose demand that waiting clients hide, but an overloaded generator cannot establish server capacity. Reject undersampled p99 results. Removing instrumentation gave no repeatable speedup across 64 trials, not proof it was free. The historical comparison suite's passing alternatives and deliberate weaker-contract examples establish only their tested cases. [Method](benchmarks.md), [instrumentation control](instrumentation-overhead.md), [comparison record](comparison-matrix.md).

**What remains before real deployment?** Test the actual device/filesystem, cold-cache replay, representative load, memory budgets, and backup/restore procedures. Define recovery-time goals and authenticate untrusted callers. Replication needs a new acknowledgement/failover contract; values or datasets beyond RAM need a different storage path. These are deferred work, not implemented features. All present validation runs in orbs, with no GitHub CI compute.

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
- [Comparison matrix](comparison-matrix.md): source pins and evidence for the historical alternatives discussed inline.
- [Our later design proposal](design.md): the fuller design and original experiment plan. This is not the assignment PDF or a guide to today's build targets.

Source baseline: [6bbe7e0](https://github.com/hmemcpy/kv-store/commit/6bbe7e03944298ba348a36ecc9fea768a72f6bb2). This overview maps the assignment PDF to the implemented choices, condenses the supporting docs, and introduces no server behavior change. Test results above refer to that baseline's completed orb run; writing this document is not a new test run.
