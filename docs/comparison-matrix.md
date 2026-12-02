# Full-request-path comparison record

**All required correctness comparisons now run and pass their intended assertions. Performance comparisons remain in progress.** The coordinator's combined run recorded 28 baseline passes, 15 alternative passes, 16 expected examples of weaker guarantees, and no unexpected failures or missing required arms. S13's authenticated alternative is optional and deferred. A passing alternative means these fixtures held; it is not a proof of general equivalence.

Run `bash scripts/check.sh` to repeat the Rust gates, both 20-scenario baseline suites, all comparison correctness checks, normal-build guards, and a benchmark-driver smoke test. It builds the genuine historical writer from commit `6ad7092`, so the checkout must contain that history. See [validation.md](validation.md) for selected rows and exact commands. The full workload and measurement requirements remain in [design.md](design.md#required-comparative-validation).

Source: integrated server/model archive SHA-256 `5926945065d43cebf2c34057690e71ab5409e9bc230a9508bdf23f707ef8cac0`, plus Rust comparison runner archive `fc43be6ea105de71983d1ea7896ccd9ffc6bfb4c681574b7e3de15097fa140a2`. The combined source includes the historical GET-cap fix and unconditional recovery sync. The coordinator reran the tests on Linux x86-64 with Rust 1.91.1 debug builds. [Saved results](results/correctness-5926945/results.tsv) and [raw histories and observations](results/correctness-5926945/raw.tar.gz) record that run. An independent subthread also passed the same combined source.

## Architecture results

Every baseline passed. `Pass` below means the alternative met its intended correctness assertions. `Weaker` means the test demonstrated the stated changed contract, with positive controls. Timings are separate; do not interpret a weaker contract's speed as an equal-guarantee improvement.

| ID | Alternative | Correctness result | Performance evidence still required |
| --- | --- | --- | --- |
| A01 | Mutex-owned writer | Pass: concurrent hot and distinct writes agree with log order and replay. | Writer sweep, queue/mutex wait, syncs per batch, crossover. |
| A02 | Single command loop | Weaker: an independent GET cannot progress during stalled sync. | Normal read-heavy GET tails and CPU. |
| A03 | Mutex map | Pass at 1/8/64 clients with read-heavy, write-heavy and hot histories. | Lock/publish cost, GET/SET tails and reader crossover. |
| A04 | Global lock; 16 partitions per tenant | Both pass tenant isolation and per-key order through separate trusted listeners. | One/balanced/skewed tenant loads, lock cost, metadata and throughput. |
| A05 | Full-copy immutable index | Pass: hold a snapshot through four acknowledged overwrites, then return old; fresh GET and restart return newest. Growth also checked. | Snapshot build/copy cost, retained generations/bytes, RSS and GET tails. |
| A06 | BTreeMap | Pass with 9-byte/1-KiB keys at several populations and distinct growth. | Lookup/update tails, growth cost, RSS and key-size crossover; allocator counters unavailable. |
| A07 | Copy value under read lock | Pass at 256 B/256 KiB/1 MiB. A separate 16 MiB historical reply proves socket backpressure, peer progress and slot release. | Copy/retained bytes, lock hold, socket time, RSS and size crossover. |
| A08 | Mutex/Condvar queue | Pass bounded rejection, accepted disconnects, drain and replay. | Queue wait, notifications, occupancy and throughput sweep; MPSC internals unavailable. |
| A09 | Message count only | Weaker: overlapping complete and partial payloads exceed the reference byte budget. | Byte-limit sweep, reserved bytes/RSS, rejection and actual logging. |
| A10 | Tokio connections | Pass the baseline suite and connection/backpressure fixtures. | [Measured](tokio-comparison.md) on the earlier pinned source: 132→11 threads at 128 idle plus probe; hot throughput ranges overlap. No general speed win. |
| A11 | Sync each SET; timed batches | Both pass sparse/burst controls, sync failure and replay. | Sparse/burst/sustained arrival tails, sync/write and batch-size/rate crossover. |
| A12 | Coalesced publication | Pass forced same-key and distinct batches; all log records and replies retained. | Map assignments, lock/publication cost and hot/distinct tails. |
| A13 | Publish before sync | Weaker: GET exposes new data while sync is paused; the model can lose that data. | Separate normal timing and explicit changed-contract label. |
| A14 | Background sync | Weaker: OK precedes sync; the model can lose acknowledged writes. | Ack-to-sync interval, records/bytes at risk and SET tails. |
| A15 | Concurrent session dispatch | Weaker: pipelined GET returns old before SET's OK; the fenced control returns OK then new. | [Measured](transport-experiments.md#matched-release-measurements): all nine equal-depth read-only cases favored the fence by median throughput. Representative final-source rerun agreed. Keep the fence; no crossover established. |

## Storage and boundary results

| ID | Alternative | Correctness result | Performance evidence still required |
| --- | --- | --- | --- |
| S01 | Trailing checksum only | Weaker: an in-cap damaged length causes repair to discard an acknowledged complete record. Genuine partial-tail controls also run. | Record size and normal append/recovery cost; CPU-only encoding unavailable. |
| S02 | Length-only records | Weaker: a flipped acknowledged payload is returned as valid. | Record size, append and replay CPU/time. |
| S03 | Checksums without exact sealed lengths | Weaker: a whole-record suffix disappears undetected; byte-cut control refuses. | Normal path cost; expected/actual lengths saved by fixture. |
| S04 | Never repair tail | Weaker availability: short active tails refuse twice and need manual repair. Both policies refuse complete corruption. | Repair/refusal and restart timing, separate from normal load. |
| S05 | Filename discovery | Weaker: replay includes high-ID orphan data and omits missing manifest-listed data. Both namespace outcomes are exercised. | File-selection/startup cost and matched load; namespace fixtures are not power cuts. |
| S06 | Paused full rewrite; append forever | Weaker progress: paused rewrite blocks SET; append forever retains overwrite history without reclamation. Replay remains checked. | Rewrite overlap, interruption, disk growth/rewrite bytes, RSS and restart time. |
| S07 | Trigger near hard limit | Weaker progress: at a 600-byte budget the fourth SET consumes space needed for a 131-byte rewrite. Baseline rejects it and reclaims. Partial append/rewrite StorageFull controls pass. | Budget sensitivity and last successful rewrite; errors are injected, not a physically full filesystem. |
| S08 | Version dispatch; latest-only | Dispatch passes genuine old/v2/mixed files and lowered SET caps. Latest-only refuses genuine v1; both refuse unknown versions. | Startup/normal cost for equivalent format inputs; fixture provenance retained. |
| S09 | Unprotected directory | Weaker: two owners acknowledge writes but each serves stale data for the other's key. A single owner replays both in this interleaving. | Normal lock/startup cost; no claim of lost acknowledgements in this fixture. |
| S10 | Hex-escaped line protocol | Pass exact binary, empty, split and pipelined input. Hex requests expand and can hit the wire cap sooner. | [Measured](transport-experiments.md#matched-release-measurements): at 1 MiB, final-source median throughput was 3,677 RESP2 versus 284 hex ops/s. Keep RESP2. This includes byte-at-a-time parsing and wire expansion, not isolated parser CPU. |
| S11 | Raw vectors validated by handler | Pass matching malformed/oversize errors and unchanged AOF/restart state. Five typed-boundary compile-fail checks pass separately. | [Measured](transport-experiments.md#matched-release-measurements): 12/13 initial ranges overlapped; the one raw-vector advantage did not repeat on final source. Keep the typed boundary. No stable crossover; allocation counts unavailable. |
| S12 | Generic failure | Weaker: identical FAILURE hides definite non-admission versus a replayed write. Blind retries overwrite the competitor in either mode. | [Measured](transport-experiments.md#matched-release-measurements): ordinary throughput/tails overlap. Each quota trial hid 2,986 definite refusals as uncertain replies. Keep explicit errors. |
| S13 | Certificate-mapped tenant | Trusted-loopback reference passes. Optional authentication/renewal/handshake alternative deferred. | No authenticated performance claim. |

## Closing performance decisions

Use the [benchmark method](benchmarks.md), matching host, profile, data, seed, budget and sync policy except the tested change. Keep raw per-trial counts, p50/p99, rejection/unknown outcomes, generator saturation and variability. Record the source and executable hashes, row-specific metrics, crossover or its absence, and a decision. Establish numeric tuning thresholds after the first baseline and before tuning. Missing decisive metrics leave a conclusion open; label unavailable counters explicitly.

The latest request adds below/at/above-default sizing checks, including connection count, request/field/header limits, queue slots, in-flight bytes, batch size, quotas, disk and compaction budgets. Boundary correctness is already checked, but it does not establish optimal defaults. A queue with 128 slots cannot fill behind one active writer using only 128 sequential connections; label any connection override. Scaled small disk/quota tests are not evidence that the real 8 GiB/512 MiB defaults are suitable.

See [engine controls and counter limits](engine-experiments.md), [storage controls](storage-experiments.md), and [transport controls](transport-experiments.md). Process kills preserve page cache. The independent power-loss model tests ordering assumptions; it does not certify storage hardware.
