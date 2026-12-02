# Full-request-path comparison record

> Historical results, not a fresh validation of the cleaned code. Experimental sources and drivers remain at [8680a87](https://github.com/hmemcpy/kv-store/commit/8680a87e253833354852798b693e5565fdb6b9a9). Use each result's recorded revision to reproduce its measurements; current coverage is in [validation.md](validation.md).

**The comparisons support retaining the baseline, with measured tradeoffs rather than a universal performance claim.** The coordinator's combined run recorded 28 baseline passes, 15 alternative passes, 16 expected examples of weaker guarantees, and no unexpected failures or missing required arms. S13's authenticated alternative is optional and deferred. A passing alternative means these fixtures held; it is not a proof of general equivalence. Exact production crossovers and unavailable allocation or physical-I/O measurements remain unknown.

Run `bash scripts/check.sh` to repeat the Rust gates, both 20-scenario baseline suites, all comparison correctness checks, normal-build guards, and a benchmark-driver smoke test. It builds the genuine historical writer from commit `6ad7092`, so the checkout must contain that history. See [validation.md](validation.md) for selected rows and exact commands. The full workload and measurement requirements remain in [design.md](design.md#required-comparative-validation).

The final orb run, including the configurable readiness deadline, passed the same complete check. Its [log](results/final-orb-validation/check.log), [verdicts](results/final-orb-validation/results.tsv), and [source checksums](results/final-orb-validation/source-files.sha256) identify the final tested source. No GitHub compute was used for this run. Performance measurements below retain their own source pins and do not become measurements of a later revision merely because its correctness checks passed.

Source: integrated server/model archive SHA-256 `5926945065d43cebf2c34057690e71ab5409e9bc230a9508bdf23f707ef8cac0`, plus Rust comparison runner archive `fc43be6ea105de71983d1ea7896ccd9ffc6bfb4c681574b7e3de15097fa140a2`. The combined source includes the historical GET-cap fix and unconditional recovery sync. The coordinator reran the tests on Linux x86-64 with Rust 1.91.1 debug builds. [Saved results](results/correctness-5926945/results.tsv) and [raw histories and observations](results/correctness-5926945/raw.tar.gz) record that run. An independent subthread also passed the same combined source.

## Architecture results

Every baseline passed. `Pass` below means the alternative met its intended correctness assertions. `Weaker` means the test demonstrated the stated changed contract, with positive controls. Timings are separate; do not interpret a weaker contract's speed as an equal-guarantee improvement.

| ID | Alternative | Correctness result | Measured decision and limits |
| --- | --- | --- | --- |
| A01 | Mutex-owned writer | Pass: concurrent hot and distinct writes agree with log order and replay. | [Core sweep](core-sweeps.md): +14.8% throughput at one hot client, −87–88% at 64 clients. Keep the dedicated writer. Sign reversal bracketed, exact crossover unknown. |
| A02 | Single command loop | Weaker: an independent GET cannot progress during stalled sync. | [Core sweep](core-sweeps.md): GET p99 +47%/+406% at 1/64 read-heavy clients. Keep independent reads. |
| A03 | Mutex map | Pass at 1/8/64 clients with read-heavy, write-heavy and hot histories. | [Core sweep](core-sweeps.md): GET p99 +84% at 64 read-heavy clients; no qualifying benefit in mixed/write-heavy controls. Keep RwLocks. |
| A04 | Global lock; 16 partitions per tenant | Both pass tenant isolation and per-key order through separate trusted listeners. | [Core sweep](core-sweeps.md): one/multiple-tenant results varied; no eligible tail benefit or crossover. Keep per-tenant locks; exact metadata allocation unavailable. |
| A05 | Full-copy immutable index | Pass: hold a snapshot through four acknowledged overwrites, then return old; fresh GET and restart return newest. Growth also checked. | [Core sweep](core-sweeps.md): at 4,096 keys, GET/SET p99 +78%/+131%, CPU +43%. Insertions also lost throughput. Keep mutable maps; this does not test persistent maps. |
| A06 | BTreeMap | Pass with 9-byte/1-KiB keys at several populations and distinct growth. | [Core sweep](core-sweeps.md): short/long keys and insertion growth gave no qualifying crossover. Keep HashMap; allocator counters unavailable. |
| A07 | Copy value under read lock | Pass at 256 B/256 KiB/1 MiB. A separate 16 MiB historical reply proves socket backpressure, peer progress and slot release. | [Core sweep](core-sweeps.md): copying 1 MiB raised lock hold from 0.39 to 143 µs/GET; slow-client delay masked end-to-end tails. Keep shared values; large-value p99 is descriptive. |
| A08 | Mutex/Condvar queue | Pass bounded rejection, accepted disconnects, drain and replay. | [Core sweep](core-sweeps.md): +2.7%/+7.0%/+6.7% throughput at 1/8/64 clients, below selection threshold. Keep the standard channel; MPSC wakeup counters unavailable. |
| A09 | Message count only | Weaker: overlapping complete and partial payloads exceed the reference byte budget. | [Core sweep](core-sweeps.md): at 112 max-value clients, count-only retained 112 MiB versus 31/63 MiB under byte caps. Keep byte admission; transport failures remain unknown, not definite refusals. |
| A10 | Tokio connections | Pass the baseline suite and connection/backpressure fixtures. | [Measured](tokio-comparison.md) on the earlier pinned source: 132→11 threads at 128 idle plus probe; hot throughput ranges overlap. No general speed win. |
| A11 | Sync each SET; timed batches | Both pass sparse/burst controls, sync failure and replay. | [Qualified follow-up](core-sweeps.md#a11-follow-up-qualified-sparse-burst-and-sustained-comparisons): sync-each SET p99 −19.9% sparse, +83.1% burst, +39.9% sustained; sparse benefit cleared its noise control. A 2 ms window worsened all three qualified tails. Keep opportunistic batching; no exact crossover or saturation rate. |
| A12 | Coalesced publication | Pass forced same-key and distinct batches; all log records and replies retained. | [Core sweep](core-sweeps.md): hot assignments fell to 0.027/record and lock hold 8.43→0.90 µs/batch; no reliable throughput win, no distinct-key map-work gain. Keep ordered publication. |
| A13 | Publish before sync | Weaker: GET exposes new data while sync is paused; the model can lose that data. | [Core sweep](core-sweeps.md): ordinary mixed throughput +0.5%, no eligible gain. Keep sync before publication. |
| A14 | Background sync | Weaker: OK precedes sync; the model can lose acknowledged writes. | [Core sweep](core-sweeps.md): +217% throughput at 64 clients, but up to 3,886 records eligible for early OK remained unsynced. This is exposure, not measured loss. Keep sync before OK. |
| A15 | Concurrent session dispatch | Weaker: pipelined GET returns old before SET's OK; the fenced control returns OK then new. | [Measured](transport-experiments.md#matched-release-measurements): all nine equal-depth read-only cases favored the fence by median throughput. Representative final-source rerun agreed. Keep the fence; no crossover established. |

## Storage and boundary results

| ID | Alternative | Correctness result | Measured decision and limits |
| --- | --- | --- | --- |
| S01 | Trailing checksum only | Weaker: an in-cap damaged length causes repair to discard an acknowledged complete record. Genuine partial-tail controls also run. | Four fewer bytes/record; large-record throughput/CPU differences near zero. Keep protected lengths. CPU-only encoding cost unavailable. |
| S02 | Length-only records | Weaker: a flipped acknowledged payload is returned as valid. | Eight fewer bytes/record; large-record server CPU/completion −65.8%, but corruption becomes silent. Keep checksums. Whole-process CPU is not isolated checksum CPU. |
| S03 | Checksums without exact sealed lengths | Weaker: a whole-record suffix disappears undetected; byte-cut control refuses. | Normal replay ranges overlap. Keep exact sealed lengths; expected/actual lengths saved by fixture. |
| S04 | Never repair tail | Weaker availability: short active tails refuse twice and need manual repair. Both policies refuse complete corruption. | Normal replay ranges overlap. Keep conservative tail repair; repair-specific speed not established. |
| S05 | Filename discovery | Weaker: replay includes high-ID orphan data and omits missing manifest-listed data. Both namespace outcomes are exercised. | Normal replay ranges overlap. Keep the manifest; namespace fixtures are not power cuts. |
| S06 | Paused full rewrite; append forever | Weaker progress: paused rewrite blocks SET; append forever retains overwrite history without reclamation. Replay remains checked. | Sustained paused SET p99 +139–210%; append forever retained 20–25× log bytes and replayed in 165–178 ms versus 4.66–7.16 ms online. Keep online compaction. |
| S07 | Trigger near hard limit | Weaker progress: at a 600-byte budget the fourth SET consumes space needed for a 131-byte rewrite. Baseline rejects it and reclaims. Partial append/rewrite StorageFull controls pass. | Baseline completed all 16,000 in four load trials; late policy refused up to 9,647. Keep headroom. Logical budget and injected errors, not physical disk exhaustion. |
| S08 | Version dispatch; latest-only | Dispatch passes genuine old/v2/mixed files and lowered SET caps. Latest-only refuses genuine v1; both refuse unknown versions. | Fresh v2 throughput changed −0.1%. Keep dispatch; mixed-format startup timing not established. |
| S09 | Unprotected directory | Weaker: two owners acknowledge writes but each serves stale data for the other's key. A single owner replays both in this interleaving. | One-owner restart ranges overlap, no throughput advantage. Keep exclusive ownership; the fixture does not claim lost acknowledgements. |
| S10 | Hex-escaped line protocol | Pass exact binary, empty, split and pipelined input. Hex requests expand and can hit the wire cap sooner. | [Measured](transport-experiments.md#matched-release-measurements): at 1 MiB, final-source median throughput was 3,677 RESP2 versus 284 hex ops/s. Keep RESP2. This includes byte-at-a-time parsing and wire expansion, not isolated parser CPU. |
| S11 | Raw vectors validated by handler | Pass matching malformed/oversize errors and unchanged AOF/restart state. Five typed-boundary compile-fail checks pass separately. | [Measured](transport-experiments.md#matched-release-measurements): 12/13 initial ranges overlapped; the one raw-vector advantage did not repeat on final source. Keep the typed boundary. No stable crossover; allocation counts unavailable. |
| S12 | Generic failure | Weaker: identical FAILURE hides definite non-admission versus a replayed write. Blind retries overwrite the competitor in either mode. | [Measured](transport-experiments.md#matched-release-measurements): ordinary throughput/tails overlap. Each quota trial hid 2,986 definite refusals as uncertain replies. Keep explicit errors. |
| S13 | Certificate-mapped tenant | Trusted-loopback reference passes. Optional authentication/renewal/handshake alternative deferred. | No authenticated performance claim. |

## First-pass observations, before the wider sweeps

The open questions in this historical table describe the first pass. The [later core sweeps](core-sweeps.md), storage follow-ups below, and [actual-default studies](benchmarks.md#full-size-disk-and-compaction-limits-on-66cc0b3) are the current evidence. Raw records: [first-pass trials](results/matched-66cc0b3/raw.tar.gz), [core sweeps](results/core-sweeps-66cc0b3/raw.tar.gz), and [storage follow-ups](results/storage-followup-66cc0b3/raw.tar.gz). Do not pool separate hosts or driver revisions into one matched pair.

On `66cc0b3d383eaf363d87e12bb8034ff2e39a841f`, the blocking server passed 20/20 validator scenarios. The first 23 `compare.py` invocations for A01–A09, A11–A14 and S01–S09 passed their expected `kv-compare` gates, then ran 27 cells and 216 alternating release trials over loopback TCP. All measured trials used fault-free builds and passed the driver's restart checkpoint. Of 3,464,960 offered requests, 3,448,449 completed, 16,310 were definitively refused and 201 were not sent; there were no uncertain or transport outcomes. Use `compare.py plan --row ID` to see the candidate cells and `run-matched-first.sh` in the raw record for the exact subset executed. Percentages below are paired medians, alternate relative to baseline within a cell. They are not predictions for other workloads. A row with only one measured cell does not establish a crossover. Additional core sweeps run separately and should retain their own host and build records.

| ID | Prediction and observed result | Decision or remaining check |
| --- | --- | --- |
| A01 | Direct mutex ownership might help at low concurrency but strand batching under contention. At 32 hot writers, throughput fell 79.1% (all four pairs); 24,002 records required 7,680–7,981 syncs instead of 1,194–1,336. | Keep the writer for this load. Not pure mutex cost; low-client/distinct crossover open. |
| A02 | Serial processing exposes reads to writer pauses. In the burst cell, arrival GET p99 rose 426.5%. | Keep independent GET progress. The correctness pause already rules out an equivalent guarantee. |
| A03 | A mutex may trade cheaper uncontended reads for worse concurrent reads. The tested eight-client read-heavy case established no win. | Keep the RwLock; the reader-count crossover remains open. |
| A04 | Partitioning should help balanced tenants more than a single hot key. Relative throughput rose 25.2% with four balanced tenants (3/4 pairs improved) and fell 7.7% under skew. Balanced arrival GET p99 fell 11%, below the 15% bar. The global-lock arm lost 16.1% throughput in the balanced cell and changed +0.1% under skew. | Keep the baseline. Direction depends on the workload; no qualifying crossover, and layout metadata and wider skew remain open. |
| A05 | Snapshots should reduce reader locking at the cost of copying and retaining index versions. The small mixed cell found no GET win. | Keep the baseline; large index and slow reader crossover open. |
| A06 | Tree maps may trade lookup cost for growth behavior. Observed throughput rose 4.2% in the tested populated long-key cell. | Below the bar; key size/population crossover open and allocator counts unavailable. |
| A07 | Copying should cost more as values grow. At 256 KiB, GET arrival p99 rose 38.8%; the alternate copied about 1.025 GB versus zero measured copied bytes. | Keep shared ownership here. End-to-end value size/slow-reader crossover open. |
| A08 | A Condvar may change queue wait and wakeups without changing admission. In the 32-client cell, throughput fell 2.9%. | No selected change. MPSC occupancy/notifications and OS wakeups unavailable. |
| A09 | A count-only limit may reserve more bytes under overlapping large inputs. The eight-client timing cell did not hit the byte cap; the separate fault control demonstrated the weaker bound. | Keep byte admission. Increase concurrency for a matched pressure measurement. |
| A11 | Per-write sync loses batching; a timer can add waiting even as sync count falls. Sync-each was generator-limited at 4,000/s. Timed batching raised SET arrival p99 167% there. | Keep opportunistic batching. Sparse/burst/rate crossover open. |
| A12 | Coalescing should remove repeated assignments without dropping durable log records. For 24,002 records, assignments fell from 24,002 to 1,207–1,314. SET arrival p99 fell 7.8%. | Keep baseline for now; isolate publication cost and test distinct writes. |
| A13 | Pre-sync publication may let reads see newer data sooner. The tested read-heavy load found no eligible gain. | Keep sync-before-publication; the lost-read-value counterexample is decisive. |
| A14 | Early ACK may raise apparent throughput at the cost of durability. Throughput rose 736%; the writer counted 1,503–1,552 records eligible for early OK while unsynced, with about 21.3 ms maximum pending-sync interval. These counters do not time wire acknowledgements. | Keep sync-before-OK. This speedup measures a weaker contract, not durable throughput. |
| S01 | Dropping the length guard should shrink records while weakening repair. Records used 4 fewer bytes; warm-cache restart was 11.99–12.43 ms versus 12.30–12.73 ms. | Keep guarded length. The timing includes I/O; CPU-only encoding cost unavailable. |
| S02 | Length-only should shrink records and skip checksum validation. Records used 8 fewer bytes; warm-cache restart was 4.62–5.71 ms versus 12.53–12.76 ms. | Keep checksums; faster replay does not make undetected corruption acceptable. |
| S03 | Skipping sealed lengths might save startup work but miss record-aligned truncation. Warm-cache restart ranges overlap (5.61–6.46 vs 5.73–5.92 ms). | Keep exact lengths. |
| S04 | Never repairing should decline even a genuine partial tail. Normal restart ranges overlap (3.49–3.61 vs 3.23–3.95 ms). | Keep conservative repair. This measures normal restart, not time to repair a torn tail. |
| S05 | Filename scans may avoid manifest work but select the wrong files. Warm-cache restart ranges overlap (5.65–6.56 vs 5.74–6.54 ms). | Keep the manifest. |
| S06 | A paused rewrite should stall SET; append forever should grow the log. Paused SET p99 rose 215%, with zero SETs during compaction versus 202–231. Append forever peaked at 7.49 MB versus roughly 2.4 MB. | Keep concurrent compaction. This small budget/load is not a default-size measurement. |
| S07 | Late compaction should run short of rewrite headroom. The baseline completed 16,000 per trial and installed 28 rewrites; late compaction completed 6,353–16,000 with up to 9,647 definite refusals and 5–18 installs. | Keep reserved headroom. No general headroom crossover. |
| S08 | A latest-only reader might replay faster but cannot read historical data. Fresh v2 throughput changed −0.1%; the compatibility fixture used genuine v1 bytes. | Keep version dispatch. Fresh v2 timing is not mixed-format timing. |
| S09 | Removing ownership checks might trim startup but permits stale reads with multiple owners. No throughput advantage was established; one-owner warm-cache restart ranges overlap. | Keep exclusive ownership. |

Transport rows A10/A15 and S10–S12 use their separately pinned reports above. S13's trusted-loopback reference is implemented and checked; its optional authenticated alternative is deferred. Do not equate an unobserved crossover with one disproved, or infer unavailable allocator, physical I/O, or scheduler data from the observed wall time.

### Large-record checksum and sustained rewrite follow-ups

The follow-ups used the same fault-free `66cc0b3` experiment binary, seed 42, four alternating pairs per cell, and the saved correctness verdicts for S01, S02 and S06. The raw record contains the exact commands, retained verdict hashes, and the measurement-only patch that omitted rerunning the history preflight. Each timing still included actual warm-cache replay and its checkpoint. No weaker variant is eligible as an equal-guarantee replacement.

For S01 and S02, eight clients ran 4,096 operations with 256 KiB values or 1,024 with 1 MiB values, both at 90% overwrites. A common 2 GiB segment cap kept rotation and compaction out of the timing; no arm recorded a compaction. Relative to the two-checksum baseline:

| Row and alternate | Value bytes | Paired throughput change (median; range) | Paired server CPU ticks per completion (median; range) | Warm-cache replay, baseline → alternate |
| --- | ---: | ---: | ---: | ---: |
| S01 trailing only | 256 KiB | −0.1%; −2.7% to +2.0% | +0.4%; −1.4% to +2.8% | 2.59–2.75 s → 2.60–2.71 s |
| S01 trailing only | 1 MiB | about 0%; −2.0% to +2.4% | −0.4%; −1.3% to +0.8% | 2.68–2.73 s → 2.69–2.73 s |
| S02 length only | 256 KiB | +129.1%; +121.0% to +138.7% | −65.8%; −67.3% to −63.6% | 2.63–2.73 s → 0.19–0.22 s |
| S02 length only | 1 MiB | +177.5%; +152.6% to +193.0% | −65.8%; −67.5% to −62.5% | 2.69–2.74 s → 0.22–0.26 s |

Skipping the header guard alone did not show a material CPU, throughput, or replay gain. Skipping all integrity checks showed a large CPU and replay difference, but previously returned a corrupt value as valid in the targeted fixture. Keep both checks. CPU ticks cover the whole server, not just checksum calculation. The large cells do not locate a size crossover, and the 1 MiB p99 samples are too thin for selection. A separately revalidated faster checksum implementation was not tested.

For S06, 8 and 32 clients each offered 16,000 operations on the overwrite-heavy compaction workload. Both arms used 1 MiB segments and minimum reclaim. The timed differences below are paired medians; the forced foreground stall and interruption at each switch boundary were checked separately in the retained control.

| Alternate (clients) | Throughput | GET / SET arrival p99 | Sampled peak server RSS | Peak logical log size | Warm-cache replay |
| --- | ---: | ---: | ---: | ---: | ---: |
| Paused rewrite (8) | −14.2% | +11.8% / +209.5% | −4.7% | 2.16 MB | 3.50–3.75 ms |
| Paused rewrite (32) | −23.7% | +0.3% / +139.3% | −7.0% | 1.21–2.22 MB | 2.60–5.11 ms |
| Append forever (8) | +7.6% | −14.4% / −15.6% | −8.6% | 59.60 MB | 165–169 ms |
| Append forever (32) | +2.4% | +4.5% / −13.4% | −6.7% | 59.60 MB | 167–178 ms |

Online compaction peaked at 2.43–3.01 MB and restarted in 4.66–7.16 ms. It installed 28–29 rewrites per trial, using 1.04–1.08 MB of rewrite output, and counted 1,919–5,153 SETs during compaction. Paused rewrite installed 54–55 and wrote 2.01–2.05 MB, with zero SETs during compaction. Append forever wrote no rewrites and kept all stale log bytes; it traded a small immediate throughput gain for about 20–25× the log size and slower replay on just 16,000 operations. Keep online compaction. The experiments do not establish a crossover for production log sizes or physical I/O.

All eight follow-up cells and 64 trials completed all 593,920 offered operations, with no refusals, uncertain replies, transport errors or local drops. All 64 restart checkpoints passed.

## Closing performance decisions

Use the [benchmark method](benchmarks.md), matching host, profile, data, seed, budget and sync policy except the tested change. Keep raw per-trial counts, p50/p99, rejection/unknown outcomes, generator saturation and variability. Record the source and executable hashes, row-specific metrics, crossover or its absence, and a decision. Establish numeric tuning thresholds after the first baseline and before tuning. Missing decisive metrics leave a conclusion open; label unavailable counters explicitly.

The latest request adds below/at/above-default sizing checks, including connection count, request/field/header limits, queue slots, in-flight bytes, batch size, quotas, disk and compaction budgets. Boundary correctness is already checked, but it does not establish optimal defaults. A queue with 128 slots cannot fill behind one active writer using only 128 sequential connections; label any connection override. Scaled small disk/quota tests are not evidence that the real 8 GiB/512 MiB defaults are suitable.

See [engine controls and counter limits](engine-experiments.md), [storage controls](storage-experiments.md), and [transport controls](transport-experiments.md). Process kills preserve page cache. The independent power-loss model tests ordering assumptions; it does not certify storage hardware.
