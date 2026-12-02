# KV store: expectations vs reality

> This Q&A preserves the implementation and measurement findings before cleanup. Experimental sources and drivers remain at [8680a87](https://github.com/hmemcpy/kv-store/commit/8680a87e253833354852798b693e5565fdb6b9a9); they are no longer in the workspace. Current tests and the coverage lost with fault hooks are documented in [validation.md](validation.md). Historical timings are not fresh measurements of the cleaned code.

## Q: What did you simplify for the interview walkthrough?

**A:** I removed measurement counters, timers, and the metrics exporter, plus the separate writer driver wrapper. The remaining code still enforces byte budgets, quotas, deadlines, and disk headroom. `Engine`, `Store`, `Writer`, and `Directory` are the main reading route; configuration and compaction details sit in private modules. Tokio remains an optional transport, outside the default build and walkthrough but inside the full correctness checks.

**Follow-up: Did you weaken the durability promise to reduce the code?** No. The writer still appends, syncs, publishes, and then replies. Recovery still validates checksums and sealed lengths, syncs recovered bytes, and repairs only an incomplete active tail. Compaction still installs a durable manifest before deleting old segments. Tests cover these rules within the limits documented in [validation.md](validation.md).

**Follow-up: Why keep configuration overrides?** They let ordinary server binaries exercise exact resource boundaries and historical data under lower limits. Defaults live in one module. Removing benchmark instrumentation does not require removing safety tests or hardcoding every setting.

## Q: Did the design survive implementation?

**A:** Mostly. The experiments support keeping one batching writer, independent reads, bounded memory, sync before publication and acknowledgement, checksummed logs, and online compaction. But they do not show that this design wins every workload. A mutex writer was faster with one client; checksumming was expensive for large records; Tokio mainly saved threads. We also found a missing recovery sync and a startup deadline that was too short for large logs. The original limits remain starting defaults, not proven optimal settings.

**Follow-up: What is the strongest claim you can defend?** The final orb run of `bash scripts/check.sh` passed the Rust checks and 20 real TCP scenarios on each server. The comparison runner recorded 28 baseline passes, 15 passing alternatives and 16 expected examples of weaker guarantees, with no unexpected failure; the optional authentication arm remains deferred. The performance tradeoffs are measured on Linux orbs, not certified for production hardware.

**Follow-up: Did you change the requirements to make it faster?** No. Faster alternatives that lose durability, ordering or corruption detection remain experiments, not supported defaults.

## Q: What did you actually build, and what did you leave out?

**A:** A single-node, in-memory byte-key/value store with durable GET/SET behavior, an append-only log, recovery, rotation and compaction. It supports blocking and Tokio TCP layers over the same engine. The baseline trusts loopback clients bound to a configured tenant. Distribution, replication, authentication, exactly-once retries and datasets larger than RAM remain outside the supported scope. The certificate-authenticated alternative was explicitly optional and was not implemented.

**Follow-up: Is it Redis-compatible?** Only the documented RESP2 GET/SET subset. Empty bytes are valid and distinct from a missing key. Clients that send extra setup commands may need configuration. The storage format and durability promise are our own.

## Q: Why keep a dedicated writer if a mutex also serializes writes?

**A:** I expected the dedicated writer to provide one log order and preserve batching under contention. That happened. At 64 clients, the mutex-owned alternative lost roughly 87–88% throughput on shared and disjoint keys. It achieved about three records per sync versus 38–39 for the dedicated writer. With one hot-key client, however, avoiding the handoff improved throughput by 14.8%. That low-load result only narrowly cleared the noise control.

**Follow-up: Where is the crossover?** The sign changed between the measured one-client and 64-client cases. We did not locate the exact point.

**Follow-up: Was that purely lock overhead?** No. Moving writer work into submitting workers changed contention and batch formation. Calling the entire loss “mutex cost” would be wrong.

## Q: Why not use a single command loop for both reads and writes?

**A:** Simpler ownership was attractive, but it conflicted with serving committed reads during slow disk synchronization. When sync was paused, the command-loop alternative could not finish an independent GET. Under normal read-heavy load, GET p99 rose 47% with one client and 406% with 64 clients. The separate read path had both a demonstrated behavior benefit and a measured latency benefit.

**Follow-up: Does independent reading mean lock-free reading?** No. Readers briefly hold a tenant read lock. They do not hold it while sending the response, and the writer does not hold map locks during disk I/O.

## Q: Did finer locking and different map types help?

**A:** Not enough to change the baseline. Replacing RwLock with Mutex raised GET p99 by 84% at 64 read-heavy clients. Global locks and key partitions had workload-dependent results, but no qualifying tail benefit. BTreeMap did not establish a qualifying win across short and long keys and insert growth. A full-copy immutable index reduced one lookup phase but raised GET/SET p99 by 78%/131% at 4,096 keys, with 43% more CPU.

**Follow-up: Does this disprove immutable or persistent maps?** No. The tested snapshot copies the HashMap index and shares values. That is different from a persistent tree. Its copying cost grows with index size, but these timings do not prove a general asymptotic result.

**Follow-up: What would change your choice?** A representative workload where contention is the measured bottleneck and the alternative improves tails without unacceptable write, memory or allocation costs.

## Q: Did sharing values with Arc matter in practice?

**A:** Yes, especially for large values. Copying 1 MiB under the read lock raised measured lock hold time from 0.39 to 143 µs per GET. With slow readers, the imposed client delay often hid that cost in end-to-end p99, even though lock hold still increased sharply. Sharing bytes lets the read release its lock before socket output, but old values can remain alive while readers retain them.

**Follow-up: Is sharing always cheaper?** No. Reference counting has a cost, and small copies may be cheap. We found no eligible crossover favoring copies in the tested range. Allocation counts were unavailable, and some large-value p99 samples were too small for selection.

## Q: Did making payload storage fixed-length help?

**A:** It reduced representation size, not the amount of shared mutable state: our public byte wrappers were already read-only. Switching their backing storage from `Vec<u8>` to `Box<[u8]>` reduced each wrapper from 24 to 16 bytes and `Command` from 48 to 32 bytes on the tested x86-64 build. With 65,536 small entries, paired sampled peak RSS fell 5.8%; boxing only keys reproduced the benefit. We did not establish extra RSS savings from boxing values or a general request-speed improvement.

**Follow-up: Did the smaller layout make every workload cheaper?** No. Some small working sets used slightly more memory. The first 64-client hot-key run lost 11.1% throughput and added 15.4% SET p99. We retained that result and ran controls: identical binaries also shifted SET p99 by 16.1%, and a ten-times-longer changed-code comparison showed −2.6% throughput and −0.4% SET p99, within its control variation. This supports the storage simplification, not a claim of exact runtime neutrality. All 88 trials passed restart checks and completed 6,301,440 requests without rejection or unknown outcomes.

**Follow-up: Why not make everything immutable?** Buffers must fill, indexes must accept writes, and the writer must advance durable state. We retain those local changes and the existing immutable configuration/compaction inputs. A consume-by-value publication stage could remove the empty-key replacement used to transfer ownership, but remains an unimplemented follow-up. Full-copy snapshots already measured poorly; persistent maps are a different, unmeasured choice.

**Follow-up: Is boxing zero-copy?** Not for every input. `into_boxed_slice()` can shrink or reallocate spare capacity. Empty bytes, binary data, checked size limits and `Arc<Value>` sharing remain unchanged. See the [immutability study](immutability.md) for paired ranges, controls and reproduction evidence.

## Q: Why bound both job count and bytes?

**A:** A queue with 128 jobs is not a memory bound when jobs have different sizes or uploads are incomplete. At 112 clients sending 1 MiB values, count-only admission reached about 112 MiB of reservations. The 32/64 MiB byte-budget arms held peaks to about 31/63 MiB. The default 64 MiB budget admitted 63 pending maximum-value writes in a paused-writer check, then refused the next value header before its body arrived.

**Follow-up: Why not exactly 64 writes?** Command and key bytes also consume reservation space. Payload size alone is not the full charge.

**Follow-up: Why did some load-test failures become “unknown” rather than BUSY?** The server can refuse and close while the client is still sending a large body. If the client loses the reply, the driver cannot safely infer definite rejection. Separate controlled fixtures proved non-admission; the timing logs did not identify every failed request.

## Q: Did a custom queue beat the standard channel?

**A:** The Mutex/Condvar queue was competitive, which challenged the prediction that it would be worse at high contention. Its median throughput gains were 2.7%, 7.0% and 6.7% at 1, 8 and 64 clients. Those did not reach the preselected 10% threshold, and the 64-client paired range crossed zero. I kept the standard bounded channel instead of adding custom synchronization for an uncertain gain.

**Follow-up: Could you explain every wakeup cost?** No. The custom queue exposed notification counts, but the standard channel did not expose comparable internals. We did not invent those missing measurements from wall time.

## Q: How did the batching theory compare with reality?

**A:** Batching reduces syncs per write, but waiting for more work can raise latency. In qualified sparse, burst and sustained comparisons, a 2 ms window raised SET p99 by 147%, 77% and 327%, even though it roughly doubled records per sync in bursts. Sync-each lowered sparse SET p99 by 19.9%, clearing its noise control, but raised it by 83% in bursts and 40% at sustained 600 arrivals/s. We kept opportunistic batching: take work already waiting without deliberately delaying sparse writes.

**Follow-up: Was the sparse benefit real?** It improved all four pairs, and the baseline-only median shift was 5.5%, below half the benefit. But individual results varied widely, both arms still synced once per record, and their middle latencies were similar. It is a narrow tail result, not proof of less work or a general advantage.

**Follow-up: Did you find the saturation rate?** No. The follow-up completed every request, with at least 1,201 SET samples per arm/trial in the qualifying cells and no more than 0.64% late arrivals. Higher-rate cells exceeded the generator's lateness limit and remain pressure evidence only. Sparse and burst runs also changed client count and arrival shape, so their sign reversal is not a numeric rate crossover.

**Follow-up: What is the theoretical limit?** Ignoring overlap and other bottlenecks, write capacity is roughly batch records divided by append, sync and publication time. More clients cannot overcome that service limit; they add waiting, rejection or unsent load. CPU work and compaction can impose lower limits.

**Follow-up: Is a larger batch always better?** No. It can increase queueing and map-publication lock time. The 4 MiB default is a tradeoff, not a measured universal optimum.

## Q: Why not coalesce all same-key writes in a batch?

**A:** The experiment kept every log record and reply but skipped redundant map assignments. At 64 hot-key writers, assignments fell from one to 0.027 per logged record and write-lock hold fell from 8.43 to 0.90 µs per batch. That did not produce a reliable end-to-end throughput win: the paired median was +4.3%, with a range crossing zero. Distinct keys retained one assignment per record and gained no publication-work benefit.

**Follow-up: What does that teach you?** Optimizing a small phase can be real without improving the whole request path. I would reconsider coalescing if publication became a substantial measured share of latency.

## Q: Did Tokio make the store faster?

**A:** The clear benefit was fewer threads, not a general speedup. With 128 idle sockets plus a probe in the earlier pinned comparison, the process used about 132 blocking threads versus 11 with Tokio. Hot-load throughput ranges overlapped. Disk synchronization remained on the dedicated writer, so async connection scheduling did not remove the durable-write bottleneck.

**Follow-up: Why keep both TCP layers?** The blocking implementation is a simple reference. Tokio is supported for workloads with many idle connections. They share parsing, admission, storage and correctness checks; neither result proves every deployment should use the same layer.

## Q: Could concurrent requests on one connection improve throughput?

**A:** Removing the reply fence broke the chosen session order. A pipelined GET returned the old value before the preceding SET's OK while publication was paused. The fenced control waited, then returned OK and the new value. The read-only timing sweep did not show a throughput advantage for removing the fence, and the representative final-source rerun agreed.

**Follow-up: Could concurrent dispatch be made correct?** Yes, with ordering and reply association machinery. That is a different implementation. Untagged completion-order replies cannot simply be matched to request order, so the benchmark used identical independent GETs when testing the unfenced variant.

## Q: What does a successful SET really promise?

**A:** Its log record has been synced and its value published. A later write may already have overwritten it before the client receives OK. Publishing before sync let another client observe a value the power-loss model could discard. Acknowledging before sync was much faster—+217% throughput in one 64-client case—but it removed the durable-OK guarantee.

**Follow-up: How much data was actually lost in that benchmark?** We did not measure loss there. Counters observed up to 3,886 records eligible for early OK while still unsynced. A separate fault case observed an actual wire OK before sync, and the model demonstrated possible loss. Exposure, delivered replies and observed loss are different facts.

## Q: Why distinguish rejection from an unknown outcome?

**A:** Before append, a definite rejection means that attempt was not logged. After an uncertain append or sync, the write may survive recovery. Generic FAILURE hid this distinction without a repeatable speed benefit. In each quota trial, it turned 2,986 definite refusals into responses the client had to classify as uncertain.

**Follow-up: Can the client retry safely after an unknown result?** Retrying is another unconditional write. It can overwrite another client's newer value. GET cannot prove which attempt committed. Exactly-once behavior would need request identities, retained deduplication state and a defined retention policy.

## Q: Were two checksums worth their cost?

**A:** The header checksum protects lengths before recovery trusts them. Without it, an in-range damaged length could make a complete acknowledged record look like an incomplete tail and get discarded. Removing just that checksum saved four bytes per record and showed no material large-record speed benefit. Removing all checksums was much faster and cut process CPU per completion by about 65.8% for large values—but returned a corrupted value as valid in the failure fixture.

**Follow-up: Was sync always the dominant bottleneck?** No. The large difference without checksums shows integrity work can matter substantially. These were whole-process measurements, not isolated checksum timings. A faster verified checksum implementation is a possible future optimization; dropping detection is a contract change.

## Q: Why use a manifest, exact sealed lengths and a directory lock?

**A:** Each protects a different fact. The manifest chooses and orders the files that belong to the database. Exact sealed lengths detect loss of whole records that remaining checksums cannot detect. The process lock prevents two live owners. Filename discovery replayed orphan data and omitted missing listed data. Two unprotected processes acknowledged writes but served stale values for each other's keys. Their small normal-path alternatives gave no convincing reason to remove these protections.

**Follow-up: Is a LOCK file enough?** No. A stale file remains after a crash. Ownership needs an OS-backed lock, not merely the file's existence.

**Follow-up: Why not delete old files immediately after rename?** Before directory sync, either manifest may survive a modeled power failure. Files needed by either possible state must remain until the switch is durable.

## Q: What was the most important implementation surprise?

**A:** Recovery itself needed an unconditional sync of the active file. The original path synced after truncating a partial tail, but complete unsynced records could remain in the OS cache after a process kill. Recovery could publish those values or roll over the format without first making the recovered bytes durable. We fixed the ordering before readiness and rollover. The model showed the bad outcome; syscall traces connected it to the implementation.

**Follow-up: Why did ordinary restart tests miss that?** Killing the process does not discard the kernel's page cache. A successful restart is not a power-loss experiment.

**Follow-up: Can all short tails be safely repaired?** Only under the stated crash model. A later damaging truncation can look similar. Complete checksum failures and invalid sealed segments fail closed rather than being silently repaired.

## Q: Did online compaction justify its complexity?

**A:** In the tested overwrite workloads, yes. Pausing writes for a full rewrite raised SET p99 by roughly 139–210%. Appending forever avoided rewrite work but retained 20–25 times as many log bytes and replayed in 165–178 ms versus 4.66–7.16 ms online after 16,000 operations. The online path accepted writes during compaction and kept the active suffix across manifest changes.

**Follow-up: What is the price?** Extra disk space, an additional in-memory map, CPU and I/O competition, and more recovery states. It is not a free background operation.

**Follow-up: Why reserve disk before the limit is reached?** Compaction needs room to write its replacement before deleting the old files. The late-trigger alternative consumed that room and could not complete a rewrite in the controlled small-budget case.

## Q: Did the proposed size defaults hold up?

**A:** They enforced their intended bounds, but that is weaker than proving they are optimal. At the default 128 connections, one active write leaves room for only 127 queued writes, so the 128-slot queue does not bind first. The queue-pressure benchmark explicitly raised the connection limit. Actual 4/8/16 GiB logical disk trials reached their caps and refused further writes. With reclaim disabled, the 8 GiB arm completed 8,189 and refused 8,811 of 17,000 measured one-MiB SETs in each trial.

**Follow-up: Why not exactly 8,192 completed writes?** Prefill and encoded record/file overhead consume disk too. Raw value bytes are not total log size.

**Follow-up: Is a 512 MiB live-data quota a 512 MiB RSS limit?** No. Map capacity, allocator overhead, thread stacks, queued and reader-retained bytes, and compaction need extra memory. Logical quotas and process memory are different budgets.

## Q: What did the large compaction-memory and recovery runs reveal?

**A:** With 1.125 GiB of live values and raised live quotas, 0.5 and 1 GiB compaction budgets installed no rewrites. A paced workload with a 2 GiB budget installed one and two rewrites in the two runs; all 156,000 measured writes completed. A faster initial workload installed none at any setting, so it did not isolate memory pressure. Giving the worker time was essential to the experiment.

**Follow-up: Does this mean the default 1 GiB budget is wrong?** Not from this fixture. It deliberately raised the default 512 MiB live quotas. It demonstrates that raising the supported dataset size also requires reconsidering compaction headroom.

**Follow-up: How quickly can the store recover?** Warm-cache replay took about 11 seconds at 4 GiB, 23 at 8 GiB and 53–56 at 16 GiB in the no-reclaim diagnostic. That broke the harness's 10-second readiness wait. We added an explicit startup timeout; request and shutdown deadlines did not change. These are not cold-cache production recovery targets.

## Q: Did protocol and type choices matter beyond style?

**A:** RESP2's length framing handled arbitrary bytes without escaping. The hexadecimal line alternative preserved bytes, but expanded requests and used a byte-at-a-time decoder. At 1 MiB, a representative rerun delivered about 3,677 ops/s with RESP2 versus 284 with hex. Moving typed construction into the handler showed no stable speed advantage. Private checked types also let compile-fail tests reject invalid construction.

**Follow-up: Does that prove all line protocols are slow?** No. It measures this parser and wire expansion together, not every possible line parser.

**Follow-up: What did types fail to prove?** That a sync happened, a quota remained available, or a crash preserved data. Types constrain construction and transitions; runtime evidence must establish effects. Lowered SET limits also must not make valid historical keys unreadable, which required a separate recovery/GET check.

## Q: How did you keep the benchmark from telling a convenient story?

**A:** We paired alternatives on the same host and source, alternated order, pinned seeds and budgets, kept raw counts and separate latency distributions, and stated thresholds before the new comparisons. We counted unsent arrivals separately from server refusals and unknown outcomes. Identical-binary controls showed real noise. Some runs were excluded from selection because the generator fell behind or p99 had too few samples. Removing observation counters and timers gave no repeatable speedup across 64 trials—not proof that instrumentation is free.

**Follow-up: Why use an open-loop generator?** Request/response clients slow their offered load when the server slows. Scheduled arrivals expose that missing demand, but the generator must itself keep up. A run with dropped arrivals cannot establish that the server sustained the configured rate.

**Follow-up: What does a “passing alternative” mean?** It passed the stated fixtures, not a proof of equivalence for all executions. The 28-row runner also intentionally demonstrated 16 weaker-contract examples. Those are successful experiments, not baseline failures.

## Q: What would you tell an interviewer remains uncertain?

**A:** Exact production saturation rates and crossovers, cold-cache replay, physical power-loss behavior, allocator costs, and some isolated CPU costs remain unknown. The tests use process failures, injected I/O failures and a separate stable-storage model; none certifies a real device. Authentication is deferred. The baseline is retained because it preserves the required guarantees and alternatives did not justify a general change—not because it won every number.

**Follow-up: What would you do before deploying it?** Test the real filesystem/device and workload, set memory and recovery-time budgets, verify backup/restore and operating procedures, and address authentication if clients are not trusted. Then tune only the bottleneck supported by that evidence.

**Follow-up: Where is the evidence?** See the comparison matrix, core sweeps, default-size studies, transport comparison, instrumentation control and validation record. Each preserves source pins, commands and limitations. GitHub hosts the code only; final validation runs in an Amp orb.

## Q: Where can I follow up on each experiment?

**A:** The repository contains [all 28 decisions](comparison-matrix.md), [core measurements](core-sweeps.md), [default sizing and benchmark rules](benchmarks.md), [network comparisons](transport-experiments.md), [Tokio measurements](tokio-comparison.md), [instrumentation overhead](instrumentation-overhead.md), [validation commands](validation.md), and the [original design](design.md). Keep the raw records linked from those pages when quoting a result. Results from different hosts, revisions or workload settings are not one matched experiment.
