# Run full-request-path benchmarks

> Historical guide. Benchmark drivers and experimental modes are no longer in the current workspace. Use [8680a87](https://github.com/hmemcpy/kv-store/commit/8680a87e253833354852798b693e5565fdb6b9a9) for these commands and the exact revisions recorded with each result for reproduction. See [validation.md](validation.md) for current checks.

`kv-bench` drives real subprocesses over loopback TCP. It records per-trial latency distributions and counts, but does not establish correctness or choose an architecture. See [the comparison record](comparison-matrix.md) for the 28 experiments and their status.

Run validation at the end of implementation in an Amp orb. GitHub hosts the repository only; there is no CI or Actions compute. The commands below document local reproduction. Historical measurements used the pinned sources and controls described in their records, including explicitly labeled measurement-only drivers after the owner deferred further tests until final validation.

## Validate before interpreting timings

For each source revision and configuration, run `kv-validate --server PATH` against the fault-enabled build. Save scenario results, wire invocation/completion histories, the history-checker result, and recovered values. Include acknowledged writes, definite rejections, and unknown SETs. Check histories per key and tenant. An unknown SET may still affect recovery even after its wire error; preserve the real wire latency separately. Distinguish graceful restart, process kill, and modeled power loss. No timed trial runs with injected faults.

```sh
cargo build --release -p kv-store -p kv-validation -p kv-bench
mkdir -p .amp/in/orb-backup/bench
cargo build --release -p kv-store --features fault-injection \
  --target-dir .amp/in/orb-backup/bench/fault-target
target/release/kv-validate \
  --server .amp/in/orb-backup/bench/fault-target/release/kv-server \
  > .amp/in/orb-backup/bench/validation.txt 2>&1
```

Check the validator exit code and the output before passing `--evidence FILE` to the driver. Append the validated revisions, any variant-specific tests, exact fault/model commands, and any gaps to that file. It is copied to the run directory, not parsed as proof. Without matching passing evidence, use timings only to check driver behavior. Before any timed trials, the driver checks a short successful SET/GET history and the exact value after orderly restart, using the independent history checker. It saves inputs and the verdict in each variant's `gate-*/history.txt` and stops on a failed or inconclusive check. Each timed trial also requires an acknowledged checkpoint to survive orderly restart. Neither check substitutes for the independent fault and history suite.

## Reproduce a baseline or matched pair

```sh
root=.amp/in/orb-backup/bench
revision=$(git rev-parse HEAD)
target/release/kv-bench --output "$root/closed-hot" --profile release \
  --variant baseline target/release/kv-server "$revision" sync-before-ok \
  --mode closed --workload hot --clients 8 --ops 10000 --warmup 1000 \
  --trials 4 --seed 42 --evidence "$root/validation.txt"
```

Use a clean source tree or explicitly record a patch along with the SHA. For a pair, append `--variant alternate /absolute/path/to/alternate ALTERNATE_REVISION SYNC_POLICY`. Preserve both binaries, and build them with the same Rust version, optimization profile, and instrumentation. By default a variant speaks RESP2 and uses the same subprocess options, tenant, and restart procedure as the baseline. `--variant-arg LABEL TOKEN` adds one server argument to a declared variant; use it for the experiment switch and its value. `--variant-wire alternate hex-lines` selects S10's hexadecimal requests while retaining RESP2 replies. The history gate, prefill, measured load and restart check all use that wire format.

`--tenant-clients 2:16,3:16,4:16 --clients 64` assigns 16 clients to each of four trusted tenant listeners. The harness owns listener setup and checks a checkpoint for every tenant after restart. Multi-tenant load is closed-loop only. `--pipeline-depth 4 --write-percent 0` sends batches of identical independent GETs on each connection. Depths above one require closed-loop, read-only, non-delayed clients; reply latency is measured from batch start and does not identify individual pipelined operations. These constraints prevent A15's completion-order replies from being silently paired with different requests.

The output directory must not already exist. The driver prepares a fresh data directory per variant/trial and alternates order (`A B`, then `B A` for a pair). Each prefill write must be acknowledged before warmup. Measured and warmup operations use separate deterministic streams; outcomes and order can still differ because clients interleave and arrivals can be dropped. In particular `distinct` has separate warmup and measured key ranges; warmup inserts retained in the store may vary if any are dropped. Use `--warmup 0` when both variants must start measured inserts from the same count independently of admission. Every trial records warmup results separately, and removes disposable data on success unless `--keep-data` is set. No page-cache drop is performed. Fresh empty-store startup and warm-cache replay are not cold-cache data-recovery results.

`--startup-timeout-ms` is the driver's deadline for the subprocess to announce readiness, including the history gate and post-trial replay. It defaults to 10,000 ms and is recorded in `environment.txt`. The large-axis commands set it to 240,000 ms because gigabytes of valid replay can take longer than 10 s. This does not change `--timeout-ms` (client socket I/O), the server's `--io-timeout-ms`, or the harness shutdown deadline.

Use `--server-arg TOKEN` for each token of each common server budget, for example `--server-arg --max-connections --server-arg 32`. Match all unchanged bounds, including request size, connections, queue slots, in-flight bytes, live and disk quotas, batch byte cap, and compaction headroom. Record resolved defaults if not passed explicitly; the driver cannot infer a variant's defaults. Confirm the build type, CPU allocation, physical storage and sync configuration, rather than guessing from an overlay mount. Report raw trials and their variability, not just the best run.

## Load profiles and sweeps

| Profile or mode | Example flags (in addition to output/variant/options above) | What to verify |
|---|---|---|
| Hot, distinct inserts | `--workload hot --write-percent 100`; `--workload distinct --ops 10000` | One key vs. unique insertions. Watch quota and map growth. |
| Read-heavy and write-heavy | `--workload read-heavy`; `--workload write-heavy` | Defaults are 5% and 95% SET, with 1,024 prefilled keys. Sweep 1, 8, 32 and 64 clients, under the actual connection limit. |
| Maximum values and large overwrites | `--workload max-values --clients 8 --warmup 16 --ops 256`; `--workload large-overwrites --ops 2000` | Default maximum is 1 MiB. Match request and batch limits, and keep enough disk for append bytes; a small successful sample is not a precise tail estimate. |
| Slow readers | `--workload slow-readers --slow-clients 2 --slow-ms 100 --ops 1000` | Compare with `--slow-clients 0`. Real socket reads are delayed; the kernel may still buffer a reply. Confirm socket blocking or old-value retention using server instrumentation before attributing a difference to either. |
| Mostly idle sockets | `--clients 1 --idle-clients 64 --mode open --rate 20 --ops 200 --warmup 0` | One active probe client and 64 extra sockets. Match connection caps and set the server's read timeout above the phase length. Verify the idle sockets with an untimed GET before and after the phase. |
| Sparse | `--mode open --rate 20 --burst 1 --warmup 40 --ops 400` | Expect idle clients between arrivals. Increase sample count before interpreting p99. |
| Burst | `--mode open --rate 1000 --burst 8 --clients 16 --ops 4000` | Eight arrivals share a scheduled timestamp every 8 ms. Record drops and compare with `--burst 1` at the same average rate. |
| Sustained | `--mode open --rate 1000 --burst 1 --ops 10000` | Increase rates until tails, rejection or client caps appear. Probe the load generator with more client/CPU capacity before attributing saturation to the server. |
| Concurrent compaction | `--workload compaction --mode closed --ops 8000 --warmup 0 --server-arg --segment-bytes --server-arg 1048576 --server-arg --compaction-min-reclaim-bytes --server-arg 1048576` | Adjust budgets and values to force rotation and overlapping rewrites. This is a compaction-inducing workload, not evidence of overlap. Confirm overlap with timestamped server evidence; sampled disk size alone is insufficient. |

Use `--keys`, `--key-bytes` (9–1,024), `--value-bytes` (0–1 MiB), and `--write-percent` to match other distributions. Payloads have deterministic binary bytes and a per-operation prefix. A seed selects the offered operations, not thread scheduling. Delayed clients send before sleeping. Each socket permits only one outstanding request unless the read-only pipeline option is explicitly enabled. `request_bytes_sent` counts encoded measured request bytes successfully sent by the client, not replies, packet overhead, prefill or warmup.

`python3 -B crates/bench/compare.py plan --row A01` prints matched commands. Its `run` action first requires the row's expected correctness verdicts from `kv-compare`; a deliberate counterexample can run only as a weaker-contract comparison. `python3 -B crates/bench/defaults.py plan --axis connections` prints below/default/above pairs. The defaults runner requires passing baseline evidence. Large disk and compaction-memory studies require `--allow-large` and at least 20 GiB of free disposable storage. Plans alone are not results: the connection override for queue pressure and scaled-policy studies are explicitly labeled.

## Read the run record

- `environment.txt`: arguments, configuration, variant revision and sync-policy labels, executable hashes when available, OS, CPU, memory, filesystem/device information, Rust version visible to the driver, and CPU tick rate. If the build used a different toolchain, note it in the evidence. `external-evidence.txt` exists only if supplied.
- `trials.tsv`: tab-separated `name=value` fields, one row per trial and a throughput range/median per variant. `offered` is the configured count. `dispatched` means assigned to a client, not necessarily sent or received. `accepted_confirmed` is the lower bound from successful GET or SET replies and equals `completed` (successful replies). A server-side accepted count, including admissions without successful replies, is only known if the server measures it for the relevant window. Recognized pre-effect replies count as `rejected`; lost replies, generic failures, and unexpected reply shapes are `uncertain`. `offered = dispatched + generator_no_idle`; `dispatched = completed + rejected + uncertain`. Throughput is completed operations divided by measured wall time, including drain.
- Successful GET, successful SET, rejection, and uncertain responses have separate p50/p95/p99/max values and sample counts, using nearest rank in nanoseconds. `*_service` begins before the client prepares/sends the request and includes receipt of its response. Open-loop `*_arrival` begins at the absolute, scheduled arrival and includes scheduler and client dispatch delay. Closed-loop arrival begins immediately before the client operation. No response latency is invented for dropped arrivals. A p99 with fewer than 100 samples is an extreme observation, not a stable estimate; prefer thousands per category for comparisons.
- Open-loop arrivals do not wait for responses. An arrival with no idle client is dropped and counted as `generator_no_idle`, not a server rejection. Report timer/dispatcher lateness for every arrival as `scheduler_lag` and count arrivals at least one scheduled burst interval late. Backlog due to client caps and deadline misses due to scheduling are different signals. Sustained lateness, heavy generator CPU use, or client caps prevent claiming that the server saw the configured offered rate.
- Linux CPU ticks, sampled peak RSS and thread counts for the server and generator, and each process's lifetime RSS high-water mark, are separate fields. The 25 ms sampling can miss spikes; lifetime peaks include setup, and the generator's lifetime peak can include earlier trials. CPU ticks bracket the measured phase, including client setup and result aggregation. Look at the sample count before interpreting small runs. Checking collection overhead requires a build that actually turns off the counters; omitting the metrics file only tests the output path if counters are still updated.
- `metrics.json` is the original server output if emitted, including any phase timings, queue, byte, batch, sync, and compaction metrics that the server supports. Shutdown metrics may include prefill, warmup, and shutdown; never subtract assumed counts to fabricate measured-phase values. Use `--no-server-metrics` for binaries without the flag. Missing files, phase measurements, allocation/copying instrumentation, or OS counters are unavailable. The data directory byte count is logical size after orderly shutdown (not disk I/O and not peak size).

Set acceptance thresholds only after measuring a baseline on the target machine and before tuning comparisons. Record the load where a comparison changes conclusion, or state that no crossover was observed. Update only the matrix rows actually exercised.

## First recorded baseline (2026-12-02)

The original per-trial counters, environment, checks, and server metrics are retained in [results/baseline-751a9d76](results/baseline-751a9d76). They describe the captured source below, not an assumed later revision.

This is a snapshot of the blocking server, not a performance target for other hosts or the final integrated branch. Source capture `cap_01a236b78a91756a9d72a7a6785b2200`; SHA-256 of the sorted file-hash list for captured server source and storage notes: `751a9d76c59d20f6933c370d1630984e2479686e75aeef853d5e22952a8d9a90`. Release executable SHA-256: `e4e0dbb033ddcb08e0e4823ce27129b35f2f4475467004cfd75a85d2971a90eb`. The harness at `0cdda8cb0febe5ec978865c314dea6cb77064218` passed **20/20** scenarios against the fault-enabled build of the same capture. The driver preflight passed the model-backed history and orderly restart check; every measured trial below passed the per-trial checkpoint check. No injected faults ran in the timed binaries.

Host: Rust 1.91.1, Linux 6.1.189+ x86-64 orb, 8 visible 2.60 GHz Xeon CPUs, 16,392,016 kB reported RAM, ext4 `/dev/root`. The virtual device list showed `vda`; physical device and cgroup-v2 quota readings were unavailable. The server used opportunistic batching and sync before OK. Defaults included 128 connections, 128 queue slots, 64 MiB in-flight, 512 MiB each tenant/node logical quota, 8 GiB disk budget, 4 MiB batch, 64 MiB segment, 1 GiB compaction memory, and 256 MiB minimum reclaim. Only the compaction workload used 1 MiB segment and minimum reclaim limits.

All rows use seed 42, eight clients, and four sequential trials. Closed hot used 10,000 measured and 1,000 warmup operations. Open hot used 5,000 measured and 100 warmup operations, burst size 1. Closed compaction used 8,000 measured operations and no warmup. These settings can be applied to the command above with separate new output directories; open sets `--mode open --rate RATE`, and compaction uses the two budget flags listed in the profile table. Counts and latency ranges below are per trial. All these trials recorded zero definite rejections and zero uncertain outcomes.

| Workload | Completed / offered | Completed/s (median; range) | GET arrival p99 | SET arrival p99 |
|---|---:|---:|---:|---:|
| Closed hot | 10,000 / 10,000 | 14,795; 14,455–15,040 | 177–203 µs | 1.317–1.367 ms |
| Open hot, 1,000 offered/s | 5,000 / 5,000 | 1,000; about 1,000–1,000 | 305–327 µs | 1.030–1.176 ms |
| Open hot, 4,000 offered/s | 5,000 / 5,000 | 3,998; 3,997–3,998 | 331–358 µs | 1.201–1.391 ms |
| Open hot, 16,000 offered/s | 3,857–4,073 / 5,000 | 12,633; 12,317–12,996 | 277–313 µs | 1.301–1.378 ms |
| Closed compaction | 8,000 / 8,000 | 6,497; 6,401–6,600 | 231–244 µs | 3.037–3.275 ms |

At 16,000/s, the generator dropped 927–1,143 arrivals per trial and woke at least one interval late for roughly half of the scheduled arrivals. Response tails exclude unsent arrivals. This is not a measured server saturation point. The compaction cases each installed 14 replacements; the phase began with an empty log apart from nine small prefill writes and had no warmup. Multiple installs could not have happened only at shutdown because the writer drops staged compaction results once stopping. Peak measured log bytes were 2.38–2.44 MB, with 520,590 rewrite bytes per trial. This shows concurrent compaction, not that compaction is faster than a rewrite alternative.

Additional diagnostic runs exercised distinct inserts, read-heavy/write-heavy mixes, 1 MiB values, large overwrites, sparse and burst arrivals, slow readers, mostly idle sockets, and unavailable server metrics. With a 512-byte tenant quota, both 30-arrival trials recorded six completions and 24 definite quota rejections. With one deliberately slowed client, both 80-arrival burst trials recorded ten completions and 70 generator drops but no server rejections. Running two labels pointing to the same executable verified the `AB/BA` order; it was not an architecture comparison. Across 60 real-server trial rows, reply/drop accounting, percentile ordering, and the applied history/restart checks passed. No tuning threshold or winner has been set. Recheck the integrated revisions on the intended measurement host before drawing comparisons.

## Matched-experiment decision rules, set before the new comparisons

These rules follow the captured baseline above and apply to this experiment series only. They are not portable service-level targets. Keep the rules fixed while choosing among the new alternatives, and identify previously executed work (including A10) as historical rather than pre-registered under these rules.

1. **Correctness comes first.** Both arms must pass their row-specific expected checks on pinned sources. A confirmed counterexample is evidence about the alternative's contract, not permission to select a mode that loses durability, isolation, order, or another required guarantee. Show its timings only as a separately labeled cost of the weaker contract. Missing or inconclusive correctness or a missing decisive counter leaves the decision open.
2. **Require comparable load.** Use at least four paired trials per cell with `AB/BA/AB/BA`, seed 42, identical offered operations and common budgets. For ordinary timing, require zero transport failures and uncertain outcomes. For open-loop selection, both arms must lose at most **0.1%** of scheduled arrivals locally and have at most **1%** of arrivals one interval late or later in each trial. A cell that fails either is generator-limited for interpretation; increase generator capacity or lower the rate. Server rejection is separate: do not select an arm with more than **0.1 percentage point** additional server rejection at a matched rate. Intentional overload/rejection demonstrations are reported separately. Require at least **1,000** completed samples per arm per trial for a p99 used in selection; extend the run or mark that tail descriptive only.
3. **Require a material and repeated improvement.** Compute paired relative changes per cell and report their median and range. For the metric selected in advance, require at least **10%** more completed throughput in a capacity run, **15%** lower arrival p99 at a matched load, or **20%** less CPU per completed operation, peak RSS, or rewrite/retained bytes where that resource is the decision's purpose. The direction must agree in at least **3 of 4 pairs**. At a comparable normal load, neither successful operation's sufficiently sampled p99 may worsen by more than **5%**, nor throughput fall by more than **5%**, unless the matrix explicitly names that tradeoff and the result recommends only the constrained use case. Never treat open-loop throughput capped by offered rate as capacity. An unchanged loaded host and an A/A control must be checked before making a decision; if the A/A median exceeds half the claimed improvement, rerun before selecting.
4. **Report crossovers honestly.** Name adjacent measured eligible cells where a material benefit appears, is lost, or changes direction, without interpolating past observed loads. Otherwise report `not found`, the tested range, and any excluded generator-limited cells. Report per-arm variability and keep raw observations even when no decision can be made.

## Repeat the matched trials

Use Python 3.11 or newer. `plan` prints commands without running binaries. `run` requires a pinned source identity, the release timing binary, and the row's real correctness runner with fault-enabled binaries as needed. Correctness must return the expected arm verdicts before the first timing. An expected counterexample permits a separate timing of the weaker contract, never selection. Run one cell at a time on an otherwise idle measurement host; cells can also use an output root unique to that run.

```sh
python3 -B crates/bench/compare.py plan --row A04 --cell balanced-four-tenants
python3 -B crates/bench/compare.py run --row A03 --cell read-heavy-8 \
  --source "$source_pin" --server "$release_experiment" --compare "$row_validator" \
  --gate-arg=--baseline --gate-arg="$fault_server" \
  --gate-arg=--experiment --gate-arg="$fault_experiment" --output "$new_run"
```

The per-cell `paired.json` is a summary of `trials.tsv`, not a decision. Inspect the actual rejection and uncertain counts, verify sample size and the A/A noise floor, and use original server metrics for the row's deciding measure. Do not average a metric across different cells. A10 is already recorded in [the Tokio comparison](tokio-comparison.md); this runner does not rerun it.

### Same-binary controls on `6ad7092`

The integrated blocking server passed the independent fault validator (20/20). The same release executable under both labels then passed 24 alternating real-server trial restarts with no rejections, uncertain outcomes, transport errors or drops. With four pairs each, the median paired changes (second label versus first) were:

| Load | Throughput | GET arrival p99 | SET arrival p99 |
|---|---:|---:|---:|
| Closed hot, 24,000 operations | +0.61% | +2.94% | −5.29% |
| Open hot, 4,000/s, 8,000 operations | about 0% | −15.60% | −13.84% |

The open timer was at least one interval late on up to 75 of 8,000 arrivals. The paired p99 swings on identical binaries are large enough to rule out selecting an alternative from a small open-loop effect without a new A/A run. The third cell sent read-only RESP2 pipelines at depth 16 with three clients: all 1,037 GETs came back in each trial and each trial recorded 29,036 request bytes. That checks the path and final partial batches, not dispatch order or an alternative.

## Sweep the baseline's actual defaults separately

`defaults.py` varies one setting at a time on the same blocking-server executable. It pairs the default with half of that setting, then with twice the setting. The installed defaults are 128 connections, 128 write queue slots, 64 MiB in-flight, 1,024-byte SET keys, 1 MiB SET values, a 1 MiB + 2,048 byte request, 64-byte headers, 8 arguments, a 4 MiB batch, 64 MiB segments, 256 MiB minimum reclaim, 1 GiB compaction memory, 512 MiB each for tenant and node quotas, an 8 GiB disk budget, and a 5,000 ms request deadline. The runner writes every setting explicitly. Leave the source defaults untouched unless matched evidence identifies a change worth making.

```sh
python3 -B crates/bench/defaults.py plan
python3 -B crates/bench/defaults.py run --axis inflight --source "$(git rev-parse HEAD)" \
  --evidence "$root/validation.txt" --output "$root/default-studies"
```

Read configured values and exercised boundaries separately:

| Interaction | What the timing can show | What needs a separate boundary check |
|---|---|---|
| Connections and queue count | The queue sweep uses 320 writers and **overrides the connection cap to 384 in both arms**. One mostly-idle control loads 56 total sockets for all three settings; a separate cell uses 128 sockets at the default and above it. | With 128 sequential sockets and one SET executing, at most 127 SETs can be queued. Pause one write and override the connection cap to at least 130 to admit exactly 128 queued SETs, then inspect rejection of the next SET. |
| In-flight bytes and queue count | The 1 MiB writer sweeps use 64 and 112 clients with the normal 128-slot queue and connection cap. Compare peak reserved bytes, BUSY replies, and transport or uncertain counts; these are overload diagnostics when rejections occur. | Around 63 full requests fit into 64 MiB: command and key bodies also take reservation bytes. A paused writer and a rejected next value header, before the body is sent, distinguish byte admission from a full queue. |
| Key, value, request, header and arguments | Timing small legal frames with different configured bounds is a control, not evidence those bounds were hit. Several settings do not affect the cost of this workload. | Test the cap and cap + 1 for each parser boundary. `--max-key-bytes` and `--max-value-bytes` bound new SETs. Since `6073dee`, GET uses the fixed 1 MiB format key cap and can still read historical keys above a lowered SET cap. GET remains subject to request, deadline and in-flight limits. |
| Batch, segment, minimum reclaim and compaction memory | Sweep small and large records and overwrite traffic; distinguish batch record/byte high-water marks, actual segment rotation, and installed compactions. Ordinary workloads can remain below configured memory or reclaim bounds. | A scaled 8 MiB budget demonstrates a policy path only, not the real 1 GiB compaction memory or 8 GiB disk default. Verify the actual pressure and refused or deferred work, not just the configured budget. |
| Tenant, node, disk and deadline | Single-tenant quota sweeps raise the other overlapping logical quota. Distinct inserts grow live bytes; overwrites grow encoded disk bytes without proportional live growth. Delayed reading is not proof of a blocked socket. | Check cap and cap + 1 with the competing bound controlled, and use a blocked or incomplete socket to observe the deadline. Large true-scale timing axes require `--allow-large` and disposable storage; run them separately. |

Timing cell histories and restart checks do not replace these exact cases. Record any exact case as a separate correctness result and mark missing measurements unavailable.

### Admission observations on `6073dee`

The pinned fault-enabled blocking server passed all 20 validator scenarios. Independent paused-writer checks found:

- **128 connections, default queue:** 128 SETs were admitted (one executing, 127 queued). Connection 129 did not reach request admission. The server acknowledged all admitted SETs after release. The restart spot check found admitted keys and not the extra key.
- **130 connections, default queue:** with only the connection cap overridden, 129 SETs were admitted (one executing, 128 queued). SET 130 returned `BUSY`, did not emit a queue admission event, and its key was absent after restart.
- **64 MiB, default connections and queue:** 63 pending SETs with 1 MiB values were admitted. The next SET returned `BUSY` on the value header before its value body was sent, and its key was absent after restart. This proves byte admission bound before the queue in this fixture, not that all 64 MiB were used by payload alone.
- **SET key cap:** at the 1,024-byte default, a 1,024-byte key was acknowledged and a 1,025-byte declaration rejected. After writing the larger key under a 2,048-byte SET cap, both historical values were readable after restart with a 512-byte SET cap; a new 1,024-byte SET was rejected.

The no-fault 320-writer queue sweep with 384 allowed connections offered 12,000 SETs per trial. A 64-slot queue returned 9,038–9,253 definite rejections; the 128-slot reference returned 5,804–7,612 across the two paired cells; 256 slots returned 1,954–2,340. There were no transport errors. This is intentional overload, not an ordinary-load result or a reason by itself to raise the default.

At 112 active clients writing 1 MiB each, the 64 MiB reference returned 250–265 definite rejections and 206–225 transport failures per 1,024 offered operations across both paired cells. At 32 MiB there were 409–435 definite rejections and 335–364 transport failures; at 128 MiB both counts fell to zero and the shutdown high-water metric reached 117,441,856 reserved bytes. The larger budget also increased measured server RSS and SET p99 in the same pair. An early `BUSY` can close a socket while a full-body sender is still writing; do not relabel the recorded transport failures as definite rejections. The controlled header-only check above separates this from a full writer queue. No default change was selected.

### Other default settings

The initial study on `6073dee` ran 45 paired load cells, 360 trials, with passing driver history and restart checks. These are sensitivity measurements, not evidence that every configured limit bound in every cell. Builds and short correctness checks overlapped some later cells; do not select a performance default from this set. The separate admission, key, and parser correctness checks passed again on the recovered-active-sync build at `66cc0b3` (including exact and next-byte header, SET value, GET format key, and request size). The request-size test used an unsupported command to reach the limit: normal GET and SET frames fit under the default request ceiling with their other defaults unchanged.

| Study | Result across four pairs per setting |
|---|---|
| Mostly idle sockets, parser bounds | The 56-socket control completed all 3,000 requests per trial; the scheduler exceeded the late-arrival threshold in at least one trial in each pair of settings. Ordinary legal requests do not locate parser boundaries. |
| Batch bytes at 2/4/8 MiB | On 32 large-value writers, the largest batch was 1,835,239 B at 2 MiB, 3,932,655 B at 4 MiB, and 7,340,956–7,865,310 B at 8 MiB. All 1,200 operations completed in every trial. The small-record control stayed below 10 KiB per batch. |
| Segment and reclaim | With 64 KiB overwrites, 32 MiB segments gave one install per trial, 64 MiB gave zero or one, and 128 MiB gave zero under this load. With 128 KiB overwrites and minimum reclaim at 128/256/512 MiB, there were respectively 6/3/1 installs per trial. Peak logical log bytes rose from 317–331 MB to 519–533 MB to 862–909 MB. |
| Tenant or node quota at 256/512/1,024 MiB | Raising the other quota to 2 GiB isolated the varied bound. Of 4,600 distinct 256 KiB inserts, exactly 1,022/2,046/4,094 completed after reserving the benchmark checkpoint; the rest were definite quota rejections. The separate overwrite control completed all 1,000 under each tenant cap. |
| I/O deadline at 2.5/5/10 s | The 20 ms delayed-reader control completed all 600 operations at each setting. In the 3.5 s delayed-reader test, every 2.5 s trial had one unresolved transport failure in 16 operations; all default and 10 s trials completed. This is not a precise latency tail or exact deadline test. |
| Scaled 4/8/16 MiB policies | The disk control remained below 2.5 MB peak and completed 14 compactions at all three settings: the disk cap did not bind. In the separate memory-pressure control, 4 MiB installed zero compactions versus 9–11 at 8 MiB and 10 at 16 MiB. These are scaled observations only. |

### Actual 128-socket load on `66cc0b3`

Compared connection limits of 128 and 256 with eight active clients and 120 real idle sockets. Each of four pairs offered 3,000 requests per arm at 1,000 scheduled arrivals/s after 100 warmup requests. Both arms used the default 5 s server I/O deadline. All eight restarts passed; both arms sampled 131 server threads. At 128, all 12,000 requests completed; at 256, five of 12,000 were not sent because no client was idle. A single trial dropped four of 3,000 (0.133%), beyond the selection threshold. Neither arm recorded a server refusal or a transport error. The +17.5% paired median GET arrival p99 at 256 is descriptive: the cell is generator-limited, and the workload used the same number of sockets in both arms. This does not justify a connection-default change.

### Full-size disk and compaction limits on `66cc0b3`

These are bound checks, not default selection trials. Each axis ran twice in opposite order on one idle host, with the same fault-free server and passing baseline validation. To reach the 4/8/16 GiB logical disk limits independently of reclaim, the test raised minimum reclaim to 32 GiB and offered 17,000 one-MiB overwrites on eight clients. Only the disk budget changed. Prefill consumed two additional log records before measurement. Each arm reached its configured cap without a transport error and passed warm-cache replay and the acknowledged checkpoint.

| Disk budget | Measured SETs completed / refused per trial | Peak logical log bytes (approximately) |
| --- | ---: | ---: |
| 4 GiB | 4,093 / 12,907 | 4,294,055,000 |
| 8 GiB | 8,189 / 8,811 | 8,589,159,000 |
| 16 GiB | 16,381 / 619 | 17,179,368,000 |

`DISK_LIMIT` was the only refusal. No compaction installed. This is logical budget pressure, not a physical disk-full test or a workload with normal reclamation. Warm-cache readiness took about 11 s at 4 GiB, 23 s at 8 GiB and 53–56 s at 16 GiB. The original 10 s harness stopped after the first 4 GiB load, before emitting a valid trial row. The complete timing record preserves the exact scratch change that raised only readiness to 240 s; the reproducible large-axis runner now requests the same wait explicitly. In a separate 4,200-request check with `--startup-timeout-ms 240000`, the new readiness path completed the 4 GiB replay in 11.36 s and read the acknowledged checkpoint. That check reused the existing correctness evidence rather than running a new history preflight; its separate driver patch is saved with the results.

For the memory limit, prefill 9,216 × 128 KiB (1.125 GiB of live values) and raise both logical live quotas to 3 GiB. All arms use the normal 8 GiB disk budget and 256 MiB minimum reclaim. A first fast closed-loop run completed 26,000 overwrites in each trial but produced zero installed rewrites even at 2 GiB. It is not evidence that the memory limit was the deciding factor. The paced check gives the background worker more time with the same data and offered requests.

In the paced check all eight clients waited 20 ms before reading each reply. Each of the six trials completed all 26,000 overwrites, returned no refusals or uncertain results, and passed the restart checkpoint. The arms varied only the compaction-memory budget:

| Compaction memory | Attempts per trial | Installed rewrites in the two trials | Peak logical log bytes |
| --- | ---: | ---: | ---: |
| 0.5 GiB | 44 | 0, 0 | 4.62 GB both times |
| 1 GiB | 24 | 0, 0 | 4.62 GB both times |
| 2 GiB | 15 | 1, 2 | 4.37–4.50 GB |

Each installed rewrite wrote 1,208,394,809 bytes. The lower arms had enough disk room for that output, and there were zero disk-limit or compaction-no-space reports. This demonstrates that the configured memory budget mattered on this workload. It does not locate the cutoff to the byte, measure the compactor's memory separately, or establish that increasing the default is worthwhile. Process RSS includes the live store and the whole server. No default changed.

Raw records and reproduction scripts: [initial default sensitivity studies](results/defaults-6073dee/raw.tar.gz) and [actual-scale studies](results/defaults-66cc0b3/raw.tar.gz). The latter preserves the incomplete first disk trial and the inconclusive fast memory control as well as the successful counterordered reruns. Do not count incomplete rows as passed trials or use the overlapping-build sensitivity timings to choose defaults.

## Instrumentation overhead on the integrated server

The [counter-disabled control](instrumentation-overhead.md) ran 64 alternating trials on server source `66cc0b3`, with 840,192 successful operations per build. Removing observation counters and timers produced no repeatable throughput, CPU or p99 improvement in four closed-loop workloads. Enforcement accounting and durability remained enabled. This supports retaining the counters for these measurements; it does not establish zero overhead or generalize to saturation, compaction or other hosts. The linked record includes the reproducible source patch and all raw trials.
