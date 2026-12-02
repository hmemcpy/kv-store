# Run full-request-path benchmarks

`kv-bench` drives real subprocesses over loopback TCP. It records per-trial latency distributions and counts, but does not establish correctness or choose an architecture. See [the comparison record](comparison-matrix.md) for the 28 experiments and their status.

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

## Instrumentation overhead on the integrated server

The [counter-disabled control](instrumentation-overhead.md) ran 64 alternating trials on server source `66cc0b3`, with 840,192 successful operations per build. Removing observation counters and timers produced no repeatable throughput, CPU or p99 improvement in four closed-loop workloads. Enforcement accounting and durability remained enabled. This supports retaining the counters for these measurements; it does not establish zero overhead or generalize to saturation, compaction or other hosts. The linked record includes the reproducible source patch and all raw trials.
