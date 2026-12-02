# Blocking TCP versus Tokio TCP

> Historical comparison. Both TCP servers remain operational, but the benchmark drivers and fault hooks were retired. Their source is at [8680a87](https://github.com/hmemcpy/kv-store/commit/8680a87e253833354852798b693e5565fdb6b9a9). Reproduce measurements using their recorded revisions; see [validation.md](validation.md) for current checks.

`kv-tokio-server` is an experimental network front end for the same storage engine as `kv-server`. It does not change the writer queue, durability rule, file format, recovery, or compaction. Each connection runs one command at a time. Tokio waits for socket readiness and for the writer's SET reply without dedicating an operating system thread to each connection. A dropped reply does not cancel an admitted write.

Both front ends share CLI validation, RESP decoding and framing, byte reservations, admission events, and storage metrics. Tokio schedules bounded connection tasks on its default worker pool and keeps a separate stdin monitor. Shutdown closes admission through the engine, wakes tasks still reading, and lets admitted SETs finish before the writer joins. Both front ends use one deadline per request and one per reply, with no deadline on the writer's SET result. Fault-enabled runs can write synchronous event logs from request handlers; timed runs disable fault injection.

The prediction is that Tokio needs fewer threads and less memory as the number of idle or stalled connections rises. At low connection counts, that benefit may not outweigh async scheduling overhead. Active writes still share the same writer, so changing TCP scheduling alone should not remove disk synchronization as a capacity limit.

## Check correctness before comparing performance

Build both servers with fault injection and run the same complete subprocess suite against each binary. Use release binaries without fault injection for measurements. Keep the data directory, seed, arrival schedule, quotas, thread availability, and disk behavior comparable. Use fresh data directories for each trial.

```sh
fault=.amp/in/orb-backup/a10-fault-target
cargo build --locked --release --features fault-injection --target-dir "$fault" \
  -p kv-store -p kv-tokio-server -p kv-validation
"$fault/release/kv-validate" --server "$fault/release/kv-server"
"$fault/release/kv-validate" --server "$fault/release/kv-tokio-server"
cargo build --locked --release -p kv-store -p kv-tokio-server -p kv-bench
```

Both release binaries passed all 20 scenarios. The suite includes connection and in-flight limits, read and write deadlines, visibility during paused sync, SET/GET ordering on one connection, lost replies, shutdown and recovery, and injected storage failures. Its slow-reader case starts sending a 16 MiB value to a client that does not read it. The peer can overwrite that value, the stalled reply times out and frees its slot, and the stalled client's pipelined SET never executes. Process-kill tests do not establish power-loss durability. Workspace formatting, compiler, Clippy (`-D warnings`), and all-feature test gates passed on the combined source, with 29 tests including 5 compile-fail checks.

## Reproduce the matched sweep

Use the same shared core revision in both binaries. All runs use seed 42, four trials per variant with alternating order, a cap of 512 connections and a 30 s server I/O timeout. Other server settings are the shared defaults, including 128 queue slots, 64 MiB in-flight bytes, 512 MiB tenant and node limits, an 8 GiB log budget, and a 4 MiB batch cap. The driver uses fresh data directories, verifies a short history before each sweep, and verifies an acknowledged value after each trial's orderly restart.

```bash
# Set $out to an existing parent directory and $evidence to the passing validation log.
bench=target/release/kv-bench
common=(--profile release --trials 4 --seed 42 --evidence "$evidence"
  --variant blocking target/release/kv-server "$core_revision" sync-before-ok
  --variant tokio target/release/kv-tokio-server "$core_revision+$tokio_revision" sync-before-ok
  --server-arg --max-connections --server-arg 512
  --server-arg --io-timeout-ms --server-arg 30000)
for n in 0 32 128; do
  "$bench" "${common[@]}" --output "$out/idle-$n" --workload hot \
    --mode open --clients 1 --idle-clients "$n" --rate 100 --ops 400 --warmup 0
done
for n in 1 8 32; do
  "$bench" "${common[@]}" --output "$out/active-$n" --workload hot \
    --mode closed --clients "$n" --ops 10000 --warmup 1000
done
for n in 8 32; do
  "$bench" "${common[@]}" --output "$out/slow-$n" --workload slow-readers \
    --mode open --clients "$n" --slow-clients 2 --slow-ms 100 \
    --rate 400 --ops 1200 --warmup 100
done
"$bench" "${common[@]}" --output "$out/no-delay-32" --workload slow-readers \
  --mode open --clients 32 --slow-clients 0 --rate 400 --ops 1200 --warmup 100
```

## Results

The run used Rust 1.91.1, Tokio 1.54.1, Linux 6.1.189+ (x86-64), eight visible 2.60 GHz Xeon CPUs and about 16 GiB RAM. The data directory was on ext4 on a virtual disk. Physical disk details and cgroup limits could not be verified. The pinned inputs were:

- Shared core archive SHA-256: `8274d81ace2f85366348d467554d52290cb9c2f4111549bf0da48af8c180a7c1`.
- Tokio transport: [448104e](https://github.com/hmemcpy/kv-store/commit/448104e851b6c32f4c73d4708c2fcafd39340604).
- Validator: [0cdda8c](https://github.com/hmemcpy/kv-store/commit/0cdda8cb0febe5ec978865c314dea6cb77064218).
- Benchmark driver archive SHA-256: `3f0b9e143c49e28381996dc82b12fe83cafa4973cea834d79a3097614bee8a96`.

All 72 trials passed the restart check, and all 18 history checks passed. Of 278,400 offered operations, the clients skipped 32 open-loop arrivals because no client was free. All 278,368 dispatched operations succeeded: no server rejection, unknown result, or transport error. The generator was at least one interval late 108 times. No timed trial ran compaction. The release binary without fault injection rejected `--control-dir` and did not create a data directory.

Cells show **blocking / Tokio**. Rates, p99s, sampled peak resident memory (RSS), and process CPU ticks are medians across four trials. Arrival latency includes client scheduling and the deliberate slow-reader delay; one CPU tick is 10 ms. Resource samples include client setup and teardown.

| Load | Completed/s | GET p99 (ms) | SET p99 (ms) | Peak threads | Peak RSS (MiB) | CPU ticks | Client drops (total) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 probe, no idle sockets | 100.1 / 100.2 | 0.59 / 0.46 | 1.69 / 1.76 | 4 / 11 | 1.33 / 1.41 | 10 / 20 | 4 / 0 |
| 1 probe + 32 idle | 100.2 / 99.9 | 0.47 / 0.48 | 1.78 / 3.02 | 36 / 11 | 2.95 / 3.14 | 10.5 / 21.5 | 2 / 5 |
| 1 probe + 128 idle | 100.2 / 100.1 | 0.55 / 0.58 | 2.94 / 1.93 | 132 / 11 | 3.91 / 3.54 | 15.5 / 27 | 1 / 3 |
| Hot, 1 active | 2,952 / 2,793 | 0.14 / 0.15 | 0.97 / 1.01 | 4 / 11 | 1.34 / 1.44 | 88 / 123 | 0 / 0 |
| Hot, 8 active | 12,604 / 14,267 | 0.22 / 0.23 | 1.73 / 1.70 | 11 / 11 | 1.44 / 1.38 | 65 / 73 | 0 / 0 |
| Hot, 32 active | 47,139 / 48,403 | 0.17 / 0.23 | 1.81 / 1.53 | 35 / 11 | 3.16 / 3.13 | 32.5 / 39 | 0 / 0 |
| 1 MiB values, 8 active (2 delayed) | 394.6 / 394.8 | 100.68 / 100.67 | 100.68 / 100.71 | 11 / 11 | 13.25 / 12.38 | 67 / 69.5 | 12 / 5 |
| 1 MiB values, 32 active (2 delayed) | 393.7 / 400.1 | 100.65 / 100.62 | 100.76 / 100.74 | 35 / 11 | 34.20 / 14.72 | 67.5 / 70.5 | 0 / 0 |
| 1 MiB values, 32 active (no delay) | 400.1 / 400.1 | 1.63 / 0.97 | 13.77 / 10.68 | 35 / 11 | 34.15 / 13.11 | 65.5 / 69.5 | 0 / 0 |

**What changed.** Thread counts tied at eight active connections and diverged above that. At 128 idle sockets, Tokio had about one twelfth as many threads, but the RSS ranges overlapped (3.47–4.16 versus 3.42–3.91 MiB) and Tokio used more CPU in this transport implementation. Fewer threads did not imply a large idle RSS or CPU win.

**What did not change.** Tokio's median hot throughput trailed at one connection and led at eight and 32. The ranges overlapped at all three counts, so this does not establish a throughput crossover. At 32, blocking ranged 43,111–51,981 ops/s versus Tokio at 41,783–50,783. The 32-client trials were short (9–11 resource samples), and GET and SET tails favored different variants. Treat the rates as results for this client and machine, not a server capacity limit.

**Slow readers.** At 32 clients, peak RSS was 33.17–35.15 MiB for blocking and 12.72–15.50 MiB for Tokio. The no-delay control also showed a large gap, so the slow sockets alone do not explain it. A 1 MiB reply can fit in kernel buffers. The 100 ms client delay dominated the GET tail, and only 69–70 measured SETs per variant/trial make the SET p99 a near-maximum observation. The separate 16 MiB test verifies actual socket backpressure and slot release; these timings do not measure old-value retention or isolate its causes.

Keep blocking as the reference for small connection counts. Tokio is a credible option when many sockets must stay open or thread count is a constraint. Retest on the intended host before choosing a default or setting a performance target. The [raw records](results/a10-6ad7092/) include p50/p95/p99, trial ranges, counts, resource samples, server metrics, history and restart evidence, and exact commands and binary hashes. Their absolute paths describe the original measurement orb. `run-a10.sh` is the captured original invocation; the commands above work from the current repository with fresh output paths.

## Independent coordinator checks

The integrated source at [6ad7092](https://github.com/hmemcpy/kv-store/commit/6ad709238830ed93f161b5e16146a2d0dc1068cb) contains the same Tokio source byte for byte. Its full `scripts/check.sh` and GitHub validation job passed. The coordinator independently recomputed the table's highlighted medians and audited all 72 trial records: alternating order, successful restart checks, offered/dispatched/completed accounting, and zero rejected, uncertain, or failed dispatched operations. The 18 saved history gates are short normal-path checks, not histories of every timed operation.

A separate release-build rerun on the integrated revision used two alternating trials per variant, 128 idle sockets, one active client, 100 offered operations/s, and 200 operations per trial. All 800 operations completed, all four restart checks passed, and peak threads were again 132 versus 11. The [rerun records](results/a10-6ad7092/coordinator-idle128/) include the exact arguments and host information. This confirms the thread-count result; it does not expand the throughput claim.

Independent sustained-write stress then killed each current debug server 12 times during eight concurrent writers and frequent rotation/compaction. Two restarts per kill preserved acknowledged-or-later submitted binary values: 11,230 acknowledged writes for blocking and 11,245 for Tokio, with 1,344 recovered-value checks per server. This is process-crash evidence with the OS cache intact, not a physical power-loss test.
