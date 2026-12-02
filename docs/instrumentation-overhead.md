# Instrumentation overhead control

> Historical measurements. Benchmark drivers were retired and remain at [8680a87](https://github.com/hmemcpy/kv-store/commit/8680a87e253833354852798b693e5565fdb6b9a9). Use the exact revisions and patch below for reproduction; these numbers do not measure the cleaned code.

**Removing observation counters and timers produced no repeatable speedup in these four closed-loop workloads.** Keep the current instrumentation for attribution. This result does not show zero overhead, bound its worst case, or predict deployment performance.

Both blocking servers used `66cc0b3d383eaf363d87e12bb8034ff2e39a841f`; the driver used `1490e47bd7f8df64f04e28d936d595c4ee007c59`. The isolated control patch removes observation atomics, high-water marks and measurement clocks. It preserves real in-flight byte accounting, quotas, deadlines, queues, locks, reference counts and storage syncs. Both timed binaries omit the metrics-file option, so this measures removal of recording work rather than just JSON output. The control is not a supported server mode.

## Method and results

The control passed the Rust gates and all 20 common subprocess scenarios before timing. Each workload used eight alternating pairs, eight clients, seed 42, warmup and fresh data per trial. There were 64 measured trials and 840,192 successful operations per build, with zero rejections, unknown outcomes, generator drops or transport errors. Every short history gate and per-trial restart checkpoint passed. The coordinator checked patch applicability and its enforcement boundaries, then independently recomputed request counts, alternating order, percentile order and paired changes from the raw records.

Figures below are percentage changes with instrumentation removed: median paired change (minimum to maximum pair). Negative throughput is slower; negative CPU means fewer server CPU ticks for the same completed work. These observed ranges are not confidence intervals.

| Workload | Throughput change | Server CPU change |
| --- | ---: | ---: |
| Hot key, 24,000 operations/trial | −0.71% (−6.12 to +1.65) | +1.56% (−2.96 to +5.56) |
| Read-heavy, 60,000 operations/trial | −3.70% (−15.78 to +9.66) | −0.85% (−9.45 to +13.48) |
| Write-heavy, 20,000 operations/trial | −1.43% (−8.06 to +6.00) | −0.03% (−5.97 to +8.33) |
| 1 MiB overwrites, 1,024 operations/trial | −1.80% (−20.01 to +10.30) | +0.94% (−3.27 to +4.78) |

GET and SET p99 paired ranges also crossed zero in every workload. Tail variation was large: the read-heavy SET p99 change ranged from −19.55% to +249.62%. A small median change cannot establish a benefit against that variability. No crossover was established.

## What this does and does not isolate

The experiment removes observation work and also changes object sizes and cache layout. It does not estimate the cost of one counter or clock call. External client timing and resource sampling remain identical in both arms. The operational batch-deadline clock remains; the control does not remove timekeeping required by the program.

The host used Rust 1.91.1, Linux x86-64, virtual ext4 storage and 100 Hz CPU accounting. CPU samples have 10 ms resolution. These are short, closed-loop runs, not open-loop saturation tests. The large-value case used a shared 2 GiB segment limit to exclude rotation and compaction. This does not measure observer overhead during compaction, at higher concurrency or in Tokio. No physical power-loss claim follows from restart checks.

## Reproduce and inspect

The [evidence archive](results/instrumentation-1490e47/raw.tar.gz) includes reproduction commands, the control patch, source and executable hashes, Rust and validator logs, exact workload commands, raw trials, summaries and diagnostic probes. Extract it and follow `instrumentation-evidence/README.md`. Its SHA-256 is `fea42efeee9d61bb0b2358e87935c050f4061a78e91d97fb07fce13924c2c210`; the enclosed patch hash is `460fa0f099899107f518e111ddfd0a6b47f46a9316c1e0a7cd46f519784c133d`.

The diagnostic metrics output confirms that the control keeps enforcement accounting but disables observations. The saved machine-code inspection confirms that its sync path still calls `File::sync_data` while observation clocks and atomic updates are absent. No production source was changed for this experiment.
