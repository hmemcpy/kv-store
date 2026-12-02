# Immutability pass

> Historical measurements; the boxed payload representation remains operational. Retired benchmark drivers are available at [8680a87](https://github.com/hmemcpy/kv-store/commit/8680a87e253833354852798b693e5565fdb6b9a9). Reproduce results with their recorded revisions, not current binaries.

**Use fixed-length storage for completed keys and values; retain mutation where the store must track changing state.** `Key` and `Value` now use `Box<[u8]>`. This makes their representation smaller and removes unused growth capacity. The public API was already read-only; this is not a new consistency or deep-immutability guarantee.

The measured benefit is about 6% lower sampled peak server memory for 65,536 small entries. There is no reliable general speedup. A possible hot-key slowdown in the first run did not survive longer runs and identical-binary controls. These results justify the small representation change, not a rewrite around immutable maps.

## Freeze payloads after construction

Public constructors still accept `Vec<u8>`, check length, then call `into_boxed_slice()`. Empty and arbitrary binary bytes remain valid. Constructors retain the 1 MiB key and 64 MiB value hard limits; the ordinary SET policy still defaults to 1 KiB keys and 1 MiB values. Recovery must continue reading existing records after admission limits decrease. No wire format, disk format, durability ordering, quota or default changed.

`Box<[u8]>` has fixed length but permits byte mutation through exclusive access. Our wrappers expose only `&[u8]`, and `Arc<Value>` continues sharing values with readers after an overwrite. The parser and replay reader still fill mutable buffers before constructing the completed payload. Converting a vector with spare capacity may shrink/reallocate it; construction is not universally zero-copy.

Measured with safe `size_of` on Rust 1.91.1, Linux x86-64:

| Representation | Key | Value | `(Key, Arc<Value>)` | Command | `Arc<Value>` |
| --- | ---: | ---: | ---: | ---: | ---: |
| Both vectors | 24 B | 24 B | 32 B | 48 B | 8 B |
| Boxed key only | 16 B | 24 B | 24 B | 40 B | 8 B |
| Boxed key and value | 16 B | 16 B | 24 B | 32 B | 8 B |

These are type layouts, not total allocation sizes or a stable Rust ABI. The entry tuple omits HashMap spare buckets/control bytes, payload allocations and allocator overhead. At 65,536 live entries, the eight-byte smaller entry tuple alone represents 512 KiB less live-entry metadata; actual memory also depends on unused capacity and allocation classes.

| Small-entry comparison | Baseline → candidate peak RSS, median | Paired change, median [min, max] |
| --- | ---: | ---: |
| Both boxed vs both vectors | 15,926 → 14,998 KiB | −5.8% [−5.9%, −5.7%] |
| Key only vs both vectors | 15,890 → 14,848 KiB | −6.6% [−6.9%, −6.2%] |
| Identical vector binary on both sides | 15,964 → 15,952 KiB | −0.1% [−1.0%, +1.6%] |

Boxing keys alone reproduced the memory benefit. These separate matched comparisons do not establish an additional RSS benefit from boxing values. We keep the latter for its fixed length and smaller `Value`/`Command` layout, not an invented heap saving. Small working sets sometimes used more sampled memory: read-heavy was +4.0% and the initial 64-client hot case +3.3%. The longer hot case was −0.1%. Do not generalize the small-entry result to every workload.

## Keep state changes explicit and locally owned

| Area | Current ownership and mutation | Decision |
| --- | --- | --- |
| Completed payloads, `lib.rs` | Private byte wrappers; callers cannot mutate bytes or grow them | Changed the backing storage to boxed slices; retain shared values |
| Configuration and tenant registry, `engine.rs` / `support.rs` | Built during startup; configuration shared through `Arc<Config>`, registry read thereafter | Already read-only during service; changing container types has no measured benefit |
| Decoder and recovery buffers, `resp.rs` / `format.rs` | One owner fills bytes incrementally or reads a known-length record | Retain local mutation; freeze completed payloads at the checked constructor |
| Live indexes, `map.rs` | One writer publishes updates; readers briefly take a tenant read lock | Retain the mutable HashMap and RwLock; release the lock before network output |
| Writer, `writer.rs` | One owner advances the active log, quotas, manifest and compaction state | Retain mutation; immutable copies would not remove sequencing or disk I/O |
| Compaction input, `writer.rs` | A sealed prefix is already shared as `Arc<[Sealed]>`; the worker uses a private replay map | Keep the immutable input and local mutable work; the writer alone installs manifests |
| Admission and reservations, `engine.rs` / `support.rs` | A mutex coordinates stopping/admission; atomics enforce byte limits and release charges | Retain synchronization; these counters are correctness state, not disposable observations |
| Publication ownership, `writer::publish` | Replaces a prepared key with an empty key to move it into the map while retaining its reply and reservation | Candidate for a separate consume-by-value refactor; not changed in this pass apart from the empty boxed placeholder |

The last row is the next useful simplification to examine. A publication stage could consume prepared jobs and return their pending completions. It must preserve grouped/coalesced assignments, partial publication failures, reservation lifetimes and exactly one completion per accepted job. We have not implemented or measured that refactor, and will not call it a performance improvement in advance.

The existing [snapshot experiment](core-sweeps.md) supplies a reason not to replace the live index casually: at 4,096 keys it raised GET/SET p99 by 78%/131% and CPU by 43%, despite shortening the lookup phase. Those are historical results, not new boxed-payload timings. It copies whole HashMaps while sharing values; it says nothing decisive about persistent trees that share unchanged index nodes.

Direct `Arc<[u8]>` is also unmeasured. It could combine the value bytes and reference-count header into one allocation, but converting the received vector would require moving its bytes into that allocation. Its shared handle also carries a slice length, unlike the thin `Arc<Value>` handle. That is a different copying/layout tradeoff, not an automatic improvement over this change.

## Timings do not establish a general speedup

Each number below is the median of four paired percentage changes, followed by the minimum and maximum. Positive throughput is better; positive latency is worse. Never substitute the ratio of the two unpaired medians: they can differ substantially. The driver and server share the same orb, so these are closed-loop comparisons, not capacity estimates.

| Workload: boxed key and value vs vectors | Completed throughput | GET p99 | SET p99 |
| --- | ---: | ---: | ---: |
| 65,536 distinct small inserts, 32 clients | −3.3% [−11.0, +5.5] | No GETs | +6.4% [−22.6, +27.8] |
| Read-heavy, 32 clients | +1.8% [−6.1, +6.8] | +1.7% [−17.8, +24.0] | −9.5% [−19.4, +22.5] |
| One hot-key client | +0.9% [−3.1, +23.1] | −3.7% [−19.2, +0.8] | −13.3% [−25.8, +4.1] |
| 64 hot-key clients, initial 24,000 operations | −11.1% [−11.9, +6.3] | +5.4% [−12.8, +9.6] | +15.4% [+3.3, +30.0] |
| 1 MiB overwrites, eight clients | +0.8% [−29.1, +5.1] | +10.8% [−9.1, +87.5], descriptive only | −8.4% [−33.5, +111.4] |
| Compaction, eight clients | +2.7% [−2.2, +26.0] | −5.2% [−8.3, −1.6] | −4.0% [−34.0, +0.2] |
| 64 hot-key clients, follow-up 240,000 operations | −2.6% [−7.2, +11.0] | +2.6% [−8.2, +9.4] | −0.4% [−21.9, +10.8] |

The large-value workload had only 299 GET samples per trial, below the 1,000-sample selection floor. Every other measured GET/SET category met that floor; distinct inserts have no GET category. The compaction cell installed 21 compactions per process and counted 1,305–1,553 foreground SETs while a compaction was active. The large-value cell's matched 2 GiB segment setting also started a background rewrite, but none was installed before shutdown; it is not an isolated constructor-cost benchmark.

The initial hot-key result triggered additional checks rather than being discarded:

| Identical vector-binary control | Throughput change | GET p99 change | SET p99 change |
| --- | ---: | ---: | ---: |
| Small distinct inserts | +1.3% [−7.2, +7.1] | No GETs | +0.3% [−3.0, +8.1] |
| 64 hot clients, 24,000 operations | −4.3% [−15.7, +9.5] | +7.1% [−26.5, +16.6] | +16.1% [−9.0, +117.6] |
| 64 hot clients, 240,000 operations | −3.8% [−9.8, +9.4] | +6.8% [−6.0, +18.7] | +5.3% [−18.4, +29.4] |

The short control reproduced the direction and size of the SET-tail increase. The longer changed-code comparison did not reproduce the throughput or SET-tail regression. This does not prove exact runtime neutrality; it leaves no established large regression in this evidence. Key-only distinct inserts changed throughput +1.7% [−13.7, +17.3] and SET p99 +5.1% [−26.7, +19.3], also not a reliable speed benefit.

CPU ticks did not show a reliable general saving. Paired medians for the six initial changed-code workloads were +0.6%, +5.5%, +1.5%, +8.2%, +5.2% and −1.9%, respectively; the longer hot case was +2.8% against +4.6% in its control. Complete paired ranges, absolute medians, RSS, CPU and warm-cache restart times for every cell are in `summary.json` and `summary.txt` in the evidence archive. Short trials, 100 Hz CPU accounting and host variation limit small-effect conclusions. Warm-cache restart varied even between identical binaries; it is not evidence of a durable recovery speedup or slowdown here.

## Validation and reproduction

Base source: [245e10e](https://github.com/hmemcpy/kv-store/commit/245e10efb9b06384754c577f11cb5ec4272188f4). The archived `boxed.patch` and `key.patch` identify the two candidates; source and binary SHA-256 files identify what was tested. All timed binaries used the same Rust 1.91.1 release profile, locked dependencies and no features. The original `kv-bench` driver was unchanged. No builds ran concurrently with timing trials.

The full `bash scripts/check.sh` passed in the orb after implementation: formatting, compilation, Clippy, tests with/without features, five compile-fail examples, both 20-scenario TCP suites, 28 baseline comparison passes, 15 equivalent alternatives and 16 expected weaker-contract examples. Optional certificate authentication remains deferred. The new public-interface test covers empty/binary bytes, spare vector capacity, key cloning and borrowed map lookup, exact hard limits and one byte beyond each limit. No GitHub Actions or other CI ran.

All 88 timed trial rows passed restart checkpoints. All 6,301,440 offered requests completed, with zero rejected, uncertain, transport-error or dropped requests. The analysis script independently checks alternating order, count reconciliation, percentile ordering and released reservations. History gates ran before each comparison; the correctness log and comparison verdicts are retained separately from timing claims.

The [evidence archive](results/immutability-245e10e/raw.tar.gz) contains raw trial records, metrics, environments, gate results, commands, layout probe, patches, hashes, validation log, method and analysis scripts. `run.py` describes the six initial workloads plus key-only and identical-binary controls; `followup.py` describes the three hot-key follow-ups. `analyze.py` recomputes the checks and paired summaries. The archive excludes executables and disposable databases.

Archive SHA-256: `b284666f358b3e13989d9a5b657e6658f1322d27ae9715727b299c214a0345d0`.

To reproduce, extract the base source into separate directories with `git archive` rather than creating branches. Apply `key.patch` or `boxed.patch` to the appropriate copy, then build each using `cargo build --locked --release -p kv-store --lib --bin kv-server`. Build the unchanged driver using `cargo build --locked --release -p kv-bench`. Copy the archived `payload.rs` to `crates/kv-store/tests/payload.rs` in the boxed copy to include the new public-interface test. The full `scripts/check.sh` gate needs Git history, so run it in a full checkout of the candidate; the extracted copies suffice for timing builds. Supply the executables under the names in `run.py`, supply the validation log, and use fresh output directories. Follow `method.md`; do not pool timings from different hosts. The evidence records eight visible Xeon vCPUs, Linux/ext4 virtual storage and 16 GiB-class orb memory. No cold-cache, physical power-loss, allocator tracing or broad hardware study was performed.
