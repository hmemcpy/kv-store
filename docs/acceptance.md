# Final validation requires both implementation and executed evidence

> Historical implementation checklist. Experimental sources and drivers were retired after the comparisons. To inspect them, use [8680a87](https://github.com/hmemcpy/kv-store/commit/8680a87e253833354852798b693e5565fdb6b9a9); current gates and coverage are in [validation.md](validation.md).

The source of truth is `design.md`. The coordinator checks the combined source and reruns evidence, rather than accepting a child thread's completion claim. The comparison matrix will record every architecture and storage decision separately.

## Observable baseline guarantees

- An OK response requires successful log synchronization followed by map publication. A disconnected response receiver does not cancel accepted work.
- Other connections can read the previous committed value during slow synchronization. A SET followed by GET on the same connection cannot overtake publication.
- Rejected writes do not enter the log. Unknown results remain distinguishable through the writer, server, client harness, and history checker.
- Memory admission happens before declared bodies are read. Queue count, retained byte charges, tenant/node logical usage, encoded disk usage, and compaction headroom are different budgets.
- Quotas use accepted order, including duplicate keys in the current batch. Lowered recovery quotas retain historical data and allow non-growing writes where the policy permits.
- A complete corrupt record or header fails recovery. A short active tail is truncated and synced, then remains repaired across a second restart. A sealed file must match its manifest length even when truncation removes complete records.
- Rotation and compaction preserve the same logical data under either possible manifest before directory sync. A newer active write wins over an older sealed value.
- The writer alone installs manifests. Uncertain directory synchronization disables writes and retains all possibly referenced files. Cleanup removes only recognizable unreferenced files after manifest validation.
- Initial ownership and durable initialization finish before readiness. A stale lock file is not a held OS lock. A missing manifest in an existing data directory is an error.
- Shutdown drains accepted writes and joins workers; crash recovery remains necessary.

## Evidence must find plausible mistakes

Protocol cases include binary delimiters, zero bytes, empty fields, split CRLF, partial reads, malformed decimal headers, overflow, oversized bodies, unsupported complete commands, and pipelined requests. Controls must show rejected writes are still absent after restart.

Use asymmetric overwrite histories and overlapping invocations. A checker must reject impossible reads, respect real-time order, and allow uncertain writes only where their possible effect fits the entire history. A search bound is an inconclusive result, never a pass.

Fault tests include partial append, errors before and after append, sync errors, publication boundaries, rotation, manifest rename, directory sync, compacted output, and obsolete-file deletion. Record which boundaries were actually reached. A test that kills before hitting its target establishes nothing about that target.

The independent persistence model must expose counterexamples for weaker ordering and enumerate both directory outcomes. Compare real code paths and hook locations against the model. Do not present model tests alone as proof that real disk I/O has the modeled ordering.

## Performance conclusions follow correctness

Run comparable variants through the full process and loopback path using the same data, seeds, resource budgets, profile, host, and sync policy. Identify intentional contract differences. Record warmup, repeated alternating trials, variability, arrival-based latency, rejection counts, and generator saturation. Report unavailable counters explicitly.

Choose numeric tuning acceptance thresholds only after recording the first baseline, before subsequent tuning comparisons. No performance advantage is presumed. A comparison without its alternative, invocation, measured result, and consequence remains open. Physical power-loss behavior outside the model and unspecified deployment hardware remain limitations.
