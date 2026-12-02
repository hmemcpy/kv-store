# Engine comparison controls

> Historical guide. These binaries and policies have been removed. Use the source at [8680a87](https://github.com/hmemcpy/kv-store/commit/8680a87e253833354852798b693e5565fdb6b9a9) for these commands; current server checks are in [validation.md](validation.md).

`kv-experiment` runs one alternative at a time through real blocking TCP connections. Build it with `cargo build --locked -p kv-store --features experiments,fault-injection --bin kv-experiment`. For timing builds, use `--release` and omit `fault-injection`. Start it with `--experiment NAME --data-dir EMPTY_DIRECTORY`. The supported `kv-server` and `kv-tokio-server` refuse experimental flags even when built with all features.

| Row | Mode | Change |
| --- | --- | --- |
| A01 | `mutex-writer` | Submitting connection workers take ownership of the log driver under a mutex. They drain the same bounded queue and use the same opportunistic batches. There is no dedicated writer thread. |
| A02 | `command-loop` | One writer loop owns the maps and executes both GET and SET. GET cannot progress while that loop waits for sync. |
| A03 | `mutex-map` | Use one Mutex instead of RwLock per tenant. |
| A04 | `global-lock`, `partitioned` | Use one shared registry lock, or 16 key-hash partitions per tenant. |
| A05 | `snapshot` | Clone the full index before append and atomically publish it after sync. Values remain Arc-shared. Readers can retain an older full index. |
| A06 | `b-tree` | Use BTreeMap for live lookups and updates. Recovery first builds the shared HashMap representation, then converts it. |
| A07 | `copy-values` | Copy the selected value while holding the read lock, then release the lock before socket output. |
| A08 | `condvar-queue` | Substitute a bounded Mutex/Condvar queue with the same admission and shutdown behavior. |
| A09 | `count-only` | Keep request, connection and message caps but omit the in-flight byte cap. This deliberately weakens memory admission. |
| A11 | `sync-each`, `timed-batch` | Sync each SET, or wait up to `--batch-window-us` (default 2000) for a batch. |
| A12 | `coalesced` | Keep every accepted log record and reply, but publish only the last assignment to each key in a batch. |
| A13 | `publish-before-sync` | Publish before file sync. Deliberately exposes data that power loss may discard. |
| A14 | `background-sync` | Publish and reply before periodic sync; `--background-sync-ms` defaults to 20. Acknowledged writes can be lost. |
| S06 | `paused-rewrite`, `append-forever` | Rewrite the full log on the writer, or disable compaction. The former blocks writes; the latter retains overwrite history until disk admission fails. |
| S07 | `late-compaction` | Start at `--late-compaction-percent` (default 90) of the disk budget without reserving rewrite headroom. The output still must fit the hard budget. |

The optional `arc-swap` dependency is confined to the experimental feature. It supplies safe atomic snapshot replacement without implementing raw-pointer ownership or reclamation in project code. All project crates forbid unsafe Rust. The supported baseline remains standard-library storage code. The snapshot mode copies keys and index entries; it is not a persistent-tree implementation.

## Trusted tenant fixtures

Add `--tenant-listeners '2=127.0.0.1:0,3=127.0.0.1:0'` to an experimental process. Each extra listener has a distinct configured tenant and prints `TENANT ID ADDRESS` after the primary `LISTENING ADDRESS`. They share the writer, connection count, node quota and disk budget. These are trusted loopback fixtures, not authentication. The same key bytes must stay separate across tenants and restart.

## Interpret counters within their limits

`--metrics-file PATH` writes lifetime counters after orderly shutdown. They include setup, warmup and shutdown; they are not per-operation distributions. The benchmark driver records client latency distributions separately.

- `mutex_writer_lock_wait_ns` and `mutex_writer_contentions` measure submission-side mutex cost. An idle mutex writer can defer installing a finished compaction until another submission or shutdown.
- `get_lock_wait_ns`, `get_lock_hold_ns`, `map_write_lock_wait_ns` and `map_write_lock_hold_ns` measure aggregate map costs. The snapshot read hook deliberately delays a reader and must not run in timing builds.
- `snapshot_build_ns` and `snapshot_index_entries_copied` measure full-index construction. Live/peak generation and logical-byte counters describe retained index generations, not distinct physical allocations: different generations can share values.
- `get_copied_bytes` counts read copies. `peak_read_retained_bytes` counts charged reader leases, not unique bytes or kernel socket buffers.
- Condvar queue peak occupancy and notification counts are available. Standard MPSC does not expose matching internal occupancy or wake counters; notification count is not actual wake count.
- HashMap capacity growth counts are available. Allocator calls and allocator byte totals are not measured. BTreeMap allocates nodes during insertion, so its post-sync publication can still encounter fatal allocation failure.
- `map_assignments`, `sync_count`, `batch_count`, `compaction_count`, and `sets_during_compaction` check that the intended paths ran. The latter counts completed batches while a compactor exists; use paused-hook fixtures to establish real progress during rewrite.
- Early-ack counters report records and bytes at risk and the largest measured interval to sync. They do not turn background sync into the supported durability contract.

Run the common correctness suite described in [validation.md](validation.md). S07 also tests labeled injected `StorageFull` errors during partial append and rewrite; those are not measurements on a physically full filesystem. See [interfaces.md](interfaces.md) for the exact hooks, [storage-experiments.md](storage-experiments.md) for file-policy modes, and [transport-experiments.md](transport-experiments.md) for network alternatives. Performance conclusions require separate matched trials.
