# Persistence model and operation histories

`kv-persistence-model`, under `tests/persistence-model`, is a safe Rust crate with no external dependencies. It checks a model of the storage ordering and checks recorded client histories separately. It does not run or share implementation code with the server.

## What can survive a crash

The model separates each file's issued bytes from its stable image, and the live directory from the synced directory. A successful file sync makes the current bytes and length stable, not the file's name. A successful directory sync makes the current names stable, not their file contents. After a crash, the selected file and directory images become the starting point for the next process.

At every scripted boundary, the model tries every distinct directory image obtained by keeping or dropping each unsynced directory edit in issue order. Rename is one indivisible edit: after rename over `MANIFEST` but before directory sync, the stable old manifest can remain, or the new manifest can replace it. An unsynced unlink can survive even if an earlier rename does not. This is a fault model, not a claim that every filesystem permits every such combination.

For an append without a pending truncate, the model tries every persisted length from the stable length through the issued length, inclusive, independently of other files and directory edits. This includes no additional bytes, complete unsynced records, and a cut inside any issued record. An uncertain append or sync gives no new minimum stable length. Apart from an issued truncate or overwrite, the model does not lose stable bytes. It does not fabricate bytes, introduce holes or bit flips, or tear atomic renames.

Recovery ignores unlisted files. It replays the manifest's sealed list in order, verifies exact sealed lengths and complete records, then replays the active segment up to its last complete record. It reports the number of leftover active bytes. Each fixture write has a distinct ID in writer order, even when two values are equal. The report checks that the final map is the map of some accepted writer prefix, that every published and acknowledged write is represented or superseded on its own tenant/key, and that no definite rejection was published or replayed. It also rejects acknowledgement without publication. `persistence::run_scenario` returns the pre-crash visible map and distinct outcomes for each boundary, including manifest generation, replay or recovery error, and detected violations.

| Boundary | Model expectation |
| --- | --- |
| Before append, after append or partial append, after sync, after publish, after OK | A definite rejection leaves no record. Unsynced data can leave a prefix. After sync but before publish, data can be replayable but invisible. After publish but before OK, it is visible and durable even if the reply is unknown. |
| Rotation: create segment, sync header, sync its name, write and sync manifest temp | Old manifest only; the new segment cannot affect replay. |
| Rotation: rename before directory sync, then directory sync | Both generations yield identical data before directory sync because no writes go to the new active segment yet. Only the new generation can survive afterward. |
| Compaction: create and fill output, sync it, rename it, sync its name | The output is unlisted. A write to the active segment replaces an older sealed value while the compactor is writing its snapshot. |
| Compaction: write and sync manifest temp, rename before directory sync, then directory sync | Either manifest after rename and before directory sync. Both replay the same active segment last, so the active overwrite wins, and another tenant's key is preserved. |
| Obsolete deletion, before and after directory sync | Only the new manifest can survive. Leftover unlisted files don't affect recovery. |

The negative scenarios expose loss from early OK or early publication, OK after sync but before publication, a new manifest that points to an unsynced name or has unsynced contents, a compacted file installed without syncing its contents, an acknowledged write on the new active segment while the old manifest can still survive, early deletion leaving the old manifest with a missing segment, and a definite rejection that wrongly entered the log.

## Sync tail repair before accepting a new append

The tail-repair fixture starts with a real model crash image: the previous active log has a complete unacknowledged SET (write 6) followed by two bytes of the next SET (write 7). Recovery accepts write 6, discards the incomplete record, and truncates to the last complete record. It never appends after an unsynced truncate in the baseline.

| Additional boundary | Expected result |
| --- | --- |
| Restart with incomplete active tail | Write 6 replays; two tail bytes remain on disk. |
| Active tail truncated, not synced | A second crash may leave either zero or two tail bytes. Both replay write 6 and neither replays write 7. |
| Restart after crash during unsynced repair | Continue the branch where the truncate was lost. The same tail needs repair again. |
| Active tail repair synced, before append | No crash image can bring back the old tail. |
| Append after tail repair, before sync | The new record (write 8) survives as any prefix, including zero or all four bytes. Only the complete record replays. |
| Append after tail repair acknowledged | The full new record is durable; there is no tail. |
| Restart after repaired append | Write 8 is visible after restart, write 6 still survives, and write 7 has not reappeared. |

For the counterexample, skip the second truncate's sync and crash after issuing write 8 but before its sync. If the truncate survives, the model tries prefixes of the new image from the truncate point. If it is lost, the old bytes initially remain; the in-range overwrite and the extension beyond the old end of file can each persist a prefix independently. That admits the stale `[7, 1]` followed by the new `[4, 50]` without the new `[8, 1]`. The toy replay sees a full mixed record that no client wrote and reports `NotAnAcceptedPrefix`. A model that only admits an ordered prefix of all effects would not admit this mixed record. A real checksummed log may instead refuse startup; this model does not test real checksums or claim that a given device can produce this image.

## Sync complete records after a process restart

A process kill can leave a complete, unsynced SET in the kernel's cache. `Scenario::ProcessRestart` replays the live names and bytes into a private map without treating those bytes as stable. It starts with durable directory entries and no short tail. It then models two independent paths: exposing the recovered map at readiness, and sealing the old active file at its exact replayed length during a format rollover before readiness.

With an active-file sync before either path, all four later power-loss outcomes recover the newer value, including both manifest choices before the rollover's directory sync. `Scenario::ProcessRestartWithoutActiveSync` shows what can happen if sync runs only after truncation. The ready process can show the new value, then power-loss replay can fall back to the old one (`PublishedWriteLost(2)`). In the rollover path, the new manifest can survive while the old file is too short (`WrongSealedLength(1)`), even after the manifest's directory sync. Syncing the new segment or the directory does not make the old file's bytes durable. This fixture tests rollover ordering, not version decoding or actual device writeback.

The coordinator also traced the real Linux system calls with `strace -f -yy -e trace=fsync,write,rename`. A process was killed at `before_sync` after appending a complete overwrite. Each old/fixed/rollover run received a copy of those same bytes and returned the cached overwrite via GET. The old binary had no active-file fsync before `LISTENING`; the fixed binary synced that file before readiness, and the version-dispatch binary synced it before the rollover manifest rename. Injecting `fsync` error EIO on the first call (`-e inject=fsync:error=EIO:when=1`) made fixed recovery exit without readiness. [Saved syscall traces](results/recovery-sync/) tie the model's required order to the real implementation. The trace verifies calls and failure handling, not a device's physical persistence.

## How to check a client history

Call `check_history(initial, &operations, recovered)` once per tenant/key. Start from the known `initial: Option<&[u8]>`. Each `Operation` records the `invoked` and `completed` sequence numbers and a `Call::Get` result or a `Call::Set` with `SetOutcome::{Committed, Rejected, Unknown}`. Use shared, unique sequence numbers to preserve the event order you know. Strictly earlier completions must precede later invocations; equal endpoints are treated as overlapping. Input array order has no meaning.

- For a GET, committed SET or rejected SET, `completed` is the actual completion. A GET must match the current value; a committed SET changes it once; a rejected SET never changes it.
- An unknown SET may have no effect, or take effect once inside its supplied interval. `completed` is then the latest possible effect time, not necessarily the wire reply. Record the wire time separately. If the write can first take effect during replay, use the recovery boundary after the last pre-crash GET. If checking only live effects, use a known drain/stop event, or the end of observation for a still-pending SET. A lost reply or timeout does not cancel an accepted write. Do not widen definite calls or use an earlier unknown reply as the effect deadline.
- `recovered = None` checks live history with no final constraint. `Some(None)` requires a missing recovered value; `Some(Some(&[]))` requires a present but empty value. When using `recovered`, end the history at that restart and include only pre-crash calls; check subsequent calls in a new history using the recovered value as its initial state.

For example: start at `old`; invoke `SET new` at 1; receive `OUTCOME_UNKNOWN` at 2; GET returns `old` in 3–4; recover `new` at 5. Use interval 1–5 for the unknown SET. The checker can put the mutation after the GET. With a definite rejection in 1–2 the recovered `new` has no source. With a successful SET in 1–2 the later `old` GET is invalid.

The checker searches all possible orders consistent with the intervals, memoizing the remaining calls and current value. If a call's predecessors are placed, the next step tries every legal state change for that call. Thus reaching the end answers `Ok(true)`, and exhausting the choices answers `Ok(false)`. Malformed intervals, more than 64 calls per key, or more than 250,000 searched states return `HistoryError` rather than a false verdict. The checker is about externally visible values. It cannot infer log order for overlapping writes or distinguish equal writes. An unknown call with a broad interval can admit orders that a trace with additional writer-order evidence rules out. Use accepted order and unique values where possible for separate replay and prefix assertions; do not weaken committed-call ordering to fit a trace.

## Connect these checks to the real server

The table below describes the former hook-based integration checks, whose source remains at [8680a87](https://github.com/hmemcpy/kv-store/commit/8680a87e253833354852798b693e5565fdb6b9a9). Current binaries have no fault hooks. [Current subprocess validation](validation.md) covers ordinary recovery, process kill, partial-write failure, manifest staging failure, and successful compaction; it does not replace every named boundary below. The saved syscall traces above are historical evidence. Code review must still check actual system-call and publication ordering; the model alone cannot establish it.

| Hooks or boundary | What the real test and code review must establish |
| --- | --- |
| `before_append`, `append_partial.fail`, `after_append`, `before_sync`, `after_sync` | Rejections precede any issued bytes; partial and failed I/O report unknown and disable later writes. Pause before sync and verify another connection reads the old map. Check that the writer syncs the active file after the last batch byte and before publishing. Restart after partial append; exercise tail truncation, sync and another restart. |
| `before_publish`, `after_publish`, client OK | No visibility before durable sync. Hook before any published update and after map-lock release; exercise an unknown reply before publish that only replay exposes and one after publish already visible to GET. OK is issued after the ordered map updates. |
| `rotation_before_manifest`, `manifest_after_rename` | Check new segment header sync and directory sync before installing the manifest; check temp manifest sync, atomic rename and a second directory sync in that order. No append to the new active segment until that last sync succeeds. On uncertain installation, a new write must be rejected and both potentially referenced sets retained. |
| `compaction_output_synced`, `compaction_before_manifest`, `manifest_after_rename`, `compaction_after_manifest`, `before_obsolete_delete` | Verify the replacement bytes and final directory entry are synced before any manifest can name them. Verify compaction uses the full sealed prefix for the current generation and leaves the active segment last, including an overwrite made while building the output. Check directory sync before any obsolete unlink, and verify retention on uncertain install. Exercise both manifest choices with fixtures or equivalent crash images; a process kill after rename normally observes the live new name and cannot exercise both power-loss outcomes. |
| Startup and recovery | Review that only manifest-listed files replay; sealed files must match exact lengths. Truncate any incomplete active tail to the last valid offset, then sync the active file even if there was no tail. Require that sync before serving, appending, or sealing the file during a format rollover. If truncate or sync fails, do not serve, append, or proceed with rollover. Exercise a restart during repair (with a test hook or equivalent unsynced and synced images), then append, acknowledge, and restart again. Test missing files, invalid manifests, record corruption, version and format limits, exact sealed lengths, and allocation high-water bookkeeping before deleting recognizable orphans. |

This fixture uses short invented encodings, fixed operation counts, one rotation and compaction, and one chosen torn record for the repeated restart. It models one pending truncate per file, not general rewrites or storage hardware. It does not model the server's checksums, version or length decoding, segment ID allocation high-water mark, startup cleanup, file locks, resource admission, or concurrent scheduling. It establishes no performance comparison and is not evidence that the real server implements these transitions. A subprocess kill exercises process recovery with the OS cache intact; it does not replace these power-loss cases.

## Run the checks

```sh
cargo test -p kv-persistence-model -- --nocapture
cargo fmt --all -- --check
cargo check --workspace --all-targets --all-features
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-features
```
