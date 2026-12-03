# Persistence model and operation histories

`kv-persistence-model`, under `tests/persistence-model`, is a safe Rust crate with no external dependencies. It checks a model of the storage ordering and checks recorded client histories separately. It does not run or share implementation code with the server.

## What can survive a crash

The model separates the log's issued bytes from its stable bytes, and tracks whether its name is durable. File sync makes the current bytes and length stable, not the name. Directory sync makes the name stable, not the contents. After a crash, the selected bytes become the starting point for the next process.

An unsynced log name can survive or disappear. A synced name must survive. The model has one file and no renames or multi-file installation.

For an append without a pending truncate, the model tries every persisted length from the stable length through the issued length, inclusive. This includes no additional bytes, complete unsynced records, and a cut inside any issued record. An uncertain append or sync gives no new minimum stable length. Apart from an issued truncate or overwrite, the model does not lose stable bytes. It does not fabricate bytes or introduce holes or bit flips.

Recovery replays complete four-byte fixture records in order and reports leftover bytes. Each write has a distinct ID in writer order, even when values are equal. The report checks that the final map matches some accepted writer prefix, that every published and acknowledged write is represented or superseded on its own tenant/key, and that no definite rejection was published or replayed. It also rejects acknowledgement without publication. `persistence::run_scenario` returns the visible map and distinct crash outcomes for each boundary.

| Boundary | Model expectation |
| --- | --- |
| Before append, after append or partial append, after sync, after publish, after OK | A definite rejection leaves no record. Unsynced data can leave a prefix. After sync but before publish, data can be replayable but invisible. After publish but before OK, it is visible and durable even if the reply is unknown. |
| Durable creation | The log name survives after directory sync. File sync alone cannot ensure this. |
| Overwrites | Later records win for the same tenant/key; another tenant's value remains intact. |

Negative scenarios expose early OK, early publication, OK before publication, a lost log name without directory sync, and a definite rejection wrongly entering the log.

## Sync tail repair before accepting a new append

The tail-repair fixture starts with a model crash image: the log has a complete unacknowledged SET (write 5) followed by two bytes of the next SET (write 6). Recovery accepts write 5 and truncates to the last complete record. The baseline syncs that repair before a new append.

| Additional boundary | Expected result |
| --- | --- |
| Restart with incomplete tail | Write 5 replays; two tail bytes remain on disk. |
| Tail truncated, not synced | A second crash may leave either zero or two tail bytes. Both replay write 5 and neither replays write 6. |
| Restart after crash during unsynced repair | Continue the branch where the truncate was lost. The same tail needs repair again. |
| Tail repair synced, before append | No crash image can bring back the old tail. |
| Append after tail repair, before sync | The new record (write 7) survives as any prefix, including zero or all four bytes. Only the complete record replays. |
| Append after tail repair acknowledged | The full new record is durable; there is no tail. |
| Restart after repaired append | Write 7 is visible after restart, write 5 still survives, and write 6 has not reappeared. |

For the counterexample, skip the second truncate's sync and crash after issuing write 7 but before its sync. If truncation survives, the model tries prefixes of the new image from the truncate point. If it is lost, overwrite and extension can each persist a prefix independently. That admits stale `[6, 1]` followed by new `[4, 50]`. Replay sees a mixed record no client wrote and reports `NotAnAcceptedPrefix`. A real checksummed log may instead refuse startup; this model does not test checksums or claim a device will produce this image.

## Sync complete records after a process restart

A process kill can leave a complete, unsynced SET in the kernel's cache. `Scenario::ProcessRestart` replays issued bytes into a private map without treating those bytes as stable. It starts with a durable log name and no short tail, then exposes the recovered map at readiness.

With log sync before readiness, every later modeled power-loss outcome recovers the newer value. `Scenario::ProcessRestartWithoutSync` shows what can happen if sync runs only after truncation: the ready process can show the new value, then power-loss replay can fall back to the old one (`PublishedWriteLost(2)`). This fixture tests recovery ordering, not actual device writeback.

Historical [syscall traces](results/recovery-sync/) compare recovery with and without file sync, including an injected sync failure. They apply to the recorded segmented implementation, not the current single-file binary. They verify calls and failure handling, not physical persistence.

## How to check a client history

Call `check_history(initial, &operations, recovered)` once per tenant/key. Start from the known `initial: Option<&[u8]>`. Each `Operation` records the `invoked` and `completed` sequence numbers and a `Call::Get` result or a `Call::Set` with `SetOutcome::{Committed, Rejected, Unknown}`. Use shared, unique sequence numbers to preserve the event order you know. Strictly earlier completions must precede later invocations; equal endpoints are treated as overlapping. Input array order has no meaning.

- For a GET, committed SET or rejected SET, `completed` is the actual completion. A GET must match the current value; a committed SET changes it once; a rejected SET never changes it.
- An unknown SET may have no effect, or take effect once inside its supplied interval. `completed` is then the latest possible effect time, not necessarily the wire reply. Record the wire time separately. If the write can first take effect during replay, use the recovery boundary after the last pre-crash GET. If checking only live effects, use a known drain/stop event, or the end of observation for a still-pending SET. A lost reply or timeout does not cancel an accepted write. Do not widen definite calls or use an earlier unknown reply as the effect deadline.
- `recovered = None` checks live history with no final constraint. `Some(None)` requires a missing recovered value; `Some(Some(&[]))` requires a present but empty value. When using `recovered`, end the history at that restart and include only pre-crash calls; check subsequent calls in a new history using the recovered value as its initial state.

For example: start at `old`; invoke `SET new` at 1; receive `OUTCOME_UNKNOWN` at 2; GET returns `old` in 3–4; recover `new` at 5. Use interval 1–5 for the unknown SET. The checker can put the mutation after the GET. With a definite rejection in 1–2 the recovered `new` has no source. With a successful SET in 1–2 the later `old` GET is invalid.

The checker searches all possible orders consistent with the intervals, memoizing the remaining calls and current value. If a call's predecessors are placed, the next step tries every legal state change for that call. Thus reaching the end answers `Ok(true)`, and exhausting the choices answers `Ok(false)`. Malformed intervals, more than 64 calls per key, or more than 250,000 searched states return `HistoryError` rather than a false verdict. The checker is about externally visible values. It cannot infer log order for overlapping writes or distinguish equal writes. An unknown call with a broad interval can admit orders that a trace with additional writer-order evidence rules out. Use accepted order and unique values where possible for separate replay and prefix assertions; do not weaken committed-call ordering to fit a trace.

## Connect these checks to the real server

The model's boundaries must correspond to actual system-call and publication ordering. [Subprocess validation](validation.md) covers recovery, process kill, partial-write failure, and append history. Through a preload shim it also checks the sync calls before OK and one failed sync. It does not inject failures at every boundary below. Current binaries have no fault hooks.

| Boundary | Required implementation order |
| --- | --- |
| Append and sync | Rejections precede issued bytes. Partial or failed I/O reports unknown and disables later writes. Sync the log after the last batch byte and before publication. |
| Publication and OK | Publish only after sync succeeds. Issue OK after the ordered map updates and lock release. |
| Creation | Create the empty log without replacing existing data. Sync the file and its directory before serving. |
| Recovery | Replay only the append file. Truncate an incomplete tail, then sync the log even if no truncation was needed. Do not serve or append if repair or sync fails. |

This fixture uses short invented encodings, fixed operation counts, and one chosen torn record for repeated restart. It models one pending truncate, not compaction, arbitrary deletion, general rewrites, or storage hardware. It does not model the server's checksums, length decoding, file locks, resource admission, or concurrent scheduling. It establishes no performance comparison and is not proof that the real server implements these transitions. A subprocess kill leaves the OS cache intact; it does not replace power-loss testing.

## Run the checks

```sh
cargo test -p kv-persistence-model -- --nocapture
cargo fmt --all -- --check
cargo check --workspace --all-targets --all-features
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-features
```
