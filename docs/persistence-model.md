# Persistence model and operation histories

`tests/persistence-model` contains two independent checks. One explores what a crash could leave in a small model of the log. The other checks whether a history of client replies and recovered values is possible. Neither runs the server.

## What can survive a crash

The model tracks bytes written and bytes synced. It also tracks whether the log's name will survive. File sync saves the bytes and length. Directory sync saves the name. After a crash, the next process starts with whatever survived.

An unsynced log name can survive or disappear. A synced name must survive. The model has one file and no renames or multi-file installation.

For an append, the model tries every possible file length between the last sync and the last byte written. That includes losing the whole append, keeping whole unsynced records, or cutting off a record partway through. A failed append or sync leaves the previous minimum in place. The model keeps previously synced bytes unless a truncate or overwrite could affect them. The bytes it considers come from writes, without holes or bit flips.

Recovery replays complete four-byte fixture records in order and reports leftover bytes. Each write has a distinct ID in writer order, even when values are equal. The report checks that recovery could have stopped at some point in the writer's accepted order. Each published or acknowledged write must survive, or a later write to the same tenant and key must replace it. Rejected writes must stay out of the live map and replay. An acknowledgement before the map update is an error. `persistence::run_scenario` returns the visible map and distinct crash outcomes for each boundary.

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

Historical traces compare recovery with and without file sync and show an injected failure. They record the calls made by the old segmented implementation. [Recovery traces in Git history](https://github.com/hmemcpy/kv-store/tree/19c58319a6da99b8634797ac86e9e78c1a4fb887/docs/results/recovery-sync).

## How to check a client history

Call `check_history(initial, &operations, recovered)` once per tenant/key. Start from the known `initial: Option<&[u8]>`. Each `Operation` records the `invoked` and `completed` sequence numbers and a `Call::Get` result or a `Call::Set` with `SetOutcome::{Committed, Rejected, Unknown}`. Use shared, unique sequence numbers to preserve the event order you know. Strictly earlier completions must precede later invocations; equal endpoints are treated as overlapping. Input array order has no meaning.

- For a GET, committed SET or rejected SET, `completed` is the actual completion. A GET must match the current value; a committed SET changes it once; a rejected SET never changes it.
- An unknown SET may have no effect, or take effect once inside its supplied interval. `completed` is then the latest possible effect time, not necessarily the wire reply. Record the wire time separately. If the write can first take effect during replay, use the recovery boundary after the last pre-crash GET. If checking only live effects, use a known drain/stop event, or the end of observation for a still-pending SET. A lost reply or timeout does not cancel an accepted write. Do not widen definite calls or use an earlier unknown reply as the effect deadline.
- `recovered = None` checks live history with no final constraint. `Some(None)` requires a missing recovered value; `Some(Some(&[]))` requires a present but empty value. When using `recovered`, end the history at that restart and include only pre-crash calls; check subsequent calls in a new history using the recovered value as its initial state.

For example: start at `old`; invoke `SET new` at 1; receive `OUTCOME_UNKNOWN` at 2; GET returns `old` in 3–4; recover `new` at 5. Use interval 1–5 for the unknown SET. The checker can put the mutation after the GET. With a definite rejection in 1–2 the recovered `new` has no source. With a successful SET in 1–2 the later `old` GET is invalid.

The checker tries orders that fit the call intervals. It remembers combinations of remaining calls and current value so it can skip repeated work. It returns `Ok(true)` when it finds a legal order and `Ok(false)` when it exhausts the choices. Invalid intervals, more than 64 calls per key, or more than 250,000 searched states return `HistoryError`. Replies alone cannot establish the order of overlapping writes or distinguish two writes with the same value. To test log order, use distinct values and record the writer's order separately.

## Connect these checks to the real server

The model's boundaries must correspond to actual system-call and publication ordering. [Subprocess validation](validation.md) covers recovery, process kill, partial-write failure, and append history. Through a preload shim it also checks the sync calls before OK and one failed sync. It does not inject failures at every boundary below. Current binaries have no fault hooks.

| Boundary | Required implementation order |
| --- | --- |
| Append and sync | Rejections precede issued bytes. Partial or failed I/O reports unknown and disables later writes. Sync the log after the last batch byte and before publication. |
| Publication and OK | Publish only after sync succeeds. Issue OK after the ordered map updates and lock release. |
| Creation | Create the empty log without replacing existing data. Sync the file and its directory before serving. |
| Recovery | Replay only the append file. Truncate an incomplete tail, then sync the log even if no truncation was needed. Do not serve or append if repair or sync fails. |

The model uses small invented records and a fixed set of operations. It covers one pending truncate and a chosen torn record across restarts. It leaves out compaction, checksums, decoding, locks, resource limits, and concurrent scheduling. Use the subprocess suite to check the real calls and a power-loss test to check actual storage hardware.

## Run the checks

```sh
cargo test -p kv-persistence-model -- --nocapture
cargo fmt --all -- --check
cargo check --workspace --all-targets --all-features
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-features
```
