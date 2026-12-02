# Network and request boundary experiments

> Historical guide. This experimental binary and its modes have been removed. Use the source at [8680a87](https://github.com/hmemcpy/kv-store/commit/8680a87e253833354852798b693e5565fdb6b9a9) for these commands; current server checks are in [validation.md](validation.md).

`kv-tokio-experiment` is an opt-in server for A15, S10, S11 and S12. Its modes run on the same listener, request limits, writer, tenant, fault hooks and storage files. The supported `kv-tokio-server` does not accept experiment flags. The control and alternatives below run in the same experimental executable so that benchmark pairs do not compare two different connection frameworks.

```sh
cargo build --locked -p kv-tokio-server \
  --features 'fault-injection transport-experiments' --bin kv-tokio-experiment
target/debug/kv-tokio-experiment --experiment baseline --data-dir EMPTY_DIRECTORY
```

Use `--release` and omit `fault-injection` for normal load measurements. All established CLI flags and stdin shutdown handling apply. The mode defaults to `baseline`. Multiple `--experiment` flags, unrecognized modes, and missing values are invalid.

| Experiment | Switch | Only intended change |
| --- | --- | --- |
| Control | `baseline` or `fenced-dispatch` | Shared typed RESP2 decoder. Finish and reply before dispatching another command on that connection. |
| A15 | `concurrent-dispatch` | Dispatch work in input order, but do not wait on earlier SETs before executing later GETs. Send replies as their tasks complete. |
| S10 | `line-protocol` | Parse the hexadecimal LF request grammar below instead of RESP2. Replies remain RESP2. |
| S11 | `raw-boundary` | The same RESP frame parser returns raw payload vectors. The handler checks limits and constructs typed keys and values before calling the same store. |
| S12 | `generic-error` | Replace error replies with `-ERR FAILURE\r\n`. Storage outcomes, success replies, and connection closing rules do not change. |

## A15: A reply fence also protects what GET observes

In every mode, a SET must sync and publish before it can reply `+OK`. The concurrent mode admits that SET before reading its next frame, but waits for the writer in a separate task. At most 16 replies, including in-flight writer completions, may be pending per connection. One socket writer prevents byte interleaving. In this mode, the next frame's read deadline can run while a previous SET is pending; it does not cancel that SET. The fence waits for the earlier result and its reply, not just its submission to the writer.

Seed `k=old`, arm `before_publish.pause`, and pipeline `SET k new` followed by `GET k` at depth two. After `before_publish.hit`, the concurrent mode should return `old` as the first reply before the pause is cleared. Release should yield `+OK` next. The fenced mode should be quiet until release and then send `+OK`, followed by `new`. A restart must recover `new` in both modes. The untagged completion-order mode does not preserve RESP pipeline reply association. A normal timing client must either use identical, independent GETs at equal depth or explicitly handle out-of-order replies. It cannot match mixed replies by request index.

## S10: Hex lets an LF-delimited request represent every byte

The entire grammar is `GET SP hex-key LF` or `SET SP hex-key SP hex-value LF`. `SP` is exactly one ASCII space. Verbs and hex digits are case-insensitive. Each token contains an even number of hex digits, including zero, with no quotes or escapes besides the hex encoding. For example:

- `SET 00ff 0d0a0a00\n` writes the key `00 ff` and value `0d 0a 0a 00` (CRLF, LF, NUL).
- `SET  \n` writes an empty key and value; `GET \n` reads it. Empty is still distinct from missing.
- `SET 6b 0\n` (odd token), `SET 6b 00\r\n` (literal CR), and `SET 6b 0\x00\n` (literal NUL) are invalid. Literal LF ends a frame; it can never be carried raw. A valid prefix before a literal LF is a complete request, not an error. Encode all payloads, including ASCII text.

GET sends `5 + 2 × key_bytes` bytes and SET sends `6 + 2 × (key_bytes + value_bytes)` bytes. All bytes can round-trip, but the same encoded request limit may reject a large hex request that fits RESP2. For example, a 9-byte key and 256-byte value take 536 request bytes in hex and 292 in RESP2. Replies are unchanged, so compare request bytes separately. Use loads that fit both formats or explicitly report the difference. The line parser uses a fixed read buffer, charges each decoded byte before retaining it, and checks wire, field and byte caps. It does not emit RESP's declared-length `body_reserved` events: there is no length to announce before a token. It still uses the shared `queued_admission` event on SET. Malformed lines close the connection after the error where possible.

## S11: Framing is still bounded; payload typing moves to the handler

Both modes use one RESP frame parser, semantic arity checks, early header and wire limits, per-field length checks before allocation, and declared-body reservations. The typed mode gives the handler a `Command` that already owns a `Key` and, for SET, a `Value`. The raw mode gives it `Vec<u8>` fields and requires validation in the handler. It cannot pass those vectors directly to the shared writer. The baseline compile-fail checks (`cargo test --locked -p kv-store --doc`) cover construction of unchecked typed payloads and commands. The runtime comparison checks the same valid and malformed requests, reply/error framing, and data and AOF contents after restart. This is a boundary comparison, not a test that removes early memory guards or changes the log format.

## S12: A generic error hides whether a write might survive

Compare `before_append.fail` (definitely not issued) with `after_sync.fail` (may survive after an uncertain reply). The hooks disable further writes, so restart before a competitor's overwrite. Record the first reply, the value after restart, the competitor's acknowledged write, and the value after retrying the first request. Restart again. The explicit control can tell a definite rejection from an uncertain outcome; `FAILURE` alone cannot. A blind retry can overwrite the competitor in either mode; neither promises exactly-once writes.

## Observed loopback results

The fault-enabled debug build used the transport changes on `6073deeb621f2623dee3f90c0284e8aa3c2a1be1`. `bash scripts/check.sh` passed. Both the typed and raw experimental modes separately passed all 20 `kv-validate --server PATH` scenarios; the raw launcher appended `--experiment raw-boundary`. `cargo test --locked -p kv-store --doc` passed five compile-fail checks. The targeted loopback probe also checked exact replies and restarted the subprocesses:

| Experiment | Observed result |
| --- | --- |
| A15 | While `before_publish` was paused, unfenced GET returned `old` before `+OK`; the fenced socket stayed quiet and then returned `+OK`, `new`. Both recovered `new`. Unfenced mode also read the rest of a split request after sending a previous SET reply. |
| S10 | The identical 4-byte binary key and 256-byte value containing every possible byte used 287 RESP2 or 526 hex request bytes. Split requests, pipelines, empty key/value, and missing keys worked on both, including after restart. Hex accepted the exact 600-byte wire cap, refused 602 bytes with `TOO_LARGE`, and closed after malformed requests. |
| S11 | Missing and extra arguments, a malformed bulk terminator, and an oversized SET had identical errors in both modes. The previous value and exact append-log bytes were unchanged after restart, and matched across arms. |
| S12 | Explicit errors were `WRITES_UNAVAILABLE` before append and `OUTCOME_UNKNOWN` after sync. Generic returned `FAILURE` for both. On the first restart, the pre-append failure retained `prior` and the post-sync failure recovered `first` in both modes. A retry then overwrote a competitor's acknowledged value and the second restart recovered `first`. |

These are checks of real process behavior on loopback, not of physical power loss. The unfenced and generic modes deliberately break guarantees and are not candidates for the supported default.

The independent runner reproduced the four control passes, two expected counterexamples (A15/S12), and two passing comparisons (S10/S11):

```sh
cargo build --locked -p kv-store --features fault-injection --bin kv-server
cargo build --locked -p kv-validation --bin kv-compare
target/debug/kv-compare --row A15 --row S10 --row S11 --row S12 \
  --baseline target/debug/kv-server --tokio-experiment target/debug/kv-tokio-experiment \
  --output transport-comparison
```

The independent runner source archive used for this run had SHA-256 `786cfbe82ee63d9cea1d5a20acc30d467a673839f02092bba0c9c1af70eefb2b`. Build it with the fault-enabled debug server from the first section. The no-fault release binary refused `--control-dir` before creating a data directory or printing readiness.

## Matched release measurements

Both arms ran the same no-fault release executable, differing only in `--experiment` (and client request encoding for S10). Rust 1.91.1, Linux x86-64, eight visible 2.60 GHz Xeon CPUs, and a virtual ext4 disk. Each case ran four trials per arm, alternating which arm went first. The seed was 42. The writer, sync-before-OK policy, operation stream, and budgets matched within each pair. S10 raised the shared wire cap to 2,101,248 bytes so the 1 MiB payload fit both arms; S12's rejection control lowered the shared tenant quota to 4,096 bytes. `python3 -B crates/bench/compare.py plan --row ROW` prints the exact `kv-bench` load and budget switches; use `kv-tokio-experiment` as both executables. Direct `kv-bench` commands take the recorded loopback results via `--evidence`; the Python runner creates and passes this evidence after checking the row's verdicts. The raw trial files record exact arguments, source and executable pins, restart outcomes, environment, counts, and latency quantiles.

**A15: Dropping the fence did not help read-only throughput.** The nine cases used all combinations of 1, 8, and 32 clients and depths 1, 4, and 16. Fenced median throughput was higher in all nine. At depth four with one client, it fell from 33.0k (32.1–33.5k) to 28.9k (28.4–29.5k) ops/s without the fence. At depth 16 with 32 clients, it fell from 300.5k (296.1–338.3k) to 290.0k (269.3–299.0k), with overlapping ranges. Server CPU per completion rose from 13.5 to 15.2 µs in that case. The benchmark used identical independent GET replies, so latency at pipeline depths above one is time from batch start to a reply, not latency for an identified request. These timings do not measure whether removing the fence helps mixed, dependent SET/GET work; the fault test shows it changes the result of that work.

**S10: Hex represents the same bytes, but the large-value cost was substantial.** Below, CPU is sampled server CPU divided by successful completions (10 ms tick resolution). Sent bytes are request bytes, not reply bytes or packet overhead. Figures are medians; the raw records preserve each range.

| Payload or key case | Completed/s, RESP2 → hex | Server CPU µs/completed | Request bytes/completed |
| --- | ---: | ---: | ---: |
| 256 B value, read-heavy | 69,597 → 70,903 | 39.2 → 38.8 | 40.7 → 47.8 |
| 4 KiB value, read-heavy | 59,683 → 56,347 | 45.4 → 57.1 | 226.1 → 418.3 |
| 256 KiB value, read-heavy | 15,875 → 1,243 | 146.5 → 5,396.7 | 12,892.5 → 25,751.0 |
| 1 MiB value, read-heavy | 3,635 → 272 | 468.8 → 22,573.2 | 62,492.7 → 124,951.1 |
| 9 B key, hot | 16,631 → 16,679 | 64.6 → 65.6 | 160.0 → 279.5 |
| 1,024 B key, hot | 14,769 → 12,446 | 69.2 → 201.2 | 1,178.0 → 2,309.5 |

Throughput ranges overlap for 256 B values and for 9 B keys, but not for 4 KiB or larger tested values or for 1,024 B keys. This brackets a cost in this run, not an exact crossover point. At 1 MiB, the median SET p99 changed from about 37 ms to 1.18 s. The hex decoder checks and reserves bytes one at a time, unlike RESP's declared-length reservation. This experiment measures that implementation plus the wire expansion. It does not isolate parser CPU or imply that all line protocols have this cost.

**S11: Keep the typed boundary.** Twelve of 13 throughput ranges overlapped. The exception was read-heavy with 64 clients: typed ran at 130.9k (114.0–136.6k) versus raw at 148.8k (148.0–150.2k) ops/s, with 27.5 versus 23.3 µs server CPU per completion. With eight read-heavy clients the median went the other way (67.8k → 63.5k), with overlapping ranges. At 1 MiB overwrites, the median was 257 → 262 ops/s and SET p99 was 67.4 → 69.5 ms. No clear or repeatable crossover was established. The cost measured includes the whole network and storage path; it is not a count of validations or allocations. The typed control keeps unchecked vectors out of the handler's contract and can enforce that distinction at compile time.

**S12: Keep explicit errors.** Ordinary write-heavy throughput was 8,323 (7,806–8,658) versus 8,401 (7,769–8,488) ops/s, with overlapping SET p99 ranges (1.36–1.70 versus 1.37–1.53 ms). The quota fixture completed exactly 14 of 3,000 measured SETs per arm per trial. The client recognized 2,986 definite rejections in the explicit arm and had to classify 2,986 generic replies as uncertain in the other, even though server metrics recorded the same quota rejections and no uncertain storage outcomes. Median error-reply p99 was 363 versus 342 µs, with overlapping ranges (312–374 versus 295–388 µs). This is not evidence of a speed win, and a shorter message is no substitute for a safe retry decision.

Across all 30 cases, 60 short history gates and 240 per-trial restart checks passed. Of 4,521,920 measured operations, 4,498,032 succeeded and all 23,888 other replies were from the designed quota case (half definite, half uncertain on the wire). There were no client drops or transport errors. The history gates and restart checkpoints do not prove the full timed histories.

**Source pins.** The base was `6073deeb621f2623dee3f90c0284e8aa3c2a1be1`. SHA-256 of the transport source checksum list was `cf392defe99a01fceeccd2d69b65b07e4f2a7d8f10619d8f6772df1e58ef8392`. The bench driver source archive was `b25f0823d48f538b6eb9f91b952197991791270606038e5d5de927849c319f3d`. Release executable hashes: `kv-tokio-experiment` `7e32e7dce6a895f39c5a8b8ff54ef59689518e41468ada8e3cf9357187d844db`; `kv-bench` `ec232c0b1c477fb30ea49077eb30224171a7d4164acfab22d9a5e4155bcbb4b8`.

The [raw sweep](results/transport-6073dee/raw.tar.gz) and [per-case summary](results/transport-6073dee/transport-timing-summary.md) retain the evidence behind these figures. These timings describe that source, not the later recovery fix.

## Representative reruns after the recovery fix

The coordinator rebuilt the fault-enabled controls and no-fault release executable on server revision `66cc0b3d383eaf363d87e12bb8034ff2e39a841f`. Four representative cases repeated the correctness gate, eight short history gates and 32 alternating timed trials with restart checks. The benchmark source was the matched-driver archive `ad2171b27cd29ee03c9b7b1ea4bb6f7e2746d96bdb1490c1c04ba224f17502ff`; the coordinator also corrected the Python gate's S06/S07 weaker-contract classification. Release hashes were `ce5459b5d3681e74b46ffbc44b6cadae8053192dbc29d08bee14db77fb893cae` for the server and `8b6ccb0aacca7c86371da1ce7344a62c673dcc18b2f4bb5a262f9d46a6d0e526` for the driver.

| Case | Baseline completed/s, median (range) | Alternative completed/s, median (range) | Decision |
| --- | ---: | ---: | --- |
| A15, depth 4, one client | 28,696 (26,142–29,197) | 27,844 (25,564–28,354) | Keep the fence. No speed benefit appeared; the stale GET counterexample still holds. |
| S10, 1 MiB read-heavy | 3,677 (3,359–3,760) | 284 (281–292) | Keep RESP2. The large-value cost repeated. Median SET p99 was 37.8 versus 702.6 ms. |
| S11, 64 read-heavy clients | 140,827 (129,875–150,657) | 145,080 (124,868–148,091) | Keep the typed boundary. The earlier non-overlapping advantage for raw vectors did not repeat. |
| S12, intentional quota refusal | 288 (264–298) | 293 (264–303) | Keep explicit errors. Both arms completed 14 SETs per trial; 2,986 replies were definite rejections only in the explicit arm. |

All four expected correctness verdicts and every history/restart check passed. The coordinator independently checked alternating order, request accounting and percentile ordering. Of 416,192 offered operations, 392,304 succeeded, 11,944 were definite quota rejections and 11,944 were generic uncertain replies for the same quota condition. There were zero drops or transport errors. These are representative reruns, not a repeat of the entire 30-case sweep. Shared virtual hardware, short trials and CPU tick resolution limit precision; no exact crossover is established.

Run `compare.py run --row ROW --cell CELL --server target/release/kv-tokio-experiment --source 66cc0b3d383eaf363d87e12bb8034ff2e39a841f` with the row-specific correctness binaries and a fresh output directory, as recorded in each `provenance.json` and `environment.txt`. Cell names are `pipeline-4-1`, `read-heavy-1048576`, `read-heavy-64` and `quota`. The [raw reruns](results/transport-66cc0b3/raw.tar.gz), SHA-256 `f1a1397454f7dcc1e8627393576600496c73ba16e751391bf66f110fc286af0a`, include those commands, full trial results and correctness evidence.
