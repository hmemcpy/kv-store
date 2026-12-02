# Network and request boundary experiments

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
| S12 | Explicit errors were `WRITES_UNAVAILABLE` before append and `OUTCOME_UNKNOWN` after sync. Generic returned `FAILURE` for both. On the first restart, the former retained `prior` and the latter recovered `first` in both modes. A retry then overwrote a competitor's acknowledged value and the second restart recovered `first`. |

These are checks of real process behavior on loopback, not of physical power loss. The unfenced and generic modes deliberately break guarantees and are not candidates for the supported default.
