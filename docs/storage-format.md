# Baseline storage format (version 1)

All integers are unsigned and little-endian. CRCs are CRC-32C (Castagnoli), reflected with initial and final XOR `0xffffffff` (`123456789` → `0xe3069283`). The current format can read keys up to 1 MiB and values up to 64 MiB regardless of the current server admission settings. Zero lengths are valid.

## Files

- `LOCK`: persistent file used for the exclusive OS lock. Its presence does not mean a process owns the directory.
- `MANIFEST`: eight magic bytes `KVSTOREM`, `u32` version (1), `u64` generation, `u64` highest allocated final segment ID, `u64` active ID, `u32` sealed count, an ordered array of (`u64` ID, `u64` exact file length), and `u32` CRC over everything preceding it. `MANIFEST.tmp` is the staging file.
- `segment-{id:020}.aof`: eight magic bytes `KVSTOREA`, `u32` version (1), `u64` segment ID, and `u32` CRC over those first 20 bytes. Records start at byte 24. `compaction.tmp` is an unlisted rewrite until it receives its final segment name.

## AOF record

| Byte offset | Field |
|---:|---|
| 0 | `u64` tenant ID |
| 8 | `u32` key length |
| 12 | `u32` value length |
| 16 | `u32` CRC of bytes 0–15 |
| 20 | key bytes, immediately followed by value bytes |
| 20 + key length + value length | `u32` CRC of all preceding bytes in this record, including the first CRC |

Recovery reads the listed sealed files in order and then the active file. It checks sealed lengths exactly. In the active file it repairs only a short last record header or a short last body following a verified header. A header checksum mismatch, out-of-format length, payload checksum mismatch, or segment header error fails startup. Repair truncates and syncs before serving. Unlisted files do not contribute records. Startup preserves the highest segment ID in a durable manifest before deleting a recognizable unlisted segment with a higher ID.

The first manifest has generation 1 and active ID 1. Generation increases on each manifest install. The server only initializes an empty directory. It may create `LOCK` itself before checking the directory, but it does not treat a pre-existing `LOCK` without a manifest as a fresh store. The baseline targets a local filesystem with OS file locking, file and directory sync, and atomic rename (verified on Linux).

## Serving limits and disk space

The default bind address is `127.0.0.1:0` and the default tenant is 1. Run with `--data-dir DIR`. The server accepts RESP2 arrays of bulk strings for case-insensitive `GET key` and `SET key value`. Bulk lengths and array counts use nonnegative decimal digits and all delimiters use CRLF. Missing returns `$-1`; an empty value returns `$0` with an empty body. The server handles one frame at a time per connection. Each frame and each reply have their own absolute deadline. The frame deadline is not a deadline for an already admitted SET to complete.

| Limit | Default |
| --- | ---: |
| Connections and queued SETs | 128 each |
| Key, value, and entire request | 1 KiB, 1 MiB, and 1 MiB + 2 KiB |
| Header and argument count | 64 bytes including marker and CRLF; 8 arguments |
| In-flight bytes | 64 MiB, including bytes held for in-progress requests and by read replies |
| Tenant and node logical quotas | 512 MiB each, charged for keys and current values |
| Log disk budget | 8 GiB, charged for encoded log bytes including overwrites |
| Batch cap and segment target | 4 MiB and 64 MiB |
| Compaction memory and minimum reclaim | 1 GiB and 256 MiB |
| Socket I/O timeout | 5 seconds |

The segment target is checked between batches, so a single batch in a fresh segment can exceed it. The hard log budget still applies. Compaction rewrites a snapshot of the sealed prefix only when the encoded replacement is at most half the snapshot size and saves at least the configured minimum. The rewrite reserves bytes for its output and leaves room for incoming writes and filesystem metadata. It also budgets its input list, replay map, fixed I/O buffer, and transient record. A budget miss skips the rewrite; it does not bypass admission or compact the active segment. Rotations while a rewrite runs can extend the sealed list. The writer installs the replacement ahead of that newer suffix and keeps the active segment last for recovery.

## Controls

`shutdown` on stdin is the orderly shutdown command. Other input lines and EOF do not stop the server. A successful SET sends `+OK`. Definite failures use the rejection codes in the design; an attempted append whose result cannot be established returns `-ERR OUTCOME_UNKNOWN`. Malformed or oversized frames close the connection; complete unsupported commands receive `-ERR INVALID_REQUEST` without closing it.

The named points in [the subprocess contract](interfaces.md) use the documented `.hit`, `.pause`, `.fail`, and `.crash` controls. `before_append` runs before any batch bytes are issued. `after_append` runs after all issued bytes, `before_sync` and `after_sync` bracket data sync, and `before_publish` and `after_publish` bracket release of the map updates. A failure at `after_publish` is uncertain to the client even though the mutation is visible. A failure while installing a manifest after rename stops writes and keeps both sets of files. `compaction_before_manifest` is before the manifest rename; `compaction_after_manifest` is after the manifest directory sync. `before_obsolete_delete` runs after that point and before any obsolete segment is unlinked.

With fault controls enabled, `events.log` appends lines of the form `SEQ EVENT CONNECTION REQUEST AMOUNT`. Sequence starts at 1 in a fresh control directory and increases across observations (including orderly restarts in that directory). Connection and request numbers start at 1; the request number is local to its connection. `body_reserved` reports the declared byte length of this bulk argument, after a successful reservation and before consuming the body into a request buffer. `queued_admission` reports the encoded SET length, only after a successful queue send. `admission_stopped 0 0 0` means no new connection or SET can be admitted. The logger is only compiled into fault-enabled binaries and does not do I/O under a key-value map lock. A paused call waits for removal of that pause file, not a new file rearming the same point. Release test pauses before waiting for orderly shutdown.

`--metrics-file PATH` writes totals and high-water marks as JSON on orderly shutdown. Keep the file outside the data directory. Counts cover GETs, attempted SETs, committed and unknown writes, and rejections by reason. Time totals ending in `_ns` are nanoseconds. Append time includes encoding; sync time and count cover active-log data sync calls; publication time includes the map write lock. Batch byte and record totals describe append attempts, not confirmed durable bytes. Disk metrics count log lengths, including completed rewrites where measured, not physical filesystem blocks. Unsupported measurements are named in the JSON.
