# Baseline storage format (version 1)

All integers are unsigned and little-endian. CRCs are CRC-32C (Castagnoli), reflected with initial and final XOR `0xffffffff` (`123456789` → `0xe3069283`). The current format can read keys up to 1 MiB and values up to 64 MiB regardless of the current server admission settings. Zero lengths are valid.

## Files

- `LOCK`: persistent file used for the exclusive OS lock. Its presence does not mean a process owns the directory.
- `MANIFEST`: eight magic bytes `KVSTOREM`, `u32` version (1), `u64` generation, `u64` highest allocated final segment ID, `u64` active ID, `u32` sealed count, an ordered array of (`u64` ID, `u64` exact file length), and `u32` CRC over everything preceding it. `MANIFEST.tmp` is the staging file.
- `segment-{id:020}.aof`: eight magic bytes `KVSTOREA`, `u32` version (1), `u64` segment ID, and `u32` CRC over those first 20 bytes. Records start at byte 24. Startup recognizes `compaction.tmp` as an unlisted temporary file for compatibility; the server does not create it.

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
| Socket I/O timeout | 5 seconds |

The segment target is checked between batches, so a single batch in a fresh segment can exceed it. The hard log budget still applies. Every SET consumes encoded log space, including same-size or shrinking overwrites. Rotation retains all listed segments. A SET that does not fit, including any required new segment header, is rejected before append. GET remains available; restarting does not reclaim obsolete records. Compaction is a [deliberately omitted extension](architecture.md#7-compaction). Existing compacted v1 layouts replay in manifest order, even when a sealed segment has a higher ID than the active segment.

## Controls

`shutdown` on stdin is the orderly shutdown command. Other input lines and EOF do not stop the server. A successful SET sends `+OK`. Definite failures use the rejection codes in the design; an attempted append whose result cannot be established returns `-ERR OUTCOME_UNKNOWN`. Malformed or oversized frames close the connection; complete unsupported commands receive `-ERR INVALID_REQUEST` without closing it.

Neither server supports fault controls or experimental modes. Append and sync errors disable later writes. A failure while installing a manifest after rename stops writes and keeps both potentially referenced sets of files; only successful recovery can clean them up. See [validation coverage](validation.md) for checks of these guarantees and their limits.

Neither server exports metrics. Byte counters enforce admission, logical quotas, and disk headroom. Benchmark results apply to their recorded source revisions and counter definitions.
