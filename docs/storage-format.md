# Append-log storage format

All integers are unsigned and little-endian. CRCs are CRC-32C (Castagnoli), reflected with initial and final XOR `0xffffffff` (`123456789` → `0xe3069283`). The format bounds are 1 MiB per key and 64 MiB per value, independent of configurable admission settings. Zero lengths are valid. There is one unversioned layout, with no compatibility or conversion support.

## Files

- `LOCK`: persistent file used for the exclusive OS lock. Its presence does not mean a process owns the directory.
- `append.aof`: consecutive binary SET records starting at byte zero. AOF means append-only file; this format is not Redis-compatible. An empty store has an empty log. There is no file header, manifest, rollover, or compaction. Other files are left untouched.

## AOF record

| Byte offset | Field |
|---:|---|
| 0 | `u64` tenant ID |
| 8 | `u32` key length |
| 12 | `u32` value length |
| 16 | `u32` CRC of bytes 0–15 |
| 20 | key bytes, immediately followed by value bytes |
| 20 + key length + value length | `u32` CRC of all preceding bytes in this record, including the first CRC |

Each record adds 24 bytes beyond its key and value. Recovery reads from byte zero, with later records replacing earlier values for the same tenant/key. It repairs only a short last header or a short last body/checksum following a verified header. A header checksum mismatch, out-of-format length, or record checksum mismatch fails startup without modifying the log. Repair truncates to the last complete record. Recovery syncs the log before serving even when no truncation was needed, then syncs the directory.

The server only initializes an empty directory. It may create `LOCK` itself before checking the directory, but it does not treat a pre-existing `LOCK` without a log as a fresh store. Initialization creates and syncs the log and its directory before serving. The implementation targets a local filesystem with OS file locking and file/directory sync, tested on Linux. Removing whole records or truncating acknowledged data is outside the crash model and may be undetectable; see [recovery limits](architecture.md#6-recovery).

**Implementation:** [record encoding and checks](../crates/kv-store/src/format.rs), [file creation and recovery](../crates/kv-store/src/disk.rs).

## Serving limits and disk space

The default bind address is `127.0.0.1:0` and the default tenant is 1. Run with `--data-dir DIR`. The server accepts RESP2 arrays of bulk strings for case-insensitive `GET key` and `SET key value`. Bulk lengths and array counts use nonnegative decimal digits and all delimiters use CRLF. Missing returns `$-1`; an empty value returns `$0` with an empty body. The server handles one frame at a time per connection. Each frame and each reply have their own absolute deadline. The frame deadline is not a deadline for an already admitted SET to complete.

| Limit | Default |
| --- | ---: |
| Connections and queued SETs | 128 each |
| Key, value, and entire request | 1 KiB, 1 MiB, and 1 MiB + 2 KiB |
| Header and argument count | Fixed at 64 bytes including marker and CRLF; 8 arguments |
| In-flight bytes | 64 MiB, including request frames, decoded payload copies, retained read values, and encoded replies |
| Tenant and node logical quotas | 512 MiB each, charged for keys and current values |
| Batch cap | 4 MiB |
| Socket I/O timeout | 5 seconds |

The request limit includes all RESP framing. A request frame and its decoded copies coexist during admission; a read value and its encoded reply coexist during sending. Allow roughly twice the largest payload plus framing in the in-flight budget. A 64 MiB value needs more than 128 MiB to send. Headers and argument counts are constants in the [shared codec](../crates/protocol/src/lib.rs); other limits use server options.

Every successful SET consumes log space, including same-size or shrinking overwrites. There is no application limit on log size. Filesystem capacity and file-size limits can cause append or sync failure, which reports an uncertain outcome and disables later writes. GET remains available from the published map; restarting does not reclaim obsolete records. Compaction and rollover are [deliberately omitted extensions](architecture.md#7-compaction).

## Controls

`shutdown` on stdin is the orderly shutdown command. Other input lines and EOF do not stop the server. A successful SET sends `+OK`. Definite failures use the rejection codes in the design; an attempted append whose result cannot be established returns `-ERR OUTCOME_UNKNOWN`. Malformed or oversized frames close the connection; complete unsupported commands receive `-ERR INVALID_REQUEST` without closing it.

Neither server supports fault controls or experimental modes. Append and sync errors disable later writes. See [validation coverage](validation.md) for checks of these guarantees and their limits.

Neither server exports metrics. Byte counters enforce admission and logical quotas, not disk headroom. Benchmark results apply to their recorded source revisions and counter definitions.
