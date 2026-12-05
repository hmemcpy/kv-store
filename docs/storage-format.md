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

Each record adds 24 bytes to the key and value. Recovery starts at byte zero and keeps the last value for each tenant and key. It removes a short final header or the incomplete data after a valid header. A bad header checksum, a length outside the format limits, or a bad record checksum stops startup and leaves the log unchanged. Before serving, recovery syncs the log and then the directory, even if it trimmed nothing.

The server only initializes an empty directory. It may create `LOCK` itself before checking the directory, but it does not treat a pre-existing `LOCK` without a log as a fresh store. Initialization creates and syncs the log and its directory before serving. The implementation targets a local filesystem with OS file locking and file/directory sync, tested on Linux. Removing whole records or truncating acknowledged data is outside the crash model and may be undetectable; see [recovery limits](architecture.md#6-recovery).

**Implementation:** [record encoding and checks](../crates/kv-store/src/format.rs), [file creation and recovery](../crates/kv-store/src/disk.rs).

## When recovery refuses the log

A record may have all its bytes and still fail a checksum. Recovery stops because it cannot tell which data was acknowledged. There is no repair command.

Prefer restoring a known-good backup. If a valid prefix is all you can recover, stop any server using the directory and make a copy of the entire directory. On the copy, use the layout above to check records from byte zero and find the end of the last consecutive record whose lengths and both checksums are valid. Stop at the first bad record. Truncate the copy only if the store owner accepts losing everything after that point, which can include writes that received OK. Keep the original. Start the server against the repaired copy. It syncs the log before serving.

## Serving limits and disk space

The default bind address is `127.0.0.1:0` and the default tenant is 1. Run with `--data-dir DIR`. The server accepts RESP2 arrays of bulk strings for case-insensitive `GET key` and `SET key value`. Bulk lengths and array counts use nonnegative decimal digits and all delimiters use CRLF. Missing returns `$-1`; an empty value returns `$0` with an empty body. The server handles one frame at a time per connection. Each frame and each reply have their own absolute deadline. The frame deadline is not a deadline for an already admitted SET to complete.

| Limit | Default |
| --- | ---: |
| Connections and queued SETs | 128 each |
| Key, value, and entire request | 1 KiB, 1 MiB, and 1 MiB + 2 KiB |
| Header and argument count | Fixed at 64 bytes including marker and CRLF; 8 arguments |
| In-flight bytes | 64 MiB, including active request frames, queued SET payloads, and retained read values |
| Tenant and node logical quotas | 512 MiB each, charged for keys and current values |
| Batch cap | 4 MiB |
| Socket I/O timeout | 5 seconds |

The request limit counts the whole RESP message. The reader stores each bulk argument directly in its own buffer and moves the key and value out without copying, so a large SET needs only its framed size in the in-flight budget (just above 64 MiB for a 64 MiB value). Once decoded, the reservation shrinks to the key and value bytes until the SET completes. GET replies stream the shared value directly with vectored writes, so a read charges only the value's own size. Headers and argument counts are constants in the [shared codec](../crates/protocol/src/lib.rs); other limits use server options.

Every successful SET grows the log, even when it replaces a larger value with a smaller one. The server sets no size cap on the log. If appending or syncing fails, affected writes have an unknown outcome and later writes are refused. GET still reads the last published values. Restarting keeps the old records. Compaction and rollover are [deliberately omitted extensions](architecture.md#7-compaction).

## Controls

`shutdown` on stdin is the orderly shutdown command. Other input lines and EOF do not stop the server. A successful SET sends `+OK`. Definite failures use the rejection codes in the design; an attempted append whose result cannot be established returns `-ERR OUTCOME_UNKNOWN`. Malformed or oversized frames close the connection; complete unsupported commands receive `-ERR INVALID_REQUEST` without closing it.

Neither server supports fault controls or experimental modes. Append and sync errors disable later writes. See [validation coverage](validation.md) for checks of these guarantees and their limits.

Neither server exports metrics. The byte counters track memory limits and current key and value sizes. They do not check free disk space.
