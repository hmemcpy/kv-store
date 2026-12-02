# Storage comparison controls

> Historical guide. These policies and experimental formats have been removed. Use the source at [8680a87](https://github.com/hmemcpy/kv-store/commit/8680a87e253833354852798b693e5565fdb6b9a9) for these commands; current binaries support only [v1](storage-format.md).

`kv-experiment` exposes the following policies only when built with `experiments`. Use disposable data directories and a separate control directory per process. `kv-server` does not accept `--experiment` and continues to use baseline v1. The policies are separate experiments, not supported production switches or interchangeable formats.

| Matrix row | `--experiment` | Segments written | Difference from the reference |
| --- | --- | --- | --- |
| S01 | `trailing-checksum` | v3 | Drop the record header checksum bytes. Retain the trailing checksum over the length fields and payload. An in-range damaged length can be mistaken for a short tail before the trailer is read. |
| S02 | `length-only` | v4 | Drop both record checksums. Still validate lengths, segment headers and manifests. Complete payload corruption can pass unnoticed. |
| S03 | `checksums-only-sealed` | v1 | Ignore the manifest's exact sealed byte length but still reject incomplete or corrupt sealed records. Physical accounting uses the replayed sealed length, not the stale manifest length. |
| S04 | `strict-tail` | v1 | Refuse startup on an incomplete active tail instead of truncating it. Complete corrupt records are errors in either policy. |
| S05 | `filename-scan` | v1 | Discover recognizable regular files `segment-{id:020}.aof`, replay increasing numeric ID, use the largest as active. `MANIFEST` is not startup authority. Normal writer manifest writes and fault hooks remain as a shadow for experiments. This has no durable replay-set or high-water guarantee. |
| S08 | `version-dispatch`, `latest-only` | v2 | Dispatch reads v1 or v2 per segment and switches an old v1 active to a newly installed v2 active before readiness. Latest-only reads v2 only. Neither accepts an unknown version. |
| S09 | `unprotected` | v1 | Open the normal `LOCK` marker but deliberately omit the OS advisory lock. An independently started process can therefore use its own stale map and writer on the same directory. |

## Byte offsets for independent fixtures

The v1 manifest is unchanged. All segment headers are 24 bytes: `KVSTOREA` at 0, `u32` format tag at 8, `u64` segment ID at 12, and CRC32C of bytes 0–19 at 20. All integers are little-endian. An unknown-version fixture must recompute the header CRC after changing the tag; otherwise it tests header corruption.

| Segment tag | Tenant `u64` | Key length `u32` | Value length `u32` | Header CRC | Key, then value | Trailing CRC | Per-record overhead |
| --- | ---: | ---: | ---: | ---: | ---: | --- | ---: |
| 1 (baseline) | 0 | 8 | 12 | 16 | 20 | `20 + key length + value length` | 24 B |
| 2 (new) | 0 | 12 | 8 | 16 | 20 | `20 + key length + value length` | 24 B |
| 3 (trailing only) | 0 | 8 | 12 | absent | 16 | `16 + key length + value length` | 20 B |
| 4 (length only) | 0 | 8 | 12 | absent | 16 | absent | 16 B |

Record offsets are relative to each record's start. The header checksum covers the first 16 bytes; a trailer covers every preceding byte of its record. `--max-key-bytes` and `--max-value-bytes` are current SET admission bounds, not historical decoding bounds. The format caps remain 1 MiB key and 64 MiB value. GET accepts historical keys up to the format cap, subject to the request and in-flight byte budgets. For S03, the first sealed ID and expected exact length are at manifest offsets 40 and 48, respectively. Keep the original manifest when shortening that segment.

## Reproduce the targeted checks

Use the combined source with the core experiment front end, plus an untouched checkout of [6ad7092](https://github.com/hmemcpy/kv-store/commit/6ad709238830ed93f161b5e16146a2d0dc1068cb) for the genuine old writer. S08 asks that writer to create its old data through ordinary RESP requests; it does not substitute hand-encoded records or edited version tags.

```sh
old=.amp/in/orb-backup/storage-old-source
mkdir -p "$old"
git archive 6ad709238830ed93f161b5e16146a2d0dc1068cb | tar -x -C "$old"
cargo build --locked --manifest-path "$old/Cargo.toml" -p kv-store \
  --features fault-injection --bin kv-server
cargo build --locked -p kv-store --features experiments,fault-injection --bins
cargo build --locked -p kv-validation --bins
target/debug/kv-compare \
  --baseline target/debug/kv-server --storage-experiment target/debug/kv-experiment \
  --historical-server "$old/target/debug/kv-server" \
  --row S01 --row S02 --row S03 --row S04 --row S05 --row S08 --row S09 \
  --output .amp/in/orb-backup/storage-fixtures-new
```

Use a new output path on each run. The Rust runner saves histories, hook events, and observations, and checks the expected differences. See [validation.md](validation.md) for all rows. Correctness checks do not run matched timing trials.

## Observed controls

Ran on Linux x86-64 6.1.189+, ext4, Rust 1.91.1, with debug builds. The tested source was 6ad7092 plus this storage source and the core wired preview (`kv-storage-wired-preview.tar.gz`, SHA-256 `0cadcc29891a21c54adb55c4c08287aa4ef116ba1ca43404ffe42876236da30a`), formatted in a scratch copy. Workspace format/check/all-feature Clippy and 30 tests passed there. The no-feature check passed with the preview's unused `Config.experiment` warning. The common baseline validator passed 20/20 scenarios against the integrated `kv-server`.

| Row | Targeted result |
| --- | --- |
| S01 | A 1-byte key and 8-byte value took 33 v1 or 29 v3 record bytes, verified by disk length and queued-admission event. Both formats repaired a real partial append. Changing the first value-length word at absolute offset 36 from 8 to 64 caused v1 to refuse without truncating; v3 instead served the key as missing, truncated its file to the 24-byte header, and still returned missing after another restart. |
| S02 | The same v4 workload took 25 record bytes. After replacing the first value byte (`a` to `Z`, absolute offset 41 in v4 and 45 in v1), length-only served `Zbcdefgh`; baseline and trailing-checksum refused their corresponding payload flips. Untouched v1/v3/v4 all served the original value after restart. |
| S03 | Rotation at 106 bytes sealed two complete records. Removing the second whole record left 65 bytes. Baseline refused the mismatch; checksums-only started with `r1` and `r3` present but `r2` missing. Both refused a byte cut; the unmodified control returned all three values. |
| S04 | Fault control `append_partial.fail` was consumed and returned `OUTCOME_UNKNOWN`. The 5-byte header prefix and 22-byte body prefix were measured on disk. Baseline repaired and preserved the old value on two restarts; strict-tail refused twice and left the bytes alone. A complete corrupt record was refused under both policies. |
| S05 | Captured old and new manifest sides at actual `rotation_before_manifest` and `manifest_after_rename` hits; the next segment had no appended records in either image. For an orphan control, copied a genuine extra record into valid higher-ID file 9 (patched identity and header CRC only). Baseline ignored it in both images; filename scan replayed it and appended a new record to file 9. Removing listed file 1 caused baseline refusal; scan started but lacked its records. These are namespace fixtures, not physical directory-sync crash trials. |
| S08 | The old binary's v1 bytes remained unchanged when dispatch installed v2; it created an empty v2 active before `LISTENING` and wrote a record with the new field ordering. Mixed v1/v2 restart returned both values. Key/value admission lowered to 1/2 bytes rejected new oversize SETs without appending, but historical bytes remained. Latest-only refused old and mixed data and accepted fresh v2, which dispatch also read. Both refused a CRC-valid v99 header. `kv-server` refused v2 and its experiment switch. |
| S09 | Normal startup refused a second process. Both unprotected processes reached `LISTENING`. The first paused at `before_sync`, the second acknowledged a different key, then the first was released and acknowledged. Each owner's GET of the other acknowledged key returned missing. A single reference process later replayed both keys. This demonstrates live history failure, not lost acknowledgments for this interleaving. |

Remaining: run the independent comparison runner and matched release trials on the final integrated revisions. Record aggregate `append_ns` and `recovery_ns` with `batch_bytes` and physical log length when attributing cost; append includes encoding and issuing writes, and recovery includes startup work beyond decoding. CPU-only encoding/replay is unavailable from these controls. No latency winner, crossover or physical power-loss claim follows from this run.
