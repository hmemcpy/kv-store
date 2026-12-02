use crate::{Fixture, bulk, closed, equal, error, get, set};
use kv_validation::{Client, Reply, Result};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

const SEGMENT_HEADER: usize = 24;
const RECORD_HEADER: usize = 20;
const MANIFEST: &str = "MANIFEST";

fn crc32c(bytes: &[u8]) -> u32 {
    let mut crc = u32::MAX;
    for &byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ ((crc & 1).wrapping_neg() & 0x82f6_3b78);
        }
    }
    !crc
}

fn checksum(buffer: &mut Vec<u8>) {
    buffer.extend(crc32c(buffer).to_le_bytes());
}

fn segment(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("segment-{id:020}.aof"))
}

fn record(tenant: u64, key: &[u8], value: &[u8]) -> Result<Vec<u8>> {
    let mut bytes = tenant.to_le_bytes().to_vec();
    bytes.extend(u32::try_from(key.len())?.to_le_bytes());
    bytes.extend(u32::try_from(value.len())?.to_le_bytes());
    checksum(&mut bytes);
    bytes.extend(key);
    bytes.extend(value);
    checksum(&mut bytes);
    Ok(bytes)
}

fn write_segment(dir: &Path, id: u64, version: u32, records: &[Vec<u8>]) -> Result<u64> {
    let mut bytes = b"KVSTOREA".to_vec();
    bytes.extend(version.to_le_bytes());
    bytes.extend(id.to_le_bytes());
    checksum(&mut bytes);
    for record in records {
        bytes.extend(record);
    }
    fs::write(segment(dir, id), &bytes)?;
    Ok(u64::try_from(bytes.len())?)
}

fn write_manifest(dir: &Path, version: u32, active: u64, sealed: &[(u64, u64)]) -> Result<()> {
    let highest = sealed
        .iter()
        .map(|entry| entry.0)
        .chain([active])
        .max()
        .ok_or("no segments")?;
    let mut bytes = b"KVSTOREM".to_vec();
    bytes.extend(version.to_le_bytes());
    bytes.extend(1_u64.to_le_bytes());
    bytes.extend(highest.to_le_bytes());
    bytes.extend(active.to_le_bytes());
    bytes.extend(u32::try_from(sealed.len())?.to_le_bytes());
    for &(id, length) in sealed {
        bytes.extend(id.to_le_bytes());
        bytes.extend(length.to_le_bytes());
    }
    checksum(&mut bytes);
    fs::write(dir.join(MANIFEST), bytes)?;
    Ok(())
}

fn overwrite(dir: &Path, id: u64, offset: usize, update: impl FnOnce(&mut [u8])) -> Result<()> {
    let path = segment(dir, id);
    let mut bytes = fs::read(&path)?;
    update(
        bytes
            .get_mut(offset..)
            .ok_or("bad corruption fixture offset")?,
    );
    fs::write(path, bytes)?;
    Ok(())
}

pub fn corruption(binary: &Path) -> Result<()> {
    // Header CRC must be checked before an in-bound corrupt length can be
    // interpreted as a recoverable short active tail.
    for case in [
        "bad-length",
        "bad-payload",
        "valid-crc-impossible-length",
        "bad-sealed-payload",
        "sealed-short-header",
        "sealed-record-boundary",
        "missing-active",
        "missing-sealed",
        "missing-manifest",
        "bad-manifest-crc",
        "bad-segment-header",
    ] {
        let f = Fixture::new(binary, case)?;
        let baseline = record(1, b"k", b"value")?;
        let sealed_len = write_segment(
            &f.data,
            1,
            1,
            &[baseline.clone(), record(1, b"j", b"other")?],
        )?;
        write_segment(&f.data, 2, 1, &[baseline])?;
        write_manifest(&f.data, 1, 2, &[(1, sealed_len)])?;
        let active = segment(&f.data, 2);
        let sealed = segment(&f.data, 1);
        let manifest = f.data.join(MANIFEST);
        match case {
            "bad-length" => overwrite(&f.data, 2, SEGMENT_HEADER + 12, |tail| tail[0] = 120)?,
            "bad-payload" => overwrite(&f.data, 2, SEGMENT_HEADER + RECORD_HEADER + 1, |tail| {
                tail[0] ^= 1
            })?,
            "valid-crc-impossible-length" => overwrite(&f.data, 2, SEGMENT_HEADER, |tail| {
                tail[8..12].copy_from_slice(&1_048_577_u32.to_le_bytes());
                let crc = crc32c(&tail[..16]);
                tail[16..20].copy_from_slice(&crc.to_le_bytes());
            })?,
            "bad-sealed-payload" => {
                overwrite(&f.data, 1, SEGMENT_HEADER + RECORD_HEADER + 1, |tail| {
                    tail[0] ^= 1
                })?
            }
            "sealed-short-header" => OpenOptions::new()
                .write(true)
                .open(sealed)?
                .set_len(sealed_len - 26)?,
            "sealed-record-boundary" => OpenOptions::new()
                .write(true)
                .open(sealed)?
                .set_len(sealed_len - 30)?,
            "missing-active" => fs::remove_file(active)?,
            "missing-sealed" => fs::remove_file(sealed)?,
            "missing-manifest" => fs::remove_file(manifest)?,
            "bad-manifest-crc" => {
                let mut bytes = fs::read(&manifest)?;
                bytes[12] ^= 1;
                fs::write(manifest, bytes)?;
            }
            "bad-segment-header" => overwrite(&f.data, 2, 20, |tail| tail[0] ^= 1)?,
            _ => return Err("unknown corruption case".into()),
        }
        f.refuse(&[]).map_err(|e| format!("{case}: {e}"))?;
    }
    for short_len in [8, RECORD_HEADER + 2] {
        let f = Fixture::new(binary, "active-tail")?;
        let last_boundary = write_segment(&f.data, 1, 1, &[record(1, b"old", b"kept")?])?;
        write_manifest(&f.data, 1, 1, &[])?;
        let active = segment(&f.data, 1);
        OpenOptions::new()
            .append(true)
            .open(&active)?
            .write_all(&record(1, b"tail", b"not-a-record")?[..short_len])?;
        let server = f.start(&[])?;
        equal(
            "short tail truncated before readiness",
            fs::metadata(&active)?.len(),
            last_boundary,
        )?;
        let mut client = server.connect()?;
        equal("valid prefix recovered", client.get(b"old")?, bulk(b"kept"))?;
        equal(
            "partial SET missing",
            client.get(b"tail")?,
            Reply::Bulk(None),
        )?;
        equal(
            "append after tail repair",
            client.set(b"new", b"kept-too")?,
            Reply::Ok,
        )?;
        server.shutdown()?;
        let server = f.start(&[])?;
        let mut client = server.connect()?;
        equal(
            "second restart still has prefix",
            client.get(b"old")?,
            bulk(b"kept"),
        )?;
        equal(
            "second restart sees new append",
            client.get(b"new")?,
            bulk(b"kept-too"),
        )?;
        server.shutdown()?;
    }
    Ok(())
}

pub fn historical(binary: &Path) -> Result<()> {
    let f = Fixture::new(binary, "historical-v1")?;
    let old = b"legacy\0value\r\n";
    let len = write_segment(
        &f.data,
        1,
        1,
        &[
            record(1, b"q", old)?,
            record(1, b"long-key", b"v")?,
            record(2, b"q", b"other-tenant")?,
        ],
    )?;
    write_segment(&f.data, 2, 1, &[])?;
    // A valid, newer orphan must not participate in replay. A foreign file
    // must not be confused with a recognizable cleanup candidate.
    write_segment(&f.data, 9, 1, &[record(1, b"q", b"unlisted")?])?;
    let foreign = f.data.join("segment-foreign");
    fs::write(&foreign, b"foreign")?;
    write_manifest(&f.data, 1, 2, &[(1, len)])?;
    let args = [
        "--max-key-bytes",
        "1",
        "--max-value-bytes",
        "2",
        "--tenant-quota-bytes",
        "14",
    ];
    let server = f.start(&args)?;
    let mut client = server.connect()?;
    equal(
        "read historical oversized value after lowering limits",
        client.get(b"q")?,
        bulk(old),
    )?;
    equal(
        "historical long key remains readable under the lowered SET key cap",
        client.get(b"long-key")?,
        bulk(b"v"),
    )?;
    for (key, value) in [(b"new-long".as_slice(), b"x".as_slice()), (b"l", b"new")] {
        let mut rejected = server.connect()?;
        error(
            "new SET exceeds lowered admission cap",
            rejected.set(key, value)?,
            "TOO_LARGE",
        )?;
        closed(&mut rejected)?;
    }
    error(
        "new growth while above lowered quota",
        client.set(b"a", b"x")?,
        "QUOTA_EXCEEDED",
    )?;
    equal(
        "shrink can return below quota",
        client.set(b"q", b"xy")?,
        Reply::Ok,
    )?;
    equal("growth at exact quota", client.set(b"a", b"x")?, Reply::Ok)?;
    error(
        "growth above quota",
        client.set(b"b", b"x")?,
        "QUOTA_EXCEEDED",
    )?;
    server.shutdown()?;
    equal(
        "foreign file survives cleanup",
        fs::read(foreign)?,
        b"foreign".to_vec(),
    )?;
    let server = f.start(&[])?;
    let mut client = server.connect()?;
    equal(
        "formerly oversized key preserved",
        client.get(b"long-key")?,
        bulk(b"v"),
    )?;
    equal(
        "quota-rejected key absent from replay",
        client.get(b"b")?,
        Reply::Bulk(None),
    )?;
    for key in [b"new-long".as_slice(), b"l"] {
        equal(
            "oversize SET absent after restart",
            client.get(key)?,
            Reply::Bulk(None),
        )?;
    }
    equal("new overwrite survives", client.get(b"q")?, bulk(b"xy"))?;
    server.shutdown()?;

    let server = f.start(&["--tenant", "2"])?;
    equal(
        "tenant ID retained by fixture replay",
        server.connect()?.get(b"q")?,
        bulk(b"other-tenant"),
    )?;
    server.shutdown()?;

    for (segment_version, manifest_version) in [(2, 1), (1, 2)] {
        let f = Fixture::new(binary, "unsupported-format")?;
        write_segment(&f.data, 1, segment_version, &[])?;
        write_manifest(&f.data, manifest_version, 1, &[])?;
        f.refuse(&[])?;
    }
    Ok(())
}

fn segment_ids(dir: &Path) -> Result<Vec<u64>> {
    let mut ids = Vec::new();
    for entry in fs::read_dir(dir)? {
        let name = entry?.file_name();
        if let Some(id) = name
            .to_str()
            .and_then(|n| n.strip_prefix("segment-")?.strip_suffix(".aof"))
            && id.len() == 20
            && id.bytes().all(|b| b.is_ascii_digit())
        {
            ids.push(id.parse()?);
        }
    }
    ids.sort_unstable();
    Ok(ids)
}

pub fn slow_reader(binary: &Path) -> Result<()> {
    let f = Fixture::new(binary, "slow-reader")?;
    let value = vec![b'v'; 16 * 1024 * 1024];
    write_segment(&f.data, 1, 1, &[record(1, b"big", &value)?])?;
    write_manifest(&f.data, 1, 1, &[])?;
    let server = f.start(&["--max-connections", "2", "--io-timeout-ms", "750"])?;
    let mut slow = server.connect()?;
    let mut peer = server.connect()?;
    equal(
        "peer was admitted",
        peer.get(b"big-missing")?,
        Reply::Bulk(None),
    )?;
    slow.send(
        &[
            get(b"big").encode(),
            set(b"pipelined", b"must-not-execute").encode(),
        ]
        .concat(),
    )?;
    equal(
        "large reply began without being drained",
        slow.peek(Duration::from_secs(2))?,
        Some(b'$'),
    )?;
    equal(
        "a writer is not blocked by slow socket output",
        peer.set(b"big", b"replacement")?,
        Reply::Ok,
    )?;

    // Keep the slow socket unread. Wait for the server to free that slot; keep
    // the peer slot occupied by calling it every round, below its idle timeout.
    let start = Instant::now();
    loop {
        let mut candidate = Client::connect(server.address(), Duration::from_millis(500))?;
        match candidate.get(b"big") {
            Ok(reply) => {
                equal("new connection sees overwrite", reply, bulk(b"replacement"))?;
                break;
            }
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::UnexpectedEof
                        | std::io::ErrorKind::ConnectionReset
                        | std::io::ErrorKind::BrokenPipe
                ) => {}
            Err(e) => return Err(e.into()),
        }
        if start.elapsed() > Duration::from_secs(3) {
            return Err("slow reader kept its connection slot after the write deadline".into());
        }
        equal(
            "peer remains live",
            peer.get(b"pipelined")?,
            Reply::Bulk(None),
        )?;
        std::thread::sleep(Duration::from_millis(25));
    }
    equal(
        "closed session did not execute pipelined SET",
        peer.get(b"pipelined")?,
        Reply::Bulk(None),
    )?;
    server.shutdown()
}

pub fn batch_boundary(binary: &Path) -> Result<()> {
    let args = [
        "--max-key-bytes",
        "1",
        "--max-value-bytes",
        "39",
        "--batch-bytes",
        "64",
    ];
    for partial in [false, true] {
        let f = Fixture::new(binary, "batch-boundary")?;
        let server = f.start(&args)?;
        let mut head = server.connect()?;
        let mut first = server.connect()?;
        let mut second = server.connect()?;
        let mut next = server.connect()?;
        f.point("before_append", "pause")?;
        head.send(&set(b"s", b"").encode())?;
        f.controls.wait_hit("before_append")?;
        let mut seq = f
            .controls
            .wait_event(0, "queued_admission", |_| true)?
            .sequence;
        // Records are 31, 33 and 32 bytes. First two fit exactly; the third
        // must be carried to the next batch, not dropped or reordered.
        for (client, value) in [
            (&mut first, b"first!".as_slice()),
            (&mut second, b"second!!"),
            (&mut next, b"third!!"),
        ] {
            client.send(&set(b"k", value).encode())?;
            seq = f
                .controls
                .wait_event(seq, "queued_admission", |_| true)?
                .sequence;
        }
        f.point("after_publish", "pause")?;
        f.controls.clear("before_append", "pause")?;
        f.controls.wait_hit("after_publish")?;
        if partial {
            // Complete first record plus 21 bytes of the second. The third
            // job must get a definite rejection and never supersede the prefix.
            f.controls.arm("append_partial", "fail", b"52")?;
        } else {
            f.point("after_append", "pause")?;
        }
        f.controls.clear("after_publish", "pause")?;
        equal("head acknowledged", head.read_reply()?, Reply::Ok)?;
        if partial {
            error(
                "first record uncertain",
                first.read_reply()?,
                "OUTCOME_UNKNOWN",
            )?;
            error(
                "second record uncertain",
                second.read_reply()?,
                "OUTCOME_UNKNOWN",
            )?;
            error(
                "later batch never appended",
                next.read_reply()?,
                "WRITES_UNAVAILABLE",
            )?;
            equal(
                "partial append never publishes",
                head.get(b"k")?,
                Reply::Bulk(None),
            )?;
        } else {
            f.controls.wait_hit("after_append")?;
            let ids = segment_ids(&f.data)?;
            let id = *ids.first().ok_or("missing active segment")?;
            equal(
                "second batch used exactly its 64-byte cap",
                fs::metadata(segment(&f.data, id))?.len(),
                24 + 25 + 64,
            )?;
            f.controls.clear("after_append", "pause")?;
            equal("first overwrite accepted", first.read_reply()?, Reply::Ok)?;
            equal("second overwrite accepted", second.read_reply()?, Reply::Ok)?;
            equal("deferred overwrite accepted", next.read_reply()?, Reply::Ok)?;
            equal(
                "later accepted write wins in memory",
                head.get(b"k")?,
                bulk(b"third!!"),
            )?;
        }
        server.shutdown()?;
        let server = f.start(&args)?;
        let mut client = server.connect()?;
        equal(
            "acknowledged earlier batch survives",
            client.get(b"s")?,
            bulk(b""),
        )?;
        equal(
            "replay yields only complete records, in order",
            client.get(b"k")?,
            bulk(if partial { b"first!" } else { b"third!!" }),
        )?;
        server.shutdown()?;
    }
    Ok(())
}

pub fn rotation(binary: &Path) -> Result<()> {
    let args = [
        "--max-key-bytes",
        "8",
        "--max-value-bytes",
        "64",
        "--segment-bytes",
        "128",
    ];
    for (point, action) in [
        ("rotation_before_manifest", "crash"),
        ("manifest_after_rename", "crash"),
        ("manifest_after_rename", "fail"),
    ] {
        let f = Fixture::new(binary, "rotation")?;
        let mut server = f.start(&args)?;
        let mut client = server.connect()?;
        equal(
            "fill initial segment to threshold",
            client.set(b"firstkey", &[b'a'; 64])?,
            Reply::Ok,
        )?;
        let first = fs::read(f.data.join(MANIFEST))?;
        f.point(point, action)?;
        client.send(&set(b"next-key", &[b'b'; 64]).encode())?;
        f.controls.wait_hit(point)?;
        if action == "crash" {
            equal(
                "rotation fault crashed server",
                server.wait_exit()?.success(),
                false,
            )?;
            closed(&mut client)?;
        } else {
            error(
                "failed rotation did not append",
                client.read_reply()?,
                "WRITES_UNAVAILABLE",
            )?;
            error(
                "directory-sync failure disables writes",
                client.set(b"future", b"c")?,
                "WRITES_UNAVAILABLE",
            )?;
            equal(
                "read remains available after failure",
                client.get(b"firstkey")?,
                bulk(&[b'a'; 64]),
            )?;
            server.shutdown()?;
        }
        let ids = segment_ids(&f.data)?;
        equal(
            "keep old and new segments through uncertain install",
            ids.len(),
            2,
        )?;
        let before_rename = point == "rotation_before_manifest";
        equal(
            "rotation manifest side",
            fs::read(f.data.join(MANIFEST))? == first,
            before_rename,
        )?;
        equal(
            "no append to new active until manifest is durable",
            fs::metadata(segment(&f.data, ids[1]))?.len(),
            u64::try_from(SEGMENT_HEADER)?,
        )?;
        f.controls.clear(point, action)?;
        let server = f.start(&args)?;
        let mut client = server.connect()?;
        equal(
            "acknowledged old active survives",
            client.get(b"firstkey")?,
            bulk(&[b'a'; 64]),
        )?;
        equal(
            "next write never appended",
            client.get(b"next-key")?,
            Reply::Bulk(None),
        )?;
        equal(
            "writes resume after restart",
            client.set(b"next-key", &[b'b'; 64])?,
            Reply::Ok,
        )?;
        server.shutdown()?;
        let server = f.start(&args)?;
        let mut client = server.connect()?;
        equal(
            "old data survives subsequent successful rotation",
            client.get(b"firstkey")?,
            bulk(&[b'a'; 64]),
        )?;
        equal(
            "new active survives second restart",
            client.get(b"next-key")?,
            bulk(&[b'b'; 64]),
        )?;
        server.shutdown()?;
    }
    Ok(())
}

const COMPACTION: &[&str] = &[
    "--compaction-min-reclaim-bytes",
    "1",
    "--segment-bytes",
    "4096",
];

fn compactable(f: &Fixture<'_>) -> Result<()> {
    let mut records = (0..64)
        .map(|i| record(1, b"hot", &[i; 60]))
        .collect::<Result<Vec<_>>>()?;
    records.push(record(1, b"keep", b"cold")?);
    let first = write_segment(&f.data, 1, 1, &records[..32])?;
    let second = write_segment(&f.data, 2, 1, &records[32..])?;
    write_segment(&f.data, 3, 1, &[])?;
    write_manifest(&f.data, 1, 3, &[(1, first), (2, second)])
}

pub fn compaction(binary: &Path) -> Result<()> {
    for (point, action) in [
        ("compaction_output_synced", "crash"),
        ("compaction_before_manifest", "crash"),
        ("manifest_after_rename", "crash"),
        ("manifest_after_rename", "fail"),
        ("compaction_after_manifest", "crash"),
        ("before_obsolete_delete", "crash"),
        ("before_obsolete_delete", "pause"),
    ] {
        let f = Fixture::new(binary, "compaction")?;
        compactable(&f)?;
        let old_manifest = fs::read(f.data.join(MANIFEST))?;
        f.point("compaction_output_synced", "pause")?;
        let mut server = f.start(COMPACTION)?;
        let mut client = server.connect()?;
        equal(
            "trigger compaction check",
            client.set(b"trigger", b"check")?,
            Reply::Ok,
        )?;
        f.controls.wait_hit("compaction_output_synced")?;
        equal(
            "sealed prefix still visible",
            client.get(b"hot")?,
            bulk(&[63; 60]),
        )?;
        equal(
            "active append while compaction is paused",
            client.set(b"hot", b"active-new")?,
            Reply::Ok,
        )?;
        if point == "compaction_output_synced" {
            f.controls.arm(point, action, b"")?;
        } else {
            f.point(point, action)?;
        }
        f.controls.clear("compaction_output_synced", "pause")?;
        f.controls.wait_hit(point)?;
        if action == "crash" {
            equal(
                "compaction hook terminated process",
                server.wait_exit()?.success(),
                false,
            )?;
        }
        let before_rename = matches!(
            point,
            "compaction_output_synced" | "compaction_before_manifest"
        );
        equal(
            "correct manifest side of compaction fault",
            fs::read(f.data.join(MANIFEST))? == old_manifest,
            before_rename,
        )?;
        for id in [1, 2, 3] {
            equal(
                "retain every old segment until deletion is safe",
                segment(&f.data, id).exists(),
                true,
            )?;
        }
        if action == "fail" {
            error(
                "compaction directory-sync failure disables writes",
                client.set(b"rejected", b"no")?,
                "WRITES_UNAVAILABLE",
            )?;
            equal(
                "newest value remained available",
                client.get(b"hot")?,
                bulk(b"active-new"),
            )?;
            server.shutdown()?;
            for id in [1, 2, 3] {
                equal(
                    "failed install still retains old files after shutdown",
                    segment(&f.data, id).exists(),
                    true,
                )?;
            }
        } else if action == "pause" {
            f.controls.clear(point, action)?;
            // Shutdown joins compaction and writer threads. The replacement
            // remains usable on two starts regardless of obsolete cleanup timing.
            server.shutdown()?;
        }
        f.controls.clear(point, action)?;
        let inert = ["--compaction-min-reclaim-bytes", "99999999"];
        for restart in 0..2 {
            let recovered = f.start(&inert)?;
            let mut check = recovered.connect()?;
            equal(
                "active overwrite beats either sealed prefix",
                check.get(b"hot")?,
                bulk(b"active-new"),
            )?;
            equal(
                "cold sealed key is not dropped",
                check.get(b"keep")?,
                bulk(b"cold"),
            )?;
            equal(
                "unrelated active write retained",
                check.get(b"trigger")?,
                bulk(b"check"),
            )?;
            equal(
                "no rejected write replayed",
                check.get(b"rejected")?,
                Reply::Bulk(None),
            )?;
            if restart == 0 {
                equal(
                    "append after compaction recovery",
                    check.set(b"post", b"restart")?,
                    Reply::Ok,
                )?;
            } else {
                equal(
                    "later write survives repeated restart",
                    check.get(b"post")?,
                    bulk(b"restart"),
                )?;
            }
            recovered.shutdown()?;
        }
    }
    Ok(())
}

pub fn compaction_memory(binary: &Path) -> Result<()> {
    let f = Fixture::new(binary, "compaction-memory")?;
    compactable(&f)?;
    f.point("compaction_output_synced", "pause")?;
    let old = fs::read(f.data.join(MANIFEST))?;
    let mut small = COMPACTION.to_vec();
    small.extend(["--compaction-memory-bytes", "1"]);
    let server = f.start(&small)?;
    equal(
        "writes continue with insufficient compaction memory",
        server.connect()?.set(b"trigger", b"check")?,
        Reply::Ok,
    )?;
    server.shutdown()?;
    equal(
        "unaffordable compaction not installed",
        fs::read(f.data.join(MANIFEST))?,
        old,
    )?;
    equal(
        "unaffordable output never synced",
        f.controls
            .path()
            .join("compaction_output_synced.hit")
            .exists(),
        false,
    )?;
    let server = f.start(COMPACTION)?;
    equal(
        "trigger with adequate compaction memory",
        server.connect()?.set(b"trigger", b"check")?,
        Reply::Ok,
    )?;
    f.controls.wait_hit("compaction_output_synced")?;
    f.controls.clear("compaction_output_synced", "pause")?;
    server.shutdown()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixture_checksums_match_published_crc32c_vector() {
        assert_eq!(crc32c(b"123456789"), 0xe306_9283);
    }
}
