use crate::{Fixture, bulk, closed, equal, error, get, set};
use kv_validation::v1_fixture::{crc32c, record, segment, write_manifest, write_segment};
use kv_validation::{Client, Reply, Result};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::time::{Duration, Instant};

const SEGMENT_HEADER: usize = 24;
const RECORD_HEADER: usize = 20;
const MANIFEST: &str = "MANIFEST";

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
    equal("historical oversized value", client.get(b"q")?, bulk(old))?;
    equal(
        "historical long key under lowered SET cap",
        client.get(b"long-key")?,
        bulk(b"v"),
    )?;
    for (key, value) in [(b"new-long".as_slice(), b"x".as_slice()), (b"l", b"new")] {
        let mut rejected = server.connect()?;
        error(
            "new SET exceeds lowered cap",
            rejected.set(key, value)?,
            "TOO_LARGE",
        )?;
        closed(&mut rejected)?;
    }
    error(
        "growth while above lowered quota",
        client.set(b"a", b"x")?,
        "QUOTA_EXCEEDED",
    )?;
    equal("shrink below quota", client.set(b"q", b"xy")?, Reply::Ok)?;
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
    for key in [b"b".as_slice(), b"new-long", b"l"] {
        equal(
            "rejected SET absent after restart",
            client.get(key)?,
            Reply::Bulk(None),
        )?;
    }
    equal("new overwrite survives", client.get(b"q")?, bulk(b"xy"))?;
    server.shutdown()?;
    let server = f.start(&["--tenant", "2"])?;
    equal(
        "tenant ID retained by replay",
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
        "writer not blocked by slow socket",
        peer.set(b"big", b"replacement")?,
        Reply::Ok,
    )?;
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
            return Err("slow reader retained slot past deadline".into());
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

pub fn rotation(binary: &Path) -> Result<()> {
    for fail_install in [false, true] {
        let f = Fixture::new(binary, "rotation")?;
        let args = [
            "--max-key-bytes",
            "8",
            "--max-value-bytes",
            "64",
            "--segment-bytes",
            "128",
        ];
        let server = f.start(&args)?;
        let mut client = server.connect()?;
        equal(
            "first segment",
            client.set(b"firstkey", &[b'a'; 64])?,
            Reply::Ok,
        )?;
        let first = fs::read(f.data.join(MANIFEST))?;
        if fail_install {
            // A real create_new collision fails manifest staging after the
            // new segment exists, before any new record can be appended.
            fs::write(f.data.join("MANIFEST.tmp"), b"occupied")?;
            error(
                "failed manifest staging",
                client.set(b"next-key", &[b'b'; 64])?,
                "WRITES_UNAVAILABLE",
            )?;
            error(
                "later writes disabled",
                client.set(b"future", b"c")?,
                "WRITES_UNAVAILABLE",
            )?;
            equal(
                "old manifest retained",
                fs::read(f.data.join(MANIFEST))?,
                first,
            )?;
            equal(
                "uninstalled active has no appended record",
                fs::metadata(segment(&f.data, 2))?.len(),
                24,
            )?;
        } else {
            equal(
                "rotate and append",
                client.set(b"next-key", &[b'b'; 64])?,
                Reply::Ok,
            )?;
            equal(
                "manifest changed",
                fs::read(f.data.join(MANIFEST))? != first,
                true,
            )?;
        }
        equal(
            "old key stays readable",
            client.get(b"firstkey")?,
            bulk(&[b'a'; 64]),
        )?;
        server.shutdown()?;
        for restart in 0..2 {
            let server = f.start(&args)?;
            let mut client = server.connect()?;
            equal(
                "old data survives rotation",
                client.get(b"firstkey")?,
                bulk(&[b'a'; 64]),
            )?;
            let expected = if fail_install && restart == 0 {
                Reply::Bulk(None)
            } else {
                bulk(&[b'b'; 64])
            };
            equal("new active replay", client.get(b"next-key")?, expected)?;
            if restart == 0 {
                equal(
                    "writes resume",
                    client.set(b"next-key", &[b'b'; 64])?,
                    Reply::Ok,
                )?;
            }
            server.shutdown()?;
        }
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

fn wait_compacted(f: &Fixture<'_>, client: &mut Client) -> Result<()> {
    let start = Instant::now();
    while segment(&f.data, 1).exists() || segment(&f.data, 2).exists() {
        equal(
            "cold key readable during compaction",
            client.get(b"keep")?,
            bulk(b"cold"),
        )?;
        if start.elapsed() > Duration::from_secs(10) {
            return Err("compaction did not retire its input".into());
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    Ok(())
}

pub fn compaction(binary: &Path) -> Result<()> {
    let f = Fixture::new(binary, "compaction")?;
    compactable(&f)?;
    let old_manifest = fs::read(f.data.join(MANIFEST))?;
    let server = f.start(COMPACTION)?;
    let mut client = server.connect()?;
    equal(
        "recovered latest sealed value",
        client.get(b"hot")?,
        bulk(&[63; 60]),
    )?;
    equal(
        "active overwrite",
        client.set(b"hot", b"active-new")?,
        Reply::Ok,
    )?;
    wait_compacted(&f, &mut client)?;
    equal(
        "replacement manifest installed",
        fs::read(f.data.join(MANIFEST))? != old_manifest,
        true,
    )?;
    server.shutdown()?;
    for restart in 0..2 {
        let recovered = f.start(&[])?;
        let mut check = recovered.connect()?;
        equal(
            "active overwrite beats compacted prefix",
            check.get(b"hot")?,
            bulk(b"active-new"),
        )?;
        equal("cold key retained", check.get(b"keep")?, bulk(b"cold"))?;
        if restart == 0 {
            equal(
                "post-compaction append",
                check.set(b"post", b"restart")?,
                Reply::Ok,
            )?;
        } else {
            equal(
                "later append survived",
                check.get(b"post")?,
                bulk(b"restart"),
            )?;
        }
        recovered.shutdown()?;
    }
    Ok(())
}

pub fn compaction_memory(binary: &Path) -> Result<()> {
    let f = Fixture::new(binary, "compaction-memory")?;
    compactable(&f)?;
    let old = fs::read(f.data.join(MANIFEST))?;
    let mut small = COMPACTION.to_vec();
    small.extend(["--compaction-memory-bytes", "1"]);
    let server = f.start(&small)?;
    equal(
        "writes continue without compaction memory",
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
        "old input retained",
        segment(&f.data, 1).exists() && segment(&f.data, 2).exists(),
        true,
    )?;
    let server = f.start(COMPACTION)?;
    let mut client = server.connect()?;
    wait_compacted(&f, &mut client)?;
    equal(
        "active value retained",
        client.get(b"trigger")?,
        bulk(b"check"),
    )?;
    server.shutdown()
}

#[cfg(test)]
mod tests;
