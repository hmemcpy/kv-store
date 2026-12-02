use crate::{Fixture, bulk, closed, equal, error, get, set};
use kv_validation::log_fixture::{crc32c, log, record, write_log};
use kv_validation::{Client, Reply, Result};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::time::{Duration, Instant};

const RECORD_HEADER: usize = 20;

fn overwrite(dir: &Path, offset: usize, update: impl FnOnce(&mut [u8])) -> Result<()> {
    let path = log(dir);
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
        "bad-earlier-payload",
        "missing-log",
    ] {
        let f = Fixture::new(binary, case)?;
        let baseline = record(1, b"k", b"value")?;
        let offset = baseline.len();
        write_log(&f.data, &[baseline, record(1, b"j", b"other")?])?;
        fs::write(f.data.join("LOCK"), b"")?;
        match case {
            "bad-length" => overwrite(&f.data, offset + 12, |tail| tail[0] = 120)?,
            "bad-payload" => overwrite(&f.data, offset + RECORD_HEADER + 1, |tail| tail[0] ^= 1)?,
            "valid-crc-impossible-length" => overwrite(&f.data, offset, |tail| {
                tail[8..12].copy_from_slice(&1_048_577_u32.to_le_bytes());
                let crc = crc32c(&tail[..16]);
                tail[16..20].copy_from_slice(&crc.to_le_bytes());
            })?,
            "bad-earlier-payload" => overwrite(&f.data, RECORD_HEADER + 1, |tail| tail[0] ^= 1)?,
            "missing-log" => fs::remove_file(log(&f.data))?,
            _ => return Err("unknown corruption case".into()),
        }
        let before = fs::read(log(&f.data)).ok();
        f.refuse(&[]).map_err(|e| format!("{case}: {e}"))?;
        equal("refusal preserves log", fs::read(log(&f.data)).ok(), before)?;
    }
    let tail = record(1, b"tail", b"not-a-record")?;
    for short_len in 1..tail.len() {
        let f = Fixture::new(binary, "short-tail")?;
        let last_boundary = write_log(&f.data, &[record(1, b"old", b"kept")?])?;
        let active = log(&f.data);
        OpenOptions::new()
            .append(true)
            .open(&active)?
            .write_all(&tail[..short_len])?;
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

pub fn recovery_limits(binary: &Path) -> Result<()> {
    let f = Fixture::new(binary, "recovery-limits")?;
    let old = b"stored\0value\r\n";
    write_log(
        &f.data,
        &[
            record(1, b"q", b"previous")?,
            record(1, b"long-key", b"v")?,
            record(2, b"q", b"other-tenant")?,
            record(1, b"q", old)?,
        ],
    )?;
    let unrelated = f.data.join("notes.tmp");
    let foreign_bytes = record(1, b"q", b"not in the log")?;
    fs::write(&unrelated, &foreign_bytes)?;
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
        "unrecognized temporary file left untouched",
        fs::read(&unrelated)?,
        foreign_bytes.clone(),
    )?;
    equal(
        "stored value under lowered cap",
        client.get(b"q")?,
        bulk(old),
    )?;
    equal(
        "stored key under lowered SET cap",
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
        "foreign file left untouched",
        fs::read(unrelated)?,
        foreign_bytes,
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
    Ok(())
}

pub fn slow_reader(binary: &Path) -> Result<()> {
    let f = Fixture::new(binary, "slow-reader")?;
    let value = vec![b'v'; 16 * 1024 * 1024];
    write_log(&f.data, &[record(1, b"big", &value)?])?;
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
            get(b"big").encode()?,
            set(b"pipelined", b"must-not-execute").encode()?,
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

pub fn append_history(binary: &Path) -> Result<()> {
    let f = Fixture::new(binary, "append-history")?;
    let mut expected = Vec::new();
    for pass in 0..3u8 {
        let server = f.start(&[])?;
        let mut client = server.connect()?;
        if pass != 0 {
            equal(
                "latest overwrite replays",
                client.get(b"key")?,
                bulk(&[pass - 1; 31]),
            )?;
        }
        for value in [&[pass; 7][..], &[pass; 31][..]] {
            equal("append overwrite", client.set(b"key", value)?, Reply::Ok)?;
            expected.extend(record(1, b"key", value)?);
        }
        server.shutdown()?;
        equal(
            "all history retained in one file",
            fs::read(log(&f.data))?,
            expected.clone(),
        )?;
        let mut names = fs::read_dir(&f.data)?
            .map(|entry| entry.map(|e| e.file_name()))
            .collect::<std::io::Result<Vec<_>>>()?;
        names.sort();
        equal(
            "only log and lock created",
            names,
            vec![
                std::ffi::OsString::from("LOCK"),
                std::ffi::OsString::from("append.aof"),
            ],
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
