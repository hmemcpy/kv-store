use crate::{Fixture, bulk, closed, equal, error, get, set};
use kv_validation::{Reply, Result};
use std::io::ErrorKind;
use std::path::Path;

pub fn protocol(binary: &Path) -> Result<()> {
    let f = Fixture::new(binary, "protocol")?;
    let mut server = f.start(&[])?;
    let mut client = server.connect()?;
    let mut peer = server.connect()?;
    let key = b"\0\xff\r\n";
    let bytes = b"\xff\0a\r\nb\n\r";
    equal("missing empty key", client.get(b"")?, Reply::Bulk(None))?;
    let frame = [
        b"*3\r\n$3\r\nsEt\r\n$4\r\n".as_slice(),
        key,
        b"\r\n$8\r\n",
        bytes,
        b"\r\n",
    ]
    .concat();
    for split in [1, 3, 4, frame.len() - 1] {
        client.send(&frame[..split])?;
        super::durability::quiet(&mut client)?;
        client.send(&[&frame[split..], &get(key).encode()?].concat())?;
        equal("binary SET", client.read_reply()?, Reply::Ok)?;
        equal("pipelined GET", client.read_reply()?, bulk(bytes))?;
    }
    equal(
        "other local client shares tenant",
        peer.get(key)?,
        bulk(bytes),
    )?;
    equal(
        "store empty key and empty value",
        peer.set(b"", b"")?,
        Reply::Ok,
    )?;
    equal("empty is not missing", client.get(b"")?, bulk(b""))?;
    for invalid in [
        b"*1\r\n$4\r\nPING\r\n".as_slice(),
        b"*1\r\n$3\r\nGET\r\n",
        b"*2\r\n$3\r\nSET\r\n$1\r\nx\r\n",
        b"*0\r\n",
    ] {
        client.send(&[invalid, &get(key).encode()?].concat())?;
        error(
            "recoverable semantic rejection",
            client.read_reply()?,
            "INVALID_REQUEST",
        )?;
        equal(
            "next pipelined command after error",
            client.read_reply()?,
            bulk(bytes),
        )?;
    }
    for invalid in [
        b"*2\n".as_slice(),
        b"*2\rx",
        b"*2\r\n$-1\r\n",
        b"*2\r\n$184467440737095516160\r\n",
        b"*2\r\n$3\r\nGETxx",
        b"*1\r\n*1\r\n",
        b"*999999999\r\n",
        b"!2\r\n",
    ] {
        let mut other = server.connect()?;
        other.send(invalid)?;
        match other.read_reply() {
            Ok(reply) => {
                if !matches!(&reply, Reply::Error(s) if s.starts_with("ERR INVALID_REQUEST") || s.starts_with("ERR TOO_LARGE"))
                {
                    return Err(format!("malformed frame {invalid:?} got {reply:?}").into());
                }
            }
            Err(e)
                if matches!(
                    e.kind(),
                    ErrorKind::UnexpectedEof | ErrorKind::ConnectionReset
                ) => {}
            Err(e) => return Err(format!("malformed frame {invalid:?}: {e}").into()),
        }
        closed(&mut other)?;
    }
    server.close_stdin();
    equal(
        "stdin EOF does not stop service",
        peer.get(key)?,
        bulk(bytes),
    )?;
    server.kill()?;
    let server = f.start(&[])?;
    let mut client = server.connect()?;
    equal("binary recovery", client.get(key)?, bulk(bytes))?;
    equal("empty recovery", client.get(b"")?, bulk(b""))?;
    server.shutdown()
}

pub fn request_limits(binary: &Path) -> Result<()> {
    // Each fixture makes exactly one independent limit decisive.
    let cases = [
        (
            "--max-key-bytes",
            "4",
            set(b"1234", b"").encode()?,
            set(b"12345", b"").encode()?,
        ),
        (
            "--max-value-bytes",
            "5",
            set(b"k", b"12345").encode()?,
            set(b"k", b"123456").encode()?,
        ),
    ];
    for (option, limit, within, over) in cases {
        let f = Fixture::new(binary, "request-limit")?;
        let server = f.start(&[option, limit])?;
        let mut client = server.connect()?;
        client.send(&within)?;
        equal(option, client.read_reply()?, Reply::Ok)?;
        client.send(&over)?;
        error(option, client.read_reply()?, "TOO_LARGE")?;
        closed(&mut client)?;
        server.shutdown()?;
    }
    let f = Fixture::new(binary, "total-request")?;
    let exact = set(b"k", b"payload").encode()?;
    let limit = exact.len().to_string();
    let server = f.start(&["--max-request-bytes", &limit])?;
    let mut client = server.connect()?;
    client.send(&exact)?;
    equal("exact wire size", client.read_reply()?, Reply::Ok)?;
    client.send(&set(b"k", b"overlong").encode()?)?;
    error("wire cap + 1", client.read_reply()?, "TOO_LARGE")?;
    closed(&mut client)?;
    let mut fresh = server.connect()?;
    equal(
        "oversize did not mutate key",
        fresh.get(b"k")?,
        bulk(b"payload"),
    )?;
    server.shutdown()
}

pub fn configuration(binary: &Path) -> Result<()> {
    let f = Fixture::new(binary, "configuration")?;
    for flag in ["--help", "--version"] {
        let output = std::process::Command::new(binary).arg(flag).output()?;
        equal(flag, output.status.code(), Some(0))?;
        if output.stdout.is_empty() || !output.stderr.is_empty() {
            return Err(format!("{flag} should print to stdout without opening storage").into());
        }
    }
    for args in [
        vec![],
        vec!["--data-dir"],
        vec!["--data-dir", "unused", "--tenant", "1", "--tenant=2"],
    ] {
        let output = std::process::Command::new(binary).args(&args).output()?;
        equal("CLI usage error", output.status.code(), Some(2))?;
        if !output.stdout.is_empty() || output.stderr.is_empty() {
            return Err(format!("{args:?} should report a usage error on stderr").into());
        }
    }
    for args in [
        ["--max-connections", "0"],
        ["--queue-capacity", "0"],
        ["--batch-bytes", "1"],
        ["--io-timeout-ms", "0"],
        ["--bind", "0.0.0.0:0"],
        ["--tenant", "not-a-number"],
        ["--inflight-bytes", "184467440737095516160"],
        ["--not-a-server-option", "1"],
        ["--experiment", "baseline"],
        ["--control-dir", "unused-controls"],
        ["--tenant-listeners", "2=127.0.0.1:0"],
        ["--max-header-bytes", "64"],
        ["--max-arguments", "8"],
    ] {
        f.refuse(&args).map_err(|e| format!("{args:?}: {e}"))?;
    }
    if std::fs::read_dir(&f.data)?.next().is_some() {
        return Err("invalid configuration created storage files".into());
    }
    let server = f.start(&[
        "--max-key-bytes=1",
        "--max-value-bytes=5",
        "--batch-bytes=30",
    ])?;
    let mut client = server.connect()?;
    equal(
        "equals options at limit",
        client.set(b"k", b"12345")?,
        Reply::Ok,
    )?;
    error(
        "equals options enforced",
        client.set(b"kk", b"12345")?,
        "TOO_LARGE",
    )?;
    server.shutdown()?;
    f.start(&[])?.shutdown()
}

pub fn connection_limit(binary: &Path) -> Result<()> {
    let f = Fixture::new(binary, "connection-limit")?;
    let server = f.start(&["--max-connections", "1", "--io-timeout-ms", "1200"])?;
    let mut held = server.connect()?;
    equal(
        "first connection is admitted",
        held.get(b"x")?,
        Reply::Bulk(None),
    )?;
    let mut excess = server.connect()?;
    closed(&mut excess)?;
    let partial = set(b"x", &[b'v'; 50]).encode()?;
    held.send(&partial[..partial.len() - 1])?;
    // The partial upload times out and releases its connection and reservations.
    match held.read_reply() {
        Err(e)
            if matches!(
                e.kind(),
                ErrorKind::UnexpectedEof | ErrorKind::ConnectionReset
            ) => {}
        Ok(Reply::Error(_)) => closed(&mut held)?,
        other => return Err(format!("expected incomplete upload to expire, got {other:?}").into()),
    }
    let mut later = server.connect()?;
    equal(
        "expired upload never became visible",
        later.get(b"x")?,
        Reply::Bulk(None),
    )?;
    server.shutdown()
}

pub fn inflight_limit(binary: &Path) -> Result<()> {
    let f = Fixture::new(binary, "inflight")?;
    let seed = f.start(&[])?;
    equal(
        "seed reply above lowered budget",
        seed.connect()?.set(b"large", &[b'x'; 65])?,
        Reply::Ok,
    )?;
    seed.shutdown()?;
    let server = f.start(&["--inflight-bytes", "64"])?;
    let mut first = server.connect()?;
    let mut second = server.connect()?;
    second.send(b"*1\r\n$54\r\n")?;
    error("BUSY before a body is sent", second.read_reply()?, "BUSY")?;
    closed(&mut second)?;
    let frame = set(b"a", &[b'x'; 18]).encode()?;
    first.send(&frame[..4])?;
    first.send(&frame[4..])?;
    equal("admitted partial upload", first.read_reply()?, Reply::Ok)?;
    equal(
        "reservation released on completion",
        first.set(b"c", b"12345678")?,
        Reply::Ok,
    )?;
    let mut budget_limit = server.connect()?;
    error(
        "frame above in-flight budget",
        budget_limit.set(b"b", &[b'x'; 39])?,
        "BUSY",
    )?;
    closed(&mut budget_limit)?;
    error(
        "reply value exceeds lowered budget",
        first.get(b"large")?,
        "BUSY",
    )?;
    for _ in 0..2 {
        equal("reply budget released", first.get(b"a")?, bulk(&[b'x'; 18]))?;
    }
    server.shutdown()?;
    let server = f.start(&[])?;
    equal(
        "in-flight BUSY was not logged",
        server.connect()?.get(b"b")?,
        Reply::Bulk(None),
    )?;
    server.shutdown()
}

pub fn quota_order(binary: &Path) -> Result<()> {
    for quota in ["--tenant-quota-bytes", "--node-quota-bytes"] {
        let f = Fixture::new(binary, quota)?;
        let server = f.start(&[quota, "7", "--queue-capacity", "3"])?;
        let mut head = server.connect()?;
        equal("seed quota", head.set(b"s", b"1234")?, Reply::Ok)?; // 5 bytes
        equal("fill to six bytes", head.set(b"h", b"")?, Reply::Ok)?;
        head.send(
            &[
                set(b"f", b"1").encode()?,
                set(b"s", b"").encode()?,
                set(b"a", b"1").encode()?,
            ]
            .concat(),
        )?;
        error("growth before shrink", head.read_reply()?, "QUOTA_EXCEEDED")?;
        equal("shrink succeeds", head.read_reply()?, Reply::Ok)?;
        equal("growth after shrink", head.read_reply()?, Reply::Ok)?;
        server.shutdown()?;
        let server = f.start(&[quota, "7"])?;
        let mut check = server.connect()?;
        for (key, value) in [
            (b"h", bulk(b"")),
            (b"s", bulk(b"")),
            (b"a", bulk(b"1")),
            (b"f", Reply::Bulk(None)),
        ] {
            equal("quota outcome after restart", check.get(key)?, value)?;
        }
        server.shutdown()?;
    }
    Ok(())
}
