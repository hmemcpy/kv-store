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
    // Use hand-written wire data and wait for a reservation at each argument:
    // at least one delimiter really spans parser reads, not just writes into TCP.
    client.send(b"*3\r")?;
    super::durability::quiet(&mut client)?;
    client.send(b"\n$3\r\nsEt\r\n$4\r")?;
    let header = f
        .controls
        .wait_event(0, "body_reserved", |e| e.amount == 3 && e.request == 2)?;
    equal(
        "split header not consumed",
        f.controls
            .events()?
            .iter()
            .any(|e| e.request == 2 && e.amount == 4),
        false,
    )?;
    client.send(b"\n")?;
    f.controls
        .wait_event(header.sequence, "body_reserved", |e| {
            e.amount == 4 && e.request == 2
        })?;
    client.send(key)?;
    client.send(b"\r")?;
    super::durability::quiet(&mut client)?;
    client.send(b"\n$8\r\n")?;
    client.send(bytes)?;
    client.send(b"\r\n*2\r\n$3\r\ngEt\r\n$4\r\n")?;
    client.send(key)?;
    client.send(b"\r\n")?;
    equal("binary SET", client.read_reply()?, Reply::Ok)?;
    equal(
        "pipelined mixed-case GET",
        client.read_reply()?,
        bulk(bytes),
    )?;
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
    ] {
        client.send(&[invalid, &get(key).encode()].concat())?;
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
    let cases: &[(&str, &str, &[u8], &[u8])] = &[
        (
            "--max-key-bytes",
            "4",
            b"*2\r\n$3\r\nGET\r\n$4\r\n1234\r\n",
            b"*2\r\n$3\r\nGET\r\n$5\r\n12345\r\n",
        ),
        (
            "--max-value-bytes",
            "5",
            b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\n12345\r\n",
            b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$6\r\n123456\r\n",
        ),
        (
            "--max-arguments",
            "3",
            b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$0\r\n\r\n",
            b"*4\r\n$3\r\nSET\r\n$1\r\nk\r\n$0\r\n\r\n$0\r\n\r\n",
        ),
        (
            "--max-header-bytes",
            "8",
            b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n",
            b"*000000000002\r\n$3\r\nGET\r\n$1\r\nk\r\n",
        ),
    ];
    for &(option, limit, within, over) in cases {
        let f = Fixture::new(binary, "request-limit")?;
        let server = f.start(&[option, limit])?;
        let mut client = server.connect()?;
        client.send(within)?;
        let expected = if option == "--max-value-bytes" || option == "--max-arguments" {
            Reply::Ok
        } else {
            Reply::Bulk(None)
        };
        equal(option, client.read_reply()?, expected)?;
        client.send(over)?;
        error(option, client.read_reply()?, "TOO_LARGE")?;
        closed(&mut client)?;
        server.shutdown()?;
    }
    let f = Fixture::new(binary, "total-request")?;
    let exact = set(b"k", b"payload").encode();
    let limit = exact.len().to_string();
    let server = f.start(&["--max-request-bytes", &limit])?;
    let mut client = server.connect()?;
    client.send(&exact)?;
    equal("exact wire size", client.read_reply()?, Reply::Ok)?;
    client.send(&set(b"k", b"overlong").encode())?;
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
    for args in [
        ["--max-connections", "0"],
        ["--queue-capacity", "0"],
        ["--batch-bytes", "1"],
        ["--io-timeout-ms", "0"],
        ["--bind", "0.0.0.0:0"],
        ["--tenant", "not-a-number"],
        ["--segment-bytes", "184467440737095516160"],
        ["--not-a-server-option", "1"],
    ] {
        f.refuse(&args).map_err(|e| format!("{args:?}: {e}"))?;
    }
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
    held.send(b"*3\r\n$3\r\nSET\r\n$1\r\nx\r\n$50\r\nshort")?;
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
    let server = f.start(&["--inflight-bytes", "64"])?;
    let mut first = server.connect()?;
    let mut second = server.connect()?;
    first.send(b"*3\r\n$3\r\nSET\r\n$1\r\na\r\n$60\r\n")?;
    f.controls
        .wait_event(0, "body_reserved", |e| e.amount == 60)?;
    second.send(b"*3\r\n$3\r\nSET\r\n$1\r\nb\r\n$8\r\n")?;
    error("BUSY before a body is sent", second.read_reply()?, "BUSY")?;
    closed(&mut second)?;
    first.send(&[vec![b'x'; 60], b"\r\n".to_vec()].concat())?;
    equal("admitted partial upload", first.read_reply()?, Reply::Ok)?;
    equal(
        "reservation released on completion",
        first.set(b"c", b"12345678")?,
        Reply::Ok,
    )?;
    server.shutdown()?;
    let server = f.start(&[])?;
    equal(
        "in-flight BUSY was not logged",
        server.connect()?.get(b"b")?,
        Reply::Bulk(None),
    )?;
    server.shutdown()
}

pub fn queue_and_quota(binary: &Path) -> Result<()> {
    for quota in ["--tenant-quota-bytes", "--node-quota-bytes"] {
        let f = Fixture::new(binary, quota)?;
        let server = f.start(&[quota, "7", "--queue-capacity", "3"])?;
        let mut head = server.connect()?;
        equal("seed quota", head.set(b"s", b"1234")?, Reply::Ok)?; // 5 bytes
        let mut first = server.connect()?;
        let mut shrink = server.connect()?;
        let mut after = server.connect()?;
        let mut excess = server.connect()?;
        f.point("before_sync", "pause")?;
        head.send(&set(b"h", b"").encode())?; // quota 6 after release
        f.controls.wait_hit("before_sync")?;
        let mut seq = f
            .controls
            .wait_event(0, "queued_admission", |e| e.request == 2)?
            .sequence;
        // First growth (2) fails against 6, shrink releases 4, then identical
        // growth succeeds against 2. Keep a fourth writer out of the full queue.
        for (client, command) in [
            (&mut first, set(b"f", b"1")),
            (&mut shrink, set(b"s", b"")),
            (&mut after, set(b"a", b"1")),
        ] {
            client.send(&command.encode())?;
            seq = f
                .controls
                .wait_event(seq, "queued_admission", |_| true)?
                .sequence;
        }
        error("full write queue", excess.set(b"z", b"")?, "BUSY")?;
        equal(
            "GET is not queued behind writes",
            excess.get(b"s")?,
            bulk(b"1234"),
        )?;
        f.controls.clear("before_sync", "pause")?;
        equal("held writer completes", head.read_reply()?, Reply::Ok)?;
        error(
            "growth before shrink",
            first.read_reply()?,
            "QUOTA_EXCEEDED",
        )?;
        equal("shrink succeeds", shrink.read_reply()?, Reply::Ok)?;
        equal("growth after shrink", after.read_reply()?, Reply::Ok)?;
        server.shutdown()?;
        let server = f.start(&[quota, "7"])?;
        let mut check = server.connect()?;
        for (key, value) in [
            (b"h", bulk(b"")),
            (b"s", bulk(b"")),
            (b"a", bulk(b"1")),
            (b"f", Reply::Bulk(None)),
            (b"z", Reply::Bulk(None)),
        ] {
            equal("quota/queue outcome after restart", check.get(key)?, value)?;
        }
        server.shutdown()?;
    }
    Ok(())
}

pub fn disk_budget(binary: &Path) -> Result<()> {
    let f = Fixture::new(binary, "disk-budget")?;
    let args = [
        "--max-key-bytes",
        "8",
        "--max-value-bytes",
        "128",
        "--segment-bytes",
        "1024",
        "--disk-budget-bytes",
        "2048",
    ];
    let server = f.start(&args)?;
    let mut client = server.connect()?;
    let mut last = None;
    for i in 0..64 {
        let value = vec![i; 120];
        match client.set(b"hot", &value)? {
            Reply::Ok => last = Some(value),
            reply => {
                error(
                    "encoded overwrites exhaust disk budget",
                    reply,
                    "DISK_LIMIT",
                )?;
                break;
            }
        }
        if i == 63 {
            return Err("disk budget did not reject sustained overwrites".into());
        }
    }
    let last = last.ok_or("disk budget refused even the first write")?;
    equal(
        "disk rejection did not publish",
        client.get(b"hot")?,
        bulk(&last),
    )?;
    equal(
        "definite rejection did not log",
        {
            server.shutdown()?;
            let server = f.start(&args)?;
            let reply = server.connect()?.get(b"hot")?;
            server.shutdown()?;
            reply
        },
        bulk(&last),
    )
}
