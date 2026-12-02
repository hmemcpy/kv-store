use crate::{Fixture, bulk, closed, equal, error, get, set};
use kv_validation::{Client, History, Outcome, Reply, Result, Server};
use std::io::ErrorKind;
use std::path::Path;
use std::time::{Duration, Instant};

pub fn quiet(client: &mut Client) -> Result<()> {
    match client.peek(Duration::from_millis(100)) {
        Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => Ok(()),
        other => Err(format!("expected a live socket with no reply, got {other:?}").into()),
    }
}

pub fn visibility(binary: &Path) -> Result<()> {
    let f = Fixture::new(binary, "visibility")?;
    let server = f.start(&[])?;
    let mut session = server.connect()?;
    let mut peer = server.connect()?;
    let history = History::default();
    equal(
        "seed value",
        history.request(&mut peer, 1, 2, set(b"k", b"old"))?,
        Reply::Ok,
    )?;
    let write = set(b"k", b"new");
    let read = get(b"k");
    let write_call = history.begin(1, 1, write.clone());
    let read_call = history.begin(1, 1, read.clone());
    session.send(&[write.encode(), read.encode()].concat())?;
    let reply = session.read_reply()?;
    history.finish(write_call, Some(&reply))?;
    equal("SET reply first", reply, Reply::Ok)?;
    let reply = session.read_reply()?;
    history.finish(read_call, Some(&reply))?;
    equal("same-session GET observes the SET", reply, bulk(b"new"))?;
    equal(
        "later peer GET observes the SET",
        history.request(&mut peer, 1, 2, get(b"k"))?,
        bulk(b"new"),
    )?;
    server.shutdown()?;
    let server = f.start(&[])?;
    equal(
        "recovered value",
        server.connect()?.get(b"k")?,
        bulk(b"new"),
    )?;
    equal(
        "recorded invocation/completion pairs",
        history.events()?.len(),
        4,
    )?;
    equal(
        "checked history and final value",
        history.check_key(1, b"k", None, Some(Some(b"new")), history.now_ns())?,
        true,
    )?;
    server.shutdown()
}

pub fn lost_replies(binary: &Path) -> Result<()> {
    let f = Fixture::new(binary, "lost-replies")?;
    let mut server = f.start(&[])?;
    let mut origin = server.connect()?;
    let mut peer = server.connect()?;
    let history = History::default();
    let cmd = set(b"retry", b"first");
    let call = history.begin(1, 1, cmd.clone());
    origin.send(&cmd.encode())?;
    // Observe publication through another connection, but never read the
    // originating reply. This checks discarded replies, not a pre-sync pause.
    let start = Instant::now();
    loop {
        if peer.get(b"retry")? == bulk(b"first") {
            break;
        }
        if start.elapsed() > Duration::from_secs(3) {
            return Err("write was not published".into());
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    origin.disconnect()?;
    history.finish(call, None)?;
    equal(
        "intervening write",
        history.request(&mut peer, 1, 2, set(b"retry", b"intervening"))?,
        Reply::Ok,
    )?;
    let mut replacement = server.connect()?;
    equal(
        "retry is a new unconditional write",
        history.request(&mut replacement, 1, 3, cmd)?,
        Reply::Ok,
    )?;
    equal(
        "retry overwrote intervening value",
        history.request(&mut peer, 1, 2, get(b"retry"))?,
        bulk(b"first"),
    )?;
    equal(
        "discarded reply remains uncertain to caller",
        history
            .events()?
            .iter()
            .filter(|event| event.outcome == Outcome::Uncertain)
            .count(),
        1,
    )?;
    server.kill()?;
    let recovered = f.start(&[])?;
    equal(
        "retried write survives restart",
        recovered.connect()?.get(b"retry")?,
        bulk(b"first"),
    )?;
    equal(
        "checked retry history",
        history.check_key(1, b"retry", None, Some(Some(b"first")), history.now_ns())?,
        true,
    )?;
    recovered.shutdown()
}

pub fn ownership(binary: &Path) -> Result<()> {
    let f = Fixture::new(binary, "ownership")?;
    let mut server = f.start(&[])?;
    let mut client = server.connect()?;
    equal("owner writes", client.set(b"owned", b"first")?, Reply::Ok)?;
    f.refuse(&[])?;
    equal(
        "owner still writes after refusal",
        client.set(b"owned", b"second")?,
        Reply::Ok,
    )?;
    server.kill()?;
    let server = f.start(&[])?;
    equal(
        "dead owner releases lock",
        server.connect()?.get(b"owned")?,
        bulk(b"second"),
    )?;
    server.shutdown()?;

    let f = Fixture::new(binary, "uninitialized")?;
    let marker = f.data.join("not-owned");
    std::fs::write(&marker, b"keep me")?;
    f.refuse(&[])?;
    equal(
        "foreign file unchanged",
        std::fs::read(marker)?,
        b"keep me".to_vec(),
    )?;
    equal(
        "no manifest installed in foreign directory",
        f.data.join("MANIFEST").exists(),
        false,
    )?;

    let f = Fixture::new(binary, "lock-without-manifest")?;
    let lock = f.data.join("LOCK");
    std::fs::write(&lock, b"")?;
    f.refuse(&[])?;
    equal(
        "LOCK-only refusal did not initialize",
        f.data.join("MANIFEST").exists(),
        false,
    )?;
    std::fs::remove_file(lock)?;
    f.start(&[])?.shutdown()
}

pub fn process_crash(binary: &Path) -> Result<()> {
    let f = Fixture::new(binary, "process-crash")?;
    let mut server = f.start(&[])?;
    let mut client = server.connect()?;
    equal(
        "acknowledged seed",
        client.set(b"seed", b"survives")?,
        Reply::Ok,
    )?;
    client.send(&set(b"pending", b"next").encode())?;
    server.kill()?;
    let recovered = f.start(&[])?;
    let mut client = recovered.connect()?;
    equal(
        "acknowledged value survives kill",
        client.get(b"seed")?,
        bulk(b"survives"),
    )?;
    let uncertain = client.get(b"pending")?;
    if uncertain != Reply::Bulk(None) && uncertain != bulk(b"next") {
        return Err(format!("invalid uncertain result: {uncertain:?}").into());
    }
    equal(
        "write after recovery",
        client.set(b"later", b"third")?,
        Reply::Ok,
    )?;
    recovered.shutdown()?;
    let recovered = f.start(&[])?;
    let mut client = recovered.connect()?;
    equal(
        "second restart seed",
        client.get(b"seed")?,
        bulk(b"survives"),
    )?;
    equal(
        "second restart uncertain result",
        client.get(b"pending")?,
        uncertain,
    )?;
    equal(
        "post-recovery append",
        client.get(b"later")?,
        bulk(b"third"),
    )?;
    recovered.shutdown()
}

#[cfg(unix)]
pub fn io_failures(binary: &Path) -> Result<()> {
    use std::{fs, os::unix::fs::PermissionsExt};
    let f = Fixture::new(binary, "file-size-limit")?;
    let wrapper = f._root.path().join("limited-server");
    // Exercise a real partial write and EFBIG, not a server test hook.
    // Bash uses KiB for this limit; ignore SIGXFSZ so write returns the error.
    let executable = binary
        .to_str()
        .ok_or("server path is not UTF-8")?
        .replace('\'', "'\\''");
    fs::write(
        &wrapper,
        format!("#!/bin/bash\nset -e\ntrap '' XFSZ\nulimit -f 1\nexec '{executable}' \"$@\"\n"),
    )?;
    fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o700))?;
    let server = Server::start(&wrapper, &f.data, &[])?;
    let mut client = server.connect()?;
    equal(
        "seed before file limit",
        client.set(b"key", b"old")?,
        Reply::Ok,
    )?;
    let active = kv_validation::v1_fixture::segment(&f.data, 1);
    let boundary = fs::metadata(&active)?.len();
    error(
        "partial append is uncertain",
        client.set(b"key", &vec![b'x'; 2048])?,
        "OUTCOME_UNKNOWN",
    )?;
    equal(
        "partial bytes were actually issued",
        fs::metadata(&active)?.len(),
        1024,
    )?;
    equal(
        "failed append never published",
        client.get(b"key")?,
        bulk(b"old"),
    )?;
    error(
        "later writes disabled",
        client.set(b"key", b"never")?,
        "WRITES_UNAVAILABLE",
    )?;
    server.shutdown()?;
    let recovered = f.start(&[])?;
    let mut client = recovered.connect()?;
    equal(
        "incomplete record truncated",
        fs::metadata(active)?.len(),
        boundary,
    )?;
    equal("old value recovered", client.get(b"key")?, bulk(b"old"))?;
    equal(
        "write after repair",
        client.set(b"key", b"repaired")?,
        Reply::Ok,
    )?;
    recovered.shutdown()?;
    let recovered = f.start(&[])?;
    equal(
        "repair survives another restart",
        recovered.connect()?.get(b"key")?,
        bulk(b"repaired"),
    )?;
    recovered.shutdown()
}

#[cfg(not(unix))]
pub fn io_failures(_: &Path) -> Result<()> {
    Err("file-size failure check requires Unix and Bash".into())
}

pub fn graceful_shutdown(binary: &Path) -> Result<()> {
    let f = Fixture::new(binary, "graceful-shutdown")?;
    let server = f.start(&["--io-timeout-ms", "1500"])?;
    let mut client = server.connect()?;
    equal(
        "completed write",
        client.set(b"head", b"accepted")?,
        Reply::Ok,
    )?;
    let mut partial = server.connect()?;
    partial.send(b"*3\r\n$3\r\nSET\r\n$4\r\nlate\r\n$8\r\n")?;
    quiet(&mut partial)?;
    server.shutdown()?;
    closed(&mut partial)?;
    let server = f.start(&[])?;
    let mut peer = server.connect()?;
    equal(
        "completed write survives",
        peer.get(b"head")?,
        bulk(b"accepted"),
    )?;
    equal(
        "incomplete upload not admitted",
        peer.get(b"late")?,
        Reply::Bulk(None),
    )?;
    server.shutdown()
}
