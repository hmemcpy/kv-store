use crate::{Fixture, bulk, closed, equal, error, get, set};
use kv_validation::{Client, History, Outcome, Reply, Result};
use std::io::ErrorKind;
use std::path::Path;
use std::time::Duration;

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

    f.point("before_sync", "pause")?;
    let write = set(b"k", b"new");
    let read = get(b"k");
    let write_call = history.begin(1, 1, write.clone());
    let read_call = history.begin(1, 1, read.clone());
    session.send(&[write.encode(), read.encode()].concat())?;
    f.controls.wait_hit("before_sync")?;
    equal(
        "other client reads committed data during sync",
        history.request(&mut peer, 1, 2, get(b"k"))?,
        bulk(b"old"),
    )?;
    quiet(&mut session)?;
    f.controls.clear("before_sync", "pause")?;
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
        5,
    )?;
    equal(
        "checked visibility history and final value",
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

    // Disconnect only once the write is incontrovertibly accepted, but still
    // unsynced. It must publish and survive even though the sender is gone.
    f.point("before_sync", "pause")?;
    let cmd = set(b"disconnect", b"survives");
    let call = history.begin(1, 1, cmd.clone());
    origin.send(&cmd.encode())?;
    f.controls.wait_hit("before_sync")?;
    quiet(&mut origin)?;
    origin.disconnect()?;
    history.finish(call, None)?;
    equal(
        "not visible yet",
        history.request(&mut peer, 1, 2, get(b"disconnect"))?,
        Reply::Bulk(None),
    )?;
    f.point("after_publish", "pause")?;
    f.controls.clear("before_sync", "pause")?;
    f.controls.wait_hit("after_publish")?;
    equal(
        "accepted write published after sender left",
        history.request(&mut peer, 1, 2, get(b"disconnect"))?,
        bulk(b"survives"),
    )?;
    let disconnect_deadline = history.now_ns();
    f.controls.clear("after_publish", "pause")?;
    // The writer must consume the release before we rearm the same pause.
    // A later acknowledged write proves it left the earlier hook.
    equal(
        "writer passed the first publication pause",
        peer.set(b"barrier", b"")?,
        Reply::Ok,
    )?;

    let mut retry = server.connect()?;
    f.point("after_publish", "pause")?;
    let cmd = set(b"retry", b"first");
    let call = history.begin(1, 3, cmd.clone());
    retry.send(&cmd.encode())?;
    f.controls.wait_hit("after_publish")?;
    quiet(&mut retry)?;
    retry.disconnect()?;
    history.finish(call, None)?;
    equal(
        "committed change is visible before its lost reply",
        history.request(&mut peer, 1, 2, get(b"retry"))?,
        bulk(b"first"),
    )?;
    let retry_deadline = history.now_ns();
    f.controls.clear("after_publish", "pause")?;
    equal(
        "intervening write",
        history.request(&mut peer, 1, 2, set(b"retry", b"intervening"))?,
        Reply::Ok,
    )?;
    let mut replacement = server.connect()?;
    equal(
        "retry is a new unconditional write",
        history.request(&mut replacement, 1, 4, cmd)?,
        Reply::Ok,
    )?;
    equal(
        "retry overwrote intervening value",
        history.request(&mut peer, 1, 2, get(b"retry"))?,
        bulk(b"first"),
    )?;
    equal(
        "lost replies remain uncertain to callers",
        history
            .events()?
            .iter()
            .filter(|event| event.outcome == Outcome::Uncertain)
            .count(),
        2,
    )?;
    server.kill()?;
    let recovered = f.start(&[])?;
    let mut peer = recovered.connect()?;
    equal(
        "disconnected write survives restart",
        peer.get(b"disconnect")?,
        bulk(b"survives"),
    )?;
    equal(
        "retried write survives restart",
        peer.get(b"retry")?,
        bulk(b"first"),
    )?;
    equal(
        "checked disconnected SET history",
        history.check_key(
            1,
            b"disconnect",
            None,
            Some(Some(b"survives")),
            disconnect_deadline,
        )?,
        true,
    )?;
    equal(
        "checked retry history",
        history.check_key(1, b"retry", None, Some(Some(b"first")), retry_deadline)?,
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
        "dead owner does not leave a live lock",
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
    f.refuse(&[])
        .map_err(|e| format!("preexisting LOCK-only directory: {e}"))?;
    equal(
        "LOCK-only refusal did not initialize the directory",
        f.data.join("MANIFEST").exists(),
        false,
    )?;
    std::fs::remove_file(lock)?;
    f.start(&[])?.shutdown()
}

pub fn crash_boundaries(binary: &Path) -> Result<()> {
    for point in [
        "before_append",
        "after_append",
        "before_sync",
        "after_sync",
        "before_publish",
        "after_publish",
    ] {
        let f = Fixture::new(binary, point)?;
        let mut server = f.start(&[])?;
        let mut client = server.connect()?;
        equal(
            "acknowledged seed",
            client.set(b"seed", b"survives")?,
            Reply::Ok,
        )?;
        f.point(point, "crash")?;
        client.send(&set(b"pending", b"next").encode())?;
        f.controls.wait_hit(point)?;
        equal(
            "hook terminated child",
            server.wait_exit()?.success(),
            false,
        )?;
        closed(&mut client)?;
        f.controls.clear(point, "crash")?;
        let recovered = f.start(&[])?;
        let mut client = recovered.connect()?;
        equal(point, client.get(b"seed")?, bulk(b"survives"))?;
        let actual = client.get(b"pending")?;
        match point {
            "before_append" => equal(point, actual.clone(), Reply::Bulk(None))?,
            // Entire batch bytes were issued before all remaining points. A
            // process kill (not power loss) does not discard the OS page cache.
            _ => equal(point, actual.clone(), bulk(b"next"))?,
        }
        equal(
            "write after recovery",
            client.set(b"later", b"third")?,
            Reply::Ok,
        )?;
        recovered.shutdown()?;
        let recovered = f.start(&[])?;
        let mut again = recovered.connect()?;
        equal("second restart", again.get(b"seed")?, bulk(b"survives"))?;
        equal(
            "same recovered outcome after second restart",
            again.get(b"pending")?,
            actual,
        )?;
        equal(
            "append after repair survives",
            again.get(b"later")?,
            bulk(b"third"),
        )?;
        recovered.shutdown()?;
    }
    Ok(())
}

pub fn io_failures(binary: &Path) -> Result<()> {
    for point in [
        "before_append",
        "after_append",
        "before_sync",
        "after_sync",
        "before_publish",
        "after_publish",
        "append_partial",
    ] {
        let f = Fixture::new(binary, point)?;
        let server = f.start(&[])?;
        let mut client = server.connect()?;
        let mut peer = server.connect()?;
        equal("acknowledged seed", client.set(b"key", b"old")?, Reply::Ok)?;
        if point == "append_partial" {
            f.controls.arm(point, "fail", b"22\n")?;
        } else {
            f.point(point, "fail")?;
        }
        let history = History::default();
        error(
            point,
            history.request(&mut client, 1, 1, set(b"key", b"next"))?,
            // The fault ran before issuing any append I/O. All later hooks
            // require uncertainty, even if a GET reveals the write published.
            if point == "before_append" {
                "WRITES_UNAVAILABLE"
            } else {
                "OUTCOME_UNKNOWN"
            },
        )?;
        equal(
            "failure trigger is single shot",
            f.controls.path().join(format!("{point}.fail")).exists(),
            false,
        )?;
        let published = if point == "after_publish" {
            b"next".as_slice()
        } else {
            b"old"
        };
        equal(
            "GET after uncertain return",
            history.request(&mut peer, 1, 2, get(b"key"))?,
            bulk(published),
        )?;
        error(
            "subsequent writes are disabled",
            history.request(&mut peer, 1, 2, set(b"key", b"never"))?,
            "WRITES_UNAVAILABLE",
        )?;
        server.shutdown()?;
        let recovered = f.start(&[])?;
        let mut client = recovered.connect()?;
        let value = if point == "before_append" || point == "append_partial" {
            b"old".as_slice()
        } else {
            b"next"
        };
        equal(
            "replayed complete record or repaired partial tail",
            client.get(b"key")?,
            bulk(value),
        )?;
        equal(
            "checked uncertain and rejected SETs against recovery",
            history.check_key(1, b"key", Some(b"old"), Some(Some(value)), history.now_ns())?,
            true,
        )?;
        equal(
            "can append again after recovery",
            client.set(b"post", b"repair")?,
            Reply::Ok,
        )?;
        recovered.shutdown()?;
        let recovered = f.start(&[])?;
        let mut client = recovered.connect()?;
        equal(
            "post-repair append survived another restart",
            client.get(b"post")?,
            bulk(b"repair"),
        )?;
        equal(
            "definite rejected overwrite never logged",
            client.get(b"key")?,
            bulk(value),
        )?;
        recovered.shutdown()?;
    }
    Ok(())
}

pub fn graceful_shutdown(binary: &Path) -> Result<()> {
    let f = Fixture::new(binary, "graceful-shutdown")?;
    let mut server = f.start(&["--io-timeout-ms", "1500"])?;
    let mut head = server.connect()?;
    let mut queued = server.connect()?;
    let mut partial = server.connect()?;
    f.point("before_sync", "pause")?;
    head.send(&set(b"head", b"accepted").encode())?;
    f.controls.wait_hit("before_sync")?;
    let seq = f
        .controls
        .wait_event(0, "queued_admission", |_| true)?
        .sequence;
    queued.send(&set(b"queue", b"accepted").encode())?;
    let seq = f
        .controls
        .wait_event(seq, "queued_admission", |_| true)?
        .sequence;
    partial.send(b"*3\r\n$3\r\nSET\r\n$4\r\nlate\r\n$8\r\n")?;
    let seq = f
        .controls
        .wait_event(seq, "body_reserved", |e| e.amount == 8)?
        .sequence;
    let address = server.address();
    server.request_shutdown()?;
    let stopped = f.controls.wait_event(seq, "admission_stopped", |_| true)?;
    equal(
        "shutdown admission sentinel",
        (stopped.connection, stopped.request, stopped.amount),
        (0, 0, 0),
    )?;
    let _ = partial.send(b"rejected\r\n");
    if let Ok(mut late) = Client::connect(address, Duration::from_millis(250)) {
        closed(&mut late)?;
    }
    f.controls.clear("before_sync", "pause")?;
    equal(
        "orderly shutdown success",
        server.wait_exit()?.success(),
        true,
    )?;
    equal(
        "nothing accepted after shutdown",
        f.controls
            .events()?
            .iter()
            .any(|e| e.sequence > stopped.sequence && e.name == "queued_admission"),
        false,
    )?;
    let server = f.start(&[])?;
    let mut peer = server.connect()?;
    equal(
        "drained in-progress write",
        peer.get(b"head")?,
        bulk(b"accepted"),
    )?;
    equal(
        "drained queued write",
        peer.get(b"queue")?,
        bulk(b"accepted"),
    )?;
    equal(
        "incomplete write not admitted",
        peer.get(b"late")?,
        Reply::Bulk(None),
    )?;
    server.shutdown()
}
