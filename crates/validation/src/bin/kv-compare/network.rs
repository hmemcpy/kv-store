use super::lab::{Case, Lab, Verdict, bytes, code, equal, get, set, silent, value};
use kv_validation::{Command, Reply, Result};

pub fn pipeline(lab: &Lab<'_>) -> Result<Verdict> {
    let unfenced = lab.mode == "concurrent-dispatch";
    lab.case("publication-paused-pipeline", |case| {
        pipeline_case(case, &[], unfenced)
    })?;
    if unfenced {
        lab.case("explicit-fence-control", |case| {
            pipeline_case(case, &["--experiment", "fenced-dispatch"], false)
        })?;
    }
    Ok(if unfenced {
        Verdict::Counterexample(
            "same-session GET completed first with old bytes; fenced control preserved order",
        )
    } else {
        Verdict::Equivalent
    })
}

fn pipeline_case(case: &Case<'_>, args: &[&str], unfenced: bool) -> Result<()> {
    let mut server = case.start(args)?;
    let mut client = server.connect()?;
    let mut peer = server.connect()?;
    equal(
        "seed old value",
        case.set(&mut peer, 2, b"k", b"old")?,
        Reply::Ok,
    )?;
    case.pause("before_publish")?;
    let a = set(b"k", b"new");
    let b = get(b"k");
    let write = case.history.begin(1, 1, a.clone());
    let read = case.history.begin(1, 1, b.clone());
    client.send(&[a.encode(), b.encode()].concat())?;
    case.hit("before_publish")?;
    equal(
        "separate connection observes old before publication",
        case.get(&mut peer, 2, b"k")?,
        value(b"old"),
    )?;
    if unfenced {
        equal(
            "counterexample is old GET reply first",
            case.receive(&mut client, read)?,
            value(b"old"),
        )?;
        case.release("before_publish")?;
        equal(
            "write still completes after release",
            case.receive(&mut client, write)?,
            Reply::Ok,
        )?;
        case.note(format_args!("wire order: old bulk, OK; history checks overlap, explicit assertion checks session order"))?;
    } else {
        silent(&mut client)?;
        case.release("before_publish")?;
        equal(
            "SET is first reply",
            case.receive(&mut client, write)?,
            Reply::Ok,
        )?;
        equal(
            "fenced GET is second and sees new",
            case.receive(&mut client, read)?,
            value(b"new"),
        )?;
        case.note(format_args!("wire order: OK, new bulk"))?;
    }
    server.kill()?;
    let server = case.start(args)?;
    equal(
        "SET survived process kill",
        server.connect()?.get(b"k")?,
        value(b"new"),
    )?;
    case.check(1, b"k", None, Some(b"new"))?;
    server.shutdown()
}

fn hex(dst: &mut Vec<u8>, bytes: &[u8]) {
    const DIGITS: &[u8] = b"0123456789abcdef";
    for &byte in bytes {
        dst.extend([
            DIGITS[usize::from(byte >> 4)],
            DIGITS[usize::from(byte & 15)],
        ]);
    }
}

fn frame(command: &Command, line: bool) -> Vec<u8> {
    if !line {
        return command.encode();
    }
    let mut buf = Vec::new();
    match command {
        Command::Get(key) => {
            buf.extend(b"gEt ");
            hex(&mut buf, key);
        }
        Command::Set(key, data) => {
            buf.extend(b"sEt ");
            hex(&mut buf, key);
            buf.push(b' ');
            hex(&mut buf, data);
        }
    }
    buf.push(b'\n');
    buf
}

pub fn wire(lab: &Lab<'_>) -> Result<Verdict> {
    let line = lab.mode == "line-protocol";
    lab.case("binary-empty-split-pipeline", |case| {
        let mut server = case.start(&[])?;
        let mut client = server.connect()?;
        let mut expected = Vec::new();
        for (key, data) in [
            (b"k\0\r\n\xff".as_slice(), b"\nvalue\r\n\0\x80".as_slice()),
            (b"", b""),
            (b"empty", b""),
        ] {
            let command = set(key, data);
            let read = get(key);
            let a = frame(&command, line);
            let b = frame(&read, line);
            let split = if line { a.len() - 1 } else { 3 }; // missing LF or CRLF terminator
            let write_call = case.history.begin(1, 1, command.clone());
            client.send(&a[..split])?;
            silent(&mut client)?;
            let read_call = case.history.begin(1, 1, read.clone());
            client.send(&[&a[split..], b.as_slice()].concat())?;
            equal(
                "SET first in binary pipeline",
                case.receive(&mut client, write_call)?,
                Reply::Ok,
            )?;
            equal(
                "byte-exact GET second",
                case.receive(&mut client, read_call)?,
                value(data),
            )?;
            case.note(format_args!(
                "key={} value={} selected wire bytes={} RESP wire bytes={}",
                bytes(key),
                bytes(data),
                a.len() + b.len(),
                command.encode().len() + read.encode().len()
            ))?;
            expected.push((key, data));
        }
        if line {
            for input in [
                b"SET 726177 0\n".as_slice(),
                b"SET 726177 \0\n",
                b"SET 726177 00\r\n",
                b"SET 726177 \n01\n",
                b"SET 726177 gg\n",
            ] {
                // A literal LF ends the request and can create a valid empty
                // value. Test that framing restriction on a separate key.
                if input == b"SET 726177 \n01\n" {
                    continue;
                }
                let mut client = server.connect()?;
                client.send(input)?;
                let reply = client.read_reply()?;
                equal(
                    "line decoder rejects invalid escape/control byte",
                    code(&reply),
                    Some("INVALID_REQUEST"),
                )?;
                case.note(format_args!("raw wire {} -> {reply:?}", bytes(input)))?;
            }
        }
        server.kill()?;
        let server = case.start(&[])?;
        let mut peer = server.connect()?;
        for (key, data) in expected {
            peer.send(&frame(&get(key), line))?;
            equal("round trip after restart", peer.read_reply()?, value(data))?;
            case.check(1, key, None, Some(data))?;
        }
        peer.send(&frame(&get(b"raw"), line))?;
        equal(
            "malformed line never mutated persistent state",
            peer.read_reply()?,
            Reply::Bulk(None),
        )?;
        server.shutdown()
    })?;
    Ok(Verdict::Equivalent)
}

pub fn invalid(lab: &Lab<'_>) -> Result<Verdict> {
    lab.case("invalid-requests-never-log", |case| {
        let args = [
            "--max-key-bytes",
            "8",
            "--max-value-bytes",
            "4",
            "--max-header-bytes",
            "32",
            "--max-arguments",
            "4",
        ];
        let server = case.start(&args)?;
        equal(
            "valid SET control",
            case.set(&mut server.connect()?, 1, b"good", b"ok")?,
            Reply::Ok,
        )?;
        let before = super::storage::v1_records(&case.data)?;
        for (name, frame, expected) in [
            (
                "too-large-key",
                b"*3\r\n$3\r\nSET\r\n$9\r\noversized\r\n$0\r\n\r\n".as_slice(),
                "TOO_LARGE",
            ),
            (
                "too-large-value",
                b"*3\r\n$3\r\nSET\r\n$3\r\nbad\r\n$5\r\n12345\r\n",
                "TOO_LARGE",
            ),
            (
                "bad-terminator",
                b"*3\r\n$3\r\nSET\r\n$3\r\nbad\r\n$1\r\nxZZ",
                "INVALID_REQUEST",
            ),
            (
                "wrong-arity",
                b"*4\r\n$3\r\nSET\r\n$3\r\nbad\r\n$1\r\nx\r\n$1\r\ny\r\n",
                "INVALID_REQUEST",
            ),
            (
                "null-length",
                b"*3\r\n$3\r\nSET\r\n$3\r\nbad\r\n$-1\r\n",
                "INVALID_REQUEST",
            ),
            (
                "bad-command",
                b"*3\r\n$3\r\nADD\r\n$3\r\nbad\r\n$1\r\nx\r\n",
                "INVALID_REQUEST",
            ),
            (
                "overflow",
                b"*3\r\n$3\r\nSET\r\n$3\r\nbad\r\n$184467440737095516160\r\n",
                "INVALID_REQUEST",
            ),
        ] {
            let mut client = server.connect()?;
            let start = case.history.now_ns();
            client.send(frame)?;
            let reply = client.read_reply()?;
            // The framing contract permits either invalid/oversize for a
            // decimal overflowing all supported lengths.
            if name == "overflow" {
                equal(
                    "overflow rejected",
                    matches!(code(&reply), Some("INVALID_REQUEST" | "TOO_LARGE")),
                    true,
                )?;
            } else {
                equal(name, code(&reply), Some(expected))?;
            }
            case.note(format_args!(
                "raw {name} invoked_ns={start} completed_ns={} bytes={} reply={reply:?}",
                case.history.now_ns(),
                bytes(frame)
            ))?;
        }
        equal(
            "no AOF mutation caused by invalid frames",
            super::storage::v1_records(&case.data)?,
            before,
        )?;
        server.shutdown()?;
        let server = case.start(&args)?;
        let mut peer = server.connect()?;
        equal("valid control recovered", peer.get(b"good")?, value(b"ok"))?;
        case.check(1, b"good", None, Some(b"ok"))?;
        for key in [b"bad".as_slice(), b"oversized"] {
            equal(
                "invalid target absent after restart",
                peer.get(key)?,
                Reply::Bulk(None),
            )?;
            case.note(format_args!("restart key={} absent", bytes(key)))?;
        }
        server.shutdown()
    })?;
    lab.note(format_args!("Compile-time control is separate: cargo test --locked -p kv-store --doc. A raw byte boundary does not provide that invariant."))?;
    Ok(Verdict::Equivalent)
}

pub fn outcomes(lab: &Lab<'_>) -> Result<Verdict> {
    let generic = lab.mode == "generic-error";
    let mut observed = Vec::new();
    for (point, baseline_code, recovered) in [
        ("before_append", "WRITES_UNAVAILABLE", b"old".as_slice()),
        ("after_sync", "OUTCOME_UNKNOWN", b"first"),
    ] {
        observed.push(lab.case(point, |case| {
            let server = case.start(&[])?;
            let mut origin = server.connect()?;
            equal(
                "seed before injected write",
                case.set(&mut origin, 1, b"k", b"old")?,
                Reply::Ok,
            )?;
            case.controls.clear(point, "hit")?;
            case.controls.arm(point, "fail", b"")?;
            let reply = case.set(&mut origin, 1, b"k", b"first")?;
            equal(
                "wire failure classification",
                code(&reply),
                Some(if generic { "FAILURE" } else { baseline_code }),
            )?;
            case.hit(point)?;
            equal(
                "fault was consumed",
                case.controls.path().join(format!("{point}.fail")).exists(),
                false,
            )?;
            equal(
                "live state still old",
                case.get(&mut origin, 1, b"k")?,
                value(b"old"),
            )?;
            case.note(format_args!(
                "inject {point}: {reply:?}; recovered before rival={}",
                bytes(recovered)
            ))?;
            server.shutdown()?;
            let server = case.start(&[])?;
            let mut competitor = server.connect()?;
            equal(
                "actual effect before retry",
                competitor.get(b"k")?,
                value(recovered),
            )?;
            case.check(1, b"k", None, Some(recovered))?;
            equal(
                "competitor overwrite",
                case.set(&mut competitor, 2, b"k", b"rival")?,
                Reply::Ok,
            )?;
            equal(
                "blind retry can replace rival",
                case.set(&mut server.connect()?, 3, b"k", b"first")?,
                Reply::Ok,
            )?;
            equal(
                "retry overwrote rival",
                case.get(&mut competitor, 2, b"k")?,
                value(b"first"),
            )?;
            server.shutdown()?;
            let server = case.start(&[])?;
            equal(
                "unconditional retry persists",
                server.connect()?.get(b"k")?,
                value(b"first"),
            )?;
            case.check(1, b"k", None, Some(b"first"))?;
            server.shutdown()?;
            Ok(reply)
        })?);
    }
    equal(
        "definite and uncertain wire responses coincide only in generic mode",
        observed.first() == observed.last(),
        generic,
    )?;
    Ok(if generic {
        Verdict::Counterexample("identical FAILURE covered both no write and a replayed write")
    } else {
        Verdict::Equivalent
    })
}

pub fn tenant(lab: &Lab<'_>) -> Result<Verdict> {
    lab.case("stable-configured-tenant", |case| {
        let args = ["--tenant", "42"];
        let mut server = case.start(&args)?;
        let mut first = server.connect()?;
        let mut second = server.connect()?;
        equal(
            "first local socket writes",
            case.history
                .request(&mut first, 42, 1, set(b"shared", b"local"))?,
            Reply::Ok,
        )?;
        equal(
            "separate socket has same configured tenant",
            case.history.request(&mut second, 42, 2, get(b"shared"))?,
            value(b"local"),
        )?;
        server.kill()?;
        let server = case.start(&["--tenant", "7"])?;
        equal(
            "different configured tenant cannot read 42's replay",
            server.connect()?.get(b"shared")?,
            Reply::Bulk(None),
        )?;
        case.check(7, b"shared", None, None)?;
        server.shutdown()?;
        let server = case.start(&args)?;
        equal(
            "stable configured ID recovers the value",
            server.connect()?.get(b"shared")?,
            value(b"local"),
        )?;
        case.check(42, b"shared", None, Some(b"local"))?;
        server.shutdown()
    })?;
    Ok(Verdict::Equivalent)
}
