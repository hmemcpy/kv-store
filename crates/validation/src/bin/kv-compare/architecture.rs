use super::lab::{Case, Lab, Verdict, code, equal, get, set, silent, value};
use super::storage;
use kv_persistence_model::persistence::{Scenario, Violation, run_scenario};
use kv_validation::{Client, Reply, Result};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::sync::Barrier;
use std::time::{Duration, Instant};

pub fn writer(lab: &Lab<'_>) -> Result<Verdict> {
    for workload in ["hot", "distinct"] {
        lab.case(workload, |case| parallel(case, 8, workload, 9, 0, true))?;
    }
    Ok(Verdict::Equivalent)
}

pub fn locks(lab: &Lab<'_>) -> Result<Verdict> {
    for clients in [1, 8, 64] {
        for workload in ["read-heavy", "write-heavy", "hot"] {
            lab.case(&format!("{clients}-{workload}"), |case| {
                parallel(case, clients, workload, 9, 0, false)
            })?;
        }
    }
    Ok(Verdict::Equivalent)
}

pub fn key_sizes(lab: &Lab<'_>) -> Result<Verdict> {
    for key_size in [9, 1024] {
        for populated in [0, 32, 128] {
            lab.case(&format!("key-{key_size}-population-{populated}"), |case| {
                parallel(case, 4, "distinct", key_size, populated, false)
            })?;
        }
    }
    Ok(Verdict::Equivalent)
}

fn sized_key(index: u64, size: usize) -> Vec<u8> {
    let mut key = vec![b'K'; size];
    key[..8].copy_from_slice(&index.to_be_bytes());
    key
}

fn parallel(
    case: &Case<'_>,
    clients: usize,
    workload: &str,
    key_size: usize,
    populated: u64,
    inspect_log: bool,
) -> Result<()> {
    let mut server = case.start(&[])?;
    let mut setup = server.connect()?;
    let ring = if clients == 64 { 8 } else { 1 };
    let seeds = populated.max(ring);
    let mut keys = BTreeSet::new();
    for index in 0..seeds {
        let key = sized_key(index, key_size);
        equal(
            "seed populated key",
            case.set(&mut setup, 1, &key, b"seed")?,
            Reply::Ok,
        )?;
        keys.insert(key);
    }
    // Pre-connect so failures cannot strand peers at the starting barrier.
    let peers = (0..clients)
        .map(|_| server.connect())
        .collect::<std::io::Result<Vec<_>>>()?;
    let gate = Barrier::new(clients);
    std::thread::scope(|scope| -> Result<()> {
        let mut work = Vec::new();
        for (index, mut peer) in (0_u64..).zip(peers) {
            let gate = &gate;
            work.push(scope.spawn(move || -> Result<Option<Vec<u8>>> {
                let shared = sized_key(index % ring, key_size);
                let distinct = sized_key(seeds + index, key_size);
                let target =
                    if workload == "distinct" || (workload == "write-heavy" && index % 3 == 0) {
                        &distinct
                    } else {
                        &shared
                    };
                gate.wait();
                if workload == "read-heavy" {
                    for _ in 0..3 {
                        if !matches!(
                            case.get(&mut peer, 10 + index, &shared)?,
                            Reply::Bulk(Some(_))
                        ) {
                            return Err("seeded read was missing".into());
                        }
                    }
                    if index % 8 != 0 {
                        return Ok(None);
                    }
                }
                let payload = index.to_be_bytes();
                equal(
                    "concurrent SET",
                    case.set(&mut peer, 10 + index, target, &payload)?,
                    Reply::Ok,
                )?;
                if target == &distinct || populated > 0 {
                    equal(
                        "exact lookup after SET",
                        case.get(&mut peer, 10 + index, target)?,
                        value(&payload),
                    )?;
                }
                Ok(Some(target.clone()))
            }));
        }
        for work in work {
            if let Some(key) = work.join().map_err(|_| "load worker panicked")?? {
                keys.insert(key);
            }
        }
        Ok(())
    })?;
    let live = keys
        .iter()
        .map(|key| Ok((key.clone(), case.get(&mut setup, 1, key)?)))
        .collect::<Result<BTreeMap<_, _>>>()?;
    server.kill()?;
    if inspect_log {
        let log = storage::v1_records(&case.data)?;
        let observed = log
            .iter()
            .map(|(_, key, bytes)| (key.clone(), bytes.clone()))
            .collect::<BTreeSet<_>>();
        let committed = case
            .history
            .events()?
            .into_iter()
            .filter_map(|event| match (event.command, event.outcome) {
                (kv_validation::Command::Set(key, bytes), kv_validation::Outcome::Committed) => {
                    Some((key, bytes))
                }
                _ => None,
            })
            .collect::<BTreeSet<_>>();
        equal(
            "all unique acknowledged mutations are logged",
            observed,
            committed,
        )?;
        equal(
            "no extra/duplicate AOF records",
            log.len(),
            clients + usize::try_from(seeds)?,
        )?;
        for (key, expected) in &live {
            let found = log
                .iter()
                .rev()
                .find(|(_, k, _)| k == key)
                .ok_or("acknowledged key missing from log")?;
            equal(
                "append order agrees with last live value",
                value(&found.2),
                expected.clone(),
            )?;
        }
        case.note(format_args!(
            "all {0} AOF records in append order: {log:?}",
            log.len()
        ))?;
    }
    let recovered = case.start(&[])?;
    let mut check = recovered.connect()?;
    for (key, expected) in live {
        let actual = check.get(&key)?;
        equal("last live value after crash", actual.clone(), expected)?;
        let Reply::Bulk(actual) = actual else {
            return Err("GET returned no bulk reply".into());
        };
        case.check(1, &key, None, actual.as_deref())?;
    }
    recovered.shutdown()
}

pub fn stall(lab: &Lab<'_>) -> Result<Verdict> {
    lab.case("stalled-sync", |case| stalled(case, false))?;
    Ok(if lab.mode == "command-loop" {
        Verdict::Counterexample("independent GET cannot progress during a sync stall")
    } else {
        Verdict::Equivalent
    })
}

pub fn publication(lab: &Lab<'_>) -> Result<Verdict> {
    lab.case("stalled-sync", |case| stalled(case, true))?;
    Ok(if lab.mode == "publish-before-sync" {
        Verdict::Counterexample("GET exposed unsynced value; model can discard its bytes")
    } else {
        Verdict::Equivalent
    })
}

fn stalled(case: &Case<'_>, fail: bool) -> Result<()> {
    let server = case.start(&[])?;
    let mut writer = server.connect()?;
    let mut peer = server.connect()?;
    equal(
        "seed old value",
        case.set(&mut writer, 1, b"k", b"old")?,
        Reply::Ok,
    )?;
    equal(
        "unpaused GET positive control",
        case.get(&mut peer, 2, b"k")?,
        value(b"old"),
    )?;
    case.pause("before_sync")?;
    let write = case.send(&mut writer, 1, set(b"k", b"new"))?;
    case.hit("before_sync")?;
    silent(&mut writer)?;
    let blocked = case.lab.mode == "command-loop";
    let early = case.lab.mode == "publish-before-sync";
    let read = case.send(&mut peer, 2, get(b"k"))?;
    let visible = if early { b"new" } else { b"old" };
    if blocked {
        silent(&mut peer)?;
        case.note(format_args!("GET has no output while sync is paused"))?;
    }
    if fail {
        case.controls.arm("before_sync", "fail", b"")?;
    }
    if !blocked {
        equal(
            "GET during stalled sync",
            case.receive(&mut peer, read)?,
            value(visible),
        )?;
    } else {
        case.release("before_sync")?;
        equal(
            "loop GET after release",
            case.receive(&mut peer, read)?,
            value(b"new"),
        )?;
    }
    if !blocked {
        case.release("before_sync")?;
    }
    let reply = case.receive(&mut writer, write)?;
    if fail {
        equal("failed sync outcome", code(&reply), Some("OUTCOME_UNKNOWN"))?;
        equal(
            "GET after failed sync",
            case.get(&mut peer, 2, b"k")?,
            value(visible),
        )?;
        model(
            case,
            if early {
                Scenario::EarlyPublication
            } else {
                Scenario::Baseline
            },
            Violation::PublishedWriteLost(1),
            early,
        )?;
    } else {
        equal("SET completed after release", reply, Reply::Ok)?;
    }
    server.shutdown()?;
    let server = case.start(&[])?;
    equal(
        "issued append is retained by process restart",
        server.connect()?.get(b"k")?,
        value(b"new"),
    )?;
    case.check(1, b"k", None, Some(b"new"))?;
    server.shutdown()
}

fn model(case: &Case<'_>, scenario: Scenario, witness: Violation, expected: bool) -> Result<()> {
    let boundaries = run_scenario(scenario)?;
    let before_sync = boundaries
        .iter()
        .find(|boundary| boundary.name == "after append / before sync")
        .ok_or("model lost before-sync boundary")?;
    equal(
        "power-loss witness at the observed ordering boundary",
        before_sync
            .outcomes
            .iter()
            .any(|outcome| outcome.violations.contains(&witness)),
        expected,
    )?;
    case.note(format_args!(
        "Independent power-loss model, not process kill: {scenario:?}: {before_sync:?}"
    ))
}

pub fn early_ack(lab: &Lab<'_>) -> Result<Verdict> {
    let early = lab.mode == "background-sync";
    lab.case("ack-before-first-sync", |case| {
        let args: &[&str] = if early {
            &["--background-sync-ms", "20"]
        } else {
            &[]
        };
        let mut server = case.start(args)?;
        let mut writer = server.connect()?;
        case.controls.clear("after_sync", "hit")?;
        case.pause("before_sync")?;
        let write = case.send(&mut writer, 1, set(b"risk", b"not-yet-stable"))?;
        case.hit("before_sync")?;
        let admitted = case.controls.wait_event(0, "queued_admission", |_| true)?;
        equal(
            "success boundary has not happened",
            case.controls.path().join("after_sync.hit").exists(),
            false,
        )?;
        if early {
            equal(
                "ACK while first sync held",
                case.receive(&mut writer, write)?,
                Reply::Ok,
            )?;
            case.note(format_args!(
                "1 acknowledged operation and {} encoded AOF bytes at risk; sync still held",
                admitted.amount
            ))?;
        } else {
            silent(&mut writer)?;
            case.history.finish(write, None)?;
        }
        let kill_ns = case.history.now_ns();
        server.kill()?;
        if early {
            let event = case.history.events()?.pop().ok_or("ACK history missing")?;
            case.note(format_args!(
                "ACK-to-kill lower bound {} ns; first sync did not start",
                kill_ns - event.completed_ns
            ))?;
        }
        case.release("before_sync")?;
        model(
            case,
            if early {
                Scenario::EarlyAcknowledgment
            } else {
                Scenario::Baseline
            },
            Violation::AcknowledgedWriteLost(1),
            early,
        )?;
        let server = case.start(args)?;
        equal(
            "process kill did not drop issued cached bytes",
            server.connect()?.get(b"risk")?,
            value(b"not-yet-stable"),
        )?;
        case.check(1, b"risk", None, Some(b"not-yet-stable"))?;
        server.shutdown()
    })?;
    Ok(if early {
        Verdict::Counterexample(
            "wire acknowledged an unsynced write; model admits its acknowledged loss",
        )
    } else {
        Verdict::Equivalent
    })
}

pub fn tenants(lab: &Lab<'_>) -> Result<Verdict> {
    if !lab.experiment {
        return Ok(Verdict::Pending(
            "requires --experiment for the trusted multi-listener baseline",
        ));
    }
    for (label, schedule) in [
        ("one", &[1, 1, 1][..]),
        ("balanced", &[1, 2, 3, 1, 2, 3]),
        ("skew", &[1, 1, 2, 1, 3, 1, 1, 1]),
    ] {
        lab.case(label, |case| {
            let args = ["--tenant-listeners", "2=127.0.0.1:0,3=127.0.0.1:0"];
            let mut server = case.start(&args)?;
            let connect = |server: &kv_validation::Server, tenant| -> Result<Client> {
                Ok(Client::connect(
                    if tenant == 1 {
                        server.address()
                    } else {
                        server
                            .tenant_address(tenant)
                            .ok_or("missing tenant address")?
                    },
                    Duration::from_secs(3),
                )?)
            };
            let mut latest = [None; 3];
            for (turn, &tenant) in (0_u8..).zip(schedule) {
                let mut client = connect(&server, tenant)?;
                let data = [u8::try_from(tenant)?, turn];
                equal(
                    "trusted tenant write",
                    case.history.request(
                        &mut client,
                        tenant,
                        u64::from(turn) + 1,
                        set(b"same", &data),
                    )?,
                    Reply::Ok,
                )?;
                latest[usize::try_from(tenant - 1)?] = Some(data);
                for (peer, expected) in (1..).zip(latest) {
                    let mut client = connect(&server, peer)?;
                    equal(
                        "same key bytes isolated in live tenant",
                        case.history.request(
                            &mut client,
                            peer,
                            100 + u64::from(turn),
                            get(b"same"),
                        )?,
                        expected.map_or(Reply::Bulk(None), |bytes| value(&bytes)),
                    )?;
                }
            }
            server.kill()?;
            let server = case.start(&args)?;
            for (tenant, expected) in (1..).zip(latest) {
                equal(
                    "same key bytes isolated after replay",
                    connect(&server, tenant)?.get(b"same")?,
                    expected.map_or(Reply::Bulk(None), |bytes| value(&bytes)),
                )?;
                case.check(
                    tenant,
                    b"same",
                    None,
                    expected.as_ref().map(|bytes| bytes.as_slice()),
                )?;
            }
            server.shutdown()
        })?;
    }
    Ok(Verdict::Equivalent)
}

pub fn snapshot(lab: &Lab<'_>) -> Result<Verdict> {
    for growth in [false, true] {
        lab.case(if growth { "growing" } else { "overwrite" }, |case| {
            retained(case, 1024 * 1024, growth)
        })?;
    }
    Ok(Verdict::Equivalent)
}

pub fn values(lab: &Lab<'_>) -> Result<Verdict> {
    for size in [256, 256 * 1024, 1024 * 1024] {
        lab.case(&format!("value-{size}"), |case| retained(case, size, false))?;
    }
    lab.case("historical-16mib-backpressure", backpressure)?;
    Ok(Verdict::Equivalent)
}

fn retained(case: &Case<'_>, size: usize, growth: bool) -> Result<()> {
    let mut server = case.start(&[])?;
    let mut peer = server.connect()?;
    let mut slow = server.connect()?;
    let old = vec![b'a'; size];
    let held_snapshot = case.lab.mode == "snapshot";
    equal(
        "seed large value",
        case.set(&mut peer, 1, b"k", &old)?,
        Reply::Ok,
    )?;
    if held_snapshot {
        case.pause("read_snapshot_loaded")?;
    }
    let read = case.send(&mut slow, 2, get(b"k"))?;
    if held_snapshot {
        case.hit("read_snapshot_loaded")?;
        silent(&mut slow)?;
    } else {
        equal(
            "old response selected before overwrite",
            slow.peek(Duration::from_secs(2))?,
            Some(b'$'),
        )?;
    }
    let mut new = vec![b'b'; size];
    for index in 0_u8..4 {
        new.fill(b'b' + index);
        if growth {
            equal(
                "insert while earlier socket is not drained",
                case.set(&mut peer, 1, &[b'i', index], b"growth")?,
                Reply::Ok,
            )?;
        }
        equal(
            "overwrite with earlier reply undrained",
            case.set(&mut peer, 1, b"k", &new)?,
            Reply::Ok,
        )?;
        if !held_snapshot {
            equal(
                "new reply visible to peer",
                case.get(&mut peer, 1, b"k")? == value(&new),
                true,
            )?;
        }
    }
    if held_snapshot {
        silent(&mut slow)?;
        case.note(format_args!("four distinct overwrite generations acknowledged while a reader held the original generation"))?;
        case.release("read_snapshot_loaded")?;
        equal(
            "fresh reader sees latest published generation",
            case.get(&mut peer, 1, b"k")? == value(&new),
            true,
        )?;
    }
    equal(
        "delayed reader still receives original bytes",
        case.receive(&mut slow, read)? == value(&old),
        true,
    )?;
    if !held_snapshot {
        case.note(format_args!("undrained old reply {size} bytes; kernel buffering may retain some or all bytes; not an allocation measurement"))?;
    }
    server.kill()?;
    let server = case.start(&[])?;
    let mut peer = server.connect()?;
    equal(
        "latest value after restart",
        peer.get(b"k")? == value(&new),
        true,
    )?;
    case.check(1, b"k", None, Some(&new))?;
    if growth {
        for index in 0_u8..4 {
            equal(
                "new key after restart",
                peer.get(&[b'i', index])?,
                value(b"growth"),
            )?;
            case.check(1, &[b'i', index], None, Some(b"growth"))?;
        }
    }
    server.shutdown()
}

fn backpressure(case: &Case<'_>) -> Result<()> {
    let old = vec![b'v'; 16 << 20];
    let record = kv_validation::v1_fixture::record(1, b"big", &old)?;
    kv_validation::v1_fixture::write_segment(&case.data, 1, 1, &[record])?;
    kv_validation::v1_fixture::write_manifest(&case.data, 1, 1, &[])?;
    let args = ["--max-connections", "2", "--io-timeout-ms", "750"];
    let server = case.start(&args)?;
    let mut slow = server.connect()?;
    let mut peer = server.connect()?;
    equal(
        "peer admitted",
        case.get(&mut peer, 1, b"pipelined")?,
        Reply::Bulk(None),
    )?;
    let read = case.history.begin(1, 2, get(b"big"));
    let following = case.history.begin(1, 2, set(b"pipelined", b"not-run"));
    slow.send(&[get(b"big").encode(), set(b"pipelined", b"not-run").encode()].concat())?;
    equal(
        "historical reply started",
        slow.peek(Duration::from_secs(2))?,
        Some(b'$'),
    )?;
    equal(
        "overwrite while socket has an undrained 16 MiB reply",
        case.set(&mut peer, 1, b"big", b"new")?,
        Reply::Ok,
    )?;
    equal(
        "rewrite visible without reading blocked socket",
        case.get(&mut peer, 1, b"big")?,
        value(b"new"),
    )?;
    let start = Instant::now();
    let mut refused = 0;
    loop {
        let mut candidate = Client::connect(server.address(), Duration::from_millis(500))?;
        match candidate.get(b"big") {
            Ok(reply) => {
                equal(
                    "write deadline released slot for a new connection",
                    reply,
                    value(b"new"),
                )?;
                break;
            }
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::UnexpectedEof
                        | std::io::ErrorKind::ConnectionReset
                        | std::io::ErrorKind::BrokenPipe
                ) =>
            {
                refused += 1
            }
            Err(e) => return Err(e.into()),
        }
        if start.elapsed() > Duration::from_secs(3) {
            return Err("slow reader kept its connection slot past the write deadline".into());
        }
        equal(
            "peer live while slow socket owns other slot",
            case.get(&mut peer, 1, b"pipelined")?,
            Reply::Bulk(None),
        )?;
        std::thread::sleep(Duration::from_millis(25));
    }
    equal("other slot was initially unavailable", refused > 0, true)?;
    case.note(format_args!("unread 16 MiB reply stalled the session; slot reused after {:?} and {refused} refused connections", start.elapsed()))?;
    equal(
        "stalled socket received only a partial old reply",
        slow.read_reply().is_err(),
        true,
    )?;
    case.history.finish(read, None)?;
    case.history.finish(following, None)?;
    equal(
        "following pipeline SET never executed",
        case.get(&mut peer, 1, b"pipelined")?,
        Reply::Bulk(None),
    )?;
    server.shutdown()?;
    let server = case.start(&args)?;
    let mut peer = server.connect()?;
    equal("overwrite recovers", peer.get(b"big")?, value(b"new"))?;
    equal(
        "blocked pipeline SET absent after restart",
        peer.get(b"pipelined")?,
        Reply::Bulk(None),
    )?;
    case.check(1, b"big", Some(&old), Some(b"new"))?;
    case.check(1, b"pipelined", None, None)?;
    server.shutdown()
}

pub fn queue(lab: &Lab<'_>) -> Result<Verdict> {
    lab.case("full-queue-disconnected-sender", |case| {
        let args = ["--queue-capacity", "1"];
        let mut server = case.start(&args)?;
        let mut head = server.connect()?;
        let mut disconnected = server.connect()?;
        let mut excess = server.connect()?;
        case.pause("before_sync")?;
        let a = case.send(&mut head, 1, set(b"head", b"one"))?;
        case.hit("before_sync")?;
        let head_event = case.controls.wait_event(0, "queued_admission", |_| true)?;
        let b = case.send(&mut disconnected, 2, set(b"gone", b"two"))?;
        case.controls
            .wait_event(head_event.sequence, "queued_admission", |_| true)?;
        disconnected.disconnect()?;
        case.history.finish(b, None)?;
        equal(
            "full queue is a definite rejection",
            code(&case.set(&mut excess, 3, b"overflow", b"three")?),
            Some("BUSY"),
        )?;
        case.release("before_sync")?;
        equal("head completes", case.receive(&mut head, a)?, Reply::Ok)?;
        equal(
            "ack barrier drains disconnected job",
            case.set(&mut head, 1, b"barrier", b"done")?,
            Reply::Ok,
        )?;
        server.kill()?;
        let server = case.start(&args)?;
        let mut check = server.connect()?;
        for (key, expected) in [
            (b"head".as_slice(), Some(b"one".as_slice())),
            (b"gone", Some(b"two")),
            (b"overflow", None),
        ] {
            equal(
                "queue replay",
                check.get(key)?,
                expected.map_or(Reply::Bulk(None), value),
            )?;
            case.check(1, key, None, expected)?;
        }
        server.shutdown()
    })?;
    Ok(Verdict::Equivalent)
}

pub fn inflight(lab: &Lab<'_>) -> Result<Verdict> {
    let count_only = lab.mode == "count-only";
    for limit in [1_572_864, 2_621_440] {
        lab.case(&format!("byte-budget-{limit}"), |case| {
            let budget = limit.to_string();
            let metrics = case.evidence.join("metrics.json");
            let metric_path = metrics.to_str().ok_or("metrics path isn't UTF8")?;
            let args = ["--inflight-bytes", &budget, "--queue-capacity", "2", "--max-connections", "5"];
            let server = case.start(&[args.as_slice(), &["--metrics-file", metric_path]].concat())?;
            let mut head = server.connect()?;
            let mut partial = server.connect()?;
            let mut second = server.connect()?;
            let payload = vec![b'p'; 1 << 20];
            case.pause("before_sync")?;
            let a = case.send(&mut head, 1, set(b"full", &payload))?;
            case.hit("before_sync")?;
            let seq = case.controls.wait_event(0, "queued_admission", |_| true)?.sequence;
            let header = b"*3\r\n$3\r\nSET\r\n$7\r\npartial\r\n$1048576\r\n";
            let unfinished = case.history.begin(1, 2, set(b"partial", &payload));
            partial.send(header)?;
            let accepts_two = count_only || limit > 2 * payload.len();
            if accepts_two {
                let event = case.controls.wait_event(seq, "body_reserved", |e| e.amount == 1 << 20)?;
                case.note(format_args!("partial body reserved while full value held: {event:?}"))?;
                silent(&mut partial)?;
                partial.disconnect()?;
                case.history.finish(unfinished, None)?;
            } else {
                equal("fails before next payload is sent", code(&case.receive(&mut partial, unfinished)?), Some("BUSY"))?;
            }
            let b = case.send(&mut second, 3, set(b"second", &payload))?;
            if accepts_two {
                case.controls.wait_event(seq, "queued_admission", |_| true)?;
                case.release("before_sync")?;
                equal("second full request accepted", case.receive(&mut second, b)?, Reply::Ok)?;
            } else {
                equal("second full request rejected", code(&case.receive(&mut second, b)?), Some("BUSY"))?;
                case.release("before_sync")?;
            }
            equal("head acknowledges", case.receive(&mut head, a)?, Reply::Ok)?;
            server.shutdown()?;
            let peak = metric(&metrics, "peak_inflight_bytes")?;
            let expected_payload = (if accepts_two { 2 } else { 1 }) * u64::try_from(payload.len())?;
            equal("peak records all simultaneously reserved payloads", peak >= expected_payload, true)?;
            if !count_only {
                equal("peak never exceeds byte budget", peak <= u64::try_from(limit)?, true)?;
            }
            case.note(format_args!("peak reserved bytes={peak}; budget={limit}; lower bound on simultaneous payload bytes={expected_payload}"))?;
            let server = case.start(&args)?;
            let mut check = server.connect()?;
            for (key, expected) in [(b"full".as_slice(), Some(payload.as_slice())), (b"partial", None), (b"second", accepts_two.then_some(payload.as_slice()))] {
                equal("reserved/rejected reply matches replay", check.get(key)? == expected.map_or(Reply::Bulk(None), value), true)?;
                case.check(1, key, None, expected)?;
            }
            server.shutdown()
        })?;
    }
    Ok(if count_only {
        Verdict::Counterexample("accepted overlapping payloads beyond the baseline byte budget")
    } else {
        Verdict::Equivalent
    })
}

pub fn connections(lab: &Lab<'_>) -> Result<Verdict> {
    for idle_count in [1, 8, 32] {
        lab.case(&format!("idle-{idle_count}"), |case| {
            let mut server = case.start(&["--io-timeout-ms", "1200"])?;
            let mut idle = (0..idle_count)
                .map(|_| server.connect())
                .collect::<std::io::Result<Vec<_>>>()?;
            for (id, client) in (1..).zip(&mut idle) {
                equal(
                    "idle socket was admitted",
                    case.get(client, id, b"unused")?,
                    Reply::Bulk(None),
                )?;
            }
            if let Ok(status) = fs::read_to_string(format!("/proc/{}/status", server.pid())) {
                fs::write(case.evidence.join("proc-status.txt"), status)?;
            }
            let mut active = server.connect()?;
            for index in 0..8_u8 {
                equal(
                    "hot write with idle sockets",
                    case.set(&mut active, 100, b"hot", &[index])?,
                    Reply::Ok,
                )?;
            }
            if let Some(first) = idle.first_mut() {
                let expired = first.peek(Duration::from_secs(2));
                equal(
                    "idle socket closed by deadline",
                    expired.is_ok_and(|byte| byte.is_none()),
                    true,
                )?;
            }
            server.kill()?;
            let server = case.start(&[])?;
            equal(
                "hot write recovered",
                server.connect()?.get(b"hot")?,
                value(&[7]),
            )?;
            case.check(1, b"hot", None, Some(&[7]))?;
            server.shutdown()
        })?;
    }
    lab.case("historical-16mib-backpressure", backpressure)?;
    Ok(Verdict::Equivalent)
}

fn metric(path: &std::path::Path, key: &str) -> Result<u64> {
    let content = fs::read_to_string(path)?;
    let key = format!("\"{key}\"");
    let (_, after) = content
        .split_once(&key)
        .ok_or_else(|| format!("missing metric {key}"))?;
    let after = after
        .trim_start()
        .strip_prefix(':')
        .ok_or("malformed metric")?
        .trim_start();
    let end = after
        .find(|c: char| !c.is_ascii_digit())
        .ok_or("malformed metric number")?;
    Ok(after[..end].parse()?)
}

pub fn sync_policies(lab: &Lab<'_>) -> Result<Verdict> {
    for (name, spacing) in [("sparse", 20), ("burst", 0), ("sustained", 1)] {
        lab.case(name, |case| {
            let metrics = case.evidence.join("metrics.json");
            let path = metrics.to_str().ok_or("metrics path isn't UTF8")?;
            let mut args = vec!["--metrics-file", path];
            if lab.mode == "timed-batch" {
                args.extend(["--batch-window-us", "2000"]);
            }
            let server = case.start(&args)?;
            let mut clients = (0..12)
                .map(|_| server.connect())
                .collect::<std::io::Result<Vec<_>>>()?;
            let tick = Instant::now();
            let mut calls = Vec::new();
            for (i, peer) in (0_u8..).zip(&mut clients) {
                let due = tick + Duration::from_millis(u64::from(i) * spacing);
                if let Some(wait) = due.checked_duration_since(Instant::now()) {
                    std::thread::sleep(wait);
                }
                case.note(format_args!(
                    "scheduled index={i} due_ns={}",
                    Duration::from_millis(u64::from(i) * spacing).as_nanos()
                ))?;
                calls.push(case.send(peer, u64::from(i), set(&[i], &[i, 42]))?);
            }
            for (peer, call) in clients.iter_mut().zip(calls) {
                equal("scheduled SET reply", case.receive(peer, call)?, Reply::Ok)?;
            }
            server.shutdown()?;
            let syncs = metric(&metrics, "sync_count")?;
            if lab.mode == "sync-each" || spacing == 20 {
                equal("one isolated write per sync", syncs, 12)?;
            } else {
                equal(
                    "all writes shared 1..=12 syncs",
                    (1..=12).contains(&syncs),
                    true,
                )?;
            }
            equal(
                "each scheduled record reached log",
                metric(&metrics, "batch_records")?,
                12,
            )?;
            let server = case.start(&[])?;
            let mut check = server.connect()?;
            for i in 0..12_u8 {
                equal(
                    "each scheduled append recovered",
                    check.get(&[i])?,
                    value(&[i, 42]),
                )?;
                case.check(1, &[i], None, Some(&[i, 42]))?;
            }
            server.shutdown()
        })?;
    }
    lab.case("failed-sync", |case| stalled(case, true))?;
    Ok(Verdict::Equivalent)
}

pub fn coalescing(lab: &Lab<'_>) -> Result<Verdict> {
    for repeated in [false, true] {
        lab.case(if repeated { "same-key" } else { "distinct" }, |case| {
            let metrics = case.evidence.join("metrics.json");
            let args = [
                "--metrics-file",
                metrics.to_str().ok_or("metrics path isn't UTF8")?,
            ];
            let server = case.start(&args)?;
            let mut head = server.connect()?;
            let mut peers = (0..3)
                .map(|_| server.connect())
                .collect::<std::io::Result<Vec<_>>>()?;
            case.pause("before_sync")?;
            let initial = case.send(&mut head, 1, set(b"seed", b"ok"))?;
            case.hit("before_sync")?;
            let mut seq = case
                .controls
                .wait_event(0, "queued_admission", |_| true)?
                .sequence;
            let mut calls = Vec::new();
            let mut keys = Vec::new();
            for (i, peer) in (0_u8..).zip(&mut peers) {
                let key = [b'k', if repeated { 0 } else { i }];
                calls.push(case.send(peer, u64::from(i) + 2, set(&key, &[i]))?);
                keys.push(key);
                seq = case
                    .controls
                    .wait_event(seq, "queued_admission", |_| true)?
                    .sequence;
            }
            equal(
                "overlapping GET before publication",
                case.get(&mut headless(&server)?, 8, b"k\0")?,
                Reply::Bulk(None),
            )?;
            case.release("before_sync")?;
            equal("head ack", case.receive(&mut head, initial)?, Reply::Ok)?;
            for (peer, call) in peers.iter_mut().zip(calls) {
                equal(
                    "each batched SET has OK",
                    case.receive(peer, call)?,
                    Reply::Ok,
                )?;
            }
            server.shutdown()?;
            let disk = storage::v1_records(&case.data)?;
            equal("same number of records despite coalescing", disk.len(), 4)?;
            for (i, ((_, key, bytes), expected)) in (0_u8..).zip(disk.iter().skip(1).zip(&keys)) {
                equal(
                    "accepted AOF order",
                    (key.as_slice(), bytes.as_slice()),
                    (expected.as_slice(), &[i][..]),
                )?;
            }
            if lab.experiment {
                equal(
                    "map assignments",
                    metric(&metrics, "map_assignments")?,
                    if repeated && lab.mode == "coalesced" {
                        2
                    } else {
                        4
                    },
                )?;
            } else {
                case.note(format_args!(
                    "ordinary baseline does not expose map_assignments"
                ))?;
            }
            let server = case.start(&[])?;
            let mut peer = server.connect()?;
            for (i, key) in (0_u8..).zip(&keys) {
                let final_value = [if repeated { 2 } else { i }];
                equal(
                    "replay follows log instead of number of assignments",
                    peer.get(key)?,
                    value(&final_value),
                )?;
                case.check(1, key, None, Some(&final_value))?;
            }
            server.shutdown()
        })?;
    }
    Ok(Verdict::Equivalent)
}

fn headless(server: &kv_validation::Server) -> Result<Client> {
    Ok(server.connect()?)
}
