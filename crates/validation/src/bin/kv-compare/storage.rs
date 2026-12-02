use super::lab::{Case, Lab, Verdict, bytes, code, equal, set, silent, value};
use kv_persistence_model::persistence::{Scenario, run_scenario};
use kv_validation::v1_fixture::{crc32c, segment};
use kv_validation::{Controls, Reply, Result, Server, TestDir};
use std::collections::BTreeSet;
use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

const HEADER: usize = 24;
const ROTATE: &[&str] = &[
    "--segment-bytes",
    "512",
    "--compaction-min-reclaim-bytes",
    "99999999",
];
const COMPACT: &[&str] = &[
    "--segment-bytes",
    "512",
    "--compaction-min-reclaim-bytes",
    "1",
];

fn number<const N: usize>(input: &[u8], at: usize) -> Result<[u8; N]> {
    Ok(input
        .get(at..at + N)
        .ok_or("fixture field past EOF")?
        .try_into()?)
}

fn u32_at(bytes: &[u8], at: usize) -> Result<u32> {
    Ok(u32::from_le_bytes(number(bytes, at)?))
}
fn u64_at(bytes: &[u8], at: usize) -> Result<u64> {
    Ok(u64::from_le_bytes(number(bytes, at)?))
}

fn active(dir: &Path) -> Result<PathBuf> {
    Ok(segment(dir, u64_at(&fs::read(dir.join("MANIFEST"))?, 28)?))
}

fn sealed(dir: &Path) -> Result<Vec<(u64, u64)>> {
    let manifest = fs::read(dir.join("MANIFEST"))?;
    (0..usize::try_from(u32_at(&manifest, 36)?)?)
        .map(|i| {
            Ok((
                u64_at(&manifest, 40 + i * 16)?,
                u64_at(&manifest, 48 + i * 16)?,
            ))
        })
        .collect()
}

fn rewrite_header(path: &Path, at: usize, update: &[u8]) -> Result<()> {
    let mut bytes = fs::read(path)?;
    bytes
        .get_mut(at..at + update.len())
        .ok_or("segment fixture missing field")?
        .copy_from_slice(update);
    let crc = crc32c(bytes.get(..20).ok_or("short segment fixture")?);
    bytes
        .get_mut(20..24)
        .ok_or("short segment fixture")?
        .copy_from_slice(&crc.to_le_bytes());
    fs::write(path, bytes)?;
    Ok(())
}

type Record = (u64, Vec<u8>, Vec<u8>);

fn v1_segment(input: &[u8]) -> Result<Vec<Record>> {
    equal("independent inspector sees v1", u32_at(input, 8)?, 1)?;
    let mut remaining = input.get(HEADER..).ok_or("short header")?;
    let mut records = Vec::new();
    while !remaining.is_empty() {
        let key_len = usize::try_from(u32_at(remaining, 8)?)?;
        let value_len = usize::try_from(u32_at(remaining, 12)?)?;
        let key_end = 20_usize.checked_add(key_len).ok_or("key length overflow")?;
        let value_end = key_end
            .checked_add(value_len)
            .ok_or("value length overflow")?;
        let payload = remaining.get(..value_end).ok_or("short record")?;
        equal(
            "record header CRC",
            u32_at(remaining, 16)?,
            crc32c(&payload[..16]),
        )?;
        equal(
            "record trailer CRC",
            u32_at(remaining, value_end)?,
            crc32c(payload),
        )?;
        records.push((
            u64_at(remaining, 0)?,
            payload[20..key_end].to_vec(),
            payload[key_end..].to_vec(),
        ));
        remaining = remaining.get(value_end + 4..).ok_or("short trailer")?;
    }
    Ok(records)
}

pub fn v1_records(dir: &Path) -> Result<Vec<Record>> {
    let mut result = Vec::new();
    for path in sealed(dir)?
        .iter()
        .map(|(id, _)| segment(dir, *id))
        .chain([active(dir)?])
    {
        result.extend(v1_segment(&fs::read(path)?)?);
    }
    Ok(result)
}

fn overwrite(case: &Case<'_>, path: &Path, at: usize, update: &[u8]) -> Result<()> {
    let mut input = fs::read(path)?;
    let old = input
        .get_mut(at..at + update.len())
        .ok_or("edit past fixture EOF")?;
    case.note(format_args!(
        "mutate {} size={} offset={at} old={} new={}",
        path.display(),
        fs::metadata(path)?.len(),
        bytes(old),
        bytes(update)
    ))?;
    old.copy_from_slice(update);
    fs::write(path, input)?;
    Ok(())
}

fn cut(case: &Case<'_>, path: &Path, len: u64) -> Result<()> {
    let previous = fs::metadata(path)?.len();
    if len >= previous {
        return Err("fixture is not a truncation".into());
    }
    OpenOptions::new().write(true).open(path)?.set_len(len)?;
    case.note(format_args!(
        "truncated {} len {previous}->{len}",
        path.display()
    ))
}

fn insert(case: &Case<'_>, args: &[&str], input: &[(&[u8], &[u8])]) -> Result<()> {
    let server = case.start(args)?;
    let mut client = server.connect()?;
    for &(key, data) in input {
        equal(
            "record fixture via RESP SET",
            case.set(&mut client, 1, key, data)?,
            Reply::Ok,
        )?;
    }
    server.shutdown()
}

pub fn length_corruption(lab: &Lab<'_>) -> Result<Verdict> {
    let weak = lab.mode == "trailing-checksum";
    lab.case("valid-record-length-beyond-eof", |case| {
        insert(case, &[], &[(b"keep", b"safe"), (b"k", b"ack")])?;
        let name = active(&case.data)?;
        let unmodified = case.start(&[])?;
        equal(
            "unmodified control",
            unmodified.connect()?.get(b"k")?,
            value(b"ack"),
        )?;
        unmodified.shutdown()?;
        let overhead = if weak { 20 } else { 24 };
        let start = HEADER + overhead + b"keep".len() + b"safe".len();
        overwrite(case, &name, start + 12, &120_u32.to_le_bytes())?;
        if !weak {
            return case.refuse(&[]);
        }
        let recovered = case.start(&[])?;
        equal(
            "damaged acknowledged record mistaken for a short tail",
            recovered.connect()?.get(b"k")?,
            Reply::Bulk(None),
        )?;
        equal(
            "prior record retained",
            recovered.connect()?.get(b"keep")?,
            value(b"safe"),
        )?;
        equal(
            "repair removed whole former record",
            fs::metadata(name)?.len(),
            u64::try_from(start)?,
        )?;
        equal(
            "acknowledged history really fails",
            case.history
                .check_key(1, b"k", None, Some(None), case.history.now_ns())?,
            false,
        )?;
        recovered.shutdown()
    })?;
    lab.case("issued-partial-body", |case| {
        partial(case, 22, false, "fail")
    })?;
    Ok(if weak {
        Verdict::Counterexample("in-cap corrupt length discarded an acknowledged complete record")
    } else {
        Verdict::Equivalent
    })
}

pub fn payload_corruption(lab: &Lab<'_>) -> Result<Verdict> {
    let weak = lab.mode == "length-only";
    lab.case("flip-first-value-byte", |case| {
        insert(case, &[], &[(b"k", b"good")])?;
        let server = case.start(&[])?;
        equal(
            "unmodified fixture recognized",
            server.connect()?.get(b"k")?,
            value(b"good"),
        )?;
        server.shutdown()?;
        overwrite(
            case,
            &active(&case.data)?,
            HEADER + if weak { 16 } else { 20 } + 1,
            b"f",
        )?;
        if !weak {
            return case.refuse(&[]);
        }
        let server = case.start(&[])?;
        equal(
            "wrong bytes returned",
            server.connect()?.get(b"k")?,
            value(b"food"),
        )?;
        equal(
            "corrupt bytes cannot explain the acknowledged history",
            case.history
                .check_key(1, b"k", None, Some(Some(b"food")), case.history.now_ns())?,
            false,
        )?;
        case.note(format_args!("returned 666f6f64 instead of 676f6f64"))?;
        server.shutdown()
    })?;
    Ok(if weak {
        Verdict::Counterexample("flipped payload byte was returned as a valid value")
    } else {
        Verdict::Equivalent
    })
}

fn rotated(case: &Case<'_>) -> Result<Vec<(u64, u64)>> {
    let data = [b'x'; 200];
    insert(case, ROTATE, &[(b"a", &data), (b"b", &data), (b"c", &data)])?;
    let segments = sealed(&case.data)?;
    equal(
        "one sealed file with exactly two records",
        segments.len(),
        1,
    )?;
    Ok(segments)
}

pub fn sealed_lengths(lab: &Lab<'_>) -> Result<Verdict> {
    let weak = lab.mode == "checksums-only-sealed";
    for (name, remove) in [
        ("unchanged", 0),
        ("one-byte-cut", 1),
        ("exact-record-cut", 225),
    ] {
        lab.case(name, |case| {
            let segments = rotated(case)?;
            let (id, len) = *segments.first().ok_or("sealed file missing")?;
            let path = segment(&case.data, id);
            equal(
                "declared sealed bytes match original file",
                fs::metadata(&path)?.len(),
                len,
            )?;
            if remove > 0 {
                cut(case, &path, len - remove)?;
            }
            case.note(format_args!(
                "manifest expected={len}, actual={}",
                fs::metadata(path)?.len()
            ))?;
            if remove == 1 || (remove > 0 && !weak) {
                return case.refuse(ROTATE);
            }
            let server = case.start(ROTATE)?;
            let mut peer = server.connect()?;
            for key in [b"a", b"b", b"c"] {
                let present = key != b"b" || remove == 0;
                let expected = present.then_some(&[b'x'; 200][..]);
                equal(
                    "sealed boundary result",
                    peer.get(key)?,
                    expected.map_or(Reply::Bulk(None), value),
                )?;
                if present {
                    case.check(1, key, None, expected)?;
                } else {
                    equal(
                        "complete-record loss contradicts ACK history",
                        case.history
                            .check_key(1, key, None, Some(None), case.history.now_ns())?,
                        false,
                    )?;
                }
            }
            server.shutdown()
        })?;
    }
    Ok(if weak {
        Verdict::Counterexample("sealed whole-record loss escaped individual record checksums")
    } else {
        Verdict::Equivalent
    })
}

fn partial(case: &Case<'_>, count: u64, strict: bool, action: &str) -> Result<()> {
    let mut server = case.start(&[])?;
    let mut peer = server.connect()?;
    equal(
        "old acknowledged",
        case.set(&mut peer, 1, b"old", b"stable")?,
        Reply::Ok,
    )?;
    let path = active(&case.data)?;
    let original = fs::metadata(&path)?.len();
    case.controls
        .arm("append_partial", action, count.to_string().as_bytes())?;
    equal(
        "partial append is uncertain",
        code(&case.set(&mut peer, 1, b"broken", b"partial-valid-header")?),
        Some("OUTCOME_UNKNOWN"),
    )?;
    equal(
        "partial append has no live effect",
        case.get(&mut peer, 1, b"broken")?,
        Reply::Bulk(None),
    )?;
    server.kill()?;
    equal(
        "fault really issued only specified bytes",
        fs::metadata(&path)?.len(),
        original + count,
    )?;
    equal(
        "single-shot append fault consumed",
        case.controls
            .path()
            .join(format!("append_partial.{action}"))
            .exists(),
        false,
    )?;
    if strict {
        case.refuse(&[])?;
        case.refuse(&[])?;
        equal(
            "strict failures never truncate",
            fs::metadata(&path)?.len(),
            original + count,
        )?;
        cut(case, &path, original)?;
        case.note(format_args!(
            "manual truncation to known prior boundary {}",
            original
        ))?;
    }
    for _ in 0..2 {
        let recovered = case.start(&[])?;
        equal(
            "ready only after active tail repaired",
            fs::metadata(&path)?.len(),
            original,
        )?;
        let mut peer = recovered.connect()?;
        equal(
            "valid acknowledged prefix",
            peer.get(b"old")?,
            value(b"stable"),
        )?;
        equal(
            "partial record absent",
            peer.get(b"broken")?,
            Reply::Bulk(None),
        )?;
        case.check(1, b"old", None, Some(b"stable"))?;
        case.check(1, b"broken", None, None)?;
        recovered.shutdown()?;
    }
    Ok(())
}

pub fn short_tail(lab: &Lab<'_>) -> Result<Verdict> {
    let strict = lab.mode == "strict-tail";
    for (name, bytes) in [("short-header", 8), ("short-body", 22)] {
        lab.case(name, |case| partial(case, bytes, strict, "fail"))?;
    }
    lab.case("complete-corrupt-record-control", |case| {
        insert(case, &[], &[(b"k", b"good")])?;
        overwrite(case, &active(&case.data)?, 45, b"f")?;
        case.refuse(&[])
    })?;
    Ok(if strict {
        Verdict::Counterexample("short active tail requires manual repair before startup")
    } else {
        Verdict::Equivalent
    })
}

pub fn manifest(lab: &Lab<'_>) -> Result<Verdict> {
    let scan = lab.mode == "filename-scan";
    lab.case("orphan-segment", |case| {
        insert(case, &[], &[(b"k", b"listed")])?;
        let other = TestDir::new("orphan-producer")?;
        let controls = Controls::new(other.path().join("controls"))?;
        let data = other.path().join("data");
        fs::create_dir(&data)?;
        let producer = case.start_with(&data, &controls, &[])?;
        equal(
            "write complete valid orphan using same format",
            producer.connect()?.set(b"k", b"orphan")?,
            Reply::Ok,
        )?;
        producer.shutdown()?;
        let orphan = segment(&case.data, 42);
        fs::copy(active(&data)?, &orphan)?;
        rewrite_header(&orphan, 12, &42_u64.to_le_bytes())?;
        case.note(format_args!(
            "MANIFEST lists only id 1, complete valid id 42 is unlisted"
        ))?;
        let server = case.start(&[])?;
        equal(
            "selected history after orphan",
            server.connect()?.get(b"k")?,
            value(if scan { b"orphan" } else { b"listed" }),
        )?;
        if scan {
            equal(
                "orphan was never issued by clients of this history",
                case.history.check_key(
                    1,
                    b"k",
                    None,
                    Some(Some(b"orphan")),
                    case.history.now_ns(),
                )?,
                false,
            )?;
        } else {
            case.check(1, b"k", None, Some(b"listed"))?;
        }
        server.shutdown()
    })?;
    lab.case("missing-mentioned-segment", |case| {
        let segments = rotated(case)?;
        let (id, _) = *segments.first().ok_or("no sealed segment")?;
        fs::remove_file(segment(&case.data, id))?;
        case.note(format_args!("removed listed sealed id={id}"))?;
        if !scan {
            return case.refuse(ROTATE);
        }
        let server = case.start(ROTATE)?;
        equal(
            "missing acknowledged record is not reported as startup failure",
            server.connect()?.get(b"a")?,
            Reply::Bulk(None),
        )?;
        equal(
            "surviving active still read",
            server.connect()?.get(b"c")?,
            value(&[b'x'; 200]),
        )?;
        case.check(1, b"c", None, Some(&[b'x'; 200]))?;
        server.shutdown()
    })?;
    for point in ["rotation_before_manifest", "manifest_after_rename"] {
        lab.case(point, |case| {
            let mut server = case.start(ROTATE)?;
            let mut peer = server.connect()?;
            for key in [b"a", b"b"] {
                equal(
                    "fill segment",
                    case.set(&mut peer, 1, key, &[b'x'; 200])?,
                    Reply::Ok,
                )?;
            }
            case.controls.clear(point, "hit")?;
            case.controls.arm(point, "crash", b"")?;
            let pending = case.send(&mut peer, 1, set(b"c", &[b'x'; 200]))?;
            case.hit(point)?;
            equal(
                "rotation killed at hook",
                server.wait_exit()?.success(),
                false,
            )?;
            case.history.finish(pending, None)?;
            case.controls.clear(point, "crash")?;
            case.note(format_args!(
                "before restart: MANIFEST bytes {}, segment entries {:?}",
                bytes(&fs::read(case.data.join("MANIFEST"))?),
                segment_lengths(&case.data)?
            ))?;
            let server = case.start(ROTATE)?;
            let mut peer = server.connect()?;
            equal(
                "old acknowledged data retained",
                peer.get(b"b")?,
                value(&[b'x'; 200]),
            )?;
            case.check(1, b"b", None, Some(&[b'x'; 200]))?;
            equal(
                "no append to new active",
                peer.get(b"c")?,
                Reply::Bulk(None),
            )?;
            case.check(1, b"c", None, None)?;
            // The process kill observes one directory state. Independent
            // stable-storage enumeration checks the other rename outcome.
            let model = run_scenario(Scenario::Baseline)?;
            let boundary = model
                .iter()
                .find(|b| b.name == "rotation renamed, directory not synced")
                .ok_or("model has no rename boundary")?;
            equal(
                "both stable directory outcomes preserve the acknowledged prefix",
                boundary.outcomes.iter().all(|o| o.violations.is_empty()),
                true,
            )?;
            equal(
                "two distinct stable directory generations",
                boundary
                    .outcomes
                    .iter()
                    .filter_map(|o| o.generation)
                    .collect::<BTreeSet<_>>()
                    .len(),
                2,
            )?;
            case.note(format_args!("model, not process kill: {boundary:?}"))?;
            server.shutdown()
        })?;
    }
    Ok(if scan {
        Verdict::Counterexample("orphan bytes replayed and missing listed bytes were silently lost")
    } else {
        Verdict::Equivalent
    })
}

fn segment_lengths(dir: &Path) -> Result<Vec<(String, u64)>> {
    let mut files = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with("segment-") && name.ends_with(".aof") {
            files.push((name, entry.metadata()?.len()));
        }
    }
    files.sort();
    Ok(files)
}

fn fill(case: &Case<'_>, args: &[&str]) -> Result<()> {
    let server = case.start(args)?;
    let mut peer = server.connect()?;
    for i in 0_u8..12 {
        equal(
            "generate sealed overwrite history",
            case.set(&mut peer, 1, b"hot", &[i; 180])?,
            Reply::Ok,
        )?;
    }
    equal(
        "seed distinct key",
        case.set(&mut peer, 1, b"keep", b"stable")?,
        Reply::Ok,
    )?;
    server.shutdown()?;
    if sealed(&case.data)?.len() < 3 {
        return Err("compaction precondition: at least three sealed files".into());
    }
    case.note(format_args!(
        "sealed precondition {:?}",
        sealed(&case.data)?
    ))
}

pub fn compaction(lab: &Lab<'_>) -> Result<Verdict> {
    let paused = lab.mode == "paused-rewrite";
    if lab.mode == "append-forever" {
        lab.case("no-reclaim-control", |case| {
            // The append-only variant may rotate or use one active log. Test
            // only the promised absence of rewrites, growth and correct reads.
            let server = case.start(COMPACT)?;
            let mut peer = server.connect()?;
            let initial = segment_lengths(&case.data)?
                .iter()
                .map(|(_, len)| len)
                .sum::<u64>();
            for i in 0_u8..32 {
                equal(
                    "append-only overwrite",
                    case.set(&mut peer, 1, b"hot", &[i; 180])?,
                    Reply::Ok,
                )?;
            }
            server.shutdown()?;
            let final_size = segment_lengths(&case.data)?
                .iter()
                .map(|(_, len)| len)
                .sum::<u64>();
            equal(
                "all encoded overwrite bytes retained",
                final_size >= initial + 32 * 207,
                true,
            )?;
            equal(
                "never reached an output rewrite",
                case.controls
                    .path()
                    .join("compaction_output_synced.hit")
                    .exists(),
                false,
            )?;
            case.note(format_args!(
                "append forever log bytes {initial}->{final_size}"
            ))?;
            let server = case.start(COMPACT)?;
            equal(
                "no reclamation did not change value",
                server.connect()?.get(b"hot")?,
                value(&[31; 180]),
            )?;
            case.check(1, b"hot", None, Some(&[31; 180]))?;
            server.shutdown()
        })?;
        return Ok(Verdict::Counterexample(
            "no reclamation; all overwrite bytes retained",
        ));
    }
    for point in [
        None,
        Some("compaction_output_synced"),
        Some("compaction_before_manifest"),
        Some("manifest_after_rename"),
        Some("compaction_after_manifest"),
        Some("before_obsolete_delete"),
    ] {
        lab.case(point.unwrap_or("overlap-success"), |case| {
            fill(case, ROTATE)?;
            let initial = segment_lengths(&case.data)?;
            case.pause("compaction_output_synced")?;
            let mut server = case.start(COMPACT)?;
            case.hit("compaction_output_synced")?;
            let mut peer = server.connect()?;
            let call = case.send(&mut peer, 2, set(b"hot", b"newer-active"))?;
            if paused {
                silent(&mut peer)?;
                case.note(format_args!("rewrite held foreground write"))?;
            }
            let mut pending = Some(call);
            if !paused {
                equal(
                    "online active write during rewrite",
                    case.receive(&mut peer, pending.take().ok_or("lost active call")?)?,
                    Reply::Ok,
                )?;
            }
            if let Some(point) = point {
                if point != "compaction_output_synced" {
                    case.controls.clear(point, "hit")?;
                }
                case.controls.arm(point, "crash", b"")?;
            }
            case.release("compaction_output_synced")?;
            if let Some(point) = point {
                if point != "compaction_output_synced" {
                    case.hit(point)?;
                }
                equal(
                    "child crashed at selected compaction boundary",
                    server.wait_exit()?.success(),
                    false,
                )?;
                case.controls.clear(point, "crash")?;
                if let Some(pending) = pending {
                    case.history.finish(pending, None)?;
                }
            } else {
                if let Some(pending) = pending {
                    equal(
                        "paused rewrite releases successful active write",
                        case.receive(&mut peer, pending)?,
                        Reply::Ok,
                    )?;
                }
                case.hit("compaction_after_manifest")?;
                server.shutdown()?;
            }
            case.note(format_args!(
                "rewrite segment bytes before={initial:?} after={:?}",
                segment_lengths(&case.data)?
            ))?;
            let server = case.start(ROTATE)?;
            let mut peer = server.connect()?;
            let expected = if paused && point.is_some() {
                &[11; 180][..]
            } else {
                b"newer-active"
            };
            equal(
                "compaction preserves latest acknowledged active value",
                peer.get(b"hot")?,
                value(expected),
            )?;
            equal(
                "unrelated value survives rewrite",
                peer.get(b"keep")?,
                value(b"stable"),
            )?;
            case.check(1, b"hot", None, Some(expected))?;
            case.check(1, b"keep", None, Some(b"stable"))?;
            server.shutdown()
        })?;
    }
    Ok(if paused {
        Verdict::Counterexample("foreground SET cannot finish during the full rewrite")
    } else {
        Verdict::Equivalent
    })
}

pub fn headroom(lab: &Lab<'_>) -> Result<Verdict> {
    let late = lab.mode == "late-compaction";
    lab.case("capacity-and-actual-write-failure", |case| {
        let args = ["--disk-budget-bytes", "1700", "--segment-bytes", "512", "--compaction-min-reclaim-bytes", "99999999"];
        let server = case.start(&args)?;
        let mut peer = server.connect()?;
        let mut last = None;
        for i in 0_u8..24 {
            let payload = [i; 180];
            let reply = case.set(&mut peer, 1, b"hot", &payload)?;
            if reply == Reply::Ok { last = Some(payload); }
            else { equal("pre-append budget classified as definite", code(&reply), Some("DISK_LIMIT"))?; case.note(format_args!("definite budget refusal at write {i}"))?; break; }
        }
        let last = last.ok_or("no write fit disk budget fixture")?;
        equal("budget exhaustion occurred", case.history.events()?.iter().any(|event| matches!(&event.outcome, kv_validation::Outcome::Rejected(error) if error == "ERR DISK_LIMIT")), true)?;
        server.shutdown()?;
        let server = case.start(&args)?;
        equal("disk rejection did not change replay", server.connect()?.get(b"hot")?, value(&last))?;
        case.check(1, b"hot", None, Some(&last))?;
        server.shutdown()
    })?;
    lab.case("partial-append-io-error", |case| {
        partial(
            case,
            22,
            false,
            if lab.experiment { "enospc" } else { "fail" },
        )
    })?;
    if lab.experiment {
        lab.case("injected-compaction-output-enospc", |case| {
            fill(case, ROTATE)?;
            let manifest = fs::read(case.data.join("MANIFEST"))?;
            let files = segment_lengths(&case.data)?;
            let used = files.iter().map(|(_, len)| len).sum::<u64>();
            // Late mode must trigger at this occupancy (but leave room for
            // the actual output), not stop at its budget check.
            let budget = if late { used + 600 } else { used + 2600 }.to_string();
            let mut args = COMPACT.to_vec();
            args.extend([
                "--disk-budget-bytes",
                &budget,
                "--tenant-quota-bytes",
                "193",
            ]);
            if late {
                args.extend(["--late-compaction-percent", "80"]);
            }
            case.pause("before_compaction_output")?;
            let server = case.start(&args)?;
            let mut peer = server.connect()?;
            case.hit("before_compaction_output")?;
            equal(
                "live reads during staged rewrite",
                case.get(&mut peer, 2, b"hot")?,
                value(&[11; 180]),
            )?;
            case.controls.arm("compaction_output", "enospc", b"7\n")?;
            case.release("before_compaction_output")?;
            let deadline = Instant::now() + Duration::from_secs(3);
            loop {
                let reply = case.set(&mut peer, 2, b"extra", b"x")?;
                if code(&reply) == Some("WRITES_UNAVAILABLE") {
                    break;
                }
                equal(
                    "probe cannot mutate log before rewrite failure",
                    code(&reply),
                    Some("QUOTA_EXCEEDED"),
                )?;
                if Instant::now() >= deadline {
                    return Err("output failure did not disable writes".into());
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            equal(
                "injected output fault consumed",
                case.controls
                    .path()
                    .join("compaction_output.enospc")
                    .exists(),
                false,
            )?;
            server.shutdown()?;
            equal(
                "failed rewrite did not change manifest",
                fs::read(case.data.join("MANIFEST"))?,
                manifest,
            )?;
            equal(
                "failed rewrite retained every authoritative segment",
                segment_lengths(&case.data)?,
                files,
            )?;
            let recovered = case.start(ROTATE)?;
            let mut peer = recovered.connect()?;
            equal(
                "acknowledged prefix survives rewrite failure",
                peer.get(b"hot")?,
                value(&[11; 180]),
            )?;
            equal(
                "rejected probe absent on replay",
                peer.get(b"extra")?,
                Reply::Bulk(None),
            )?;
            case.check(1, b"hot", None, Some(&[11; 180]))?;
            case.check(1, b"extra", None, None)?;
            recovered.shutdown()
        })?;
    }
    if !lab.experiment {
        return Ok(Verdict::Pending(
            "budget and generic append controls passed; matched replacement or ENOSPC controls require --experiment",
        ));
    }
    lab.case("rewrite-under-same-headroom", |case| {
        let mut args = vec![
            "--segment-bytes",
            "200",
            "--disk-budget-bytes",
            "600",
            "--compaction-min-reclaim-bytes",
            "1",
        ];
        if late {
            args.extend(["--late-compaction-percent", "50"]);
        }
        case.pause("before_compaction_output")?;
        let server = case.start(&args)?;
        let mut peer = server.connect()?;
        for n in 0..3_u8 {
            equal(
                "seed one of three overwrites",
                case.set(&mut peer, 1, b"key", &[n; 80])?,
                Reply::Ok,
            )?;
        }
        case.hit("before_compaction_output")?;
        let initial = segment_lengths(&case.data)?;
        equal(
            "same 393 log bytes before fourth write",
            initial.iter().map(|(_, n)| n).sum::<u64>(),
            393,
        )?;
        let fourth = case.set(&mut peer, 1, b"key", &[b'd'; 80])?;
        let last = if late {
            equal(
                "unreserved write fits but takes rewrite space",
                fourth,
                Reply::Ok,
            )?;
            let at_limit = segment_lengths(&case.data)?;
            equal(
                "four 131-byte segments after the fourth write",
                at_limit.iter().map(|(_, n)| n).sum::<u64>(),
                524,
            )?;
            equal(
                "further write fails definitely",
                code(&case.set(&mut peer, 1, b"new", &[b'e'; 80])?),
                Some("DISK_LIMIT"),
            )?;
            equal(
                "definite refusal did not append",
                segment_lengths(&case.data)?,
                at_limit,
            )?;
            case.release("before_compaction_output")?;
            let event = case
                .controls
                .wait_event(0, "compaction_no_space", |e| e.amount == 131)?;
            equal(
                "late rewrite did not install",
                case.controls
                    .events()?
                    .iter()
                    .any(|e| e.name == "compaction_installed"),
                false,
            )?;
            case.note(format_args!(
                "600-byte budget, 524 used: replacement needs {} bytes and cannot be charged",
                event.amount
            ))?;
            [b'd'; 80]
        } else {
            equal(
                "reserve makes fourth write a definite rejection",
                code(&fourth),
                Some("DISK_LIMIT"),
            )?;
            equal(
                "definite refusal did not append",
                segment_lengths(&case.data)?,
                initial,
            )?;
            case.release("before_compaction_output")?;
            let installed = case
                .controls
                .wait_event(0, "compaction_installed", |e| e.amount > 0)?;
            case.note(format_args!(
                "600-byte budget, 393 used before rewrite; installed replacement: {installed:?}"
            ))?;
            [2; 80]
        };
        equal(
            "last accepted data remains live",
            case.get(&mut peer, 1, b"key")?,
            value(&last),
        )?;
        server.shutdown()?;
        let server = case.start(&args)?;
        let mut peer = server.connect()?;
        equal(
            "same final ACK after restart",
            peer.get(b"key")?,
            value(&last),
        )?;
        equal(
            "definitely rejected new key stays absent",
            peer.get(b"new")?,
            Reply::Bulk(None),
        )?;
        case.check(1, b"key", None, Some(&last))?;
        case.check(1, b"new", None, None)?;
        server.shutdown()
    })?;
    Ok(if late {
        Verdict::Counterexample(
            "fourth write took reserved rewrite space; late policy could not install replacement",
        )
    } else {
        Verdict::Equivalent
    })
}

pub fn version(lab: &Lab<'_>) -> Result<Verdict> {
    let Some(historical) = lab.paths.get("historical-server") else {
        return Ok(Verdict::Pending(
            "requires --historical-server built at the pinned v1 revision",
        ));
    };
    let latest = lab.mode == "latest-only";
    let updated = lab.mode == "version-dispatch" || latest;
    lab.case("old-producer-and-lowered-admission", |case| {
        let original = Server::start(historical, &case.data, None, &[])?;
        let mut client = original.connect()?;
        equal("v1 actual producer SET", case.set(&mut client, 1, b"historical-long-key", b"historic-value")?, Reply::Ok)?;
        original.shutdown()?;
        let old_path = active(&case.data)?;
        equal("provenance file has v1 segment header", u32_at(&fs::read(&old_path)?, 8)?, 1)?;
        fs::copy(&old_path, case.evidence.join("v1-produced.aof"))?;
        fs::copy(case.data.join("MANIFEST"), case.evidence.join("v1-produced.MANIFEST"))?;
        case.note(format_args!("genuine old producer {} expected pin 6ad709238830ed93f161b5e16146a2d0dc1068cb; evidence contains exact emitted files", historical.display()))?;
        let args = ["--max-key-bytes", "1", "--max-value-bytes", "2"];
        if latest { return case.refuse(&args); }
        let server = case.start(&args)?;
        let mut client = server.connect()?;
        equal("historical long key and value visible with smaller SET admission", case.get(&mut client, 1, b"historical-long-key")?, value(b"historic-value"))?;
        for (key, value) in [(b"new-long".as_slice(), b"x".as_slice()), (b"z", b"123")] {
            equal("SET still enforces current limits", code(&case.set(&mut server.connect()?, 2, key, value)?), Some("TOO_LARGE"))?;
        }
        equal("new format/current limit legal SET", case.set(&mut client, 1, b"n", b"v2")?, Reply::Ok)?;
        server.shutdown()?;
        if updated {
            equal("active version upgraded to 2", u32_at(&fs::read(active(&case.data)?)?, 8)?, 2)?;
            equal("old v1 retained in sealed history", sealed(&case.data)?.iter().any(|(id, _)| segment(&case.data, *id) == old_path), true)?;
            // The latest-only decoder must refuse this actual mixed format.
            Server::expect_refusal(lab.binary, &case.data, Some(case.controls.path()), &["--experiment", "latest-only"])?;
        }
        let server = case.start(&args)?;
        let mut client = server.connect()?;
        equal("old and new values both replay", client.get(b"historical-long-key")?, value(b"historic-value"))?;
        equal("current record survives", client.get(b"n")?, value(b"v2"))?;
        case.check(1, b"n", None, Some(b"v2"))?;
        case.check(1, b"historical-long-key", None, Some(b"historic-value"))?;
        for key in [b"new-long".as_slice(), b"z"] { equal("failed new request absent", client.get(key)?, Reply::Bulk(None))?; case.check(1, key, None, None)?; }
        server.shutdown()
    })?;
    lab.case("fresh-and-unknown-version", |case| {
        insert(case, &[], &[(b"k", b"fresh")])?;
        equal(
            "fresh fixture created with expected version",
            u32_at(&fs::read(active(&case.data)?)?, 8)?,
            if updated { 2 } else { 1 },
        )?;
        let server = case.start(&[])?;
        equal(
            "current format accepted",
            server.connect()?.get(b"k")?,
            value(b"fresh"),
        )?;
        case.check(1, b"k", None, Some(b"fresh"))?;
        server.shutdown()?;
        rewrite_header(&active(&case.data)?, 8, &99_u32.to_le_bytes())?;
        case.note(format_args!(
            "unknown version 99 with recomputed valid segment header CRC"
        ))?;
        case.refuse(&[])
    })?;
    Ok(if latest {
        Verdict::Counterexample(
            "latest-only startup refuses a v1 log actually written by the pinned old server",
        )
    } else {
        Verdict::Equivalent
    })
}

pub fn ownership(lab: &Lab<'_>) -> Result<Verdict> {
    let weak = lab.mode == "unprotected";
    lab.case("competing-owners", |case| {
        insert(case, &[], &[(b"seed", b"kept")])?;
        let server = case.start(&[])?;
        let mut first = server.connect()?;
        let other = Controls::new(case.controls.path().join("second"))?;
        if !weak {
            Server::expect_refusal(lab.binary, &case.data, Some(other.path()), &case.argv(&[]))?;
            equal(
                "original owner remains writable",
                case.set(&mut first, 1, b"first", b"one")?,
                Reply::Ok,
            )?;
            server.shutdown()?;
        } else {
            let contender = case.start_with(&case.data, &other, &[])?;
            let mut second = contender.connect()?;
            case.pause("before_sync")?;
            let write = case.send(&mut first, 1, set(b"first", b"one"))?;
            case.hit("before_sync")?;
            equal(
                "second owner commits while first stalled",
                case.set(&mut second, 2, b"second", b"two")?,
                Reply::Ok,
            )?;
            case.release("before_sync")?;
            equal(
                "first owner also acknowledges",
                case.receive(&mut first, write)?,
                Reply::Ok,
            )?;
            equal(
                "first owner's live map is stale",
                case.get(&mut first, 1, b"second")?,
                Reply::Bulk(None),
            )?;
            equal(
                "second owner's live map is stale",
                case.get(&mut second, 2, b"first")?,
                Reply::Bulk(None),
            )?;
            fs::copy(
                other.path().join("events.log"),
                case.evidence.join("second-events.log"),
            )?;
            contender.shutdown()?;
            server.shutdown()?;
        }
        let server = case.start(&[])?;
        let mut client = server.connect()?;
        equal(
            "first acknowledged mutation recovered",
            client.get(b"first")?,
            value(b"one"),
        )?;
        let second = weak.then_some(b"two".as_slice());
        equal(
            "loopback replay of acknowledged second mutation",
            client.get(b"second")?,
            second.map_or(Reply::Bulk(None), value),
        )?;
        if weak {
            for (key, payload) in [
                (b"first".as_slice(), b"one".as_slice()),
                (b"second", b"two"),
            ] {
                equal(
                    "ack followed by stale read cannot be linearized",
                    case.history.check_key(
                        1,
                        key,
                        None,
                        Some(Some(payload)),
                        case.history.now_ns(),
                    )?,
                    false,
                )?;
            }
        } else {
            case.check(1, b"first", None, Some(b"one"))?;
        }
        server.shutdown()
    })?;
    Ok(if weak {
        Verdict::Counterexample("two unfenced owners returned stale values after the other's ACK")
    } else {
        Verdict::Equivalent
    })
}
