#![forbid(unsafe_code)]

mod architecture;
mod lab;
mod network;
mod storage;

use kv_validation::Result;
use lab::{Lab, Verdict};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};

type Scenario = fn(&Lab<'_>) -> Result<Verdict>;

struct Row {
    id: &'static str,
    executable: &'static str,
    modes: &'static [&'static str],
    scenario: Scenario,
}

const ROWS: &[Row] = &[
    Row {
        id: "A01",
        executable: "experiment",
        modes: &["mutex-writer"],
        scenario: architecture::writer,
    },
    Row {
        id: "A02",
        executable: "experiment",
        modes: &["command-loop"],
        scenario: architecture::stall,
    },
    Row {
        id: "A03",
        executable: "experiment",
        modes: &["mutex-map"],
        scenario: architecture::locks,
    },
    Row {
        id: "A04",
        executable: "experiment",
        modes: &["global-lock", "partitioned"],
        scenario: architecture::tenants,
    },
    Row {
        id: "A05",
        executable: "experiment",
        modes: &["snapshot"],
        scenario: architecture::snapshot,
    },
    Row {
        id: "A06",
        executable: "experiment",
        modes: &["b-tree"],
        scenario: architecture::key_sizes,
    },
    Row {
        id: "A07",
        executable: "experiment",
        modes: &["copy-values"],
        scenario: architecture::values,
    },
    Row {
        id: "A08",
        executable: "experiment",
        modes: &["condvar-queue"],
        scenario: architecture::queue,
    },
    Row {
        id: "A09",
        executable: "experiment",
        modes: &["count-only"],
        scenario: architecture::inflight,
    },
    Row {
        id: "A10",
        executable: "tokio",
        modes: &["tokio"],
        scenario: architecture::connections,
    },
    Row {
        id: "A11",
        executable: "experiment",
        modes: &["sync-each", "timed-batch"],
        scenario: architecture::sync_policies,
    },
    Row {
        id: "A12",
        executable: "experiment",
        modes: &["coalesced"],
        scenario: architecture::coalescing,
    },
    Row {
        id: "A13",
        executable: "experiment",
        modes: &["publish-before-sync"],
        scenario: architecture::publication,
    },
    Row {
        id: "A14",
        executable: "experiment",
        modes: &["background-sync"],
        scenario: architecture::early_ack,
    },
    Row {
        id: "A15",
        executable: "tokio-experiment",
        modes: &["concurrent-dispatch"],
        scenario: network::pipeline,
    },
    Row {
        id: "S01",
        executable: "storage-experiment",
        modes: &["trailing-checksum"],
        scenario: storage::length_corruption,
    },
    Row {
        id: "S02",
        executable: "storage-experiment",
        modes: &["length-only"],
        scenario: storage::payload_corruption,
    },
    Row {
        id: "S03",
        executable: "storage-experiment",
        modes: &["checksums-only-sealed"],
        scenario: storage::sealed_lengths,
    },
    Row {
        id: "S04",
        executable: "storage-experiment",
        modes: &["strict-tail"],
        scenario: storage::short_tail,
    },
    Row {
        id: "S05",
        executable: "storage-experiment",
        modes: &["filename-scan"],
        scenario: storage::manifest,
    },
    Row {
        id: "S06",
        executable: "experiment",
        modes: &["paused-rewrite", "append-forever"],
        scenario: storage::compaction,
    },
    Row {
        id: "S07",
        executable: "experiment",
        modes: &["late-compaction"],
        scenario: storage::headroom,
    },
    Row {
        id: "S08",
        executable: "storage-experiment",
        modes: &["version-dispatch", "latest-only"],
        scenario: storage::version,
    },
    Row {
        id: "S09",
        executable: "storage-experiment",
        modes: &["unprotected"],
        scenario: storage::ownership,
    },
    Row {
        id: "S10",
        executable: "tokio-experiment",
        modes: &["line-protocol"],
        scenario: network::wire,
    },
    Row {
        id: "S11",
        executable: "tokio-experiment",
        modes: &["raw-boundary"],
        scenario: network::invalid,
    },
    Row {
        id: "S12",
        executable: "tokio-experiment",
        modes: &["generic-error"],
        scenario: network::outcomes,
    },
    Row {
        id: "S13",
        executable: "",
        modes: &[],
        scenario: network::tenant,
    },
];

struct Options {
    rows: Vec<String>,
    paths: BTreeMap<String, PathBuf>,
    output: PathBuf,
    baseline_only: bool,
}

fn options() -> Result<Option<Options>> {
    let mut args = std::env::args_os().skip(1);
    let mut rows = Vec::new();
    let mut paths = BTreeMap::new();
    let mut output = None;
    let mut baseline_only = false;
    while let Some(arg) = args.next() {
        let flag = arg.to_str().ok_or("non-UTF8 option")?;
        match flag {
            "--list" => {
                if !paths.is_empty() || !rows.is_empty() || args.next().is_some() {
                    return Err("--list takes no other options".into());
                }
                for row in ROWS {
                    println!("{}\t{}", row.id, row.modes.join(","));
                }
                return Ok(None);
            }
            "--baseline-only" => baseline_only = true,
            "--row" => {
                let id = args
                    .next()
                    .ok_or("missing row ID")?
                    .into_string()
                    .map_err(|_| "invalid row ID")?;
                if !ROWS.iter().any(|row| row.id == id) || rows.contains(&id) {
                    return Err(format!("unknown or repeated row {id}").into());
                }
                rows.push(id);
            }
            "--output" if output.is_none() => {
                output = Some(PathBuf::from(
                    args.next().ok_or("missing output directory")?,
                ))
            }
            "--baseline"
            | "--experiment"
            | "--storage-experiment"
            | "--tokio"
            | "--tokio-experiment"
            | "--historical-server" => {
                let path = fs::canonicalize(args.next().ok_or("missing binary path")?)?;
                if paths
                    .insert(flag.trim_start_matches("--").to_owned(), path)
                    .is_some()
                {
                    return Err(format!("repeated option {flag}").into());
                }
            }
            _ => return Err(format!("unknown option {flag}").into()),
        }
    }
    if !paths.contains_key("baseline") {
        return Err("provide --baseline PATH".into());
    }
    Ok(Some(Options {
        rows,
        paths,
        output: output.ok_or("provide --output NEW_DIR")?,
        baseline_only,
    }))
}

fn arm(
    options: &Options,
    row: &Row,
    mode: &str,
    binary: &Path,
    experiment: bool,
) -> Result<Verdict> {
    let dir = options.output.join(row.id).join(mode);
    fs::create_dir_all(&dir)?;
    let lab = Lab {
        mode,
        binary,
        experiment,
        evidence: &dir,
        paths: &options.paths,
    };
    lab.note(format_args!(
        "row={} mode={} binary={} experiment_flag={}",
        row.id,
        mode,
        binary.display(),
        experiment
    ))?;
    (row.scenario)(&lab)
}

fn report(out: &mut File, row: &str, mode: &str, status: &str, detail: &str) -> Result<()> {
    let detail = detail.replace(['\n', '\r', '\t'], " ");
    writeln!(out, "{row}\t{mode}\t{status}\t{detail}")?;
    println!("{row}\t{mode}\t{status}\t{detail}");
    Ok(())
}

fn run(options: &Options) -> Result<()> {
    fs::create_dir(&options.output)?;
    let mut out = File::create(options.output.join("results.tsv"))?;
    writeln!(out, "row\tarm\tstatus\tdetail")?;
    let baseline = options.paths.get("baseline").ok_or("missing baseline")?;
    let mut failures = 0;
    let mut missing = 0;
    for row in ROWS
        .iter()
        .filter(|row| options.rows.is_empty() || options.rows.iter().any(|id| id == row.id))
    {
        let alternative = options.paths.get(row.executable);
        // Use the matching experimental baseline where the fixture needs its
        // listener, fault controls, metric, file format, or transport. Other rows use
        // the separately built ordinary server for their baseline control.
        let special = matches!(
            row.id,
            "A04" | "A12" | "A15" | "S07" | "S08" | "S10" | "S11" | "S12"
        );
        let matched = alternative.filter(|_| special);
        match arm(
            options,
            row,
            "baseline",
            matched.unwrap_or(baseline),
            matched.is_some(),
        ) {
            Ok(Verdict::Equivalent) => report(
                &mut out,
                row.id,
                "baseline",
                "BASELINE_PASS",
                "fixture assertions held",
            )?,
            Ok(Verdict::Pending(why)) => {
                missing += 1;
                report(&mut out, row.id, "baseline", "MISSING", why)?;
            }
            Ok(Verdict::Counterexample(_)) => {
                failures += 1;
                report(
                    &mut out,
                    row.id,
                    "baseline",
                    "FAIL",
                    "baseline may not claim a weaker guarantee",
                )?;
            }
            Err(e) => {
                failures += 1;
                report(&mut out, row.id, "baseline", "FAIL", &e.to_string())?;
            }
        }
        for mode in row.modes {
            if let Some(binary) = alternative.filter(|_| !options.baseline_only) {
                match arm(options, row, mode, binary, row.executable != "tokio") {
                    Ok(Verdict::Equivalent) => report(
                        &mut out,
                        row.id,
                        mode,
                        "EQUIVALENT",
                        "correctness fixture held; performance is separate",
                    )?,
                    Ok(Verdict::Counterexample(reason)) => {
                        report(&mut out, row.id, mode, "COUNTEREXAMPLE", reason)?
                    }
                    Ok(Verdict::Pending(why)) => {
                        missing += 1;
                        report(&mut out, row.id, mode, "MISSING", why)?;
                    }
                    Err(e) => {
                        failures += 1;
                        report(&mut out, row.id, mode, "FAIL", &e.to_string())?;
                    }
                }
            } else {
                missing += 1;
                report(
                    &mut out,
                    row.id,
                    mode,
                    "MISSING",
                    &format!("requires --{} (not run)", row.executable),
                )?;
            }
        }
        if row.id == "S13" {
            report(
                &mut out,
                row.id,
                "certificate-tenant",
                "DEFERRED",
                "optional; no authentication, renewal, or handshake evidence",
            )?;
        }
    }
    if failures != 0 || (missing != 0 && !options.baseline_only) {
        return Err(
            format!("{failures} failed and {missing} missing arms; see results.tsv").into(),
        );
    }
    Ok(())
}

fn main() -> std::process::ExitCode {
    match options().and_then(|options| options.as_ref().map_or(Ok(()), run)) {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("kv-compare: {e}");
            std::process::ExitCode::FAILURE
        }
    }
}
