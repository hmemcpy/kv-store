#![forbid(unsafe_code)]

mod admission;
mod durability;
mod storage;

use kv_validation::{Client, Command, Controls, Reply, Result, Server, TestDir};
use std::fmt::Debug;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

type Scenario = (&'static str, fn(&Path) -> Result<()>);
const SCENARIOS: &[Scenario] = &[
    ("protocol", admission::protocol),
    ("request-limits", admission::request_limits),
    ("configuration", admission::configuration),
    ("connection-limit", admission::connection_limit),
    ("slow-reader", storage::slow_reader),
    ("inflight-limit", admission::inflight_limit),
    ("queue-and-quota-order", admission::queue_and_quota),
    ("disk-budget", admission::disk_budget),
    ("batch-boundary", storage::batch_boundary),
    ("visibility-and-session-order", durability::visibility),
    ("lost-replies", durability::lost_replies),
    ("ownership", durability::ownership),
    ("crash-boundaries", durability::crash_boundaries),
    ("io-failures", durability::io_failures),
    ("graceful-shutdown", durability::graceful_shutdown),
    ("corruption-and-truncation", storage::corruption),
    ("historical-format-and-lowered-limits", storage::historical),
    ("rotation-boundaries", storage::rotation),
    ("compaction-boundaries", storage::compaction),
    ("compaction-memory-budget", storage::compaction_memory),
];

struct Fixture<'a> {
    binary: &'a Path,
    data: PathBuf,
    controls: Controls,
    _root: TestDir,
}

impl<'a> Fixture<'a> {
    fn new(binary: &'a Path, label: &str) -> Result<Self> {
        let root = TestDir::new(label)?;
        let data = root.path().join("data");
        std::fs::create_dir(&data)?;
        let controls = Controls::new(root.path().join("controls"))?;
        Ok(Self {
            binary,
            data,
            controls,
            _root: root,
        })
    }

    fn start(&self, args: &[&str]) -> Result<Server> {
        Server::start(self.binary, &self.data, Some(self.controls.path()), args)
    }

    fn refuse(&self, args: &[&str]) -> Result<()> {
        Server::expect_refusal(self.binary, &self.data, Some(self.controls.path()), args)
    }

    fn point(&self, point: &str, action: &str) -> Result<()> {
        self.controls.clear(point, "hit")?;
        self.controls.arm(point, action, b"")?;
        Ok(())
    }
}

fn equal<T: PartialEq + Debug>(context: &str, actual: T, expected: T) -> Result<()> {
    if actual != expected {
        return Err(format!("{context}: expected {expected:?}, got {actual:?}").into());
    }
    Ok(())
}

fn error(context: &str, actual: Reply, code: &str) -> Result<()> {
    if matches!(&actual, Reply::Error(message) if message.split_ascii_whitespace().nth(1) == Some(code))
    {
        Ok(())
    } else {
        Err(format!("{context}: expected ERR {code}, got {actual:?}").into())
    }
}

fn bulk(value: &[u8]) -> Reply {
    Reply::Bulk(Some(value.to_vec()))
}
fn set(key: &[u8], value: &[u8]) -> Command {
    Command::Set(key.to_vec(), value.to_vec())
}
fn get(key: &[u8]) -> Command {
    Command::Get(key.to_vec())
}

fn closed(client: &mut Client) -> Result<()> {
    match client.peek(Duration::from_secs(2)) {
        Ok(None) => Ok(()),
        Err(e)
            if matches!(
                e.kind(),
                std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::ConnectionAborted
            ) =>
        {
            Ok(())
        }
        result => Err(format!("expected prompt connection close, got {result:?}").into()),
    }
}

fn run() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    let mut binary = None;
    let mut wanted = None;
    while let Some(option) = args.next() {
        match option.to_str() {
            Some("--server") if binary.is_none() => {
                binary = Some(PathBuf::from(args.next().ok_or("missing server path")?))
            }
            Some("--scenario") if wanted.is_none() => {
                wanted = Some(args.next().ok_or("missing scenario name")?)
            }
            Some("--list") if binary.is_none() && wanted.is_none() && args.next().is_none() => {
                for (name, _) in SCENARIOS {
                    println!("{name}");
                }
                return Ok(());
            }
            _ => return Err("usage: kv-validate --server PATH [--scenario NAME] | --list".into()),
        }
    }
    let binary = std::fs::canonicalize(binary.ok_or("provide --server PATH")?)?;
    let mut passed = 0;
    let mut failed = 0;
    for (name, scenario) in SCENARIOS {
        if wanted.as_ref().is_some_and(|wanted| wanted != *name) {
            continue;
        }
        let start = Instant::now();
        match scenario(&binary) {
            Ok(()) => {
                passed += 1;
                println!("PASS {name} ({:.3}s)", start.elapsed().as_secs_f64());
            }
            Err(e) => {
                failed += 1;
                eprintln!("FAIL {name} ({:.3}s): {e}", start.elapsed().as_secs_f64());
            }
        }
    }
    if failed == 0 && passed > 0 {
        println!("{passed} scenarios passed");
        Ok(())
    } else if failed > 0 {
        Err(format!("{passed} passed, {failed} failed").into())
    } else {
        Err("unknown scenario; see --list".into())
    }
}

fn main() -> std::process::ExitCode {
    match run() {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("kv-validate: {e}");
            std::process::ExitCode::FAILURE
        }
    }
}
