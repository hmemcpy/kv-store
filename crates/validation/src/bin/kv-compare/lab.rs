use kv_validation::{
    Call, Client, Command, Controls, History, Outcome, Reply, Result, Server, TestDir,
};
use std::collections::BTreeMap;
use std::fmt::{Arguments, Debug};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

pub enum Verdict {
    Equivalent,
    Counterexample(&'static str),
    Pending(&'static str),
}

pub struct Lab<'a> {
    pub mode: &'a str,
    pub binary: &'a Path,
    pub experiment: bool,
    pub evidence: &'a Path,
    pub paths: &'a BTreeMap<String, PathBuf>,
}

impl Lab<'_> {
    pub fn note(&self, args: Arguments<'_>) -> Result<()> {
        writeln!(
            OpenOptions::new()
                .create(true)
                .append(true)
                .open(self.evidence.join("run.txt"))?,
            "{args}"
        )?;
        Ok(())
    }

    pub fn case<T>(&self, name: &str, test: impl FnOnce(&Case<'_>) -> Result<T>) -> Result<T> {
        let root = TestDir::new(name)?;
        let evidence = self.evidence.join(name);
        fs::create_dir(&evidence)?;
        let data = root.path().join("data");
        fs::create_dir(&data)?;
        let case = Case {
            lab: self,
            controls: Controls::new(root.path().join("controls"))?,
            data,
            evidence,
            history: History::default(),
        };
        let result = test(&case);
        case.save()?;
        if let Err(err) = &result {
            case.note(format_args!("FAIL: {err}"))?;
        }
        result
    }
}

pub struct Case<'a> {
    pub lab: &'a Lab<'a>,
    pub controls: Controls,
    pub data: PathBuf,
    pub evidence: PathBuf,
    pub history: History,
}

impl Case<'_> {
    pub fn note(&self, args: Arguments<'_>) -> Result<()> {
        writeln!(
            OpenOptions::new()
                .create(true)
                .append(true)
                .open(self.evidence.join("observations.txt"))?,
            "{} {args}",
            self.history.now_ns()
        )?;
        Ok(())
    }

    pub fn argv<'a>(&'a self, args: &[&'a str]) -> Vec<&'a str> {
        let mut all = Vec::new();
        if self.lab.experiment && !args.contains(&"--experiment") {
            all.extend(["--experiment", self.lab.mode]);
        }
        all.extend(args);
        all
    }

    pub fn start(&self, args: &[&str]) -> Result<Server> {
        self.start_with(&self.data, &self.controls, args)
    }

    pub fn start_with(&self, data: &Path, controls: &Controls, args: &[&str]) -> Result<Server> {
        let args = self.argv(args);
        self.note(format_args!("spawn data={} args={args:?}", data.display()))?;
        let server = Server::start(self.lab.binary, data, Some(controls.path()), &args)?;
        self.note(format_args!(
            "ready pid={} address={}",
            server.pid(),
            server.address()
        ))?;
        Ok(server)
    }

    pub fn refuse(&self, args: &[&str]) -> Result<()> {
        let args = self.argv(args);
        Server::expect_refusal(
            self.lab.binary,
            &self.data,
            Some(self.controls.path()),
            &args,
        )?;
        self.note(format_args!("startup refused args={args:?}"))
    }

    pub fn pause(&self, point: &str) -> Result<()> {
        self.controls.clear(point, "hit")?;
        self.controls.arm(point, "pause", b"")?;
        self.note(format_args!("arm {point}.pause"))
    }

    pub fn hit(&self, point: &str) -> Result<()> {
        self.controls.wait_hit(point)?;
        self.note(format_args!("reached {point}"))
    }

    pub fn release(&self, point: &str) -> Result<()> {
        self.controls.clear(point, "pause")?;
        self.note(format_args!("released {point}"))
    }

    pub fn send(&self, client: &mut Client, id: u64, command: Command) -> Result<Call> {
        let frame = command.encode();
        let call = self.history.begin(1, id, command);
        client.send(&frame)?;
        Ok(call)
    }

    pub fn receive(&self, client: &mut Client, call: Call) -> Result<Reply> {
        let reply = client.read_reply();
        self.history.finish(call, reply.as_ref().ok())?;
        Ok(reply?)
    }

    pub fn set(&self, client: &mut Client, id: u64, key: &[u8], value: &[u8]) -> Result<Reply> {
        Ok(self.history.request(client, 1, id, set(key, value))?)
    }

    pub fn get(&self, client: &mut Client, id: u64, key: &[u8]) -> Result<Reply> {
        Ok(self.history.request(client, 1, id, get(key))?)
    }

    pub fn check(
        &self,
        tenant: u64,
        key: &[u8],
        initial: Option<&[u8]>,
        recovered: Option<&[u8]>,
    ) -> Result<()> {
        let result =
            self.history
                .check_key(tenant, key, initial, Some(recovered), self.history.now_ns())?;
        equal("history and recovery", result, true)?;
        self.note(format_args!(
            "history/restart tenant={tenant} key={} value={}",
            bytes(key),
            recovered.map_or("missing".into(), bytes)
        ))
    }

    fn save(&self) -> Result<()> {
        let mut file = File::create(self.evidence.join("history.tsv"))?;
        writeln!(
            file,
            "tenant\tconnection\tinvoked_ns\tcompleted_ns\tcommand\tkey\tvalue\toutcome"
        )?;
        for event in self.history.events()? {
            let (kind, key, value) = match &event.command {
                Command::Get(key) => ("GET", key, "-".into()),
                Command::Set(key, value) => ("SET", key, bytes(value)),
            };
            let outcome = match &event.outcome {
                Outcome::Read(Some(value)) => bytes(value),
                Outcome::Read(None) => "missing".into(),
                other => format!("{other:?}"),
            };
            writeln!(
                file,
                "{}\t{}\t{}\t{}\t{kind}\t{}\t{value}\t{outcome}",
                event.tenant,
                event.connection,
                event.invoked_ns,
                event.completed_ns,
                bytes(key)
            )?;
        }
        let event_log = self.controls.path().join("events.log");
        if event_log.exists() {
            fs::copy(event_log, self.evidence.join("events.log"))?;
        }
        Ok(())
    }
}

pub fn bytes(value: &[u8]) -> String {
    if value.len() <= 48 {
        return format!("{value:02x?}");
    }
    let hash = value.iter().fold(0xcbf2_9ce4_8422_2325_u64, |h, b| {
        (h ^ u64::from(*b)).wrapping_mul(0x100_0000_01b3)
    });
    format!("{}B/FNV1a={hash:016x}", value.len())
}

pub fn set(key: &[u8], value: &[u8]) -> Command {
    Command::Set(key.to_vec(), value.to_vec())
}
pub fn get(key: &[u8]) -> Command {
    Command::Get(key.to_vec())
}
pub fn value(bytes: &[u8]) -> Reply {
    Reply::Bulk(Some(bytes.to_vec()))
}

pub fn equal<T: PartialEq + Debug>(context: &str, actual: T, expected: T) -> Result<()> {
    if actual != expected {
        return Err(format!("{context}: expected {expected:?}, got {actual:?}").into());
    }
    Ok(())
}

pub fn code(reply: &Reply) -> Option<&str> {
    if let Reply::Error(text) = reply {
        text.split_ascii_whitespace().nth(1)
    } else {
        None
    }
}

pub fn silent(client: &mut Client) -> Result<()> {
    let result = client.peek(Duration::from_millis(125));
    if matches!(result, Err(ref e) if matches!(e.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut))
    {
        return Ok(());
    }
    Err(format!("expected open socket without wire output, got {result:?}").into())
}
