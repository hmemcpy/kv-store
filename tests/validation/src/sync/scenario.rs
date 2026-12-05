#[cfg(target_os = "linux")]
use crate::{Fixture, bulk, error, set};
use crate::{Result, equal};
#[cfg(target_os = "linux")]
use kv_validation::{Reply, Server};
use std::{collections::HashMap, path::Path, str::FromStr};
#[cfg(target_os = "linux")]
use std::{
    fs,
    io::ErrorKind,
    path::PathBuf,
    process::Command,
    time::{Duration, Instant},
};

/// The shim's source travels inside the validator, so the check needs only a C compiler.
#[cfg(target_os = "linux")]
const SHIM: &str = include_str!("../../sync_shim.c");
/// Every sync is held this many milliseconds. A peer reads the store during the hold.
#[cfg(target_os = "linux")]
const HOLD_MILLIS: &str = "200";
/// A value that appears in no request, so the log can follow its first reply.
const HELD_VALUE: &[u8] = b"held-value-two";
/// The error the shim injects into one fdatasync.
const EIO: i32 = 5;

#[cfg(target_os = "linux")]
pub fn sync_order(binary: &Path) -> Result<()> {
    let f = Fixture::new(binary, "sync-order")?;
    let shim = Shim::compile(f._root.path())?;
    let length = |key: &[u8], value: &[u8]| {
        kv_validation::log_fixture::record(1, key, value).map(|record| record.len())
    };
    let first = length(b"sync-a", b"one")?;
    let second = length(b"sync-b", HELD_VALUE)?;
    let later = length(b"sync-e", b"five")?;
    let dir = fs::canonicalize(&f.data)?;

    // A fresh store. Readiness comes after two syncs. Each OK follows the sync
    // of its own record, and the second value is not readable before that sync.
    let server = shim.start(binary, &f.data, 0, None)?;
    let mut client = server.connect()?;
    equal(
        "SET on a fresh store",
        client.set(b"sync-a", b"one")?,
        Reply::Ok,
    )?;
    equal("GET after SET", client.get(b"sync-a")?, bulk(b"one"))?;
    let mut peer = server.connect()?;
    client.send(&set(b"sync-b", HELD_VALUE).encode()?)?;
    let start = Instant::now();
    loop {
        match peer.get(b"sync-b")? {
            Reply::Bulk(None) => {}
            reply => {
                equal(
                    "peer sees the second SET once published",
                    reply,
                    bulk(HELD_VALUE),
                )?;
                break;
            }
        }
        if start.elapsed() > Duration::from_secs(3) {
            return Err("the second SET never became visible".into());
        }
    }
    equal("OK after the held sync", client.read_reply()?, Reply::Ok)?;
    drop((peer, client));
    server.shutdown()?;
    shim.trace(0, &dir)?.check(&[first, second], true, false)?;

    // One fdatasync fails. The client learns the outcome is unknown, reads keep
    // working, later SETs are refused, and nothing is appended after the failure.
    let server = shim.start(binary, &f.data, 1, Some(1))?;
    let mut client = server.connect()?;
    error(
        "failed sync",
        client.set(b"sync-c", b"three")?,
        "OUTCOME_UNKNOWN",
    )?;
    equal(
        "earlier value after a failed sync",
        client.get(b"sync-a")?,
        bulk(b"one"),
    )?;
    equal(
        "failed SET is not visible",
        client.get(b"sync-c")?,
        Reply::Bulk(None),
    )?;
    error(
        "writes disabled after a failed sync",
        client.set(b"sync-d", b"four")?,
        "WRITES_UNAVAILABLE",
    )?;
    equal(
        "reads continue after a failed sync",
        client.get(b"sync-b")?,
        bulk(HELD_VALUE),
    )?;
    drop(client);
    server.shutdown()?;
    shim.trace(1, &dir)?.check(&[], false, true)?;

    // After a restart, writes work again.
    let server = shim.start(binary, &f.data, 2, None)?;
    let mut client = server.connect()?;
    equal(
        "first value after restart",
        client.get(b"sync-a")?,
        bulk(b"one"),
    )?;
    equal(
        "second value after restart",
        client.get(b"sync-b")?,
        bulk(HELD_VALUE),
    )?;
    equal(
        "SET after restart",
        client.set(b"sync-e", b"five")?,
        Reply::Ok,
    )?;
    equal(
        "value written after restart",
        client.get(b"sync-e")?,
        bulk(b"five"),
    )?;
    equal(
        "refused SET stayed absent",
        client.get(b"sync-d")?,
        Reply::Bulk(None),
    )?;
    // The failed SET may or may not have reached the log.
    match client.get(b"sync-c")? {
        Reply::Bulk(None) => {}
        reply => equal("failed SET after restart", reply, bulk(b"three"))?,
    }
    drop(client);
    server.shutdown()?;
    shim.trace(2, &dir)?.check(&[later], false, false)?;
    Ok(())
}

/// The preload shim, compiled into the scenario's own directory.
#[cfg(target_os = "linux")]
struct Shim {
    library: PathBuf,
    directory: PathBuf,
}

#[cfg(target_os = "linux")]
impl Shim {
    /// Every problem is an error. The check must not pass or skip when the
    /// server's calls cannot be observed.
    fn compile(directory: &Path) -> Result<Self> {
        let source = directory.join("sync_shim.c");
        let library = directory.join("sync_shim.so");
        fs::write(&source, SHIM)?;
        let mut outcome = Err("no C compiler named cc or gcc was found".to_string());
        for compiler in ["cc", "gcc"] {
            match Command::new(compiler)
                .args(["-O2", "-shared", "-fPIC", "-o"])
                .arg(&library)
                .arg(&source)
                .output()
            {
                Ok(built) if built.status.success() => {
                    outcome = Ok(());
                    break;
                }
                Ok(built) => {
                    outcome = Err(format!(
                        "{compiler} could not build the shim: {}",
                        String::from_utf8_lossy(&built.stderr).trim(),
                    ));
                    break;
                }
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => {
                    outcome = Err(format!("{compiler} could not start: {e}"));
                    break;
                }
            }
        }
        outcome.map_err(|detail| format!("sync-order cannot observe the server: {detail}"))?;
        Ok(Self {
            library,
            directory: directory.to_path_buf(),
        })
    }

    /// Starts a server with the shim loaded. `fail_call` is the number of the
    /// fdatasync call, counted from 1, that fails.
    fn start(
        &self,
        binary: &Path,
        data: &Path,
        run: usize,
        fail_call: Option<u8>,
    ) -> Result<Server> {
        let text = |path: &Path| {
            path.to_str()
                .map(str::to_owned)
                .ok_or_else(|| "shim path is not UTF-8".to_string())
        };
        let mut env = vec![
            ("LD_PRELOAD", text(&self.library)?),
            ("SHIM_LOG", text(&self.log(run))?),
            ("SHIM_SYNC_HOLD_MS", HOLD_MILLIS.to_owned()),
        ];
        if let Some(call) = fail_call {
            env.push(("SHIM_FAIL_FDATASYNC", call.to_string()));
        }
        let env: Vec<(&str, &str)> = env
            .iter()
            .map(|(name, value)| (*name, value.as_str()))
            .collect();
        Server::start_with_env(binary, data, &[], &env)
    }

    /// The calls the shim logged for one run.
    fn trace(&self, run: usize, dir: &Path) -> Result<Trace> {
        let text = fs::read_to_string(self.log(run)).map_err(|e| {
            format!("the shim logged nothing ({e}): it is not intercepting this server")
        })?;
        Trace::parse(&text, dir)
    }

    fn log(&self, run: usize) -> PathBuf {
        self.directory.join(format!("sync-{run}.log"))
    }
}

/// The calls of one server run, in the order the shim wrote them down.
struct Trace {
    calls: Vec<Call>,
    log: String,
    directory: String,
}

struct Call {
    kind: Kind,
    fd: i32,
    /// What the call returned: bytes for a write or a send, 0 or -1 for a sync.
    result: i64,
    errno: i32,
    /// The bytes the call was asked to write. The checker uses `result`.
    _requested: usize,
    /// The first bytes written or sent.
    data: Vec<u8>,
    /// Where the descriptor pointed at the time of the call.
    path: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Write,
    Writev,
    Send,
    Sendmsg,
    FdatasyncBegin,
    FdatasyncEnd,
    FsyncBegin,
    FsyncEnd,
}

impl Kind {
    fn is_sync(self) -> bool {
        matches!(
            self,
            Kind::FdatasyncBegin | Kind::FdatasyncEnd | Kind::FsyncBegin | Kind::FsyncEnd
        )
    }

    fn is_output(self) -> bool {
        matches!(
            self,
            Kind::Write | Kind::Writev | Kind::Send | Kind::Sendmsg
        )
    }
}

impl Trace {
    fn parse(text: &str, dir: &Path) -> Result<Self> {
        let calls = text
            .lines()
            .map(|line| -> Result<Call> {
                line.split_once(" path=")
                    .and_then(|(head, path)| parse_call(head, path))
                    .ok_or_else(|| format!("unreadable shim line: {line:?}").into())
            })
            .collect::<Result<Vec<Call>>>()?;
        Ok(Self {
            calls,
            log: dir.join("append.aof").to_string_lossy().into_owned(),
            directory: dir.to_string_lossy().into_owned(),
        })
    }

    fn is_log(&self, call: &Call) -> bool {
        call.path == self.log
    }

    fn is_dir(&self, call: &Call) -> bool {
        call.path == self.directory
    }

    fn syncs_stay_on_the_log_and_its_directory(&self) -> Result<()> {
        for call in &self.calls {
            if call.kind.is_sync() && !self.is_log(call) && !self.is_dir(call) {
                return Err(format!("the server synced {} (fd {})", call.path, call.fd).into());
            }
        }
        Ok(())
    }

    /// The log file was synced, then the data directory, before the server
    /// printed LISTENING. Returns the position of that line.
    fn synced_before_ready(&self) -> Result<usize> {
        let ready = self
            .calls
            .iter()
            .position(|call| {
                call.kind == Kind::Write && call.fd == 1 && call.data.starts_with(b"LISTENING")
            })
            .ok_or("the shim logged no LISTENING line: it is not intercepting this server")?;
        let before = &self.calls[..ready];
        let synced = |is: fn(&Trace, &Call) -> bool| {
            before
                .iter()
                .rposition(|call| call.kind == Kind::FsyncEnd && call.result == 0 && is(self, call))
        };
        let file = synced(Trace::is_log)
            .ok_or("the log file was not synced before the server announced readiness")?;
        let directory = synced(Trace::is_dir)
            .ok_or("the data directory was not synced before the server announced readiness")?;
        if file > directory {
            return Err("the directory was synced before the log file at startup".into());
        }
        Ok(ready)
    }

    /// Checks one run.
    ///
    /// `records` are the encoded lengths of the SETs answered OK, in order.
    /// `held` says the run publishes `HELD_VALUE` for the first time: no reply
    /// may carry it before every record is synced. `failing` says the run's
    /// first fdatasync fails.
    fn check(&self, records: &[usize], held: bool, failing: bool) -> Result<()> {
        self.syncs_stay_on_the_log_and_its_directory()?;
        let ready = self.synced_before_ready()?;

        let mut written = 0; // Bytes that writes to the log returned.
        let mut synced = 0; // Bytes covered by the last sync that returned 0.
        let mut oks = 0;
        let mut needed = 0; // Bytes of the records answered so far.
        let mut failure = None;
        let mut unknown = None;
        let mut unavailable = false;
        let mut first_value = None;
        let mut socket_windows = HashMap::<i32, Vec<u8>>::new();
        for (position, call) in self.calls.iter().enumerate().skip(ready) {
            let on_log = self.is_log(call);
            match call.kind {
                Kind::Write | Kind::Writev if on_log => {
                    if failure.is_some() {
                        return Err("the server appended to the log after a sync failed".into());
                    }
                    written += usize::try_from(call.result).unwrap_or(0);
                }
                Kind::FdatasyncBegin if failure.is_some() => {
                    return Err("the server started another fdatasync after one failed".into());
                }
                Kind::FdatasyncEnd if on_log && call.result == 0 => synced = written,
                Kind::FdatasyncEnd if on_log => failure = failure.or(Some(position)),
                Kind::FsyncEnd if on_log && call.result == 0 => synced = written,
                _ => {}
            }
            if !on_log && call.fd > 2 && call.kind.is_output() && call.result > 0 {
                let reply = call.data.as_slice();
                if reply.starts_with(b"+OK\r\n") {
                    oks += 1;
                    needed += records
                        .get(oks - 1)
                        .ok_or("a +OK reply went out for a SET that was not answered OK")?;
                    if synced < needed {
                        return Err(format!(
                            "+OK number {oks} went out with {synced} of {needed} record bytes synced"
                        )
                        .into());
                    }
                }
                if reply.starts_with(b"-ERR OUTCOME_UNKNOWN") {
                    unknown = unknown.or(Some(position));
                }
                unavailable |= reply.starts_with(b"-ERR WRITES_UNAVAILABLE");
                if first_value.is_none() && !reply.is_empty() {
                    let window = socket_windows.entry(call.fd).or_default();
                    window.extend_from_slice(reply);
                    if window
                        .windows(HELD_VALUE.len())
                        .any(|slice| slice == HELD_VALUE)
                    {
                        first_value = Some((position, synced));
                    } else if window.len() > HELD_VALUE.len() * 2 {
                        let keep = window.len() - HELD_VALUE.len();
                        window.drain(..keep);
                    }
                }
            }
        }

        if !failing && oks != records.len() {
            return Err(format!(
                "the shim logged {oks} +OK replies for {} answered SETs: it is not intercepting every call",
                records.len()
            )
            .into());
        }
        if held {
            let (_, value_synced) = first_value.ok_or(
                "the shim logged no reply carrying the held value: it is not intercepting every socket write",
            )?;
            if value_synced < records.iter().sum::<usize>() {
                return Err("a value went out before its record was synced".into());
            }
        }
        if !failing {
            return match failure {
                Some(_) => Err("a sync failed although none was injected".into()),
                None => Ok(()),
            };
        }
        let failure =
            failure.ok_or("the shim logged no failed fdatasync: the failure was not injected")?;
        equal("injected error", self.calls[failure].errno, EIO)?;
        if unknown.is_some_and(|reply| reply < failure) {
            return Err("the client was told the outcome is unknown before the sync failed".into());
        }
        match unknown {
            Some(_) if unavailable => Ok(()),
            Some(_) => Err("the shim logged no WRITES_UNAVAILABLE reply".into()),
            None => Err("the shim logged no OUTCOME_UNKNOWN reply".into()),
        }
    }
}

/// The number in a field such as `fd=7`.
fn number<T: FromStr>(field: Option<&str>, name: &str) -> Option<T> {
    field?.strip_prefix(name)?.parse().ok()
}

fn parse_call(head: &str, path: &str) -> Option<Call> {
    let mut fields = head.split(' ');
    let _stamp = fields.next()?;
    let kind = match fields.next()? {
        "WRITE" => Kind::Write,
        "WRITEV" => Kind::Writev,
        "SEND" => Kind::Send,
        "SENDMSG" => Kind::Sendmsg,
        "FDATASYNC_BEGIN" => Kind::FdatasyncBegin,
        "FDATASYNC_END" => Kind::FdatasyncEnd,
        "FSYNC_BEGIN" => Kind::FsyncBegin,
        "FSYNC_END" => Kind::FsyncEnd,
        _ => return None,
    };
    Some(Call {
        kind,
        fd: number(fields.next(), "fd=")?,
        result: number(fields.next(), "ret=")?,
        errno: number(fields.next(), "errno=")?,
        _requested: number(fields.next(), "len=")?,
        data: fields
            .next()
            .and_then(|field| field.strip_prefix("data="))
            .and_then(hex)
            .unwrap_or_default(),
        path: path.to_owned(),
    })
}

/// Decodes the hexadecimal payload of a shim line.
fn hex(text: &str) -> Option<Vec<u8>> {
    let (pairs, remainder) = text.as_bytes().as_chunks::<2>();
    if !remainder.is_empty() {
        return None;
    }
    pairs
        .iter()
        .map(|&[hi, lo]| Some(digit(hi)? * 16 + digit(lo)?))
        .collect()
}

fn digit(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests;
