use crate::{Client, Result};
use std::collections::BTreeMap;
use std::fs;
use std::io::{self, BufRead, BufReader, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const PROCESS_TIMEOUT: Duration = Duration::from_secs(10);

pub struct TestDir(PathBuf);

impl TestDir {
    pub fn new(label: &str) -> Result<Self> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let safe_label: String = label
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || *c == '-')
            .collect();
        let path = std::env::temp_dir().join(format!(
            "kv-{safe_label}-{}-{now}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path)?;
        Ok(Self(path))
    }

    pub fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[derive(Clone)]
pub struct Controls(PathBuf);

#[derive(Debug, PartialEq, Eq)]
pub struct ControlEvent {
    pub sequence: u64,
    pub name: String,
    pub connection: u64,
    pub request: u64,
    pub amount: u64,
}

impl Controls {
    pub fn new(path: PathBuf) -> io::Result<Self> {
        fs::create_dir_all(&path)?;
        Ok(Self(path))
    }

    pub fn path(&self) -> &Path {
        &self.0
    }

    pub fn arm(&self, point: &str, action: &str, contents: &[u8]) -> io::Result<()> {
        fs::write(self.path().join(format!("{point}.{action}")), contents)
    }

    pub fn clear(&self, point: &str, action: &str) -> io::Result<()> {
        match fs::remove_file(self.path().join(format!("{point}.{action}"))) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            result => result,
        }
    }

    pub fn wait_hit(&self, point: &str) -> Result<()> {
        let hit = self.path().join(format!("{point}.hit"));
        wait_until(PROCESS_TIMEOUT, || hit.try_exists())
            .map_err(|e| format!("waiting for {point}.hit: {e}").into())
    }

    /// Only parse complete lines so a concurrent append is never mistaken for an event.
    pub fn events(&self) -> io::Result<Vec<ControlEvent>> {
        let log = match fs::read_to_string(self.path().join("events.log")) {
            Ok(log) => log,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(e),
        };
        let mut previous = 0;
        log.split_inclusive('\n')
            .filter_map(|line| line.strip_suffix('\n'))
            .map(|line| {
                let fields: Vec<_> = line.split_ascii_whitespace().collect();
                let invalid = || {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("bad control event: {line:?}"),
                    )
                };
                let [sequence, name, connection, request, amount] = fields.as_slice() else {
                    return Err(invalid());
                };
                let number = |field: &str| field.parse::<u64>().map_err(|_| invalid());
                let sequence = number(sequence)?;
                if sequence <= previous {
                    return Err(invalid());
                }
                previous = sequence;
                Ok(ControlEvent {
                    sequence,
                    name: (*name).into(),
                    connection: number(connection)?,
                    request: number(request)?,
                    amount: number(amount)?,
                })
            })
            .collect()
    }

    pub fn wait_event(
        &self,
        after: u64,
        name: &str,
        matches: impl Fn(&ControlEvent) -> bool,
    ) -> Result<ControlEvent> {
        let mut event = None;
        wait_until(PROCESS_TIMEOUT, || {
            event = self
                .events()?
                .into_iter()
                .find(|event| event.sequence > after && event.name == name && matches(event));
            Ok(event.is_some())
        })
        .map_err(|e| format!("waiting for {name} after event {after}: {e}"))?;
        event.ok_or_else(|| "missing matching control event".into())
    }
}

pub struct Server {
    child: Child,
    address: Option<SocketAddr>,
    tenants: BTreeMap<u64, SocketAddr>,
}

impl Server {
    fn spawn(
        binary: &Path,
        data: &Path,
        control: Option<&Path>,
        args: &[&str],
    ) -> Result<(Self, Receiver<io::Result<Vec<String>>>)> {
        let mut command = Command::new(binary);
        command.arg("--data-dir").arg(data);
        if !args.contains(&"--bind") {
            command.args(["--bind", "127.0.0.1:0"]);
        }
        if !args.contains(&"--tenant") {
            command.args(["--tenant", "1"]);
        }
        if let Some(path) = control {
            command.arg("--control-dir").arg(path);
        }
        command
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit());
        let mut server = Self {
            child: command.spawn()?,
            address: None,
            tenants: BTreeMap::new(),
        };
        let expected_lines = 1 + listener_ids(args)?.len();
        let stdout = server.child.stdout.take().ok_or("server stdout missing")?;
        let (tx, rx) = mpsc::sync_channel(1);
        thread::Builder::new()
            .name("kv-validate-stdout".into())
            .spawn(move || {
                let mut reader = BufReader::new(stdout);
                let result = (0..expected_lines)
                    .map_while(|_| {
                        let mut line = String::new();
                        match reader.read_line(&mut line) {
                            Ok(0) => None,
                            Ok(_) => Some(Ok(line)),
                            Err(e) => Some(Err(e)),
                        }
                    })
                    .collect();
                let _ = tx.send(result);
                let _ = io::copy(&mut reader, &mut io::sink());
            })?;
        Ok((server, rx))
    }

    pub fn start(
        binary: &Path,
        data: &Path,
        control: Option<&Path>,
        args: &[&str],
    ) -> Result<Self> {
        Self::start_with_timeout(binary, data, control, args, PROCESS_TIMEOUT)
    }

    /// Override the readiness deadline for callers replaying large logs.
    /// This does not change connection, control, or shutdown deadlines.
    pub fn start_with_timeout(
        binary: &Path,
        data: &Path,
        control: Option<&Path>,
        args: &[&str],
        timeout: Duration,
    ) -> Result<Self> {
        let (mut server, stdout) = Self::spawn(binary, data, control, args)?;
        let lines = stdout.recv_timeout(timeout)??;
        let mut lines = lines.iter();
        let line = lines.next().ok_or("server exited before LISTENING")?;
        let address: SocketAddr = line
            .trim_end()
            .strip_prefix("LISTENING ")
            .ok_or_else(|| format!("expected LISTENING, received {line:?}"))?
            .parse()?;
        if !address.ip().is_loopback() || address.port() == 0 {
            return Err(format!("expected a bound loopback address, got {address}").into());
        }
        server.address = Some(address);
        for id in listener_ids(args)? {
            let line = lines.next().ok_or("server omitted TENANT listener")?;
            let extra: SocketAddr = line
                .trim_end()
                .strip_prefix(&format!("TENANT {id} "))
                .ok_or_else(|| format!("expected TENANT {id}, got {line:?}"))?
                .parse()?;
            if !extra.ip().is_loopback()
                || extra.port() == 0
                || extra == address
                || server.tenants.values().any(|&existing| existing == extra)
                || server.tenants.insert(id, extra).is_some()
            {
                return Err(
                    format!("invalid or duplicate listener for tenant {id}: {extra}").into(),
                );
            }
        }
        Ok(server)
    }

    pub fn expect_refusal(
        binary: &Path,
        data: &Path,
        control: Option<&Path>,
        args: &[&str],
    ) -> Result<()> {
        let (mut server, stdout) = Self::spawn(binary, data, control, args)?;
        let lines = stdout.recv_timeout(PROCESS_TIMEOUT)??;
        if !lines.is_empty() {
            return Err(format!("expected refusal without readiness, got {lines:?}").into());
        }
        let status = server.wait_exit()?;
        if status.code().is_none_or(|code| code == 0) {
            return Err(format!("expected normal nonzero refusal, got {status}").into());
        }
        Ok(())
    }

    pub fn address(&self) -> SocketAddr {
        // Public constructors only return a ready server.
        self.address
            .unwrap_or_else(|| unreachable!("unstarted subprocess escaped"))
    }

    pub fn pid(&self) -> u32 {
        self.child.id()
    }

    /// A trusted extra fixture listener requested with `--tenant-listeners`.
    pub fn tenant_address(&self, tenant: u64) -> Option<SocketAddr> {
        self.tenants.get(&tenant).copied()
    }

    pub fn connect(&self) -> io::Result<Client> {
        Client::connect(self.address(), Duration::from_secs(3))
    }

    pub fn close_stdin(&mut self) {
        self.child.stdin.take();
    }

    pub fn request_shutdown(&mut self) -> Result<()> {
        self.child
            .stdin
            .as_mut()
            .ok_or("server stdin missing")?
            .write_all(b"shutdown\n")?;
        self.close_stdin();
        Ok(())
    }

    pub fn shutdown(mut self) -> Result<()> {
        self.request_shutdown()?;
        let status = self.wait_exit()?;
        if !status.success() {
            return Err(format!("shutdown exited with {status}").into());
        }
        Ok(())
    }

    pub fn kill(&mut self) -> Result<ExitStatus> {
        self.child.kill()?;
        self.wait_exit()
    }

    pub fn wait_exit(&mut self) -> Result<ExitStatus> {
        let mut status = None;
        wait_until(PROCESS_TIMEOUT, || {
            status = self.child.try_wait()?;
            Ok(status.is_some())
        })?;
        status.ok_or_else(|| "missing process exit status".into())
    }
}

fn listener_ids(args: &[&str]) -> Result<Vec<u64>> {
    let Some(index) = args.iter().position(|&arg| arg == "--tenant-listeners") else {
        return Ok(Vec::new());
    };
    args.get(index + 1)
        .ok_or("missing tenant listener list")?
        .split(',')
        .map(|entry| {
            let (id, _) = entry
                .split_once('=')
                .ok_or("missing tenant listener address")?;
            Ok(id.parse()?)
        })
        .collect()
}

fn wait_until(timeout: Duration, mut ready: impl FnMut() -> io::Result<bool>) -> io::Result<()> {
    let start = Instant::now();
    loop {
        if ready()? {
            return Ok(());
        }
        if start.elapsed() >= timeout {
            return Err(io::ErrorKind::TimedOut.into());
        }
        thread::sleep(Duration::from_millis(5));
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if self.child.try_wait().is_ok_and(|status| status.is_none()) {
            let _ = self.child.kill();
            let _ = self.wait_exit();
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn waits_only_until_the_configured_readiness_deadline() -> Result<()> {
        let dir = TestDir::new("delayed-readiness")?;
        let binary = dir.path().join("delayed-server");
        fs::write(
            &binary,
            "#!/bin/sh\nsleep 0.2\necho 'LISTENING 127.0.0.1:1'\nread -r command\n",
        )?;
        fs::set_permissions(&binary, fs::Permissions::from_mode(0o700))?;

        let short =
            Server::start_with_timeout(&binary, dir.path(), None, &[], Duration::from_millis(20));
        assert!(matches!(short, Err(error) if matches!(
            error.downcast_ref::<mpsc::RecvTimeoutError>(),
            Some(mpsc::RecvTimeoutError::Timeout)
        )));

        let ready =
            Server::start_with_timeout(&binary, dir.path(), None, &[], Duration::from_secs(3))?;
        assert_eq!(ready.address(), "127.0.0.1:1".parse()?);
        ready.shutdown()
    }
}
