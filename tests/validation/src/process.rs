use crate::{Client, Result};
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

pub struct Server {
    child: Child,
    address: Option<SocketAddr>,
}

impl Server {
    fn spawn(
        binary: &Path,
        data: &Path,
        args: &[&str],
        env: &[(&str, &str)],
    ) -> Result<(Self, Receiver<io::Result<String>>)> {
        let mut command = Command::new(binary);
        command.arg("--data-dir").arg(data);
        if !args.contains(&"--bind") {
            command.args(["--bind", "127.0.0.1:0"]);
        }
        if !args.contains(&"--tenant") {
            command.args(["--tenant", "1"]);
        }
        command
            .args(args)
            .envs(env.iter().copied())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let mut server = Self {
            child: command.spawn()?,
            address: None,
        };
        // Forward from the unrestricted harness: a file-size-limited server
        // must not inherit the harness's regular log file as its stderr.
        let mut stderr = server.child.stderr.take().ok_or("server stderr missing")?;
        thread::Builder::new()
            .name("kv-validate-stderr".into())
            .spawn(move || {
                let _ = io::copy(&mut stderr, &mut io::stderr());
            })?;
        let stdout = server.child.stdout.take().ok_or("server stdout missing")?;
        let (tx, rx) = mpsc::sync_channel(1);
        thread::Builder::new()
            .name("kv-validate-stdout".into())
            .spawn(move || {
                let mut reader = BufReader::new(stdout);
                let mut line = String::new();
                let result = reader.read_line(&mut line).map(|_| line);
                let _ = tx.send(result);
                let _ = io::copy(&mut reader, &mut io::sink());
            })?;
        Ok((server, rx))
    }

    pub fn start(binary: &Path, data: &Path, args: &[&str]) -> Result<Self> {
        Self::start_with_timeout(binary, data, args, PROCESS_TIMEOUT)
    }

    /// Override the readiness deadline for callers replaying large logs.
    pub fn start_with_timeout(
        binary: &Path,
        data: &Path,
        args: &[&str],
        timeout: Duration,
    ) -> Result<Self> {
        let (server, stdout) = Self::spawn(binary, data, args, &[])?;
        Self::ready(server, stdout, timeout)
    }

    /// Add environment variables for the server process, for scenarios that
    /// run it under a preload shim.
    pub fn start_with_env(
        binary: &Path,
        data: &Path,
        args: &[&str],
        env: &[(&str, &str)],
    ) -> Result<Self> {
        let (server, stdout) = Self::spawn(binary, data, args, env)?;
        Self::ready(server, stdout, PROCESS_TIMEOUT)
    }

    /// Wait for the readiness line and keep the address it announces.
    fn ready(
        mut server: Self,
        stdout: Receiver<io::Result<String>>,
        timeout: Duration,
    ) -> Result<Self> {
        let line = stdout.recv_timeout(timeout)??;
        let address: SocketAddr = line
            .trim_end()
            .strip_prefix("LISTENING ")
            .ok_or_else(|| format!("expected LISTENING, received {line:?}"))?
            .parse()?;
        if !address.ip().is_loopback() || address.port() == 0 {
            return Err(format!("expected a bound loopback address, got {address}").into());
        }
        server.address = Some(address);
        Ok(server)
    }

    pub fn expect_refusal(binary: &Path, data: &Path, args: &[&str]) -> Result<()> {
        let (mut server, stdout) = Self::spawn(binary, data, args, &[])?;
        let line = stdout.recv_timeout(PROCESS_TIMEOUT)??;
        if !line.is_empty() {
            return Err(format!("expected refusal without readiness, got {line:?}").into());
        }
        let status = server.wait_exit()?;
        if status.code().is_none_or(|code| code == 0) {
            return Err(format!("expected normal nonzero refusal, got {status}").into());
        }
        Ok(())
    }

    pub fn address(&self) -> SocketAddr {
        self.address
            .unwrap_or_else(|| unreachable!("unstarted subprocess escaped"))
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
        let start = Instant::now();
        loop {
            if let Some(status) = self.child.try_wait()? {
                return Ok(status);
            }
            if start.elapsed() >= PROCESS_TIMEOUT {
                return Err(io::Error::from(io::ErrorKind::TimedOut).into());
            }
            thread::sleep(Duration::from_millis(5));
        }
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
mod tests;
