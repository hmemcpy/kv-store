use std::fs;
use std::io::{self, Write};
use std::path::Path;
use std::process::Command;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::thread;
use std::time::Duration;

pub const UNAVAILABLE: &str = "unavailable";

pub fn command(program: &str, args: &[&str]) -> String {
    match Command::new(program).args(args).output() {
        Ok(result) if result.status.success() => String::from_utf8_lossy(&result.stdout)
            .trim_end()
            .to_owned(),
        _ => UNAVAILABLE.to_owned(),
    }
}

fn colon_field<'a>(text: &'a str, key: &str) -> Option<&'a str> {
    text.lines().find_map(|line| {
        let (field, value) = line.split_once(':')?;
        (field.trim_end() == key).then(|| value.trim())
    })
}

pub fn environment(path: &Path) -> String {
    let cpu = fs::read_to_string("/proc/cpuinfo").ok();
    let memory = fs::read_to_string("/proc/meminfo").ok();
    let cgroup_cpu = fs::read_to_string("/sys/fs/cgroup/cpu.max").ok();
    let cgroup_memory = fs::read_to_string("/sys/fs/cgroup/memory.max").ok();
    format!(
        "rust runtime toolchain:\n{}\nOS: {}\narchitecture: {}\nvisible CPUs: {}\nCPU: {}\nmemory: {}\ncgroup cpu.max: {}\ncgroup memory.max: {}\nfilesystem and storage source:\n{}\nblock devices (underlying device may not be visible):\n{}\n",
        command("rustc", &["-Vv"]),
        command("uname", &["-srv"]),
        std::env::consts::ARCH,
        display_optional(thread::available_parallelism().ok()),
        cpu.as_deref()
            .and_then(|text| colon_field(text, "model name"))
            .unwrap_or(UNAVAILABLE),
        memory
            .as_deref()
            .and_then(|text| colon_field(text, "MemTotal"))
            .unwrap_or(UNAVAILABLE),
        cgroup_cpu.as_deref().map(str::trim).unwrap_or(UNAVAILABLE),
        cgroup_memory
            .as_deref()
            .map(str::trim)
            .unwrap_or(UNAVAILABLE),
        command("df", &["-PT", &path.to_string_lossy()]),
        command("lsblk", &["-o", "NAME,TYPE,ROTA,MODEL,SIZE"]),
    )
}

pub fn display_optional<T: std::fmt::Display>(value: Option<T>) -> String {
    value.map_or_else(|| UNAVAILABLE.to_owned(), |v| v.to_string())
}

#[derive(Default)]
pub struct Distribution {
    pub samples: Vec<u64>,
}

impl Distribution {
    pub fn push(&mut self, duration: Duration) {
        self.samples
            .push(u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX));
    }

    pub fn write(&mut self, out: &mut impl Write, name: &str) -> io::Result<()> {
        self.samples.sort_unstable();
        write!(out, "\t{name}_n={}", self.samples.len())?;
        for p in [50, 95, 99, 100] {
            let i = (self.samples.len() * p).div_ceil(100).saturating_sub(1);
            writeln_or_field(out, name, p, self.samples.get(i).copied())?;
        }
        Ok(())
    }
}

fn writeln_or_field(
    out: &mut impl Write,
    name: &str,
    p: usize,
    value: Option<u64>,
) -> io::Result<()> {
    write!(out, "\t{name}_p{p}_ns={}", display_optional(value))
}

struct Process {
    stat: String,
    status: String,
}

impl Process {
    fn new(pid: u32) -> Self {
        Self {
            stat: format!("/proc/{pid}/stat"),
            status: format!("/proc/{pid}/status"),
        }
    }

    fn cpu_ticks(&self) -> Option<u64> {
        let text = fs::read_to_string(&self.stat).ok()?;
        // comm is enclosed in parentheses and can itself contain spaces or parentheses.
        let mut fields = text.rsplit_once(')')?.1.split_ascii_whitespace();
        let user: u64 = fields.nth(11)?.parse().ok()?; // field 14; post-comm starts at field 3
        let system: u64 = fields.next()?.parse().ok()?;
        user.checked_add(system)
    }

    fn sample(&self, result: &mut ProcessStats) {
        let Ok(text) = fs::read_to_string(&self.status) else {
            return;
        };
        let field = |key| {
            colon_field(&text, key)?
                .split_ascii_whitespace()
                .next()?
                .parse::<u64>()
                .ok()
        };
        update_max(&mut result.rss_kib, field("VmRSS"));
        update_max(&mut result.process_hwm_kib, field("VmHWM"));
        update_max(&mut result.threads, field("Threads"));
        result.samples += 1;
    }
}

fn update_max(maximum: &mut Option<u64>, sample: Option<u64>) {
    *maximum = (*maximum).max(sample);
}

#[derive(Default)]
pub struct ProcessStats {
    pub cpu_ticks: Option<u64>,
    pub rss_kib: Option<u64>,
    pub process_hwm_kib: Option<u64>,
    pub threads: Option<u64>,
    pub samples: u64,
}

pub struct Resources {
    pub server: ProcessStats,
    pub generator: ProcessStats,
}

pub fn measure<T>(pid: u32, run: impl FnOnce() -> io::Result<T>) -> io::Result<(T, Resources)> {
    let server = Process::new(pid);
    let generator = Process::new(std::process::id());
    thread::scope(|scope| {
        let start = (server.cpu_ticks(), generator.cpu_ticks());
        let (sample_server, sample_generator) = (&server, &generator);
        let (done, receiver) = mpsc::channel::<()>();
        let sampler = thread::Builder::new()
            .name("bench-sampler".into())
            .spawn_scoped(scope, move || {
                let mut result = Resources {
                    server: ProcessStats::default(),
                    generator: ProcessStats::default(),
                };
                loop {
                    sample_server.sample(&mut result.server);
                    sample_generator.sample(&mut result.generator);
                    if receiver.recv_timeout(Duration::from_millis(25))
                        != Err(RecvTimeoutError::Timeout)
                    {
                        break;
                    }
                }
                // Capture an end sample as well, even for trials shorter than one interval.
                sample_server.sample(&mut result.server);
                sample_generator.sample(&mut result.generator);
                result
            })?;
        let result = run();
        let end = (server.cpu_ticks(), generator.cpu_ticks());
        drop(done);
        let mut sampled = sampler
            .join()
            .map_err(|_| io::Error::other("resource sampler panicked"))?;
        let delta = |first: Option<u64>, last: Option<u64>| last?.checked_sub(first?);
        sampled.server.cpu_ticks = delta(start.0, end.0);
        sampled.generator.cpu_ticks = delta(start.1, end.1);
        Ok((result?, sampled))
    })
}

impl ProcessStats {
    pub fn write(&self, out: &mut impl Write, prefix: &str) -> io::Result<()> {
        for (name, value) in [
            ("cpu_ticks", self.cpu_ticks),
            ("sampled_peak_rss_kib", self.rss_kib),
            ("process_hwm_kib", self.process_hwm_kib),
            ("sampled_peak_threads", self.threads),
            ("resource_samples", Some(self.samples)),
        ] {
            write!(out, "\t{prefix}_{name}={}", display_optional(value))?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nearest_rank_includes_tail_and_labels_empty_sets() -> io::Result<()> {
        let mut distribution = Distribution {
            samples: (1..=101).rev().collect(),
        };
        let mut out = Vec::new();
        distribution.write(&mut out, "range")?;
        Distribution::default().write(&mut out, "empty")?;
        let out = String::from_utf8_lossy(&out);
        assert!(
            out.contains("range_p50_ns=51\trange_p95_ns=96\trange_p99_ns=100\trange_p100_ns=101")
        );
        assert!(out.contains("empty_n=0\tempty_p50_ns=unavailable"));
        Ok(())
    }
}
