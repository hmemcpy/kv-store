use crate::{
    MAX_KEY, MAX_VALUE, Rejection, TenantId,
    format::{RECORD_OVERHEAD, SEGMENT_HEADER},
};
use std::{
    io,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

#[derive(Clone)]
pub struct Config {
    pub(crate) data_dir: PathBuf,
    pub(crate) bind: SocketAddr,
    pub(crate) tenant: TenantId,
    pub(crate) connections: usize,
    pub(crate) key: usize,
    pub(crate) value: usize,
    pub(crate) request: usize,
    pub(crate) header: usize,
    pub(crate) arguments: usize,
    pub(crate) queue: usize,
    pub(crate) inflight: u64,
    pub(crate) tenant_quota: usize,
    pub(crate) node_quota: usize,
    pub(crate) disk: u64,
    pub(crate) batch: usize,
    pub(crate) segment: u64,
    pub(crate) compaction_memory: usize,
    pub(crate) reclaim: u64,
    pub(crate) timeout: Duration,
    pub(crate) control: Option<PathBuf>,
    pub(crate) metrics: Option<PathBuf>,
}

fn bad_arg(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message.into())
}

impl Config {
    pub fn parse(args: impl IntoIterator<Item = std::ffi::OsString>) -> io::Result<Self> {
        let mut args = args.into_iter();
        let mut found = std::collections::HashMap::new();
        while let Some(arg) = args.next() {
            let name = arg
                .into_string()
                .map_err(|_| bad_arg("option is not UTF-8"))?;
            let value = args
                .next()
                .ok_or_else(|| bad_arg(format!("missing value for {name}")))?;
            if found.insert(name.clone(), value).is_some() {
                return Err(bad_arg(format!("duplicate option: {name}")));
            }
        }
        fn parse<T: std::str::FromStr>(
            args: &mut std::collections::HashMap<String, std::ffi::OsString>,
            name: &str,
            default: T,
        ) -> io::Result<T> {
            match args.remove(name) {
                Some(value) => value
                    .to_str()
                    .and_then(|s| s.parse().ok())
                    .ok_or_else(|| bad_arg(format!("bad value for {name}"))),
                None => Ok(default),
            }
        }
        macro_rules! opt {
            ($name:literal, $value:expr) => {
                parse(&mut found, $name, $value)?
            };
        }
        let data_dir = found
            .remove("--data-dir")
            .map(PathBuf::from)
            .ok_or_else(|| bad_arg("--data-dir is required"))?;
        let control = found.remove("--control-dir").map(PathBuf::from);
        let metrics = found.remove("--metrics-file").map(PathBuf::from);
        let config = Self {
            data_dir,
            control,
            metrics,
            bind: opt!("--bind", SocketAddr::from(([127, 0, 0, 1], 0))),
            tenant: TenantId(opt!("--tenant", 1)),
            connections: opt!("--max-connections", 128),
            key: opt!("--max-key-bytes", 1024),
            value: opt!("--max-value-bytes", 1 << 20),
            request: opt!("--max-request-bytes", (1 << 20) + 2048),
            header: opt!("--max-header-bytes", 64),
            arguments: opt!("--max-arguments", 8),
            queue: opt!("--queue-capacity", 128),
            inflight: opt!("--inflight-bytes", 64 << 20),
            tenant_quota: opt!("--tenant-quota-bytes", 512 << 20),
            node_quota: opt!("--node-quota-bytes", 512 << 20),
            disk: opt!("--disk-budget-bytes", 8 << 30),
            batch: opt!("--batch-bytes", 4 << 20),
            segment: opt!("--segment-bytes", 64 << 20),
            compaction_memory: opt!("--compaction-memory-bytes", 1 << 30),
            reclaim: opt!("--compaction-min-reclaim-bytes", 256 << 20),
            timeout: Duration::from_millis(opt!("--io-timeout-ms", 5000)),
        };
        if let Some(name) = found.keys().next() {
            return Err(bad_arg(format!("unknown option: {name}")));
        }
        if !config.bind.ip().is_loopback() {
            return Err(bad_arg("--bind must use a loopback IP"));
        }
        if !cfg!(feature = "fault-injection") && config.control.is_some() {
            return Err(bad_arg("--control-dir requires fault-injection"));
        }
        if config.key > MAX_KEY || config.value > MAX_VALUE {
            return Err(bad_arg("admission limits exceed format limits"));
        }
        if config.connections == 0
            || config.queue == 0
            || config.request < 4
            || config.header < 4
            || config.arguments == 0
            || config.inflight == 0
            || config.timeout.is_zero()
            || Instant::now().checked_add(config.timeout).is_none()
        {
            return Err(bad_arg(
                "invalid connection, queue, request, in-flight, or time limit",
            ));
        }
        if config.segment < SEGMENT_HEADER as u64 || config.disk < SEGMENT_HEADER as u64 {
            return Err(bad_arg("segment and disk limits must fit a segment header"));
        }
        if config.batch
            < RECORD_OVERHEAD
                + (config.key + config.value)
                    .min(config.request.saturating_sub(25))
                    .min(usize::try_from(config.inflight.saturating_sub(3)).unwrap_or(usize::MAX))
        {
            return Err(bad_arg(
                "--batch-bytes must fit one maximum legal SET record",
            ));
        }
        Ok(config)
    }

    pub fn bind_addr(&self) -> SocketAddr {
        self.bind
    }
    pub fn connection_limit(&self) -> usize {
        self.connections
    }
    pub fn io_timeout(&self) -> Duration {
        self.timeout
    }
    pub fn wire_limits(&self) -> WireLimits {
        WireLimits {
            key: self.key,
            value: self.value,
            request: self.request,
            header: self.header,
            arguments: self.arguments,
        }
    }
}

#[derive(Clone, Copy)]
pub struct WireLimits {
    pub key: usize,
    pub value: usize,
    pub request: usize,
    pub header: usize,
    pub arguments: usize,
}

macro_rules! metrics {
    ($($name:ident),* $(,)?) => {
        #[derive(Default)]
        pub(crate) struct Metrics { $(pub(crate) $name: AtomicU64,)* }
        impl Metrics {
            pub(crate) fn write(&self, path: &Path) -> io::Result<()> {
                use std::io::Write;
                let mut file = std::fs::File::create(path)?;
                writeln!(file, "{{")?;
                $(writeln!(file, "  \"{}\": {},", stringify!($name), self.$name.load(Relaxed))?;)*
                writeln!(file, "  \"unsupported\": [\"histograms\", \"rss\", \"allocator_overhead\", \"actual_filesystem_blocks\"]\n}}")
            }
        }
    };
}
metrics!(
    get_count,
    set_count,
    committed_count,
    rejected_count,
    unknown_count,
    invalid_request_count,
    too_large_count,
    quota_exceeded_count,
    busy_count,
    disk_limit_count,
    writes_unavailable_count,
    sync_count,
    sync_ns,
    append_ns,
    publication_ns,
    queue_wait_ns,
    get_lock_wait_ns,
    socket_output_ns,
    inflight_bytes,
    peak_inflight_bytes,
    batch_count,
    batch_records,
    batch_bytes,
    max_batch_records,
    max_batch_bytes,
    disk_bytes,
    peak_disk_bytes,
    recovery_ns,
    compaction_count,
    compaction_bytes,
    compaction_ns
);

impl Metrics {
    pub(crate) fn reject(&self, reason: Rejection) {
        self.rejected_count.fetch_add(1, Relaxed);
        match reason {
            Rejection::InvalidRequest => &self.invalid_request_count,
            Rejection::TooLarge => &self.too_large_count,
            Rejection::QuotaExceeded => &self.quota_exceeded_count,
            Rejection::Busy => &self.busy_count,
            Rejection::DiskLimit => &self.disk_limit_count,
            Rejection::WritesUnavailable => &self.writes_unavailable_count,
        }
        .fetch_add(1, Relaxed);
    }

    pub(crate) fn disk(&self, bytes: u64) {
        self.disk_bytes.store(bytes, Relaxed);
        self.peak_disk_bytes.fetch_max(bytes, Relaxed);
    }
}

pub(crate) fn elapsed(since: Instant) -> u64 {
    u64::try_from(since.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

pub struct Reservation {
    metrics: Arc<Metrics>,
    limit: u64,
    bytes: u64,
}

impl Reservation {
    pub(crate) fn new(metrics: Arc<Metrics>, limit: u64) -> Self {
        Self {
            metrics,
            limit,
            bytes: 0,
        }
    }
    pub fn add(&mut self, amount: usize) -> Result<(), Rejection> {
        let amount = u64::try_from(amount).map_err(|_| Rejection::Busy)?;
        let before = self
            .metrics
            .inflight_bytes
            .fetch_update(Relaxed, Relaxed, |before| {
                before
                    .checked_add(amount)
                    .filter(|&after| after <= self.limit)
            })
            .map_err(|_| Rejection::Busy)?;
        self.metrics
            .peak_inflight_bytes
            .fetch_max(before + amount, Relaxed);
        self.bytes += amount;
        Ok(())
    }

    pub(crate) fn covers(&self, metrics: &Arc<Metrics>, bytes: usize) -> bool {
        Arc::ptr_eq(&self.metrics, metrics) && self.bytes >= bytes as u64
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.metrics.inflight_bytes.fetch_sub(self.bytes, Relaxed);
    }
}

pub(crate) struct Faults {
    #[cfg(feature = "fault-injection")]
    control: Option<Control>,
}

#[cfg(feature = "fault-injection")]
struct Control {
    dir: PathBuf,
    events: std::sync::Mutex<(std::fs::File, u64)>,
}

impl Faults {
    pub(crate) fn open(dir: Option<&Path>, data: &Path) -> io::Result<Self> {
        #[cfg(feature = "fault-injection")]
        {
            use std::{
                fs::{self, File, OpenOptions},
                io::{BufRead, BufReader},
            };
            let control = if let Some(dir) = dir {
                // Check before creating any controls inside the data directory.
                let dir = match fs::canonicalize(dir) {
                    Ok(dir) => dir,
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {
                        let parent = fs::canonicalize(
                            dir.parent()
                                .filter(|p| !p.as_os_str().is_empty())
                                .unwrap_or(Path::new(".")),
                        )?;
                        let name = dir
                            .file_name()
                            .ok_or_else(|| bad_arg("invalid control directory"))?;
                        let path = parent.join(name);
                        if path.starts_with(data) || data.starts_with(&path) {
                            return Err(bad_arg(
                                "control directory must be separate from data directory",
                            ));
                        }
                        fs::create_dir(&path)?;
                        path
                    }
                    Err(e) => return Err(e),
                };
                if dir.starts_with(data) || data.starts_with(&dir) {
                    return Err(bad_arg(
                        "control directory must be separate from data directory",
                    ));
                }
                let path = dir.join("events.log");
                let mut sequence = 0;
                match File::open(&path) {
                    Ok(file) => {
                        for line in BufReader::new(file).lines() {
                            if let Some(n) = line?
                                .split_ascii_whitespace()
                                .next()
                                .and_then(|s| s.parse::<u64>().ok())
                            {
                                sequence = sequence.max(n);
                            }
                        }
                    }
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e),
                }
                let file = OpenOptions::new().create(true).append(true).open(path)?;
                Some(Control {
                    dir,
                    events: std::sync::Mutex::new((file, sequence)),
                })
            } else {
                None
            };
            Ok(Self { control })
        }
        #[cfg(not(feature = "fault-injection"))]
        {
            let _ = data;
            if dir.is_some() {
                return Err(bad_arg("fault controls not compiled"));
            }
            Ok(Self {})
        }
    }

    pub(crate) fn event(&self, event: &str, connection: u64, request: u64, amount: usize) {
        #[cfg(feature = "fault-injection")]
        if let Some(control) = &self.control {
            use std::io::Write;
            let result = (|| -> io::Result<()> {
                let mut events = control
                    .events
                    .lock()
                    .map_err(|_| io::Error::other("fault event logger poisoned"))?;
                let sequence = events
                    .1
                    .checked_add(1)
                    .ok_or_else(|| io::Error::other("event sequence exhausted"))?;
                let line = format!("{sequence} {event} {connection} {request} {amount}\n");
                events.0.write_all(line.as_bytes())?;
                events.1 = sequence;
                Ok(())
            })();
            if let Err(e) = result {
                eprintln!("fault event {event}: {e}");
            }
        }
        #[cfg(not(feature = "fault-injection"))]
        let _ = (event, connection, request, amount);
    }

    pub(crate) fn point(&self, point: &str) -> io::Result<()> {
        #[cfg(feature = "fault-injection")]
        if let Some(control) = &self.control {
            use std::{fs, thread};
            let path = |suffix| control.dir.join(format!("{point}.{suffix}"));
            let pause = path("pause");
            let opened = match fs::File::open(&pause) {
                Ok(file) => Some(file),
                Err(e) if e.kind() == io::ErrorKind::NotFound => None,
                Err(e) => return Err(e),
            };
            fs::write(path("hit"), b"\n")?;
            if let Some(opened) = opened {
                let original = opened.metadata()?;
                // Keep the unlinked inode open so rearming the point cannot
                // reuse its identity before this call notices the removal.
                loop {
                    match fs::metadata(&pause) {
                        Ok(current) if same_pause(&original, &current) => {
                            thread::sleep(Duration::from_millis(5))
                        }
                        Ok(_) => break,
                        Err(e) if e.kind() == io::ErrorKind::NotFound => break,
                        Err(e) => return Err(e),
                    }
                }
            }
            if path("crash").try_exists()? {
                std::process::exit(86);
            }
            match fs::remove_file(path("fail")) {
                Ok(()) => return Err(io::Error::other(format!("injected {point} failure"))),
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
        }
        let _ = point;
        Ok(())
    }

    pub(crate) fn partial(&self) -> io::Result<Option<usize>> {
        #[cfg(feature = "fault-injection")]
        if let Some(control) = &self.control {
            use std::fs;
            let path = control.dir.join("append_partial.fail");
            match fs::read_to_string(&path) {
                Ok(text) => {
                    fs::remove_file(path)?;
                    let count = text
                        .trim()
                        .parse()
                        .map_err(|_| bad_arg("bad append_partial.fail byte count"))?;
                    return Ok(Some(count));
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
        }
        Ok(None)
    }
}

#[cfg(all(feature = "fault-injection", unix))]
fn same_pause(original: &std::fs::Metadata, current: &std::fs::Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    original.dev() == current.dev() && original.ino() == current.ino()
}

#[cfg(all(feature = "fault-injection", not(unix)))]
fn same_pause(original: &std::fs::Metadata, current: &std::fs::Metadata) -> bool {
    original.created().ok() == current.created().ok()
}
