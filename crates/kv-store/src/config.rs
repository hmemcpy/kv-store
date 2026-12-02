use crate::{
    MAX_KEY, MAX_VALUE, TenantId,
    format::{RECORD_OVERHEAD, SEGMENT_HEADER},
};
use std::{
    io,
    net::SocketAddr,
    path::PathBuf,
    time::{Duration, Instant},
};

/// Operational knobs. Defaults live in `parse`; validation keeps overrides
/// consistent with the format and with each other. See docs/storage-format.md.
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
        let config = Self {
            data_dir,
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
