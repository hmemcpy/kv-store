use crate::{MAX_KEY, MAX_VALUE, TenantId, format::RECORD_OVERHEAD};
use clap::{CommandFactory, FromArgMatches, Parser, error::ErrorKind};
use std::{
    io,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    path::PathBuf,
    time::{Duration, Instant},
};

const KIB: usize = 1024;
const MIB: usize = 1024 * KIB;
const DEFAULT_MAX_VALUE_BYTES: usize = MIB;
const DEFAULT_REQUEST_HEADROOM_BYTES: usize = 2 * KIB;
const DEFAULT_INFLIGHT_BYTES: u64 = 64 * 1024 * 1024;
/// Wire size of `SET "" ""` (`*3\r\n$3\r\nSET\r\n$0\r\n\r\n$0\r\n\r\n`).
const MIN_SET_FRAME_BYTES: usize = 25;

#[derive(Clone, Debug)]
pub struct Config {
    pub data_dir: PathBuf,
    pub bind: SocketAddr,
    pub(crate) tenant: TenantId,
    pub connections: usize,
    pub key: usize,
    pub value: usize,
    pub request: usize,
    pub queue: usize,
    pub inflight: u64,
    pub tenant_quota: usize,
    pub node_quota: usize,
    pub batch: usize,
    pub timeout: Duration,
}

#[derive(Parser)]
#[command(version, about = "Persistent GET/SET server for trusted local clients")]
struct CliArgs {
    /// Directory containing append.aof and LOCK
    #[arg(long, value_name = "DIR")]
    data_dir: PathBuf,
    /// Loopback IP and port; port zero chooses a free port
    #[arg(long, default_value = "127.0.0.1:0", value_name = "IP:PORT")]
    bind: SocketAddr,
    /// Tenant served by all connections
    #[arg(long, default_value_t = 1)]
    tenant: u64,
    /// Maximum simultaneous connections
    #[arg(long = "max-connections", default_value_t = 128)]
    connections: usize,
    /// Maximum key bytes in a new SET
    #[arg(long = "max-key-bytes", default_value_t = KIB)]
    key: usize,
    /// Maximum value bytes in a new SET
    #[arg(long = "max-value-bytes", default_value_t = DEFAULT_MAX_VALUE_BYTES)]
    value: usize,
    /// Maximum bytes in one encoded request
    #[arg(long = "max-request-bytes", default_value_t = DEFAULT_MAX_VALUE_BYTES + DEFAULT_REQUEST_HEADROOM_BYTES)]
    request: usize,
    /// Maximum SETs waiting for the writer
    #[arg(long = "queue-capacity", default_value_t = 128)]
    queue: usize,
    /// Shared byte budget for requests, queued writes, and read replies
    #[arg(long = "inflight-bytes", default_value_t = DEFAULT_INFLIGHT_BYTES)]
    inflight: u64,
    /// Maximum current key/value bytes per tenant
    #[arg(long = "tenant-quota-bytes", default_value_t = 512 * MIB)]
    tenant_quota: usize,
    /// Maximum current key/value bytes across tenants
    #[arg(long = "node-quota-bytes", default_value_t = 512 * MIB)]
    node_quota: usize,
    /// Maximum encoded record bytes per sync
    #[arg(long = "batch-bytes", default_value_t = 4 * MIB)]
    batch: usize,
    /// Deadline for each request read and reply write, not disk sync
    #[arg(long = "io-timeout-ms", default_value_t = 5000)]
    timeout_ms: u64,
}

impl From<CliArgs> for Config {
    fn from(args: CliArgs) -> Self {
        Self {
            data_dir: args.data_dir,
            bind: args.bind,
            tenant: TenantId(args.tenant),
            connections: args.connections,
            key: args.key,
            value: args.value,
            request: args.request,
            queue: args.queue,
            inflight: args.inflight,
            tenant_quota: args.tenant_quota,
            node_quota: args.node_quota,
            batch: args.batch,
            timeout: Duration::from_millis(args.timeout_ms),
        }
    }
}

impl Config {
    /// Creates a configuration with default limits for `data_dir`.
    pub fn new(data_dir: PathBuf) -> Self {
        Self {
            data_dir,
            bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            tenant: TenantId(1),
            connections: 128,
            key: KIB,
            value: DEFAULT_MAX_VALUE_BYTES,
            request: DEFAULT_MAX_VALUE_BYTES + DEFAULT_REQUEST_HEADROOM_BYTES,
            queue: 128,
            inflight: DEFAULT_INFLIGHT_BYTES,
            tenant_quota: 512 * MIB,
            node_quota: 512 * MIB,
            batch: 4 * MIB,
            timeout: Duration::from_secs(5),
        }
    }

    /// Parse arguments including the executable name, then check store limits.
    pub fn parse(args: impl IntoIterator<Item = std::ffi::OsString>) -> Result<Self, clap::Error> {
        let mut command = CliArgs::command();
        let config = Self::from(CliArgs::from_arg_matches(
            &command.try_get_matches_from_mut(args)?,
        )?);
        config
            .validate()
            .map_err(|error| command.error(ErrorKind::ValueValidation, error))?;
        Ok(config)
    }

    pub fn validate(&self) -> io::Result<()> {
        debug_assert_eq!(
            kv_protocol::Request::Set(b"", b"").encoded_len().ok(),
            Some(MIN_SET_FRAME_BYTES)
        );
        let bad_arg = |message| io::Error::new(io::ErrorKind::InvalidInput, message);
        if !self.bind.ip().is_loopback() {
            return Err(bad_arg("--bind must use a loopback IP"));
        }
        if self.key > MAX_KEY || self.value > MAX_VALUE {
            return Err(bad_arg("admission limits exceed format limits"));
        }
        if self.connections == 0
            || self.queue == 0
            || self.request < 4
            || self.inflight == 0
            || self.timeout.is_zero()
            || Instant::now().checked_add(self.timeout).is_none()
        {
            return Err(bad_arg(
                "invalid connection, queue, request, in-flight, or time limit",
            ));
        }
        let max_legal_payload = (self.key + self.value)
            .min(self.request.saturating_sub(MIN_SET_FRAME_BYTES))
            .min(
                usize::try_from(self.inflight.saturating_sub(MIN_SET_FRAME_BYTES as u64))
                    .unwrap_or(usize::MAX),
            );
        if self.batch < RECORD_OVERHEAD + max_legal_payload {
            return Err(bad_arg(
                "--batch-bytes must fit one maximum legal SET record",
            ));
        }
        Ok(())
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
        }
    }
}

#[derive(Clone, Copy)]
pub struct WireLimits {
    pub key: usize,
    pub value: usize,
    pub request: usize,
}
