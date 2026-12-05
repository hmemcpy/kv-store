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
    pub max_connections: usize,
    pub max_key_bytes: usize,
    pub max_value_bytes: usize,
    pub max_request_bytes: usize,
    pub queue_capacity: usize,
    pub inflight_bytes: u64,
    pub tenant_quota_bytes: usize,
    pub node_quota_bytes: usize,
    pub batch_bytes: usize,
    pub io_timeout: Duration,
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
    max_connections: usize,
    /// Maximum key bytes in a new SET
    #[arg(long = "max-key-bytes", default_value_t = KIB)]
    max_key_bytes: usize,
    /// Maximum value bytes in a new SET
    #[arg(long = "max-value-bytes", default_value_t = DEFAULT_MAX_VALUE_BYTES)]
    max_value_bytes: usize,
    /// Maximum bytes in one encoded request
    #[arg(long = "max-request-bytes", default_value_t = DEFAULT_MAX_VALUE_BYTES + DEFAULT_REQUEST_HEADROOM_BYTES)]
    max_request_bytes: usize,
    /// Maximum SETs waiting for the writer
    #[arg(long = "queue-capacity", default_value_t = 128)]
    queue_capacity: usize,
    /// Shared byte budget for requests, queued writes, and read replies
    #[arg(long = "inflight-bytes", default_value_t = DEFAULT_INFLIGHT_BYTES)]
    inflight_bytes: u64,
    /// Maximum current key/value bytes per tenant
    #[arg(long = "tenant-quota-bytes", default_value_t = 512 * MIB)]
    tenant_quota_bytes: usize,
    /// Maximum current key/value bytes across tenants
    #[arg(long = "node-quota-bytes", default_value_t = 512 * MIB)]
    node_quota_bytes: usize,
    /// Maximum encoded record bytes per sync
    #[arg(long = "batch-bytes", default_value_t = 4 * MIB)]
    batch_bytes: usize,
    /// Deadline for each request read and reply write, not disk sync
    #[arg(long = "io-timeout-ms", default_value_t = 5000)]
    io_timeout_ms: u64,
}

impl From<CliArgs> for Config {
    fn from(args: CliArgs) -> Self {
        Self {
            data_dir: args.data_dir,
            bind: args.bind,
            tenant: TenantId(args.tenant),
            max_connections: args.max_connections,
            max_key_bytes: args.max_key_bytes,
            max_value_bytes: args.max_value_bytes,
            max_request_bytes: args.max_request_bytes,
            queue_capacity: args.queue_capacity,
            inflight_bytes: args.inflight_bytes,
            tenant_quota_bytes: args.tenant_quota_bytes,
            node_quota_bytes: args.node_quota_bytes,
            batch_bytes: args.batch_bytes,
            io_timeout: Duration::from_millis(args.io_timeout_ms),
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
            max_connections: 128,
            max_key_bytes: KIB,
            max_value_bytes: DEFAULT_MAX_VALUE_BYTES,
            max_request_bytes: DEFAULT_MAX_VALUE_BYTES + DEFAULT_REQUEST_HEADROOM_BYTES,
            queue_capacity: 128,
            inflight_bytes: DEFAULT_INFLIGHT_BYTES,
            tenant_quota_bytes: 512 * MIB,
            node_quota_bytes: 512 * MIB,
            batch_bytes: 4 * MIB,
            io_timeout: Duration::from_secs(5),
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
        if self.max_key_bytes > MAX_KEY || self.max_value_bytes > MAX_VALUE {
            return Err(bad_arg("admission limits exceed format limits"));
        }
        if self.max_connections == 0
            || self.queue_capacity == 0
            || self.max_request_bytes < 4
            || self.inflight_bytes == 0
            || self.io_timeout.is_zero()
            || Instant::now().checked_add(self.io_timeout).is_none()
        {
            return Err(bad_arg(
                "invalid connection, queue, request, in-flight, or time limit",
            ));
        }
        let max_legal_payload = (self.max_key_bytes + self.max_value_bytes)
            .min(self.max_request_bytes.saturating_sub(MIN_SET_FRAME_BYTES))
            .min(
                usize::try_from(
                    self.inflight_bytes
                        .saturating_sub(MIN_SET_FRAME_BYTES as u64),
                )
                .unwrap_or(usize::MAX),
            );
        if self.batch_bytes < RECORD_OVERHEAD + max_legal_payload {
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
        self.max_connections
    }
    pub fn io_timeout(&self) -> Duration {
        self.io_timeout
    }
    pub fn wire_limits(&self) -> WireLimits {
        WireLimits {
            max_key_bytes: self.max_key_bytes,
            max_value_bytes: self.max_value_bytes,
            max_request_bytes: self.max_request_bytes,
        }
    }
}

#[derive(Clone, Copy)]
pub struct WireLimits {
    pub max_key_bytes: usize,
    pub max_value_bytes: usize,
    pub max_request_bytes: usize,
}
