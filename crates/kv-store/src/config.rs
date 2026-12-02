use crate::{MAX_KEY, MAX_VALUE, TenantId, format::RECORD_OVERHEAD};
use clap::{CommandFactory, FromArgMatches, Parser, builder::TypedValueParser, error::ErrorKind};
use std::{
    io,
    net::SocketAddr,
    path::PathBuf,
    time::{Duration, Instant},
};

#[derive(Clone, Parser)]
#[command(version, about = "Persistent GET/SET server for trusted local clients")]
pub struct Config {
    /// Directory containing append.aof and LOCK
    #[arg(long, value_name = "DIR")]
    pub(crate) data_dir: PathBuf,
    /// Loopback IP and port; port zero chooses a free port
    #[arg(long, default_value = "127.0.0.1:0", value_name = "IP:PORT")]
    pub(crate) bind: SocketAddr,
    /// Tenant served by all connections
    #[arg(long, default_value = "1", value_parser = clap::value_parser!(u64).map(TenantId))]
    pub(crate) tenant: TenantId,
    /// Maximum simultaneous connections
    #[arg(long = "max-connections", default_value_t = 128)]
    pub(crate) connections: usize,
    /// Maximum key bytes in a new SET
    #[arg(long = "max-key-bytes", default_value_t = 1024)]
    pub(crate) key: usize,
    /// Maximum value bytes in a new SET
    #[arg(long = "max-value-bytes", default_value_t = 1 << 20)]
    pub(crate) value: usize,
    /// Maximum bytes in one encoded request
    #[arg(long = "max-request-bytes", default_value_t = (1 << 20) + 2048)]
    pub(crate) request: usize,
    /// Maximum bytes in one protocol header
    #[arg(long = "max-header-bytes", default_value_t = 64)]
    pub(crate) header: usize,
    /// Maximum arguments in one request
    #[arg(long = "max-arguments", default_value_t = 8)]
    pub(crate) arguments: usize,
    /// Maximum SETs waiting for the writer
    #[arg(long = "queue-capacity", default_value_t = 128)]
    pub(crate) queue: usize,
    /// Shared byte budget for requests, queued writes, and read replies
    #[arg(long = "inflight-bytes", default_value_t = 64 << 20)]
    pub(crate) inflight: u64,
    /// Maximum current key/value bytes per tenant
    #[arg(long = "tenant-quota-bytes", default_value_t = 512 << 20)]
    pub(crate) tenant_quota: usize,
    /// Maximum current key/value bytes across tenants
    #[arg(long = "node-quota-bytes", default_value_t = 512 << 20)]
    pub(crate) node_quota: usize,
    /// Maximum encoded record bytes per sync
    #[arg(long = "batch-bytes", default_value_t = 4 << 20)]
    pub(crate) batch: usize,
    /// Deadline for each request read and reply write, not disk sync
    #[arg(long = "io-timeout-ms", default_value = "5000", value_parser = clap::value_parser!(u64).map(Duration::from_millis))]
    pub(crate) timeout: Duration,
}

impl Config {
    /// Parse arguments including the executable name, then check store limits.
    pub fn parse(args: impl IntoIterator<Item = std::ffi::OsString>) -> Result<Self, clap::Error> {
        let mut command = Self::command();
        let config = Self::from_arg_matches(&command.try_get_matches_from_mut(args)?)?;
        config
            .validate()
            .map_err(|error| command.error(ErrorKind::ValueValidation, error))?;
        Ok(config)
    }

    pub fn validate(&self) -> io::Result<()> {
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
            || self.header < 4
            || self.arguments == 0
            || self.inflight == 0
            || self.timeout.is_zero()
            || Instant::now().checked_add(self.timeout).is_none()
        {
            return Err(bad_arg(
                "invalid connection, queue, request, in-flight, or time limit",
            ));
        }
        if self.batch
            < RECORD_OVERHEAD
                + (self.key + self.value)
                    .min(self.request.saturating_sub(25))
                    .min(usize::try_from(self.inflight.saturating_sub(3)).unwrap_or(usize::MAX))
        {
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
