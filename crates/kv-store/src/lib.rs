#![forbid(unsafe_code)]
//! A single-node byte-string store with durable SET and independent GET.
//!
//! The byte types cannot bypass their checked constructors:
//! ```compile_fail
//! let key = kv_store::Key(vec![0]);
//! ```
//! ```compile_fail
//! let value = kv_store::Value(vec![0]);
//! ```
//! ```compile_fail
//! let request = kv_store::Command::Set { key: vec![0], value: vec![1] };
//! ```
//! A read lease or byte reservation cannot be forged or duplicated:
//! ```compile_fail
//! fn duplicate(reservation: kv_store::Reservation) -> kv_store::Reservation {
//!     reservation.clone()
//! }
//! ```
//! ```compile_fail
//! fn fabricate() -> kv_store::ReadLease { kv_store::ReadLease {} }
//! ```

mod disk;
mod engine;
mod experiment;
mod format;
mod map;
mod queue;
mod resp;
mod server;
mod support;
mod writer;

pub use engine::{Engine, ReadLease, Store};
pub use resp::{DecodeError, Decoder, Reply, RequestId};
#[cfg(feature = "transport-experiments")]
pub use resp::{RawCommand, RawDecoder};
pub use server::run;
#[cfg(feature = "experiments")]
pub use server::run_experiment;
use std::{fmt, sync::Arc};
pub use support::{Config, Reservation, WireLimits};

pub(crate) const MAX_KEY: usize = 1 << 20;
pub(crate) const MAX_VALUE: usize = 64 << 20;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Key(Vec<u8>);

#[derive(Debug, PartialEq, Eq)]
pub struct Value(Vec<u8>);

#[derive(Debug, PartialEq, Eq)]
pub enum Command {
    Get { key: Key },
    Set { key: Key, value: Value },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rejection {
    InvalidRequest,
    TooLarge,
    QuotaExceeded,
    Busy,
    DiskLimit,
    WritesUnavailable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteError {
    Rejected(Rejection),
    OutcomeUnknown,
}

impl Rejection {
    fn code(self) -> &'static str {
        match self {
            Self::InvalidRequest => "INVALID_REQUEST",
            Self::TooLarge => "TOO_LARGE",
            Self::QuotaExceeded => "QUOTA_EXCEEDED",
            Self::Busy => "BUSY",
            Self::DiskLimit => "DISK_LIMIT",
            Self::WritesUnavailable => "WRITES_UNAVAILABLE",
        }
    }
}

impl WriteError {
    fn code(self) -> &'static str {
        match self {
            Self::Rejected(reason) => reason.code(),
            Self::OutcomeUnknown => "OUTCOME_UNKNOWN",
        }
    }
}

impl From<Rejection> for WriteError {
    fn from(value: Rejection) -> Self {
        Self::Rejected(value)
    }
}

impl fmt::Display for Rejection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.code())
    }
}
impl std::error::Error for Rejection {}

impl fmt::Display for WriteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.code())
    }
}
impl std::error::Error for WriteError {}

impl Key {
    pub fn new(bytes: Vec<u8>) -> Result<Self, Rejection> {
        (bytes.len() <= MAX_KEY)
            .then_some(Self(bytes))
            .ok_or(Rejection::TooLarge)
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl std::borrow::Borrow<[u8]> for Key {
    fn borrow(&self) -> &[u8] {
        self.as_bytes()
    }
}

impl Value {
    pub fn new(bytes: Vec<u8>) -> Result<Self, Rejection> {
        (bytes.len() <= MAX_VALUE)
            .then_some(Self(bytes))
            .ok_or(Rejection::TooLarge)
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct TenantId(u64);

// Arc owns the Vec without copying its payload. The map retains one reference;
// a response may keep one after its key is overwritten.
type SharedValue = Arc<Value>;
