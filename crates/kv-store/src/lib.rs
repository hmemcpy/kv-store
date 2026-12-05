#![forbid(unsafe_code)]
//! A single-node byte-string store with durable SET and independent GET.

#[cfg(doctest)]
#[path = "../../../tests/kv-store/doctests.rs"]
mod tests;

mod budget;
mod config;
mod disk;
mod engine;
mod format;
mod map;
mod server;
mod wire;
mod writer;

pub use budget::Reservation;
pub use config::{Config, WireLimits};
pub use engine::{Engine, ReadLease, Store};
pub use server::{announce_listening, is_expected_disconnect, run, spawn_stdin_shutdown};
use std::{fmt, sync::Arc};
pub use wire::{DecodeError, Decoder, Reply, ReplyWire};

pub(crate) const MAX_KEY: usize = 1024 * 1024;
pub(crate) const MAX_VALUE: usize = kv_protocol::MAX_VALUE_BYTES;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Key(Box<[u8]>);

#[derive(Debug, PartialEq, Eq)]
pub struct Value(Box<[u8]>);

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
    WritesUnavailable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadError {
    Busy,
    Unavailable,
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
            Self::WritesUnavailable => "WRITES_UNAVAILABLE",
        }
    }

    fn reply_bytes(self) -> &'static [u8] {
        match self {
            Self::InvalidRequest => b"-ERR INVALID_REQUEST\r\n",
            Self::TooLarge => b"-ERR TOO_LARGE\r\n",
            Self::QuotaExceeded => b"-ERR QUOTA_EXCEEDED\r\n",
            Self::Busy => b"-ERR BUSY\r\n",
            Self::WritesUnavailable => b"-ERR WRITES_UNAVAILABLE\r\n",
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

    pub(crate) fn reply_bytes(self) -> &'static [u8] {
        match self {
            Self::Rejected(reason) => reason.reply_bytes(),
            Self::OutcomeUnknown => b"-ERR OUTCOME_UNKNOWN\r\n",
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

impl fmt::Display for ReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Busy => f.write_str("BUSY"),
            Self::Unavailable => f.write_str("store unavailable"),
        }
    }
}
impl std::error::Error for ReadError {}

impl fmt::Display for WriteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.code())
    }
}
impl std::error::Error for WriteError {}

impl Key {
    pub fn new(bytes: Vec<u8>) -> Result<Self, Rejection> {
        if bytes.len() > MAX_KEY {
            return Err(Rejection::TooLarge);
        }
        Ok(Self(bytes.into_boxed_slice()))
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
        if bytes.len() > MAX_VALUE {
            return Err(Rejection::TooLarge);
        }
        Ok(Self(bytes.into_boxed_slice()))
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct TenantId(u64);

type SharedValue = Arc<Value>;
