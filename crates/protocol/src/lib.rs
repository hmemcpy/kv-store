#![forbid(unsafe_code)]
//! GET/SET messages with a small Serde codec and bounded TCP framing.

mod de;
mod framing;
mod ser;

pub use framing::FrameReader;
pub use ser::{encode, encoded_len};
use serde::{Deserialize, Serialize};
use std::io;

pub const MAX_VALUE_BYTES: usize = 64 * 1024 * 1024;
pub const MAX_REPLY_BYTES: usize = MAX_VALUE_BYTES + 32;
pub const MAX_HEADER_BYTES: usize = 64;
pub const MAX_ARGUMENTS: usize = 8;

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Request<'a> {
    Get(#[serde(borrow, with = "serde_bytes")] &'a [u8]),
    Set(
        #[serde(borrow, with = "serde_bytes")] &'a [u8],
        #[serde(borrow, with = "serde_bytes")] &'a [u8],
    ),
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Response<'a> {
    Ok,
    Value(#[serde(borrow, with = "serde_bytes")] Option<&'a [u8]>),
    Error(#[serde(borrow)] &'a str),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameError {
    Invalid,
    TooLarge,
    Busy,
}

impl std::fmt::Display for FrameError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "message: {self:?}")
    }
}
impl std::error::Error for FrameError {}
impl serde::ser::Error for FrameError {
    fn custom<T: std::fmt::Display>(_: T) -> Self {
        Self::Invalid
    }
}
impl serde::de::Error for FrameError {
    fn custom<T: std::fmt::Display>(_: T) -> Self {
        Self::Invalid
    }
}

pub fn buffer(len: usize) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    bytes.try_reserve_exact(len).map_err(io::Error::other)?;
    bytes.resize(len, 0);
    Ok(bytes)
}
