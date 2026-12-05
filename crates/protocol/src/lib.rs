#![forbid(unsafe_code)]
//! GET/SET RESP2 messages and bounded TCP framing.

mod framing;

pub use framing::FrameReader;
use std::io;

pub const MAX_VALUE_BYTES: usize = 64 * 1024 * 1024;
pub const MAX_REPLY_BYTES: usize = MAX_VALUE_BYTES + 32;
pub const MAX_HEADER_BYTES: usize = 64;
pub const MAX_ARGUMENTS: usize = 8;

#[derive(Debug, PartialEq, Eq)]
pub enum Request<'a> {
    Get(&'a [u8]),
    Set(&'a [u8], &'a [u8]),
}

#[derive(Debug, PartialEq, Eq)]
pub enum OwnedRequest {
    Get(Vec<u8>),
    Set(Vec<u8>, Vec<u8>),
}

#[derive(Debug, PartialEq, Eq)]
pub enum Response<'a> {
    Ok,
    Value(Option<&'a [u8]>),
    Error(&'a str),
}

#[derive(Debug, PartialEq, Eq)]
pub enum OwnedResponse {
    Ok,
    Value(Option<Vec<u8>>),
    Error(String),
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

impl Request<'_> {
    pub fn encoded_len(&self) -> io::Result<usize> {
        match self {
            Self::Get(key) => b"*2\r\n$3\r\nGET\r\n"
                .len()
                .checked_add(bulk_len(key.len())?)
                .ok_or_else(|| io::Error::other(FrameError::TooLarge)),
            Self::Set(key, value) => b"*3\r\n$3\r\nSET\r\n"
                .len()
                .checked_add(bulk_len(key.len())?)
                .and_then(|n| n.checked_add(bulk_len(value.len()).ok()?))
                .ok_or_else(|| io::Error::other(FrameError::TooLarge)),
        }
    }

    pub fn encode(&self) -> io::Result<Vec<u8>> {
        let len = self.encoded_len()?;
        let mut out = Vec::new();
        out.try_reserve_exact(len).map_err(io::Error::other)?;
        match self {
            Self::Get(key) => {
                out.extend_from_slice(b"*2\r\n$3\r\nGET\r\n");
                push_bulk(&mut out, key);
            }
            Self::Set(key, value) => {
                out.extend_from_slice(b"*3\r\n$3\r\nSET\r\n");
                push_bulk(&mut out, key);
                push_bulk(&mut out, value);
            }
        }
        Ok(out)
    }
}

impl Response<'_> {
    pub fn encoded_len(&self) -> io::Result<usize> {
        match self {
            Self::Ok => Ok(b"+OK\r\n".len()),
            Self::Value(None) => Ok(b"$-1\r\n".len()),
            Self::Value(Some(bytes)) => bulk_len(bytes.len()),
            Self::Error(text) => {
                validate_error(text)?;
                Ok(1 + text.len() + 2)
            }
        }
    }

    pub fn encode(&self) -> io::Result<Vec<u8>> {
        let len = self.encoded_len()?;
        let mut out = Vec::new();
        out.try_reserve_exact(len).map_err(io::Error::other)?;
        match self {
            Self::Ok => out.extend_from_slice(b"+OK\r\n"),
            Self::Value(None) => out.extend_from_slice(b"$-1\r\n"),
            Self::Value(Some(bytes)) => push_bulk(&mut out, bytes),
            Self::Error(text) => {
                out.push(b'-');
                out.extend_from_slice(text.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
        }
        Ok(out)
    }
}

fn validate_error(text: &str) -> io::Result<()> {
    if text.len() > MAX_HEADER_BYTES - 3 || text.contains(['\r', '\n']) {
        return Err(io::Error::other(FrameError::Invalid));
    }
    Ok(())
}

fn bulk_len(payload_len: usize) -> io::Result<usize> {
    1usize
        .checked_add(decimal_len(payload_len))
        .and_then(|n| n.checked_add(2))
        .and_then(|n| n.checked_add(payload_len))
        .and_then(|n| n.checked_add(2))
        .ok_or_else(|| io::Error::other(FrameError::TooLarge))
}

fn decimal_len(mut n: usize) -> usize {
    let mut digits = 1;
    while n >= 10 {
        n /= 10;
        digits += 1;
    }
    digits
}

#[derive(Debug, Clone, Copy)]
pub struct BulkHeader {
    buf: [u8; 24],
    len: usize,
}

impl BulkHeader {
    pub fn new(payload_len: usize) -> Self {
        let mut buf = [0u8; 24];
        let mut digits = [0u8; 20];
        let mut i = digits.len();
        let mut n = payload_len;
        loop {
            i -= 1;
            digits[i] = b'0' + (n % 10) as u8;
            n /= 10;
            if n == 0 {
                break;
            }
        }
        let digits = &digits[i..];
        buf[0] = b'$';
        buf[1..1 + digits.len()].copy_from_slice(digits);
        let end = 1 + digits.len();
        buf[end..end + 2].copy_from_slice(b"\r\n");
        Self { buf, len: end + 2 }
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.buf[..self.len]
    }
}

fn push_bulk(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(BulkHeader::new(bytes.len()).as_bytes());
    out.extend_from_slice(bytes);
    out.extend_from_slice(b"\r\n");
}
