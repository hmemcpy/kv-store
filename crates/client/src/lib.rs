#![forbid(unsafe_code)]
#![doc = include_str!("../README.md")]
//! Blocking RESP2 GET/SET client, shared by applications and validation.
//!
//! `set` and `get` wait for a reply. Server refusals are `Reply::Error`;
//! transport and framing failures are `io::Error`. A lost SET reply does not
//! establish whether the write committed. The client never retries requests.
//! After a send/read failure, discard this connection and explicitly reconnect.
//! Bulk replies are limited to the server's 64 MiB hard value limit.

use kv_protocol::{FrameReader, MAX_REPLY_BYTES, Request, Response, encode};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::time::{Duration, Instant};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reply {
    Ok,
    Bulk(Option<Vec<u8>>),
    Error(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Command {
    Get(Vec<u8>),
    Set(Vec<u8>, Vec<u8>),
}

impl Command {
    pub fn encode(&self) -> io::Result<Vec<u8>> {
        match self {
            Self::Get(key) => encode(&Request::Get(key)),
            Self::Set(key, value) => encode(&Request::Set(key, value)),
        }
    }
}

/// One blocking connection. Exclusive access preserves request/reply order.
pub struct Client {
    reader: BufReader<TcpStream>,
    timeout: Duration,
    failed: bool,
}

impl Client {
    /// Connect with a positive timeout, also used separately for each send and
    /// complete reply. This is not one combined request deadline.
    pub fn connect(address: SocketAddr, timeout: Duration) -> io::Result<Self> {
        deadline(timeout)?;
        let stream = TcpStream::connect_timeout(&address, timeout)?;
        stream.set_nodelay(true)?;
        Ok(Self {
            reader: BufReader::new(stream),
            timeout,
            failed: false,
        })
    }

    /// Send encoded frames without waiting for replies. For manual pipelining,
    /// read one reply per command before using `get`, `set`, or `request` again.
    pub fn send(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.check_open()?;
        let result = (|| {
            let deadline = deadline(self.timeout)?;
            let mut remaining = bytes;
            let mut socket = self.reader.get_ref();
            while !remaining.is_empty() {
                socket.set_write_timeout(Some(time_left(deadline)?))?;
                let count = match socket.write(remaining) {
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                    result => result?,
                };
                if count == 0 {
                    return Err(io::ErrorKind::WriteZero.into());
                }
                remaining = &remaining[count..];
            }
            Ok(())
        })();
        self.finish(result)
    }

    pub fn disconnect(self) -> io::Result<()> {
        self.reader.get_ref().shutdown(Shutdown::Both)
    }

    /// Wait for a wire byte (or EOF) without consuming anything. A probe timeout
    /// leaves the stream usable, unlike a timeout partway through a reply.
    pub fn peek(&mut self, timeout: Duration) -> io::Result<Option<u8>> {
        self.check_open()?;
        self.reader.get_ref().set_read_timeout(Some(timeout))?;
        Ok(self.reader.fill_buf()?.first().copied())
    }

    pub fn request(&mut self, command: &Command) -> io::Result<Reply> {
        self.send(&command.encode()?)?;
        self.read_reply()
    }

    /// GET returns `Bulk(None)` for missing, distinct from `Bulk(Some(vec![]))`.
    pub fn get(&mut self, key: &[u8]) -> io::Result<Reply> {
        self.send(&encode(&Request::Get(key))?)?;
        self.read_reply()
    }

    /// Wait for SET's reply. Check for `Reply::Ok`, not just `io::Result::Ok`:
    /// server refusals and OUTCOME_UNKNOWN are returned as `Reply::Error`.
    pub fn set(&mut self, key: &[u8], value: &[u8]) -> io::Result<Reply> {
        self.send(&encode(&Request::Set(key, value))?)?;
        self.read_reply()
    }

    pub fn read_reply(&mut self) -> io::Result<Reply> {
        self.check_open()?;
        let result = self.receive_reply();
        self.finish(result)
    }

    fn check_open(&self) -> io::Result<()> {
        if self.failed {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "connection unusable after an earlier I/O or protocol error",
            ));
        }
        Ok(())
    }

    fn finish<T>(&mut self, result: io::Result<T>) -> io::Result<T> {
        if result.is_err() {
            self.failed = true;
            let _ = self.reader.get_ref().shutdown(Shutdown::Both);
        }
        result
    }

    fn receive_reply(&mut self) -> io::Result<Reply> {
        let deadline = deadline(self.timeout)?;
        let invalid = |error| io::Error::new(io::ErrorKind::InvalidData, error);
        let mut reader = FrameReader::new(false, MAX_REPLY_BYTES);
        loop {
            let bytes = reader.read_target();
            let len = bytes.len();
            self.read_exact_until(bytes, deadline)?;
            if reader.advance(len, |_| Ok(())).map_err(invalid)? {
                break;
            }
        }
        match reader.decode().map_err(invalid)? {
            Response::Ok => Ok(Reply::Ok),
            Response::Value(None) => Ok(Reply::Bulk(None)),
            Response::Value(Some(value)) => {
                let mut owned = kv_protocol::buffer(value.len())?;
                owned.copy_from_slice(value);
                Ok(Reply::Bulk(Some(owned)))
            }
            Response::Error(error) => Ok(Reply::Error(error.to_owned())),
        }
    }

    fn read_exact_until(&mut self, mut bytes: &mut [u8], deadline: Instant) -> io::Result<()> {
        while !bytes.is_empty() {
            self.reader
                .get_ref()
                .set_read_timeout(Some(time_left(deadline)?))?;
            let count = match self.reader.read(bytes) {
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                result => result?,
            };
            if count == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            bytes = &mut bytes[count..];
        }
        Ok(())
    }
}

fn deadline(timeout: Duration) -> io::Result<Instant> {
    if !timeout.is_zero()
        && let Some(deadline) = Instant::now().checked_add(timeout)
    {
        return Ok(deadline);
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidInput,
        "invalid timeout",
    ))
}

fn time_left(deadline: Instant) -> io::Result<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|remaining| !remaining.is_zero())
        .ok_or_else(|| io::ErrorKind::TimedOut.into())
}
