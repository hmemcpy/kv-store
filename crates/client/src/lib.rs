#![forbid(unsafe_code)]
#![doc = include_str!("../README.md")]
//! Blocking RESP2 GET/SET client, shared by applications, validation and benchmarks.
//!
//! `set` and `get` wait for a reply. Server refusals are `Reply::Error`;
//! transport and framing failures are `io::Error`. A lost SET reply does not
//! establish whether the write committed. The client never retries requests.
//! After a send/read failure, discard this connection and explicitly reconnect.
//! Bulk replies are limited to the server's 64 MiB hard value limit.

use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::time::{Duration, Instant};

const MAX_REPLY_BYTES: usize = 64 * 1024 * 1024;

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
    pub fn encode(&self) -> Vec<u8> {
        match self {
            Self::Get(key) => encode(&[b"GET", key]),
            Self::Set(key, value) => encode(&[b"SET", key, value]),
        }
    }
}

fn encode(parts: &[&[u8]]) -> Vec<u8> {
    let mut frame = format!("*{}\r\n", parts.len()).into_bytes();
    for part in parts {
        frame.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
        frame.extend_from_slice(part);
        frame.extend_from_slice(b"\r\n");
    }
    frame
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

    /// Wait for a wire byte (or EOF) without consuming anything. Useful when a
    /// server hook is paused: a timeout must not eat part of a reply frame.
    pub fn peek(&mut self, timeout: Duration) -> io::Result<Option<u8>> {
        self.check_open()?;
        self.reader.get_ref().set_read_timeout(Some(timeout))?;
        Ok(self.reader.fill_buf()?.first().copied())
    }

    pub fn request(&mut self, command: &Command) -> io::Result<Reply> {
        self.send(&command.encode())?;
        self.read_reply()
    }

    /// GET returns `Bulk(None)` for missing, distinct from `Bulk(Some(vec![]))`.
    pub fn get(&mut self, key: &[u8]) -> io::Result<Reply> {
        self.send(&encode(&[b"GET", key]))?;
        self.read_reply()
    }

    /// Wait for SET's reply. Check for `Reply::Ok`, not just `io::Result::Ok`:
    /// server refusals and OUTCOME_UNKNOWN are returned as `Reply::Error`.
    pub fn set(&mut self, key: &[u8], value: &[u8]) -> io::Result<Reply> {
        self.send(&encode(&[b"SET", key, value]))?;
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
        let mut line = Vec::new();
        loop {
            self.reader
                .get_ref()
                .set_read_timeout(Some(time_left(deadline)?))?;
            let buffer = match self.reader.fill_buf() {
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                result => result?,
            };
            if buffer.is_empty() {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            let newline = buffer.iter().position(|byte| *byte == b'\n');
            let count = newline.map_or(buffer.len(), |i| i + 1);
            if line.len() + count > 4096 {
                return Err(invalid_reply());
            }
            line.extend_from_slice(&buffer[..count]);
            self.reader.consume(count);
            if newline.is_some() {
                break;
            }
        }
        match line.strip_suffix(b"\r\n").ok_or_else(invalid_reply)? {
            b"+OK" => Ok(Reply::Ok),
            b"$-1" => Ok(Reply::Bulk(None)),
            [b'-', rest @ ..] if rest == b"ERR" || rest.starts_with(b"ERR ") => Ok(Reply::Error(
                std::str::from_utf8(rest)
                    .map_err(|_| invalid_reply())?
                    .to_owned(),
            )),
            [b'$', digits @ ..] if !digits.is_empty() && digits.iter().all(u8::is_ascii_digit) => {
                let len = std::str::from_utf8(digits)
                    .ok()
                    .and_then(|s| s.parse::<usize>().ok())
                    .filter(|len| *len <= MAX_REPLY_BYTES)
                    .ok_or_else(invalid_reply)?;
                let mut payload = vec![0; len + 2];
                let mut read = 0;
                while read < payload.len() {
                    self.reader
                        .get_ref()
                        .set_read_timeout(Some(time_left(deadline)?))?;
                    let count = match self.reader.read(&mut payload[read..]) {
                        Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                        result => result?,
                    };
                    if count == 0 {
                        return Err(io::ErrorKind::UnexpectedEof.into());
                    }
                    read += count;
                }
                if !payload.ends_with(b"\r\n") {
                    return Err(invalid_reply());
                }
                payload.truncate(len);
                Ok(Reply::Bulk(Some(payload)))
            }
            _ => Err(invalid_reply()),
        }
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

fn invalid_reply() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid RESP2 reply")
}
