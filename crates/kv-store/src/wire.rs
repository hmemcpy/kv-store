use crate::{Command, Key, ReadLease, Rejection, Reservation, Value, WireLimits, WriteError};
use kv_protocol::{BulkHeader, FrameError, FrameReader, Request};
use std::io::{self, IoSlice, Write};

#[derive(Debug, Clone, Copy)]
pub struct DecodeError {
    pub reason: Rejection,
    pub close: bool,
}

impl From<Rejection> for DecodeError {
    fn from(reason: Rejection) -> Self {
        Self {
            reason,
            close: true,
        }
    }
}

impl std::fmt::Display for DecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.reason.fmt(f)
    }
}
impl std::error::Error for DecodeError {}

/// One frame. Transports feed buffered slices and consume the reported byte count.
pub struct Decoder {
    reservation: Reservation,
    frame_reservation: Reservation,
    limits: WireLimits,
    frame: FrameReader,
}

impl Decoder {
    pub(crate) fn new(
        reservation: Reservation,
        frame_reservation: Reservation,
        limits: WireLimits,
    ) -> Self {
        Self {
            reservation,
            frame_reservation,
            limits,
            frame: FrameReader::new(true, limits.request),
        }
    }

    pub fn feed(&mut self, input: &[u8]) -> (usize, Result<Option<Command>, DecodeError>) {
        let (consumed, done) = match self.frame.feed(input, |bytes| {
            self.frame_reservation
                .add(bytes)
                .map_err(|_| FrameError::Busy)
        }) {
            Ok(step) => step,
            Err(error) => {
                let reason = match error {
                    FrameError::Invalid => Rejection::InvalidRequest,
                    FrameError::TooLarge => Rejection::TooLarge,
                    FrameError::Busy => Rejection::Busy,
                };
                return (0, Err(reason.into()));
            }
        };
        if !done {
            return (consumed, Ok(None));
        }
        (consumed, self.finish_frame().map(Some))
    }

    fn finish_frame(&mut self) -> Result<Command, DecodeError> {
        let request = self.frame.decode_request().map_err(|_| DecodeError {
            reason: Rejection::InvalidRequest,
            close: false,
        })?;
        let (key, value) = match request {
            Request::Get(key) if key.len() <= crate::MAX_KEY => (key, None),
            Request::Set(key, value)
                if key.len() <= self.limits.key && value.len() <= self.limits.value =>
            {
                (key, Some(value))
            }
            _ => return Err(Rejection::TooLarge.into()),
        };
        self.reservation
            .add(key.len() + value.map_or(0, <[u8]>::len))?;
        let key = Key::new(copy_bytes(key)?)?;
        Ok(match value {
            Some(value) => Command::Set {
                key,
                value: Value::new(copy_bytes(value)?)?,
            },
            None => Command::Get { key },
        })
    }

    pub fn into_reservation(self) -> Reservation {
        self.reservation
    }

    /// EOF between frames is clean; a partial frame is rejected.
    pub fn eof(&mut self) -> Option<DecodeError> {
        self.frame
            .is_partial()
            .then(|| Rejection::InvalidRequest.into())
    }
}

fn copy_bytes(bytes: &[u8]) -> Result<Vec<u8>, Rejection> {
    let mut copy = Vec::new();
    copy.try_reserve_exact(bytes.len())
        .map_err(|_| Rejection::Busy)?;
    copy.extend_from_slice(bytes);
    Ok(copy)
}

pub enum Reply {
    Ok,
    Value(Option<ReadLease>),
    Error(WriteError),
}

pub enum ReplyWire<'a> {
    Static(&'static [u8]),
    Bulk { header: BulkHeader, body: &'a [u8] },
}

impl Reply {
    pub fn wire(&self) -> ReplyWire<'_> {
        match self {
            Self::Ok => ReplyWire::Static(b"+OK\r\n"),
            Self::Value(None) => ReplyWire::Static(b"$-1\r\n"),
            Self::Value(Some(lease)) => {
                let body = lease.as_bytes();
                ReplyWire::Bulk {
                    header: BulkHeader::new(body.len()),
                    body,
                }
            }
            Self::Error(error) => ReplyWire::Static(error.reply_bytes()),
        }
    }

    pub fn write_to(&self, out: &mut impl Write) -> io::Result<()> {
        match self.wire() {
            ReplyWire::Static(bytes) => out.write_all(bytes),
            ReplyWire::Bulk { header, body } => {
                let mut slices = [
                    IoSlice::new(header.as_bytes()),
                    IoSlice::new(body),
                    IoSlice::new(b"\r\n"),
                ];
                let mut remaining = &mut slices[..];
                while !remaining.is_empty() {
                    match out.write_vectored(remaining) {
                        Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                        Ok(written) => IoSlice::advance_slices(&mut remaining, written),
                        Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                        Err(e) => return Err(e),
                    }
                }
                Ok(())
            }
        }
    }
}
