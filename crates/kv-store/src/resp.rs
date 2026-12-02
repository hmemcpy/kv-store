use crate::{
    Command, Key, ReadLease, Rejection, Reservation, Store, Value, WireLimits, WriteError, format,
};
use std::borrow::Cow;

/// Connection-local request identifiers for the optional validation log.
#[derive(Clone, Copy)]
pub struct RequestId {
    pub connection: u64,
    pub request: u64,
}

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

/// One RESP2 frame. Transport code reads into the destination given by
/// `read_target` and reports bytes received with `advance`. It may buffer
/// bytes outside the decoder using a small fixed-capacity transport buffer.
pub struct Decoder(Frame<Typed>);

impl Decoder {
    pub(crate) fn new(store: Store, id: RequestId, limits: WireLimits) -> Self {
        Self(Frame::new(store, id, limits))
    }

    pub fn read_target(&mut self) -> &mut [u8] {
        self.0.read_target()
    }

    pub fn advance(&mut self, read: usize) -> Result<Option<Command>, DecodeError> {
        self.0.advance(read)
    }

    /// EOF between frames is clean. EOF inside a frame is a rejection.
    /// Transport shutdown is not EOF from the client and should skip this.
    pub fn eof(&mut self) -> Option<DecodeError> {
        self.0.eof()
    }

    pub fn into_reservation(self) -> Reservation {
        self.0.reservation
    }
}

/// Experimental RESP output whose payloads still need typed validation.
#[cfg(feature = "transport-experiments")]
pub enum RawCommand {
    Get { key: Vec<u8> },
    Set { key: Vec<u8>, value: Vec<u8> },
}

/// Experimental decoder with identical framing limits and byte accounting.
#[cfg(feature = "transport-experiments")]
pub struct RawDecoder(Frame<Raw>);

#[cfg(feature = "transport-experiments")]
impl Store {
    pub fn raw_decoder(&self, id: RequestId) -> RawDecoder {
        // Reuse the supported decoder's initial limits and reservation.
        let Frame {
            store,
            id,
            reservation,
            limits,
            remaining,
            state,
            header_byte,
            suffix,
            started,
            ..
        } = self.decoder(id).0;
        RawDecoder(Frame {
            store,
            id,
            reservation,
            limits,
            remaining,
            state,
            stage: Stage::Array,
            header_byte,
            suffix,
            started,
        })
    }
}

#[cfg(feature = "transport-experiments")]
impl RawDecoder {
    pub fn read_target(&mut self) -> &mut [u8] {
        self.0.read_target()
    }

    pub fn advance(&mut self, read: usize) -> Result<Option<RawCommand>, DecodeError> {
        self.0.advance(read)
    }

    pub fn eof(&mut self) -> Option<DecodeError> {
        self.0.eof()
    }

    pub fn into_reservation(self) -> Reservation {
        self.0.reservation
    }
}

trait Boundary {
    type Key;
    type Command;

    fn key(bytes: Vec<u8>) -> Result<Self::Key, Rejection>;
    fn get(key: Self::Key) -> Self::Command;
    fn set(key: Self::Key, value: Vec<u8>) -> Result<Self::Command, Rejection>;
}

struct Typed;

impl Boundary for Typed {
    type Key = Key;
    type Command = Command;

    fn key(bytes: Vec<u8>) -> Result<Key, Rejection> {
        Key::new(bytes)
    }

    fn get(key: Key) -> Command {
        Command::Get { key }
    }

    fn set(key: Key, value: Vec<u8>) -> Result<Command, Rejection> {
        Ok(Command::Set {
            key,
            value: Value::new(value)?,
        })
    }
}

#[cfg(feature = "transport-experiments")]
struct Raw;

#[cfg(feature = "transport-experiments")]
impl Boundary for Raw {
    type Key = Vec<u8>;
    type Command = RawCommand;

    fn key(bytes: Vec<u8>) -> Result<Vec<u8>, Rejection> {
        Ok(bytes)
    }

    fn get(key: Vec<u8>) -> RawCommand {
        RawCommand::Get { key }
    }

    fn set(key: Vec<u8>, value: Vec<u8>) -> Result<RawCommand, Rejection> {
        Ok(RawCommand::Set { key, value })
    }
}

struct Frame<B: Boundary> {
    store: Store,
    id: RequestId,
    reservation: Reservation,
    limits: WireLimits,
    remaining: usize,
    state: State,
    stage: Stage<B::Key>,
    header_byte: u8,
    suffix: [u8; 2],
    started: bool,
}

enum State {
    Header(Header),
    Body { bytes: Vec<u8>, used: usize },
    Suffix { body: Vec<u8>, used: usize },
    Done,
}

enum Stage<K> {
    Array,
    Name { remaining: usize },
    GetKey,
    SetKey,
    SetValue(K),
    Unsupported { remaining: usize },
}

struct Header {
    marker: u8,
    read: usize,
    value: usize,
    digits: bool,
    cr: bool,
}
impl Header {
    fn new(marker: u8) -> Self {
        Self {
            marker,
            read: 0,
            value: 0,
            digits: false,
            cr: false,
        }
    }

    fn add(&mut self, byte: u8, limit: usize) -> Result<Option<usize>, DecodeError> {
        if self.read >= limit {
            return Err(Rejection::TooLarge.into());
        }
        let offset = self.read;
        self.read += 1;
        if offset == 0 {
            if byte != self.marker {
                return Err(Rejection::InvalidRequest.into());
            }
        } else if self.cr {
            if byte != b'\n' {
                return Err(Rejection::InvalidRequest.into());
            }
            return Ok(Some(self.value));
        } else if byte.is_ascii_digit() {
            self.value = self
                .value
                .checked_mul(10)
                .and_then(|n| n.checked_add(usize::from(byte - b'0')))
                .ok_or(Rejection::TooLarge)?;
            self.digits = true;
        } else if byte == b'\r' && self.digits {
            self.cr = true;
        } else {
            return Err(Rejection::InvalidRequest.into());
        }
        // Once incomplete at the cap, no possible next byte can fix it.
        if self.read == limit {
            return Err(Rejection::TooLarge.into());
        }
        Ok(None)
    }
}

impl<B: Boundary> Frame<B> {
    fn new(store: Store, id: RequestId, limits: WireLimits) -> Self {
        Self {
            reservation: store.reserve(),
            store,
            id,
            limits,
            remaining: limits.request,
            state: State::Header(Header::new(b'*')),
            stage: Stage::Array,
            header_byte: 0,
            suffix: [0; 2],
            started: false,
        }
    }

    fn read_target(&mut self) -> &mut [u8] {
        match &mut self.state {
            State::Header(_) => std::slice::from_mut(&mut self.header_byte),
            State::Body { bytes, used } => &mut bytes[*used..],
            State::Suffix { used, .. } => &mut self.suffix[*used..],
            State::Done => &mut [],
        }
    }

    fn advance(&mut self, read: usize) -> Result<Option<B::Command>, DecodeError> {
        if read == 0 {
            return Ok(None);
        }
        self.started = true;
        self.accept(read)
            .inspect_err(|error| self.store.record_transport_rejection(error.reason))
    }

    fn eof(&mut self) -> Option<DecodeError> {
        if !self.started || matches!(self.state, State::Done) {
            return None;
        }
        self.state = State::Done;
        self.store
            .record_transport_rejection(Rejection::InvalidRequest);
        Some(Rejection::InvalidRequest.into())
    }

    fn accept(&mut self, read: usize) -> Result<Option<B::Command>, DecodeError> {
        if read > self.read_target().len() {
            self.state = State::Done;
            return Err(Rejection::InvalidRequest.into());
        }
        match std::mem::replace(&mut self.state, State::Done) {
            State::Header(mut header) => {
                self.remaining = self
                    .remaining
                    .checked_sub(read)
                    .ok_or(Rejection::TooLarge)?;
                if let Some(len) = header.add(self.header_byte, self.limits.header)? {
                    if matches!(self.stage, Stage::Array) {
                        if len > self.limits.arguments {
                            return Err(Rejection::TooLarge.into());
                        }
                        if len == 0 {
                            return Err(DecodeError {
                                reason: Rejection::InvalidRequest,
                                close: false,
                            });
                        }
                        self.next_header(Stage::Name { remaining: len - 1 })?;
                    } else {
                        let limit = match self.stage {
                            Stage::GetKey => crate::MAX_KEY,
                            Stage::SetKey => self.limits.key,
                            Stage::SetValue(_) => self.limits.value,
                            _ => self.limits.request,
                        };
                        if len > limit {
                            return Err(Rejection::TooLarge.into());
                        }
                        self.remaining = self
                            .remaining
                            .checked_sub(len)
                            .and_then(|left| left.checked_sub(2))
                            .ok_or(Rejection::TooLarge)?;
                        self.reservation.add(len)?;
                        self.store.record_body_reservation(self.id, len);
                        let bytes = format::byte_buffer(len).map_err(|_| Rejection::Busy)?;
                        self.state = if len == 0 {
                            State::Suffix {
                                body: bytes,
                                used: 0,
                            }
                        } else {
                            State::Body { bytes, used: 0 }
                        };
                    }
                } else {
                    if self.remaining == 0 {
                        return Err(Rejection::TooLarge.into());
                    }
                    self.state = State::Header(header);
                }
            }
            State::Body { bytes, used } => {
                let used = used + read;
                self.state = if used == bytes.len() {
                    State::Suffix {
                        body: bytes,
                        used: 0,
                    }
                } else {
                    State::Body { bytes, used }
                };
            }
            State::Suffix { body, used } => {
                let used = used + read;
                if self.suffix.get(..used) != b"\r\n".get(..used) {
                    return Err(Rejection::InvalidRequest.into());
                }
                if used < 2 {
                    self.state = State::Suffix { body, used };
                } else {
                    return self.complete_bulk(body);
                }
            }
            State::Done => return Err(Rejection::InvalidRequest.into()),
        }
        Ok(None)
    }

    fn next_header(&mut self, stage: Stage<B::Key>) -> Result<(), DecodeError> {
        // The shortest remaining bulk frame is six bytes: $0\r\n\r\n.
        if self.remaining < 6 {
            return Err(Rejection::TooLarge.into());
        }
        self.stage = stage;
        self.state = State::Header(Header::new(b'$'));
        Ok(())
    }

    fn complete_bulk(&mut self, body: Vec<u8>) -> Result<Option<B::Command>, DecodeError> {
        match std::mem::replace(&mut self.stage, Stage::Array) {
            Stage::Name { remaining: 1 } if body.eq_ignore_ascii_case(b"GET") => {
                self.next_header(Stage::GetKey)?
            }
            Stage::Name { remaining: 2 } if body.eq_ignore_ascii_case(b"SET") => {
                self.next_header(Stage::SetKey)?
            }
            Stage::Name { remaining: 0 } | Stage::Unsupported { remaining: 0 } => {
                return Err(DecodeError {
                    reason: Rejection::InvalidRequest,
                    close: false,
                });
            }
            Stage::Name { remaining } | Stage::Unsupported { remaining } => {
                self.next_header(Stage::Unsupported {
                    remaining: remaining - 1,
                })?
            }
            Stage::GetKey => return Ok(Some(B::get(B::key(body)?))),
            Stage::SetKey => self.next_header(Stage::SetValue(B::key(body)?))?,
            Stage::SetValue(key) => return Ok(Some(B::set(key, body)?)),
            Stage::Array => return Err(Rejection::InvalidRequest.into()),
        }
        Ok(None)
    }
}

/// The RESP2 subset's shared reply encoding. When a body is present, append
/// CRLF after it; an empty body is present, unlike a missing key.
pub enum Reply {
    Ok,
    Value(Option<ReadLease>),
    Error(WriteError),
}

impl Reply {
    pub fn header(&self) -> Cow<'static, [u8]> {
        match self {
            Self::Ok => Cow::Borrowed(b"+OK\r\n"),
            Self::Value(None) => Cow::Borrowed(b"$-1\r\n"),
            Self::Value(Some(value)) => {
                Cow::Owned(format!("${}\r\n", value.as_bytes().len()).into_bytes())
            }
            Self::Error(error) => Cow::Owned(format!("-ERR {}\r\n", error.code()).into_bytes()),
        }
    }

    pub fn body(&self) -> Option<&[u8]> {
        match self {
            Self::Value(Some(value)) => Some(value.as_bytes()),
            _ => None,
        }
    }
}
