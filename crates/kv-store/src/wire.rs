use crate::{Command, Key, ReadLease, Rejection, Reservation, Value, WireLimits, WriteError};
use kv_protocol::{FrameError, FrameReader, Request, Response};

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

/// One frame. Transports fill `read_target` and report bytes with `advance`.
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

    pub fn read_target(&mut self) -> &mut [u8] {
        self.frame.read_target()
    }

    pub fn advance(&mut self, read: usize) -> Result<Option<Command>, DecodeError> {
        if read == 0 {
            return Ok(None);
        }
        let done = self
            .frame
            .advance(read, |bytes| {
                self.frame_reservation
                    .add(bytes)
                    .map_err(|_| FrameError::Busy)
            })
            .map_err(|error| match error {
                FrameError::Invalid => Rejection::InvalidRequest,
                FrameError::TooLarge => Rejection::TooLarge,
                FrameError::Busy => Rejection::Busy,
            })?;
        if !done {
            return Ok(None);
        }
        let request = self.frame.decode().map_err(|_| DecodeError {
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
        Ok(Some(match value {
            Some(value) => Command::Set {
                key,
                value: Value::new(copy_bytes(value)?)?,
            },
            None => Command::Get { key },
        }))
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

impl Reply {
    pub fn encode(&mut self) -> std::io::Result<Vec<u8>> {
        if let Self::Value(Some(value)) = self {
            let len = kv_protocol::encoded_len(&Response::Value(Some(value.as_bytes())))?;
            if let Err(reason) = value.reserve_output(len) {
                return kv_protocol::encode(&Response::Error(&format!("ERR {}", reason.code())));
            }
        }
        let response = match self {
            Self::Ok => Response::Ok,
            Self::Value(Some(value)) => Response::Value(Some(value.as_bytes())),
            Self::Value(None) => Response::Value(None),
            Self::Error(error) => {
                return kv_protocol::encode(&Response::Error(&format!("ERR {}", error.code())));
            }
        };
        kv_protocol::encode(&response)
    }
}
