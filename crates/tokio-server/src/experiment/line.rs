use kv_store::{Command, DecodeError, Key, Rejection, Reservation, Store, Value, WireLimits};
use std::io;
use tokio::io::{AsyncBufRead, AsyncBufReadExt};
use tokio::time::Instant;

pub(super) type Frame = Result<(Command, Reservation), DecodeError>;

pub(super) async fn read(
    input: &mut (impl AsyncBufRead + Unpin),
    store: &Store,
    limits: WireLimits,
    deadline: Instant,
) -> io::Result<Option<Frame>> {
    let mut line = Line {
        limits,
        reservation: store.reserve(),
        bytes: 0,
        verb: [0; 3],
        operation: None,
        key: Vec::new(),
        value: None,
        high: None,
    };
    let frame = loop {
        if store.is_stopping() {
            return Ok(None);
        }
        if Instant::now() >= deadline {
            return Err(io::ErrorKind::TimedOut.into());
        }
        let buffered = match input.fill_buf().await {
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            result => result?,
        };
        if buffered.is_empty() {
            if line.bytes == 0 || store.is_stopping() {
                return Ok(None);
            }
            break Err(Rejection::InvalidRequest.into());
        }
        let mut used = 0;
        let mut result = Ok(false);
        for &byte in buffered {
            used += 1;
            result = line.advance(byte);
            if !matches!(result, Ok(false)) {
                break;
            }
        }
        input.consume(used);
        match result {
            Ok(false) => {}
            Ok(true) => break line.finish(),
            Err(reason) => break Err(reason.into()),
        }
    };
    Ok(Some(frame.inspect_err(|error: &DecodeError| {
        store.record_transport_rejection(error.reason);
    })))
}

#[derive(Clone, Copy)]
enum Operation {
    Get,
    Set,
}

struct Line {
    limits: WireLimits,
    reservation: Reservation,
    bytes: usize,
    verb: [u8; 3],
    operation: Option<Operation>,
    key: Vec<u8>,
    value: Option<Vec<u8>>,
    high: Option<u8>,
}

impl Line {
    /// Returns true only after consuming the terminating LF. Keep the
    /// transport buffer fixed and charge decoded bytes before storing them.
    fn advance(&mut self, byte: u8) -> Result<bool, Rejection> {
        if self.bytes == self.limits.request {
            return Err(Rejection::TooLarge);
        }
        self.bytes += 1;
        if self.operation.is_none() {
            if self.bytes > self.limits.header {
                return Err(Rejection::TooLarge);
            }
            if byte == b' ' && self.bytes == 4 {
                let (operation, arguments) = match self.verb.map(|c| c.to_ascii_uppercase()) {
                    [b'G', b'E', b'T'] => (Operation::Get, 2),
                    [b'S', b'E', b'T'] => (Operation::Set, 3),
                    _ => return Err(Rejection::InvalidRequest),
                };
                if arguments > self.limits.arguments {
                    return Err(Rejection::TooLarge);
                }
                self.reservation.add(3)?;
                self.operation = Some(operation);
            } else if byte.is_ascii_alphabetic() {
                *self
                    .verb
                    .get_mut(self.bytes - 1)
                    .ok_or(Rejection::InvalidRequest)? = byte;
            } else {
                return Err(Rejection::InvalidRequest);
            }
            return self.incomplete();
        }

        match byte {
            b'\n' if self.high.is_none() => Ok(true),
            b' ' if matches!(self.operation, Some(Operation::Set))
                && self.value.is_none()
                && self.high.is_none() =>
            {
                self.value = Some(Vec::new());
                self.incomplete()
            }
            _ => {
                let digit = match byte {
                    b'0'..=b'9' => byte - b'0',
                    b'a'..=b'f' => byte - b'a' + 10,
                    b'A'..=b'F' => byte - b'A' + 10,
                    _ => return Err(Rejection::InvalidRequest),
                };
                let (token, limit) = match self.value.as_mut() {
                    Some(value) => (value, self.limits.value),
                    // GET is not limited by the current SET key cap. The
                    // wire cap bounds buffering; Key::new checks format size.
                    None if matches!(self.operation, Some(Operation::Get)) => {
                        (&mut self.key, self.limits.request / 2)
                    }
                    None => (&mut self.key, self.limits.key),
                };
                if token.len() == limit {
                    return Err(Rejection::TooLarge);
                }
                if let Some(high) = self.high.take() {
                    self.reservation.add(1)?;
                    token.try_reserve(1).map_err(|_| Rejection::Busy)?;
                    token.push((high << 4) | digit);
                } else {
                    self.high = Some(digit);
                }
                self.incomplete()
            }
        }
    }

    fn incomplete(&self) -> Result<bool, Rejection> {
        if self.bytes == self.limits.request {
            Err(Rejection::TooLarge)
        } else {
            Ok(false)
        }
    }

    fn finish(self) -> Frame {
        let key = Key::new(self.key)?;
        let command = match (self.operation, self.value) {
            (Some(Operation::Get), _) => Command::Get { key },
            (Some(Operation::Set), Some(value)) => Command::Set {
                key,
                value: Value::new(value)?,
            },
            _ => return Err(Rejection::InvalidRequest.into()),
        };
        Ok((command, self.reservation))
    }
}
