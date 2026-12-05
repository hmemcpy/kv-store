use crate::{
    FrameError, MAX_ARGUMENTS, MAX_HEADER_BYTES, MAX_VALUE_BYTES, OwnedRequest, OwnedResponse,
};

#[derive(Clone, Copy)]
enum FieldState {
    Header,
    Body { remaining: usize },
    Trailer { seen: usize, bytes: [u8; 2] },
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    None,
    Array,
    Simple,
    Error,
    Bulk,
    Null,
}

/// Reads one bounded frame without consuming the next pipelined message.
/// Requests are flat bulk-string arrays; replies are simple, error, or bulk strings.
pub struct FrameReader {
    request: bool,
    limit: usize,
    header: [u8; MAX_HEADER_BYTES],
    header_len: usize,
    total_bytes: usize,
    kind: Kind,
    fields: Vec<Vec<u8>>,
    remaining_fields: usize,
    state: FieldState,
    done: bool,
}

impl FrameReader {
    pub fn new(request: bool, limit: usize) -> Self {
        Self {
            request,
            limit,
            header: [0; MAX_HEADER_BYTES],
            header_len: 0,
            total_bytes: 0,
            kind: Kind::None,
            fields: Vec::new(),
            remaining_fields: 1,
            state: FieldState::Header,
            done: false,
        }
    }

    pub fn is_partial(&self) -> bool {
        !self.done && (self.header_len != 0 || self.total_bytes != 0)
    }

    /// Consumes bytes from `input` without reading past the end of this frame.
    /// Returns `(consumed, complete)`.
    pub fn feed(
        &mut self,
        mut input: &[u8],
        mut reserve: impl FnMut(usize) -> Result<(), FrameError>,
    ) -> Result<(usize, bool), FrameError> {
        let mut consumed = 0;
        while !self.done && !input.is_empty() {
            match self.state {
                FieldState::Header => {
                    let room = MAX_HEADER_BYTES - self.header_len;
                    let max_take = room.min(input.len());
                    let (take, has_lf) = match input[..max_take].iter().position(|&b| b == b'\n') {
                        Some(pos) => (pos + 1, true),
                        None => (max_take, false),
                    };
                    self.header[self.header_len..self.header_len + take]
                        .copy_from_slice(&input[..take]);
                    self.header_len += take;
                    consumed += take;
                    input = &input[take..];
                    self.process_header(has_lf, &mut reserve)?;
                }
                FieldState::Body { mut remaining } => {
                    let take = remaining.min(input.len());
                    let Some(field) = self.fields.last_mut() else {
                        return Err(FrameError::Invalid);
                    };
                    field.extend_from_slice(&input[..take]);
                    consumed += take;
                    input = &input[take..];
                    remaining -= take;
                    self.state = if remaining == 0 {
                        FieldState::Trailer {
                            seen: 0,
                            bytes: [0; 2],
                        }
                    } else {
                        FieldState::Body { remaining }
                    };
                }
                FieldState::Trailer {
                    mut seen,
                    mut bytes,
                } => {
                    let take = (2 - seen).min(input.len());
                    bytes[seen..seen + take].copy_from_slice(&input[..take]);
                    seen += take;
                    consumed += take;
                    input = &input[take..];
                    if seen == 2 {
                        if &bytes != b"\r\n" {
                            return Err(FrameError::Invalid);
                        }
                        self.remaining_fields -= 1;
                        self.done = self.remaining_fields == 0;
                        self.state = FieldState::Header;
                    } else {
                        self.state = FieldState::Trailer { seen, bytes };
                    }
                }
            }
        }
        Ok((consumed, self.done))
    }

    fn process_header(
        &mut self,
        has_lf: bool,
        reserve: &mut impl FnMut(usize) -> Result<(), FrameError>,
    ) -> Result<(), FrameError> {
        let header = &self.header[..self.header_len];
        if self.total_bytes + 1 > self.limit {
            return Err(FrameError::TooLarge);
        }
        let marker = header[0];
        let array = self.request && self.kind == Kind::None;
        if (array && marker != b'*')
            || (self.request && !array && marker != b'$')
            || (!self.request && !matches!(marker, b'+' | b'-' | b'$'))
        {
            return Err(FrameError::Invalid);
        }
        if self.total_bytes + header.len() > self.limit {
            return Err(FrameError::TooLarge);
        }
        if !has_lf {
            if header[..header.len() - 1].contains(&b'\r') {
                return Err(FrameError::Invalid);
            }
            if header.len() == MAX_HEADER_BYTES {
                return Err(FrameError::TooLarge);
            }
            return Ok(());
        }
        if !header.ends_with(b"\r\n") || header[..header.len() - 2].contains(&b'\r') {
            return Err(FrameError::Invalid);
        }
        let content = &header[1..header.len() - 2];
        let null = !self.request && marker == b'$' && content == b"-1";
        let size = if matches!(marker, b'*' | b'$') && !null {
            if content.is_empty() || !content.iter().all(u8::is_ascii_digit) {
                return Err(FrameError::Invalid);
            }
            std::str::from_utf8(content)
                .map_err(|_| FrameError::Invalid)?
                .parse::<usize>()
                .map_err(|_| FrameError::TooLarge)?
        } else {
            0
        };
        if (array && size > MAX_ARGUMENTS) || (!self.request && size > MAX_VALUE_BYTES) {
            return Err(FrameError::TooLarge);
        }
        let body_len = if marker == b'$' && !null {
            size.checked_add(2).ok_or(FrameError::TooLarge)?
        } else {
            0
        };
        let extra = header
            .len()
            .checked_add(body_len)
            .ok_or(FrameError::TooLarge)?;
        let total = self
            .total_bytes
            .checked_add(extra)
            .filter(|&n| n <= self.limit)
            .ok_or(FrameError::TooLarge)?;
        reserve(extra)?;
        self.total_bytes = total;
        if array {
            self.kind = Kind::Array;
            self.fields
                .try_reserve_exact(size)
                .map_err(|_| FrameError::Busy)?;
            self.remaining_fields = size;
            self.done = size == 0;
        } else if marker == b'$' && !null {
            if self.kind == Kind::None {
                self.kind = Kind::Bulk;
            }
            let mut body = Vec::new();
            body.try_reserve_exact(size).map_err(|_| FrameError::Busy)?;
            self.fields.push(body);
            self.state = if size > 0 {
                FieldState::Body { remaining: size }
            } else {
                FieldState::Trailer {
                    seen: 0,
                    bytes: [0; 2],
                }
            };
        } else {
            self.kind = match marker {
                b'+' => Kind::Simple,
                b'-' => Kind::Error,
                _ => Kind::Null,
            };
            if !null {
                let mut line = Vec::new();
                line.try_reserve_exact(content.len())
                    .map_err(|_| FrameError::Busy)?;
                line.extend_from_slice(content);
                self.fields.push(line);
            }
            self.done = true;
        }
        self.header_len = 0;
        Ok(())
    }

    pub fn into_request(self) -> Result<OwnedRequest, FrameError> {
        if !self.done || !self.request || self.kind != Kind::Array {
            return Err(FrameError::Invalid);
        }
        let mut fields = self.fields.into_iter();
        let command = fields.next().ok_or(FrameError::Invalid)?;
        if command.eq_ignore_ascii_case(b"GET") {
            let key = fields.next().ok_or(FrameError::Invalid)?;
            if fields.next().is_some() {
                return Err(FrameError::Invalid);
            }
            Ok(OwnedRequest::Get(key))
        } else if command.eq_ignore_ascii_case(b"SET") {
            let key = fields.next().ok_or(FrameError::Invalid)?;
            let value = fields.next().ok_or(FrameError::Invalid)?;
            if fields.next().is_some() {
                return Err(FrameError::Invalid);
            }
            Ok(OwnedRequest::Set(key, value))
        } else {
            Err(FrameError::Invalid)
        }
    }

    pub fn into_response(self) -> Result<OwnedResponse, FrameError> {
        if !self.done || self.request {
            return Err(FrameError::Invalid);
        }
        let mut fields = self.fields.into_iter();
        match self.kind {
            Kind::Simple => {
                let line = fields.next().ok_or(FrameError::Invalid)?;
                if line == b"OK" && fields.next().is_none() {
                    Ok(OwnedResponse::Ok)
                } else {
                    Err(FrameError::Invalid)
                }
            }
            Kind::Error => {
                let line = fields.next().ok_or(FrameError::Invalid)?;
                if fields.next().is_some() {
                    return Err(FrameError::Invalid);
                }
                let text = String::from_utf8(line).map_err(|_| FrameError::Invalid)?;
                Ok(OwnedResponse::Error(text))
            }
            Kind::Null => Ok(OwnedResponse::Value(None)),
            Kind::Bulk => {
                let value = fields.next().ok_or(FrameError::Invalid)?;
                if fields.next().is_some() {
                    return Err(FrameError::Invalid);
                }
                Ok(OwnedResponse::Value(Some(value)))
            }
            Kind::None | Kind::Array => Err(FrameError::Invalid),
        }
    }
}
