use crate::{
    FrameError, MAX_ARGUMENTS, MAX_HEADER_BYTES, MAX_VALUE_BYTES, OwnedRequest, OwnedResponse,
};

#[derive(Clone, Copy, PartialEq, Eq)]
enum FrameMode {
    Request,
    Response,
}

#[derive(Clone, Copy)]
enum ParseState {
    Header,
    Body { remaining: usize },
    Trailer { seen: usize, bytes: [u8; 2] },
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FrameKind {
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
    mode: FrameMode,
    max_frame_bytes: usize,
    header_buf: [u8; MAX_HEADER_BYTES],
    header_len: usize,
    frame_bytes: usize,
    kind: FrameKind,
    arguments: Vec<Vec<u8>>,
    remaining_arguments: usize,
    state: ParseState,
    complete: bool,
}

impl FrameReader {
    pub fn for_request(max_frame_bytes: usize) -> Self {
        Self::with_mode(FrameMode::Request, max_frame_bytes)
    }

    pub fn for_response(max_frame_bytes: usize) -> Self {
        Self::with_mode(FrameMode::Response, max_frame_bytes)
    }

    fn with_mode(mode: FrameMode, max_frame_bytes: usize) -> Self {
        Self {
            mode,
            max_frame_bytes,
            header_buf: [0; MAX_HEADER_BYTES],
            header_len: 0,
            frame_bytes: 0,
            kind: FrameKind::None,
            arguments: Vec::new(),
            remaining_arguments: 1,
            state: ParseState::Header,
            complete: false,
        }
    }

    pub fn is_partial(&self) -> bool {
        !self.complete && (self.header_len != 0 || self.frame_bytes != 0)
    }

    /// Consumes bytes from `input` without reading past the end of this frame.
    /// Returns `(consumed, complete)`.
    pub fn feed(
        &mut self,
        mut input: &[u8],
        mut reserve: impl FnMut(usize) -> Result<(), FrameError>,
    ) -> Result<(usize, bool), FrameError> {
        let mut consumed = 0;
        while !self.complete && !input.is_empty() {
            match self.state {
                ParseState::Header => {
                    let room = MAX_HEADER_BYTES - self.header_len;
                    let max_take = room.min(input.len());
                    let (take, has_lf) = match input[..max_take].iter().position(|&b| b == b'\n') {
                        Some(pos) => (pos + 1, true),
                        None => (max_take, false),
                    };
                    self.header_buf[self.header_len..self.header_len + take]
                        .copy_from_slice(&input[..take]);
                    self.header_len += take;
                    consumed += take;
                    input = &input[take..];
                    self.process_header(has_lf, &mut reserve)?;
                }
                ParseState::Body { mut remaining } => {
                    let take = remaining.min(input.len());
                    let Some(argument) = self.arguments.last_mut() else {
                        return Err(FrameError::Invalid);
                    };
                    argument.extend_from_slice(&input[..take]);
                    consumed += take;
                    input = &input[take..];
                    remaining -= take;
                    self.state = if remaining == 0 {
                        ParseState::Trailer {
                            seen: 0,
                            bytes: [0; 2],
                        }
                    } else {
                        ParseState::Body { remaining }
                    };
                }
                ParseState::Trailer {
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
                        self.remaining_arguments -= 1;
                        self.complete = self.remaining_arguments == 0;
                        self.state = ParseState::Header;
                    } else {
                        self.state = ParseState::Trailer { seen, bytes };
                    }
                }
            }
        }
        Ok((consumed, self.complete))
    }

    fn process_header(
        &mut self,
        has_lf: bool,
        reserve: &mut impl FnMut(usize) -> Result<(), FrameError>,
    ) -> Result<(), FrameError> {
        let header = &self.header_buf[..self.header_len];
        if self.frame_bytes + 1 > self.max_frame_bytes {
            return Err(FrameError::TooLarge);
        }
        let is_request = self.mode == FrameMode::Request;
        let marker = header[0];
        let is_array = is_request && self.kind == FrameKind::None;
        if (is_array && marker != b'*')
            || (is_request && !is_array && marker != b'$')
            || (!is_request && !matches!(marker, b'+' | b'-' | b'$'))
        {
            return Err(FrameError::Invalid);
        }
        if self.frame_bytes + header.len() > self.max_frame_bytes {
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
        let is_null = !is_request && marker == b'$' && content == b"-1";
        let size = if matches!(marker, b'*' | b'$') && !is_null {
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
        if (is_array && size > MAX_ARGUMENTS) || (!is_request && size > MAX_VALUE_BYTES) {
            return Err(FrameError::TooLarge);
        }
        let body_len = if marker == b'$' && !is_null {
            size.checked_add(2).ok_or(FrameError::TooLarge)?
        } else {
            0
        };
        let extra = header
            .len()
            .checked_add(body_len)
            .ok_or(FrameError::TooLarge)?;
        let next_frame_bytes = self
            .frame_bytes
            .checked_add(extra)
            .filter(|&n| n <= self.max_frame_bytes)
            .ok_or(FrameError::TooLarge)?;
        reserve(extra)?;
        self.frame_bytes = next_frame_bytes;
        if is_array {
            self.kind = FrameKind::Array;
            self.arguments
                .try_reserve_exact(size)
                .map_err(|_| FrameError::Busy)?;
            self.remaining_arguments = size;
            self.complete = size == 0;
        } else if marker == b'$' && !is_null {
            if self.kind == FrameKind::None {
                self.kind = FrameKind::Bulk;
            }
            let mut body = Vec::new();
            body.try_reserve_exact(size).map_err(|_| FrameError::Busy)?;
            self.arguments.push(body);
            self.state = if size > 0 {
                ParseState::Body { remaining: size }
            } else {
                ParseState::Trailer {
                    seen: 0,
                    bytes: [0; 2],
                }
            };
        } else {
            self.kind = match marker {
                b'+' => FrameKind::Simple,
                b'-' => FrameKind::Error,
                _ => FrameKind::Null,
            };
            if !is_null {
                let mut line = Vec::new();
                line.try_reserve_exact(content.len())
                    .map_err(|_| FrameError::Busy)?;
                line.extend_from_slice(content);
                self.arguments.push(line);
            }
            self.complete = true;
        }
        self.header_len = 0;
        Ok(())
    }

    pub fn into_request(self) -> Result<OwnedRequest, FrameError> {
        if !self.complete || self.mode != FrameMode::Request || self.kind != FrameKind::Array {
            return Err(FrameError::Invalid);
        }
        let mut arguments = self.arguments.into_iter();
        let command = arguments.next().ok_or(FrameError::Invalid)?;
        if command.eq_ignore_ascii_case(b"GET") {
            let key = arguments.next().ok_or(FrameError::Invalid)?;
            if arguments.next().is_some() {
                return Err(FrameError::Invalid);
            }
            Ok(OwnedRequest::Get(key))
        } else if command.eq_ignore_ascii_case(b"SET") {
            let key = arguments.next().ok_or(FrameError::Invalid)?;
            let value = arguments.next().ok_or(FrameError::Invalid)?;
            if arguments.next().is_some() {
                return Err(FrameError::Invalid);
            }
            Ok(OwnedRequest::Set(key, value))
        } else {
            Err(FrameError::Invalid)
        }
    }

    pub fn into_response(self) -> Result<OwnedResponse, FrameError> {
        if !self.complete || self.mode != FrameMode::Response {
            return Err(FrameError::Invalid);
        }
        let mut arguments = self.arguments.into_iter();
        match self.kind {
            FrameKind::Simple => {
                let line = arguments.next().ok_or(FrameError::Invalid)?;
                if line == b"OK" && arguments.next().is_none() {
                    Ok(OwnedResponse::Ok)
                } else {
                    Err(FrameError::Invalid)
                }
            }
            FrameKind::Error => {
                let line = arguments.next().ok_or(FrameError::Invalid)?;
                if arguments.next().is_some() {
                    return Err(FrameError::Invalid);
                }
                let text = String::from_utf8(line).map_err(|_| FrameError::Invalid)?;
                Ok(OwnedResponse::Error(text))
            }
            FrameKind::Null => Ok(OwnedResponse::Value(None)),
            FrameKind::Bulk => {
                let value = arguments.next().ok_or(FrameError::Invalid)?;
                if arguments.next().is_some() {
                    return Err(FrameError::Invalid);
                }
                Ok(OwnedResponse::Value(Some(value)))
            }
            FrameKind::None | FrameKind::Array => Err(FrameError::Invalid),
        }
    }
}
