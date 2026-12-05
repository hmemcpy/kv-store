use crate::{FrameError, MAX_ARGUMENTS, MAX_HEADER_BYTES, MAX_VALUE_BYTES, Request, Response};

/// Reads one bounded frame without consuming the next pipelined message.
/// Requests are flat bulk-string arrays; replies are simple, error, or bulk strings.
pub struct FrameReader {
    request: bool,
    limit: usize,
    header: [u8; MAX_HEADER_BYTES],
    header_len: usize,
    bytes: Vec<u8>,
    fields: [(usize, usize); MAX_ARGUMENTS],
    field_count: usize,
    read: usize,
    remaining: usize,
    body: bool,
    done: bool,
}

impl FrameReader {
    pub fn new(request: bool, limit: usize) -> Self {
        Self {
            request,
            limit,
            header: [0; MAX_HEADER_BYTES],
            header_len: 0,
            bytes: Vec::new(),
            fields: [(0, 0); MAX_ARGUMENTS],
            field_count: 0,
            read: 0,
            remaining: 1,
            body: false,
            done: false,
        }
    }

    pub fn read_target(&mut self) -> &mut [u8] {
        if self.done {
            &mut []
        } else if self.body {
            &mut self.bytes[self.read..]
        } else {
            &mut self.header[self.header_len..self.header_len + 1]
        }
    }

    pub fn is_partial(&self) -> bool {
        !self.done && (self.header_len != 0 || !self.bytes.is_empty())
    }

    pub fn advance(
        &mut self,
        count: usize,
        mut reserve: impl FnMut(usize) -> Result<(), FrameError>,
    ) -> Result<bool, FrameError> {
        if count == 0 || count > self.read_target().len() {
            return Err(FrameError::Invalid);
        }
        if self.body {
            self.read += count;
            if self.read == self.bytes.len() {
                if !self.bytes.ends_with(b"\r\n") {
                    return Err(FrameError::Invalid);
                }
                self.body = false;
                self.remaining -= 1;
                self.done = self.remaining == 0;
            }
            return Ok(self.done);
        }
        self.header_len += count;
        let header = &self.header[..self.header_len];
        if self.bytes.len() + header.len() > self.limit {
            return Err(FrameError::TooLarge);
        }
        let marker = header[0];
        let array = self.request && self.bytes.is_empty();
        if (array && marker != b'*')
            || (self.request && !array && marker != b'$')
            || (!self.request && !matches!(marker, b'+' | b'-' | b'$'))
        {
            return Err(FrameError::Invalid);
        }
        if !header.ends_with(b"\r\n") {
            if header.ends_with(b"\n") || (header.len() > 1 && header[header.len() - 2] == b'\r') {
                return Err(FrameError::Invalid);
            }
            if header.len() == MAX_HEADER_BYTES {
                return Err(FrameError::TooLarge);
            }
            return Ok(false);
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
            .bytes
            .len()
            .checked_add(extra)
            .filter(|&n| n <= self.limit)
            .ok_or(FrameError::TooLarge)?;
        reserve(extra)?;
        self.bytes
            .try_reserve_exact(extra)
            .map_err(|_| FrameError::Busy)?;
        self.bytes.extend_from_slice(header);
        self.read = self.bytes.len();
        self.bytes.resize(total, 0);
        if !array {
            self.fields[self.field_count] = if body_len != 0 {
                (self.read, self.read + size)
            } else {
                (self.read - header.len() + 1, self.read - 2)
            };
            self.field_count += 1;
        }
        self.header_len = 0;
        if array {
            self.remaining = size;
            self.done = size == 0;
        } else if body_len != 0 {
            self.body = true;
        } else {
            self.done = true;
        }
        Ok(self.done)
    }

    pub fn decode_request(&self) -> Result<Request<'_>, FrameError> {
        if !self.done || !self.request || self.bytes.first() != Some(&b'*') {
            return Err(FrameError::Invalid);
        }
        let (&(start, end), args) = self.fields[..self.field_count]
            .split_first()
            .ok_or(FrameError::Invalid)?;
        let command = &self.bytes[start..end];
        match *args {
            [(k0, k1)] if command.eq_ignore_ascii_case(b"GET") => {
                Ok(Request::Get(&self.bytes[k0..k1]))
            }
            [(k0, k1), (v0, v1)] if command.eq_ignore_ascii_case(b"SET") => {
                Ok(Request::Set(&self.bytes[k0..k1], &self.bytes[v0..v1]))
            }
            _ => Err(FrameError::Invalid),
        }
    }

    pub fn decode_response(&self) -> Result<Response<'_>, FrameError> {
        if !self.done || self.request {
            return Err(FrameError::Invalid);
        }
        let &[(start, end)] = &self.fields[..self.field_count] else {
            return Err(FrameError::Invalid);
        };
        let field = &self.bytes[start..end];
        match self.bytes.first() {
            Some(b'+') if field == b"OK" => Ok(Response::Ok),
            Some(b'-') => {
                let text = std::str::from_utf8(field).map_err(|_| FrameError::Invalid)?;
                Ok(Response::Error(text))
            }
            Some(b'$') if self.bytes == b"$-1\r\n" => Ok(Response::Value(None)),
            Some(b'$') => Ok(Response::Value(Some(field))),
            _ => Err(FrameError::Invalid),
        }
    }
}
