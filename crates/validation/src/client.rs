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

pub struct Client {
    reader: BufReader<TcpStream>,
    timeout: Duration,
}

impl Client {
    pub fn connect(address: SocketAddr, timeout: Duration) -> io::Result<Self> {
        let stream = TcpStream::connect_timeout(&address, timeout)?;
        stream.set_nodelay(true)?;
        Ok(Self {
            reader: BufReader::new(stream),
            timeout,
        })
    }

    pub fn send(&mut self, bytes: &[u8]) -> io::Result<()> {
        let deadline = Instant::now() + self.timeout;
        let mut remaining = bytes;
        let mut socket = self.reader.get_ref();
        while !remaining.is_empty() {
            socket.set_write_timeout(Some(time_left(deadline)?))?;
            let count = socket.write(remaining)?;
            if count == 0 {
                return Err(io::ErrorKind::WriteZero.into());
            }
            remaining = &remaining[count..];
        }
        Ok(())
    }

    pub fn disconnect(self) -> io::Result<()> {
        self.reader.get_ref().shutdown(Shutdown::Both)
    }

    /// Wait for a wire byte (or EOF) without consuming anything. Useful when a
    /// server hook is paused: a timeout must not eat part of a reply frame.
    pub fn peek(&mut self, timeout: Duration) -> io::Result<Option<u8>> {
        self.reader.get_ref().set_read_timeout(Some(timeout))?;
        Ok(self.reader.fill_buf()?.first().copied())
    }

    pub fn request(&mut self, command: &Command) -> io::Result<Reply> {
        self.send(&command.encode())?;
        self.read_reply()
    }

    pub fn get(&mut self, key: &[u8]) -> io::Result<Reply> {
        self.send(&encode(&[b"GET", key]))?;
        self.read_reply()
    }

    pub fn set(&mut self, key: &[u8], value: &[u8]) -> io::Result<Reply> {
        self.send(&encode(&[b"SET", key, value]))?;
        self.read_reply()
    }

    pub fn read_reply(&mut self) -> io::Result<Reply> {
        let deadline = Instant::now() + self.timeout;
        let mut line = Vec::new();
        loop {
            self.reader
                .get_ref()
                .set_read_timeout(Some(time_left(deadline)?))?;
            let buffer = self.reader.fill_buf()?;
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
                    let count = self.reader.read(&mut payload[read..])?;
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

fn time_left(deadline: Instant) -> io::Result<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|remaining| !remaining.is_zero())
        .ok_or_else(|| io::ErrorKind::TimedOut.into())
}

fn invalid_reply() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid RESP2 reply")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;

    #[test]
    fn loopback_client_preserves_binary_and_pipelined_replies() -> io::Result<()> {
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))?;
        let mut client = Client::connect(listener.local_addr()?, Duration::from_secs(1))?;
        let (mut peer, _) = listener.accept()?;
        peer.set_read_timeout(Some(Duration::from_secs(1)))?;
        peer.set_write_timeout(Some(Duration::from_secs(1)))?;
        let command = Command::Set(b"\0\xff".to_vec(), b"a\r\nb".to_vec());
        let expected = b"*3\r\n$3\r\nSET\r\n$2\r\n\0\xff\r\n$4\r\na\r\nb\r\n";
        client.send(&command.encode())?;
        let mut bytes = [0; 31];
        peer.read_exact(&mut bytes[..expected.len()])?;
        assert_eq!(&bytes[..expected.len()], expected);
        peer.write_all(b"+OK\r\n$0\r\n\r\n$-1\r\n$4\r\n\0\xff\r\n\r\n-ERR BUSY\r\n$9\n")?;
        assert_eq!(client.peek(Duration::from_secs(1))?, Some(b'+'));
        assert_eq!(client.read_reply()?, Reply::Ok);
        assert_eq!(client.read_reply()?, Reply::Bulk(Some(vec![])));
        assert_eq!(client.read_reply()?, Reply::Bulk(None));
        assert_eq!(
            client.read_reply()?,
            Reply::Bulk(Some(b"\0\xff\r\n".to_vec()))
        );
        assert_eq!(client.read_reply()?, Reply::Error("ERR BUSY".into()));
        assert!(matches!(client.read_reply(), Err(e) if e.kind() == io::ErrorKind::InvalidData));
        Ok(())
    }
}
