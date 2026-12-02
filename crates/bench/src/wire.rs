use kv_validation::{Client, Command, Reply};
use std::io;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Wire {
    #[default]
    Resp2,
    HexLines,
}

impl Wire {
    pub fn parse(name: &str) -> io::Result<Self> {
        match name {
            "resp2" => Ok(Self::Resp2),
            "hex-lines" => Ok(Self::HexLines),
            _ => Err(crate::config::invalid(format!(
                "unknown wire format {name:?}"
            ))),
        }
    }

    pub fn encode(self, command: &Command) -> Vec<u8> {
        if self == Self::Resp2 {
            return command.encode();
        }
        let (verb, key, value) = match command {
            Command::Get(key) => (b"GET ", key, None),
            Command::Set(key, value) => (b"SET ", key, Some(value)),
        };
        let mut frame = Vec::with_capacity(2 * (key.len() + value.map_or(0, Vec::len)) + 6);
        frame.extend(verb);
        hex(&mut frame, key);
        if let Some(value) = value {
            frame.push(b' ');
            hex(&mut frame, value);
        }
        frame.push(b'\n');
        frame
    }

    pub fn request(self, client: &mut Client, command: Command) -> io::Result<Reply> {
        client.send(&self.encode(&command))?;
        client.read_reply()
    }
}

fn hex(frame: &mut Vec<u8>, bytes: &[u8]) {
    let digit = |n| if n < 10 { b'0' + n } else { b'a' + n - 10 };
    for byte in bytes {
        frame.push(digit(byte >> 4));
        frame.push(digit(byte & 15));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn line_frames_keep_empty_tokens_and_every_binary_byte() {
        let wire = Wire::HexLines;
        assert_eq!(wire.encode(&Command::Get(Vec::new())), b"GET \n");
        assert_eq!(
            wire.encode(&Command::Set(Vec::new(), Vec::new())),
            b"SET  \n"
        );
        assert_eq!(
            wire.encode(&Command::Set(vec![0, 255], b"a\r\nb".to_vec())),
            b"SET 00ff 610d0a62\n"
        );
    }
}
