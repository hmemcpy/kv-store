use anyhow::{Context, ensure};
use kv_client::{Client, Command, Reply};
use std::io::{self, BufRead, Read, Write};

#[cfg(test)]
#[path = "../../../tests/client/console.rs"]
mod tests;

const MAX_LINE: usize = 8 * 1024 * 1024;
const HELP: &str = r#"GET key            Read a value
SET key value      Write a value and wait for its durable acknowledgement
HELP               Show this help
QUIT or EXIT       Close this client, not the server (EOF also exits)
Commands are case-insensitive. Quote arguments with '...' or "...".
Use "" for empty bytes. Escapes in or outside quotes: \\, \', \", \n, \r, \t, \0, \xHH.
Values print quoted and escaped; (nil) means missing. Input lines are limited to 8 MiB.
In a terminal, the next GET or SET after a disconnect tries to reconnect.
Failed commands are never replayed."#;

enum Input {
    Command(Command),
    Help,
    Quit,
    Empty,
}

pub fn run(
    client: Client,
    mut connect: impl FnMut() -> anyhow::Result<Client>,
    mut input: impl BufRead,
    output: &mut impl Write,
    interactive: bool,
) -> anyhow::Result<()> {
    let mut client = Some(client);
    let mut line = Vec::new();
    loop {
        if interactive {
            if client.is_some() {
                write!(output, "kv> ")?;
            } else {
                write!(output, "kv (disconnected)> ")?;
            }
        }
        output.flush()?;
        line.clear();
        if (&mut input)
            .take((MAX_LINE + 1) as u64)
            .read_until(b'\n', &mut line)?
            == 0
        {
            return Ok(());
        }
        ensure!(line.len() <= MAX_LINE, "input line exceeds 8 MiB");
        match parse(&line) {
            Ok(Input::Empty) => {}
            Ok(Input::Quit) => return Ok(()),
            Ok(Input::Help) => writeln!(output, "{HELP}")?,
            Err(error) => writeln!(output, "(error) {error}")?,
            Ok(Input::Command(command)) => {
                let frame = command.encode().context("could not encode command")?;
                let connection = match client.as_mut() {
                    Some(connection) => connection,
                    None => match connect() {
                        Ok(connection) => client.insert(connection),
                        Err(error) => {
                            writeln!(output, "(error) {error:#}. Command was not sent.")?;
                            continue;
                        }
                    },
                };
                let result = connection
                    .send(&frame)
                    .and_then(|()| connection.read_reply());
                match result {
                    Ok(reply) => print_reply(output, &reply)?,
                    Err(error) => {
                        let message = match command {
                            Command::Get(_) => {
                                "connection failed before GET returned a reply; no retry attempted"
                            }
                            Command::Set(_, _) => {
                                "connection failed; an unacknowledged SET may have committed; no retry attempted"
                            }
                        };
                        let error = anyhow::Error::new(error).context(message);
                        if !interactive {
                            return Err(error);
                        }
                        client = None;
                        writeln!(output, "(error) {error:#}")?;
                    }
                }
            }
        }
    }
}

fn parse(line: &[u8]) -> Result<Input, &'static str> {
    let mut args = Vec::new();
    let mut argument = Vec::new();
    let mut started = false;
    let mut quote = None;
    let mut bytes = line.iter().copied();
    while let Some(byte) = bytes.next() {
        match byte {
            b'\\' => {
                let escaped = match bytes.next().ok_or("unfinished escape")? {
                    b'n' => b'\n',
                    b'r' => b'\r',
                    b't' => b'\t',
                    b'0' => 0,
                    byte @ (b'\\' | b'\'' | b'"') => byte,
                    b'x' => {
                        let high = bytes
                            .next()
                            .and_then(hex)
                            .ok_or("use two hex digits after \\x")?;
                        let low = bytes
                            .next()
                            .and_then(hex)
                            .ok_or("use two hex digits after \\x")?;
                        high * 16 + low
                    }
                    _ => return Err("unknown escape; type HELP for supported escapes"),
                };
                argument.push(escaped);
                started = true;
            }
            b'\'' | b'"' => {
                if quote == Some(byte) {
                    quote = None;
                } else if quote.is_none() {
                    quote = Some(byte);
                } else {
                    argument.push(byte);
                }
                started = true;
            }
            byte if byte.is_ascii_whitespace() && quote.is_none() => {
                if started {
                    args.push(std::mem::take(&mut argument));
                    started = false;
                }
            }
            byte => {
                argument.push(byte);
                started = true;
            }
        }
    }
    if quote.is_some() {
        return Err("unclosed quote; commands must fit on one line");
    }
    if started {
        args.push(argument);
    }
    match args.as_mut_slice() {
        [] => Ok(Input::Empty),
        [name] if name.eq_ignore_ascii_case(b"help") => Ok(Input::Help),
        [name] if name.eq_ignore_ascii_case(b"quit") || name.eq_ignore_ascii_case(b"exit") => {
            Ok(Input::Quit)
        }
        [name, key] if name.eq_ignore_ascii_case(b"get") => {
            Ok(Input::Command(Command::Get(std::mem::take(key))))
        }
        [name, key, value] if name.eq_ignore_ascii_case(b"set") => Ok(Input::Command(
            Command::Set(std::mem::take(key), std::mem::take(value)),
        )),
        _ => Err("expected GET key, SET key value, HELP, or QUIT"),
    }
}

fn hex(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn print_reply(output: &mut impl Write, reply: &Reply) -> io::Result<()> {
    let bytes = match reply {
        Reply::Ok => return writeln!(output, "OK"),
        Reply::Bulk(None) => return writeln!(output, "(nil)"),
        Reply::Bulk(Some(bytes)) => bytes.as_slice(),
        Reply::Error(message) => {
            write!(output, "(error) ")?;
            message.as_bytes()
        }
    };
    write!(output, "\"")?;
    for &byte in bytes {
        match byte {
            b'"' => write!(output, "\\\"")?,
            b'\\' => write!(output, "\\\\")?,
            b'\n' => write!(output, "\\n")?,
            b'\r' => write!(output, "\\r")?,
            b'\t' => write!(output, "\\t")?,
            0 => write!(output, "\\0")?,
            0x20..=0x7e => write!(output, "{}", char::from(byte))?,
            _ => write!(output, "\\x{byte:02x}")?,
        }
    }
    writeln!(output, "\"")
}
