use std::io::{self, Read, Write};
use std::net::{Ipv4Addr, Shutdown, TcpListener};
use std::process::{Command, Stdio};
use std::thread;
use std::time::Duration;

#[test]
fn console_preserves_bytes_and_recovers_from_command_errors() -> io::Result<()> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let address = listener.local_addr()?;
    let server = thread::spawn(move || -> io::Result<()> {
        let (mut stream, _) = listener.accept()?;
        stream.set_read_timeout(Some(Duration::from_secs(5)))?;
        let exchanges: &[(&[u8], &[u8])] = &[
            (
                b"*3\r\n$3\r\nSET\r\n$9\r\ntwo words\r\n$5\r\nhi\n\0\xff\r\n",
                b"+OK\r\n",
            ),
            (
                b"*2\r\n$3\r\nGET\r\n$9\r\ntwo words\r\n",
                b"$5\r\nhi\n\0\xff\r\n",
            ),
            (b"*3\r\n$3\r\nSET\r\n$0\r\n\r\n$0\r\n\r\n", b"+OK\r\n"),
            (b"*2\r\n$3\r\nGET\r\n$0\r\n\r\n", b"$0\r\n\r\n"),
            (b"*2\r\n$3\r\nGET\r\n$7\r\nmissing\r\n", b"$-1\r\n"),
            (
                b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n",
                b"-ERR BUSY\r\n",
            ),
            (b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n", b"$4\r\n\x1b\"\\\t\r\n"),
        ];
        for (request, reply) in exchanges {
            let mut received = vec![0; request.len()];
            stream.read_exact(&mut received)?;
            assert_eq!(&received, request);
            stream.write_all(reply)?;
        }
        assert_eq!(
            stream.read(&mut [0])?,
            0,
            "QUIT must not send later commands"
        );
        Ok(())
    });
    let mut child = Command::new(env!("CARGO_BIN_EXE_kv-cli"))
        .arg(format!("--addr={address}"))
        .arg("--timeout-ms=5000")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let input = br#"
SET only
GET a b
SET k "unclosed
SET k "\xQ0"
SET k "\q"
sEt "two words" 'hi\n\0\xff'
GET 'two words'
SET "" ""
GET ""
GET missing
SET k v
GET k
HELP
QUIT
SET ignored value
"#;
    child
        .stdin
        .take()
        .ok_or_else(|| io::Error::other("missing stdin"))?
        .write_all(input)?;
    let output = child.wait_with_output()?;
    server
        .join()
        .map_err(|_| io::Error::other("server thread panicked"))??;
    assert!(output.status.success(), "{:?}", output.stderr);
    let text = String::from_utf8_lossy(&output.stdout);
    assert_eq!(text.matches("(error)").count(), 6);
    assert!(
        text.contains(
            "OK\n\"hi\\n\\0\\xff\"\nOK\n\"\"\n(nil)\n(error) \"ERR BUSY\"\n\"\\x1b\\\"\\\\\\t\"\n"
        ),
        "{text}"
    );
    assert!(text.contains("QUIT or EXIT"));
    assert!(!text.contains("kv>"));
    assert!(output.stderr.is_empty());
    Ok(())
}

#[test]
fn console_stops_on_lost_reply_without_sending_next_command() -> io::Result<()> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let address = listener.local_addr()?;
    let server = thread::spawn(move || -> io::Result<()> {
        let (mut stream, _) = listener.accept()?;
        stream.set_read_timeout(Some(Duration::from_secs(5)))?;
        let mut received = [0; 27];
        stream.read_exact(&mut received)?;
        assert_eq!(&received, b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n");
        stream.write_all(b"+O")?;
        stream.shutdown(Shutdown::Write)?;
        assert_eq!(stream.read(&mut [0])?, 0);
        Ok(())
    });
    let mut child = Command::new(env!("CARGO_BIN_EXE_kv-cli"))
        .args(["--addr", &address.to_string()])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    child
        .stdin
        .take()
        .ok_or_else(|| io::Error::other("missing stdin"))?
        .write_all(b"SET k v\nGET k\n")?;
    let output = child.wait_with_output()?;
    server
        .join()
        .map_err(|_| io::Error::other("server thread panicked"))??;
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(error.contains("console session failed"));
    assert!(error.contains("may have committed"));
    assert!(error.contains("no retry attempted"));
    Ok(())
}

#[test]
fn cli_help_and_invalid_options_do_not_need_a_server() -> io::Result<()> {
    let help = Command::new(env!("CARGO_BIN_EXE_kv-cli"))
        .arg("--help")
        .output()?;
    assert!(help.status.success());
    assert!(String::from_utf8_lossy(&help.stdout).contains("--addr"));
    let version = Command::new(env!("CARGO_BIN_EXE_kv-cli"))
        .arg("--version")
        .output()?;
    assert!(version.status.success());
    assert_eq!(
        String::from_utf8_lossy(&version.stdout).trim(),
        concat!("kv-cli ", env!("CARGO_PKG_VERSION"))
    );
    for args in [
        vec!["--unknown"],
        vec!["--addr"],
        vec!["--addr", "not-an-address"],
        vec!["--timeout-ms"],
        vec!["--timeout-ms", "0"],
        vec!["--timeout-ms", "-1"],
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_kv-cli"))
            .args(args)
            .output()?;
        assert_eq!(output.status.code(), Some(2));
        assert!(!output.stderr.is_empty());
    }
    Ok(())
}
