use super::run;
use kv_client::{Client, Command};
use std::io::{Read, Write};
use std::net::{Ipv4Addr, Shutdown, TcpListener};
use std::time::Duration;

#[test]
fn interactive_console_reconnects_for_next_command_without_replaying() -> anyhow::Result<()> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let address = listener.local_addr()?;
    let timeout = Duration::from_secs(5);
    let client = Client::connect(address, timeout)?;
    let (mut first, _) = listener.accept()?;
    first.set_read_timeout(Some(timeout))?;
    first.write_all(b"+O")?;
    first.shutdown(Shutdown::Write)?;

    let mut attempts = 0;
    let mut servers = Vec::new();
    let connect = || {
        attempts += 1;
        if attempts == 1 {
            anyhow::bail!("could not connect");
        }

        let client = Client::connect(address, timeout)?;
        let (mut server, _) = listener.accept()?;
        server.set_read_timeout(Some(timeout))?;
        if attempts == 3 {
            server.write_all(b"$-1\r\n")?;
        }
        server.shutdown(Shutdown::Write)?;
        servers.push(server);
        Ok(client)
    };

    let mut output = Vec::new();
    run(
        client,
        connect,
        &b"SET k v\nHELP\ninvalid\nSET skipped v\nGET lost\nGET recovered\nQUIT\n"[..],
        &mut output,
        true,
    )?;
    assert_eq!(attempts, 3);

    let expected = [
        Command::Set(b"k".to_vec(), b"v".to_vec()),
        Command::Get(b"lost".to_vec()),
        Command::Get(b"recovered".to_vec()),
    ];
    for (mut server, expected) in std::iter::once(first).chain(servers).zip(expected) {
        let mut received = Vec::new();
        server.read_to_end(&mut received)?;
        assert_eq!(received, expected.encode()?);
    }

    let output = String::from_utf8(output)?;
    assert_eq!(output.matches("may have committed").count(), 1, "{output}");
    assert!(
        output.contains("could not connect. Command was not sent."),
        "{output}"
    );
    assert!(output.contains("before GET returned a reply"), "{output}");
    assert!(
        output.contains("kv (disconnected)> (nil)\nkv> "),
        "{output}"
    );
    Ok(())
}
