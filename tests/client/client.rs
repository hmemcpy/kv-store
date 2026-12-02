use kv_client::{Client, Command, Reply};
use std::io::{self, Read, Write};
use std::net::TcpListener;
use std::time::Duration;

#[test]
fn loopback_client_preserves_binary_and_pipelined_replies() -> io::Result<()> {
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))?;
    let mut client = Client::connect(listener.local_addr()?, Duration::from_secs(1))?;
    let (mut peer, _) = listener.accept()?;
    peer.set_read_timeout(Some(Duration::from_secs(1)))?;
    peer.set_write_timeout(Some(Duration::from_secs(1)))?;
    let command = Command::Set(b"\0\xff".to_vec(), b"a\r\nb".to_vec());
    let expected = b"*3\r\n$3\r\nSET\r\n$2\r\n\0\xff\r\n$4\r\na\r\nb\r\n";
    client.send(&command.encode()?)?;
    let mut bytes = [0; 31];
    peer.read_exact(&mut bytes[..expected.len()])?;
    assert_eq!(&bytes[..expected.len()], expected);
    peer.write_all(b"+OK\r\n$0\r\n\r\n$-1\r\n$4\r\n\0\xff\r\n\r\n-ERR BUSY\r\n$9\n+OK\r\n")?;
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
    // The buffered OK after a bad frame must never become another request's reply.
    assert!(matches!(client.read_reply(), Err(e) if e.kind() == io::ErrorKind::NotConnected));
    assert!(matches!(client.set(b"k", b"v"), Err(e) if e.kind() == io::ErrorKind::NotConnected));
    Ok(())
}

#[test]
fn incomplete_reply_timeout_requires_a_new_connection() -> io::Result<()> {
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))?;
    let mut client = Client::connect(listener.local_addr()?, Duration::from_millis(30))?;
    let (mut peer, _) = listener.accept()?;
    peer.write_all(b"$5\r\nhe")?;
    assert!(
        matches!(client.read_reply(), Err(e) if matches!(e.kind(), io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock))
    );
    assert!(matches!(client.read_reply(), Err(e) if e.kind() == io::ErrorKind::NotConnected));
    Ok(())
}

#[test]
fn reply_limits_and_timeouts_are_checked() -> io::Result<()> {
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))?;
    for timeout in [Duration::ZERO, Duration::MAX] {
        assert!(
            matches!(Client::connect(listener.local_addr()?, timeout), Err(e) if e.kind() == io::ErrorKind::InvalidInput)
        );
    }
    for reply in [b"$67108865\r\n".as_slice(), b"$-2\r\n", b"$1\r\nx!!"] {
        let mut client = Client::connect(listener.local_addr()?, Duration::from_secs(1))?;
        let (mut peer, _) = listener.accept()?;
        peer.write_all(reply)?;
        assert!(matches!(client.read_reply(), Err(e) if e.kind() == io::ErrorKind::InvalidData));
    }
    Ok(())
}
