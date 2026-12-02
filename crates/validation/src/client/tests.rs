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
