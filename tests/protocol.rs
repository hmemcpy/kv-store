#![forbid(unsafe_code)]

use kv_protocol::{FrameError, FrameReader, Request, Response, encode, encoded_len};

fn feed(reader: &mut FrameReader, bytes: &[u8]) -> Result<bool, FrameError> {
    let mut done = false;
    for &byte in bytes {
        reader.read_target()[0] = byte;
        done = reader.advance(1, |_| Ok(()))?;
    }
    Ok(done)
}

#[test]
fn binary_messages_match_resp2_layout() -> Result<(), Box<dyn std::error::Error>> {
    let request = Request::Set(b"k", b"\xff\0\r\n");
    let fixture = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$4\r\n\xff\0\r\n\r\n";
    assert_eq!(encode(&request)?, fixture);
    let mut reader = FrameReader::new(true, fixture.len());
    assert!(feed(&mut reader, fixture)?);
    assert_eq!(reader.decode::<Request>()?, request);
    assert_eq!(
        encode(&Request::Get(b""))?,
        b"*2\r\n$3\r\nGET\r\n$0\r\n\r\n"
    );
    for (reply, expected) in [
        (Response::Ok, b"+OK\r\n".as_slice()),
        (Response::Value(None), b"$-1\r\n"),
        (Response::Value(Some(b"")), b"$0\r\n\r\n"),
        (
            Response::Value(Some(b"\xff\0\r\n")),
            b"$4\r\n\xff\0\r\n\r\n",
        ),
        (Response::Error("ERR BUSY"), b"-ERR BUSY\r\n"),
    ] {
        assert_eq!(encode(&reply)?, expected);
        assert_eq!(encoded_len(&reply)?, expected.len());
        let mut reader = FrameReader::new(false, expected.len());
        assert!(feed(&mut reader, expected)?);
        assert_eq!(reader.decode::<Response>()?, reply);
    }
    for len in [9, 10, 99, 100] {
        let payload = vec![255; len];
        let expected = [
            format!("*2\r\n$3\r\nGET\r\n${len}\r\n").as_bytes(),
            &payload,
            b"\r\n",
        ]
        .concat();
        assert_eq!(encode(&Request::Get(&payload))?, expected);
        let mut reader = FrameReader::new(true, expected.len());
        assert!(feed(&mut reader, &expected)?);
        assert_eq!(reader.decode::<Request>()?, Request::Get(&payload));
        let mut short = FrameReader::new(true, expected.len() - 1);
        assert_eq!(feed(&mut short, &expected), Err(FrameError::TooLarge));
    }
    for count in [8, 9] {
        let bytes = format!("*{count}\r\n{}", "$0\r\n\r\n".repeat(count));
        let mut reader = FrameReader::new(true, 1024);
        assert_eq!(
            feed(&mut reader, bytes.as_bytes()),
            if count == 8 {
                Ok(true)
            } else {
                Err(FrameError::TooLarge)
            }
        );
    }
    for size in [64, 65] {
        let bytes = format!("*1\r\n${}\r\n\r\n", "0".repeat(size - 3));
        let mut reader = FrameReader::new(true, 1024);
        assert_eq!(
            feed(&mut reader, bytes.as_bytes()),
            if size == 64 {
                Ok(true)
            } else {
                Err(FrameError::TooLarge)
            }
        );
    }
    Ok(())
}

#[test]
fn serde_derives_define_command_names_and_arguments() -> Result<(), Box<dyn std::error::Error>> {
    #[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
    enum Commands<'a> {
        #[serde(rename = "GET")]
        Lookup(#[serde(borrow, with = "serde_bytes")] &'a [u8]),
        #[serde(rename = "SET")]
        Replace(
            #[serde(borrow, with = "serde_bytes")] &'a [u8],
            #[serde(borrow, with = "serde_bytes")] &'a [u8],
        ),
    }
    for (command, fixture) in [
        (
            Commands::Lookup(b"xy"),
            b"*2\r\n$3\r\nGET\r\n$2\r\nxy\r\n".as_slice(),
        ),
        (
            Commands::Replace(b"a", b"bc"),
            b"*3\r\n$3\r\nSET\r\n$1\r\na\r\n$2\r\nbc\r\n",
        ),
    ] {
        assert_eq!(encode(&command)?, fixture);
        assert_eq!(encoded_len(&command)?, fixture.len());
        let mut reader = FrameReader::new(true, 1024);
        assert!(feed(&mut reader, &fixture.to_ascii_lowercase())?);
        assert_eq!(reader.decode::<Commands>()?, command);
    }
    assert!(encode(&42u64).is_err());
    assert!(encode(&vec![1u8, 2]).is_err());
    Ok(())
}

#[test]
fn invalid_message_shapes_and_error_lines_are_rejected() -> Result<(), Box<dyn std::error::Error>> {
    for bytes in [
        b"*0\r\n".as_slice(),
        b"*1\r\n$4\r\nPING\r\n",
        b"*1\r\n$3\r\nGET\r\n",
        b"*3\r\n$3\r\nGET\r\n$1\r\na\r\n$1\r\nb\r\n",
        b"*2\r\n$3\r\nSET\r\n$1\r\na\r\n",
        b"*4\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n",
    ] {
        let mut reader = FrameReader::new(true, 1024);
        assert!(feed(&mut reader, bytes)?);
        assert_eq!(reader.decode::<Request>(), Err(FrameError::Invalid));
    }
    for bytes in [
        b"+PONG\r\n".as_slice(),
        b"+ok\r\n",
        b"+VALUE\r\n",
        b"-\xff\r\n",
    ] {
        let mut reader = FrameReader::new(false, 1024);
        assert!(feed(&mut reader, bytes)?);
        assert_eq!(reader.decode::<Response>(), Err(FrameError::Invalid));
    }
    let mut partial = FrameReader::new(true, 1024);
    assert!(!feed(&mut partial, b"*2\r\n$3\r\nGET\r\n$1\r\nx\r")?);
    assert_eq!(partial.decode::<Request>(), Err(FrameError::Invalid));
    for text in ["ERR\r\n+OK", "ERR\nBUSY", "ERR\rBUSY", &"x".repeat(62)] {
        assert!(encode(&Response::Error(text)).is_err());
    }
    let text = "x".repeat(61);
    let bytes = encode(&Response::Error(&text))?;
    let mut reader = FrameReader::new(false, 64);
    assert!(feed(&mut reader, &bytes)?);
    assert_eq!(reader.decode::<Response>()?, Response::Error(&text));
    Ok(())
}

#[test]
fn unsafe_shapes_and_lengths_are_rejected_before_body_allocation() {
    for bytes in [
        b"*2\n".as_slice(),
        b"*2\rx",
        b"*1\r\n*1\r\n",
        b"*1\r\n$-1\r\n",
        b"*1\r\n$1\r\nx!!",
        b"*1000000000\r\n",
        b"*1\r\n$184467440737095516160\r\n",
        b"*1\r\n$1000000000\r\n",
    ] {
        let mut reader = FrameReader::new(true, 1024);
        assert!(feed(&mut reader, bytes).is_err(), "{bytes:?}");
    }
    let mut reader = FrameReader::new(true, 1024);
    assert!(feed(&mut reader, b"*1\r\n").is_ok());
    for byte in b"$100\r" {
        reader.read_target()[0] = *byte;
        assert!(reader.advance(1, |_| Ok(())).is_ok());
    }
    reader.read_target()[0] = b'\n';
    assert_eq!(
        reader.advance(1, |_| Err(FrameError::Busy)),
        Err(FrameError::Busy)
    );
}
