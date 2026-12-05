#![forbid(unsafe_code)]

use kv_protocol::{FrameError, FrameReader, OwnedRequest, OwnedResponse, Request, Response};

fn feed(reader: &mut FrameReader, bytes: &[u8]) -> Result<bool, FrameError> {
    let mut done = false;
    for &byte in bytes {
        let (consumed, step) = reader.feed(&[byte], |_| Ok(()))?;
        assert_eq!(consumed, 1);
        done = step;
    }
    Ok(done)
}

#[test]
fn binary_messages_match_resp2_layout() -> Result<(), Box<dyn std::error::Error>> {
    let request = Request::Set(b"k", b"\xff\0\r\n");
    let fixture = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$4\r\n\xff\0\r\n\r\n";
    assert_eq!(request.encode()?, fixture);
    let mut reader = FrameReader::for_request(fixture.len());
    assert!(feed(&mut reader, fixture)?);
    assert_eq!(
        reader.into_request()?,
        OwnedRequest::Set(b"k".to_vec(), b"\xff\0\r\n".to_vec())
    );
    assert_eq!(
        Request::Get(b"").encode()?,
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
        assert_eq!(reply.encode()?, expected);
        assert_eq!(reply.encoded_len()?, expected.len());
        let mut reader = FrameReader::for_response(expected.len());
        assert!(feed(&mut reader, expected)?);
        let expected_owned = match reply {
            Response::Ok => OwnedResponse::Ok,
            Response::Value(v) => OwnedResponse::Value(v.map(<[u8]>::to_vec)),
            Response::Error(e) => OwnedResponse::Error(e.to_owned()),
        };
        assert_eq!(reader.into_response()?, expected_owned);
    }
    for len in [9, 10, 99, 100] {
        let payload = vec![255; len];
        let expected = [
            format!("*2\r\n$3\r\nGET\r\n${len}\r\n").as_bytes(),
            &payload,
            b"\r\n",
        ]
        .concat();
        assert_eq!(Request::Get(&payload).encode()?, expected);
        let mut reader = FrameReader::for_request(expected.len());
        assert!(feed(&mut reader, &expected)?);
        assert_eq!(reader.into_request()?, OwnedRequest::Get(payload));
        let mut short = FrameReader::for_request(expected.len() - 1);
        assert_eq!(feed(&mut short, &expected), Err(FrameError::TooLarge));
    }
    for count in [8, 9] {
        let bytes = format!("*{count}\r\n{}", "$0\r\n\r\n".repeat(count));
        let mut reader = FrameReader::for_request(1024);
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
        let mut reader = FrameReader::for_request(1024);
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
fn command_names_are_case_insensitive() -> Result<(), Box<dyn std::error::Error>> {
    for (command, fixture) in [
        (
            Request::Get(b"xy"),
            b"*2\r\n$3\r\nGET\r\n$2\r\nxy\r\n".as_slice(),
        ),
        (
            Request::Set(b"a", b"bc"),
            b"*3\r\n$3\r\nSET\r\n$1\r\na\r\n$2\r\nbc\r\n",
        ),
    ] {
        assert_eq!(command.encode()?, fixture);
        assert_eq!(command.encoded_len()?, fixture.len());
        let mut reader = FrameReader::for_request(1024);
        assert!(feed(&mut reader, &fixture.to_ascii_lowercase())?);
        let expected_owned = match command {
            Request::Get(k) => OwnedRequest::Get(k.to_vec()),
            Request::Set(k, v) => OwnedRequest::Set(k.to_vec(), v.to_vec()),
        };
        assert_eq!(reader.into_request()?, expected_owned);
    }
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
        let mut reader = FrameReader::for_request(1024);
        assert!(feed(&mut reader, bytes)?);
        assert_eq!(reader.into_request(), Err(FrameError::Invalid));
    }
    for bytes in [
        b"+PONG\r\n".as_slice(),
        b"+ok\r\n",
        b"+VALUE\r\n",
        b"-\xff\r\n",
    ] {
        let mut reader = FrameReader::for_response(1024);
        assert!(feed(&mut reader, bytes)?);
        assert_eq!(reader.into_response(), Err(FrameError::Invalid));
    }
    let mut partial = FrameReader::for_request(1024);
    assert!(!feed(&mut partial, b"*2\r\n$3\r\nGET\r\n$1\r\nx\r")?);
    assert_eq!(partial.into_request(), Err(FrameError::Invalid));
    for text in ["ERR\r\n+OK", "ERR\nBUSY", "ERR\rBUSY", &"x".repeat(62)] {
        assert!(Response::Error(text).encode().is_err());
    }
    let text = "x".repeat(61);
    let bytes = Response::Error(&text).encode()?;
    let mut reader = FrameReader::for_response(64);
    assert!(feed(&mut reader, &bytes)?);
    assert_eq!(reader.into_response()?, OwnedResponse::Error(text));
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
        let mut reader = FrameReader::for_request(1024);
        assert!(feed(&mut reader, bytes).is_err(), "{bytes:?}");
    }
    let mut reader = FrameReader::for_request(1024);
    assert!(feed(&mut reader, b"*1\r\n").is_ok());
    assert_eq!(
        reader.feed(b"$100\r\n", |_| Err(FrameError::Busy)),
        Err(FrameError::Busy)
    );

    let mut pipelined = FrameReader::for_request(1024);
    let two_frames = b"*2\r\n$3\r\nGET\r\n$1\r\na\r\n*2\r\n$3\r\nGET\r\n$1\r\nb\r\n";
    let (consumed, done) = pipelined.feed(two_frames, |_| Ok(())).unwrap_or((0, false));
    assert!(done);
    assert_eq!(consumed, 20);
    assert_eq!(
        pipelined.into_request(),
        Ok(OwnedRequest::Get(b"a".to_vec()))
    );
}
