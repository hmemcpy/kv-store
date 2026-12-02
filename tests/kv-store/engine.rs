#![forbid(unsafe_code)]

use clap::Parser;
use kv_store::{Config, Engine, Key, Rejection, Store, Value};
use std::{
    ffi::OsString,
    fs,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering::Relaxed},
        mpsc,
    },
    time::Duration,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

struct DataDir(PathBuf);

impl DataDir {
    fn new() -> Result<Self> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        loop {
            let path = std::env::temp_dir().join(format!(
                "kv-engine-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Relaxed)
            ));
            match fs::create_dir(&path) {
                Ok(()) => return Ok(Self(path)),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(e.into()),
            }
        }
    }
}

impl Drop for DataDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn config(path: &Path, extra: &[&str]) -> Result<Config> {
    let args = [
        OsString::from("kv-server"),
        OsString::from("--data-dir"),
        path.into(),
    ];
    Ok(Config::parse(
        args.into_iter().chain(extra.iter().map(OsString::from)),
    )?)
}

#[test]
fn invalid_library_config_does_not_create_storage() -> Result<()> {
    for option in ["--max-key-bytes=1048577", "--bind=0.0.0.0:0"] {
        let data = DataDir::new()?;
        let config = Config::try_parse_from([
            OsString::from("kv-server"),
            OsString::from("--data-dir"),
            data.0.clone().into(),
            option.into(),
        ])?;
        let Err(error) = Engine::start(config.clone()) else {
            panic!("engine accepted invalid config");
        };
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
        let error = kv_store::run(config)
            .err()
            .ok_or("server accepted invalid config")?;
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
        assert!(fs::read_dir(&data.0)?.next().is_none());
    }
    Ok(())
}

#[test]
fn existing_lock_without_log_is_not_an_empty_directory() -> Result<()> {
    let stale = DataDir::new()?;
    fs::File::create(stale.0.join("LOCK"))?;
    let Err(error) = Engine::start(config(&stale.0, &[])?) else {
        panic!("a pre-existing LOCK must not initialize a store without a log");
    };
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    assert!(!stale.0.join("append.aof").exists());

    let empty = DataDir::new()?;
    let engine = Engine::start(config(&empty.0, &[])?)?;
    assert!(empty.0.join("append.aof").is_file());
    assert!(Engine::start(config(&empty.0, &[])?).is_err());
    engine.stop()?;
    Engine::start(config(&empty.0, &[])?)?.stop()?;
    Ok(())
}

fn put(store: &Store, bytes: &[u8]) -> Result<()> {
    let key = Key::new(vec![0])?;
    let value = Value::new(bytes.to_vec())?;
    let mut reservation = store.reserve();
    reservation.add(1 + bytes.len())?;
    let (tx, rx) = mpsc::sync_channel(1);
    store.try_set(key, value, reservation, move |result| {
        let _ = tx.send(result);
    })?;
    rx.recv_timeout(Duration::from_secs(3))??;
    Ok(())
}

#[test]
fn read_leases_keep_old_bytes_charged_until_released() -> Result<()> {
    let data = DataDir::new()?;
    let engine = Engine::start(config(&data.0, &["--inflight-bytes", "12"])?)?;
    let store = engine.store();
    let key = Key::new(vec![0])?;
    put(&store, b"old\0!")?;
    let old = store.get(&key)?.ok_or("missing first value")?;
    put(&store, b"new\r\n!")?;
    let current = store.get(&key)?.ok_or("missing replacement")?;
    assert_eq!(old.as_bytes(), b"old\0!");
    assert_eq!(current.as_bytes(), b"new\r\n!");
    let mut admission = store.reserve();
    assert_eq!(admission.add(2), Err(Rejection::Busy));
    drop(old);
    admission.add(2)?;
    drop((current, admission));
    engine.stop().map_err(Into::into)
}

#[test]
fn decoders_share_the_byte_budget_and_release_incomplete_uploads() -> Result<()> {
    let data = DataDir::new()?;
    let engine = Engine::start(config(&data.0, &["--inflight-bytes", "64"])?)?;
    let store = engine.store();
    let mut held = store.decoder();
    for &byte in b"*1\r\n$53\r\n" {
        held.read_target()[0] = byte;
        assert!(held.advance(1)?.is_none());
    }
    assert_eq!(held.read_target().len(), 55);
    assert_eq!(store.reserve().add(1), Err(Rejection::Busy));
    let mut other = store.decoder();
    let mut failure = None;
    for &byte in b"*1\r\n" {
        other.read_target()[0] = byte;
        match other.advance(1) {
            Ok(None) => {}
            Ok(Some(_)) => panic!("second decoder bypassed the global byte budget"),
            Err(error) => {
                failure = Some(error);
                break;
            }
        }
    }
    let error = failure.ok_or("second decoder should reject before its body")?;
    assert_eq!(error.reason, Rejection::Busy);
    assert!(error.close);
    drop((held, other));
    store.reserve().add(64)?;
    assert!(store.get(&Key::new(b"a".to_vec())?)?.is_none());

    let frame = kv_protocol::encode(&kv_protocol::Request::Set(b"a", &[b'x'; 18]))?;
    for end in 0..=frame.len() {
        let mut decoder = store.decoder();
        let mut command = None;
        for (offset, &byte) in frame[..end].iter().enumerate() {
            decoder.read_target()[0] = byte;
            command = decoder.advance(1)?;
            assert_eq!(command.is_some(), offset + 1 == frame.len());
        }
        assert_eq!(decoder.eof().is_some(), end > 0 && end < frame.len());
        if end == frame.len() {
            assert_eq!(
                command,
                Some(kv_store::Command::Set {
                    key: Key::new(b"a".to_vec())?,
                    value: Value::new(vec![b'x'; 18])?,
                })
            );
            assert_eq!(store.reserve().add(1), Err(Rejection::Busy));
            let reservation = decoder.into_reservation();
            let mut spare = store.reserve();
            spare.add(45)?;
            assert_eq!(spare.add(1), Err(Rejection::Busy));
            drop((command, reservation, spare));
        }
    }
    store.reserve().add(64)?;
    engine.stop()?;
    Ok(())
}

#[test]
fn shutdown_drains_accepted_writes_with_bounded_batches() -> Result<()> {
    let data = DataDir::new()?;
    let engine = Engine::start(config(
        &data.0,
        &[
            "--max-key-bytes",
            "1",
            "--max-value-bytes",
            "39",
            "--batch-bytes",
            "64",
        ],
    )?)?;
    let store = engine.store();
    let (tx, rx) = mpsc::channel();
    let values: Vec<_> = (0..100u8)
        .map(|i| vec![i; usize::from(i % 39) + 1])
        .collect();
    for (i, bytes) in values.iter().enumerate() {
        let key = Key::new(vec![u8::try_from(i)?])?;
        let value = Value::new(bytes.clone())?;
        let mut reservation = store.reserve();
        reservation.add(1 + bytes.len())?;
        let tx = tx.clone();
        store.try_set(key, value, reservation, move |result| {
            let _ = tx.send(result);
        })?;
    }
    drop(tx);
    engine.stop()?;
    for _ in &values {
        rx.recv_timeout(Duration::from_secs(3))??;
    }
    assert!(matches!(
        rx.try_recv(),
        Err(mpsc::TryRecvError::Disconnected)
    ));
    let encoded: usize = values.iter().map(|value| 24 + 1 + value.len()).sum();
    assert_eq!(
        fs::metadata(data.0.join("append.aof"))?.len(),
        encoded as u64
    );
    let mut reservation = store.reserve();
    reservation.add(1)?;
    assert_eq!(
        store.try_set(
            Key::new(vec![255])?,
            Value::new(vec![])?,
            reservation,
            |_| {}
        ),
        Err(Rejection::WritesUnavailable)
    );
    let recovered = Engine::start(config(&data.0, &[])?)?;
    for (i, bytes) in values.iter().enumerate() {
        let key = Key::new(vec![u8::try_from(i)?])?;
        assert_eq!(
            recovered
                .store()
                .get(&key)?
                .ok_or("accepted write missing")?
                .as_bytes(),
            bytes
        );
    }
    assert!(recovered.store().get(&Key::new(vec![255])?)?.is_none());
    recovered.stop()?;
    Ok(())
}
