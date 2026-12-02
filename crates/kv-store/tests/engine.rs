#![forbid(unsafe_code)]

use kv_store::{Config, Engine, Key, Rejection, RequestId, Store, Value};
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
    let args = [OsString::from("--data-dir"), path.into()];
    Ok(Config::parse(
        args.into_iter().chain(extra.iter().map(OsString::from)),
    )?)
}

#[test]
fn existing_lock_without_manifest_is_not_an_empty_directory() -> Result<()> {
    let stale = DataDir::new()?;
    fs::File::create(stale.0.join("LOCK"))?;
    let Err(error) = Engine::start(config(&stale.0, &[])?) else {
        panic!("a pre-existing LOCK must not initialize a store without a manifest");
    };
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    assert!(!stale.0.join("MANIFEST").exists());

    let empty = DataDir::new()?;
    let engine = Engine::start(config(&empty.0, &[])?)?;
    assert!(empty.0.join("MANIFEST").is_file());
    assert!(Engine::start(config(&empty.0, &[])?).is_err());
    engine.stop()?;
    Engine::start(config(&empty.0, &[])?)?.stop()?;
    Ok(())
}

fn put(store: &Store, request: u64, bytes: &[u8]) -> Result<()> {
    let key = Key::new(vec![0])?;
    let value = Value::new(bytes.to_vec())?;
    let mut reservation = store.reserve();
    reservation.add(1 + bytes.len())?;
    let (tx, rx) = mpsc::sync_channel(1);
    store.try_set(
        RequestId {
            connection: 1,
            request,
        },
        key,
        value,
        reservation,
        move |result| {
            let _ = tx.send(result);
        },
    )?;
    rx.recv_timeout(Duration::from_secs(3))??;
    Ok(())
}

#[test]
fn read_leases_keep_old_bytes_charged_until_released() -> Result<()> {
    let data = DataDir::new()?;
    let engine = Engine::start(config(&data.0, &["--inflight-bytes", "12"])?)?;
    let store = engine.store();
    let key = Key::new(vec![0])?;
    put(&store, 1, b"old\0!")?;
    let old = store.get(&key)?.ok_or("missing first value")?;
    put(&store, 2, b"new\r\n!")?;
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
