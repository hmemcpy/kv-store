//! Exploration only: how much memory does one small entry take in the store's
//! index? It loads keys through the real engine and reads the process's
//! resident memory before and after. Scratch tool, not repository code.
//!
//!   memory-bench DATA_DIR ENTRIES VALUE_BYTES

use kv_store::{Config, Engine, Key, Store, Value};
use std::{
    ffi::OsString,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    thread,
    time::{Duration, Instant},
};

fn resident_bytes() -> usize {
    let statm = std::fs::read_to_string("/proc/self/statm").unwrap();
    let pages: usize = statm.split_whitespace().nth(1).unwrap().parse().unwrap();
    pages * 4096
}

fn populate(store: &Store, keys: usize, value_len: usize) {
    let done = Arc::new(AtomicUsize::new(0));
    let value = vec![b'v'; value_len];
    thread::scope(|scope| {
        for chunk in 0..16 {
            let store = store;
            let value = &value;
            let done = Arc::clone(&done);
            scope.spawn(move || {
                for i in (chunk..keys).step_by(16) {
                    loop {
                        let key = Key::new(format!("key:{i:08}").into_bytes()).unwrap();
                        let mut reservation = store.reserve();
                        reservation.add(key.as_bytes().len() + value_len).unwrap();
                        let counter = Arc::clone(&done);
                        match store.try_set(
                            key,
                            Value::new(value.clone()).unwrap(),
                            reservation,
                            move |result| {
                                assert!(result.is_ok());
                                counter.fetch_add(1, Relaxed);
                            },
                        ) {
                            Ok(()) => break,
                            Err(kv_store::Rejection::Busy) => thread::yield_now(),
                            Err(error) => panic!("{error}"),
                        }
                    }
                }
            });
        }
    });
    while done.load(Relaxed) != keys {
        thread::sleep(Duration::from_millis(1));
    }
}

fn main() {
    let dir = std::env::args().nth(1).expect("DATA_DIR");
    let entries: usize = std::env::args().nth(2).unwrap().parse().unwrap();
    let value_bytes: usize = std::env::args().nth(3).unwrap().parse().unwrap();
    let dir = Path::new(&dir);
    std::fs::create_dir_all(dir).unwrap();
    if std::fs::read_dir(dir).unwrap().next().is_some() {
        panic!("data directory must be empty");
    }
    let args = [
        OsString::from("kv-server"),
        OsString::from("--data-dir"),
        dir.as_os_str().to_owned(),
        OsString::from("--queue-capacity"),
        OsString::from("65536"),
        OsString::from("--inflight-bytes"),
        OsString::from("4294967296"),
        OsString::from("--tenant-quota-bytes"),
        OsString::from("4294967296"),
        OsString::from("--node-quota-bytes"),
        OsString::from("4294967296"),
    ];
    let engine = Engine::start(Config::parse(args).unwrap()).unwrap();
    let store = engine.store();

    // Load half first so the second half measures growth of an already large table.
    let before = resident_bytes();
    let start = Instant::now();
    populate(&store, entries / 2, value_bytes);
    let middle = resident_bytes();
    populate(&store, entries, value_bytes);
    let after = resident_bytes();
    let per_entry = (after - middle) as f64 / (entries / 2) as f64;
    println!(
        "| {entries} | {} B | {} B | {:.0} B | {:.1}x | {:.2?} |",
        12 + value_bytes,
        12 + value_bytes,
        per_entry,
        per_entry / (12 + value_bytes) as f64,
        start.elapsed(),
    );
    store.stop_admission();
    drop(store);
    engine.stop().unwrap();
}
