//! Exploration only: how fast is the engine when called in process, with no
//! sockets? It separates the cost of the map, the byte budget and the writer
//! from the cost of TCP and thread wake-ups. Scratch tool, not repository code.
//!
//!   engine-bench DATA_DIR

use kv_store::{Config, Engine, Key, Store, Value};
use std::{
    ffi::OsString,
    sync::Arc,
    hint::black_box,
    path::Path,
    sync::{
        Barrier,
        atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

fn config(dir: &Path, extra: &[&str]) -> Config {
    let args = [
        OsString::from("kv-server"),
        OsString::from("--data-dir"),
        dir.as_os_str().to_owned(),
    ];
    Config::parse(args.into_iter().chain(extra.iter().map(OsString::from))).unwrap()
}

fn key(i: usize) -> Key {
    Key::new(format!("key:{i:08}").into_bytes()).unwrap()
}

fn populate(store: &Store, keys: usize, value_len: usize) -> Vec<Key> {
    let done = Arc::new(AtomicUsize::new(0));
    let keys_vec: Vec<Key> = (0..keys).map(key).collect();
    let value = vec![b'v'; value_len];
    thread::scope(|scope| {
        for chunk in keys_vec.chunks(keys.div_ceil(16)) {
            let store = store;
            let value = &value;
            let done = Arc::clone(&done);
            scope.spawn(move || {
                for key in chunk {
                    loop {
                        let mut reservation = store.reserve();
                        reservation.add(key.as_bytes().len() + value_len).unwrap();
                        let counter = Arc::clone(&done);
                        match store.try_set(
                            key.clone(),
                            Value::new(value.clone()).unwrap(),
                            reservation,
                            move |result| {
                                assert!(result.is_ok(), "{result:?}");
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
    // Queueing is not completion: wait until the writer has synced every record.
    while done.load(Relaxed) != keys {
        thread::sleep(Duration::from_millis(1));
    }
    keys_vec
}

/// GETs per second with `threads` callers, each blocked between requests like a socket worker.
fn get_bench(store: &Store, keys: &[Key], threads: usize, per_thread: usize) -> f64 {
    let barrier = Barrier::new(threads + 1);
    let start = Instant::now();
    thread::scope(|scope| {
        for _ in 0..threads {
            let store = store;
            let keys = keys;
            let barrier = &barrier;
            scope.spawn(move || {
                let mut state = 0x9e37_79b9_7f4a_7c15u64 ^ (&keys as *const _ as u64);
                barrier.wait();
                for _ in 0..per_thread {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    let lease = store.get(&keys[state as usize % keys.len()]).unwrap();
                    black_box(&lease);
                }
            });
        }
        barrier.wait();
    });
    (threads * per_thread) as f64 / start.elapsed().as_secs_f64()
}

/// SETs per second with `threads` callers that each keep one write in flight.
fn set_bench(store: &Store, keys: &[Key], threads: usize, value_len: usize, seconds: u64) -> f64 {
    let stop = AtomicBool::new(false);
    let done = AtomicUsize::new(0);
    let busy = AtomicUsize::new(0);
    thread::scope(|scope| {
        for t in 0..threads {
            let store = store;
            let keys = keys;
            let stop = &stop;
            let done = &done;
            let busy = &busy;
            scope.spawn(move || {
                let mut state = 0x9e37_79b9_7f4a_7c15u64 ^ (t as u64 + 1).wrapping_mul(0x1234_5678_9abc_def);
                let value = Value::new(vec![b'v'; value_len]).unwrap();
                while !stop.load(Relaxed) {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    let (tx, rx) = mpsc::sync_channel(1);
                    let mut reservation = store.reserve();
                    reservation.add(keys[0].as_bytes().len() + value_len).unwrap();
                    match store.try_set(
                        keys[state as usize % keys.len()].clone(),
                        Value::new(value.as_bytes().to_vec()).unwrap(),
                        reservation,
                        move |result| {
                            let _ = tx.send(result);
                        },
                    ) {
                        Ok(()) => {
                            assert!(rx.recv().unwrap().is_ok());
                            done.fetch_add(1, Relaxed);
                        }
                        Err(kv_store::Rejection::Busy) => {
                            busy.fetch_add(1, Relaxed);
                            thread::yield_now();
                        }
                        Err(error) => panic!("{error}"),
                    }
                }
            });
        }
        thread::sleep(Duration::from_secs(seconds));
        stop.store(true, Relaxed);
    });
    println!("    (queue-full retries answered BUSY: {})", busy.load(Relaxed));
    done.load(Relaxed) as f64 / seconds as f64
}

fn main() {
    let dir = std::env::args().nth(1).expect("DATA_DIR");
    let dir = Path::new(&dir);
    std::fs::create_dir_all(dir).unwrap();
    if std::fs::read_dir(dir).unwrap().next().is_some() {
        panic!("data directory must be empty: {}", dir.display());
    }
    let big = [
        "--queue-capacity",
        "65536",
        "--inflight-bytes",
        "4294967296",
        "--max-connections",
        "1024",
        "--tenant-quota-bytes",
        "4294967296",
        "--node-quota-bytes",
        "4294967296",
    ];
    let engine = Engine::start(config(dir, &big)).unwrap();
    let store = engine.store();

    println!("\n## In-process GET, 16-byte values, random keys over the whole set");
    println!("| live keys | threads | GETs per second | ns per GET (per thread) |");
    println!("| ---: | ---: | ---: | ---: |");
    let mut keys = Vec::new();
    for &population in &[100_000usize, 1_000_000] {
        let start = Instant::now();
        let fresh = populate(&store, population - keys.len(), 16);
        keys.extend(fresh);
        println!("    populated {} keys in {:.2?}", keys.len(), start.elapsed());
        for &threads in &[1usize, 4, 8] {
            // Warm up, then measure three times and keep the best so other orb load shows as a floor.
            let mut best = 0.0f64;
            for _ in 0..3 {
                get_bench(&store, &keys, threads, 20_000);
                best = best.max(get_bench(&store, &keys, threads, 200_000));
            }
            println!("| {population} | {threads} | {:>13.0} | {:>8.0} |", best, threads as f64 * 1e9 / best);
        }
    }

    println!("\n## In-process SET (overwrites of existing keys, 16-byte values), one write in flight per caller");
    println!("| callers | SETs per second | implied records per sync at 410 us |");
    println!("| ---: | ---: | ---: |");
    for &threads in &[1usize, 8, 64, 128] {
        let rate = set_bench(&store, &keys[..100_000.min(keys.len())], threads, 16, 3);
        println!("| {threads} | {rate:>13.0} | {:>8.1} |", rate * 410e-6);
    }

    println!("\n## In-process SET with 256 KiB values, 8 callers (checksum and copy work instead of map work)");
    let rate = set_bench(&store, &keys[..1000], 8, 256 << 10, 4);
    println!("| 8 | {rate:>13.0} | {:>8.1} | {:.1} MiB/s |", rate * 410e-6, rate * 256.0 / 1024.0);

    store.stop_admission();
    drop(store);
    engine.stop().unwrap();
}
