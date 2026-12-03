//! Exploration only: how long does startup replay take on a log of small records
//! and on a log of large ones, and how much of that is the checksum?
//!
//!   replay-bench DATA_DIR fill ENTRIES VALUE_BYTES   writes the log through the real engine
//!   replay-bench DATA_DIR replay                      replays append.aof with each checksum
//!
//! The replay loop is a copy of `format::read_record` and `Recovered::apply` in
//! crates/kv-store/src, with the checksum swapped per pass. Scratch tool, not
//! repository code.
use kv_store::{Config, Engine, Key, Value};
use std::{
    collections::HashMap,
    ffi::OsString,
    fs::File,
    io::{BufReader, Read},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    thread,
    time::{Duration, Instant},
};

const LENGTH_HEADER: usize = 16;
const CHECKSUM: usize = 4;
const RECORD_HEADER: usize = LENGTH_HEADER + CHECKSUM;
const RECORD_OVERHEAD: usize = 24;
const MAX_KEY: usize = 1 << 20;
const MAX_VALUE: usize = 64 << 20;

type Digest = fn(&[&[u8]]) -> u32;

/// The store's checksum today, copied from crates/kv-store/src/format.rs.
fn bytewise(parts: &[&[u8]]) -> u32 {
    const fn table() -> [u32; 256] {
        let mut table = [0; 256];
        let mut i = 0;
        while i < table.len() {
            let mut val = i as u32;
            let mut bit = 0;
            while bit < 8 {
                val = (val >> 1) ^ (0x82f63b78 & 0u32.wrapping_sub(val & 1));
                bit += 1;
            }
            table[i] = val;
            i += 1;
        }
        table
    }
    const TABLE: [u32; 256] = table();
    let mut state = !0u32;
    for part in parts {
        for &byte in *part {
            state = TABLE[usize::from((state as u8) ^ byte)] ^ (state >> 8);
        }
    }
    !state
}

/// The same checksum eight bytes at a time, in safe Rust with no dependency.
fn slicing8(parts: &[&[u8]]) -> u32 {
    use std::sync::OnceLock;
    fn tables() -> &'static [[u32; 256]; 8] {
        static TABLES: OnceLock<[[u32; 256]; 8]> = OnceLock::new();
        TABLES.get_or_init(|| {
            let mut t = [[0u32; 256]; 8];
            for i in 0..256 {
                let mut val = i as u32;
                for _ in 0..8 {
                    val = (val >> 1) ^ (0x82f63b78 & 0u32.wrapping_sub(val & 1));
                }
                t[0][i] = val;
            }
            for k in 1..8 {
                for i in 0..256 {
                    let prev = t[k - 1][i];
                    t[k][i] = (prev >> 8) ^ t[0][(prev & 0xff) as usize];
                }
            }
            t
        })
    }
    let t = tables();
    let mut state = !0u32;
    for part in parts {
        let mut chunks = part.chunks_exact(8);
        for chunk in &mut chunks {
            let word = u64::from_le_bytes(chunk.try_into().unwrap()) ^ state as u64;
            state = t[7][(word & 0xff) as usize]
                ^ t[6][((word >> 8) & 0xff) as usize]
                ^ t[5][((word >> 16) & 0xff) as usize]
                ^ t[4][((word >> 24) & 0xff) as usize]
                ^ t[3][((word >> 32) & 0xff) as usize]
                ^ t[2][((word >> 40) & 0xff) as usize]
                ^ t[1][((word >> 48) & 0xff) as usize]
                ^ t[0][((word >> 56) & 0xff) as usize];
        }
        for &byte in chunks.remainder() {
            state = t[0][usize::from((state as u8) ^ byte)] ^ (state >> 8);
        }
    }
    !state
}

fn instruction(parts: &[&[u8]]) -> u32 {
    let mut state = 0u32;
    for part in parts {
        state = crc32c::crc32c_append(state, part);
    }
    state
}

fn none(_: &[&[u8]]) -> u32 {
    0
}

fn buffer(len: usize) -> Vec<u8> {
    let mut out = Vec::new();
    out.try_reserve_exact(len).unwrap();
    out.resize(len, 0);
    out
}

/// A copy of `format::read_record`. `check` is the checksum; with `none` the
/// stored checksums are still read but not compared, which gives the floor.
fn read_record(input: &mut impl Read, remaining: u64, check: Digest) -> Option<(Key, Value)> {
    if remaining < RECORD_HEADER as u64 {
        return None;
    }
    let mut header = [0u8; RECORD_HEADER];
    input.read_exact(&mut header).unwrap();
    let at = |offset: usize| u32::from_le_bytes(header[offset..offset + 4].try_into().unwrap());
    if !ptr_eq(check, none) && check(&[&header[..LENGTH_HEADER]]) != at(LENGTH_HEADER) {
        panic!("bad record header checksum");
    }
    let key_len = at(8) as usize;
    let value_len = at(12) as usize;
    if key_len > MAX_KEY || value_len > MAX_VALUE {
        panic!("record lengths exceed format limits");
    }
    let encoded = RECORD_OVERHEAD + key_len + value_len;
    if remaining < encoded as u64 {
        return None;
    }
    let mut key = buffer(key_len);
    let mut value = buffer(value_len);
    input.read_exact(&mut key).unwrap();
    input.read_exact(&mut value).unwrap();
    let mut checksum = [0u8; CHECKSUM];
    input.read_exact(&mut checksum).unwrap();
    if !ptr_eq(check, none) && check(&[&header, &key, &value]) != u32::from_le_bytes(checksum) {
        panic!("bad record checksum");
    }
    Some((Key::new(key).unwrap(), Value::new(value).unwrap()))
}

fn ptr_eq(a: Digest, b: Digest) -> bool {
    std::ptr::fn_addr_eq(a, b)
}

fn fill(dir: &Path, entries: usize, value_bytes: usize) {
    std::fs::create_dir_all(dir).unwrap();
    assert!(std::fs::read_dir(dir).unwrap().next().is_none(), "directory must be empty");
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
    let done = Arc::new(AtomicUsize::new(0));
    let value = vec![b'v'; value_bytes];
    let start = Instant::now();
    thread::scope(|scope| {
        for chunk in 0..32 {
            let store = &store;
            let value = &value;
            let done = Arc::clone(&done);
            scope.spawn(move || {
                for i in (chunk..entries).step_by(32) {
                    loop {
                        let key = Key::new(format!("key:{i:08}").into_bytes()).unwrap();
                        let mut reservation = store.reserve();
                        reservation.add(key.as_bytes().len() + value_bytes).unwrap();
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
    while done.load(Relaxed) != entries {
        thread::sleep(Duration::from_millis(1));
    }
    eprintln!("filled {entries} records in {:.2?}", start.elapsed());
    store.stop_admission();
    drop(store);
    engine.stop().unwrap();
}

fn replay(log: &Path, check: Digest) -> (Duration, usize) {
    let mut input = BufReader::with_capacity(8 << 10, File::open(log).unwrap());
    let len = input.get_ref().metadata().unwrap().len();
    let mut values: HashMap<Key, Arc<Value>> = HashMap::new();
    let start = Instant::now();
    let mut position = 0;
    while position < len {
        // The store passes the bytes left in the file, so a zero tail would be a bad header.
        let Some((key, value)) = read_record(&mut input, len - position, check) else {
            break;
        };
        let record = RECORD_OVERHEAD + key.as_bytes().len() + value.as_bytes().len();
        if values.get(&key).is_none() {
            values.try_reserve(1).unwrap();
        }
        values.insert(key, Arc::new(value));
        position += record as u64;
    }
    (start.elapsed(), values.len())
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let dir = PathBuf::from(&args[1]);
    match args[2].as_str() {
        "fill" => fill(&dir, args[3].parse().unwrap(), args[4].parse().unwrap()),
        "replay" => {
            let log = dir.join("append.aof");
            let bytes = std::fs::metadata(&log).unwrap().len();
            // Warm the page cache so every pass reads from memory, as a warm restart would.
            let mut sink = Vec::new();
            File::open(&log).unwrap().read_to_end(&mut sink).unwrap();
            drop(sink);
            let variants: [(&str, Digest); 4] = [
                ("no checksum, the floor", none),
                ("store today, one byte at a time", bytewise),
                ("eight bytes at a time, safe Rust", slicing8),
                ("crc32c crate, CPU instruction", instruction),
            ];
            println!("| log | checksum | replay time | MB/s | live keys |");
            println!("| --- | --- | ---: | ---: | ---: |");
            for (name, check) in variants {
                let (elapsed, keys) = replay(&log, check);
                println!(
                    "| {} MiB | {name} | {:.2} s | {:.0} | {keys} |",
                    bytes >> 20,
                    elapsed.as_secs_f64(),
                    bytes as f64 / 1e6 / elapsed.as_secs_f64(),
                );
            }
        }
        other => panic!("unknown mode {other}"),
    }
}
