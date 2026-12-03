//! Exploration only: what limits in-process GETs, and how much would another
//! index layout change that? It compares read paths that all use the same
//! `Key`/`Value` types and the same standard hash map:
//!
//!   plain      one shared map, no lock and no byte budget (the hardware floor)
//!   lock       map behind an RwLock, as the tenant index has today
//!   lock+budget  the same, plus the shared in-flight byte counter the engine updates
//!   sharded    64 maps, each behind its own lock, with 64 byte counters
//!   snapshot   one ArcSwap pointing at an immutable map; readers take no lock
//!
//!   index-bench KEYS
//!
//! Scratch tool, not repository code. Nothing here writes; the question is
//! how fast many threads can look up keys at once.

use arc_swap::ArcSwap;
use kv_store::{Key, Value};
use std::{
    collections::HashMap,
    hash::{Hash, Hasher},
    hint::black_box,
    sync::{
        Arc, Barrier, RwLock,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    thread,
    time::Instant,
};

type Map = HashMap<Key, Arc<Value>>;

struct Plain(Map);
struct Locked(RwLock<Map>);
struct EngineLike {
    map: RwLock<Map>,
    budget: Arc<AtomicU64>,
}
#[repr(align(64))]
struct Padded(AtomicU64);
struct Sharded {
    maps: Vec<RwLock<Map>>,
    budgets: Vec<Padded>,
}
struct Snapshot(ArcSwap<Map>);

trait Lookup {
    fn get(&self, key: &Key) -> Option<Arc<Value>>;
}

impl Lookup for Plain {
    fn get(&self, key: &Key) -> Option<Arc<Value>> {
        self.0.get(key).cloned()
    }
}

impl Lookup for Locked {
    fn get(&self, key: &Key) -> Option<Arc<Value>> {
        self.0.read().unwrap().get(key).cloned()
    }
}

impl Lookup for EngineLike {
    fn get(&self, key: &Key) -> Option<Arc<Value>> {
        // A socket GET charges the frame, the key, and the reply, then releases all three.
        let charge = |bytes: u64| {
            self.budget.fetch_update(Relaxed, Relaxed, |before| {
                before.checked_add(bytes).filter(|&after| after <= 1 << 30)
            });
        };
        charge(29);
        charge(12);
        let value = self.map.read().unwrap().get(key).cloned();
        charge(25);
        for bytes in [29, 12, 25] {
            self.budget.fetch_sub(bytes, Relaxed);
        }
        value
    }
}

fn shard_of(key: &Key) -> usize {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    key.hash(&mut hasher);
    (hasher.finish() >> 58) as usize
}

impl Lookup for Sharded {
    fn get(&self, key: &Key) -> Option<Arc<Value>> {
        let index = shard_of(key);
        let budget = &self.budgets[index].0;
        budget.fetch_update(Relaxed, Relaxed, |before| {
            before.checked_add(66).filter(|&after| after <= 1 << 30)
        });
        let value = self.maps[index].read().unwrap().get(key).cloned();
        budget.fetch_sub(66, Relaxed);
        value
    }
}

impl Lookup for Snapshot {
    fn get(&self, key: &Key) -> Option<Arc<Value>> {
        self.0.load().get(key).cloned()
    }
}

fn next(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

/// Returns the best of five runs, in GETs per second across all threads.
fn rate<T: Lookup + Sync>(index: &T, keys: &[Key], threads: usize, per_thread: usize) -> f64 {
    // One untimed warm-up run so the first variant is not punished for cold caches.
    rate_once(index, keys, threads, per_thread / 8);
    let mut best = 0.0f64;
    for _ in 0..5 {
        best = best.max(rate_once(index, keys, threads, per_thread));
    }
    best
}

fn rate_once<T: Lookup + Sync>(index: &T, keys: &[Key], threads: usize, per_thread: usize) -> f64 {
    let barrier = Barrier::new(threads + 1);
    let start = Instant::now();
    thread::scope(|scope| {
        for t in 0..threads {
            let barrier = &barrier;
            scope.spawn(move || {
                let mut state = 0x9e37_79b9_7f4a_7c15u64 ^ (t as u64 + 1).wrapping_mul(0x1234_5678_9abc_def);
                barrier.wait();
                for _ in 0..per_thread {
                    state = next(&mut state);
                    black_box(index.get(&keys[state as usize % keys.len()]));
                }
            });
        }
        barrier.wait();
    });
    (threads * per_thread) as f64 / start.elapsed().as_secs_f64()
}

fn main() {
    let count: usize = std::env::args().nth(1).unwrap_or_else(|| "1000000".into()).parse().unwrap();
    let map: Map = (0..count)
        .map(|i| {
            (
                Key::new(format!("key:{i:08}").into_bytes()).unwrap(),
                Arc::new(Value::new(vec![b'v'; 16]).unwrap()),
            )
        })
        .collect();
    let keys: Vec<Key> = map.keys().cloned().collect();

    let shards = 64;
    let mut maps = Vec::with_capacity(shards);
    for _ in 0..shards {
        maps.push(RwLock::new(HashMap::with_capacity(count / shards)));
    }
    for (key, value) in &map {
        maps[shard_of(key)].write().unwrap().insert(key.clone(), Arc::clone(value));
    }
    let sharded = Sharded {
        maps,
        budgets: (0..shards).map(|_| Padded(AtomicU64::new(0))).collect(),
    };
    let engine_like = EngineLike {
        map: RwLock::new(map.clone()),
        budget: Arc::new(AtomicU64::new(0)),
    };

    println!("\n## Random GETs over {count} keys (12-byte keys, 16-byte values), no sockets");
    println!("| read path | threads | GETs per second | versus the engine's read path | versus no lock |");
    println!("| --- | ---: | ---: | ---: | ---: |");
    for &threads in &[1usize, 4, 8] {
        let per_thread = 1_000_000;
        let floor = rate(&Plain(map.clone()), &keys, threads, per_thread);
        let locked = rate(&Locked(RwLock::new(map.clone())), &keys, threads, per_thread);
        let engine = rate(&engine_like, &keys, threads, per_thread);
        let sharded = rate(&sharded, &keys, threads, per_thread);
        let snapshot = rate(&Snapshot(ArcSwap::from(Arc::new(map.clone()))), &keys, threads, per_thread);
        let row = |name: &str, value: f64| {
            println!("| {name} | {threads} | {value:.0} | {:.1}x | {:.0}% |", value / engine, 100.0 * value / floor);
        };
        row("plain map, no lock", floor);
        row("map behind one RwLock", locked);
        row("one RwLock plus one shared byte counter (engine's read path)", engine);
        row("64 maps, 64 byte counters", sharded);
        row("snapshot pointer, no lock", snapshot);
    }
}
