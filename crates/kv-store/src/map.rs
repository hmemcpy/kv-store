use crate::{
    Key, Rejection, SharedValue, TenantId, Value,
    experiment::Experiment,
    support::{Faults, Metrics, Reservation, elapsed},
};
use std::{
    collections::{BTreeMap, HashMap, hash_map::DefaultHasher},
    hash::{Hash, Hasher},
    io,
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    time::Instant,
};

const SHARDS: usize = 16;

#[derive(Clone)]
pub(crate) enum Index {
    Hash(HashMap<Key, SharedValue>),
    Tree(BTreeMap<Key, SharedValue>),
}

impl Index {
    fn empty(tree: bool) -> Self {
        if tree {
            Self::Tree(BTreeMap::new())
        } else {
            Self::Hash(HashMap::new())
        }
    }

    pub(crate) fn get(&self, key: &[u8]) -> Option<&SharedValue> {
        match self {
            Self::Hash(index) => index.get(key),
            Self::Tree(index) => index.get(key),
        }
    }

    pub(crate) fn insert(&mut self, key: Key, value: SharedValue) {
        match self {
            Self::Hash(index) => {
                index.insert(key, value);
            }
            Self::Tree(index) => {
                index.insert(key, value);
            }
        }
    }

    pub(crate) fn reserve(&mut self, count: usize, metrics: &Metrics) -> Result<(), Rejection> {
        if let Self::Hash(index) = self {
            let before = index.capacity();
            index
                .try_reserve(count)
                .map_err(|_| Rejection::QuotaExceeded)?;
            let growth = index.capacity() - before;
            if growth != 0 {
                metrics.hash_capacity_growth_count.fetch_add(1, Relaxed);
                metrics
                    .hash_capacity_added_slots
                    .fetch_add(growth as u64, Relaxed);
            }
        }
        Ok(())
    }
}

#[derive(Default)]
pub(crate) struct Recovered {
    pub(crate) values: HashMap<Key, SharedValue>,
    pub(crate) logical: usize,
}

impl Recovered {
    pub(crate) fn apply(&mut self, key: Key, value: Value) -> io::Result<()> {
        let logical = if let Some(old) = self.values.get(&key) {
            self.logical - old.as_bytes().len() + value.as_bytes().len()
        } else {
            self.values.try_reserve(1).map_err(io::Error::other)?;
            self.logical + key.as_bytes().len() + value.as_bytes().len()
        };
        self.values.insert(key, Arc::new(value));
        self.logical = logical;
        Ok(())
    }
}

#[cfg(feature = "experiments")]
pub(crate) struct Snapshot {
    index: Index,
    metrics: Arc<Metrics>,
    logical: u64,
}

#[cfg(feature = "experiments")]
impl Snapshot {
    fn new(index: Index, metrics: Arc<Metrics>, logical: usize) -> Arc<Self> {
        let logical = logical as u64;
        let live = metrics.snapshot_live_generations.fetch_add(1, Relaxed) + 1;
        metrics.snapshot_peak_generations.fetch_max(live, Relaxed);
        let bytes = metrics
            .snapshot_live_logical_bytes
            .fetch_add(logical, Relaxed)
            + logical;
        metrics
            .snapshot_peak_logical_bytes
            .fetch_max(bytes, Relaxed);
        Arc::new(Self {
            index,
            metrics,
            logical,
        })
    }
}

#[cfg(feature = "experiments")]
impl Drop for Snapshot {
    fn drop(&mut self) {
        self.metrics.snapshot_live_generations.fetch_sub(1, Relaxed);
        self.metrics
            .snapshot_live_logical_bytes
            .fetch_sub(self.logical, Relaxed);
    }
}

#[cfg(not(feature = "experiments"))]
pub(crate) enum Snapshot {}

type ReadValue = (SharedValue, Option<Arc<Snapshot>>);

type Global = Arc<RwLock<HashMap<TenantId, Index>>>;
type Shards = [RwLock<Index>; SHARDS];

enum Mode {
    CommandLoop,
    Local(RwLock<Index>),
    Mutex(Mutex<Index>),
    Global(Global),
    Partitioned(Box<Shards>),
    #[cfg(feature = "experiments")]
    Snapshot(arc_swap::ArcSwap<Snapshot>),
}

pub(crate) struct Tenant {
    pub(crate) id: TenantId,
    pub(crate) logical: AtomicUsize,
    mode: Mode,
    copy_values: bool,
}

pub(crate) enum Lookup<'a> {
    Single(&'a Index),
    Shards(&'a Shards),
}

fn shard(key: &[u8]) -> usize {
    let mut h = DefaultHasher::new();
    key.hash(&mut h);
    (h.finish() % SHARDS as u64) as usize
}

impl Lookup<'_> {
    pub(crate) fn len(&self, key: &[u8]) -> Result<Option<usize>, Rejection> {
        let len = |index: &Index| index.get(key).map(|v| v.as_bytes().len());
        match self {
            Self::Single(index) => Ok(len(index)),
            Self::Shards(shards) => shards[shard(key)]
                .read()
                .map(|index| len(&index))
                .map_err(|_| Rejection::WritesUnavailable),
        }
    }
}

impl Tenant {
    pub(crate) fn registry(
        recovered: HashMap<TenantId, Recovered>,
        experiment: Experiment,
        metrics: &Arc<Metrics>,
    ) -> HashMap<TenantId, Arc<Self>> {
        let global = Arc::new(RwLock::new(HashMap::new()));
        let mut registry = HashMap::with_capacity(recovered.len());
        for (id, Recovered { values, logical }) in recovered {
            let index = Index::Hash(values);
            let mode = match experiment {
                Experiment::CommandLoop => Mode::CommandLoop,
                Experiment::MutexMap => Mode::Mutex(Mutex::new(index)),
                Experiment::GlobalLock => {
                    global
                        .write()
                        .unwrap_or_else(|p| p.into_inner())
                        .insert(id, index);
                    Mode::Global(global.clone())
                }
                Experiment::Partitioned => {
                    let mut parts = std::array::from_fn(|_| Index::empty(false));
                    if let Index::Hash(values) = index {
                        for (key, value) in values {
                            parts[shard(key.as_bytes())].insert(key, value);
                        }
                    }
                    Mode::Partitioned(Box::new(parts.map(RwLock::new)))
                }
                Experiment::BTree => match index {
                    Index::Hash(values) => {
                        Mode::Local(RwLock::new(Index::Tree(values.into_iter().collect())))
                    }
                    other => Mode::Local(RwLock::new(other)),
                },
                #[cfg(feature = "experiments")]
                Experiment::Snapshot => Mode::Snapshot(arc_swap::ArcSwap::new(Snapshot::new(
                    index,
                    metrics.clone(),
                    logical,
                ))),
                _ => Mode::Local(RwLock::new(index)),
            };
            registry.insert(
                id,
                Arc::new(Self {
                    id,
                    logical: AtomicUsize::new(logical),
                    mode,
                    copy_values: experiment == Experiment::CopyValues,
                }),
            );
        }
        let _ = metrics;
        registry
    }

    pub(crate) fn get(
        &self,
        key: &Key,
        reservation: &mut Reservation,
        metrics: &Metrics,
        faults: &Faults,
    ) -> Result<Option<ReadValue>, Rejection> {
        #[cfg(not(feature = "experiments"))]
        let _ = faults;
        let start = Instant::now();
        let get = |index: &Index, pin, reservation: &mut Reservation| {
            let wait = elapsed(start);
            let hold = Instant::now();
            metrics.get_lock_wait_ns.fetch_add(wait, Relaxed);
            let result = (|| {
                let Some(value) = index.get(key.as_bytes()) else {
                    return Ok(None);
                };
                let len = value.as_bytes().len();
                reservation.add(len)?;
                reservation.mark_read();
                let value = if self.copy_values {
                    let mut copy = crate::format::byte_buffer(len).map_err(|_| Rejection::Busy)?;
                    copy.copy_from_slice(value.as_bytes());
                    metrics.get_copied_bytes.fetch_add(len as u64, Relaxed);
                    Arc::new(Value(copy.into_boxed_slice()))
                } else {
                    value.clone()
                };
                Ok(Some((value, pin)))
            })();
            metrics.get_lock_hold_ns.fetch_add(elapsed(hold), Relaxed);
            result
        };
        match &self.mode {
            Mode::CommandLoop => Err(Rejection::WritesUnavailable),
            Mode::Local(lock) => get(
                &*lock.read().map_err(|_| Rejection::WritesUnavailable)?,
                None,
                reservation,
            ),
            Mode::Mutex(lock) => get(
                &*lock.lock().map_err(|_| Rejection::WritesUnavailable)?,
                None,
                reservation,
            ),
            Mode::Global(lock) => {
                let index = lock.read().map_err(|_| Rejection::WritesUnavailable)?;
                get(
                    index.get(&self.id).ok_or(Rejection::WritesUnavailable)?,
                    None,
                    reservation,
                )
            }
            Mode::Partitioned(parts) => get(
                &*parts[shard(key.as_bytes())]
                    .read()
                    .map_err(|_| Rejection::WritesUnavailable)?,
                None,
                reservation,
            ),
            #[cfg(feature = "experiments")]
            Mode::Snapshot(current) => {
                let current = current.load_full();
                faults
                    .point("read_snapshot_loaded")
                    .map_err(|_| Rejection::WritesUnavailable)?;
                get(&current.index, Some(current.clone()), reservation)
            }
        }
    }

    pub(crate) fn look<R>(&self, f: impl FnOnce(Lookup<'_>) -> R) -> Result<R, Rejection> {
        match &self.mode {
            Mode::CommandLoop => Err(Rejection::WritesUnavailable),
            Mode::Local(lock) => Ok(f(Lookup::Single(
                &*lock.read().map_err(|_| Rejection::WritesUnavailable)?,
            ))),
            Mode::Mutex(lock) => Ok(f(Lookup::Single(
                &*lock.lock().map_err(|_| Rejection::WritesUnavailable)?,
            ))),
            Mode::Global(lock) => {
                let index = lock.read().map_err(|_| Rejection::WritesUnavailable)?;
                Ok(f(Lookup::Single(
                    index.get(&self.id).ok_or(Rejection::WritesUnavailable)?,
                )))
            }
            Mode::Partitioned(parts) => Ok(f(Lookup::Shards(parts))),
            #[cfg(feature = "experiments")]
            Mode::Snapshot(current) => Ok(f(Lookup::Single(&current.load().index))),
        }
    }

    fn write_group<R>(
        &self,
        part: usize,
        metrics: &Metrics,
        f: impl FnOnce(&mut Index) -> R,
    ) -> Result<R, Rejection> {
        let start = Instant::now();
        let f = |index: &mut Index| {
            metrics
                .map_write_lock_wait_ns
                .fetch_add(elapsed(start), Relaxed);
            let hold = Instant::now();
            let result = f(index);
            metrics
                .map_write_lock_hold_ns
                .fetch_add(elapsed(hold), Relaxed);
            result
        };
        match &self.mode {
            Mode::CommandLoop => Err(Rejection::WritesUnavailable),
            Mode::Local(lock) => Ok(f(&mut *lock
                .write()
                .map_err(|_| Rejection::WritesUnavailable)?)),
            Mode::Mutex(lock) => Ok(f(&mut *lock
                .lock()
                .map_err(|_| Rejection::WritesUnavailable)?)),
            Mode::Global(lock) => {
                let mut index = lock.write().map_err(|_| Rejection::WritesUnavailable)?;
                Ok(f(index
                    .get_mut(&self.id)
                    .ok_or(Rejection::WritesUnavailable)?))
            }
            Mode::Partitioned(parts) => Ok(f(&mut *parts[part]
                .write()
                .map_err(|_| Rejection::WritesUnavailable)?)),
            #[cfg(feature = "experiments")]
            Mode::Snapshot(_) => Err(Rejection::WritesUnavailable),
        }
    }

    pub(crate) fn groups(&self) -> usize {
        if matches!(self.mode, Mode::Partitioned(_)) {
            SHARDS
        } else {
            1
        }
    }

    pub(crate) fn group(&self, key: &Key) -> usize {
        if matches!(self.mode, Mode::Partitioned(_)) {
            shard(key.as_bytes())
        } else {
            0
        }
    }

    pub(crate) fn reserve(&self, keys: &[&Key], metrics: &Metrics) -> Result<(), Rejection> {
        #[cfg(feature = "experiments")]
        if matches!(self.mode, Mode::Snapshot(_)) {
            return Ok(());
        }
        let mut sizes = [0usize; SHARDS];
        for key in keys {
            sizes[self.group(key)] += 1;
        }
        for (part, count) in sizes.into_iter().enumerate().filter(|&(_, n)| n != 0) {
            self.write_group(part, metrics, |index| index.reserve(count, metrics))??;
        }
        Ok(())
    }

    pub(crate) fn build_snapshot<'a>(
        &self,
        updated: impl Iterator<Item = (&'a Key, &'a SharedValue)>,
        logical: usize,
        metrics: &Arc<Metrics>,
    ) -> Option<Arc<Snapshot>> {
        #[cfg(feature = "experiments")]
        if let Mode::Snapshot(current) = &self.mode {
            let start = Instant::now();
            let current = current.load();
            let mut next = current.index.clone();
            if let Index::Hash(index) = &current.index {
                metrics
                    .snapshot_index_entries_copied
                    .fetch_add(index.len() as u64, Relaxed);
            }
            for (key, value) in updated {
                next.insert(key.clone(), value.clone());
            }
            let snapshot = Snapshot::new(next, metrics.clone(), logical);
            metrics.snapshot_build_count.fetch_add(1, Relaxed);
            metrics.snapshot_build_ns.fetch_add(elapsed(start), Relaxed);
            return Some(snapshot);
        }
        let _ = (updated, logical, metrics);
        None
    }

    pub(crate) fn apply_group(
        &self,
        part: usize,
        metrics: &Metrics,
        apply: impl FnOnce(&mut Index),
    ) -> Result<(), Rejection> {
        self.write_group(part, metrics, apply)
    }

    pub(crate) fn swap_snapshot(&self, snapshot: Arc<Snapshot>) {
        #[cfg(feature = "experiments")]
        if let Mode::Snapshot(current) = &self.mode {
            current.store(snapshot);
        }
        #[cfg(not(feature = "experiments"))]
        let _ = snapshot;
    }
}
