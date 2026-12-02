use crate::{
    Key, Rejection, SharedValue, TenantId, Value,
    support::{Metrics, Reservation, elapsed},
};
use std::{
    collections::HashMap,
    io,
    sync::{
        Arc, RwLock,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    time::Instant,
};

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

pub(crate) struct Tenant {
    pub(crate) id: TenantId,
    pub(crate) logical: AtomicUsize,
    index: RwLock<HashMap<Key, SharedValue>>,
}

impl Tenant {
    pub(crate) fn registry(
        recovered: HashMap<TenantId, Recovered>,
    ) -> HashMap<TenantId, Arc<Self>> {
        recovered
            .into_iter()
            .map(|(id, Recovered { values, logical })| {
                (
                    id,
                    Arc::new(Self {
                        id,
                        logical: AtomicUsize::new(logical),
                        index: RwLock::new(values),
                    }),
                )
            })
            .collect()
    }

    pub(crate) fn get(
        &self,
        key: &Key,
        reservation: &mut Reservation,
        metrics: &Metrics,
    ) -> Result<Option<SharedValue>, Rejection> {
        let start = Instant::now();
        let index = self
            .index
            .read()
            .map_err(|_| Rejection::WritesUnavailable)?;
        metrics.get_lock_wait_ns.fetch_add(elapsed(start), Relaxed);
        let hold = Instant::now();
        let result = (|| {
            let Some(value) = index.get(key.as_bytes()) else {
                return Ok(None);
            };
            reservation.add(value.as_bytes().len())?;
            reservation.mark_read();
            Ok(Some(value.clone()))
        })();
        metrics.get_lock_hold_ns.fetch_add(elapsed(hold), Relaxed);
        result
    }

    pub(crate) fn look<R>(
        &self,
        f: impl FnOnce(&HashMap<Key, SharedValue>) -> R,
    ) -> Result<R, Rejection> {
        let index = self
            .index
            .read()
            .map_err(|_| Rejection::WritesUnavailable)?;
        Ok(f(&index))
    }

    pub(crate) fn write<R>(
        &self,
        metrics: &Metrics,
        f: impl FnOnce(&mut HashMap<Key, SharedValue>) -> R,
    ) -> Result<R, Rejection> {
        let start = Instant::now();
        let mut index = self
            .index
            .write()
            .map_err(|_| Rejection::WritesUnavailable)?;
        metrics
            .map_write_lock_wait_ns
            .fetch_add(elapsed(start), Relaxed);
        let hold = Instant::now();
        let result = f(&mut index);
        metrics
            .map_write_lock_hold_ns
            .fetch_add(elapsed(hold), Relaxed);
        Ok(result)
    }

    pub(crate) fn reserve(&self, count: usize, metrics: &Metrics) -> Result<(), Rejection> {
        self.write(metrics, |index| {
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
            Ok(())
        })?
    }
}
