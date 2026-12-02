use crate::{Key, Rejection, Reservation, SharedValue, TenantId, Value};
use std::{
    collections::HashMap,
    io,
    sync::{Arc, RwLock, atomic::AtomicUsize},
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
    ) -> Result<Option<SharedValue>, Rejection> {
        let index = self
            .index
            .read()
            .map_err(|_| Rejection::WritesUnavailable)?;
        let Some(value) = index.get(key.as_bytes()) else {
            return Ok(None);
        };
        reservation.add(value.as_bytes().len())?;
        Ok(Some(value.clone()))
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
        f: impl FnOnce(&mut HashMap<Key, SharedValue>) -> R,
    ) -> Result<R, Rejection> {
        let mut index = self
            .index
            .write()
            .map_err(|_| Rejection::WritesUnavailable)?;
        Ok(f(&mut index))
    }

    pub(crate) fn reserve(&self, count: usize) -> Result<(), Rejection> {
        self.write(|index| {
            index
                .try_reserve(count)
                .map_err(|_| Rejection::QuotaExceeded)
        })?
    }
}
