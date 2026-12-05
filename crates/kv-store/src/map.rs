use crate::{Key, ReadError, Rejection, Reservation, SharedValue, TenantId, Value, format};
use std::{
    collections::HashMap,
    io,
    sync::{Arc, RwLock},
};

#[derive(Default)]
pub(crate) struct Recovered {
    pub(crate) values: HashMap<Key, SharedValue>,
    pub(crate) logical: usize,
}

impl Recovered {
    pub(crate) fn apply(&mut self, key: Key, value: Value) -> io::Result<()> {
        let val_len = value.as_bytes().len();
        let logical = if let Some(old) = self.values.get(&key) {
            (self.logical - old.as_bytes().len())
                .checked_add(val_len)
                .ok_or_else(|| format::invalid("tenant quota accounting overflow"))?
        } else {
            let added = key
                .as_bytes()
                .len()
                .checked_add(val_len)
                .ok_or_else(|| format::invalid("tenant quota accounting overflow"))?;
            let next = self
                .logical
                .checked_add(added)
                .ok_or_else(|| format::invalid("tenant quota accounting overflow"))?;
            self.values.try_reserve(1).map_err(io::Error::other)?;
            next
        };
        self.values.insert(key, Arc::new(value));
        self.logical = logical;
        Ok(())
    }
}

pub(crate) struct Tenant {
    pub(crate) id: TenantId,
    index: RwLock<HashMap<Key, SharedValue>>,
}

impl Tenant {
    pub(crate) fn new(id: TenantId, values: HashMap<Key, SharedValue>) -> Arc<Self> {
        Arc::new(Self {
            id,
            index: RwLock::new(values),
        })
    }

    pub(crate) fn get(
        &self,
        key: &Key,
        reservation: &mut Reservation,
    ) -> Result<Option<SharedValue>, ReadError> {
        let index = self.index.read().map_err(|_| ReadError::Unavailable)?;
        let Some(value) = index.get(key.as_bytes()) else {
            return Ok(None);
        };
        reservation
            .add(value.as_bytes().len())
            .map_err(|_| ReadError::Busy)?;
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
