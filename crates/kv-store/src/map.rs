use crate::{Key, ReadError, Rejection, Reservation, SharedValue, TenantId, Value, format};
use std::{
    collections::HashMap,
    io,
    sync::{Arc, RwLock},
};

#[derive(Default)]
pub(crate) struct Recovered {
    pub(crate) entries: HashMap<Key, SharedValue>,
    pub(crate) live_bytes: usize,
}

impl Recovered {
    pub(crate) fn apply(&mut self, key: Key, value: Value) -> io::Result<()> {
        let value_len = value.as_bytes().len();
        let live_bytes = if let Some(old) = self.entries.get(&key) {
            (self.live_bytes - old.as_bytes().len())
                .checked_add(value_len)
                .ok_or_else(|| format::invalid("tenant quota accounting overflow"))?
        } else {
            let added = key
                .as_bytes()
                .len()
                .checked_add(value_len)
                .ok_or_else(|| format::invalid("tenant quota accounting overflow"))?;
            let next = self
                .live_bytes
                .checked_add(added)
                .ok_or_else(|| format::invalid("tenant quota accounting overflow"))?;
            self.entries.try_reserve(1).map_err(io::Error::other)?;
            next
        };
        self.entries.insert(key, Arc::new(value));
        self.live_bytes = live_bytes;
        Ok(())
    }
}

pub(crate) struct Tenant {
    pub(crate) id: TenantId,
    entries: RwLock<HashMap<Key, SharedValue>>,
}

impl Tenant {
    pub(crate) fn new(id: TenantId, entries: HashMap<Key, SharedValue>) -> Self {
        Self {
            id,
            entries: RwLock::new(entries),
        }
    }

    pub(crate) fn get(
        &self,
        key: &Key,
        reservation: &mut Reservation,
    ) -> Result<Option<SharedValue>, ReadError> {
        let entries = self.entries.read().map_err(|_| ReadError::Unavailable)?;
        let Some(value) = entries.get(key.as_bytes()) else {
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
        let entries = self
            .entries
            .read()
            .map_err(|_| Rejection::WritesUnavailable)?;
        Ok(f(&entries))
    }

    pub(crate) fn write<R>(
        &self,
        f: impl FnOnce(&mut HashMap<Key, SharedValue>) -> R,
    ) -> Result<R, Rejection> {
        let mut entries = self
            .entries
            .write()
            .map_err(|_| Rejection::WritesUnavailable)?;
        Ok(f(&mut entries))
    }

    pub(crate) fn reserve(&self, count: usize) -> Result<(), Rejection> {
        self.write(|entries| {
            entries
                .try_reserve(count)
                .map_err(|_| Rejection::QuotaExceeded)
        })?
    }
}
