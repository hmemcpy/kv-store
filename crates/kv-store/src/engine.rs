use crate::{
    Config, Decoder, Key, ReadError, Rejection, Reservation, SharedValue, Value, WriteError,
    budget::Budget,
    disk::Directory,
    format,
    map::Tenant,
    writer::{QueuedSet, Writer},
};
use std::{
    io,
    sync::{
        Arc, Mutex,
        atomic::{
            AtomicBool,
            Ordering::{Acquire, Release},
        },
        mpsc::{self, SyncSender, TrySendError},
    },
    thread::{self, JoinHandle},
};

/// Owns a recovered store, its directory lock, and its single writer.
pub struct Engine {
    store: Store,
    writer_thread: Option<JoinHandle<()>>,
    _directory_lock: Directory,
}

/// A handle used by connection workers. Cloning does not create a new write
/// queue or make shutdown wait for the handle to be dropped.
#[derive(Clone)]
pub struct Store {
    core: Arc<Core>,
}

pub(crate) struct StopSignal {
    stopped: AtomicBool,
    wake: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl StopSignal {
    pub(crate) fn new() -> Self {
        Self {
            stopped: AtomicBool::new(false),
            wake: Mutex::new(None),
        }
    }

    pub(crate) fn is_stopped(&self) -> bool {
        self.stopped.load(Acquire)
    }

    pub(crate) fn on_stop(&self, callback: impl FnOnce() + Send + 'static) {
        let mut slot = self.wake.lock().unwrap_or_else(|e| e.into_inner());
        if self.stopped.load(Acquire) {
            drop(slot);
            callback();
        } else {
            *slot = Some(Box::new(callback));
        }
    }

    pub(crate) fn trigger(&self) {
        let callback = {
            let mut slot = self.wake.lock().unwrap_or_else(|e| e.into_inner());
            self.stopped.store(true, Release);
            slot.take()
        };
        if let Some(callback) = callback {
            callback();
        }
    }
}

/// State shared between readers (`Store`) and the single `Writer` thread.
pub(crate) struct Shared {
    pub(crate) config: Config,
    pub(crate) tenant: Tenant,
    pub(crate) stop: StopSignal,
    pub(crate) writes_disabled: AtomicBool,
}

struct Core {
    shared: Arc<Shared>,
    budget: Arc<Budget>,
    write_queue: Mutex<Option<SyncSender<QueuedSet>>>,
}

/// Holds the response's byte charge and an immutable value, without a map lock.
pub struct ReadLease {
    value: SharedValue,
    _budget_reservation: Reservation,
}

impl ReadLease {
    pub fn as_bytes(&self) -> &[u8] {
        self.value.as_bytes()
    }
}

impl Engine {
    pub fn start(config: Config) -> io::Result<Self> {
        config.validate()?;
        let data = Directory::prepare_path(&config.data_dir)?;
        let directory_lock = Directory::lock(data)?;
        let budget = Arc::new(Budget::new(config.inflight_bytes));
        let (shared, writer) = Writer::recover(&directory_lock, config)?;
        let (tx, rx) = mpsc::sync_channel(shared.config.queue_capacity);
        let writer_thread = thread::Builder::new()
            .name("kv-writer".into())
            .spawn(move || writer.run(rx))?;
        Ok(Self {
            store: Store {
                core: Arc::new(Core {
                    shared,
                    budget,
                    write_queue: Mutex::new(Some(tx)),
                }),
            },
            writer_thread: Some(writer_thread),
            _directory_lock: directory_lock,
        })
    }

    pub fn store(&self) -> Store {
        self.store.clone()
    }

    /// Stops admission, drains accepted writes, and joins the writer.
    pub fn stop(mut self) -> io::Result<()> {
        self.join()
    }

    fn join(&mut self) -> io::Result<()> {
        self.store.stop_admission();
        self.writer_thread.take().map_or(Ok(()), |writer| {
            writer
                .join()
                .map_err(|_| io::Error::other("writer panicked"))
        })
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        if let Err(e) = self.join() {
            eprintln!("shutting down store: {e}");
        }
    }
}

impl Store {
    pub fn reserve(&self) -> Reservation {
        Reservation::new(Arc::clone(&self.core.budget))
    }

    pub fn decoder(&self) -> Decoder {
        Decoder::new(self.reserve(), self.core.shared.config.wire_limits())
    }

    pub fn get(&self, key: &Key) -> Result<Option<ReadLease>, ReadError> {
        if self.is_stopping() {
            return Err(ReadError::Unavailable);
        }
        let mut reservation = self.reserve();
        Ok(self
            .core
            .shared
            .tenant
            .get(key, &mut reservation)?
            .map(|value| ReadLease {
                value,
                _budget_reservation: reservation,
            }))
    }

    /// Attempts admission without waiting for queue space. On `Ok(())`, the
    /// writer invokes `completed` once; the callback must not block the writer.
    /// On `Err`, the SET was not queued and the callback is not called.
    pub fn try_set(
        &self,
        key: Key,
        value: Value,
        reservation: Reservation,
        completed: impl FnOnce(Result<(), WriteError>) + Send + 'static,
    ) -> Result<(), Rejection> {
        let config = &self.core.shared.config;
        if key.as_bytes().len() > config.max_key_bytes
            || value.as_bytes().len() > config.max_value_bytes
            || format::record_len(&key, &value) > config.batch_bytes
        {
            return Err(Rejection::TooLarge);
        }
        if !reservation.covers(
            &self.core.budget,
            key.as_bytes().len() + value.as_bytes().len(),
        ) {
            return Err(Rejection::Busy);
        }
        let queued = QueuedSet {
            key,
            value,
            reservation,
            on_complete: Box::new(completed),
        };
        let queue_guard = self
            .core
            .write_queue
            .lock()
            .map_err(|_| Rejection::WritesUnavailable)?;
        if self.is_stopping() || self.core.shared.writes_disabled.load(Acquire) {
            return Err(Rejection::WritesUnavailable);
        }
        let sender = queue_guard.as_ref().ok_or(Rejection::WritesUnavailable)?;
        sender.try_send(queued).map_err(|error| match error {
            TrySendError::Full(_) => Rejection::Busy,
            TrySendError::Disconnected(_) => Rejection::WritesUnavailable,
        })
    }

    pub fn is_stopping(&self) -> bool {
        self.core.shared.stop.is_stopped()
    }

    pub fn on_stop(&self, callback: impl FnOnce() + Send + 'static) {
        self.core.shared.stop.on_stop(callback);
    }

    pub fn stop_admission(&self) {
        let mut queue_guard = self
            .core
            .write_queue
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        queue_guard.take();
        drop(queue_guard);
        self.core.shared.stop.trigger();
    }
}
