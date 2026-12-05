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
    worker: Option<JoinHandle<()>>,
    _dir: Directory,
}

/// A handle used by connection workers. Cloning does not create a new write
/// queue or make shutdown wait for the handle to be dropped.
#[derive(Clone)]
pub struct Store(Arc<Core>);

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
    pub(crate) disabled: AtomicBool,
}

struct Core {
    shared: Arc<Shared>,
    budget: Arc<Budget>,
    admission: Mutex<Option<SyncSender<QueuedSet>>>,
}

/// Holds the response's byte charge and an immutable value, without a map lock.
pub struct ReadLease {
    value: SharedValue,
    _reservation: Reservation,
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
        let dir = Directory::lock(data)?;
        let budget = Arc::new(Budget::new(config.inflight));
        let (shared, writer) = Writer::recover(&dir, config)?;
        let (tx, rx) = mpsc::sync_channel(shared.config.queue);
        let worker = thread::Builder::new()
            .name("kv-writer".into())
            .spawn(move || writer.run(rx))?;
        Ok(Self {
            store: Store(Arc::new(Core {
                shared,
                budget,
                admission: Mutex::new(Some(tx)),
            })),
            worker: Some(worker),
            _dir: dir,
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
        self.worker.take().map_or(Ok(()), |worker| {
            worker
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
        Reservation::new(Arc::clone(&self.0.budget))
    }

    pub fn decoder(&self) -> Decoder {
        Decoder::new(self.reserve(), self.0.shared.config.wire_limits())
    }

    pub fn get(&self, key: &Key) -> Result<Option<ReadLease>, ReadError> {
        if self.is_stopping() {
            return Err(ReadError::Unavailable);
        }
        let mut reservation = self.reserve();
        Ok(self
            .0
            .shared
            .tenant
            .get(key, &mut reservation)?
            .map(|value| ReadLease {
                value,
                _reservation: reservation,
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
        let config = &self.0.shared.config;
        if key.as_bytes().len() > config.key
            || value.as_bytes().len() > config.value
            || format::record_len(&key, &value) > config.batch
        {
            return Err(Rejection::TooLarge);
        }
        if !reservation.covers(
            &self.0.budget,
            key.as_bytes().len() + value.as_bytes().len(),
        ) {
            return Err(Rejection::Busy);
        }
        let job = QueuedSet {
            key,
            value,
            reservation,
            result: Box::new(completed),
        };
        let gate = self
            .0
            .admission
            .lock()
            .map_err(|_| Rejection::WritesUnavailable)?;
        if self.is_stopping() || self.0.shared.disabled.load(Acquire) {
            return Err(Rejection::WritesUnavailable);
        }
        let tx = gate.as_ref().ok_or(Rejection::WritesUnavailable)?;
        tx.try_send(job).map_err(|error| match error {
            TrySendError::Full(_) => Rejection::Busy,
            TrySendError::Disconnected(_) => Rejection::WritesUnavailable,
        })
    }

    pub fn is_stopping(&self) -> bool {
        self.0.shared.stop.is_stopped()
    }

    pub fn on_stop(&self, callback: impl FnOnce() + Send + 'static) {
        self.0.shared.stop.on_stop(callback);
    }

    pub fn stop_admission(&self) {
        let mut gate = self.0.admission.lock().unwrap_or_else(|e| e.into_inner());
        gate.take();
        drop(gate);
        self.0.shared.stop.trigger();
    }
}
