use crate::{
    Config, Decoder, Key, Rejection, Reservation, SharedValue, Value, WriteError,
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
            AtomicBool, AtomicU64,
            Ordering::{Acquire, Release},
        },
        mpsc::{self, SyncSender, TrySendError},
    },
    thread::{self, JoinHandle},
};

/// Owns a recovered store and its single writer independently of the TCP layer.
pub struct Engine {
    store: Store,
    worker: Option<JoinHandle<()>>,
    _dir: Arc<Directory>,
}

/// A handle used by connection workers. Cloning does not create a new write
/// queue or make shutdown wait for the handle to be dropped.
#[derive(Clone)]
pub struct Store(Arc<Core>, Arc<Tenant>);

struct Core {
    config: Arc<Config>,
    inflight: Arc<AtomicU64>,
    stopping: Arc<AtomicBool>,
    disabled: Arc<AtomicBool>,
    admission: Mutex<Option<SyncSender<QueuedSet>>>,
}

/// Holds the response's byte charge and an immutable value, without a map lock.
pub struct ReadLease {
    value: SharedValue,
    reservation: Reservation,
}

impl ReadLease {
    pub fn as_bytes(&self) -> &[u8] {
        self.value.as_bytes()
    }

    pub(crate) fn reserve_output(&mut self, bytes: usize) -> Result<(), Rejection> {
        self.reservation.add(bytes)
    }
}

impl Engine {
    pub fn start(config: Config) -> io::Result<Self> {
        config.validate()?;
        let data = Directory::prepare_path(&config.data_dir)?;
        let stopping = Arc::new(AtomicBool::new(false));
        let disabled = Arc::new(AtomicBool::new(false));
        let dir = Arc::new(Directory::lock(data)?);
        let config = Arc::new(config);
        let writer = Writer::recover(
            Arc::clone(&dir),
            Arc::clone(&config),
            Arc::clone(&stopping),
            Arc::clone(&disabled),
        )?;
        let tenant = writer
            .registry()
            .get(&config.tenant)
            .cloned()
            .ok_or_else(|| format::invalid("configured tenant missing"))?;
        let (tx, rx) = mpsc::sync_channel(config.queue);
        let worker = thread::Builder::new()
            .name("kv-writer".into())
            .spawn(move || writer.run(rx))?;
        Ok(Self {
            store: Store(
                Arc::new(Core {
                    config,
                    inflight: Arc::new(AtomicU64::new(0)),
                    stopping,
                    disabled,
                    admission: Mutex::new(Some(tx)),
                }),
                tenant,
            ),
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
        Reservation::new(Arc::clone(&self.0.inflight), self.0.config.inflight)
    }

    pub fn decoder(&self) -> Decoder {
        Decoder::new(self.reserve(), self.reserve(), self.0.config.wire_limits())
    }

    pub fn get(&self, key: &Key) -> Result<Option<ReadLease>, Rejection> {
        if self.is_stopping() {
            return Err(Rejection::WritesUnavailable);
        }
        let mut reservation = self.reserve();
        Ok(self
            .1
            .get(key, &mut reservation)?
            .map(|value| ReadLease { value, reservation }))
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
        if key.as_bytes().len() > self.0.config.key
            || value.as_bytes().len() > self.0.config.value
            || format::record_len(&key, &value) > self.0.config.batch
        {
            return Err(Rejection::TooLarge);
        }
        if !reservation.covers(
            &self.0.inflight,
            key.as_bytes().len() + value.as_bytes().len(),
        ) {
            return Err(Rejection::Busy);
        }
        let job = QueuedSet {
            tenant: Arc::clone(&self.1),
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
        if self.is_stopping() || self.0.disabled.load(Acquire) {
            return Err(Rejection::WritesUnavailable);
        }
        let tx = gate.as_ref().ok_or(Rejection::WritesUnavailable)?;
        tx.try_send(job).map_err(|error| match error {
            TrySendError::Full(_) => Rejection::Busy,
            TrySendError::Disconnected(_) => Rejection::WritesUnavailable,
        })
    }

    pub fn is_stopping(&self) -> bool {
        self.0.stopping.load(Acquire)
    }

    pub fn stop_admission(&self) {
        let mut gate = self.0.admission.lock().unwrap_or_else(|e| e.into_inner());
        self.0.stopping.store(true, Release);
        gate.take();
    }
}
