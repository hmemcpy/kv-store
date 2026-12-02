use crate::{
    Config, Decoder, Key, Rejection, Reservation, SharedValue, Value, WriteError,
    disk::Directory,
    format,
    map::Tenant,
    support::{Metrics, elapsed},
    writer::{Driver, Job, Runtime, Writer},
};
use std::{
    io,
    sync::{
        Arc, Mutex,
        atomic::{
            AtomicBool,
            Ordering::{Acquire, Relaxed, Release},
        },
        mpsc::{self, SyncSender, TrySendError},
    },
    thread::{self, JoinHandle},
    time::Instant,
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
    metrics: Arc<Metrics>,
    stopping: Arc<AtomicBool>,
    disabled: Arc<AtomicBool>,
    admission: Mutex<Option<SyncSender<Job>>>,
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
        let data = Directory::prepare_path(&config.data_dir)?;
        if let Some(path) = &config.metrics {
            let parent = path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(std::path::Path::new("."));
            if std::fs::canonicalize(parent)?.starts_with(&data)
                || std::fs::canonicalize(path).is_ok_and(|path| path.starts_with(&data))
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "metrics file must be outside the data directory",
                ));
            }
        }
        let stopping = Arc::new(AtomicBool::new(false));
        let disabled = Arc::new(AtomicBool::new(false));
        let dir = Arc::new(Directory::lock(data)?);
        let config = Arc::new(config);
        let metrics = Arc::new(Metrics::default());
        let writer = Writer::recover(Runtime {
            dir: Arc::clone(&dir),
            config: Arc::clone(&config),
            metrics: Arc::clone(&metrics),
            stopping: Arc::clone(&stopping),
            disabled: Arc::clone(&disabled),
        })?;
        let tenant = writer
            .registry()
            .get(&config.tenant)
            .cloned()
            .ok_or_else(|| format::invalid("configured tenant missing"))?;
        let (tx, rx) = mpsc::sync_channel(config.queue);
        let driver = Driver::new(writer, rx);
        let worker = thread::Builder::new()
            .name("kv-writer".into())
            .spawn(move || driver.run())?;
        Ok(Self {
            store: Store(
                Arc::new(Core {
                    config,
                    metrics,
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

    /// Stops admission, drains accepted writes, and joins the writer. Stop
    /// transport workers before calling this to include socket timing metrics.
    pub fn stop(mut self) -> io::Result<()> {
        self.join()?;
        if let Some(path) = &self.store.0.config.metrics {
            self.store.0.metrics.write(path)?;
        }
        Ok(())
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
        Reservation::new(Arc::clone(&self.0.metrics), self.0.config.inflight)
    }

    pub fn decoder(&self) -> Decoder {
        Decoder::new(self.clone(), self.0.config.wire_limits())
    }

    pub fn get(&self, key: &Key) -> Result<Option<ReadLease>, Rejection> {
        self.0.metrics.get_count.fetch_add(1, Relaxed);
        let result = if self.is_stopping() {
            Err(Rejection::WritesUnavailable)
        } else {
            let mut reservation = self.reserve();
            self.1
                .get(key, &mut reservation, &self.0.metrics)
                .map(|value| {
                    value.map(|value| ReadLease {
                        value,
                        _reservation: reservation,
                    })
                })
        };
        result.inspect_err(|&reason| self.0.metrics.reject(reason))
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
        self.0.metrics.set_count.fetch_add(1, Relaxed);
        let queued = (|| {
            if key.as_bytes().len() > self.0.config.key
                || value.as_bytes().len() > self.0.config.value
                || format::record_len(&key, &value) > self.0.config.batch
            {
                return Err(Rejection::TooLarge);
            }
            if !reservation.covers(
                &self.0.metrics,
                key.as_bytes().len() + value.as_bytes().len(),
            ) {
                return Err(Rejection::Busy);
            }
            let job = Job {
                tenant: Arc::clone(&self.1),
                key,
                value,
                reservation,
                result: Box::new(completed),
                queued_at: Instant::now(),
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
        })();
        queued.inspect_err(|&reason| self.0.metrics.reject(reason))
    }

    pub fn is_stopping(&self) -> bool {
        self.0.stopping.load(Acquire)
    }

    pub fn stop_admission(&self) {
        let mut gate = self.0.admission.lock().unwrap_or_else(|e| e.into_inner());
        self.0.stopping.store(true, Release);
        gate.take();
    }

    pub fn record_transport_rejection(&self, reason: Rejection) {
        self.0.metrics.reject(reason);
    }

    pub fn record_socket_output(&self, since: Instant) {
        self.0
            .metrics
            .socket_output_ns
            .fetch_add(elapsed(since), Relaxed);
    }
}
