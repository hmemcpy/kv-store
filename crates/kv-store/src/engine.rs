use crate::{
    Config, Decoder, Key, Rejection, RequestId, Reservation, SharedValue, Value, WriteError,
    disk::Directory,
    experiment::Experiment,
    format,
    map::{Snapshot, Tenant},
    queue::{self, Sender},
    support::{Faults, Metrics, elapsed},
    writer::{Driver, Job, ReadReply, ReplyTo, Runtime, Work, Writer},
};
use std::{
    collections::HashMap,
    io,
    sync::{
        Arc, Mutex,
        atomic::{
            AtomicBool,
            Ordering::{Acquire, Relaxed, Release},
        },
        mpsc::{self, TrySendError},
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
    pub(crate) config: Arc<Config>,
    pub(crate) faults: Arc<Faults>,
    pub(crate) metrics: Arc<Metrics>,
    stopping: Arc<AtomicBool>,
    disabled: Arc<AtomicBool>,
    registry: HashMap<crate::TenantId, Arc<Tenant>>,
    admission: Mutex<Option<Sender<Work>>>,
    driver: Option<Mutex<Option<Driver>>>,
    record_format: format::RecordFormat,
}

/// Holds the response's byte charge and an immutable value, without a map lock.
pub struct ReadLease {
    value: SharedValue,
    _reservation: Reservation,
    _generation: Option<Arc<Snapshot>>,
}

impl ReadLease {
    pub fn as_bytes(&self) -> &[u8] {
        self.value.as_bytes()
    }

    pub(crate) fn lookup_local(
        index: &crate::map::Index,
        key: &Key,
        mut reservation: Reservation,
    ) -> ReadReply {
        let Some(value) = index.get(key.as_bytes()) else {
            return Ok(None);
        };
        reservation.add(value.as_bytes().len())?;
        reservation.mark_read();
        Ok(Some(Self {
            value: value.clone(),
            _reservation: reservation,
            _generation: None,
        }))
    }

    pub(crate) fn lookup(
        tenant: &Tenant,
        key: &Key,
        mut reservation: Reservation,
        metrics: &Metrics,
        faults: &Faults,
    ) -> ReadReply {
        tenant
            .get(key, &mut reservation, metrics, faults)
            .map(|value| {
                value.map(|(value, generation)| Self {
                    value,
                    _reservation: reservation,
                    _generation: generation,
                })
            })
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
        let faults = Arc::new(Faults::open(config.control.as_deref(), &data)?);
        let dir = Arc::new(Directory::lock(data, config.storage_policy())?);
        let config = Arc::new(config);
        let metrics = Arc::new(Metrics::default());
        let writer = Writer::recover(Runtime {
            dir: Arc::clone(&dir),
            config: Arc::clone(&config),
            faults: Arc::clone(&faults),
            metrics: Arc::clone(&metrics),
            stopping: Arc::clone(&stopping),
            disabled: Arc::clone(&disabled),
        })?;
        let registry = writer.registry().clone();
        let tenant = registry
            .get(&config.tenant)
            .cloned()
            .ok_or_else(|| format::invalid("configured tenant missing"))?;
        let (tx, rx) = queue::bounded(
            config.queue,
            config.experiment == Experiment::CondvarQueue,
            metrics.clone(),
        );
        let driver = Driver::new(writer, rx);
        let (driver, worker) = if config.experiment == Experiment::MutexWriter {
            (Some(Mutex::new(Some(driver))), None)
        } else {
            (
                None,
                Some(
                    thread::Builder::new()
                        .name("kv-writer".into())
                        .spawn(move || driver.run())?,
                ),
            )
        };
        let record_format = dir.record_format();
        Ok(Self {
            store: Store(
                Arc::new(Core {
                    config,
                    faults,
                    metrics,
                    stopping,
                    disabled,
                    registry,
                    admission: Mutex::new(Some(tx)),
                    driver,
                    record_format,
                }),
                tenant,
            ),
            worker,
            _dir: dir,
        })
    }

    pub fn store(&self) -> Store {
        self.store.clone()
    }

    pub(crate) fn tenant_store(&self, tenant: crate::TenantId) -> io::Result<Store> {
        let core = &self.store.0;
        let tenant = core
            .registry
            .get(&tenant)
            .cloned()
            .ok_or_else(|| format::invalid("listener tenant missing"))?;
        Ok(Store(core.clone(), tenant))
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
        if let Some(driver) = &self.store.0.driver
            && let Some(mut driver) = driver
                .lock()
                .map_err(|_| io::Error::other("mutex writer panicked"))?
                .take()
        {
            driver.finish();
        }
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
        let limit = if self.0.config.experiment == Experiment::CountOnly {
            u64::MAX
        } else {
            self.0.config.inflight
        };
        Reservation::new(Arc::clone(&self.0.metrics), limit)
    }

    pub fn decoder(&self, id: RequestId) -> Decoder {
        Decoder::new(self.clone(), id, self.0.config.wire_limits())
    }

    pub fn get(&self, key: &Key) -> Result<Option<ReadLease>, Rejection> {
        if self.0.config.experiment == Experiment::CommandLoop {
            return self.get_owned(key.clone());
        }
        self.read(|| {
            ReadLease::lookup(
                &self.1,
                key,
                self.reserve(),
                &self.0.metrics,
                &self.0.faults,
            )
        })
    }

    pub(crate) fn get_owned(&self, key: Key) -> ReadReply {
        if self.0.config.experiment != Experiment::CommandLoop {
            return self.get(&key);
        }
        self.read(|| {
            let mut reservation = self.reserve();
            reservation.add(key.as_bytes().len())?;
            let (result, rx) = mpsc::sync_channel(1);
            self.admit(
                Work::Get {
                    tenant: self.1.clone(),
                    key,
                    reservation,
                    result,
                    queued_at: Instant::now(),
                },
                None,
            )?;
            rx.recv().unwrap_or(Err(Rejection::WritesUnavailable))
        })
    }

    fn read(&self, read: impl FnOnce() -> ReadReply) -> ReadReply {
        self.0.metrics.get_count.fetch_add(1, Relaxed);
        let result = if self.is_stopping() {
            Err(Rejection::WritesUnavailable)
        } else {
            read()
        };
        result.inspect_err(|&reason| self.0.metrics.reject(reason))
    }

    /// Attempts admission without waiting for queue space. On `Ok(())`, the
    /// writer invokes `completed` once; the callback must not block the writer.
    /// On `Err`, the SET was not queued and the callback is not called.
    pub fn try_set(
        &self,
        id: RequestId,
        key: Key,
        value: Value,
        reservation: Reservation,
        completed: impl FnOnce(Result<(), WriteError>) + Send + 'static,
    ) -> Result<(), Rejection> {
        self.submit(id, key, value, reservation, Box::new(completed))
    }

    fn submit(
        &self,
        id: RequestId,
        key: Key,
        value: Value,
        reservation: Reservation,
        result: ReplyTo,
    ) -> Result<(), Rejection> {
        self.0.metrics.set_count.fetch_add(1, Relaxed);
        let queued = (|| {
            if key.as_bytes().len() > self.0.config.key
                || value.as_bytes().len() > self.0.config.value
                || format::record_len(self.0.record_format, &key, &value) > self.0.config.batch
            {
                return Err(Rejection::TooLarge);
            }
            if !reservation.covers(
                &self.0.metrics,
                key.as_bytes().len() + value.as_bytes().len(),
            ) {
                return Err(Rejection::Busy);
            }
            let done = self
                .0
                .driver
                .as_ref()
                .map(|_| Arc::new(AtomicBool::new(false)));
            let result = if let Some(done) = done.clone() {
                Box::new(move |receipt| {
                    done.store(true, Release);
                    result(receipt);
                }) as ReplyTo
            } else {
                result
            };
            let job = Job {
                tenant: Arc::clone(&self.1),
                key,
                value,
                reservation,
                result,
                queued_at: Instant::now(),
            };
            let bytes = job.encoded_len(self.0.record_format);
            self.admit(Work::Set(job), Some((id, bytes)))?;
            if let (Some(mutex), Some(done)) = (&self.0.driver, done) {
                let metrics = &self.0.metrics;
                metrics.mutex_writer_submissions.fetch_add(1, Relaxed);
                let start = Instant::now();
                let guard = match mutex.try_lock() {
                    Ok(guard) => Some(guard),
                    Err(std::sync::TryLockError::WouldBlock) => {
                        metrics.mutex_writer_contentions.fetch_add(1, Relaxed);
                        mutex.lock().ok()
                    }
                    Err(std::sync::TryLockError::Poisoned(_)) => None,
                };
                metrics
                    .mutex_writer_lock_wait_ns
                    .fetch_add(elapsed(start), Relaxed);
                if let Some(mut guard) = guard {
                    if let Some(driver) = guard.as_mut() {
                        driver.until(&done);
                    }
                } else {
                    self.0.disabled.store(true, Release);
                    if let Err(poison) = mutex.lock() {
                        drop(poison.into_inner().take());
                    }
                }
            }
            Ok(())
        })();
        queued.inspect_err(|&reason| self.0.metrics.reject(reason))
    }

    fn admit(&self, job: Work, observed: Option<(RequestId, usize)>) -> Result<(), Rejection> {
        let gate = self
            .0
            .admission
            .lock()
            .map_err(|_| Rejection::WritesUnavailable)?;
        if self.is_stopping() || (matches!(job, Work::Set(_)) && self.0.disabled.load(Acquire)) {
            return Err(Rejection::WritesUnavailable);
        }
        let tx = gate.as_ref().ok_or(Rejection::WritesUnavailable)?;
        if let Err(error) = tx.try_send(job) {
            drop(gate);
            return Err(match error {
                TrySendError::Full(_) => Rejection::Busy,
                TrySendError::Disconnected(_) => Rejection::WritesUnavailable,
            });
        }
        if let Some((id, bytes)) = observed {
            self.0
                .faults
                .event("queued_admission", id.connection, id.request, bytes);
        }
        Ok(())
    }

    pub fn is_stopping(&self) -> bool {
        self.0.stopping.load(Acquire)
    }

    pub fn stop_admission(&self) {
        let mut gate = self.0.admission.lock().unwrap_or_else(|e| e.into_inner());
        self.0.stopping.store(true, Release);
        if let Some(tx) = gate.take() {
            self.0.faults.event("admission_stopped", 0, 0, 0);
            drop(tx);
        }
    }

    pub(crate) fn record_body_reservation(&self, id: RequestId, bytes: usize) {
        self.0
            .faults
            .event("body_reserved", id.connection, id.request, bytes);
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
