use crate::{
    Key, Rejection, SharedValue, TenantId, Value, WriteError,
    disk::{self, Active, Directory},
    format::{self, Manifest, SEGMENT_HEADER, Sealed, SegmentId, VerifiedRecord},
    support::{Config, Faults, Metrics, Reservation, elapsed},
};
use std::{
    collections::HashMap,
    fs::{self, OpenOptions},
    io::{self, BufWriter, Write},
    sync::{
        Arc, RwLock,
        atomic::{
            AtomicBool,
            Ordering::{Acquire, Relaxed, Release},
        },
        mpsc::{Receiver, RecvTimeoutError},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

#[derive(Default)]
struct Map {
    values: HashMap<Key, SharedValue>,
    logical: usize,
}

impl Map {
    fn replay(&mut self, key: Key, value: Value) -> io::Result<()> {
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
    id: TenantId,
    map: RwLock<Map>,
}

impl Tenant {
    pub(crate) fn get(
        &self,
        key: &Key,
        reservation: &mut Reservation,
        metrics: &Metrics,
    ) -> Result<Option<SharedValue>, Rejection> {
        let before = Instant::now();
        let map = self.map.read().map_err(|_| Rejection::WritesUnavailable)?;
        metrics.get_lock_wait_ns.fetch_add(elapsed(before), Relaxed);
        let value = map.values.get(key);
        if let Some(value) = value {
            reservation.add(value.as_bytes().len())?;
        }
        Ok(value.cloned())
    }
}

// Not constructible outside the writer's sync-and-publish path.
pub(crate) struct Commit(());
pub(crate) type Receipt = Result<Commit, WriteError>;

pub(crate) type ReplyTo = Box<dyn FnOnce(Result<(), WriteError>) + Send>;

pub(crate) struct Job {
    pub(crate) tenant: Arc<Tenant>,
    pub(crate) key: Key,
    pub(crate) value: Value,
    pub(crate) reservation: Reservation,
    pub(crate) result: ReplyTo,
    pub(crate) queued_at: Instant,
}

impl Job {
    pub(crate) fn encoded_len(&self) -> usize {
        format::record_len(&self.key, &self.value)
    }
}

struct Batch {
    first: Job,
    rest: Vec<Job>,
    bytes: usize,
}

impl Batch {
    fn drain(first: Job, rx: &Receiver<Job>, pending: &mut Option<Job>, limit: usize) -> Self {
        let mut bytes = first.encoded_len();
        let mut rest = Vec::new();
        while bytes < limit {
            let Ok(job) = rx.try_recv() else { break };
            let len = job.encoded_len();
            if len > limit - bytes || job.tenant.id != first.tenant.id {
                *pending = Some(job);
                break;
            }
            bytes += len;
            rest.push(job);
        }
        Self { first, rest, bytes }
    }
    fn iter(&self) -> impl Iterator<Item = &Job> {
        std::iter::once(&self.first).chain(&self.rest)
    }
    fn into_jobs(self) -> impl Iterator<Item = Job> {
        std::iter::once(self.first).chain(self.rest)
    }
}

struct Prepared {
    key: Key,
    value: SharedValue,
    reservation: Reservation,
    result: ReplyTo,
}

pub(crate) struct Writer {
    dir: Arc<Directory>,
    config: Arc<Config>,
    faults: Arc<Faults>,
    metrics: Arc<Metrics>,
    stopping: Arc<AtomicBool>,
    disabled: Arc<AtomicBool>,
    // Keeps recovered tenants other than the configured tenant resident.
    _registry: HashMap<TenantId, Arc<Tenant>>,
    logical: usize,
    disk_bytes: u64,
    manifest: Manifest,
    active: Active,
    // May run ahead of the manifest when an output is staged.
    last_id: SegmentId,
    compaction: Option<Compaction>,
    last_attempt: Option<SegmentId>,
}

pub(crate) struct Runtime {
    pub(crate) dir: Arc<Directory>,
    pub(crate) config: Arc<Config>,
    pub(crate) faults: Arc<Faults>,
    pub(crate) metrics: Arc<Metrics>,
    pub(crate) stopping: Arc<AtomicBool>,
    pub(crate) disabled: Arc<AtomicBool>,
}

impl Writer {
    pub(crate) fn recover(runtime: Runtime) -> io::Result<(Self, Arc<Tenant>)> {
        let Runtime {
            dir,
            config,
            faults,
            metrics,
            stopping,
            disabled,
        } = runtime;
        let before = Instant::now();
        let mut recovered: HashMap<TenantId, Map> = HashMap::new();
        let (manifest, active, disk_bytes) = dir.recover(|record: VerifiedRecord| {
            let (id, key, value) = record.into_parts();
            if !recovered.contains_key(&id) {
                recovered.try_reserve(1).map_err(io::Error::other)?;
            }
            recovered.entry(id).or_default().replay(key, value)
        })?;
        recovered.entry(config.tenant).or_default();
        let logical = recovered
            .values()
            .try_fold(0usize, |total, map| total.checked_add(map.logical))
            .ok_or_else(|| format::invalid("node quota accounting overflow"))?;
        let registry: HashMap<_, _> = recovered
            .into_iter()
            .map(|(id, map)| {
                (
                    id,
                    Arc::new(Tenant {
                        id,
                        map: RwLock::new(map),
                    }),
                )
            })
            .collect();
        let tenant = registry
            .get(&config.tenant)
            .cloned()
            .ok_or_else(|| format::invalid("configured tenant missing from registry"))?;
        let last_id = manifest.high_water;
        metrics.disk(disk_bytes);
        metrics.recovery_ns.store(elapsed(before), Relaxed);
        Ok((
            Self {
                dir,
                config,
                faults,
                metrics,
                stopping,
                disabled,
                _registry: registry,
                logical,
                disk_bytes,
                manifest,
                active,
                last_id,
                compaction: None,
                last_attempt: None,
            },
            tenant,
        ))
    }

    pub(crate) fn run(mut self, rx: Receiver<Job>) {
        let mut pending = None;
        loop {
            self.poll_compaction();
            self.maybe_compact();
            let first = if let Some(job) = pending.take() {
                job
            } else {
                match rx.recv_timeout(Duration::from_millis(10)) {
                    Ok(job) => job,
                    Err(RecvTimeoutError::Timeout) => continue,
                    Err(RecvTimeoutError::Disconnected) => break,
                }
            };
            let batch = Batch::drain(first, &rx, &mut pending, self.config.batch);
            self.process(batch);
        }
        if let Some(running) = self.compaction.take() {
            if running.thread.join().is_err() {
                eprintln!("compaction worker panicked during shutdown");
            }
            self.remove_temp();
        }
        match self.dir.segment_bytes() {
            Ok(bytes) => self.metrics.disk(bytes),
            Err(e) => eprintln!("measuring final log bytes: {e}"),
        }
    }

    fn receipt(&self, tx: ReplyTo, result: Receipt) {
        match &result {
            Ok(_) => {
                self.metrics.committed_count.fetch_add(1, Relaxed);
            }
            Err(WriteError::Rejected(reason)) => self.metrics.reject(*reason),
            Err(WriteError::OutcomeUnknown) => {
                self.metrics.unknown_count.fetch_add(1, Relaxed);
            }
        }
        // A disconnected client does not cancel an admitted SET.
        if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| tx(result.map(|_| ()))))
            .is_err()
        {
            eprintln!("SET completion callback panicked");
        }
    }

    fn reject_job(&self, job: Job, reason: Rejection) {
        let Job { result, .. } = job;
        self.receipt(result, Err(reason.into()));
    }

    fn fail_closed(&self, phase: &str, error: &io::Error) {
        self.disabled.store(true, Release);
        eprintln!("writes disabled ({phase}): {error}");
    }

    fn integrity_failure(&self, phase: &str) {
        self.fail_closed(phase, &io::Error::other("tenant map poisoned"));
        self.stopping.store(true, Release);
    }

    fn next_id(&mut self) -> io::Result<SegmentId> {
        self.last_id = SegmentId(
            self.last_id
                .0
                .checked_add(1)
                .ok_or_else(|| format::invalid("segment IDs exhausted"))?,
        );
        Ok(self.last_id)
    }

    fn rotate(&mut self) -> io::Result<()> {
        let id = self.next_id()?;
        let new = self.dir.create_active(id)?;
        self.disk_bytes += SEGMENT_HEADER as u64;
        self.metrics.disk(self.disk_bytes);
        let mut manifest = self.manifest.clone();
        manifest.generation = disk::next_generation(manifest.generation)?;
        manifest.high_water = self.last_id;
        manifest.sealed.push(self.active.sealed());
        manifest.active = id;
        self.faults.point("rotation_before_manifest")?;
        self.dir.install(&manifest, Some(&self.faults))?;
        let _ = std::mem::replace(&mut self.active, new).seal();
        self.manifest = manifest;
        Ok(())
    }

    fn process(&mut self, batch: Batch) {
        debug_assert!(batch.bytes <= self.config.batch);
        for job in batch.iter() {
            self.metrics
                .queue_wait_ns
                .fetch_add(elapsed(job.queued_at), Relaxed);
        }
        if self.disabled.load(Acquire) {
            for job in batch.into_jobs() {
                self.reject_job(job, Rejection::WritesUnavailable);
            }
            return;
        }
        let tenant = Arc::clone(&batch.first.tenant);
        let plan = match self.plan(&tenant, &batch) {
            Ok(plan) => plan,
            Err(()) => {
                for job in batch.into_jobs() {
                    self.reject_job(job, Rejection::WritesUnavailable);
                }
                return;
            }
        };
        let mut prepared = Vec::new();
        for (job, decision) in batch.into_jobs().zip(plan.decisions) {
            if let Err(reason) = decision {
                self.reject_job(job, reason);
            } else {
                let Job {
                    key,
                    value,
                    reservation,
                    result,
                    ..
                } = job;
                prepared.push(Prepared {
                    key,
                    value: Arc::new(value),
                    reservation,
                    result,
                });
            }
        }
        if prepared.is_empty() {
            return;
        }
        let mut replies = Vec::with_capacity(prepared.len());
        let written = self.persist(tenant.id, &prepared, plan.bytes, plan.rotate);
        let result = match written {
            Ok(()) => {
                let before = Instant::now();
                let published = self.publish(&tenant, prepared, &mut replies, plan.tenant_logical);
                self.metrics
                    .publication_ns
                    .fetch_add(elapsed(before), Relaxed);
                if published {
                    self.logical = plan.node_logical;
                    match self.faults.point("after_publish") {
                        Ok(()) => Ok(()),
                        Err(e) => {
                            self.fail_closed("after publication", &e);
                            Err(WriteError::OutcomeUnknown)
                        }
                    }
                } else {
                    Err(WriteError::OutcomeUnknown)
                }
            }
            Err(e) => {
                replies.extend(prepared.into_iter().map(|job| job.result));
                Err(e)
            }
        };
        for tx in replies {
            self.receipt(tx, result.map(|()| Commit(())));
        }
    }

    fn plan(&self, tenant: &Tenant, batch: &Batch) -> Result<Plan, ()> {
        let Some(map) = tenant.map.read().ok() else {
            self.integrity_failure("planning publication");
            return Err(());
        };
        let mut tenant_logical = map.logical;
        let mut node_logical = self.logical;
        let mut prior = HashMap::<&[u8], usize>::new();
        let mut new_keys = 0;
        let mut bytes = 0u64;
        let available = self
            .config
            .disk
            .saturating_sub(self.disk_bytes)
            .saturating_sub(self.compaction.as_ref().map_or(0, |c| c.reserved));
        let mut rotate = false;
        let decisions = batch
            .iter()
            .map(|job| {
                let key = job.key.as_bytes();
                let val = job.value.as_bytes().len();
                let old = prior
                    .get(key)
                    .copied()
                    .or_else(|| map.values.get(key).map(|v| v.as_bytes().len()));
                let new_delta = val + if old.is_some() { 0 } else { key.len() };
                let old_bytes = old.unwrap_or(0);
                let tenant_next = quota(
                    tenant_logical,
                    old_bytes,
                    new_delta,
                    self.config.tenant_quota,
                )?;
                let node_next = quota(node_logical, old_bytes, new_delta, self.config.node_quota)?;
                let next_bytes = bytes + job.encoded_len() as u64;
                let next_rotate = self.active.len() > SEGMENT_HEADER as u64
                    && self.active.len().saturating_add(next_bytes) > self.config.segment;
                if next_bytes.saturating_add(if next_rotate {
                    SEGMENT_HEADER as u64
                } else {
                    0
                }) > available
                {
                    return Err(Rejection::DiskLimit);
                }
                new_keys += usize::from(old.is_none());
                prior.insert(key, val);
                tenant_logical = tenant_next;
                node_logical = node_next;
                bytes = next_bytes;
                rotate = next_rotate;
                Ok(())
            })
            .collect();
        drop(map);
        if new_keys != 0 {
            let Some(mut map) = tenant.map.write().ok() else {
                self.integrity_failure("reserving map capacity");
                return Err(());
            };
            if map.values.try_reserve(new_keys).is_err() {
                return Ok(Plan {
                    decisions: batch
                        .iter()
                        .map(|_| Err(Rejection::QuotaExceeded))
                        .collect(),
                    tenant_logical,
                    node_logical,
                    bytes: 0,
                    rotate: false,
                });
            }
        }
        Ok(Plan {
            decisions,
            tenant_logical,
            node_logical,
            bytes,
            rotate,
        })
    }

    fn persist(
        &mut self,
        tenant: TenantId,
        jobs: &[Prepared],
        bytes: u64,
        rotate: bool,
    ) -> Result<(), WriteError> {
        let before_append = (|| {
            if rotate {
                self.rotate()?;
            }
            self.faults.point("before_append")?;
            self.faults.partial()
        })();
        let partial = match before_append {
            Ok(partial) => partial,
            Err(e) => {
                self.fail_closed("before append", &e);
                return Err(Rejection::WritesUnavailable.into());
            }
        };
        self.metrics.batch_count.fetch_add(1, Relaxed);
        self.metrics
            .batch_records
            .fetch_add(jobs.len() as u64, Relaxed);
        self.metrics.batch_bytes.fetch_add(bytes, Relaxed);
        self.metrics
            .max_batch_records
            .fetch_max(jobs.len() as u64, Relaxed);
        self.metrics.max_batch_bytes.fetch_max(bytes, Relaxed);
        let start = Instant::now();
        let append = if let Some(limit) = partial {
            let mut out = PrefixWriter {
                file: self.active.append_handle(),
                left: limit,
            };
            encode(&mut out, tenant, jobs)
                .and(Err(io::Error::other("injected partial append failure")))
        } else {
            let mut out = BufWriter::with_capacity(64 << 10, self.active.append_handle());
            let result = encode(&mut out, tenant, jobs).and_then(|()| out.flush());
            // Do not let Drop retry a failed flush after an uncertain write.
            let _ = out.into_parts();
            result
        };
        self.metrics.append_ns.fetch_add(elapsed(start), Relaxed);
        let result = append.and_then(|()| {
            self.active.advance(bytes);
            self.disk_bytes += bytes;
            self.metrics.disk(self.disk_bytes);
            self.faults.point("after_append")?;
            self.faults.point("before_sync")?;
            let start = Instant::now();
            let synced = self.active.sync();
            self.metrics.sync_count.fetch_add(1, Relaxed);
            self.metrics.sync_ns.fetch_add(elapsed(start), Relaxed);
            synced?;
            self.faults.point("after_sync")?;
            self.faults.point("before_publish")
        });
        result.map_err(|e| {
            self.fail_closed("append, sync, or before publication", &e);
            WriteError::OutcomeUnknown
        })
    }

    fn publish(
        &self,
        tenant: &Tenant,
        prepared: Vec<Prepared>,
        replies: &mut Vec<ReplyTo>,
        logical: usize,
    ) -> bool {
        let Some(mut map) = tenant.map.write().ok() else {
            self.integrity_failure("publication");
            replies.extend(prepared.into_iter().map(|job| job.result));
            return false;
        };
        for Prepared {
            key,
            value,
            reservation,
            result,
        } in prepared
        {
            // On replacement HashMap keeps its existing key and drops this one.
            map.values.insert(key, value);
            drop(reservation);
            replies.push(result);
        }
        map.logical = logical;
        true
    }

    fn maybe_compact(&mut self) {
        if self.compaction.is_some() || self.disabled.load(Acquire) || self.stopping.load(Acquire) {
            return;
        }
        let Some(last) = self.manifest.sealed.last() else {
            return;
        };
        if self.last_attempt == Some(last.id) {
            return;
        }
        let sealed_bytes = self
            .manifest
            .sealed
            .iter()
            .fold(0u64, |sum, s| sum.saturating_add(s.len));
        let max_worthwhile =
            (sealed_bytes / 2).min(sealed_bytes.saturating_sub(self.config.reclaim));
        if max_worthwhile < SEGMENT_HEADER as u64 {
            return;
        }
        // Leave room for incoming writes and a small allowance for metadata.
        let write_room = (self.config.disk / 10).min(self.config.segment);
        let filesystem_room = (self.config.disk / 100).min(1 << 20);
        let output_limit = max_worthwhile.min(
            self.config
                .disk
                .saturating_sub(self.disk_bytes)
                .saturating_sub(write_room + filesystem_room),
        );
        if output_limit < SEGMENT_HEADER as u64 {
            return;
        }
        self.last_attempt = Some(last.id);
        let prefix_bytes = std::mem::size_of_val(self.manifest.sealed.as_slice());
        let Some(memory) = self.config.compaction_memory.checked_sub(prefix_bytes) else {
            return;
        };
        let id = match self.next_id() {
            Ok(id) => id,
            Err(e) => {
                self.fail_closed("allocating compaction segment", &e);
                return;
            }
        };
        let prefix = Arc::<[Sealed]>::from(self.manifest.sealed.as_slice());
        let input = Arc::clone(&prefix);
        let dir = Arc::clone(&self.dir);
        let faults = Arc::clone(&self.faults);
        let stopping = Arc::clone(&self.stopping);
        let worker = thread::Builder::new()
            .name("kv-compactor".into())
            .spawn(move || compact(&dir, &faults, &stopping, &input, id, memory, output_limit));
        match worker {
            Ok(thread) => {
                self.compaction = Some(Compaction {
                    thread,
                    prefix,
                    id,
                    reserved: output_limit + filesystem_room,
                })
            }
            Err(e) => eprintln!("starting compactor: {e}"),
        }
    }

    fn poll_compaction(&mut self) {
        if !self
            .compaction
            .as_ref()
            .is_some_and(|r| r.thread.is_finished())
        {
            return;
        }
        let Some(running) = self.compaction.take() else {
            return;
        };
        let output = match running.thread.join() {
            Ok(Ok(output)) => output,
            Ok(Err(e)) => {
                self.fail_closed("building compaction output", &e);
                self.remove_temp();
                return;
            }
            Err(_) => {
                self.fail_closed("compaction worker", &io::Error::other("worker panicked"));
                self.remove_temp();
                return;
            }
        };
        let Some((len, duration)) = output else {
            self.remove_temp();
            return;
        };
        self.metrics.disk(self.disk_bytes + len);
        if self.disabled.load(Acquire) || self.stopping.load(Acquire) {
            self.remove_temp();
            self.metrics.disk(self.disk_bytes);
            return;
        }
        if let Err(e) = self.install_compaction(running.id, &running.prefix, len, duration) {
            self.fail_closed("installing compaction", &e);
            // No cleanup: at or after rename some or all of these names can
            // be needed. Only a later successful recovery may remove them.
        }
    }

    fn install_compaction(
        &mut self,
        id: SegmentId,
        prefix: &[Sealed],
        len: u64,
        duration: u64,
    ) -> io::Result<()> {
        if !self.manifest.sealed.starts_with(prefix) {
            return Err(format::invalid("compaction prefix changed"));
        }
        self.faults.point("compaction_before_manifest")?;
        self.dir.finish_output(id)?;
        self.disk_bytes += len;
        let mut manifest = self.manifest.clone();
        manifest.generation = disk::next_generation(manifest.generation)?;
        manifest.high_water = self.last_id;
        manifest.sealed.splice(..prefix.len(), [Sealed { id, len }]);
        self.dir.install(&manifest, Some(&self.faults))?;
        self.manifest = manifest;
        self.metrics.compaction_count.fetch_add(1, Relaxed);
        self.metrics.compaction_bytes.fetch_add(len, Relaxed);
        self.metrics.compaction_ns.fetch_add(duration, Relaxed);
        self.faults.point("compaction_after_manifest")?;
        self.faults.point("before_obsolete_delete")?;
        for &sealed in prefix {
            self.dir.remove_sealed(sealed)?;
        }
        self.dir.sync()?;
        self.disk_bytes -= prefix.iter().map(|s| s.len).sum::<u64>();
        self.metrics.disk(self.disk_bytes);
        // Do not immediately rewrite a lone already-compacted segment.
        // If a rotation extended the prefix while output was written, attempt
        // that new prefix next; newer records still replay last.
        self.last_attempt = Some(id);
        Ok(())
    }

    fn remove_temp(&self) {
        if let Err(e) = fs::remove_file(self.dir.temp_path())
            && e.kind() != io::ErrorKind::NotFound
        {
            self.fail_closed("removing staged compaction", &e);
        }
    }
}

struct Plan {
    decisions: Vec<Result<(), Rejection>>,
    tenant_logical: usize,
    node_logical: usize,
    bytes: u64,
    rotate: bool,
}

fn quota(current: usize, remove: usize, add: usize, limit: usize) -> Result<usize, Rejection> {
    let after = (current - remove)
        .checked_add(add)
        .ok_or(Rejection::QuotaExceeded)?;
    if after > limit && after > current {
        return Err(Rejection::QuotaExceeded);
    }
    Ok(after)
}

fn encode(out: &mut impl Write, tenant: TenantId, jobs: &[Prepared]) -> io::Result<()> {
    for job in jobs {
        format::write_record(out, tenant, &job.key, &job.value)?;
    }
    Ok(())
}

struct PrefixWriter<'a> {
    file: &'a mut std::fs::File,
    left: usize,
}
impl Write for PrefixWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let count = self.file.write(&bytes[..self.left.min(bytes.len())])?;
        self.left -= count;
        Ok(count)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

struct Compaction {
    thread: JoinHandle<io::Result<Option<(u64, u64)>>>,
    prefix: Arc<[Sealed]>,
    id: SegmentId,
    reserved: u64,
}

fn compact(
    dir: &Directory,
    faults: &Faults,
    stopping: &AtomicBool,
    prefix: &[Sealed],
    id: SegmentId,
    memory: usize,
    disk: u64,
) -> io::Result<Option<(u64, u64)>> {
    // Includes hash table slack and each owned Vec header; I/O uses one fixed
    // buffer and a transient payload, charged before reading it.
    const ENTRY_HEADROOM: usize = 256;
    const BUFFER: usize = 8 << 10;
    let start = Instant::now();
    let mut latest = HashMap::<TenantId, HashMap<Key, Value>>::new();
    let mut live = BUFFER;
    let mut size = SEGMENT_HEADER as u64;
    if memory < live {
        return Ok(None);
    }
    for sealed in prefix {
        let mut replay = dir.open_replay(sealed.id, Some(sealed.len))?;
        loop {
            if stopping.load(Acquire) {
                return Ok(None);
            }
            let record = match replay.next(memory - live) {
                Ok(Some(record)) => record,
                Ok(None) => break,
                Err(e) if e.kind() == io::ErrorKind::OutOfMemory => return Ok(None),
                Err(e) => return Err(e),
            };
            let encoded = record.encoded_len() as u64;
            let (tenant, key, value) = record.into_parts();
            let is_new_tenant = !latest.contains_key(&tenant);
            if is_new_tenant && (memory - live < ENTRY_HEADROOM || latest.try_reserve(1).is_err()) {
                return Ok(None);
            }
            let map = latest.entry(tenant).or_default();
            if is_new_tenant {
                live += ENTRY_HEADROOM;
            }
            if let Some(old) = map.get(&key) {
                live = live - old.as_bytes().len() + value.as_bytes().len();
                size = size - format::record_len(&key, old) as u64 + encoded;
            } else {
                let cost = key.as_bytes().len() + value.as_bytes().len() + ENTRY_HEADROOM;
                if cost > memory - live || map.try_reserve(1).is_err() {
                    return Ok(None);
                }
                live += cost;
                size += encoded;
            }
            map.insert(key, value);
        }
    }
    if size > disk || stopping.load(Acquire) {
        return Ok(None);
    }
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(dir.temp_path())?;
    let mut out = BufWriter::with_capacity(BUFFER, file);
    let written = (|| {
        format::write_segment_header(&mut out, id)?;
        for (tenant, values) in latest {
            for (key, value) in values {
                if stopping.load(Acquire) {
                    return Ok(false);
                }
                format::write_record(&mut out, tenant, &key, &value)?;
            }
        }
        out.flush()?;
        Ok::<_, io::Error>(true)
    })();
    let (file, _) = out.into_parts();
    if !written? {
        return Ok(None);
    }
    file.sync_all()?;
    dir.sync()?;
    faults.point("compaction_output_synced")?;
    Ok(Some((size, elapsed(start))))
}
