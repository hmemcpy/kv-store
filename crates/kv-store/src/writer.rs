use crate::{
    Key, Rejection, SharedValue, TenantId, Value, WriteError,
    disk::{self, Active, Directory},
    experiment::Experiment,
    format::{self, Manifest, SEGMENT_HEADER, Sealed, SegmentId, VerifiedRecord},
    map::{Index, Lookup, Recovered, Snapshot, Tenant},
    queue::Receiver,
    support::{Config, Faults, Metrics, Reservation, elapsed},
};
use std::{
    cell::RefCell,
    collections::{HashMap, HashSet},
    fs::{self, OpenOptions},
    io::{self, BufWriter, Write},
    sync::{
        Arc,
        atomic::{
            AtomicBool, AtomicU64,
            Ordering::{Acquire, Relaxed, Release},
        },
        mpsc::{RecvTimeoutError, SyncSender},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

// Early acknowledgements never construct a durable completion.
#[derive(Clone, Copy)]
enum Completion {
    Durable,
    Early,
}
type Receipt = Result<Completion, WriteError>;

pub(crate) type ReplyTo = Box<dyn FnOnce(Result<(), WriteError>) + Send>;
pub(crate) type ReadReply = Result<Option<crate::ReadLease>, Rejection>;

pub(crate) enum Work {
    Set(Job),
    Get {
        tenant: Arc<Tenant>,
        key: Key,
        reservation: Reservation,
        result: SyncSender<ReadReply>,
        queued_at: Instant,
    },
}

pub(crate) struct Job {
    pub(crate) tenant: Arc<Tenant>,
    pub(crate) key: Key,
    pub(crate) value: Value,
    pub(crate) reservation: Reservation,
    pub(crate) result: ReplyTo,
    pub(crate) queued_at: Instant,
}

impl Job {
    pub(crate) fn encoded_len(&self, record_format: format::RecordFormat) -> usize {
        format::record_len(record_format, &self.key, &self.value)
    }
}

struct Batch {
    first: Job,
    rest: Vec<Job>,
    bytes: usize,
}

impl Batch {
    fn drain(
        first: Job,
        rx: &Receiver<Work>,
        pending: &mut Option<Work>,
        config: &Config,
        record_format: format::RecordFormat,
    ) -> Self {
        let mut bytes = first.encoded_len(record_format);
        let mut rest = Vec::new();
        let deadline = Instant::now() + config.batch_window;
        while bytes < config.batch && config.experiment != Experiment::SyncEach {
            let work = if config.batch_window.is_zero() {
                rx.try_recv().ok()
            } else if let Some(wait) = deadline.checked_duration_since(Instant::now()) {
                rx.recv_timeout(wait).ok()
            } else {
                None
            };
            let Some(work) = work else { break };
            let Work::Set(job) = work else {
                *pending = Some(work);
                break;
            };
            let len = job.encoded_len(record_format);
            if len > config.batch - bytes || job.tenant.id != first.tenant.id {
                *pending = Some(Work::Set(job));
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
    registry: HashMap<TenantId, Arc<Tenant>>,
    loop_indexes: HashMap<TenantId, RefCell<Index>>,
    logical: usize,
    disk_bytes: u64,
    manifest: Manifest,
    active: Active,
    // May run ahead of the manifest when an output is staged.
    last_id: SegmentId,
    compaction: Option<Compaction>,
    last_attempt: Option<SegmentId>,
    dirty: Option<Dirty>,
    late_space: Option<Arc<Space>>,
}

struct Space {
    used: AtomicU64,
    limit: u64,
}

impl Space {
    fn charge(&self, bytes: u64) -> bool {
        self.used
            .fetch_update(Relaxed, Relaxed, |used| {
                used.checked_add(bytes).filter(|&next| next <= self.limit)
            })
            .is_ok()
    }
}

struct Dirty {
    since: Instant,
    records: u64,
    bytes: u64,
}

pub(crate) struct Runtime {
    pub(crate) dir: Arc<Directory>,
    pub(crate) config: Arc<Config>,
    pub(crate) faults: Arc<Faults>,
    pub(crate) metrics: Arc<Metrics>,
    pub(crate) stopping: Arc<AtomicBool>,
    pub(crate) disabled: Arc<AtomicBool>,
}

pub(crate) struct Driver {
    writer: Writer,
    rx: Receiver<Work>,
    pending: Option<Work>,
}

impl Driver {
    pub(crate) fn new(writer: Writer, rx: Receiver<Work>) -> Self {
        Self {
            writer,
            rx,
            pending: None,
        }
    }

    // A connection worker owns the writer mutex while it drives its queued
    // operation. Any other operations it drains share the ordinary batch path.
    pub(crate) fn until(&mut self, done: &AtomicBool) {
        while !done.load(Acquire) {
            if self
                .writer
                .step(&self.rx, &mut self.pending, Duration::ZERO)
                .is_err()
            {
                break;
            }
        }
    }

    pub(crate) fn run(mut self) {
        while self
            .writer
            .step(&self.rx, &mut self.pending, Duration::from_millis(10))
            != Err(RecvTimeoutError::Disconnected)
        {}
        self.writer.finish();
    }

    pub(crate) fn finish(&mut self) {
        while self
            .writer
            .step(&self.rx, &mut self.pending, Duration::ZERO)
            .is_ok()
        {}
        self.writer.finish();
    }
}

impl Writer {
    pub(crate) fn recover(runtime: Runtime) -> io::Result<Self> {
        let Runtime {
            dir,
            config,
            faults,
            metrics,
            stopping,
            disabled,
        } = runtime;
        let before = Instant::now();
        let mut recovered: HashMap<TenantId, Recovered> = HashMap::new();
        let (manifest, active, disk_bytes) = dir.recover(|record: VerifiedRecord| {
            let (id, key, value) = record.into_parts();
            if !recovered.contains_key(&id) {
                recovered.try_reserve(1).map_err(io::Error::other)?;
            }
            recovered.entry(id).or_default().apply(key, value)
        })?;
        recovered.entry(config.tenant).or_default();
        for &(tenant, _) in &config.listeners {
            recovered.entry(tenant).or_default();
        }
        let logical = recovered
            .values()
            .try_fold(0usize, |total, map| total.checked_add(map.logical))
            .ok_or_else(|| format::invalid("node quota accounting overflow"))?;
        let loop_indexes = if config.experiment == Experiment::CommandLoop {
            recovered
                .iter_mut()
                .map(|(&id, map)| {
                    (
                        id,
                        RefCell::new(Index::Hash(std::mem::take(&mut map.values))),
                    )
                })
                .collect()
        } else {
            HashMap::new()
        };
        let registry = Tenant::registry(recovered, config.experiment, &metrics);
        let last_id = manifest.high_water;
        let late_space = (config.experiment == Experiment::LateCompaction).then(|| {
            Arc::new(Space {
                used: AtomicU64::new(disk_bytes),
                limit: config.disk,
            })
        });
        metrics.disk(disk_bytes);
        metrics.recovery_ns.store(elapsed(before), Relaxed);
        Ok(Self {
            dir,
            config,
            faults,
            metrics,
            stopping,
            disabled,
            registry,
            loop_indexes,
            logical,
            disk_bytes,
            manifest,
            active,
            last_id,
            compaction: None,
            last_attempt: None,
            dirty: None,
            late_space,
        })
    }

    pub(crate) fn registry(&self) -> &HashMap<TenantId, Arc<Tenant>> {
        &self.registry
    }

    fn step(
        &mut self,
        rx: &Receiver<Work>,
        pending: &mut Option<Work>,
        wait: Duration,
    ) -> Result<(), RecvTimeoutError> {
        if self
            .dirty
            .as_ref()
            .is_some_and(|d| d.since.elapsed() >= self.config.background_sync)
        {
            self.sync_dirty();
        }
        let wait = self.dirty.as_ref().map_or(wait, |d| {
            wait.min(
                self.config
                    .background_sync
                    .saturating_sub(d.since.elapsed()),
            )
        });
        self.poll_compaction();
        self.maybe_compact();
        let job = match pending.take() {
            Some(work) => work,
            None => rx.recv_timeout(wait)?,
        };
        match job {
            Work::Set(first) => {
                let batch =
                    Batch::drain(first, rx, pending, &self.config, self.dir.record_format());
                self.process(batch);
            }
            Work::Get {
                tenant,
                key,
                reservation,
                result,
                queued_at,
            } => {
                self.metrics.command_loop_get_count.fetch_add(1, Relaxed);
                self.metrics
                    .command_loop_get_wait_ns
                    .fetch_add(elapsed(queued_at), Relaxed);
                drop(reservation);
                let read = self
                    .loop_indexes
                    .get(&tenant.id)
                    .ok_or(Rejection::WritesUnavailable)
                    .and_then(|index| {
                        crate::ReadLease::lookup_local(
                            &index.borrow(),
                            &key,
                            Reservation::new(self.metrics.clone(), self.config.inflight),
                        )
                    });
                let _ = result.send(read);
            }
        }
        Ok(())
    }

    fn finish(&mut self) {
        self.sync_dirty();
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
            Ok(Completion::Durable) => {
                self.metrics.committed_count.fetch_add(1, Relaxed);
            }
            Ok(Completion::Early) => {}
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
        let snapshot = tenant.build_snapshot(
            prepared.iter().map(|job| (&job.key, &job.value)),
            plan.tenant_logical,
            &self.metrics,
        );
        let groups = self.assignment_groups(&tenant, &prepared);
        let earlier = self.config.experiment == Experiment::PublishBeforeSync;
        let background = self.config.experiment == Experiment::BackgroundSync;
        let records = prepared.len() as u64;
        let mut replies = Vec::with_capacity(prepared.len());
        let release = |Prepared {
                           key,
                           value,
                           reservation,
                           result,
                       }| {
            drop((key, value, reservation));
            result
        };
        let result = self
            .append(tenant.id, &prepared, plan.bytes, plan.rotate)
            .and_then(|()| {
                if !earlier && !background {
                    self.sync_active()
                        .map_err(|()| WriteError::OutcomeUnknown)?;
                }
                self.hook("before_publish")?;
                let before = Instant::now();
                if !self.publish(
                    &tenant,
                    &mut prepared,
                    groups,
                    snapshot,
                    plan.tenant_logical,
                ) {
                    return Err(WriteError::OutcomeUnknown);
                }
                self.logical = plan.node_logical;
                replies.extend(prepared.drain(..).map(release));
                self.metrics
                    .publication_ns
                    .fetch_add(elapsed(before), Relaxed);
                self.hook("after_publish")?;
                if earlier {
                    self.sync_active()
                        .map_err(|()| WriteError::OutcomeUnknown)?;
                }
                Ok(())
            });
        if result.is_ok() && background {
            let dirty = self.dirty.get_or_insert_with(|| Dirty {
                since: Instant::now(),
                records: 0,
                bytes: 0,
            });
            dirty.records += records;
            dirty.bytes += plan.bytes;
            self.metrics.early_ack_records.fetch_add(records, Relaxed);
            self.metrics
                .peak_unsynced_ack_records
                .fetch_max(dirty.records, Relaxed);
            self.metrics
                .peak_unsynced_ack_bytes
                .fetch_max(dirty.bytes, Relaxed);
        }
        if result.is_ok() && self.compaction.is_some() {
            self.metrics
                .sets_during_compaction
                .fetch_add(records, Relaxed);
        }
        replies.extend(prepared.into_iter().map(release));
        for tx in replies {
            self.receipt(
                tx,
                result.map(|()| {
                    if background {
                        Completion::Early
                    } else {
                        Completion::Durable
                    }
                }),
            );
        }
    }

    fn plan(&self, tenant: &Tenant, batch: &Batch) -> Result<Plan, ()> {
        let mut tenant_logical = tenant.logical.load(Relaxed);
        let mut node_logical = self.logical;
        let mut prior = HashMap::<&[u8], usize>::new();
        let mut new_keys = Vec::new();
        let mut bytes = 0u64;
        let available = self
            .config
            .disk
            .saturating_sub(
                self.late_space
                    .as_ref()
                    .map_or(self.disk_bytes, |space| space.used.load(Relaxed)),
            )
            .saturating_sub(self.compaction.as_ref().map_or(0, |c| c.reserved));
        let mut rotate = false;
        let mut compute = |lookup: Lookup<'_>| {
            batch
                .iter()
                .map(|job| {
                    let key = job.key.as_bytes();
                    let val = job.value.as_bytes().len();
                    let old = match prior.get(key) {
                        Some(&size) => Some(size),
                        None => lookup.len(key)?,
                    };
                    let new_delta = val + if old.is_some() { 0 } else { key.len() };
                    let old_bytes = old.unwrap_or(0);
                    let tenant_next = quota(
                        tenant_logical,
                        old_bytes,
                        new_delta,
                        self.config.tenant_quota,
                    )?;
                    let node_next =
                        quota(node_logical, old_bytes, new_delta, self.config.node_quota)?;
                    let next_bytes = bytes + job.encoded_len(self.dir.record_format()) as u64;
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
                    if old.is_none() {
                        new_keys.push(&job.key);
                    }
                    prior.insert(key, val);
                    tenant_logical = tenant_next;
                    node_logical = node_next;
                    bytes = next_bytes;
                    rotate = next_rotate;
                    Ok(())
                })
                .collect::<Vec<_>>()
        };
        let loop_index = self.loop_indexes.get(&tenant.id);
        let decisions = if let Some(index) = loop_index {
            Ok(compute(Lookup::Single(&index.borrow())))
        } else {
            tenant.look(compute)
        };
        let Ok(decisions) = decisions else {
            self.integrity_failure("planning publication");
            return Err(());
        };
        if decisions.contains(&Err(Rejection::WritesUnavailable)) {
            self.integrity_failure("looking up planned key");
            return Err(());
        }
        if !new_keys.is_empty() {
            let reserved = if let Some(index) = loop_index {
                index.borrow_mut().reserve(new_keys.len(), &self.metrics)
            } else {
                tenant.reserve(&new_keys, &self.metrics)
            };
            if let Err(reason) = reserved {
                if reason == Rejection::WritesUnavailable {
                    self.integrity_failure("reserving map capacity");
                    return Err(());
                }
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

    fn append(
        &mut self,
        tenant: TenantId,
        jobs: &[Prepared],
        bytes: u64,
        rotate: bool,
    ) -> Result<(), WriteError> {
        let cost = bytes + if rotate { SEGMENT_HEADER as u64 } else { 0 };
        if self
            .late_space
            .as_ref()
            .is_some_and(|space| !space.charge(cost))
        {
            return Err(Rejection::DiskLimit.into());
        }
        let before_append = (|| {
            if rotate {
                if !self.sync_dirty() {
                    return Err(io::Error::other("cannot seal unsynced segment"));
                }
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
        let record_format = self.dir.record_format();
        let append = if let Some((limit, kind)) = partial {
            let failure = if kind == io::ErrorKind::StorageFull {
                kind
            } else {
                io::ErrorKind::WriteZero
            };
            let mut out = PrefixWriter {
                file: self.active.append_handle(),
                left: limit,
                failure,
            };
            encode(&mut out, record_format, tenant, jobs).and(Err(prefix_failure(kind)))
        } else {
            let mut out = BufWriter::with_capacity(64 << 10, self.active.append_handle());
            let result = encode(&mut out, record_format, tenant, jobs).and_then(|()| out.flush());
            // Do not let Drop retry a failed flush after an uncertain write.
            let _ = out.into_parts();
            result
        };
        self.metrics.append_ns.fetch_add(elapsed(start), Relaxed);
        let result = append.and_then(|()| {
            self.active.advance(bytes);
            self.disk_bytes += bytes;
            self.metrics.disk(self.disk_bytes);
            self.faults.point("after_append")
        });
        result.map_err(|e| {
            self.fail_closed("append", &e);
            WriteError::OutcomeUnknown
        })
    }

    fn hook(&self, point: &str) -> Result<(), WriteError> {
        self.faults.point(point).map_err(|e| {
            self.fail_closed(point, &e);
            WriteError::OutcomeUnknown
        })
    }

    fn sync_active(&self) -> Result<(), ()> {
        self.hook("before_sync").map_err(|_| ())?;
        let start = Instant::now();
        let synced = self.active.sync();
        self.metrics.sync_count.fetch_add(1, Relaxed);
        self.metrics.sync_ns.fetch_add(elapsed(start), Relaxed);
        if let Err(e) = synced {
            self.fail_closed("sync", &e);
            return Err(());
        }
        self.hook("after_sync").map_err(|_| ())
    }

    fn sync_dirty(&mut self) -> bool {
        let Some(dirty) = self.dirty.take() else {
            return true;
        };
        if self.disabled.load(Acquire) || self.sync_active().is_err() {
            return false;
        }
        self.metrics
            .committed_count
            .fetch_add(dirty.records, Relaxed);
        self.metrics
            .max_ack_to_sync_ns
            .fetch_max(elapsed(dirty.since), Relaxed);
        true
    }

    fn assignment_groups(&self, tenant: &Tenant, jobs: &[Prepared]) -> Option<Vec<Vec<usize>>> {
        let coalesce = self.config.experiment == Experiment::Coalesced;
        if !coalesce && tenant.groups() == 1 {
            return None;
        }
        let mut groups = vec![Vec::new(); tenant.groups()];
        let mut seen = HashSet::new();
        for (i, job) in jobs.iter().enumerate().rev() {
            if !coalesce || seen.insert(job.key.as_bytes()) {
                groups[tenant.group(&job.key)].push(i);
            }
        }
        for group in &mut groups {
            group.reverse();
        }
        Some(groups)
    }

    fn publish(
        &self,
        tenant: &Tenant,
        prepared: &mut [Prepared],
        groups: Option<Vec<Vec<usize>>>,
        snapshot: Option<Arc<Snapshot>>,
        logical: usize,
    ) -> bool {
        let mut count = 0;
        let mut assign = |index: &mut crate::map::Index, job: &mut Prepared| {
            index.insert(
                std::mem::replace(&mut job.key, Key(Box::default())),
                job.value.clone(),
            );
            count += 1;
        };
        let result = if let Some(snapshot) = snapshot {
            tenant.swap_snapshot(snapshot);
            count = prepared.len();
            Ok(())
        } else if let Some(index) = self.loop_indexes.get(&tenant.id) {
            let mut index = index.borrow_mut();
            for job in prepared {
                assign(&mut index, job);
            }
            Ok(())
        } else if let Some(groups) = groups {
            groups
                .into_iter()
                .enumerate()
                .filter(|(_, group)| !group.is_empty())
                .try_for_each(|(part, group)| {
                    tenant.apply_group(part, &self.metrics, |index| {
                        for i in group {
                            if let Some(job) = prepared.get_mut(i) {
                                assign(index, job);
                            }
                        }
                    })
                })
        } else {
            tenant.apply_group(0, &self.metrics, |index| {
                for job in prepared {
                    assign(index, job);
                }
            })
        };
        if result.is_err() {
            self.integrity_failure("publication");
            return false;
        }
        tenant.logical.store(logical, Relaxed);
        self.metrics
            .map_assignments
            .fetch_add(count as u64, Relaxed);
        self.faults.event("map_assignments", 0, 0, count);
        true
    }

    fn maybe_compact(&mut self) {
        if self.config.experiment == Experiment::AppendForever
            || self.compaction.is_some()
            || self.disabled.load(Acquire)
            || self.stopping.load(Acquire)
        {
            return;
        }
        if self.late_space.is_some()
            && u128::from(self.disk_bytes) * 100
                < u128::from(self.config.disk) * u128::from(self.config.late_percent)
        {
            return;
        }
        let Some(last) = self.manifest.sealed.last() else {
            return;
        };
        if self.last_attempt == Some(last.id) {
            return;
        }
        let last = last.id;
        let paused = self.config.experiment == Experiment::PausedRewrite;
        let add_active = paused && self.active.len() > SEGMENT_HEADER as u64;
        let sealed_bytes = self
            .manifest
            .sealed
            .iter()
            .fold(if add_active { self.active.len() } else { 0 }, |sum, s| {
                sum.saturating_add(s.len)
            });
        let max_worthwhile =
            (sealed_bytes / 2).min(sealed_bytes.saturating_sub(self.config.reclaim));
        if max_worthwhile < SEGMENT_HEADER as u64 {
            return;
        }
        // Leave room for incoming writes and a small allowance for metadata.
        let write_room = (self.config.disk / 10).min(self.config.segment);
        let filesystem_room = (self.config.disk / 100).min(1 << 20);
        let output_limit = if self.late_space.is_some() {
            max_worthwhile
        } else {
            max_worthwhile.min(
                self.config
                    .disk
                    .saturating_sub(self.disk_bytes)
                    .saturating_sub(
                        write_room
                            + filesystem_room
                            + if add_active { SEGMENT_HEADER as u64 } else { 0 },
                    ),
            )
        };
        if output_limit < SEGMENT_HEADER as u64 {
            return;
        }
        self.last_attempt = Some(last);
        let prefix_bytes = std::mem::size_of_val(self.manifest.sealed.as_slice())
            + usize::from(add_active) * std::mem::size_of::<Sealed>();
        let Some(memory) = self.config.compaction_memory.checked_sub(prefix_bytes) else {
            return;
        };
        if add_active && let Err(e) = self.rotate() {
            self.fail_closed("sealing the full rewrite input", &e);
            return;
        }
        self.last_attempt = self.manifest.sealed.last().map(|s| s.id);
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
        let budget = RewriteBudget {
            memory,
            disk: output_limit,
            late_space: self.late_space.clone(),
            metrics: self.metrics.clone(),
        };
        self.metrics.compaction_attempts.fetch_add(1, Relaxed);
        self.faults.event(
            "compaction_started",
            0,
            0,
            usize::try_from(sealed_bytes).unwrap_or(usize::MAX),
        );
        if paused {
            // The writer itself performs the full rewrite. It cannot take any
            // queued SET while this runs, including during the output hook.
            let result = compact(&dir, &faults, &stopping, &input, id, budget);
            self.complete_rewrite(id, &prefix, result);
            return;
        }
        let worker = thread::Builder::new()
            .name("kv-compactor".into())
            .spawn(move || compact(&dir, &faults, &stopping, &input, id, budget));
        match worker {
            Ok(thread) => {
                self.compaction = Some(Compaction {
                    thread,
                    prefix,
                    id,
                    reserved: if self.late_space.is_some() {
                        0
                    } else {
                        output_limit + filesystem_room
                    },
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
        let output = running
            .thread
            .join()
            .unwrap_or_else(|_| Err(io::Error::other("compactor panicked")));
        self.complete_rewrite(running.id, &running.prefix, output);
    }

    fn complete_rewrite(
        &mut self,
        id: SegmentId,
        prefix: &[Sealed],
        output: io::Result<Option<(u64, u64)>>,
    ) {
        let output = match output {
            Ok(output) => output,
            Err(e) => {
                self.fail_closed("building compaction output", &e);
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
        if let Err(e) = self.install_compaction(id, prefix, len, duration) {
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
        self.faults.event(
            "compaction_installed",
            0,
            0,
            usize::try_from(len).unwrap_or(usize::MAX),
        );
        self.faults.point("compaction_after_manifest")?;
        self.faults.point("before_obsolete_delete")?;
        for &sealed in prefix {
            self.dir.remove_sealed(sealed)?;
        }
        self.dir.sync()?;
        let reclaimed = prefix.iter().map(|s| s.len).sum::<u64>();
        self.disk_bytes -= reclaimed;
        if let Some(space) = &self.late_space {
            space.used.fetch_sub(reclaimed, Relaxed);
        }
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

fn encode(
    out: &mut impl Write,
    record_format: format::RecordFormat,
    tenant: TenantId,
    jobs: &[Prepared],
) -> io::Result<()> {
    for job in jobs {
        format::write_record(out, record_format, tenant, &job.key, &job.value)?;
    }
    Ok(())
}

struct PrefixWriter<'a> {
    file: &'a mut std::fs::File,
    left: usize,
    failure: io::ErrorKind,
}
impl Write for PrefixWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.left == 0 && !bytes.is_empty() {
            return Err(prefix_failure(self.failure));
        }
        let count = self.file.write(&bytes[..self.left.min(bytes.len())])?;
        self.left -= count;
        Ok(count)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

fn prefix_failure(kind: io::ErrorKind) -> io::Error {
    let label = if kind == io::ErrorKind::StorageFull {
        "injected ENOSPC (StorageFull)"
    } else {
        "injected partial append failure"
    };
    io::Error::new(kind, label)
}

struct Compaction {
    thread: JoinHandle<io::Result<Option<(u64, u64)>>>,
    prefix: Arc<[Sealed]>,
    id: SegmentId,
    reserved: u64,
}

struct RewriteBudget {
    memory: usize,
    disk: u64,
    late_space: Option<Arc<Space>>,
    metrics: Arc<Metrics>,
}

fn compact(
    dir: &Directory,
    faults: &Faults,
    stopping: &AtomicBool,
    prefix: &[Sealed],
    id: SegmentId,
    budget: RewriteBudget,
) -> io::Result<Option<(u64, u64)>> {
    let RewriteBudget {
        memory,
        disk,
        late_space,
        metrics,
    } = budget;
    // Includes hash table slack and each owned Vec header; I/O uses one fixed
    // buffer and a transient payload, charged before reading it.
    const ENTRY_HEADROOM: usize = 256;
    const BUFFER: usize = 8 << 10;
    let start = Instant::now();
    let record_format = dir.record_format();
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
            let (tenant, key, value) = record.into_parts();
            let encoded = format::record_len(record_format, &key, &value) as u64;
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
                size = size - format::record_len(record_format, &key, old) as u64 + encoded;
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
    faults.point("before_compaction_output")?;
    if late_space.as_ref().is_some_and(|space| !space.charge(size)) {
        metrics.compaction_no_space.fetch_add(1, Relaxed);
        faults.event(
            "compaction_no_space",
            0,
            0,
            usize::try_from(size).unwrap_or(usize::MAX),
        );
        return Ok(None);
    }
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(dir.temp_path())?;
    #[cfg(feature = "fault-injection")]
    if let Some(limit) = faults.byte_fault("compaction_output.enospc")? {
        let mut out = PrefixWriter {
            file: &mut file,
            left: limit,
            failure: io::ErrorKind::StorageFull,
        };
        return match write_output(&mut out, stopping, id, record_format, latest)? {
            true => Err(prefix_failure(io::ErrorKind::StorageFull)),
            false => Ok(None),
        };
    }
    let mut out = BufWriter::with_capacity(BUFFER, &mut file);
    let written = write_output(&mut out, stopping, id, record_format, latest);
    let _ = out.into_parts();
    if !written? {
        return Ok(None);
    }
    file.sync_all()?;
    dir.sync()?;
    faults.point("compaction_output_synced")?;
    Ok(Some((size, elapsed(start))))
}

fn write_output(
    out: &mut impl Write,
    stopping: &AtomicBool,
    id: SegmentId,
    record_format: format::RecordFormat,
    latest: HashMap<TenantId, HashMap<Key, Value>>,
) -> io::Result<bool> {
    format::write_segment_header(out, id, record_format)?;
    for (tenant, values) in latest {
        for (key, value) in values {
            if stopping.load(Acquire) {
                return Ok(false);
            }
            format::write_record(out, record_format, tenant, &key, &value)?;
        }
    }
    out.flush()?;
    Ok(true)
}
