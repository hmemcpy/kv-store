mod compaction;

use crate::{
    Config, Key, Rejection, Reservation, SharedValue, TenantId, Value, WriteError,
    disk::{self, Active, Directory},
    format::{self, Manifest, SEGMENT_HEADER, SegmentId, VerifiedRecord},
    map::{Recovered, Tenant},
};
use compaction::Compaction;
use std::{
    collections::HashMap,
    io::{self, BufWriter, Write},
    sync::{
        Arc,
        atomic::{
            AtomicBool,
            Ordering::{Acquire, Relaxed, Release},
        },
        mpsc::{Receiver, RecvTimeoutError},
    },
    time::Duration,
};

pub(crate) type ReplyTo = Box<dyn FnOnce(Result<(), WriteError>) + Send>;

pub(crate) struct Job {
    pub(crate) tenant: Arc<Tenant>,
    pub(crate) key: Key,
    pub(crate) value: Value,
    pub(crate) reservation: Reservation,
    pub(crate) result: ReplyTo,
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
    fn drain(first: Job, rx: &Receiver<Job>, pending: &mut Option<Job>, config: &Config) -> Self {
        let mut bytes = first.encoded_len();
        let mut rest = Vec::new();
        while bytes < config.batch {
            let Ok(job) = rx.try_recv() else { break };
            let len = job.encoded_len();
            if len > config.batch - bytes || job.tenant.id != first.tenant.id {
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

/// Single owner of append order, quota decisions, and manifest installation.
/// SET commits in this order: plan → append → sync → publish → reply.
pub(crate) struct Writer {
    dir: Arc<Directory>,
    config: Arc<Config>,
    stopping: Arc<AtomicBool>,
    disabled: Arc<AtomicBool>,
    // Keeps recovered tenants other than the configured tenant resident.
    registry: HashMap<TenantId, Arc<Tenant>>,
    logical: usize,
    disk_bytes: u64,
    manifest: Manifest,
    active: Active,
    // May run ahead of the manifest when an output is staged.
    last_id: SegmentId,
    compaction: Option<Compaction>,
    last_attempt: Option<SegmentId>,
}

impl Writer {
    pub(crate) fn recover(
        dir: Arc<Directory>,
        config: Arc<Config>,
        stopping: Arc<AtomicBool>,
        disabled: Arc<AtomicBool>,
    ) -> io::Result<Self> {
        let mut recovered: HashMap<TenantId, Recovered> = HashMap::new();
        let (manifest, active, disk_bytes) = dir.recover(|record: VerifiedRecord| {
            let (id, key, value) = record.into_parts();
            if !recovered.contains_key(&id) {
                recovered.try_reserve(1).map_err(io::Error::other)?;
            }
            recovered.entry(id).or_default().apply(key, value)
        })?;
        recovered.entry(config.tenant).or_default();
        let logical = recovered
            .values()
            .try_fold(0usize, |total, map| total.checked_add(map.logical))
            .ok_or_else(|| format::invalid("node quota accounting overflow"))?;
        let registry = Tenant::registry(recovered);
        let last_id = manifest.high_water;
        Ok(Self {
            dir,
            config,
            stopping,
            disabled,
            registry,
            logical,
            disk_bytes,
            manifest,
            active,
            last_id,
            compaction: None,
            last_attempt: None,
        })
    }

    pub(crate) fn registry(&self) -> &HashMap<TenantId, Arc<Tenant>> {
        &self.registry
    }

    pub(crate) fn run(mut self, rx: Receiver<Job>) {
        let mut pending = None;
        loop {
            self.poll_compaction();
            self.maybe_compact();
            let first = match pending.take() {
                Some(job) => job,
                // Poll completed compaction while idle; never delay a queued SET.
                None => match rx.recv_timeout(Duration::from_millis(10)) {
                    Ok(job) => job,
                    Err(RecvTimeoutError::Timeout) => continue,
                    Err(RecvTimeoutError::Disconnected) => break,
                },
            };
            let batch = Batch::drain(first, &rx, &mut pending, &self.config);
            self.process(batch);
        }
        self.finish_compaction();
    }

    fn receipt(&self, tx: ReplyTo, result: Result<(), WriteError>) {
        // A disconnected client does not cancel an admitted SET.
        if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| tx(result))).is_err() {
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
        let mut manifest = self.manifest.clone();
        manifest.generation = disk::next_generation(manifest.generation)?;
        manifest.high_water = self.last_id;
        manifest.sealed.push(self.active.sealed());
        manifest.active = id;
        self.dir.install(&manifest)?;
        let _ = std::mem::replace(&mut self.active, new).seal();
        self.manifest = manifest;
        Ok(())
    }

    fn process(&mut self, batch: Batch) {
        debug_assert!(batch.bytes <= self.config.batch);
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
                self.sync_active()
                    .map_err(|()| WriteError::OutcomeUnknown)?;
                if !self.publish(&tenant, &mut prepared, plan.tenant_logical) {
                    return Err(WriteError::OutcomeUnknown);
                }
                self.logical = plan.node_logical;
                replies.extend(prepared.drain(..).map(release));
                Ok(())
            });
        replies.extend(prepared.into_iter().map(release));
        for tx in replies {
            self.receipt(tx, result);
        }
    }

    fn plan(&self, tenant: &Tenant, batch: &Batch) -> Result<Plan, ()> {
        let mut tenant_logical = tenant.logical.load(Relaxed);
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
        let decisions = tenant.look(|index| {
            batch
                .iter()
                .map(|job| {
                    let key = job.key.as_bytes();
                    let val = job.value.as_bytes().len();
                    let old = match prior.get(key) {
                        Some(&size) => Some(size),
                        None => index.get(key).map(|value| value.as_bytes().len()),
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
                    if old.is_none() {
                        new_keys += 1;
                    }
                    prior.insert(key, val);
                    tenant_logical = tenant_next;
                    node_logical = node_next;
                    bytes = next_bytes;
                    rotate = next_rotate;
                    Ok(())
                })
                .collect::<Vec<_>>()
        });
        let Ok(decisions) = decisions else {
            self.integrity_failure("planning publication");
            return Err(());
        };
        if new_keys != 0 {
            let reserved = tenant.reserve(new_keys);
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
        if rotate && let Err(e) = self.rotate() {
            self.fail_closed("before append", &e);
            return Err(Rejection::WritesUnavailable.into());
        }
        let append = {
            let mut out = BufWriter::with_capacity(64 << 10, self.active.append_handle());
            let result = encode(&mut out, tenant, jobs).and_then(|()| out.flush());
            // Do not let Drop retry a failed flush after an uncertain write.
            let _ = out.into_parts();
            result
        };
        let result = append.map(|()| {
            self.active.advance(bytes);
            self.disk_bytes += bytes;
        });
        result.map_err(|e| {
            self.fail_closed("append", &e);
            WriteError::OutcomeUnknown
        })
    }

    fn sync_active(&self) -> Result<(), ()> {
        if let Err(e) = self.active.sync() {
            self.fail_closed("sync", &e);
            return Err(());
        }
        Ok(())
    }

    fn publish(&self, tenant: &Tenant, prepared: &mut [Prepared], logical: usize) -> bool {
        let result = tenant.write(|index| {
            for job in prepared {
                index.insert(
                    std::mem::replace(&mut job.key, Key(Box::default())),
                    job.value.clone(),
                );
            }
        });
        if result.is_err() {
            self.integrity_failure("publication");
            return false;
        }
        tenant.logical.store(logical, Relaxed);
        true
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
