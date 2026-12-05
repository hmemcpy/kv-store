use crate::{
    Config, Key, Rejection, Reservation, SharedValue, TenantId, Value, WriteError,
    disk::Directory,
    format::{self, VerifiedRecord},
    map::{Recovered, Tenant},
};
use std::{
    collections::HashMap,
    fs::File,
    io::{self, BufWriter, Write},
    sync::{
        Arc,
        atomic::{
            AtomicBool,
            Ordering::{Acquire, Release},
        },
        mpsc::Receiver,
    },
};

pub(crate) type ReplyTo = Box<dyn FnOnce(Result<(), WriteError>) + Send>;

pub(crate) struct QueuedSet {
    pub(crate) key: Key,
    pub(crate) value: Value,
    pub(crate) reservation: Reservation,
    pub(crate) result: ReplyTo,
}

impl QueuedSet {
    pub(crate) fn encoded_len(&self) -> usize {
        format::record_len(&self.key, &self.value)
    }
}

struct Batch {
    first: QueuedSet,
    rest: Vec<QueuedSet>,
    bytes: usize,
}

impl Batch {
    fn drain(
        first: QueuedSet,
        rx: &Receiver<QueuedSet>,
        pending: &mut Option<QueuedSet>,
        config: &Config,
    ) -> Self {
        let mut bytes = first.encoded_len();
        let mut rest = Vec::new();
        while bytes < config.batch {
            let Ok(job) = rx.try_recv() else { break };
            let len = job.encoded_len();
            if len > config.batch - bytes {
                *pending = Some(job);
                break;
            }
            bytes += len;
            rest.push(job);
        }
        Self { first, rest, bytes }
    }
    fn iter(&self) -> impl Iterator<Item = &QueuedSet> {
        std::iter::once(&self.first).chain(&self.rest)
    }
    fn into_sets(self) -> impl Iterator<Item = QueuedSet> {
        std::iter::once(self.first).chain(self.rest)
    }
}

/// A SET that passed the batch checks and is ready to append.
struct WriteJob {
    key: Key,
    value: SharedValue,
    reservation: Reservation,
    on_complete: ReplyTo,
}

pub(crate) struct Writer {
    _dir: Arc<Directory>,
    config: Arc<Config>,
    stopping: Arc<AtomicBool>,
    disabled: Arc<AtomicBool>,
    tenant: Arc<Tenant>,
    tenant_logical: usize,
    node_logical: usize,
    log: File,
}

impl Writer {
    pub(crate) fn recover(
        dir: Arc<Directory>,
        config: Arc<Config>,
        stopping: Arc<AtomicBool>,
        disabled: Arc<AtomicBool>,
    ) -> io::Result<Self> {
        let mut configured = Recovered::default();
        // Track non-configured tenants only long enough to count their live bytes toward node_quota.
        let mut other_keys = HashMap::<(TenantId, Key), usize>::new();
        let mut other_logical = 0usize;
        let log = dir.recover(|record: VerifiedRecord| {
            let (id, key, value) = record.into_parts();
            if id == config.tenant {
                return configured.apply(key, value);
            }
            let val_len = value.as_bytes().len();
            let pair = (id, key);
            if let Some(old_len) = other_keys.get_mut(&pair) {
                other_logical = (other_logical - *old_len)
                    .checked_add(val_len)
                    .ok_or_else(|| format::invalid("node quota accounting overflow"))?;
                *old_len = val_len;
            } else {
                let added = pair
                    .1
                    .as_bytes()
                    .len()
                    .checked_add(val_len)
                    .ok_or_else(|| format::invalid("node quota accounting overflow"))?;
                let next = other_logical
                    .checked_add(added)
                    .ok_or_else(|| format::invalid("node quota accounting overflow"))?;
                other_keys.try_reserve(1).map_err(io::Error::other)?;
                other_keys.insert(pair, val_len);
                other_logical = next;
            }
            Ok(())
        })?;
        drop(other_keys);
        let tenant_logical = configured.logical;
        let node_logical = tenant_logical
            .checked_add(other_logical)
            .ok_or_else(|| format::invalid("node quota accounting overflow"))?;
        let tenant = Tenant::new(config.tenant, configured.values);
        Ok(Self {
            _dir: dir,
            config,
            stopping,
            disabled,
            tenant,
            tenant_logical,
            node_logical,
            log,
        })
    }

    pub(crate) fn tenant(&self) -> Arc<Tenant> {
        Arc::clone(&self.tenant)
    }

    pub(crate) fn run(mut self, rx: Receiver<QueuedSet>) {
        let mut pending = None;
        loop {
            let first = match pending.take() {
                Some(job) => job,
                None => match rx.recv() {
                    Ok(job) => job,
                    Err(_) => break,
                },
            };
            let batch = Batch::drain(first, &rx, &mut pending, &self.config);
            self.process(batch);
        }
    }

    fn receipt(&self, tx: ReplyTo, result: Result<(), WriteError>) {
        if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| tx(result))).is_err() {
            eprintln!("SET completion callback panicked");
        }
    }

    fn reject_set(&self, job: QueuedSet, reason: Rejection) {
        let QueuedSet { result, .. } = job;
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

    fn process(&mut self, batch: Batch) {
        debug_assert!(batch.bytes <= self.config.batch);
        if self.disabled.load(Acquire) {
            for job in batch.into_sets() {
                self.reject_set(job, Rejection::WritesUnavailable);
            }
            return;
        }
        let plan = match self.plan(&batch) {
            Ok(plan) => plan,
            Err(()) => {
                for job in batch.into_sets() {
                    self.reject_set(job, Rejection::WritesUnavailable);
                }
                return;
            }
        };
        let mut writes = Vec::new();
        for (job, decision) in batch.into_sets().zip(plan.decisions) {
            if let Err(reason) = decision {
                self.reject_set(job, reason);
            } else {
                let QueuedSet {
                    key,
                    value,
                    reservation,
                    result,
                } = job;
                writes.push(WriteJob {
                    key,
                    value: Arc::new(value),
                    reservation,
                    on_complete: result,
                });
            }
        }
        if writes.is_empty() {
            return;
        }
        let mut replies = Vec::with_capacity(writes.len());
        let release = |WriteJob {
                           key,
                           value,
                           reservation,
                           on_complete,
                       }| {
            drop((key, value, reservation));
            on_complete
        };
        let tenant_id = self.tenant.id;
        let result = self.append(tenant_id, &writes).and_then(|()| {
            self.sync_log().map_err(|()| WriteError::OutcomeUnknown)?;
            if !self.publish(&mut writes) {
                return Err(WriteError::OutcomeUnknown);
            }
            self.tenant_logical = plan.tenant_logical;
            self.node_logical = plan.node_logical;
            replies.extend(writes.drain(..).map(release));
            Ok(())
        });
        replies.extend(writes.into_iter().map(release));
        for tx in replies {
            self.receipt(tx, result);
        }
    }

    fn plan(&self, batch: &Batch) -> Result<Plan, ()> {
        let mut tenant_logical = self.tenant_logical;
        let mut node_logical = self.node_logical;
        let mut prior = HashMap::<&[u8], usize>::new();
        let mut new_keys = 0;
        let decisions = self.tenant.look(|index| {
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
                    if old.is_none() {
                        new_keys += 1;
                    }
                    prior.insert(key, val);
                    tenant_logical = tenant_next;
                    node_logical = node_next;
                    Ok(())
                })
                .collect::<Vec<_>>()
        });
        let Ok(decisions) = decisions else {
            self.integrity_failure("planning publication");
            return Err(());
        };
        if new_keys != 0 {
            let reserved = self.tenant.reserve(new_keys);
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
                });
            }
        }
        Ok(Plan {
            decisions,
            tenant_logical,
            node_logical,
        })
    }

    fn append(&mut self, tenant: TenantId, writes: &[WriteJob]) -> Result<(), WriteError> {
        const APPEND_BUFFER_BYTES: usize = 64 * 1024;
        let append = {
            let mut out = BufWriter::with_capacity(APPEND_BUFFER_BYTES, &mut self.log);
            let result = write_records(&mut out, tenant, writes).and_then(|()| out.flush());
            // BufWriter::drop would retry buffered writes after a failed flush.
            let _ = out.into_parts();
            result
        };
        append.map_err(|e| {
            self.fail_closed("append", &e);
            WriteError::OutcomeUnknown
        })
    }

    fn sync_log(&self) -> Result<(), ()> {
        if let Err(e) = self.log.sync_data() {
            self.fail_closed("sync", &e);
            return Err(());
        }
        Ok(())
    }

    fn publish(&self, writes: &mut [WriteJob]) -> bool {
        let result = self.tenant.write(|index| {
            for write in writes {
                index.insert(
                    std::mem::replace(&mut write.key, Key(Box::default())),
                    write.value.clone(),
                );
            }
        });
        if result.is_err() {
            self.integrity_failure("publication");
            return false;
        }
        true
    }
}

struct Plan {
    decisions: Vec<Result<(), Rejection>>,
    tenant_logical: usize,
    node_logical: usize,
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

fn write_records(out: &mut impl Write, tenant: TenantId, writes: &[WriteJob]) -> io::Result<()> {
    for write in writes {
        format::write_record(out, tenant, &write.key, &write.value)?;
    }
    Ok(())
}
