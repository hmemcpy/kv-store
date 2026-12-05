use crate::{
    Config, Key, Rejection, Reservation, SharedValue, TenantId, Value, WriteError,
    disk::Directory,
    engine::{Shared, StopSignal},
    format::{self, VerifiedRecord},
    map::{Recovered, Tenant},
};
use std::{
    collections::HashMap,
    fs::File,
    io::{self, Write},
    sync::{
        Arc,
        atomic::{
            AtomicBool,
            Ordering::{Acquire, Release},
        },
        mpsc::Receiver,
    },
};

const APPEND_BUFFER_RETAIN_BYTES: usize = 64 * 1024;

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
    shared: Arc<Shared>,
    tenant_logical: usize,
    node_logical: usize,
    log: File,
    append_buf: Vec<u8>,
    writes: Vec<WriteJob>,
    replies: Vec<ReplyTo>,
}

impl Writer {
    pub(crate) fn recover(dir: &Directory, config: Config) -> io::Result<(Arc<Shared>, Self)> {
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
        let shared = Arc::new(Shared {
            config,
            tenant,
            stop: StopSignal::new(),
            disabled: AtomicBool::new(false),
        });
        let writer = Self {
            shared: Arc::clone(&shared),
            tenant_logical,
            node_logical,
            log,
            append_buf: Vec::new(),
            writes: Vec::new(),
            replies: Vec::new(),
        };
        Ok((shared, writer))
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
            let batch = Batch::drain(first, &rx, &mut pending, &self.shared.config);
            self.process(batch);
        }
    }

    fn reject_set(job: QueuedSet, reason: Rejection) {
        let QueuedSet { result, .. } = job;
        receipt(result, Err(reason.into()));
    }

    fn fail_closed(&self, phase: &str, error: &io::Error) {
        self.shared.disabled.store(true, Release);
        eprintln!("writes disabled ({phase}): {error}");
    }

    fn integrity_failure(&self, phase: &str) {
        self.fail_closed(phase, &io::Error::other("tenant map poisoned"));
        self.shared.stop.trigger();
    }

    fn process(&mut self, batch: Batch) {
        debug_assert!(batch.bytes <= self.shared.config.batch);
        if self.shared.disabled.load(Acquire) {
            for job in batch.into_sets() {
                Self::reject_set(job, Rejection::WritesUnavailable);
            }
            return;
        }
        let plan = match self.plan(&batch) {
            Ok(plan) => plan,
            Err(()) => {
                for job in batch.into_sets() {
                    Self::reject_set(job, Rejection::WritesUnavailable);
                }
                return;
            }
        };
        self.writes.clear();
        for (job, decision) in batch.into_sets().zip(plan.decisions) {
            if let Err(reason) = decision {
                Self::reject_set(job, reason);
            } else {
                let QueuedSet {
                    key,
                    value,
                    reservation,
                    result,
                } = job;
                self.writes.push(WriteJob {
                    key,
                    value: Arc::new(value),
                    reservation,
                    on_complete: result,
                });
            }
        }
        if self.writes.is_empty() {
            return;
        }
        self.replies.clear();
        self.replies.reserve(self.writes.len());
        let result = self.append().and_then(|()| {
            self.sync_log().map_err(|()| WriteError::OutcomeUnknown)?;
            if !self.publish() {
                return Err(WriteError::OutcomeUnknown);
            }
            self.tenant_logical = plan.tenant_logical;
            self.node_logical = plan.node_logical;
            Ok(())
        });
        for WriteJob {
            key,
            value,
            reservation,
            on_complete,
        } in self.writes.drain(..)
        {
            drop((key, value, reservation));
            self.replies.push(on_complete);
        }
        for tx in self.replies.drain(..) {
            receipt(tx, result);
        }
    }

    fn plan(&self, batch: &Batch) -> Result<Plan, ()> {
        let mut plan = self.evaluate_batch(batch, true)?;
        if plan.new_keys != 0
            && let Err(reason) = self.shared.tenant.reserve(plan.new_keys)
        {
            if reason == Rejection::WritesUnavailable {
                self.integrity_failure("reserving map capacity");
                return Err(());
            }
            // Keep existing-key overwrites that need no new map slots.
            plan = self.evaluate_batch(batch, false)?;
        }
        Ok(plan)
    }

    fn evaluate_batch(&self, batch: &Batch, allow_new_keys: bool) -> Result<Plan, ()> {
        let mut tenant_logical = self.tenant_logical;
        let mut node_logical = self.node_logical;
        let mut prior = (!batch.rest.is_empty()).then(HashMap::<&[u8], usize>::new);
        let mut new_keys = 0;
        let decisions = self.shared.tenant.look(|index| {
            batch
                .iter()
                .map(|job| {
                    let key = job.key.as_bytes();
                    let val = job.value.as_bytes().len();
                    let old = match prior.as_ref().and_then(|map| map.get(key)) {
                        Some(&size) => Some(size),
                        None => index.get(key).map(|value| value.as_bytes().len()),
                    };
                    if old.is_none() && !allow_new_keys {
                        return Err(Rejection::QuotaExceeded);
                    }
                    let new_delta = val + if old.is_some() { 0 } else { key.len() };
                    let old_bytes = old.unwrap_or(0);
                    let tenant_next = quota(
                        tenant_logical,
                        old_bytes,
                        new_delta,
                        self.shared.config.tenant_quota,
                    )?;
                    let node_next = quota(
                        node_logical,
                        old_bytes,
                        new_delta,
                        self.shared.config.node_quota,
                    )?;
                    if old.is_none() {
                        new_keys += 1;
                    }
                    if let Some(map) = prior.as_mut() {
                        map.insert(key, val);
                    }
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
        Ok(Plan {
            decisions,
            new_keys,
            tenant_logical,
            node_logical,
        })
    }

    fn append(&mut self) -> Result<(), WriteError> {
        let tenant = self.shared.tenant.id;
        let encoded_bytes: usize = self
            .writes
            .iter()
            .map(|write| format::record_len(&write.key, &write.value))
            .sum();
        self.append_buf.clear();
        if self.append_buf.try_reserve(encoded_bytes).is_err() {
            return Err(WriteError::Rejected(Rejection::Busy));
        }
        let append = (|| -> io::Result<()> {
            for write in &self.writes {
                format::write_record(&mut self.append_buf, tenant, &write.key, &write.value)?;
            }
            self.log.write_all(&self.append_buf)
        })();
        if self.append_buf.capacity() > APPEND_BUFFER_RETAIN_BYTES {
            self.append_buf.clear();
            self.append_buf.shrink_to(APPEND_BUFFER_RETAIN_BYTES);
        }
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

    fn publish(&mut self) -> bool {
        let writes = &mut self.writes;
        let replies = &mut self.replies;
        let result = self.shared.tenant.write(|index| {
            for WriteJob {
                key,
                value,
                reservation,
                on_complete,
            } in writes.drain(..)
            {
                index.insert(key, value);
                drop(reservation);
                replies.push(on_complete);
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
    new_keys: usize,
    tenant_logical: usize,
    node_logical: usize,
}

fn receipt(tx: ReplyTo, result: Result<(), WriteError>) {
    if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| tx(result))).is_err() {
        eprintln!("SET completion callback panicked");
    }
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
