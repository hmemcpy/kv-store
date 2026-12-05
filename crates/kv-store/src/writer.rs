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

pub(crate) type CompletionCallback = Box<dyn FnOnce(Result<(), WriteError>) + Send>;

pub(crate) struct QueuedSet {
    pub(crate) key: Key,
    pub(crate) value: Value,
    pub(crate) reservation: Reservation,
    pub(crate) on_complete: CompletionCallback,
}

impl QueuedSet {
    pub(crate) fn encoded_len(&self) -> usize {
        format::record_len(&self.key, &self.value)
    }
}

struct Batch {
    first: QueuedSet,
    rest: Vec<QueuedSet>,
    encoded_bytes: usize,
}

impl Batch {
    fn drain(
        first: QueuedSet,
        rx: &Receiver<QueuedSet>,
        pending: &mut Option<QueuedSet>,
        config: &Config,
    ) -> Self {
        let mut encoded_bytes = first.encoded_len();
        let mut rest = Vec::new();
        while encoded_bytes < config.batch_bytes {
            let Ok(queued) = rx.try_recv() else { break };
            let record_bytes = queued.encoded_len();
            if record_bytes > config.batch_bytes - encoded_bytes {
                *pending = Some(queued);
                break;
            }
            encoded_bytes += record_bytes;
            rest.push(queued);
        }
        Self {
            first,
            rest,
            encoded_bytes,
        }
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
    on_complete: CompletionCallback,
}

pub(crate) struct Writer {
    shared: Arc<Shared>,
    tenant_live_bytes: usize,
    node_live_bytes: usize,
    append_log: File,
    append_buffer: Vec<u8>,
    ready_writes: Vec<WriteJob>,
    pending_callbacks: Vec<CompletionCallback>,
}

impl Writer {
    pub(crate) fn recover(dir: &Directory, config: Config) -> io::Result<(Arc<Shared>, Self)> {
        let mut configured = Recovered::default();
        // Track non-configured tenants only long enough to count their live bytes toward node_quota_bytes.
        let mut other_tenant_keys = HashMap::<(TenantId, Key), usize>::new();
        let mut other_live_bytes = 0usize;
        let append_log = dir.recover(|record: VerifiedRecord| {
            let VerifiedRecord {
                tenant, key, value, ..
            } = record;
            if tenant == config.tenant {
                return configured.apply(key, value);
            }
            let value_len = value.as_bytes().len();
            let pair = (tenant, key);
            if let Some(old_len) = other_tenant_keys.get_mut(&pair) {
                other_live_bytes = (other_live_bytes - *old_len)
                    .checked_add(value_len)
                    .ok_or_else(|| format::invalid("node quota accounting overflow"))?;
                *old_len = value_len;
            } else {
                let added = pair
                    .1
                    .as_bytes()
                    .len()
                    .checked_add(value_len)
                    .ok_or_else(|| format::invalid("node quota accounting overflow"))?;
                let next = other_live_bytes
                    .checked_add(added)
                    .ok_or_else(|| format::invalid("node quota accounting overflow"))?;
                other_tenant_keys.try_reserve(1).map_err(io::Error::other)?;
                other_tenant_keys.insert(pair, value_len);
                other_live_bytes = next;
            }
            Ok(())
        })?;
        drop(other_tenant_keys);
        let tenant_live_bytes = configured.live_bytes;
        let node_live_bytes = tenant_live_bytes
            .checked_add(other_live_bytes)
            .ok_or_else(|| format::invalid("node quota accounting overflow"))?;
        let tenant = Tenant::new(config.tenant, configured.entries);
        let shared = Arc::new(Shared {
            config,
            tenant,
            stop: StopSignal::new(),
            writes_disabled: AtomicBool::new(false),
        });
        let writer = Self {
            shared: Arc::clone(&shared),
            tenant_live_bytes,
            node_live_bytes,
            append_log,
            append_buffer: Vec::new(),
            ready_writes: Vec::new(),
            pending_callbacks: Vec::new(),
        };
        Ok((shared, writer))
    }

    pub(crate) fn run(mut self, rx: Receiver<QueuedSet>) {
        let mut pending = None;
        loop {
            let first = match pending.take() {
                Some(queued) => queued,
                None => match rx.recv() {
                    Ok(queued) => queued,
                    Err(_) => break,
                },
            };
            let batch = Batch::drain(first, &rx, &mut pending, &self.shared.config);
            self.process(batch);
        }
    }

    fn reject_set(queued: QueuedSet, reason: Rejection) {
        let QueuedSet { on_complete, .. } = queued;
        notify_caller(on_complete, Err(reason.into()));
    }

    fn fail_closed(&self, phase: &str, error: &io::Error) {
        self.shared.writes_disabled.store(true, Release);
        eprintln!("writes disabled ({phase}): {error}");
    }

    fn integrity_failure(&self, phase: &str) {
        self.fail_closed(phase, &io::Error::other("tenant map poisoned"));
        self.shared.stop.trigger();
    }

    fn process(&mut self, batch: Batch) {
        debug_assert!(batch.encoded_bytes <= self.shared.config.batch_bytes);
        if self.shared.writes_disabled.load(Acquire) {
            for queued in batch.into_sets() {
                Self::reject_set(queued, Rejection::WritesUnavailable);
            }
            return;
        }
        let plan = match self.plan(&batch) {
            Ok(plan) => plan,
            Err(()) => {
                for queued in batch.into_sets() {
                    Self::reject_set(queued, Rejection::WritesUnavailable);
                }
                return;
            }
        };
        self.ready_writes.clear();
        for (queued, decision) in batch.into_sets().zip(plan.decisions) {
            if let Err(reason) = decision {
                Self::reject_set(queued, reason);
            } else {
                let QueuedSet {
                    key,
                    value,
                    reservation,
                    on_complete,
                } = queued;
                self.ready_writes.push(WriteJob {
                    key,
                    value: Arc::new(value),
                    reservation,
                    on_complete,
                });
            }
        }
        if self.ready_writes.is_empty() {
            return;
        }
        self.pending_callbacks.clear();
        self.pending_callbacks.reserve(self.ready_writes.len());
        let outcome = self.append().and_then(|()| {
            self.sync_log().map_err(|()| WriteError::OutcomeUnknown)?;
            if !self.publish() {
                return Err(WriteError::OutcomeUnknown);
            }
            self.tenant_live_bytes = plan.tenant_live_bytes;
            self.node_live_bytes = plan.node_live_bytes;
            Ok(())
        });
        for WriteJob {
            key,
            value,
            reservation,
            on_complete,
        } in self.ready_writes.drain(..)
        {
            drop((key, value, reservation));
            self.pending_callbacks.push(on_complete);
        }
        for on_complete in self.pending_callbacks.drain(..) {
            notify_caller(on_complete, outcome);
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
        let mut tenant_live_bytes = self.tenant_live_bytes;
        let mut node_live_bytes = self.node_live_bytes;
        let mut prior_in_batch = (!batch.rest.is_empty()).then(HashMap::<&[u8], usize>::new);
        let mut new_keys = 0;
        let decisions = self.shared.tenant.look(|entries| {
            batch
                .iter()
                .map(|queued| {
                    let key = queued.key.as_bytes();
                    let value_len = queued.value.as_bytes().len();
                    let existing_value_len = match prior_in_batch.as_ref().and_then(|m| m.get(key))
                    {
                        Some(&size) => Some(size),
                        None => entries.get(key).map(|value| value.as_bytes().len()),
                    };
                    if existing_value_len.is_none() && !allow_new_keys {
                        return Err(Rejection::QuotaExceeded);
                    }
                    let added_bytes = value_len
                        + if existing_value_len.is_some() {
                            0
                        } else {
                            key.len()
                        };
                    let replaced_bytes = existing_value_len.unwrap_or(0);
                    let next_tenant_bytes = check_quota(
                        tenant_live_bytes,
                        replaced_bytes,
                        added_bytes,
                        self.shared.config.tenant_quota_bytes,
                    )?;
                    let next_node_bytes = check_quota(
                        node_live_bytes,
                        replaced_bytes,
                        added_bytes,
                        self.shared.config.node_quota_bytes,
                    )?;
                    if existing_value_len.is_none() {
                        new_keys += 1;
                    }
                    if let Some(map) = prior_in_batch.as_mut() {
                        map.insert(key, value_len);
                    }
                    tenant_live_bytes = next_tenant_bytes;
                    node_live_bytes = next_node_bytes;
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
            tenant_live_bytes,
            node_live_bytes,
        })
    }

    fn append(&mut self) -> Result<(), WriteError> {
        let tenant = self.shared.tenant.id;
        let encoded_bytes: usize = self
            .ready_writes
            .iter()
            .map(|write| format::record_len(&write.key, &write.value))
            .sum();
        self.append_buffer.clear();
        if self.append_buffer.try_reserve(encoded_bytes).is_err() {
            return Err(WriteError::Rejected(Rejection::Busy));
        }
        let append = (|| -> io::Result<()> {
            for write in &self.ready_writes {
                format::write_record(&mut self.append_buffer, tenant, &write.key, &write.value)?;
            }
            self.append_log.write_all(&self.append_buffer)
        })();
        if self.append_buffer.capacity() > APPEND_BUFFER_RETAIN_BYTES {
            self.append_buffer.clear();
            self.append_buffer.shrink_to(APPEND_BUFFER_RETAIN_BYTES);
        }
        append.map_err(|e| {
            self.fail_closed("append", &e);
            WriteError::OutcomeUnknown
        })
    }

    fn sync_log(&self) -> Result<(), ()> {
        if let Err(e) = self.append_log.sync_data() {
            self.fail_closed("sync", &e);
            return Err(());
        }
        Ok(())
    }

    fn publish(&mut self) -> bool {
        let ready_writes = &mut self.ready_writes;
        let pending_callbacks = &mut self.pending_callbacks;
        let result = self.shared.tenant.write(|entries| {
            for WriteJob {
                key,
                value,
                reservation,
                on_complete,
            } in ready_writes.drain(..)
            {
                entries.insert(key, value);
                drop(reservation);
                pending_callbacks.push(on_complete);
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
    tenant_live_bytes: usize,
    node_live_bytes: usize,
}

fn notify_caller(on_complete: CompletionCallback, outcome: Result<(), WriteError>) {
    if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| on_complete(outcome))).is_err() {
        eprintln!("SET completion callback panicked");
    }
}

fn check_quota(
    current: usize,
    remove: usize,
    add: usize,
    limit: usize,
) -> Result<usize, Rejection> {
    let after = (current - remove)
        .checked_add(add)
        .ok_or(Rejection::QuotaExceeded)?;
    if after > limit && after > current {
        return Err(Rejection::QuotaExceeded);
    }
    Ok(after)
}
