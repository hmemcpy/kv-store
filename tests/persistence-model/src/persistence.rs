//! Power-loss enumeration for a single append log.

use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Scenario {
    Baseline,
    EarlyAcknowledgment,
    EarlyPublication,
    AcknowledgeBeforePublication,
    UnsyncedLogName,
    LogDefiniteRejection,
    AppendBeforeTailRepairIsDurable,
    ProcessRestart,
    ProcessRestartWithoutSync,
}

pub type Values = BTreeMap<(u8, u8), Write>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Write {
    pub id: u8,
    pub tenant: u8,
    pub key: u8,
    pub value: u8,
}

impl Write {
    fn bytes(self) -> [u8; 4] {
        [self.id, self.tenant, self.key, self.value]
    }

    fn apply(self, values: &mut Values) {
        values.insert((self.tenant, self.key), self);
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Boundary {
    pub name: &'static str,
    pub visible: Values,
    pub outcomes: Vec<CrashOutcome>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CrashOutcome {
    pub replay: Option<Replay>,
    pub violations: Vec<Violation>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Replay {
    pub values: Values,
    pub tail_bytes: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Violation {
    MissingLog,
    AcknowledgedBeforePublication(u8),
    AcknowledgedWriteLost(u8),
    PublishedWriteLost(u8),
    RejectedWritePublished(u8),
    RejectedWriteReplayed(u8),
    NotAnAcceptedPrefix,
}

#[derive(Default)]
struct Disk {
    issued: Vec<u8>,
    stable: Vec<u8>,
    name_synced: bool,
    // At most one pending truncate between crashes or syncs.
    truncate_to: Option<usize>,
}

impl Disk {
    fn sync(&mut self) {
        self.stable.clone_from(&self.issued);
        self.truncate_to = None;
    }

    fn truncate(&mut self, len: usize) {
        assert!(self.truncate_to.is_none());
        assert_eq!(self.issued, self.stable);
        assert!(len < self.issued.len());
        self.issued.truncate(len);
        self.truncate_to = Some(len);
    }

    fn crash_versions(&self) -> Vec<Option<Vec<u8>>> {
        let floor = self.truncate_to.unwrap_or(self.stable.len());
        let mut versions: Vec<_> = (floor..=self.issued.len())
            .map(|len| Some(self.issued[..len].to_vec()))
            .collect();
        if let Some(cut) = self.truncate_to {
            // If truncation is lost, overwrite and extension can persist separately.
            let old_eof = self.stable.len();
            let overlap_end = old_eof.min(self.issued.len());
            let overwritten = self.issued.get(cut..overlap_end).unwrap_or_default();
            let extension = self.issued.get(old_eof..).unwrap_or_default();
            for prefix in 0..=overwritten.len() {
                let mut old = self.stable.clone();
                old[cut..cut + prefix].copy_from_slice(&overwritten[..prefix]);
                for extra in 0..=extension.len() {
                    let mut survivor = old.clone();
                    survivor.extend_from_slice(&extension[..extra]);
                    versions.push(Some(survivor));
                }
            }
        }
        if !self.name_synced {
            versions.push(None);
        }
        versions.sort_unstable();
        versions.dedup();
        versions
    }
}

fn recover(bytes: &[u8]) -> (Replay, Vec<Write>) {
    let (complete, tail) = bytes.as_chunks::<4>();
    let records: Vec<_> = complete
        .iter()
        .map(|&[id, tenant, key, value]| Write {
            id,
            tenant,
            key,
            value,
        })
        .collect();
    let mut values = Values::new();
    for &record in &records {
        record.apply(&mut values);
    }
    (
        Replay {
            values,
            tail_bytes: tail.len(),
        },
        records,
    )
}

#[derive(Default)]
struct Run {
    disk: Disk,
    accepted: Vec<Write>,
    visible: Values,
    published: Vec<Write>,
    acknowledged: Vec<Write>,
    rejected: BTreeSet<u8>,
    boundaries: Vec<Boundary>,
}

impl Run {
    fn append(&mut self, write: Write) {
        self.accepted.push(write);
        self.disk.issued.extend(write.bytes());
    }

    fn publish(&mut self, write: Write) {
        self.published.push(write);
        write.apply(&mut self.visible);
    }

    fn restart(&mut self, length: usize) -> usize {
        let bytes = self
            .disk
            .crash_versions()
            .into_iter()
            .flatten()
            .find(|bytes| bytes.len() == length)
            .unwrap();
        let (replay, records) = recover(&bytes);
        self.disk = Disk {
            issued: bytes.clone(),
            stable: bytes,
            name_synced: true,
            truncate_to: None,
        };
        let last_id = records.iter().map(|write| write.id).max();
        self.accepted
            .retain(|write| last_id.is_some_and(|id| write.id <= id));
        self.visible = replay.values;
        for &restored in self.visible.values() {
            if !self.published.contains(&restored) {
                self.published.push(restored);
            }
        }
        replay.tail_bytes
    }

    fn boundary(&mut self, name: &'static str) {
        let mut outcomes = Vec::new();
        let mut prefixes = vec![Values::new()];
        let mut values = Values::new();
        for &write in &self.accepted {
            write.apply(&mut values);
            prefixes.push(values.clone());
        }
        for image in self.disk.crash_versions() {
            let mut violations = Vec::new();
            for write in &self.acknowledged {
                if !self.published.contains(write) {
                    violations.push(Violation::AcknowledgedBeforePublication(write.id));
                }
            }
            for write in &self.published {
                if self.rejected.contains(&write.id) {
                    violations.push(Violation::RejectedWritePublished(write.id));
                }
            }
            let replay = image.map(|bytes| {
                let (replay, records) = recover(&bytes);
                for write in records {
                    if self.rejected.contains(&write.id) {
                        violations.push(Violation::RejectedWriteReplayed(write.id));
                    }
                }
                if !prefixes.contains(&replay.values) {
                    violations.push(Violation::NotAnAcceptedPrefix);
                }
                let lost = |w: &Write| {
                    replay
                        .values
                        .get(&(w.tenant, w.key))
                        .is_none_or(|latest| latest.id < w.id)
                };
                for write in self.acknowledged.iter().filter(|w| lost(w)) {
                    violations.push(Violation::AcknowledgedWriteLost(write.id));
                }
                for write in self.published.iter().filter(|w| lost(w)) {
                    violations.push(Violation::PublishedWriteLost(write.id));
                }
                replay
            });
            if replay.is_none() {
                violations.push(Violation::MissingLog);
            }
            let outcome = CrashOutcome { replay, violations };
            if !outcomes.contains(&outcome) {
                outcomes.push(outcome);
            }
        }
        self.boundaries.push(Boundary {
            name,
            visible: self.visible.clone(),
            outcomes,
        });
    }
}

const fn write(id: u8, tenant: u8, key: u8, value: u8) -> Write {
    Write {
        id,
        tenant,
        key,
        value,
    }
}

/// Enumerate crash results for the specified ordering, including deliberately bad orders.
pub fn run_scenario(scenario: Scenario) -> Vec<Boundary> {
    let mut run = Run::default();
    run.disk.sync();
    run.disk.name_synced = scenario != Scenario::UnsyncedLogName;
    run.boundary("initialized before serving");
    let old = write(1, 1, 1, 10);
    if matches!(
        scenario,
        Scenario::ProcessRestart | Scenario::ProcessRestartWithoutSync
    ) {
        run.append(old);
        run.disk.sync();
        run.publish(old);
        run.acknowledged.push(old);
        run.append(write(2, 1, 1, 11));
        run.visible.clear();
        // Process exit preserves the page cache, not just synced bytes.
        let (replay, _) = recover(&run.disk.issued);
        if scenario == Scenario::ProcessRestart {
            run.disk.sync();
        }
        for restored in replay.values.into_values() {
            run.publish(restored);
        }
        run.boundary("process restart ready, no tail to trim");
        return run.boundaries;
    }
    let latest = write(2, 1, 1, 11);
    let other_tenant = write(3, 2, 1, 20);
    let rejected = write(4, 1, 2, 30);
    run.rejected.insert(rejected.id);
    run.boundary("before append (definite rejection)");
    for w in [old, latest, other_tenant] {
        run.append(w);
    }
    if scenario == Scenario::LogDefiniteRejection {
        run.disk.issued.extend(rejected.bytes());
    }
    if scenario == Scenario::EarlyAcknowledgment {
        run.acknowledged.push(old);
    }
    if scenario == Scenario::EarlyPublication {
        run.publish(old);
    }
    run.boundary("after append / before sync");
    run.disk.sync();
    if scenario == Scenario::AcknowledgeBeforePublication {
        run.acknowledged.push(old);
    }
    run.boundary("after sync / before publish");
    for w in [old, latest, other_tenant] {
        run.publish(w);
    }
    if scenario == Scenario::LogDefiniteRejection {
        run.publish(rejected);
    }
    run.boundary("after publish / before OK");
    run.acknowledged.extend([old, latest, other_tenant]);
    run.boundary("after OK");

    run.append(write(5, 1, 1, 12));
    let partial = write(6, 1, 3, 40);
    run.accepted.push(partial);
    run.disk.issued.extend(&partial.bytes()[..2]);
    run.boundary("partial append failed");
    if matches!(
        scenario,
        Scenario::Baseline | Scenario::AppendBeforeTailRepairIsDurable
    ) {
        let length = run.disk.issued.len();
        let tail = run.restart(length);
        run.boundary("restart with incomplete tail");
        run.disk.truncate(length - tail);
        run.boundary("tail truncated, not synced");
        let tail = run.restart(length);
        run.boundary("restart after crash during unsynced repair");
        run.disk.truncate(length - tail);
        if scenario == Scenario::Baseline {
            run.disk.sync();
            run.boundary("tail repair synced, before append");
        }
        let new = write(7, 1, 4, 50);
        run.append(new);
        run.boundary("append after tail repair, before sync");
        run.disk.sync();
        run.publish(new);
        run.acknowledged.push(new);
        run.boundary("append after tail repair acknowledged");
        run.restart(run.disk.issued.len());
        run.boundary("restart after repaired append");
    }
    run.boundaries
}
