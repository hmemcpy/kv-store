//! Power-loss enumeration for small, deterministic storage-ordering scenarios.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Scenario {
    Baseline,
    EarlyAcknowledgment,
    EarlyPublication,
    AcknowledgeBeforePublication,
    UnsyncedRotationEntry,
    UnsyncedManifestContents,
    UnsyncedCompactionOutput,
    WriteBeforeRotationIsDurable,
    DeleteBeforeCompactionIsDurable,
    LogDefiniteRejection,
    AppendBeforeTailRepairIsDurable,
    ProcessRestart,
    ProcessRestartWithoutActiveSync,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Boundary {
    pub name: &'static str,
    /// The map immediately before a crash, including publications without an OK.
    pub visible: Values,
    pub outcomes: Vec<CrashOutcome>,
}

pub type Values = BTreeMap<(u8, u8), Write>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Write {
    /// Fixture provenance, preserved across compaction even for identical values.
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
pub struct CrashOutcome {
    pub generation: Option<u8>,
    pub replay: Result<Replay, RecoveryError>,
    pub violations: Vec<Violation>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Replay {
    pub values: Values,
    pub active_tail_bytes: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RecoveryError {
    MissingManifest,
    IncompleteManifest,
    MissingSegment(u8),
    InvalidSegmentHeader(u8),
    WrongSealedLength(u8),
    IncompleteSealedRecord(u8),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Violation {
    CannotRecover,
    AcknowledgedBeforePublication(u8),
    AcknowledgedWriteLost(u8),
    PublishedWriteLost(u8),
    RejectedWritePublished(u8),
    RejectedWriteReplayed(u8),
    NotAnAcceptedPrefix,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FixtureError;

impl fmt::Display for FixtureError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("invalid file operation in persistence fixture")
    }
}

impl std::error::Error for FixtureError {}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Name {
    Segment(u8),
    CompactionTemp,
    ManifestTemp,
    Manifest,
}

// Names and file identities are separate: rename moves a name, not bytes.
type Directory = BTreeMap<Name, usize>;

#[derive(Clone, Copy)]
enum DirEdit {
    Link(Name, usize),
    Rename(Name, Name, usize),
    Unlink(Name),
}

impl DirEdit {
    fn apply(self, directory: &mut Directory) {
        match self {
            Self::Link(name, id) => {
                directory.insert(name, id);
            }
            Self::Rename(from, to, id) => {
                directory.remove(&from);
                directory.insert(to, id);
            }
            Self::Unlink(name) => {
                directory.remove(&name);
            }
        }
    }
}

struct File {
    issued: Vec<u8>,
    stable: Vec<u8>,
    // The fixture has at most one pending truncate between crashes or syncs.
    truncate_to: Option<usize>,
}

impl File {
    fn crash_versions(&self) -> Vec<Vec<u8>> {
        let floor = self.truncate_to.unwrap_or(self.stable.len());
        let mut versions: Vec<_> = (floor..=self.issued.len())
            .filter_map(|len| self.issued.get(..len).map(<[u8]>::to_vec))
            .collect();
        if let Some(cut) = self.truncate_to {
            // If the truncate is lost, bytes written over the old tail and
            // bytes extending the old EOF can persist independently.
            let old_eof = self.stable.len();
            let overlap_end = old_eof.min(self.issued.len());
            let overwritten = self.issued.get(cut..overlap_end).unwrap_or_default();
            let extension = self.issued.get(old_eof..).unwrap_or_default();
            for prefix in 0..=overwritten.len() {
                let mut old = self.stable.clone();
                if let (Some(dest), Some(src)) =
                    (old.get_mut(cut..cut + prefix), overwritten.get(..prefix))
                {
                    dest.copy_from_slice(src);
                }
                for extra in 0..=extension.len() {
                    if let Some(bytes) = extension.get(..extra) {
                        let mut survivor = old.clone();
                        survivor.extend_from_slice(bytes);
                        versions.push(survivor);
                    }
                }
            }
        }
        versions.sort_unstable();
        versions.dedup();
        versions
    }
}

#[derive(Default)]
struct Disk {
    files: Vec<File>,
    live: Directory,
    stable: Directory,
    pending: Vec<DirEdit>,
}

impl Disk {
    fn edit(&mut self, edit: DirEdit) {
        edit.apply(&mut self.live);
        self.pending.push(edit);
    }

    fn create(&mut self, name: Name) {
        self.edit(DirEdit::Link(name, self.files.len()));
        self.files.push(File {
            issued: Vec::new(),
            stable: Vec::new(),
            truncate_to: None,
        });
    }

    fn file_mut(&mut self, name: Name) -> Result<&mut File, FixtureError> {
        self.live
            .get(&name)
            .and_then(|id| self.files.get_mut(*id))
            .ok_or(FixtureError)
    }

    fn append(&mut self, name: Name, bytes: &[u8]) -> Result<(), FixtureError> {
        self.file_mut(name)?.issued.extend_from_slice(bytes);
        Ok(())
    }

    fn truncate(&mut self, name: Name, len: usize) -> Result<(), FixtureError> {
        let file = self.file_mut(name)?;
        if file.truncate_to.is_some() || file.issued != file.stable || len >= file.issued.len() {
            return Err(FixtureError);
        }
        file.issued.truncate(len);
        file.truncate_to = Some(len);
        Ok(())
    }

    fn sync_file(&mut self, name: Name) -> Result<(), FixtureError> {
        let file = self.file_mut(name)?;
        file.stable.clone_from(&file.issued);
        file.truncate_to = None;
        Ok(())
    }

    fn rename(&mut self, from: Name, to: Name) -> Result<(), FixtureError> {
        let id = *self.live.get(&from).ok_or(FixtureError)?;
        self.edit(DirEdit::Rename(from, to, id));
        Ok(())
    }

    fn sync_directory(&mut self) {
        self.stable.clone_from(&self.live);
        self.pending.clear();
    }

    fn from_crash(image: &BTreeMap<Name, &[u8]>) -> Self {
        let mut disk = Self::default();
        for (&name, &bytes) in image {
            disk.live.insert(name, disk.files.len());
            disk.files.push(File {
                issued: bytes.to_vec(),
                stable: bytes.to_vec(),
                truncate_to: None,
            });
        }
        disk.sync_directory();
        disk
    }

    fn crash_images(
        &self,
        mut visit: impl FnMut(&BTreeMap<Name, &[u8]>),
    ) -> Result<(), FixtureError> {
        // Any subset may survive, in issue order. A rename is one indivisible edit.
        let mut directories = BTreeSet::from([self.stable.clone()]);
        for &edit in &self.pending {
            let changed: Vec<_> = directories
                .iter()
                .cloned()
                .map(|mut dir| {
                    edit.apply(&mut dir);
                    dir
                })
                .collect();
            directories.extend(changed);
        }
        for dir in directories {
            let entries = dir
                .into_iter()
                .map(|(name, id)| {
                    Ok((
                        name,
                        self.files.get(id).ok_or(FixtureError)?.crash_versions(),
                    ))
                })
                .collect::<Result<Vec<_>, FixtureError>>()?;
            Self::choose_bytes(&entries, &mut BTreeMap::new(), &mut visit);
        }
        Ok(())
    }

    fn choose_bytes<'a>(
        entries: &'a [(Name, Vec<Vec<u8>>)],
        image: &mut BTreeMap<Name, &'a [u8]>,
        visit: &mut impl FnMut(&BTreeMap<Name, &'a [u8]>),
    ) {
        let Some(((name, versions), rest)) = entries.split_first() else {
            visit(image);
            return;
        };
        for bytes in versions {
            image.insert(*name, bytes);
            Self::choose_bytes(rest, image, visit);
        }
        image.remove(name);
    }
}

fn segment_records(
    bytes: &[u8],
    id: u8,
) -> Result<(impl Iterator<Item = Write> + '_, usize), RecoveryError> {
    let tail = bytes
        .strip_prefix(&[id, !id])
        .ok_or(RecoveryError::InvalidSegmentHeader(id))?;
    let (records, partial) = tail.as_chunks::<4>();
    Ok((
        records.iter().map(|&[id, tenant, key, value]| Write {
            id,
            tenant,
            key,
            value,
        }),
        partial.len(),
    ))
}

// Fixture manifest: generation, active ID, zero or more (sealed ID, exact byte
// length) pairs, then a sentinel. Fixture segment IDs and lengths are < 255.
const MANIFEST_END: u8 = 255;

type Recovered = Result<(Replay, Vec<Write>), RecoveryError>;

fn replay_segments(image: &BTreeMap<Name, &[u8]>, active: u8, sealed: &[[u8; 2]]) -> Recovered {
    let mut values = Values::new();
    let mut records = Vec::new();
    let mut active_tail_bytes = 0;
    for (id, exact_len) in sealed
        .iter()
        .map(|&[id, len]| (id, Some(usize::from(len))))
        .chain([(active, None)])
    {
        let bytes = image
            .get(&Name::Segment(id))
            .ok_or(RecoveryError::MissingSegment(id))?;
        if exact_len.is_some_and(|len| len != bytes.len()) {
            return Err(RecoveryError::WrongSealedLength(id));
        }
        let (writes, tail) = segment_records(bytes, id)?;
        if exact_len.is_some() && tail != 0 {
            return Err(RecoveryError::IncompleteSealedRecord(id));
        }
        for write in writes {
            write.apply(&mut values);
            records.push(write);
        }
        active_tail_bytes = tail;
    }
    Ok((
        Replay {
            values,
            active_tail_bytes,
        },
        records,
    ))
}

fn recover(image: &BTreeMap<Name, &[u8]>) -> (Option<u8>, Recovered) {
    match image.get(&Name::Manifest).copied() {
        None => (None, Err(RecoveryError::MissingManifest)),
        Some([generation, active, body @ .., MANIFEST_END]) => {
            let (sealed, rest) = body.as_chunks::<2>();
            if rest.is_empty() {
                (Some(*generation), replay_segments(image, *active, sealed))
            } else {
                (None, Err(RecoveryError::IncompleteManifest))
            }
        }
        Some(_) => (None, Err(RecoveryError::IncompleteManifest)),
    }
}

impl Disk {
    // Process exit leaves the kernel's live names and issued bytes readable.
    // Unlike from_crash, replaying this view does not change what is stable.
    fn replay_live(&self) -> Result<Replay, FixtureError> {
        let image = self
            .live
            .iter()
            .map(|(&name, &id)| {
                let file = self.files.get(id).ok_or(FixtureError)?;
                Ok((name, file.issued.as_slice()))
            })
            .collect::<Result<_, FixtureError>>()?;
        let (_, replay) = recover(&image);
        replay.map(|(replay, _)| replay).map_err(|_| FixtureError)
    }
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
    fn segment(&mut self, id: u8) -> Result<(), FixtureError> {
        let name = Name::Segment(id);
        self.disk.create(name);
        self.disk.append(name, &[id, !id])
    }

    fn manifest(
        &mut self,
        generation: u8,
        active: u8,
        sealed: &[[u8; 2]],
    ) -> Result<(), FixtureError> {
        self.disk.create(Name::ManifestTemp);
        self.disk
            .append(Name::ManifestTemp, &[generation, active])?;
        for entry in sealed {
            self.disk.append(Name::ManifestTemp, entry)?;
        }
        self.disk.append(Name::ManifestTemp, &[MANIFEST_END])
    }

    fn append(&mut self, id: u8, write: Write) -> Result<(), FixtureError> {
        self.accepted.push(write);
        self.disk.append(Name::Segment(id), &write.bytes())
    }

    fn publish(&mut self, write: Write) {
        self.published.push(write);
        write.apply(&mut self.visible);
    }

    fn restart(&mut self, active: Name, length: usize) -> Result<usize, FixtureError> {
        let mut chosen = None;
        self.disk.crash_images(|image| {
            if chosen.is_none()
                && image
                    .get(&active)
                    .is_some_and(|bytes| bytes.len() == length)
                && let (_, Ok((replay, records))) = recover(image)
            {
                let last_id = records.iter().map(|write| write.id).max();
                chosen = Some((Disk::from_crash(image), replay, last_id));
            }
        })?;
        let (disk, replay, last_id) = chosen.ok_or(FixtureError)?;
        self.disk = disk;
        // Attempts beyond the recovered prefix are no longer eligible to take
        // effect, even after accepting more writes in the new process.
        self.accepted
            .retain(|write| last_id.is_some_and(|id| write.id <= id));
        self.visible = replay.values;
        for &restored in self.visible.values() {
            if !self.published.contains(&restored) {
                self.published.push(restored);
            }
        }
        Ok(replay.active_tail_bytes)
    }

    fn boundary(&mut self, name: &'static str) -> Result<(), FixtureError> {
        let mut outcomes = Vec::new();
        let mut prefixes = vec![Values::new()];
        let mut values = Values::new();
        for &write in &self.accepted {
            write.apply(&mut values);
            prefixes.push(values.clone());
        }
        self.disk.crash_images(|image| {
            let (generation, recovered) = recover(image);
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
            let replay = recovered.map(|(replay, records)| {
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
            if replay.is_err() {
                violations.push(Violation::CannotRecover);
            }
            let outcome = CrashOutcome {
                generation,
                replay,
                violations,
            };
            if !outcomes.contains(&outcome) {
                outcomes.push(outcome);
            }
        })?;
        self.boundaries.push(Boundary {
            name,
            visible: self.visible.clone(),
            outcomes,
        });
        Ok(())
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

fn process_restart(sync_active: bool) -> Result<Vec<Boundary>, FixtureError> {
    let mut boundaries = Vec::new();
    for rollover in [false, true] {
        let mut run = Run::default();
        let active = Name::Segment(1);
        run.segment(1)?;
        let old = write(1, 1, 1, 10);
        run.append(1, old)?;
        run.disk.sync_file(active)?;
        run.disk.sync_directory();
        run.manifest(1, 1, &[])?;
        run.disk.sync_file(Name::ManifestTemp)?;
        run.disk.rename(Name::ManifestTemp, Name::Manifest)?;
        run.disk.sync_directory();
        run.publish(old);
        run.acknowledged.push(old);

        run.append(1, write(2, 1, 1, 11))?;
        run.visible.clear(); // The old process is gone; the new one is not ready.
        let replay = run.disk.replay_live()?;
        if replay.active_tail_bytes != 0 {
            return Err(FixtureError);
        }
        if sync_active {
            run.disk.sync_file(active)?;
        }

        if rollover {
            let sealed_len =
                u8::try_from(run.disk.file_mut(active)?.issued.len()).map_err(|_| FixtureError)?;
            run.segment(2)?;
            run.disk.sync_file(Name::Segment(2))?;
            run.disk.sync_directory();
            run.manifest(2, 2, &[[1, sealed_len]])?;
            run.disk.sync_file(Name::ManifestTemp)?;
            run.disk.rename(Name::ManifestTemp, Name::Manifest)?;
            run.boundary("process restart rollover renamed, directory not synced")?;
            run.disk.sync_directory();
            run.boundary("process restart rollover stable, before readiness")?;
        } else {
            for restored in replay.values.into_values() {
                run.publish(restored);
            }
            run.boundary("process restart ready, no tail to trim")?;
        }
        boundaries.extend(run.boundaries);
    }
    Ok(boundaries)
}

/// Enumerate distinguishable crash results at every scripted boundary. A model
/// violation is returned in the report; an error means the fixture itself failed.
pub fn run_scenario(scenario: Scenario) -> Result<Vec<Boundary>, FixtureError> {
    if matches!(
        scenario,
        Scenario::ProcessRestart | Scenario::ProcessRestartWithoutActiveSync
    ) {
        return process_restart(scenario == Scenario::ProcessRestart);
    }
    let mut run = Run::default();
    run.segment(1)?;
    run.disk.sync_file(Name::Segment(1))?;
    run.disk.sync_directory();
    run.manifest(1, 1, &[])?;
    run.disk.sync_file(Name::ManifestTemp)?;
    run.disk.rename(Name::ManifestTemp, Name::Manifest)?;
    run.disk.sync_directory();
    run.boundary("initialized before serving")?;

    let old = write(1, 1, 1, 10);
    let sealed_latest = write(2, 1, 1, 11);
    let other_tenant = write(3, 2, 1, 20);
    let rejected = write(4, 1, 2, 30);
    run.rejected.insert(rejected.id);
    run.boundary("before append (definite rejection)")?;
    for w in [old, sealed_latest, other_tenant] {
        run.append(1, w)?;
    }
    if scenario == Scenario::LogDefiniteRejection {
        run.disk.append(Name::Segment(1), &rejected.bytes())?;
    }
    if scenario == Scenario::EarlyAcknowledgment {
        run.acknowledged.push(old);
    }
    if scenario == Scenario::EarlyPublication {
        run.publish(old);
    }
    run.boundary("after append / before sync")?;
    run.disk.sync_file(Name::Segment(1))?;
    if scenario == Scenario::AcknowledgeBeforePublication {
        run.acknowledged.push(old);
    }
    run.boundary("after sync / before publish (possibly replay-only)")?;
    for w in [old, sealed_latest, other_tenant] {
        run.publish(w);
    }
    if scenario == Scenario::LogDefiniteRejection {
        run.publish(rejected);
    }
    run.boundary("after publish (possibly visible without OK)")?;
    run.acknowledged.extend([old, sealed_latest, other_tenant]);
    run.boundary("after OK")?;

    run.segment(2)?;
    run.boundary("rotation segment created")?;
    run.disk.sync_file(Name::Segment(2))?;
    run.boundary("rotation header synced")?;
    if scenario != Scenario::UnsyncedRotationEntry {
        run.disk.sync_directory();
    }
    run.boundary("rotation before manifest")?;
    let sealed_len = u8::try_from(run.disk.file_mut(Name::Segment(1))?.stable.len())
        .map_err(|_| FixtureError)?;
    run.manifest(2, 2, &[[1, sealed_len]])?;
    run.boundary("rotation manifest temp written")?;
    if scenario != Scenario::UnsyncedManifestContents {
        run.disk.sync_file(Name::ManifestTemp)?;
    }
    run.boundary("rotation manifest temp ready for rename")?;
    run.disk.rename(Name::ManifestTemp, Name::Manifest)?;
    run.boundary("rotation renamed, directory not synced")?;
    let active_latest = write(5, 1, 1, 12);
    if scenario == Scenario::WriteBeforeRotationIsDurable {
        run.append(2, active_latest)?;
        run.disk.sync_file(Name::Segment(2))?;
        run.publish(active_latest);
        run.acknowledged.push(active_latest);
        run.boundary("wrote to new active before durable rotation")?;
    }
    run.disk.sync_directory();
    run.boundary("rotation stable")?;

    // Build the replacement by replaying the sealed bytes, never the live map.
    let sealed = run.disk.file_mut(Name::Segment(1))?;
    let (records, _) = segment_records(&sealed.issued, 1).map_err(|_| FixtureError)?;
    let mut compacted = Values::new();
    for w in records {
        w.apply(&mut compacted);
    }
    run.disk.create(Name::CompactionTemp);
    run.disk.append(Name::CompactionTemp, &[3, !3])?;
    run.boundary("compaction output created")?;
    let mut output = compacted.into_values();
    if let Some(first) = output.next() {
        run.disk.append(Name::CompactionTemp, &first.bytes())?;
    }
    run.boundary("compaction output partly written")?;
    if scenario != Scenario::WriteBeforeRotationIsDurable {
        run.append(2, active_latest)?;
        run.boundary("active overwrite during compaction, before sync")?;
        run.disk.sync_file(Name::Segment(2))?;
        run.publish(active_latest);
        run.acknowledged.push(active_latest);
    }
    for w in output {
        run.disk.append(Name::CompactionTemp, &w.bytes())?;
    }
    if scenario != Scenario::UnsyncedCompactionOutput {
        run.disk.sync_file(Name::CompactionTemp)?;
    }
    run.boundary("compaction output synced")?;
    run.disk.rename(Name::CompactionTemp, Name::Segment(3))?;
    run.boundary("compaction output renamed, directory not synced")?;
    run.disk.sync_directory();
    run.boundary("compaction output entry synced")?;
    let output_len = u8::try_from(run.disk.file_mut(Name::Segment(3))?.issued.len())
        .map_err(|_| FixtureError)?;
    run.manifest(3, 2, &[[3, output_len]])?;
    run.boundary("compaction manifest temp written")?;
    run.disk.sync_file(Name::ManifestTemp)?;
    run.boundary("compaction before manifest rename")?;
    run.disk.rename(Name::ManifestTemp, Name::Manifest)?;
    run.boundary("compaction renamed, directory not synced")?;
    if scenario == Scenario::DeleteBeforeCompactionIsDurable {
        run.disk.edit(DirEdit::Unlink(Name::Segment(1)));
        run.boundary("deleted obsolete segment before durable compaction")?;
    }
    run.disk.sync_directory();
    run.boundary("compaction stable / before obsolete deletion")?;
    run.disk.edit(DirEdit::Unlink(Name::Segment(1)));
    run.boundary("during obsolete deletion")?;
    run.disk.sync_directory();
    run.boundary("obsolete deletion synced")?;

    // Some writes issued, never published; recovery may accept only a complete
    // prefix, even if an I/O error left part of the second record in the file.
    run.append(2, write(6, 1, 1, 13))?;
    let partial = write(7, 1, 3, 40);
    run.accepted.push(partial);
    let [id, tenant, ..] = partial.bytes();
    let active = Name::Segment(2);
    run.disk.append(active, &[id, tenant])?;
    run.boundary("partial append failed (unknown, never published)")?;

    if matches!(
        scenario,
        Scenario::Baseline | Scenario::AppendBeforeTailRepairIsDurable
    ) {
        let length = run.disk.file_mut(active)?.issued.len();
        let tail = run.restart(active, length)?;
        let cut = length - tail;
        run.boundary("restart with incomplete active tail")?;
        run.disk.truncate(active, cut)?;
        run.boundary("active tail truncated, not synced")?;

        // Continue the harder branch: the second crash lost the truncate.
        // At the boundary above, recovery was also checked with the truncate kept.
        let tail = run.restart(active, length)?;
        run.boundary("restart after crash during unsynced repair")?;
        run.disk.truncate(active, length - tail)?;
        if scenario == Scenario::Baseline {
            run.disk.sync_file(active)?;
            run.boundary("active tail repair synced, before append")?;
        }
        let new = write(8, 1, 4, 50);
        run.append(2, new)?;
        run.boundary("append after tail repair, before sync")?;
        run.disk.sync_file(active)?;
        run.publish(new);
        run.acknowledged.push(new);
        run.boundary("append after tail repair acknowledged")?;
        let length = run.disk.file_mut(active)?.issued.len();
        run.restart(active, length)?;
        run.boundary("restart after repaired append")?;
    }
    Ok(run.boundaries)
}
