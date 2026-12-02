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
    synced_len: usize,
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
            synced_len: 0,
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

    fn sync_file(&mut self, name: Name) -> Result<(), FixtureError> {
        let file = self.file_mut(name)?;
        file.synced_len = file.issued.len();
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
                .map(|(name, id)| Ok((name, self.files.get(id).ok_or(FixtureError)?)))
                .collect::<Result<Vec<_>, FixtureError>>()?;
            Self::choose_bytes(&entries, &mut BTreeMap::new(), &mut visit);
        }
        Ok(())
    }

    fn choose_bytes<'a>(
        entries: &[(Name, &'a File)],
        image: &mut BTreeMap<Name, &'a [u8]>,
        visit: &mut impl FnMut(&BTreeMap<Name, &'a [u8]>),
    ) {
        let Some((&(name, file), rest)) = entries.split_first() else {
            visit(image);
            return;
        };
        for length in file.synced_len..=file.issued.len() {
            if let Some(bytes) = file.issued.get(..length) {
                image.insert(name, bytes);
                Self::choose_bytes(rest, image, visit);
            }
        }
        image.remove(&name);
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

/// Enumerate distinguishable crash results at every scripted boundary. A model
/// violation is returned in the report; an error means the fixture itself failed.
pub fn run_scenario(scenario: Scenario) -> Result<Vec<Boundary>, FixtureError> {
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
    let sealed_len =
        u8::try_from(run.disk.file_mut(Name::Segment(1))?.synced_len).map_err(|_| FixtureError)?;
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
    run.disk.append(Name::Segment(2), &[id, tenant])?;
    run.boundary("partial append failed (unknown, never published)")?;
    Ok(run.boundaries)
}
