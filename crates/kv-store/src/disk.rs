use crate::{
    format::{
        self, Generation, Manifest, Record, RecordFormat, SEGMENT_HEADER, Sealed, SegmentId,
        VerifiedRecord,
    },
    support::Faults,
};
use std::{
    collections::HashSet,
    fs::{self, File, OpenOptions},
    io::{self, BufReader, Read, Write},
    path::{Path, PathBuf},
};

const MANIFEST_NAME: &str = "MANIFEST";
const MANIFEST_TEMP: &str = "MANIFEST.tmp";
const LOCK_NAME: &str = "LOCK";
pub(crate) const COMPACTION_TEMP: &str = "compaction.tmp";

#[derive(Clone, Copy, Default)]
pub(crate) struct StoragePolicy {
    format: RecordFormat,
    dispatch_old: bool,
    checksums_only_sealed: bool,
    strict_tail: bool,
    filename_scan: bool,
    unprotected: bool,
}

impl StoragePolicy {
    #[cfg(feature = "experiments")]
    pub(crate) fn from_experiment(experiment: crate::experiment::Experiment) -> Self {
        use crate::experiment::Experiment;
        let mut policy = Self::default();
        match experiment {
            Experiment::TrailingChecksum => policy.format = RecordFormat::TrailingChecksum,
            Experiment::LengthOnly => policy.format = RecordFormat::LengthOnly,
            Experiment::ChecksumsOnlySealed => policy.checksums_only_sealed = true,
            Experiment::StrictTail => policy.strict_tail = true,
            Experiment::FilenameScan => policy.filename_scan = true,
            Experiment::VersionDispatch => {
                policy.format = RecordFormat::V2;
                policy.dispatch_old = true;
            }
            Experiment::LatestOnly => policy.format = RecordFormat::V2,
            Experiment::Unprotected => policy.unprotected = true,
            _ => {}
        }
        policy
    }

    pub(crate) fn record_format(self) -> RecordFormat {
        self.format
    }

    fn decoder(self, file: RecordFormat) -> io::Result<RecordFormat> {
        if self.dispatch_old && file == RecordFormat::V1 {
            return Ok(RecordFormat::V1);
        }
        if file != self.format {
            return Err(format::invalid(
                "unsupported segment version for selected policy",
            ));
        }
        Ok(self.format)
    }
}

pub(crate) struct Directory {
    path: PathBuf,
    handle: File,
    _lock: File,
    new_lock: bool,
    policy: StoragePolicy,
}

// A sealed reference is replay-only; the sole active handle can append. An
// unlisted rewrite is a plain File, not an active append target.
pub(crate) struct Active {
    id: SegmentId,
    len: u64,
    file: File,
}

impl Active {
    pub(crate) fn len(&self) -> u64 {
        self.len
    }
    pub(crate) fn append_handle(&mut self) -> &mut File {
        &mut self.file
    }
    pub(crate) fn sync(&self) -> io::Result<()> {
        self.file.sync_data()
    }
    pub(crate) fn advance(&mut self, len: u64) {
        self.len += len;
    }
    pub(crate) fn sealed(&self) -> Sealed {
        Sealed {
            id: self.id,
            len: self.len,
        }
    }
    pub(crate) fn seal(self) -> Sealed {
        self.sealed()
    }
}

fn segment_name(id: SegmentId) -> String {
    format!("segment-{:020}.aof", id.0)
}

fn segment_id(name: &str) -> Option<SegmentId> {
    let digits = name.strip_prefix("segment-")?.strip_suffix(".aof")?;
    if digits.len() != 20 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok().filter(|id| *id != 0).map(SegmentId)
}

impl Directory {
    pub(crate) fn prepare_path(path: &Path) -> io::Result<PathBuf> {
        // Sync the parent if this server created the final directory entry.
        let path = if path.is_absolute() {
            path.to_owned()
        } else {
            std::env::current_dir()?.join(path)
        };
        match fs::create_dir(&path) {
            Ok(()) => {
                if let Some(parent) = path.parent().filter(|_| path.file_name().is_some()) {
                    File::open(parent)?.sync_all()?;
                }
            }
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e),
        }
        fs::canonicalize(path)
    }

    pub(crate) fn lock(path: PathBuf, policy: StoragePolicy) -> io::Result<Self> {
        let handle = File::open(&path)?;
        let lock_path = path.join(LOCK_NAME);
        match fs::symlink_metadata(&lock_path) {
            Ok(meta) if !meta.is_file() => {
                return Err(format::invalid("LOCK is not a regular file"));
            }
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
        let (lock, new_lock) = match OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&lock_path)
        {
            Ok(file) => (file, true),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => (
                OpenOptions::new().read(true).write(true).open(&lock_path)?,
                false,
            ),
            Err(e) => return Err(e),
        };
        if !policy.unprotected {
            lock.try_lock()
                .map_err(|e| io::Error::other(format!("cannot own data directory: {e}")))?;
        }
        Ok(Self {
            path,
            handle,
            _lock: lock,
            new_lock,
            policy,
        })
    }

    pub(crate) fn sync(&self) -> io::Result<()> {
        self.handle.sync_all()
    }
    pub(crate) fn temp_path(&self) -> PathBuf {
        self.path.join(COMPACTION_TEMP)
    }
    pub(crate) fn record_format(&self) -> RecordFormat {
        self.policy.record_format()
    }

    pub(crate) fn create_active(&self, id: SegmentId) -> io::Result<Active> {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(self.path.join(segment_name(id)))?;
        format::write_segment_header(&mut file, id, self.record_format())?;
        file.sync_all()?;
        self.sync()?;
        Ok(Active {
            id,
            len: SEGMENT_HEADER as u64,
            file,
        })
    }

    // An error anywhere after rename has an uncertain namespace outcome. The
    // caller does not delete either side of that installation or append again.
    pub(crate) fn install(&self, manifest: &Manifest, faults: Option<&Faults>) -> io::Result<()> {
        let staged = self.path.join(MANIFEST_TEMP);
        let bytes = format::manifest_bytes(manifest)?;
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&staged)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        fs::rename(staged, self.path.join(MANIFEST_NAME))?;
        if let Some(faults) = faults {
            faults.point("manifest_after_rename")?;
        }
        self.sync()
    }

    pub(crate) fn finish_output(&self, id: SegmentId) -> io::Result<()> {
        // The same writer allocates rotation and compaction IDs. Only this
        // process can install a segment under a final name.
        fs::rename(self.temp_path(), self.path.join(segment_name(id)))?;
        self.sync()
    }

    pub(crate) fn remove_sealed(&self, sealed: Sealed) -> io::Result<()> {
        fs::remove_file(self.path.join(segment_name(sealed.id)))
    }

    pub(crate) fn segment_bytes(&self) -> io::Result<u64> {
        let mut bytes = 0u64;
        for entry in fs::read_dir(&self.path)? {
            let entry = entry?;
            let name = entry.file_name();
            if name == COMPACTION_TEMP || name.to_str().and_then(segment_id).is_some() {
                bytes = bytes
                    .checked_add(entry.metadata()?.len())
                    .ok_or_else(|| format::invalid("log byte count overflow"))?;
            }
        }
        Ok(bytes)
    }

    fn read_manifest(&self) -> io::Result<Option<Manifest>> {
        let path = self.path.join(MANIFEST_NAME);
        let file = match fs::symlink_metadata(&path) {
            Ok(meta) if meta.is_file() => File::open(path)?,
            Ok(_) => return Err(format::invalid("MANIFEST is not a regular file")),
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e),
        };
        let mut bytes = Vec::new();
        file.take(format::MAX_MANIFEST as u64 + 1)
            .read_to_end(&mut bytes)?;
        format::parse_manifest(&bytes).map(Some)
    }

    fn discover_segments(&self) -> io::Result<Option<Manifest>> {
        let mut segments = Vec::new();
        for entry in fs::read_dir(&self.path)? {
            let entry = entry?;
            if let Some(id) = entry.file_name().to_str().and_then(segment_id) {
                if !entry.file_type()?.is_file() {
                    return Err(format::invalid("segment is not a regular file"));
                }
                segments.push(Sealed {
                    id,
                    len: entry.metadata()?.len(),
                });
            }
        }
        segments.sort_unstable_by_key(|s| s.id);
        // The guessed manifest lives in memory for writer bookkeeping. The
        // actual MANIFEST is still written at normal writer hooks but does not
        // participate in startup selection for this experiment.
        Ok(segments.pop().map(|active| Manifest {
            generation: Generation(1),
            high_water: active.id,
            active: active.id,
            sealed: segments,
        }))
    }

    pub(crate) fn recover(
        &self,
        mut apply: impl FnMut(VerifiedRecord) -> io::Result<()>,
    ) -> io::Result<(Manifest, Active, u64)> {
        let selected = if self.policy.filename_scan {
            self.discover_segments()?
        } else {
            self.read_manifest()?
        };
        let Some(mut manifest) = selected else {
            if !self.new_lock {
                return Err(format::invalid(
                    "missing manifest in existing data directory",
                ));
            }
            for entry in fs::read_dir(&self.path)? {
                if entry?.file_name() != LOCK_NAME {
                    return Err(format::invalid(
                        "missing manifest in nonempty data directory",
                    ));
                }
            }
            let id = SegmentId(1);
            let active = self.create_active(id)?;
            let manifest = Manifest {
                generation: Generation(1),
                high_water: id,
                active: id,
                sealed: Vec::new(),
            };
            self.install(&manifest, None)?;
            return Ok((manifest, active, SEGMENT_HEADER as u64));
        };
        for sealed in &mut manifest.sealed {
            let mut replay = self.open_replay(sealed.id, Some(sealed.len))?;
            while let Some(record) = replay.next(usize::MAX)? {
                apply(record)?;
            }
            // Match physical disk accounting in the policy that accepted a
            // different length; this does not rewrite the on-disk manifest.
            sealed.len = replay.position;
        }
        let mut replay = self.open_replay(manifest.active, None)?;
        while let Some(record) = replay.next(usize::MAX)? {
            apply(record)?;
        }
        let len = replay.position;
        let file = OpenOptions::new()
            .append(true)
            .open(self.path.join(segment_name(manifest.active)))?;
        if replay.remaining != 0 {
            file.set_len(len)?;
        }
        // A process restart can replay complete, unsynced bytes from the OS
        // cache. Make that state durable before serving reads or sealing it.
        file.sync_all()?;
        let mut active = Active {
            id: manifest.active,
            len,
            file,
        };

        // Recovery has validated every referenced file before considering any
        // deletion. Advance the high-water mark before deleting newer orphans.
        let mut high = manifest.high_water;
        let mut orphans = Vec::new();
        let mut referenced: HashSet<_> = manifest.sealed.iter().map(|s| s.id).collect();
        referenced.insert(manifest.active);
        for entry in fs::read_dir(&self.path)? {
            let entry = entry?;
            let name = entry.file_name();
            if let Some(id) = name.to_str().and_then(segment_id) {
                high = high.max(id);
                if !referenced.contains(&id) {
                    orphans.push(entry.path());
                }
            } else if name == MANIFEST_TEMP || name == COMPACTION_TEMP {
                fs::remove_file(entry.path())?;
            }
        }
        if high != manifest.high_water {
            manifest.high_water = high;
            manifest.generation = next_generation(manifest.generation)?;
            self.install(&manifest, None)?;
        }
        for orphan in orphans {
            fs::remove_file(orphan)?;
        }
        self.sync()?;

        if replay.format != self.record_format() {
            // Only VersionDispatch permits an older active layout. Seal its
            // recovered (and repaired) bytes; never write V2 bytes into V1.
            let id = manifest
                .high_water
                .0
                .checked_add(1)
                .map(SegmentId)
                .ok_or_else(|| format::invalid("segment identity exhausted"))?;
            let next = self.create_active(id)?;
            manifest.sealed.push(active.seal());
            manifest.active = id;
            manifest.high_water = id;
            manifest.generation = next_generation(manifest.generation)?;
            self.install(&manifest, None)?;
            active = next;
        }
        let disk_bytes = manifest
            .sealed
            .iter()
            .try_fold(active.len(), |sum, s| sum.checked_add(s.len))
            .ok_or_else(|| format::invalid("log byte count overflow"))?;
        Ok((manifest, active, disk_bytes))
    }

    pub(crate) fn open_replay(&self, id: SegmentId, exact_len: Option<u64>) -> io::Result<Replay> {
        let path = self.path.join(segment_name(id));
        if !fs::symlink_metadata(&path)?.is_file() {
            return Err(format::invalid("segment is not a regular file"));
        }
        let file = File::open(path)?;
        let len = file.metadata()?.len();
        if let Some(exact) = exact_len
            && !self.policy.checksums_only_sealed
            && len != exact
        {
            return Err(format::invalid("sealed segment length mismatch"));
        }
        let mut reader = BufReader::new(file);
        let record_format = self
            .policy
            .decoder(format::read_segment_header(&mut reader, id)?)?;
        Ok(Replay {
            reader,
            remaining: len - SEGMENT_HEADER as u64,
            position: SEGMENT_HEADER as u64,
            sealed: exact_len.is_some(),
            format: record_format,
            strict_tail: self.policy.strict_tail,
        })
    }
}

pub(crate) fn next_generation(g: Generation) -> io::Result<Generation> {
    g.0.checked_add(1)
        .map(Generation)
        .ok_or_else(|| format::invalid("manifest generation exhausted"))
}

pub(crate) struct Replay {
    reader: BufReader<File>,
    remaining: u64,
    position: u64,
    sealed: bool,
    format: RecordFormat,
    strict_tail: bool,
}

impl Replay {
    pub(crate) fn next(&mut self, scratch_budget: usize) -> io::Result<Option<VerifiedRecord>> {
        if self.remaining == 0 {
            return Ok(None);
        }
        match format::read_record(
            &mut self.reader,
            self.format,
            self.remaining,
            scratch_budget,
        )? {
            Record::ShortTail if self.sealed => {
                Err(format::invalid("incomplete record in sealed segment"))
            }
            Record::ShortTail if self.strict_tail => Err(format::invalid(
                "incomplete record in active segment (strict-tail)",
            )),
            Record::ShortTail => Ok(None),
            Record::Verified(record) => {
                let bytes = record.encoded_len() as u64;
                self.remaining -= bytes;
                self.position += bytes;
                Ok(Some(record))
            }
        }
    }
}
