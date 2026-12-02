//! Sealed-log rewriting. The worker builds and syncs an unlisted file; only
//! the writer installs its manifest and then deletes the old prefix.
use super::Writer;
use crate::{
    Key, TenantId, Value,
    disk::{self, Directory},
    format::{self, SEGMENT_HEADER, Sealed, SegmentId},
};
use std::{
    collections::HashMap,
    fs::{self, OpenOptions},
    io::{self, BufWriter, Write},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::Acquire},
    },
    thread::{self, JoinHandle},
};

pub(super) struct Compaction {
    thread: JoinHandle<io::Result<Option<u64>>>,
    prefix: Arc<[Sealed]>,
    id: SegmentId,
    pub(super) reserved: u64,
}

struct RewriteBudget {
    memory: usize,
    disk: u64,
}

impl Writer {
    pub(super) fn finish_compaction(&mut self) {
        if let Some(running) = self.compaction.take() {
            if running.thread.join().is_err() {
                eprintln!("compaction worker panicked during shutdown");
            }
            self.remove_temp();
        }
    }

    pub(super) fn maybe_compact(&mut self) {
        if self.compaction.is_some() || self.disabled.load(Acquire) || self.stopping.load(Acquire) {
            return;
        }
        let Some(last) = self.manifest.sealed.last() else {
            return;
        };
        if self.last_attempt == Some(last.id) {
            return;
        }
        let last = last.id;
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
        self.last_attempt = Some(last);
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
        let stopping = Arc::clone(&self.stopping);
        let budget = RewriteBudget {
            memory,
            disk: output_limit,
        };
        let worker = thread::Builder::new()
            .name("kv-compactor".into())
            .spawn(move || compact(&dir, &stopping, &input, id, budget));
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

    pub(super) fn poll_compaction(&mut self) {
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
        output: io::Result<Option<u64>>,
    ) {
        let output = match output {
            Ok(output) => output,
            Err(e) => {
                self.fail_closed("building compaction output", &e);
                self.remove_temp();
                return;
            }
        };
        let Some(len) = output else {
            self.remove_temp();
            return;
        };
        if self.disabled.load(Acquire) || self.stopping.load(Acquire) {
            self.remove_temp();
            return;
        }
        if let Err(e) = self.install_compaction(id, prefix, len) {
            self.fail_closed("installing compaction", &e);
            // No cleanup: at or after rename some or all of these names can
            // be needed. Only a later successful recovery may remove them.
        }
    }

    fn install_compaction(&mut self, id: SegmentId, prefix: &[Sealed], len: u64) -> io::Result<()> {
        if !self.manifest.sealed.starts_with(prefix) {
            return Err(format::invalid("compaction prefix changed"));
        }
        self.dir.finish_output(id)?;
        self.disk_bytes += len;
        let mut manifest = self.manifest.clone();
        manifest.generation = disk::next_generation(manifest.generation)?;
        manifest.high_water = self.last_id;
        manifest.sealed.splice(..prefix.len(), [Sealed { id, len }]);
        self.dir.install(&manifest)?;
        self.manifest = manifest;
        for &sealed in prefix {
            self.dir.remove_sealed(sealed)?;
        }
        self.dir.sync()?;
        let reclaimed = prefix.iter().map(|s| s.len).sum::<u64>();
        self.disk_bytes -= reclaimed;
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

fn compact(
    dir: &Directory,
    stopping: &AtomicBool,
    prefix: &[Sealed],
    id: SegmentId,
    budget: RewriteBudget,
) -> io::Result<Option<u64>> {
    let RewriteBudget { memory, disk } = budget;
    // Includes hash table slack and owned byte headers; I/O uses one fixed
    // buffer and a transient payload, charged before reading it.
    const ENTRY_HEADROOM: usize = 256;
    const BUFFER: usize = 8 << 10;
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
            let encoded = format::record_len(&key, &value) as u64;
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
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(dir.temp_path())?;
    let mut out = BufWriter::with_capacity(BUFFER, &mut file);
    let written = write_output(&mut out, stopping, id, latest);
    let _ = out.into_parts();
    if !written? {
        return Ok(None);
    }
    file.sync_all()?;
    dir.sync()?;
    Ok(Some(size))
}

fn write_output(
    out: &mut impl Write,
    stopping: &AtomicBool,
    id: SegmentId,
    latest: HashMap<TenantId, HashMap<Key, Value>>,
) -> io::Result<bool> {
    format::write_segment_header(out, id)?;
    for (tenant, values) in latest {
        for (key, value) in values {
            if stopping.load(Acquire) {
                return Ok(false);
            }
            format::write_record(out, tenant, &key, &value)?;
        }
    }
    out.flush()?;
    Ok(true)
}
