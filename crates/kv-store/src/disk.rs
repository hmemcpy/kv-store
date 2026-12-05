use crate::format::{self, Record, VerifiedRecord};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, BufReader},
    path::{Path, PathBuf},
};

const LOG_NAME: &str = "append.aof";
const LOCK_NAME: &str = "LOCK";

pub(crate) struct Directory {
    path: PathBuf,
    handle: File,
    _lock: File,
    new_lock: bool,
}

impl Directory {
    pub(crate) fn prepare_path(path: &Path) -> io::Result<PathBuf> {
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

    pub(crate) fn lock(path: PathBuf) -> io::Result<Self> {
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
        lock.try_lock()
            .map_err(|e| io::Error::other(format!("cannot own data directory: {e}")))?;
        Ok(Self {
            path,
            handle,
            _lock: lock,
            new_lock,
        })
    }

    pub(crate) fn recover(
        &self,
        mut apply: impl FnMut(VerifiedRecord) -> io::Result<()>,
    ) -> io::Result<File> {
        let path = self.path.join(LOG_NAME);
        match fs::symlink_metadata(&path) {
            Ok(meta) if !meta.is_file() => {
                return Err(format::invalid("append.aof is not a regular file"));
            }
            Ok(_) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                if !self.new_lock {
                    return Err(format::invalid("missing log in existing data directory"));
                }
                for entry in fs::read_dir(&self.path)? {
                    if entry?.file_name() != LOCK_NAME {
                        return Err(format::invalid("missing log in nonempty data directory"));
                    }
                }
                let file = OpenOptions::new()
                    .append(true)
                    .create_new(true)
                    .open(path)?;
                file.sync_all()?;
                self.handle.sync_all()?;
                return Ok(file);
            }
            Err(e) => return Err(e),
        }
        const RECOVERY_READ_BUFFER_BYTES: usize = 64 * 1024;
        let mut input = BufReader::with_capacity(RECOVERY_READ_BUFFER_BYTES, File::open(&path)?);
        let len = input.get_ref().metadata()?.len();
        let mut position = 0;
        while position < len {
            match format::read_record(&mut input, len - position)? {
                Record::ShortTail => break,
                Record::Verified(record) => {
                    position += record.encoded_len() as u64;
                    apply(record)?;
                }
            }
        }
        let file = OpenOptions::new().append(true).open(path)?;
        if position != len {
            file.set_len(position)?;
        }
        // Complete records replayed from the OS cache may still be unsynced.
        file.sync_all()?;
        self.handle.sync_all()?;
        Ok(file)
    }
}
