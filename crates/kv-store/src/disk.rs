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
    dir_handle: File,
    _lock_file: File,
    created_lock: bool,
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
        let dir_handle = File::open(&path)?;
        let lock_path = path.join(LOCK_NAME);
        match fs::symlink_metadata(&lock_path) {
            Ok(meta) if !meta.is_file() => {
                return Err(format::invalid("LOCK is not a regular file"));
            }
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
        let (lock_file, created_lock) = match OpenOptions::new()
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
        lock_file
            .try_lock()
            .map_err(|e| io::Error::other(format!("cannot own data directory: {e}")))?;
        Ok(Self {
            path,
            dir_handle,
            _lock_file: lock_file,
            created_lock,
        })
    }

    pub(crate) fn recover(
        &self,
        mut apply: impl FnMut(VerifiedRecord) -> io::Result<()>,
    ) -> io::Result<File> {
        let log_path = self.path.join(LOG_NAME);
        match fs::symlink_metadata(&log_path) {
            Ok(meta) if !meta.is_file() => {
                return Err(format::invalid("append.aof is not a regular file"));
            }
            Ok(_) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                if !self.created_lock {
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
                    .open(log_path)?;
                file.sync_all()?;
                self.dir_handle.sync_all()?;
                return Ok(file);
            }
            Err(e) => return Err(e),
        }
        const RECOVERY_READ_BUFFER_BYTES: usize = 64 * 1024;
        let mut input =
            BufReader::with_capacity(RECOVERY_READ_BUFFER_BYTES, File::open(&log_path)?);
        let file_len = input.get_ref().metadata()?.len();
        let mut valid_offset = 0;
        while valid_offset < file_len {
            match format::read_record(&mut input, file_len - valid_offset)? {
                Record::ShortTail => break,
                Record::Verified(record) => {
                    valid_offset += record.encoded_bytes as u64;
                    apply(record)?;
                }
            }
        }
        let file = OpenOptions::new().append(true).open(log_path)?;
        if valid_offset != file_len {
            file.set_len(valid_offset)?;
        }
        // Complete records replayed from the OS cache may still be unsynced.
        file.sync_all()?;
        self.dir_handle.sync_all()?;
        Ok(file)
    }
}
