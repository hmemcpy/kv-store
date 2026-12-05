//! The sync-order scenario: which files a server syncs, and when it answers.
//!
//! A small preload shim logs the server's sync, write, and send calls and
//! holds each sync for a moment. A reply that goes out before its sync
//! finishes then shows in the log, whatever the scheduling. One SET is in
//! flight at a time, so the k-th `+OK` belongs to the k-th record.

#[cfg(any(target_os = "linux", test))]
mod scenario;

#[cfg(target_os = "linux")]
pub use scenario::sync_order;

/// The check preloads a shim into the server, which this shim only supports on Linux.
#[cfg(not(target_os = "linux"))]
pub fn sync_order(_: &std::path::Path) -> crate::Result<()> {
    Err("sync-order requires Linux: it preloads a shim into the server".into())
}
