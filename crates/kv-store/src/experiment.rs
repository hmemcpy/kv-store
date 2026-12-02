//! Policies shared by the experiment front end, writer and storage codecs.
use std::str::FromStr;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Experiment {
    #[default]
    Baseline,
    MutexWriter,
    CommandLoop,
    MutexMap,
    GlobalLock,
    Partitioned,
    Snapshot,
    BTree,
    CopyValues,
    CondvarQueue,
    CountOnly,
    SyncEach,
    TimedBatch,
    Coalesced,
    PublishBeforeSync,
    BackgroundSync,
    TrailingChecksum,
    LengthOnly,
    ChecksumsOnlySealed,
    StrictTail,
    FilenameScan,
    PausedRewrite,
    AppendForever,
    LateCompaction,
    VersionDispatch,
    LatestOnly,
    Unprotected,
}

impl FromStr for Experiment {
    type Err = ();

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        Ok(match name {
            "baseline" => Self::Baseline,
            "mutex-writer" => Self::MutexWriter,
            "command-loop" => Self::CommandLoop,
            "mutex-map" => Self::MutexMap,
            "global-lock" => Self::GlobalLock,
            "partitioned" => Self::Partitioned,
            "snapshot" => Self::Snapshot,
            "b-tree" => Self::BTree,
            "copy-values" => Self::CopyValues,
            "condvar-queue" => Self::CondvarQueue,
            "count-only" => Self::CountOnly,
            "sync-each" => Self::SyncEach,
            "timed-batch" => Self::TimedBatch,
            "coalesced" => Self::Coalesced,
            "publish-before-sync" => Self::PublishBeforeSync,
            "background-sync" => Self::BackgroundSync,
            "trailing-checksum" => Self::TrailingChecksum,
            "length-only" => Self::LengthOnly,
            "checksums-only-sealed" => Self::ChecksumsOnlySealed,
            "strict-tail" => Self::StrictTail,
            "filename-scan" => Self::FilenameScan,
            "paused-rewrite" => Self::PausedRewrite,
            "append-forever" => Self::AppendForever,
            "late-compaction" => Self::LateCompaction,
            "version-dispatch" => Self::VersionDispatch,
            "latest-only" => Self::LatestOnly,
            "unprotected" => Self::Unprotected,
            _ => return Err(()),
        })
    }
}
