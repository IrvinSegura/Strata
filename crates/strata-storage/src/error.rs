use std::io;
use std::path::PathBuf;
use std::sync::Arc;

/// Errors returned by the storage engine.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// An operating-system I/O call failed.
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),

    /// The write-ahead log is damaged in a way a crash cannot explain: valid records follow
    /// the damage, the damage is longer than one record, or a record passes its checksum
    /// but does not decode. The log is left untouched.
    #[error("write-ahead log {} corrupted at byte offset {offset}: {reason}", path.display())]
    Corruption {
        /// The damaged log file.
        path: PathBuf,
        /// Byte offset of the first damaged record.
        offset: u64,
        /// What check failed.
        reason: &'static str,
    },

    /// An SSTable or the manifest fails a check. Both are fully synced before they are
    /// used, so the damage cannot come from a crash; nothing is repaired automatically.
    #[error("{} is corrupted: {reason}", path.display())]
    CorruptFile {
        /// The damaged file.
        path: PathBuf,
        /// What check failed.
        reason: &'static str,
    },

    /// Another handle, in this process or another one, already has the database open.
    #[error("database at {} is already open", .0.display())]
    AlreadyOpen(PathBuf),

    /// Keys must hold at least one byte.
    #[error("key must not be empty")]
    EmptyKey,

    /// The key is longer than [`MAX_KEY_LEN`](crate::MAX_KEY_LEN).
    #[error("key is {len} bytes, the limit is {max}")]
    KeyTooLarge {
        /// Length of the rejected key.
        len: usize,
        /// Largest accepted length.
        max: usize,
    },

    /// The value is longer than [`MAX_VALUE_LEN`](crate::MAX_VALUE_LEN).
    #[error("value is {len} bytes, the limit is {max}")]
    ValueTooLarge {
        /// Length of the rejected value.
        len: usize,
        /// Largest accepted length.
        max: usize,
    },

    /// An earlier write or fsync failed, so the log's state on disk is unknown.
    /// The database refuses further writes until it is reopened and recovered.
    #[error("write-ahead log failed earlier; reopen the database to recover")]
    WalFailed,

    /// A background flush or compaction failed. Writes are refused from then on, because
    /// the memtable can no longer be emptied; reads keep working. Reopen the database to
    /// recover: no acknowledged write is lost, since it is still in the write-ahead log.
    #[error("background flush or compaction failed: {0}")]
    Background(#[source] Arc<Error>),

    /// A thread panicked while holding an internal lock.
    #[error("an internal lock was poisoned by a panic; reopen the database")]
    Poisoned,
}

/// Result type of the storage engine.
pub type Result<T> = std::result::Result<T, Error>;

pub(crate) fn corruption(path: &std::path::Path, offset: u64, reason: &'static str) -> Error {
    Error::Corruption {
        path: path.to_path_buf(),
        offset,
        reason,
    }
}
