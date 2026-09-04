//! Storage error types.

use std::io;
use std::path::PathBuf;

/// Errors from raw log and derived storage.
#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    #[error("I/O error at {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: io::Error,
    },

    #[error("I/O error: {0}")]
    IoSimple(#[from] io::Error),

    #[error("invalid frame at offset {offset}: {reason}")]
    InvalidFrame { offset: u64, reason: String },

    #[error("checksum mismatch at offset {offset} for ingest_seq {ingest_seq}")]
    ChecksumMismatch { offset: u64, ingest_seq: u64 },

    #[error("non-monotonic ingest_seq: expected {expected}, found {found} at offset {offset}")]
    NonMonotonicSeq {
        offset: u64,
        expected: u64,
        found: u64,
    },

    #[error("path error: {0}")]
    Path(String),

    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),

    /// A second production RawEventLog writer was opened under the same run dir.
    #[error("raw log writer already held at {0}")]
    WriterAlreadyHeld(PathBuf),

    /// A reader snapshot is being constructed, or its stale lock needs manual recovery.
    #[error("raw log snapshot lock already held at {0}")]
    SnapshotAlreadyHeld(PathBuf),

    /// Raw namespace initialization is active, or its stale lock needs manual recovery.
    #[error("raw log init lock already held at {0}")]
    RawInitAlreadyHeld(PathBuf),

    #[error("invalid raw log init lock at {path}: {reason}")]
    InvalidRawInitLock { path: PathBuf, reason: String },

    #[error("raw log writer is poisoned after an append failure at {0}")]
    RawLogPoisoned(PathBuf),

    #[error(
        "raw log append failed at {path}: {append_error}; rollback failed: {rollback_error}; durable recovery marker retained"
    )]
    RawLogRollbackFailed {
        path: PathBuf,
        append_error: io::Error,
        rollback_error: io::Error,
    },

    #[error(
        "raw log append failed at {path}: {append_error}; rollback failed: {rollback_error}; recovery marker failed: {marker_error}; writer lock retained"
    )]
    RawLogRecoveryMarkerFailed {
        path: PathBuf,
        append_error: io::Error,
        rollback_error: io::Error,
        marker_error: io::Error,
    },

    #[error("invalid raw log recovery marker at {path}: {reason}")]
    InvalidRawLogRecoveryMarker { path: PathBuf, reason: String },
}

/// Result alias for storage operations.
pub type StorageResult<T> = Result<T, StorageError>;

impl StorageError {
    pub fn io(path: impl Into<PathBuf>, source: io::Error) -> Self {
        Self::Io {
            path: path.into(),
            source,
        }
    }
}
