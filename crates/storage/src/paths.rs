//! On-disk layout helpers for raw event log segments.

use std::path::{Path, PathBuf};

/// Subdirectory under the log root that holds segment files.
pub const RAW_SUBDIR: &str = "raw";

/// Active segment file name (single-segment M0 layout).
pub const ACTIVE_SEGMENT_NAME: &str = "segment_000000.raw";

/// Directory that contains raw segment files.
pub fn raw_dir(base: &Path) -> PathBuf {
    base.join(RAW_SUBDIR)
}

/// Path to the current active segment under `base`.
pub fn active_segment_path(base: &Path) -> PathBuf {
    raw_dir(base).join(ACTIVE_SEGMENT_NAME)
}

/// File name for the dedicated transport audit SQLite database.
pub const TRANSPORT_AUDIT_DB_NAME: &str = "transport_audit.db";

/// Path to `transport_audit.db` under a run data directory.
pub fn transport_audit_db(base: &Path) -> PathBuf {
    base.join(TRANSPORT_AUDIT_DB_NAME)
}
