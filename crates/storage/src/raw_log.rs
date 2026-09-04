//! Append-only framed raw event log with fsync and crash recovery.
//!
//! Frame layout (little-endian):
//! ```text
//! magic[4] | schema_version u16 | ingest_seq u64 | len u32 | payload[len] | blake3[32]
//! ```
//! The blake3 checksum covers all preceding frame bytes (magic through payload).
//!
//! **Writer ownership (V7):** only one production writer may be open per run
//! directory (lock file under `raw/`). Readers use [`RawEventLog::open_reader`].

use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use core_domain::IngestSeq;

use crate::error::{StorageError, StorageResult};
use crate::paths;

/// Frame magic: "PRA1" (Perps Raw Append v1).
pub const MAGIC: &[u8; 4] = b"PRA1";

const HEADER_LEN: usize = 4 + 2 + 8 + 4; // magic + schema + seq + len
const CHECKSUM_LEN: usize = 32;
const WRITER_LOCK_NAME: &str = "WRITE_LOCK";
const SNAPSHOT_LOCK_NAME: &str = "SNAPSHOT_LOCK";
const RECOVERY_MARKER_NAME: &str = "RECOVERY_BOUNDARY";
const RECOVERY_MARKER_TEMP_NAME: &str = "RECOVERY_BOUNDARY.tmp";
const RECOVERY_MARKER_MAGIC: &[u8; 4] = b"PRB1";
const RECOVERY_MARKER_LEN: usize = 4 + 8 + CHECKSUM_LEN;
const RAW_INIT_MAGIC: &[u8] = b"PRA_RAW_INIT_V1\0";
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DurabilityStage {
    ParentDirectory,
    InitFile,
    InitDirectory,
    InitDelete,
    InitDeleteDirectory,
    SegmentFile,
    SegmentDirectory,
}

#[cfg(test)]
thread_local! {
    static TEST_DURABILITY_FAILURE: std::cell::Cell<Option<DurabilityStage>> = const {
        std::cell::Cell::new(None)
    };
}

#[cfg(test)]
fn inject_durability_failure(stage: DurabilityStage) {
    TEST_DURABILITY_FAILURE.with(|failure| failure.set(Some(stage)));
}

fn maybe_fail_durability(stage: DurabilityStage) -> std::io::Result<()> {
    #[cfg(test)]
    {
        let should_fail = TEST_DURABILITY_FAILURE.with(|failure| {
            if failure.get() == Some(stage) {
                failure.set(None);
                true
            } else {
                false
            }
        });
        if should_fail {
            return Err(std::io::Error::other(format!(
                "injected durability failure at {stage:?}"
            )));
        }
    }
    #[cfg(not(test))]
    {
        let _ = stage;
    }
    Ok(())
}

/// One recovered/scanned raw record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RawRecord {
    pub ingest_seq: IngestSeq,
    pub schema_version: u16,
    pub payload: Vec<u8>,
    /// Always true for records yielded by a successful scan after recovery.
    pub checksum_ok: bool,
}

/// Append-only framed log. Authority for raw ingress inputs.
///
/// Holds an exclusive writer lock for the run directory when opened via
/// [`RawEventLog::open`] / [`RawEventLog::open_writer`].
pub struct RawEventLog {
    dir: PathBuf,
    segment_path: PathBuf,
    file: File,
    last_seq: IngestSeq,
    poisoned: bool,
    visible_len: Option<u64>,
    #[cfg(test)]
    test_fail_write_after: Option<usize>,
    #[cfg(test)]
    test_fail_next_sync: bool,
    #[cfg(test)]
    test_fail_next_rollback: bool,
    #[cfg(test)]
    test_fail_next_marker_write: bool,
    #[cfg(test)]
    test_fail_next_marker_dir_sync: bool,
    #[cfg(test)]
    test_segment_write_calls: usize,
    #[cfg(test)]
    test_segment_sync_calls: usize,
    /// When true, this instance owns the production writer lock.
    holds_writer_lock: bool,
    /// False quarantines this run by leaving WRITE_LOCK durable on drop.
    release_lock_on_drop: bool,
}

/// Read-only raw log view (scan + last_seq). Never appends; never takes writer lock.
pub struct RawEventLogReader {
    dir: PathBuf,
    segment_path: PathBuf,
    last_seq: IngestSeq,
    snapshot_len: u64,
}

impl RawEventLog {
    /// Open or create a raw event log under `dir` as the **sole production writer**.
    ///
    /// Incomplete or corrupt tail frames are discarded (file truncated to the
    /// end of the last valid frame). Fails if another writer lock is held.
    pub fn open(dir: &Path) -> StorageResult<Self> {
        Self::open_writer(dir)
    }

    /// Explicit production writer open (same as [`open`](Self::open)).
    pub fn open_writer(dir: &Path) -> StorageResult<Self> {
        Self::open_writer_inner(dir, || {}, ensure_no_snapshot_lock)
    }

    #[cfg(test)]
    fn open_writer_with_pre_writer_lock_hook(
        dir: &Path,
        before_pre_writer_lock_checks: impl FnOnce(),
    ) -> StorageResult<Self> {
        Self::open_writer_inner(dir, before_pre_writer_lock_checks, ensure_no_snapshot_lock)
    }

    #[cfg(test)]
    fn open_writer_with_post_writer_snapshot_check(
        dir: &Path,
        post_writer_snapshot_check: impl FnOnce(&Path) -> StorageResult<()>,
    ) -> StorageResult<Self> {
        Self::open_writer_inner(dir, || {}, post_writer_snapshot_check)
    }

    fn open_writer_inner(
        dir: &Path,
        before_pre_writer_lock_checks: impl FnOnce(),
        post_writer_snapshot_check: impl FnOnce(&Path) -> StorageResult<()>,
    ) -> StorageResult<Self> {
        let raw_dir = paths::raw_dir(dir);
        let init_lock = acquire_raw_init_lock(&raw_dir)?;
        if let Err(error) = ensure_no_writer_lock(dir).and_then(|()| ensure_no_snapshot_lock(dir)) {
            return match release_raw_init_lock(&init_lock) {
                Ok(()) => Err(error),
                Err(release_error) => Err(release_error),
            };
        }
        validate_held_raw_init_lock(&init_lock)?;
        durable_create_dir_all(&raw_dir)?;
        validate_held_raw_init_lock(&init_lock)?;
        before_pre_writer_lock_checks();
        if let Err(error) = ensure_no_writer_lock(dir) {
            return release_init_after_expected_conflict(&init_lock, error);
        }
        if let Err(error) = ensure_no_snapshot_lock(dir) {
            return release_init_after_expected_conflict(&init_lock, error);
        }
        match acquire_writer_lock(dir) {
            Ok(()) => {}
            Err(error @ StorageError::WriterAlreadyHeld(_)) => {
                return release_init_after_expected_conflict(&init_lock, error);
            }
            Err(error) => return Err(error),
        }
        if let Err(error) = post_writer_snapshot_check(dir) {
            return match error {
                error @ StorageError::SnapshotAlreadyHeld(_) => {
                    release_startup_locks(dir, &init_lock, error)
                }
                error => Err(error),
            };
        }
        validate_held_raw_init_lock(&init_lock)?;

        let segment_path = paths::active_segment_path(dir);
        if !segment_path.exists() {
            // Any error after the namespace entry is attempted quarantines the
            // run by intentionally retaining the already-durable WRITE_LOCK.
            create_segment_durable(dir, &segment_path)?;
        }

        match repair_recovery_marker(dir, &segment_path) {
            Ok(()) => {}
            Err(error @ StorageError::InvalidRawLogRecoveryMarker { .. }) => {
                return release_startup_locks(dir, &init_lock, error);
            }
            Err(error) => return Err(error),
        }
        let last_seq = recover_segment(&segment_path)?;

        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&segment_path)
            .map_err(|e| StorageError::io(&segment_path, e))?;
        file.seek(SeekFrom::End(0))
            .map_err(|e| StorageError::io(&segment_path, e))?;

        let mut opened = Self {
            dir: dir.to_path_buf(),
            segment_path,
            file,
            last_seq,
            poisoned: false,
            visible_len: None,
            #[cfg(test)]
            test_fail_write_after: None,
            #[cfg(test)]
            test_fail_next_sync: false,
            #[cfg(test)]
            test_fail_next_rollback: false,
            #[cfg(test)]
            test_fail_next_marker_write: false,
            #[cfg(test)]
            test_fail_next_marker_dir_sync: false,
            #[cfg(test)]
            test_segment_write_calls: 0,
            #[cfg(test)]
            test_segment_sync_calls: 0,
            holds_writer_lock: true,
            release_lock_on_drop: true,
        };
        if let Err(error) = release_raw_init_lock(&init_lock) {
            opened.release_lock_on_drop = false;
            return Err(error);
        }
        Ok(opened)
    }

    /// Open a read-only view (scan/recovery). Does not take the writer lock.
    pub fn open_reader(dir: &Path) -> StorageResult<RawEventLogReader> {
        RawEventLogReader::open(dir)
    }

    /// Append `payload` with `schema_version`, fsync, return assigned `IngestSeq`.
    ///
    /// Sequence numbers start at 1 and increase by 1 on each successful append.
    pub fn append_fsync(
        &mut self,
        payload: &[u8],
        schema_version: u16,
    ) -> StorageResult<IngestSeq> {
        self.append_batch_fsync(&[(schema_version, payload)])
            .map(|seqs| seqs[0])
    }

    /// Append a whole batch of frames with **one** write + fsync (group commit).
    ///
    /// Sequence numbers are assigned in slice order, contiguous after
    /// [`Self::last_valid_seq`]. On error nothing is acknowledged and
    /// `last_valid_seq` does not advance; recovery truncates any partial tail.
    /// After a write/fsync error, this instance rejects every later append,
    /// including an empty batch, until the log is reopened.
    pub fn append_batch_fsync(&mut self, frames: &[(u16, &[u8])]) -> StorageResult<Vec<IngestSeq>> {
        if self.poisoned {
            return Err(StorageError::RawLogPoisoned(self.segment_path.clone()));
        }
        if frames.is_empty() {
            return Ok(Vec::new());
        }
        let mut buffer = Vec::with_capacity(
            frames
                .iter()
                .map(|(_, payload)| HEADER_LEN + payload.len() + CHECKSUM_LEN)
                .sum(),
        );
        let mut seqs = Vec::with_capacity(frames.len());
        let mut next = self.last_seq.0;
        for (schema_version, payload) in frames {
            next += 1;
            let seq = IngestSeq(next);
            buffer.extend_from_slice(&encode_frame(seq, *schema_version, payload));
            seqs.push(seq);
        }
        let committed_len = self
            .file
            .seek(SeekFrom::End(0))
            .map_err(|error| StorageError::io(&self.segment_path, error))?;
        if let Err(error) = self.write_batch_bytes(&buffer) {
            return Err(self.fail_append(committed_len, error));
        }
        if let Err(error) = self.sync_batch() {
            return Err(self.fail_append(committed_len, error));
        }

        self.last_seq = IngestSeq(next);
        Ok(seqs)
    }

    fn write_batch_bytes(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        self.file.seek(SeekFrom::End(0))?;
        #[cfg(test)]
        {
            self.test_segment_write_calls += 1;
        }
        #[cfg(test)]
        if let Some(after) = self.test_fail_write_after.take() {
            let prefix = after.min(bytes.len());
            self.file.write_all(&bytes[..prefix])?;
            return Err(std::io::Error::other("injected raw log write failure"));
        }
        self.file.write_all(bytes)
    }

    fn sync_batch(&mut self) -> std::io::Result<()> {
        #[cfg(test)]
        {
            self.test_segment_sync_calls += 1;
        }
        #[cfg(test)]
        if std::mem::take(&mut self.test_fail_next_sync) {
            return Err(std::io::Error::other("injected raw log fsync failure"));
        }
        self.file.sync_all()
    }

    fn fail_append(&mut self, committed_len: u64, append_error: std::io::Error) -> StorageError {
        self.poisoned = true;
        match self.rollback_to(committed_len) {
            Ok(()) => StorageError::io(&self.segment_path, append_error),
            Err(rollback_error) => {
                self.visible_len = Some(committed_len);
                match self.persist_recovery_marker(committed_len) {
                    Ok(()) => StorageError::RawLogRollbackFailed {
                        path: self.segment_path.clone(),
                        append_error,
                        rollback_error,
                    },
                    Err(marker_error) => {
                        self.release_lock_on_drop = false;
                        StorageError::RawLogRecoveryMarkerFailed {
                            path: self.segment_path.clone(),
                            append_error,
                            rollback_error,
                            marker_error,
                        }
                    }
                }
            }
        }
    }

    fn rollback_to(&mut self, committed_len: u64) -> std::io::Result<()> {
        #[cfg(test)]
        if std::mem::take(&mut self.test_fail_next_rollback) {
            return Err(std::io::Error::other("injected raw log rollback failure"));
        }
        self.file.set_len(committed_len)?;
        self.file.sync_all()
    }

    fn persist_recovery_marker(&mut self, committed_len: u64) -> std::io::Result<()> {
        #[cfg(test)]
        if std::mem::take(&mut self.test_fail_next_marker_write) {
            return Err(std::io::Error::other(
                "injected recovery marker write failure",
            ));
        }
        #[cfg(test)]
        let fail_dir_sync = std::mem::take(&mut self.test_fail_next_marker_dir_sync);
        #[cfg(not(test))]
        let fail_dir_sync = false;
        persist_recovery_marker(&self.dir, committed_len, fail_dir_sync)
    }

    /// Highest ingest seq of a complete valid frame, or `IngestSeq(0)` if empty.
    pub fn last_valid_seq(&self) -> IngestSeq {
        self.last_seq
    }

    /// Iterate records with `ingest_seq >= from` in log order.
    pub fn scan_from(
        &self,
        from: IngestSeq,
    ) -> impl Iterator<Item = StorageResult<RawRecord>> + '_ {
        ScanIter::new(&self.segment_path, from, self.visible_len)
    }

    /// Root directory of this log.
    pub fn dir(&self) -> &Path {
        &self.dir
    }
}

impl Drop for RawEventLog {
    fn drop(&mut self) {
        if self.holds_writer_lock && self.release_lock_on_drop {
            let _ = release_writer_lock(&self.dir);
            self.holds_writer_lock = false;
        }
    }
}

impl RawEventLogReader {
    pub fn open(dir: &Path) -> StorageResult<Self> {
        Self::open_with_snapshot_hook(dir, || {})
    }

    fn open_with_snapshot_hook(dir: &Path, after_snapshot: impl FnOnce()) -> StorageResult<Self> {
        let mut after_snapshot = Some(after_snapshot);
        let raw_dir = paths::raw_dir(dir);
        ensure_no_raw_init_lock(&raw_dir)?;
        ensure_no_writer_lock(dir)?;
        if !raw_dir.exists() {
            after_snapshot.take().expect("snapshot hook available")();
            ensure_no_raw_init_lock(&raw_dir)?;
            ensure_no_writer_lock(dir)?;
            if !raw_dir.exists() {
                return Ok(Self {
                    dir: dir.to_path_buf(),
                    segment_path: paths::active_segment_path(dir),
                    last_seq: IngestSeq::ZERO,
                    snapshot_len: 0,
                });
            }
        }

        ensure_no_raw_init_lock(&raw_dir)?;
        acquire_snapshot_lock(dir)?;
        let snapshot = Self::snapshot_while_locked(dir, move || {
            if let Some(after_snapshot) = after_snapshot {
                after_snapshot();
            }
        });
        let release = release_snapshot_lock(dir);
        match (snapshot, release) {
            (Ok(reader), Ok(())) => Ok(reader),
            (_, Err(error)) => Err(error),
            (Err(error), Ok(())) => Err(error),
        }
    }

    fn snapshot_while_locked(dir: &Path, after_snapshot: impl FnOnce()) -> StorageResult<Self> {
        let raw_dir = paths::raw_dir(dir);
        ensure_no_raw_init_lock(&raw_dir)?;
        ensure_no_writer_lock(dir)?;
        let segment_path = paths::active_segment_path(dir);
        let segment_len = match fs::metadata(&segment_path) {
            Ok(metadata) => metadata.len(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
            Err(error) => return Err(StorageError::io(&segment_path, error)),
        };
        after_snapshot();
        ensure_no_raw_init_lock(&raw_dir)?;
        ensure_no_writer_lock(dir)?;
        let marker_boundary = read_recovery_marker(dir)?;
        ensure_no_writer_lock(dir)?;
        if marker_boundary.is_some_and(|boundary| boundary > segment_len) {
            return Err(StorageError::InvalidRawLogRecoveryMarker {
                path: recovery_marker_path(dir),
                reason: "boundary exceeds segment snapshot length".into(),
            });
        }
        let scan_limit = marker_boundary
            .map(|boundary| boundary.min(segment_len))
            .unwrap_or(segment_len);
        // Read-only recovery of last seq (no truncate — writer owns repair).
        let (last_seq, snapshot_len) = if scan_limit == 0 {
            (IngestSeq::ZERO, 0)
        } else {
            scan_last_valid_snapshot(&segment_path, scan_limit)?
        };
        Ok(Self {
            dir: dir.to_path_buf(),
            segment_path,
            last_seq,
            snapshot_len,
        })
    }

    pub fn last_valid_seq(&self) -> IngestSeq {
        self.last_seq
    }

    pub fn scan_from(
        &self,
        from: IngestSeq,
    ) -> impl Iterator<Item = StorageResult<RawRecord>> + '_ {
        ScanIter::new(&self.segment_path, from, Some(self.snapshot_len))
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }
}

fn writer_lock_path(dir: &Path) -> PathBuf {
    paths::raw_dir(dir).join(WRITER_LOCK_NAME)
}

fn snapshot_lock_path(dir: &Path) -> PathBuf {
    paths::raw_dir(dir).join(SNAPSHOT_LOCK_NAME)
}

fn acquire_writer_lock(dir: &Path) -> StorageResult<()> {
    let lock_path = writer_lock_path(dir);
    let mut lock = match OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&lock_path)
    {
        Ok(lock) => lock,
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            return Err(StorageError::WriterAlreadyHeld(dir.to_path_buf()));
        }
        Err(error) => return Err(StorageError::io(&lock_path, error)),
    };

    let pid_line = format!("pid={}\n", std::process::id());
    let durability = lock
        .write_all(pid_line.as_bytes())
        .and_then(|()| lock.sync_all())
        .and_then(|()| sync_directory(&paths::raw_dir(dir)));
    if let Err(error) = durability {
        drop(lock);
        if fs::remove_file(&lock_path).is_ok() {
            let _ = sync_directory(&paths::raw_dir(dir));
        }
        return Err(StorageError::io(&lock_path, error));
    }
    Ok(())
}

fn acquire_snapshot_lock(dir: &Path) -> StorageResult<()> {
    let lock_path = snapshot_lock_path(dir);
    let mut lock = match OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&lock_path)
    {
        Ok(lock) => lock,
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            return Err(StorageError::SnapshotAlreadyHeld(dir.to_path_buf()));
        }
        Err(error) => return Err(StorageError::io(&lock_path, error)),
    };

    let pid_line = format!("pid={}\n", std::process::id());
    let durability = lock
        .write_all(pid_line.as_bytes())
        .and_then(|()| lock.sync_all())
        .and_then(|()| sync_directory(&paths::raw_dir(dir)));
    if let Err(error) = durability {
        drop(lock);
        if fs::remove_file(&lock_path).is_ok() {
            let _ = sync_directory(&paths::raw_dir(dir));
        }
        return Err(StorageError::io(&lock_path, error));
    }
    Ok(())
}

fn ensure_no_snapshot_lock(dir: &Path) -> StorageResult<()> {
    let lock_path = snapshot_lock_path(dir);
    match fs::metadata(&lock_path) {
        Ok(_) => Err(StorageError::SnapshotAlreadyHeld(dir.to_path_buf())),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(StorageError::io(&lock_path, error)),
    }
}

fn release_snapshot_lock(dir: &Path) -> StorageResult<()> {
    let lock_path = snapshot_lock_path(dir);
    match fs::remove_file(&lock_path) {
        Ok(()) => sync_directory(&paths::raw_dir(dir))
            .map_err(|error| StorageError::io(paths::raw_dir(dir), error)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(StorageError::io(&lock_path, error)),
    }
}

fn ensure_no_writer_lock(dir: &Path) -> StorageResult<()> {
    let lock_path = writer_lock_path(dir);
    match fs::metadata(&lock_path) {
        Ok(_) => Err(StorageError::WriterAlreadyHeld(dir.to_path_buf())),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(StorageError::io(&lock_path, error)),
    }
}

fn release_writer_lock(dir: &Path) -> StorageResult<()> {
    let lock_path = writer_lock_path(dir);
    match fs::remove_file(&lock_path) {
        Ok(()) => sync_directory(&paths::raw_dir(dir))
            .map_err(|error| StorageError::io(paths::raw_dir(dir), error)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(StorageError::io(&lock_path, error)),
    }
}

fn sync_directory(path: &Path) -> std::io::Result<()> {
    #[cfg(windows)]
    let directory = {
        use std::os::windows::fs::OpenOptionsExt;
        const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
        OpenOptions::new()
            .write(true)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
            .open(path)?
    };
    #[cfg(not(windows))]
    let directory = File::open(path)?;
    directory.sync_all()
}

fn durable_create_dir_all(path: &Path) -> StorageResult<()> {
    let mut missing = Vec::new();
    let mut cursor = path;
    loop {
        match fs::metadata(cursor) {
            Ok(metadata) if metadata.is_dir() => break,
            Ok(_) => {
                return Err(StorageError::io(
                    cursor,
                    std::io::Error::new(
                        std::io::ErrorKind::NotADirectory,
                        "durable directory path is not a directory",
                    ),
                ));
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                missing.push(cursor.to_path_buf());
                cursor = cursor.parent().ok_or_else(|| {
                    StorageError::io(
                        cursor,
                        std::io::Error::new(
                            std::io::ErrorKind::NotFound,
                            "no existing parent for durable directory creation",
                        ),
                    )
                })?;
            }
            Err(error) => return Err(StorageError::io(cursor, error)),
        }
    }

    for directory in missing.iter().rev() {
        if let Err(error) = fs::create_dir(directory) {
            return Err(StorageError::io(directory, error));
        }
        let parent = directory.parent().expect("missing directory has parent");
        let durability = maybe_fail_durability(DurabilityStage::ParentDirectory)
            .and_then(|()| sync_directory(parent))
            .and_then(|()| sync_directory(directory));
        if let Err(error) = durability {
            return Err(StorageError::io(directory, error));
        }
    }
    Ok(())
}

fn normalized_path(path: &Path) -> std::io::Result<PathBuf> {
    let absolute = std::path::absolute(path)?;
    let mut cursor = absolute.as_path();
    let mut suffix = Vec::new();
    loop {
        match fs::canonicalize(cursor) {
            Ok(mut normalized) => {
                for component in suffix.iter().rev() {
                    normalized.push(component);
                }
                return Ok(normalized);
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let component = cursor.file_name().ok_or(error)?;
                suffix.push(component.to_os_string());
                cursor = cursor.parent().ok_or_else(|| {
                    std::io::Error::new(
                        std::io::ErrorKind::NotFound,
                        "no existing ancestor for durable directory path",
                    )
                })?;
            }
            Err(error) => return Err(error),
        }
    }
}

struct RawInitLock {
    path: PathBuf,
    host: PathBuf,
    target: PathBuf,
    target_key: String,
}

fn raw_init_target(target: &Path) -> StorageResult<(PathBuf, String)> {
    let normalized = normalized_path(target).map_err(|error| StorageError::io(target, error))?;
    let display = normalized.to_string_lossy().into_owned();
    #[cfg(windows)]
    let display = display.replace('\\', "/").to_lowercase();
    Ok((normalized, display))
}

fn raw_init_lock_name_from_key(target_key: &str) -> String {
    let digest = blake3::hash(target_key.as_bytes());
    format!("RAW_INIT_LOCK_{}", digest.to_hex())
}

#[cfg(test)]
fn raw_init_lock_name(target: &Path) -> StorageResult<String> {
    let (_, target_key) = raw_init_target(target)?;
    let digest = blake3::hash(target_key.as_bytes());
    Ok(format!("RAW_INIT_LOCK_{}", digest.to_hex()))
}

fn encode_raw_init_lock(target_key: &str) -> Vec<u8> {
    let target = target_key.as_bytes();
    let mut body = Vec::with_capacity(RAW_INIT_MAGIC.len() + 8 + target.len());
    body.extend_from_slice(RAW_INIT_MAGIC);
    body.extend_from_slice(&std::process::id().to_le_bytes());
    body.extend_from_slice(&(target.len() as u32).to_le_bytes());
    body.extend_from_slice(target);
    let checksum = blake3::hash(&body);
    body.extend_from_slice(checksum.as_bytes());
    body
}

fn validate_raw_init_lock(path: &Path, expected_target: &str) -> StorageResult<()> {
    let bytes = fs::read(path).map_err(|error| StorageError::io(path, error))?;
    let fixed = RAW_INIT_MAGIC.len() + 8 + CHECKSUM_LEN;
    if bytes.len() < fixed || !bytes.starts_with(RAW_INIT_MAGIC) {
        return Err(StorageError::InvalidRawInitLock {
            path: path.to_path_buf(),
            reason: "bad protocol header or truncated record".into(),
        });
    }
    let checksum_offset = bytes.len() - CHECKSUM_LEN;
    let expected_checksum = blake3::hash(&bytes[..checksum_offset]);
    if expected_checksum.as_bytes() != &bytes[checksum_offset..] {
        return Err(StorageError::InvalidRawInitLock {
            path: path.to_path_buf(),
            reason: "checksum mismatch".into(),
        });
    }
    let length_offset = RAW_INIT_MAGIC.len() + 4;
    let target_len = u32::from_le_bytes(
        bytes[length_offset..length_offset + 4]
            .try_into()
            .expect("four-byte target length"),
    ) as usize;
    let target_offset = length_offset + 4;
    if target_offset + target_len != checksum_offset {
        return Err(StorageError::InvalidRawInitLock {
            path: path.to_path_buf(),
            reason: "invalid target length".into(),
        });
    }
    if bytes[target_offset..checksum_offset] != *expected_target.as_bytes() {
        return Err(StorageError::InvalidRawInitLock {
            path: path.to_path_buf(),
            reason: "normalized target mismatch".into(),
        });
    }
    Ok(())
}

fn raw_init_lock_paths(target: &Path) -> StorageResult<(PathBuf, String, Vec<PathBuf>)> {
    let (normalized, target_key) = raw_init_target(target)?;
    let lock_name = raw_init_lock_name_from_key(&target_key);
    let mut found = Vec::new();
    for ancestor in normalized.ancestors() {
        match fs::metadata(ancestor) {
            Ok(metadata) if metadata.is_dir() => {}
            Ok(_) => continue,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(StorageError::io(ancestor, error)),
        }
        let candidate = ancestor.join(&lock_name);
        match fs::metadata(&candidate) {
            Ok(_) => {
                validate_raw_init_lock(&candidate, &target_key)?;
                found.push(candidate);
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(StorageError::io(&candidate, error)),
        }
    }
    if found.len() > 1 {
        return Err(StorageError::InvalidRawInitLock {
            path: found[0].clone(),
            reason: "multiple init locks for one normalized target".into(),
        });
    }
    Ok((normalized, target_key, found))
}

fn ensure_no_raw_init_lock(target: &Path) -> StorageResult<()> {
    let (_, _, found) = raw_init_lock_paths(target)?;
    match found.into_iter().next() {
        Some(path) => Err(StorageError::RawInitAlreadyHeld(path)),
        None => Ok(()),
    }
}

fn acquire_raw_init_lock(target: &Path) -> StorageResult<RawInitLock> {
    ensure_no_raw_init_lock(target)?;
    let (normalized, target_key) = raw_init_target(target)?;
    let lock_name = raw_init_lock_name_from_key(&target_key);
    for host in normalized.ancestors() {
        if host.parent().is_none() {
            break;
        }
        if !matches!(fs::metadata(host), Ok(metadata) if metadata.is_dir()) {
            continue;
        }
        let path = host.join(&lock_name);
        let mut file = match OpenOptions::new().write(true).create_new(true).open(&path) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                return ensure_no_raw_init_lock(target)
                    .and_then(|()| Err(StorageError::RawInitAlreadyHeld(path.clone())));
            }
            Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => continue,
            Err(error) => return Err(StorageError::io(&path, error)),
        };
        let durability = file
            .write_all(&encode_raw_init_lock(&target_key))
            .and_then(|()| maybe_fail_durability(DurabilityStage::InitFile))
            .and_then(|()| file.sync_all())
            .and_then(|()| maybe_fail_durability(DurabilityStage::InitDirectory))
            .and_then(|()| sync_directory(host));
        if let Err(error) = durability {
            drop(file);
            if fs::remove_file(&path).is_ok() {
                let _ = sync_directory(host);
            }
            return Err(StorageError::io(&path, error));
        }
        let (_, _, found) = raw_init_lock_paths(target)?;
        if found.len() != 1 || found[0] != path {
            return Err(StorageError::InvalidRawInitLock {
                path,
                reason: "init lock generation changed after acquisition".into(),
            });
        }
        return Ok(RawInitLock {
            path,
            host: host.to_path_buf(),
            target: normalized,
            target_key,
        });
    }
    Err(StorageError::io(
        &normalized,
        std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "no existing writable non-root ancestor for raw init lock",
        ),
    ))
}

fn validate_held_raw_init_lock(lock: &RawInitLock) -> StorageResult<()> {
    let (_, target_key, found) = raw_init_lock_paths(&lock.target)?;
    if target_key != lock.target_key || found.len() != 1 || found[0] != lock.path {
        return Err(StorageError::InvalidRawInitLock {
            path: lock.path.clone(),
            reason: "init lock generation changed while held".into(),
        });
    }
    Ok(())
}

fn release_raw_init_lock(lock: &RawInitLock) -> StorageResult<()> {
    maybe_fail_durability(DurabilityStage::InitDelete)
        .and_then(|()| fs::remove_file(&lock.path))
        .and_then(|()| maybe_fail_durability(DurabilityStage::InitDeleteDirectory))
        .and_then(|()| sync_directory(&lock.host))
        .map_err(|error| StorageError::io(&lock.path, error))
}

fn release_init_after_expected_conflict<T>(
    init_lock: &RawInitLock,
    error: StorageError,
) -> StorageResult<T> {
    match error {
        error @ (StorageError::WriterAlreadyHeld(_) | StorageError::SnapshotAlreadyHeld(_)) => {
            match release_raw_init_lock(init_lock) {
                Ok(()) => Err(error),
                Err(release_error) => Err(release_error),
            }
        }
        error => Err(error),
    }
}

fn release_startup_locks<T>(
    dir: &Path,
    init_lock: &RawInitLock,
    original_error: StorageError,
) -> StorageResult<T> {
    let writer_release = release_writer_lock(dir);
    let init_release = release_raw_init_lock(init_lock);
    match (writer_release, init_release) {
        (Ok(()), Ok(())) => Err(original_error),
        (Err(error), _) => Err(error),
        (Ok(()), Err(error)) => Err(error),
    }
}

fn create_segment_durable(dir: &Path, segment_path: &Path) -> StorageResult<()> {
    let segment = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(segment_path)
        .map_err(|error| StorageError::io(segment_path, error))?;
    maybe_fail_durability(DurabilityStage::SegmentFile)
        .and_then(|()| segment.sync_all())
        .map_err(|error| StorageError::io(segment_path, error))?;
    maybe_fail_durability(DurabilityStage::SegmentDirectory)
        .and_then(|()| sync_directory(&paths::raw_dir(dir)))
        .map_err(|error| StorageError::io(paths::raw_dir(dir), error))
}

fn recovery_marker_path(dir: &Path) -> PathBuf {
    paths::raw_dir(dir).join(RECOVERY_MARKER_NAME)
}

fn recovery_marker_temp_path(dir: &Path) -> PathBuf {
    paths::raw_dir(dir).join(RECOVERY_MARKER_TEMP_NAME)
}

fn encode_recovery_marker(committed_len: u64) -> [u8; RECOVERY_MARKER_LEN] {
    let mut bytes = [0u8; RECOVERY_MARKER_LEN];
    bytes[..4].copy_from_slice(RECOVERY_MARKER_MAGIC);
    bytes[4..12].copy_from_slice(&committed_len.to_le_bytes());
    let checksum = blake3::hash(&bytes[..12]);
    bytes[12..].copy_from_slice(checksum.as_bytes());
    bytes
}

fn persist_recovery_marker(
    dir: &Path,
    committed_len: u64,
    fail_dir_sync: bool,
) -> std::io::Result<()> {
    let marker_path = recovery_marker_path(dir);
    let temp_path = recovery_marker_temp_path(dir);
    if marker_path.exists() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            "recovery marker already exists",
        ));
    }

    let mut temp = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temp_path)?;
    let install = temp
        .write_all(&encode_recovery_marker(committed_len))
        .and_then(|()| temp.sync_all());
    if let Err(error) = install {
        drop(temp);
        let _ = fs::remove_file(&temp_path);
        return Err(error);
    }
    drop(temp);

    if let Err(error) = fs::rename(&temp_path, &marker_path) {
        let _ = fs::remove_file(&temp_path);
        return Err(error);
    }
    if fail_dir_sync {
        return Err(std::io::Error::other(
            "injected recovery marker directory sync failure",
        ));
    }
    sync_directory(&paths::raw_dir(dir))
}

fn read_recovery_marker(dir: &Path) -> StorageResult<Option<u64>> {
    let marker_path = recovery_marker_path(dir);
    let bytes = match fs::read(&marker_path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(StorageError::io(&marker_path, error)),
    };
    if bytes.len() != RECOVERY_MARKER_LEN {
        return Err(StorageError::InvalidRawLogRecoveryMarker {
            path: marker_path,
            reason: "wrong marker length".into(),
        });
    }
    if bytes[..4] != *RECOVERY_MARKER_MAGIC || blake3::hash(&bytes[..12]).as_bytes() != &bytes[12..]
    {
        return Err(StorageError::InvalidRawLogRecoveryMarker {
            path: marker_path,
            reason: "magic or checksum mismatch".into(),
        });
    }
    Ok(Some(u64::from_le_bytes(
        bytes[4..12].try_into().expect("marker length checked"),
    )))
}

fn clear_recovery_marker(dir: &Path) -> StorageResult<()> {
    let marker_path = recovery_marker_path(dir);
    fs::remove_file(&marker_path).map_err(|error| StorageError::io(&marker_path, error))?;
    sync_directory(&paths::raw_dir(dir))
        .map_err(|error| StorageError::io(paths::raw_dir(dir), error))
}

fn repair_recovery_marker(dir: &Path, segment_path: &Path) -> StorageResult<()> {
    let Some(committed_len) = read_recovery_marker(dir)? else {
        return Ok(());
    };
    let segment_len = fs::metadata(segment_path)
        .map_err(|error| StorageError::io(segment_path, error))?
        .len();
    if committed_len > segment_len {
        return Err(StorageError::InvalidRawLogRecoveryMarker {
            path: recovery_marker_path(dir),
            reason: "boundary exceeds segment length".into(),
        });
    }
    let segment = OpenOptions::new()
        .read(true)
        .write(true)
        .open(segment_path)
        .map_err(|error| StorageError::io(segment_path, error))?;
    segment
        .set_len(committed_len)
        .and_then(|()| segment.sync_all())
        .map_err(|error| StorageError::io(segment_path, error))?;
    clear_recovery_marker(dir)
}

/// Scan last valid seq without truncating (reader path).
fn scan_last_valid_snapshot(path: &Path, file_len: u64) -> StorageResult<(IngestSeq, u64)> {
    let mut file = OpenOptions::new()
        .read(true)
        .open(path)
        .map_err(|e| StorageError::io(path, e))?;
    file.seek(SeekFrom::Start(0))
        .map_err(|e| StorageError::io(path, e))?;

    let mut offset: u64 = 0;
    let mut last_seq = IngestSeq::ZERO;
    let mut expected_seq: u64 = 1;

    while let FrameRead::Complete(rec, frame_len) = try_read_frame(&mut file, offset, file_len)? {
        if rec.ingest_seq.0 != expected_seq || !rec.checksum_ok {
            break;
        }
        last_seq = rec.ingest_seq;
        expected_seq = rec.ingest_seq.0 + 1;
        offset += frame_len;
    }
    Ok((last_seq, offset))
}

fn encode_frame(seq: IngestSeq, schema_version: u16, payload: &[u8]) -> Vec<u8> {
    let len = payload.len() as u32;
    let mut buf = Vec::with_capacity(HEADER_LEN + payload.len() + CHECKSUM_LEN);
    buf.extend_from_slice(MAGIC);
    buf.extend_from_slice(&schema_version.to_le_bytes());
    buf.extend_from_slice(&seq.0.to_le_bytes());
    buf.extend_from_slice(&len.to_le_bytes());
    buf.extend_from_slice(payload);
    let digest = blake3::hash(&buf);
    buf.extend_from_slice(digest.as_bytes());
    buf
}

/// Scan segment, truncate after last valid frame, return last valid seq.
fn recover_segment(path: &Path) -> StorageResult<IngestSeq> {
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .map_err(|e| StorageError::io(path, e))?;

    let file_len = file
        .seek(SeekFrom::End(0))
        .map_err(|e| StorageError::io(path, e))?;
    file.seek(SeekFrom::Start(0))
        .map_err(|e| StorageError::io(path, e))?;

    let mut offset: u64 = 0;
    let mut last_seq = IngestSeq::ZERO;
    let mut expected_seq: u64 = 1;

    while let FrameRead::Complete(rec, frame_len) = try_read_frame(&mut file, offset, file_len)? {
        if rec.ingest_seq.0 != expected_seq {
            // Treat as corruption boundary; truncate before this frame.
            break;
        }
        if !rec.checksum_ok {
            break;
        }
        last_seq = rec.ingest_seq;
        expected_seq = rec.ingest_seq.0 + 1;
        offset += frame_len;
    }

    if offset < file_len {
        file.set_len(offset)
            .map_err(|e| StorageError::io(path, e))?;
        file.sync_all().map_err(|e| StorageError::io(path, e))?;
    }

    Ok(last_seq)
}

enum FrameRead {
    Complete(RawRecord, u64),
    Incomplete,
    EndOfValid,
}

fn try_read_frame(file: &mut File, offset: u64, file_len: u64) -> StorageResult<FrameRead> {
    if offset >= file_len {
        return Ok(FrameRead::EndOfValid);
    }
    let remaining = file_len - offset;
    if remaining < HEADER_LEN as u64 {
        return Ok(FrameRead::Incomplete);
    }

    file.seek(SeekFrom::Start(offset))
        .map_err(StorageError::IoSimple)?;

    let mut header = [0u8; HEADER_LEN];
    file.read_exact(&mut header)
        .map_err(StorageError::IoSimple)?;

    if &header[0..4] != MAGIC.as_slice() {
        // Garbage / torn tail without valid magic.
        return Ok(FrameRead::Incomplete);
    }

    let schema_version = u16::from_le_bytes([header[4], header[5]]);
    let ingest_seq = u64::from_le_bytes(header[6..14].try_into().unwrap());
    let payload_len = u32::from_le_bytes(header[14..18].try_into().unwrap()) as u64;

    let total = HEADER_LEN as u64 + payload_len + CHECKSUM_LEN as u64;
    if remaining < total {
        return Ok(FrameRead::Incomplete);
    }

    let mut payload = vec![0u8; payload_len as usize];
    if payload_len > 0 {
        file.read_exact(&mut payload)
            .map_err(StorageError::IoSimple)?;
    }

    let mut checksum = [0u8; CHECKSUM_LEN];
    file.read_exact(&mut checksum)
        .map_err(StorageError::IoSimple)?;

    // Recompute blake3 over magic..payload
    let mut hasher = blake3::Hasher::new();
    hasher.update(&header);
    hasher.update(&payload);
    let expected = hasher.finalize();
    let checksum_ok = expected.as_bytes() == &checksum;

    if !checksum_ok {
        // Complete bytes but bad checksum — treat as invalid boundary (discard from here).
        return Ok(FrameRead::Incomplete);
    }

    Ok(FrameRead::Complete(
        RawRecord {
            ingest_seq: IngestSeq(ingest_seq),
            schema_version,
            payload,
            checksum_ok: true,
        },
        total,
    ))
}

struct ScanIter {
    file: Option<File>,
    offset: u64,
    file_len: u64,
    from: IngestSeq,
    done: bool,
}

impl ScanIter {
    fn new(path: &Path, from: IngestSeq, visible_len: Option<u64>) -> Self {
        match File::open(path) {
            Ok(mut f) => {
                let actual_len = f.seek(SeekFrom::End(0)).unwrap_or(0);
                let file_len = visible_len.unwrap_or(actual_len).min(actual_len);
                let _ = f.seek(SeekFrom::Start(0));
                Self {
                    file: Some(f),
                    offset: 0,
                    file_len,
                    from,
                    done: false,
                }
            }
            Err(_) => Self {
                file: None,
                offset: 0,
                file_len: 0,
                from,
                done: true,
            },
        }
    }
}

impl Iterator for ScanIter {
    type Item = StorageResult<RawRecord>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let file = self.file.as_mut()?;
        loop {
            match try_read_frame(file, self.offset, self.file_len) {
                Ok(FrameRead::Complete(rec, frame_len)) => {
                    self.offset += frame_len;
                    if rec.ingest_seq.0 >= self.from.0 {
                        return Some(Ok(rec));
                    }
                    // skip records before `from`
                }
                Ok(FrameRead::EndOfValid) | Ok(FrameRead::Incomplete) => {
                    self.done = true;
                    return None;
                }
                Err(e) => {
                    self.done = true;
                    return Some(Err(e));
                }
            }
        }
    }
}

#[cfg(test)]
mod unit_tests {
    use super::*;

    fn install_init_lock(host: &Path, target: &Path) -> PathBuf {
        let lock_path = host.join(raw_init_lock_name(target).unwrap());
        let (_, target_key) = raw_init_target(target).unwrap();
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&lock_path)
            .unwrap();
        file.write_all(&encode_raw_init_lock(&target_key)).unwrap();
        file.sync_all().unwrap();
        sync_directory(host).unwrap();
        lock_path
    }

    #[test]
    fn raw_init_lock_child_helper() {
        let Some(root) = std::env::var_os("PRA_RAW_INIT_CHILD_ROOT") else {
            return;
        };
        let root = PathBuf::from(root);
        let partial = root.join("partial");
        fs::create_dir(&partial).unwrap();
        let run_dir = partial.join("run");
        install_init_lock(&root, &paths::raw_dir(&run_dir));
    }

    #[test]
    fn durable_init_lock_is_visible_to_a_new_process() {
        let root = tempfile::tempdir().unwrap();
        let run_dir = root.path().join("partial").join("run");
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg("raw_log::unit_tests::raw_init_lock_child_helper")
            .arg("--nocapture")
            .env("PRA_RAW_INIT_CHILD_ROOT", root.path())
            .status()
            .unwrap();
        assert!(status.success());
        assert!(root.path().join("partial").is_dir());

        assert!(matches!(
            RawEventLog::open_reader(&run_dir),
            Err(StorageError::RawInitAlreadyHeld(_))
        ));
        assert!(matches!(
            RawEventLog::open(&run_dir),
            Err(StorageError::RawInitAlreadyHeld(_))
        ));
        assert!(!writer_lock_path(&run_dir).exists());
        assert!(!paths::active_segment_path(&run_dir).exists());
    }

    #[test]
    fn mismatched_init_lock_target_fails_closed() {
        let root = tempfile::tempdir().unwrap();
        let raw_dir = paths::raw_dir(root.path());
        let lock_path = root.path().join(raw_init_lock_name(&raw_dir).unwrap());
        let (_, other_target) = raw_init_target(&root.path().join("other").join("raw")).unwrap();
        fs::write(&lock_path, encode_raw_init_lock(&other_target)).unwrap();

        assert!(matches!(
            RawEventLog::open_reader(root.path()),
            Err(StorageError::InvalidRawInitLock { .. })
        ));
        assert!(matches!(
            RawEventLog::open(root.path()),
            Err(StorageError::InvalidRawInitLock { .. })
        ));
    }

    #[test]
    fn multiple_init_locks_on_ancestor_chain_fail_closed() {
        let root = tempfile::tempdir().unwrap();
        let partial = root.path().join("partial");
        fs::create_dir(&partial).unwrap();
        let run_dir = partial.join("run");
        let raw_dir = paths::raw_dir(&run_dir);
        install_init_lock(root.path(), &raw_dir);
        install_init_lock(&partial, &raw_dir);

        assert!(matches!(
            RawEventLog::open_reader(&run_dir),
            Err(StorageError::InvalidRawInitLock { .. })
        ));
        assert!(matches!(
            RawEventLog::open(&run_dir),
            Err(StorageError::InvalidRawInitLock { .. })
        ));
    }

    #[test]
    fn partial_directory_cannot_bypass_ancestor_init_lock() {
        let root = tempfile::tempdir().unwrap();
        let run_dir = root.path().join("partial").join("run");
        fs::create_dir(root.path().join("partial")).unwrap();
        let raw_dir = paths::raw_dir(&run_dir);
        let _lock_path = install_init_lock(root.path(), &raw_dir);

        let reader = RawEventLog::open_reader(&run_dir);
        let writer = RawEventLog::open(&run_dir);

        assert!(matches!(reader, Err(StorageError::RawInitAlreadyHeld(_))));
        assert!(matches!(writer, Err(StorageError::RawInitAlreadyHeld(_))));
        assert!(!writer_lock_path(&run_dir).exists());
        assert!(!paths::active_segment_path(&run_dir).exists());
    }

    #[test]
    fn concurrent_opener_cannot_cross_init_lock_before_mkdir() {
        let root = tempfile::tempdir().unwrap();
        let run_dir = root.path().join("run");
        let raw_dir = paths::raw_dir(&run_dir);
        let _lock_path = install_init_lock(root.path(), &raw_dir);
        let concurrent_dir = run_dir.clone();

        let opened = std::thread::spawn(move || RawEventLog::open(&concurrent_dir))
            .join()
            .unwrap();

        assert!(matches!(opened, Err(StorageError::RawInitAlreadyHeld(_))));
        assert!(!raw_dir.exists());
        assert!(!writer_lock_path(&run_dir).exists());
        assert!(!paths::active_segment_path(&run_dir).exists());
    }

    #[test]
    fn init_lock_durability_failures_do_not_create_raw_directory() {
        for stage in [DurabilityStage::InitFile, DurabilityStage::InitDirectory] {
            let root = tempfile::tempdir().unwrap();
            inject_durability_failure(stage);

            assert!(matches!(
                RawEventLog::open(root.path()),
                Err(StorageError::Io { .. })
            ));
            assert!(!paths::raw_dir(root.path()).exists());
        }
    }

    #[test]
    fn init_lock_release_failures_retain_writer_lock() {
        for stage in [
            DurabilityStage::InitDelete,
            DurabilityStage::InitDeleteDirectory,
        ] {
            let root = tempfile::tempdir().unwrap();
            inject_durability_failure(stage);

            assert!(matches!(
                RawEventLog::open(root.path()),
                Err(StorageError::Io { .. })
            ));
            assert!(writer_lock_path(root.path()).exists());
            assert!(matches!(
                RawEventLog::open_reader(root.path()),
                Err(StorageError::RawInitAlreadyHeld(_)) | Err(StorageError::WriterAlreadyHeld(_))
            ));
        }
    }

    #[test]
    fn successful_initialization_clears_init_lock_and_allows_reopen() {
        let root = tempfile::tempdir().unwrap();
        let raw_dir = paths::raw_dir(root.path());
        let lock_name = raw_init_lock_name(&raw_dir).unwrap();

        let writer = RawEventLog::open(root.path()).unwrap();
        assert!(!root.path().join(&lock_name).exists());
        assert!(!raw_dir.join(&lock_name).exists());
        drop(writer);

        let reopened = RawEventLog::open(root.path()).unwrap();
        drop(reopened);
    }

    #[test]
    fn snapshot_race_before_writer_lock_releases_init_lock() {
        let root = tempfile::tempdir().unwrap();
        let run_dir = root.path().to_path_buf();
        let hook_dir = run_dir.clone();

        let opened = RawEventLog::open_writer_with_pre_writer_lock_hook(&run_dir, move || {
            acquire_snapshot_lock(&hook_dir).unwrap();
        });

        assert!(matches!(opened, Err(StorageError::SnapshotAlreadyHeld(_))));
        release_snapshot_lock(&run_dir).unwrap();
        assert_eq!(
            raw_init_lock_paths(&paths::raw_dir(&run_dir))
                .unwrap()
                .2
                .len(),
            0
        );
        assert!(!writer_lock_path(&run_dir).exists());
        assert!(!paths::active_segment_path(&run_dir).exists());

        let writer = RawEventLog::open(&run_dir).unwrap();
        drop(writer);
    }

    #[test]
    fn post_writer_snapshot_metadata_error_retains_startup_locks() {
        let root = tempfile::tempdir().unwrap();
        let run_dir = root.path().to_path_buf();
        let raw_dir = paths::raw_dir(&run_dir);

        let opened = RawEventLog::open_writer_with_post_writer_snapshot_check(&run_dir, |dir| {
            Err(StorageError::io(
                snapshot_lock_path(dir),
                std::io::Error::other("injected snapshot metadata failure"),
            ))
        });

        assert!(matches!(opened, Err(StorageError::Io { .. })));
        assert!(writer_lock_path(&run_dir).exists());
        assert_eq!(raw_init_lock_paths(&raw_dir).unwrap().2.len(), 1);
        assert!(!paths::active_segment_path(&run_dir).exists());
        assert!(matches!(
            RawEventLog::open_reader(&run_dir),
            Err(StorageError::RawInitAlreadyHeld(_))
        ));
        assert!(matches!(
            RawEventLog::open(&run_dir),
            Err(StorageError::RawInitAlreadyHeld(_))
        ));
    }

    #[test]
    fn post_writer_snapshot_contention_releases_startup_locks() {
        let root = tempfile::tempdir().unwrap();
        let run_dir = root.path().to_path_buf();
        let raw_dir = paths::raw_dir(&run_dir);

        let opened = RawEventLog::open_writer_with_post_writer_snapshot_check(&run_dir, |dir| {
            Err(StorageError::SnapshotAlreadyHeld(dir.to_path_buf()))
        });

        assert!(matches!(opened, Err(StorageError::SnapshotAlreadyHeld(_))));
        assert!(!writer_lock_path(&run_dir).exists());
        assert_eq!(raw_init_lock_paths(&raw_dir).unwrap().2.len(), 0);
        assert!(!paths::active_segment_path(&run_dir).exists());

        let writer = RawEventLog::open(&run_dir).unwrap();
        drop(writer);
    }

    #[test]
    fn parent_directory_sync_failure_never_returns_a_writer() {
        let root = tempfile::tempdir().unwrap();
        let run_dir = root.path().join("new-parent").join("run");
        inject_durability_failure(DurabilityStage::ParentDirectory);

        let opened = RawEventLog::open(&run_dir);

        assert!(matches!(opened, Err(StorageError::Io { .. })));
        assert!(!paths::active_segment_path(&run_dir).exists());
    }

    #[test]
    fn new_segment_file_sync_failure_quarantines_the_writer_lock() {
        let dir = tempfile::tempdir().unwrap();
        inject_durability_failure(DurabilityStage::SegmentFile);

        let opened = RawEventLog::open(dir.path());

        assert!(matches!(opened, Err(StorageError::Io { .. })));
        assert!(writer_lock_path(dir.path()).exists());
        assert_eq!(
            raw_init_lock_paths(&paths::raw_dir(dir.path()))
                .unwrap()
                .2
                .len(),
            1
        );
        assert!(matches!(
            RawEventLog::open_reader(dir.path()),
            Err(StorageError::RawInitAlreadyHeld(_))
        ));
        assert!(matches!(
            RawEventLog::open(dir.path()),
            Err(StorageError::RawInitAlreadyHeld(_))
        ));
    }

    #[test]
    fn new_segment_directory_sync_failure_quarantines_the_writer_lock() {
        let dir = tempfile::tempdir().unwrap();
        inject_durability_failure(DurabilityStage::SegmentDirectory);

        let opened = RawEventLog::open(dir.path());

        assert!(matches!(opened, Err(StorageError::Io { .. })));
        assert!(writer_lock_path(dir.path()).exists());
        assert!(paths::active_segment_path(dir.path()).exists());
        assert_eq!(
            raw_init_lock_paths(&paths::raw_dir(dir.path()))
                .unwrap()
                .2
                .len(),
            1
        );
        assert!(matches!(
            RawEventLog::open_reader(dir.path()),
            Err(StorageError::RawInitAlreadyHeld(_))
        ));
        assert!(matches!(
            RawEventLog::open(dir.path()),
            Err(StorageError::RawInitAlreadyHeld(_))
        ));
    }

    #[test]
    fn successful_batch_uses_one_segment_write_and_sync_with_no_marker_io() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = RawEventLog::open(dir.path()).unwrap();

        let seqs = log
            .append_batch_fsync(&[(1, b"one".as_slice()), (1, b"two".as_slice())])
            .unwrap();

        assert_eq!(seqs, vec![IngestSeq(1), IngestSeq(2)]);
        assert_eq!(log.test_segment_write_calls, 1);
        assert_eq!(log.test_segment_sync_calls, 1);
        assert!(!recovery_marker_path(dir.path()).exists());
        assert!(!recovery_marker_temp_path(dir.path()).exists());
    }

    #[test]
    fn partial_write_failure_poisoning_preserves_acked_prefix_on_recovery() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = RawEventLog::open(dir.path()).unwrap();
        let acked = log.append_fsync(b"acked", 1).unwrap();

        log.test_fail_write_after = Some(HEADER_LEN + 2);
        assert!(matches!(
            log.append_fsync(b"failed", 1),
            Err(StorageError::Io { .. })
        ));
        assert_eq!(log.last_valid_seq(), acked);
        assert!(matches!(
            log.append_fsync(b"must-not-append", 1),
            Err(StorageError::RawLogPoisoned(_))
        ));
        drop(log);

        let mut recovered = RawEventLog::open(dir.path()).unwrap();
        assert_eq!(recovered.last_valid_seq(), acked);
        let payloads: Vec<Vec<u8>> = recovered
            .scan_from(IngestSeq::ZERO)
            .map(|record| record.unwrap().payload)
            .collect();
        assert_eq!(payloads, vec![b"acked".to_vec()]);
        assert_eq!(
            recovered.append_fsync(b"after-recovery", 1).unwrap().0,
            acked.0 + 1
        );
    }

    #[test]
    fn fsync_failure_rolls_back_to_the_exact_acked_prefix() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = RawEventLog::open(dir.path()).unwrap();
        let acked = log.append_fsync(b"acked", 1).unwrap();
        let segment_path = paths::active_segment_path(dir.path());
        let before = fs::read(&segment_path).unwrap();

        log.test_fail_next_sync = true;
        assert!(matches!(
            log.append_fsync(b"failed", 1),
            Err(StorageError::Io { .. })
        ));
        assert_eq!(fs::read(&segment_path).unwrap(), before);
        assert_eq!(log.last_valid_seq(), acked);
        assert!(!recovery_marker_path(dir.path()).exists());
        assert!(matches!(
            log.append_fsync(b"must-not-append", 1),
            Err(StorageError::RawLogPoisoned(_))
        ));
        assert!(matches!(
            log.append_batch_fsync(&[]),
            Err(StorageError::RawLogPoisoned(_))
        ));
        let writer_payloads: Vec<Vec<u8>> = log
            .scan_from(IngestSeq::ZERO)
            .map(|record| record.unwrap().payload)
            .collect();
        assert_eq!(writer_payloads, vec![b"acked".to_vec()]);
        drop(log);

        let reader = RawEventLog::open_reader(dir.path()).unwrap();
        let payloads: Vec<Vec<u8>> = reader
            .scan_from(IngestSeq::ZERO)
            .map(|record| record.unwrap().payload)
            .collect();
        assert_eq!(payloads, vec![b"acked".to_vec()]);
        drop(reader);

        let recovered = RawEventLog::open(dir.path()).unwrap();
        assert_eq!(recovered.last_valid_seq(), acked);
    }

    #[test]
    fn rollback_failure_persists_marker_and_reopen_repairs_exact_prefix() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = RawEventLog::open(dir.path()).unwrap();
        let acked = log.append_fsync(b"acked", 1).unwrap();
        let segment_path = paths::active_segment_path(dir.path());
        let before = fs::read(&segment_path).unwrap();

        log.test_fail_next_sync = true;
        log.test_fail_next_rollback = true;
        assert!(matches!(
            log.append_fsync(b"failed", 1),
            Err(StorageError::RawLogRollbackFailed { .. })
        ));
        assert!(recovery_marker_path(dir.path()).exists());
        let writer_payloads: Vec<Vec<u8>> = log
            .scan_from(IngestSeq::ZERO)
            .map(|record| record.unwrap().payload)
            .collect();
        assert_eq!(writer_payloads, vec![b"acked".to_vec()]);
        drop(log);

        let reader = RawEventLog::open_reader(dir.path()).unwrap();
        let reader_payloads: Vec<Vec<u8>> = reader
            .scan_from(IngestSeq::ZERO)
            .map(|record| record.unwrap().payload)
            .collect();
        assert_eq!(reader_payloads, vec![b"acked".to_vec()]);
        drop(reader);

        let repaired = RawEventLog::open(dir.path()).unwrap();
        assert_eq!(repaired.last_valid_seq(), acked);
        assert_eq!(fs::read(&segment_path).unwrap(), before);
        assert!(!recovery_marker_path(dir.path()).exists());
    }

    #[test]
    fn marker_write_failure_quarantines_the_writer_lock() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = RawEventLog::open(dir.path()).unwrap();
        log.append_fsync(b"acked", 1).unwrap();

        log.test_fail_next_sync = true;
        log.test_fail_next_rollback = true;
        log.test_fail_next_marker_write = true;
        assert!(matches!(
            log.append_fsync(b"failed", 1),
            Err(StorageError::RawLogRecoveryMarkerFailed { .. })
        ));
        drop(log);

        assert!(writer_lock_path(dir.path()).exists());
        assert!(matches!(
            RawEventLog::open(dir.path()),
            Err(StorageError::WriterAlreadyHeld(_))
        ));
        assert!(matches!(
            RawEventLog::open_reader(dir.path()),
            Err(StorageError::WriterAlreadyHeld(_))
        ));
    }

    #[test]
    fn marker_directory_sync_failure_quarantines_the_writer_lock() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = RawEventLog::open(dir.path()).unwrap();
        log.append_fsync(b"acked", 1).unwrap();

        log.test_fail_next_sync = true;
        log.test_fail_next_rollback = true;
        log.test_fail_next_marker_dir_sync = true;
        assert!(matches!(
            log.append_fsync(b"failed", 1),
            Err(StorageError::RawLogRecoveryMarkerFailed { .. })
        ));
        drop(log);

        assert!(writer_lock_path(dir.path()).exists());
        assert!(recovery_marker_path(dir.path()).exists());
        assert!(matches!(
            RawEventLog::open_reader(dir.path()),
            Err(StorageError::WriterAlreadyHeld(_))
        ));
    }

    #[test]
    fn reader_second_lock_check_closes_the_snapshot_race() {
        let dir = tempfile::tempdir().unwrap();
        let writer = RawEventLog::open(dir.path()).unwrap();
        drop(writer);

        let result = RawEventLogReader::open_with_snapshot_hook(dir.path(), || {
            acquire_writer_lock(dir.path()).unwrap();
        });
        assert!(matches!(result, Err(StorageError::WriterAlreadyHeld(_))));
        release_writer_lock(dir.path()).unwrap();
    }

    #[test]
    fn snapshot_lock_blocks_a_complete_writer_lock_aba() {
        let dir = tempfile::tempdir().unwrap();
        let writer = RawEventLog::open(dir.path()).unwrap();
        drop(writer);
        let writer_attempt_failed = std::cell::Cell::new(false);

        let reader = RawEventLogReader::open_with_snapshot_hook(dir.path(), || {
            let attempt = RawEventLog::open(dir.path());
            writer_attempt_failed.set(attempt.is_err());
            drop(attempt);
        });

        assert!(reader.is_ok(), "reader snapshot should remain coherent");
        assert!(writer_attempt_failed.get(), "writer ABA must be rejected");
    }
    #[test]
    fn invalid_partial_marker_fails_closed_for_reader_and_writer() {
        let dir = tempfile::tempdir().unwrap();
        let mut writer = RawEventLog::open(dir.path()).unwrap();
        writer.append_fsync(b"acked", 1).unwrap();
        drop(writer);
        fs::write(recovery_marker_path(dir.path()), b"partial").unwrap();

        assert!(matches!(
            RawEventLog::open_reader(dir.path()),
            Err(StorageError::InvalidRawLogRecoveryMarker { .. })
        ));
        assert!(matches!(
            RawEventLog::open(dir.path()),
            Err(StorageError::InvalidRawLogRecoveryMarker { .. })
        ));
        assert!(!writer_lock_path(dir.path()).exists());
    }

    #[test]
    fn encode_roundtrip_checksum() {
        let frame = encode_frame(IngestSeq(1), 7, b"xyz");
        assert_eq!(&frame[0..4], MAGIC);
        let mut f = tempfile::tempfile().unwrap();
        f.write_all(&frame).unwrap();
        let len = frame.len() as u64;
        match try_read_frame(&mut f, 0, len).unwrap() {
            FrameRead::Complete(rec, n) => {
                assert_eq!(n, len);
                assert_eq!(rec.payload, b"xyz");
                assert_eq!(rec.schema_version, 7);
                assert!(rec.checksum_ok);
            }
            _ => panic!("expected complete frame"),
        }
    }
}
