//! Integration tests for RawEventLog crash recovery and ordering.

use std::fs::OpenOptions;
use std::io::Write;
use std::path::Path;

use storage::paths;
use storage::{IngestSeq, RawEventLog};

/// Append garbage bytes after the last complete frame to simulate a torn write.
fn corrupt_active_segment(dir: &Path) {
    let seg = paths::active_segment_path(dir);
    let mut f = OpenOptions::new()
        .append(true)
        .open(&seg)
        .expect("open active segment for corruption");
    f.write_all(&[0xDE, 0xAD, 0xBE, 0xEF, 0x00, 0x01, 0x02])
        .expect("write garbage tail");
    f.sync_all().expect("sync garbage");
}

#[test]
fn truncated_tail_is_discarded_on_open() {
    let dir = tempfile::tempdir().unwrap();
    let mut log = RawEventLog::open(dir.path()).unwrap();
    let s1 = log.append_fsync(b"a", 1).unwrap();
    let s2 = log.append_fsync(b"b", 1).unwrap();
    // corrupt: append garbage bytes to active segment file
    drop(log);
    corrupt_active_segment(dir.path());
    let log2 = RawEventLog::open(dir.path()).unwrap();
    // both frames were complete before garbage; last valid remains s2
    assert_eq!(log2.last_valid_seq(), s2);
    assert_eq!(s1.0 + 1, s2.0);
    let recs: Vec<_> = log2.scan_from(IngestSeq(0)).map(|r| r.unwrap()).collect();
    assert_eq!(recs.len(), 2);
    assert!(recs.iter().all(|r| r.checksum_ok));
    assert_eq!(recs[0].payload, b"a");
    assert_eq!(recs[1].payload, b"b");
}

#[test]
fn append_is_ordered_and_monotonic() {
    let dir = tempfile::tempdir().unwrap();
    let mut log = RawEventLog::open(dir.path()).unwrap();
    let a = log.append_fsync(b"1", 1).unwrap();
    let b = log.append_fsync(b"2", 1).unwrap();
    assert!(b.0 > a.0);
}

#[test]
fn incomplete_frame_body_is_truncated() {
    let dir = tempfile::tempdir().unwrap();
    let mut log = RawEventLog::open(dir.path()).unwrap();
    let s1 = log.append_fsync(b"complete", 1).unwrap();
    drop(log);

    // Write a partial header/frame after the valid record (torn write mid-frame).
    let seg = paths::active_segment_path(dir.path());
    let mut f = OpenOptions::new().append(true).open(&seg).unwrap();
    // magic + partial fields only
    f.write_all(storage::raw_log::MAGIC).unwrap();
    f.write_all(&2u16.to_le_bytes()).unwrap();
    f.write_all(&(s1.0 + 1).to_le_bytes()).unwrap();
    // claim a large payload but write nothing
    f.write_all(&1024u32.to_le_bytes()).unwrap();
    f.sync_all().unwrap();
    drop(f);

    let log2 = RawEventLog::open(dir.path()).unwrap();
    assert_eq!(log2.last_valid_seq(), s1);
    let recs: Vec<_> = log2
        .scan_from(IngestSeq::ZERO)
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0].payload, b"complete");
    assert!(recs[0].checksum_ok);
    drop(log2); // release sole production writer lock before reopen

    // File must be truncated so next append continues cleanly
    let mut log3 = RawEventLog::open(dir.path()).unwrap();
    let s2 = log3.append_fsync(b"after-recovery", 1).unwrap();
    assert_eq!(s2.0, s1.0 + 1);
    let recs: Vec<_> = log3
        .scan_from(IngestSeq::ZERO)
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(recs.len(), 2);
    assert_eq!(recs[1].payload, b"after-recovery");
}
