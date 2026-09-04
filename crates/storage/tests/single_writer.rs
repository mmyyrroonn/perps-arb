//! V7: only one production RawEventLog writer per run directory.

use std::fs::OpenOptions;
use std::io::Write;
use storage::{IngestSeq, RawEventLog, StorageError};

#[test]
fn second_writer_is_rejected_while_first_held() {
    let dir = tempfile::tempdir().unwrap();
    let w1 = RawEventLog::open_writer(dir.path()).expect("first writer");
    let second = RawEventLog::open_writer(dir.path());
    let err = match second {
        Ok(_) => panic!("second writer should be rejected"),
        Err(e) => e,
    };
    assert!(
        matches!(err, StorageError::WriterAlreadyHeld(_)),
        "got {err:?}"
    );
    drop(w1);
    // After drop, a new writer may open.
    let w2 = RawEventLog::open_writer(dir.path()).expect("writer after release");
    drop(w2);
}

#[test]
fn reader_rejects_an_active_or_stale_writer_lock() {
    let dir = tempfile::tempdir().unwrap();
    let writer = RawEventLog::open_writer(dir.path()).unwrap();

    let error = match RawEventLog::open_reader(dir.path()) {
        Ok(_) => panic!("reader must reject a durable writer lock"),
        Err(error) => error,
    };
    assert!(
        matches!(error, StorageError::WriterAlreadyHeld(_)),
        "got {error:?}"
    );

    drop(writer);
}

#[test]
fn reader_is_a_fixed_snapshot_and_does_not_block_a_later_writer() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut w = RawEventLog::open_writer(dir.path()).unwrap();
        w.append_fsync(b"hello", 2).unwrap();
    }
    let reader = RawEventLog::open_reader(dir.path()).unwrap();
    assert_eq!(reader.last_valid_seq().0, 1);
    let recs: Vec<_> = reader
        .scan_from(storage::IngestSeq(1))
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0].payload, b"hello");

    // A reader opened first does not block a later writer, and keeps its old view.
    let mut w = RawEventLog::open_writer(dir.path()).unwrap();
    w.append_fsync(b"world", 2).unwrap();
    let old_recs: Vec<_> = reader
        .scan_from(IngestSeq(1))
        .map(|record| record.unwrap().payload)
        .collect();
    assert_eq!(old_recs, vec![b"hello".to_vec()]);
    drop(w);

    let reader2 = RawEventLog::open_reader(dir.path()).unwrap();
    assert_eq!(reader2.last_valid_seq().0, 2);
}

#[test]
fn reader_snapshot_stops_at_valid_offset_before_long_corrupt_tail() {
    let dir = tempfile::tempdir().unwrap();
    let mut writer = RawEventLog::open_writer(dir.path()).unwrap();
    writer.append_fsync(b"old", 1).unwrap();
    let segment_path = storage::paths::active_segment_path(dir.path());
    drop(writer);

    let mut segment = OpenOptions::new().append(true).open(&segment_path).unwrap();
    segment.write_all(&vec![0xA5; 4096]).unwrap();
    segment.sync_all().unwrap();
    drop(segment);

    let old_reader = RawEventLog::open_reader(dir.path()).unwrap();
    assert_eq!(old_reader.last_valid_seq(), IngestSeq(1));

    let mut recovered = RawEventLog::open_writer(dir.path()).unwrap();
    recovered.append_fsync(b"later", 1).unwrap();
    drop(recovered);

    let old_payloads: Vec<_> = old_reader
        .scan_from(IngestSeq::ZERO)
        .map(|record| record.unwrap().payload)
        .collect();
    assert_eq!(old_payloads, vec![b"old".to_vec()]);

    let new_reader = RawEventLog::open_reader(dir.path()).unwrap();
    let new_payloads: Vec<_> = new_reader
        .scan_from(IngestSeq::ZERO)
        .map(|record| record.unwrap().payload)
        .collect();
    assert_eq!(new_payloads, vec![b"old".to_vec(), b"later".to_vec()]);
}
