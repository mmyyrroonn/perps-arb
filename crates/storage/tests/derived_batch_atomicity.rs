//! Atomic derived batch commit + determinism / idempotency rules (v6).

use storage::{CheckpointUpdate, CommitResult, DerivedBatchCommit, DerivedEventRow, DerivedStore};

fn db_path(dir: &tempfile::TempDir) -> std::path::PathBuf {
    dir.path().join("derived.db")
}

fn hash_bytes(tag: u8) -> [u8; 32] {
    let mut h = [0u8; 32];
    h[0] = tag;
    h[31] = tag.wrapping_add(1);
    h
}

fn checkpoint(root: u64, stage: u16, subseq: u32) -> CheckpointUpdate {
    CheckpointUpdate {
        processor_id: "derived-sequencer".into(),
        last_committed_domain_order_root: root,
        last_committed_stage: stage,
        last_committed_subseq: subseq,
        root_raw_segment_hash: hash_bytes(0xAA),
        structural_config_hash: hash_bytes(0xBB),
        derived_schema_version: 1,
    }
}

fn event(subseq: u32, etype: &str, payload: &[u8]) -> DerivedEventRow {
    DerivedEventRow {
        derived_subseq: subseq,
        event_type: etype.into(),
        stable_payload_hash: *blake3::hash(payload).as_bytes(),
        derived_schema_version: 1,
        payload: payload.to_vec(),
    }
}

fn batch(
    root: u64,
    stage: u16,
    events: Vec<DerivedEventRow>,
    ordered_batch_hash: [u8; 32],
) -> DerivedBatchCommit {
    let last_sub = events.last().map(|e| e.derived_subseq).unwrap_or(0);
    DerivedBatchCommit {
        root_ingest_seq: root,
        stage_code: stage,
        events,
        ordered_batch_hash,
        checkpoint: checkpoint(root, stage, last_sub),
        activation_outbox: None,
    }
}

#[test]
fn commit_before_crash_leaves_nothing() {
    // SQLite TX rollback simulation: write without commit via drop uncommitted.
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    let store = DerivedStore::open(&path).unwrap();

    let b = batch(
        1,
        10,
        vec![event(0, "VenueHealth", b"a"), event(1, "VenueHealth", b"b")],
        hash_bytes(1),
    );
    store.write_batch_uncommitted_drop(&b).unwrap();

    assert_eq!(store.count_events(1, 10).unwrap(), 0);
    assert!(store.get_batch_manifest(1, 10).unwrap().is_none());
    assert!(store.get_checkpoint("derived-sequencer").unwrap().is_none());
}

#[test]
fn same_batch_hash_is_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    let store = DerivedStore::open(&db_path(&dir)).unwrap();

    let b = batch(
        2,
        20,
        vec![event(0, "BookState", b"x"), event(1, "BookState", b"y")],
        hash_bytes(2),
    );

    assert_eq!(
        store.commit_batch(b.clone()).unwrap(),
        CommitResult::Applied
    );
    assert_eq!(
        store.commit_batch(b.clone()).unwrap(),
        CommitResult::IdempotentNoOp
    );
    assert_eq!(store.count_events(2, 20).unwrap(), 2);
    let m = store.get_batch_manifest(2, 20).unwrap().unwrap();
    assert_eq!(m.event_count, 2);
    assert_eq!(m.ordered_batch_hash, hash_bytes(2));
    assert!(m.stage_complete);
}

#[test]
fn fewer_events_on_replay_is_determinism_violation() {
    let dir = tempfile::tempdir().unwrap();
    let store = DerivedStore::open(&db_path(&dir)).unwrap();

    let full = batch(
        3,
        30,
        vec![
            event(0, "Norm", b"e0"),
            event(1, "Norm", b"e1"),
            event(2, "Norm", b"e2"),
        ],
        hash_bytes(3),
    );
    assert_eq!(store.commit_batch(full).unwrap(), CommitResult::Applied);

    // Replay with fewer events and different ordered hash → DeterminismViolation, no patch.
    let fewer = batch(
        3,
        30,
        vec![event(0, "Norm", b"e0"), event(1, "Norm", b"e1")],
        hash_bytes(0x33), // different hash
    );
    assert_eq!(
        store.commit_batch(fewer).unwrap(),
        CommitResult::DeterminismViolation
    );
    assert_eq!(store.count_events(3, 30).unwrap(), 3);
    let m = store.get_batch_manifest(3, 30).unwrap().unwrap();
    assert_eq!(m.event_count, 3);
    assert_eq!(m.ordered_batch_hash, hash_bytes(3));
}

#[test]
fn reordered_events_is_determinism_violation() {
    let dir = tempfile::tempdir().unwrap();
    let store = DerivedStore::open(&db_path(&dir)).unwrap();

    let ordered = batch(
        4,
        40,
        vec![event(0, "Opp", b"a"), event(1, "Opp", b"b")],
        hash_bytes(4),
    );
    assert_eq!(store.commit_batch(ordered).unwrap(), CommitResult::Applied);

    // Same events, different order → different ordered_batch_hash.
    let reordered = batch(
        4,
        40,
        vec![event(1, "Opp", b"b"), event(0, "Opp", b"a")],
        hash_bytes(0x44),
    );
    assert_eq!(
        store.commit_batch(reordered).unwrap(),
        CommitResult::DeterminismViolation
    );
    let m = store.get_batch_manifest(4, 40).unwrap().unwrap();
    assert_eq!(m.ordered_batch_hash, hash_bytes(4));
    assert_eq!(m.first_subseq, Some(0));
    assert_eq!(m.last_subseq, Some(1));
}

#[test]
fn zero_event_batch_persists_manifest() {
    let dir = tempfile::tempdir().unwrap();
    let store = DerivedStore::open(&db_path(&dir)).unwrap();

    let empty = batch(5, 50, vec![], hash_bytes(5));
    assert_eq!(
        store.commit_batch(empty.clone()).unwrap(),
        CommitResult::Applied
    );

    let m = store.get_batch_manifest(5, 50).unwrap().unwrap();
    assert_eq!(m.event_count, 0);
    assert!(m.stage_complete);
    assert_eq!(m.first_subseq, None);
    assert_eq!(m.last_subseq, None);
    assert_eq!(m.ordered_batch_hash, hash_bytes(5));
    assert_eq!(store.count_events(5, 50).unwrap(), 0);

    // Zero-event batch is idempotent on replay.
    assert_eq!(
        store.commit_batch(empty).unwrap(),
        CommitResult::IdempotentNoOp
    );
}

#[test]
fn more_events_on_replay_is_determinism_violation() {
    let dir = tempfile::tempdir().unwrap();
    let store = DerivedStore::open(&db_path(&dir)).unwrap();

    let one = batch(6, 60, vec![event(0, "Risk", b"r")], hash_bytes(6));
    assert_eq!(store.commit_batch(one).unwrap(), CommitResult::Applied);

    let more = batch(
        6,
        60,
        vec![event(0, "Risk", b"r"), event(1, "Risk", b"extra")],
        hash_bytes(0x66),
    );
    assert_eq!(
        store.commit_batch(more).unwrap(),
        CommitResult::DeterminismViolation
    );
    assert_eq!(store.count_events(6, 60).unwrap(), 1);
}
