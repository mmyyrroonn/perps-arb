//! Root-level atomic commit contract for the fixed 10..70 derived pipeline.

use storage::{
    ActivationOutboxInsert, CheckpointUpdate, CommitResult, DerivedBatchCommit, DerivedEventRow,
    DerivedStore, PipelineCommitOutcome,
};

const STAGES: [u16; 7] = [10, 20, 30, 40, 50, 60, 70];

fn db_path(dir: &tempfile::TempDir) -> std::path::PathBuf {
    dir.path().join("derived.db")
}

fn hash(tag: u8) -> [u8; 32] {
    [tag; 32]
}

fn event(stage: u16, schema: u32) -> DerivedEventRow {
    let payload = format!("root-event-{stage}").into_bytes();
    DerivedEventRow {
        derived_subseq: 0,
        event_type: format!("Stage{stage}"),
        stable_payload_hash: *blake3::hash(&payload).as_bytes(),
        derived_schema_version: schema,
        payload,
    }
}

fn pipeline(root: u64) -> Vec<DerivedBatchCommit> {
    STAGES
        .iter()
        .copied()
        .map(|stage| DerivedBatchCommit {
            root_ingest_seq: root,
            stage_code: stage,
            events: vec![event(stage, 4)],
            ordered_batch_hash: hash(stage as u8),
            checkpoint: CheckpointUpdate {
                processor_id: "derived-sequencer".into(),
                last_committed_domain_order_root: root,
                last_committed_stage: stage,
                last_committed_subseq: 0,
                root_raw_segment_hash: hash(0xA1),
                structural_config_hash: hash(0xB2),
                derived_schema_version: 4,
            },
            activation_outbox: (stage == 70).then(|| ActivationOutboxInsert {
                activation_request_id: format!("activate-{root}").into_bytes(),
                cost_model_payload: b"fixed-cost-model".to_vec(),
                cost_model_payload_hash: hash(0xC3),
                created_utc_ns: root as i64,
            }),
        })
        .collect()
}

fn committed(outcome: PipelineCommitOutcome) -> Vec<CommitResult> {
    match outcome {
        PipelineCommitOutcome::Committed(results) => results,
        PipelineCommitOutcome::DeterminismViolation { stage_code } => {
            panic!("unexpected determinism violation at stage {stage_code}")
        }
    }
}

#[test]
fn fresh_complete_pipeline_applies_all_seven_stages_and_only_final_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let store = DerivedStore::open(&db_path(&dir)).unwrap();
    let batches = pipeline(100);

    assert_eq!(
        committed(store.commit_pipeline(&batches).unwrap()),
        vec![CommitResult::Applied; 7]
    );
    assert_eq!(store.count_all_batches().unwrap(), 7);
    assert_eq!(store.count_all_events().unwrap(), 7);
    let checkpoint = store.get_checkpoint("derived-sequencer").unwrap().unwrap();
    assert_eq!(checkpoint.last_committed_domain_order_root, 100);
    assert_eq!(checkpoint.last_committed_stage, 70);
    assert!(store.get_outbox(b"activate-100").unwrap().is_some());
}

#[test]
fn identical_complete_pipeline_is_all_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    let store = DerivedStore::open(&db_path(&dir)).unwrap();
    let batches = pipeline(101);
    store.commit_pipeline(&batches).unwrap();

    assert_eq!(
        committed(store.commit_pipeline(&batches).unwrap()),
        vec![CommitResult::IdempotentNoOp; 7]
    );
    assert_eq!(store.count_all_batches().unwrap(), 7);
    assert_eq!(store.count_all_events().unwrap(), 7);
}

#[test]
fn later_stage_mismatch_rolls_back_all_missing_earlier_stages_and_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let store = DerivedStore::open(&db_path(&dir)).unwrap();
    store.commit_batch(pipeline(1).pop().unwrap()).unwrap();
    let old_checkpoint = store.get_checkpoint("derived-sequencer").unwrap().unwrap();

    let batches = pipeline(102);
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO derived_batches (root_ingest_seq, stage_code, event_count, first_subseq, last_subseq, ordered_batch_hash, stage_complete, derived_schema_version) VALUES (?1, 70, 1, 0, 0, ?2, 1, 4)",
                rusqlite::params![102_i64, hash(0xEE).as_slice()],
            )?;
            Ok(())
        })
        .unwrap();

    assert_eq!(
        store.commit_pipeline(&batches).unwrap(),
        PipelineCommitOutcome::DeterminismViolation { stage_code: 70 }
    );
    for stage in STAGES[..6].iter().copied() {
        assert_eq!(store.count_events(102, stage).unwrap(), 0);
        assert!(store.get_batch_manifest(102, stage).unwrap().is_none());
    }
    assert_eq!(
        store.get_checkpoint("derived-sequencer").unwrap().unwrap(),
        old_checkpoint
    );
    assert!(store.get_outbox(b"activate-102").unwrap().is_none());
}

#[test]
fn dropping_uncommitted_pipeline_keeps_all_root_rows_outbox_and_checkpoint_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let store = DerivedStore::open(&db_path(&dir)).unwrap();
    store.commit_batch(pipeline(2).pop().unwrap()).unwrap();
    let old_checkpoint = store.get_checkpoint("derived-sequencer").unwrap().unwrap();
    let batches = pipeline(103);

    store.write_pipeline_uncommitted_drop(&batches).unwrap();

    for stage in STAGES {
        assert_eq!(store.count_events(103, stage).unwrap(), 0);
        assert!(store.get_batch_manifest(103, stage).unwrap().is_none());
    }
    assert_eq!(
        store.get_checkpoint("derived-sequencer").unwrap().unwrap(),
        old_checkpoint
    );
    assert!(store.get_outbox(b"activate-103").unwrap().is_none());
}

#[test]
fn mixed_existing_and_missing_pipeline_is_rejected_without_writes() {
    let dir = tempfile::tempdir().unwrap();
    let store = DerivedStore::open(&db_path(&dir)).unwrap();
    let batches = pipeline(104);
    assert_eq!(
        store.commit_batch(batches[3].clone()).unwrap(),
        CommitResult::Applied
    );
    let old_checkpoint = store.get_checkpoint("derived-sequencer").unwrap().unwrap();

    assert!(matches!(
        store.commit_pipeline(&batches).unwrap(),
        PipelineCommitOutcome::DeterminismViolation { .. }
    ));
    for stage in STAGES {
        let expected = u64::from(stage == 40);
        assert_eq!(store.count_events(104, stage).unwrap(), expected);
        assert_eq!(
            store.get_batch_manifest(104, stage).unwrap().is_some(),
            stage == 40
        );
    }
    assert_eq!(
        store.get_checkpoint("derived-sequencer").unwrap().unwrap(),
        old_checkpoint
    );
    assert!(store.get_outbox(b"activate-104").unwrap().is_none());
}

#[test]
fn malformed_pipeline_shape_or_schema_is_fail_closed_without_writes() {
    let dir = tempfile::tempdir().unwrap();
    let store = DerivedStore::open(&db_path(&dir)).unwrap();

    let mut wrong_root = pipeline(105);
    wrong_root[4].root_ingest_seq = 999;
    assert!(matches!(
        store.commit_pipeline(&wrong_root).unwrap(),
        PipelineCommitOutcome::DeterminismViolation { .. }
    ));

    let mut wrong_order = pipeline(106);
    wrong_order.swap(1, 2);
    assert!(matches!(
        store.commit_pipeline(&wrong_order).unwrap(),
        PipelineCommitOutcome::DeterminismViolation { .. }
    ));

    let mut incomplete = pipeline(107);
    incomplete.remove(5);
    assert!(matches!(
        store.commit_pipeline(&incomplete).unwrap(),
        PipelineCommitOutcome::DeterminismViolation { .. }
    ));

    let mut mixed_schema = pipeline(108);
    mixed_schema[2].events[0].derived_schema_version = 5;
    assert!(matches!(
        store.commit_pipeline(&mixed_schema).unwrap(),
        PipelineCommitOutcome::DeterminismViolation { .. }
    ));

    assert_eq!(store.count_all_batches().unwrap(), 0);
    assert_eq!(store.count_all_events().unwrap(), 0);
    assert!(store.get_checkpoint("derived-sequencer").unwrap().is_none());
}

#[test]
fn gapped_derived_subseq_is_rejected_without_writes() {
    let dir = tempfile::tempdir().unwrap();
    let store = DerivedStore::open(&db_path(&dir)).unwrap();
    let mut batches = pipeline(109);
    let mut second = event(30, 4);
    second.derived_subseq = 2;
    batches[2].events.push(second);
    batches[2].checkpoint.last_committed_subseq = 2;

    assert!(matches!(
        store.commit_pipeline(&batches).unwrap(),
        PipelineCommitOutcome::DeterminismViolation { stage_code: 30 }
    ));
    assert_eq!(store.count_all_batches().unwrap(), 0);
    assert_eq!(store.count_all_events().unwrap(), 0);
    assert!(store.get_checkpoint("derived-sequencer").unwrap().is_none());
}

#[test]
fn mismatched_checkpoint_subseq_is_rejected_without_writes() {
    let dir = tempfile::tempdir().unwrap();
    let store = DerivedStore::open(&db_path(&dir)).unwrap();
    let mut batches = pipeline(110);
    batches[1].checkpoint.last_committed_subseq = 9;

    assert!(matches!(
        store.commit_pipeline(&batches).unwrap(),
        PipelineCommitOutcome::DeterminismViolation { stage_code: 20 }
    ));
    assert_eq!(store.count_all_batches().unwrap(), 0);
    assert_eq!(store.count_all_events().unwrap(), 0);
    assert!(store.get_checkpoint("derived-sequencer").unwrap().is_none());
}

#[test]
fn empty_stage_uses_zero_checkpoint_subseq() {
    let dir = tempfile::tempdir().unwrap();
    let store = DerivedStore::open(&db_path(&dir)).unwrap();
    let mut batches = pipeline(111);
    batches[4].events.clear();
    batches[4].checkpoint.last_committed_subseq = 0;

    assert_eq!(
        committed(store.commit_pipeline(&batches).unwrap()),
        vec![CommitResult::Applied; 7]
    );
    assert_eq!(store.count_events(111, 50).unwrap(), 0);
}

#[test]
fn exact_existing_outbox_is_idempotent_for_a_new_root_commit() {
    let dir = tempfile::tempdir().unwrap();
    let store = DerivedStore::open(&db_path(&dir)).unwrap();
    let batches = pipeline(112);
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO activation_outbox (activation_request_id, cost_model_payload, cost_model_payload_hash, state, created_utc_ns) VALUES (?1, ?2, ?3, 'Delivered', ?4)",
                rusqlite::params![
                    b"activate-112".as_slice(),
                    b"fixed-cost-model".as_slice(),
                    hash(0xC3).as_slice(),
                    112_i64,
                ],
            )?;
            Ok(())
        })
        .unwrap();

    assert_eq!(
        committed(store.commit_pipeline(&batches).unwrap()),
        vec![CommitResult::Applied; 7]
    );
    let row = store.get_outbox(b"activate-112").unwrap().unwrap();
    assert_eq!(row.cost_model_payload, b"fixed-cost-model");
    assert_eq!(row.state, storage::OutboxState::Delivered);
}

#[test]
fn conflicting_existing_outbox_rejects_entire_root_without_writes() {
    let dir = tempfile::tempdir().unwrap();
    let store = DerivedStore::open(&db_path(&dir)).unwrap();
    let batches = pipeline(113);
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO activation_outbox (activation_request_id, cost_model_payload, cost_model_payload_hash, state, created_utc_ns) VALUES (?1, ?2, ?3, 'Pending', ?4)",
                rusqlite::params![
                    b"activate-113".as_slice(),
                    b"different-cost-model".as_slice(),
                    hash(0xDD).as_slice(),
                    113_i64,
                ],
            )?;
            Ok(())
        })
        .unwrap();

    assert_eq!(
        store.commit_pipeline(&batches).unwrap(),
        PipelineCommitOutcome::DeterminismViolation { stage_code: 70 }
    );
    assert_eq!(store.count_all_batches().unwrap(), 0);
    assert_eq!(store.count_all_events().unwrap(), 0);
    assert!(store.get_checkpoint("derived-sequencer").unwrap().is_none());
    let row = store.get_outbox(b"activate-113").unwrap().unwrap();
    assert_eq!(row.cost_model_payload, b"different-cost-model");
}

#[test]
fn idempotent_stage70_with_missing_requested_outbox_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let store = DerivedStore::open(&db_path(&dir)).unwrap();
    let batches = pipeline(114);
    assert_eq!(
        committed(store.commit_pipeline(&batches).unwrap()),
        vec![CommitResult::Applied; 7]
    );
    let checkpoint = store.get_checkpoint("derived-sequencer").unwrap().unwrap();
    store
        .with_conn(|conn| {
            conn.execute(
                "DELETE FROM activation_outbox WHERE activation_request_id = ?1",
                [b"activate-114".as_slice()],
            )?;
            Ok(())
        })
        .unwrap();

    assert_eq!(
        store.commit_pipeline(&batches).unwrap(),
        PipelineCommitOutcome::DeterminismViolation { stage_code: 70 }
    );
    assert_eq!(store.count_all_batches().unwrap(), 7);
    assert_eq!(store.count_all_events().unwrap(), 7);
    assert_eq!(
        store.get_checkpoint("derived-sequencer").unwrap().unwrap(),
        checkpoint
    );
    assert!(store.get_outbox(b"activate-114").unwrap().is_none());
}
