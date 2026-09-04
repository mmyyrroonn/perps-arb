//! Activation outbox is committed in the same TX as the stage-70 derived batch.

use storage::{
    ActivationOutboxInsert, CheckpointUpdate, CommitResult, DerivedBatchCommit, DerivedEventRow,
    DerivedStore, OutboxState,
};

fn hash_bytes(tag: u8) -> [u8; 32] {
    let mut h = [0u8; 32];
    h[0] = tag;
    h
}

#[test]
fn activation_outbox_same_tx_as_batch() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("derived.db");
    let store = DerivedStore::open(&path).unwrap();

    let request_id = hash_bytes(0x70).to_vec();
    let payload = b"cost-model-v1".to_vec();
    let payload_hash = *blake3::hash(&payload).as_bytes();

    let batch = DerivedBatchCommit {
        root_ingest_seq: 100,
        stage_code: 70,
        events: vec![DerivedEventRow {
            derived_subseq: 0,
            event_type: "ReportingBoundary".into(),
            stable_payload_hash: hash_bytes(1),
            derived_schema_version: 1,
            payload: b"report".to_vec(),
        }],
        ordered_batch_hash: hash_bytes(70),
        checkpoint: CheckpointUpdate {
            processor_id: "derived-sequencer".into(),
            last_committed_domain_order_root: 100,
            last_committed_stage: 70,
            last_committed_subseq: 0,
            root_raw_segment_hash: hash_bytes(0xAA),
            structural_config_hash: hash_bytes(0xBB),
            derived_schema_version: 1,
        },
        activation_outbox: Some(ActivationOutboxInsert {
            activation_request_id: request_id.clone(),
            cost_model_payload: payload.clone(),
            cost_model_payload_hash: payload_hash,
            created_utc_ns: 1_700_000_000_000_000_000,
        }),
    };

    assert_eq!(store.commit_batch(batch).unwrap(), CommitResult::Applied);

    // Both batch and outbox visible after the same commit.
    let m = store.get_batch_manifest(100, 70).unwrap().expect("batch");
    assert_eq!(m.event_count, 1);
    assert!(m.stage_complete);

    let ob = store.get_outbox(&request_id).unwrap().expect("outbox");
    assert_eq!(ob.state, OutboxState::Pending);
    assert_eq!(ob.cost_model_payload, payload);
    assert_eq!(ob.cost_model_payload_hash, payload_hash);
    assert_eq!(ob.created_utc_ns, 1_700_000_000_000_000_000);

    let cp = store
        .get_checkpoint("derived-sequencer")
        .unwrap()
        .expect("checkpoint");
    assert_eq!(cp.last_committed_stage, 70);
    assert_eq!(cp.last_committed_domain_order_root, 100);
}

#[test]
fn uncommitted_outbox_is_not_visible() {
    let dir = tempfile::tempdir().unwrap();
    let store = DerivedStore::open(&dir.path().join("derived.db")).unwrap();

    let request_id = hash_bytes(0x71).to_vec();
    let batch = DerivedBatchCommit {
        root_ingest_seq: 101,
        stage_code: 70,
        events: vec![],
        ordered_batch_hash: hash_bytes(71),
        checkpoint: CheckpointUpdate {
            processor_id: "derived-sequencer".into(),
            last_committed_domain_order_root: 101,
            last_committed_stage: 70,
            last_committed_subseq: 0,
            root_raw_segment_hash: hash_bytes(0xAA),
            structural_config_hash: hash_bytes(0xBB),
            derived_schema_version: 1,
        },
        activation_outbox: Some(ActivationOutboxInsert {
            activation_request_id: request_id.clone(),
            cost_model_payload: b"x".to_vec(),
            cost_model_payload_hash: hash_bytes(9),
            created_utc_ns: 1,
        }),
    };

    store.write_batch_uncommitted_drop(&batch).unwrap();
    assert!(store.get_batch_manifest(101, 70).unwrap().is_none());
    assert!(store.get_outbox(&request_id).unwrap().is_none());
}
