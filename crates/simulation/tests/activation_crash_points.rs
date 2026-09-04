//! v6 activation crash matrix: recover to ONE request id and ONE activation ingest seq.
//!
//! Crash points:
//! 1. Before outbox TX commit
//! 2. After commit, before raw fsync
//! 3. After raw fsync, before idempotency mapping
//! 4. After mapping, before Delivered
//!
//! Also covers CostModel reducer idempotency by request_id.

use core_domain::{DataCohortId, Direction, DomainOrder, IngestSeq, StateId, TargetBucketUsd};
use market_data::{ActivationCrashPoint, DispatcherError, IngressCoordinator, OutboxDispatcher};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use simulation::{
    ActivationRequest, ApplyResult, CalibrationConfig, CalibrationCycle, CalibrationCycleId,
    CalibrationCycleState, CostComponents, CostModelReducer, SampleId, SimulationOutcome,
    SimulationSampleIntent,
};
use storage::{
    ActivationOutboxInsert, CheckpointUpdate, CommitResult, DerivedBatchCommit, DerivedEventRow,
    DerivedStore, OutboxState,
};

fn intent(i: u64) -> SimulationSampleIntent {
    let mut bytes = [0u8; 32];
    bytes[0..8].copy_from_slice(&i.to_le_bytes());
    SimulationSampleIntent {
        sample_id: SampleId::from_bytes(bytes),
        sample_order: DomainOrder::new(IngestSeq(i), 50, 0),
        state_id: StateId::from_bytes([i as u8; 32]),
        direction: Direction::SellABuyB,
        target_bucket_usd: TargetBucketUsd::U1k,
        common_canonical_qty: dec!(1),
    }
}

fn completed(cost: Decimal) -> SimulationOutcome {
    SimulationOutcome::Completed {
        cost_observation_bps: cost,
        components: CostComponents {
            zero_latency_execution_cost_bps: cost,
            latency_adverse_bps: Decimal::ZERO,
            failure_recovery_bps: Decimal::ZERO,
        },
    }
}

struct Fixture {
    data_dir: tempfile::TempDir,
    cohort: DataCohortId,
    cycle_id: CalibrationCycleId,
    request: ActivationRequest,
}

impl Fixture {
    fn new() -> Self {
        let data_dir = tempfile::tempdir().unwrap();
        let cohort = DataCohortId::from_bytes([0xAC; 32]);
        let cycle_id = CalibrationCycleId::compute(&cohort, 0);
        let mut cycle = CalibrationCycle::new(CalibrationConfig::for_tests(2));
        let a = intent(100);
        let b = intent(101);
        cycle.register_eligible(&a);
        cycle.register_eligible(&b);
        cycle.record_outcome(a.sample_id, completed(dec!(12)));
        cycle.record_outcome(b.sample_id, completed(dec!(18)));
        assert_eq!(cycle.state(), CalibrationCycleState::Ready);

        let request =
            ActivationRequest::from_ready_cycle(&cohort, &cycle_id, &cycle, [0x42u8; 32]).unwrap();

        Self {
            data_dir,
            cohort,
            cycle_id,
            request,
        }
    }

    fn derived_path(&self) -> std::path::PathBuf {
        self.data_dir.path().join("derived.db")
    }

    fn stage70_batch(&self) -> DerivedBatchCommit {
        let root = self
            .request
            .payload
            .calibration_cutoff_domain_order
            .root_ingest_seq;
        DerivedBatchCommit {
            root_ingest_seq: root,
            stage_code: 70,
            events: vec![DerivedEventRow {
                derived_subseq: 0,
                event_type: "ReportingBoundary".into(),
                stable_payload_hash: [0x70; 32],
                derived_schema_version: 1,
                payload: b"report".to_vec(),
            }],
            ordered_batch_hash: [0x71; 32],
            checkpoint: CheckpointUpdate {
                processor_id: "derived-sequencer".into(),
                last_committed_domain_order_root: root,
                last_committed_stage: 70,
                last_committed_subseq: 0,
                root_raw_segment_hash: [0xAA; 32],
                structural_config_hash: [0xBB; 32],
                derived_schema_version: 1,
            },
            activation_outbox: Some(ActivationOutboxInsert {
                activation_request_id: self.request.request_id_bytes(),
                cost_model_payload: self.request.payload_bytes.clone(),
                cost_model_payload_hash: self.request.payload_hash,
                created_utc_ns: 1_700_000_000_000_000_000,
            }),
        }
    }

    fn open_store(&self) -> DerivedStore {
        DerivedStore::open(&self.derived_path()).unwrap()
    }

    fn open_ingress(&self) -> IngressCoordinator {
        // Rebuilds idempotency from raw before any dispatcher use.
        IngressCoordinator::open(self.data_dir.path()).unwrap()
    }
}

/// After recovery: exactly one request id, one ingest seq; reducer accepts twice.
async fn assert_single_activation(fx: &Fixture, expected_seq: IngestSeq) {
    let store = fx.open_store();
    let ingress = fx.open_ingress();
    let dispatcher = OutboxDispatcher::new();

    let metas = dispatcher.drain_pending(&store, &ingress).await.unwrap();
    // Drain may no-op if already Delivered; still verify durable state.
    if !metas.is_empty() {
        assert_eq!(metas.len(), 1);
        assert_eq!(metas[0].ingest_seq, expected_seq);
    }

    let ob = store
        .get_outbox(&fx.request.request_id_bytes())
        .unwrap()
        .expect("outbox row");
    assert_eq!(ob.state, OutboxState::Delivered);
    assert_eq!(ob.activation_request_id, fx.request.request_id_bytes());

    let mapping = OutboxDispatcher::lookup_idempotency(&store, &fx.request.request_id_bytes())
        .unwrap()
        .expect("idempotency mapping");
    assert_eq!(mapping.activation_ingest_seq, expected_seq.0);
    assert_eq!(mapping.payload_hash, fx.request.payload_hash);

    // Raw log has exactly one activation frame for this request.
    assert_eq!(ingress.last_valid_seq(), expected_seq);

    // Re-drain is a no-op (still Delivered, same seq).
    let again = dispatcher.drain_pending(&store, &ingress).await.unwrap();
    assert!(again.is_empty());
    assert_eq!(ingress.last_valid_seq(), expected_seq);

    // CostModel reducer idempotent by request_id.
    let mut reducer = CostModelReducer::new();
    let r1 = reducer
        .apply(
            fx.request.request_id,
            expected_seq,
            fx.request.payload.clone(),
        )
        .unwrap();
    assert_eq!(
        r1,
        ApplyResult::Applied {
            activation_ingest_seq: expected_seq
        }
    );
    let r2 = reducer
        .apply(
            fx.request.request_id,
            expected_seq,
            fx.request.payload.clone(),
        )
        .unwrap();
    assert_eq!(
        r2,
        ApplyResult::Idempotent {
            activation_ingest_seq: expected_seq
        }
    );
    assert_eq!(
        reducer
            .active_for_cycle(&fx.cycle_id)
            .unwrap()
            .activation_ingest_seq,
        expected_seq
    );

    // Stable request id formula identity.
    let _ = fx.cohort;
    assert_eq!(fx.request.request_id.len(), 32);
}

#[tokio::test]
async fn crash_before_outbox_tx_commit_recovers_one_activation() {
    let fx = Fixture::new();
    let store = fx.open_store();
    let batch = fx.stage70_batch();

    // Crash point 1: TX dropped — nothing durable.
    store.write_batch_uncommitted_drop(&batch).unwrap();
    assert!(store
        .get_outbox(&fx.request.request_id_bytes())
        .unwrap()
        .is_none());
    assert!(store
        .get_batch_manifest(batch.root_ingest_seq, batch.stage_code)
        .unwrap()
        .is_none());

    // Recovery: commit stage-70 + outbox, open ingress (rebuild), dispatch.
    assert_eq!(store.commit_batch(batch).unwrap(), CommitResult::Applied);
    let ingress = fx.open_ingress();
    let dispatcher = OutboxDispatcher::new();
    let metas = dispatcher.drain_pending(&store, &ingress).await.unwrap();
    assert_eq!(metas.len(), 1);
    let seq = metas[0].ingest_seq;

    drop(ingress);
    assert_single_activation(&fx, seq).await;
}

#[tokio::test]
async fn crash_after_commit_before_fsync_recovers_one_activation() {
    let fx = Fixture::new();
    let store = fx.open_store();
    assert_eq!(
        store.commit_batch(fx.stage70_batch()).unwrap(),
        CommitResult::Applied
    );

    let ingress = fx.open_ingress();
    let dispatcher = OutboxDispatcher::new();
    let err = dispatcher
        .drain_pending_with_crash(&store, &ingress, ActivationCrashPoint::BeforeFsync)
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        DispatcherError::CrashInjected(ActivationCrashPoint::BeforeFsync)
    ));

    // Outbox still Pending; raw empty.
    let ob = store
        .get_outbox(&fx.request.request_id_bytes())
        .unwrap()
        .unwrap();
    assert_eq!(ob.state, OutboxState::Pending);
    assert_eq!(ingress.last_valid_seq(), IngestSeq(0));
    drop(ingress);

    // Recovery.
    let ingress = fx.open_ingress();
    let dispatcher = OutboxDispatcher::new();
    let metas = dispatcher.drain_pending(&store, &ingress).await.unwrap();
    assert_eq!(metas.len(), 1);
    let seq = metas[0].ingest_seq;
    drop(ingress);
    assert_single_activation(&fx, seq).await;
}

#[tokio::test]
async fn crash_after_fsync_before_mapping_recovers_one_activation() {
    let fx = Fixture::new();
    let store = fx.open_store();
    store.commit_batch(fx.stage70_batch()).unwrap();

    let ingress = fx.open_ingress();
    let dispatcher = OutboxDispatcher::new();
    let err = dispatcher
        .drain_pending_with_crash(
            &store,
            &ingress,
            ActivationCrashPoint::AfterFsyncBeforeMapping,
        )
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        DispatcherError::CrashInjected(ActivationCrashPoint::AfterFsyncBeforeMapping)
    ));

    // Raw has activation; mapping missing; outbox Pending.
    assert_eq!(ingress.last_valid_seq(), IngestSeq(1));
    assert!(
        OutboxDispatcher::lookup_idempotency(&store, &fx.request.request_id_bytes())
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store
            .get_outbox(&fx.request.request_id_bytes())
            .unwrap()
            .unwrap()
            .state,
        OutboxState::Pending
    );
    drop(ingress);

    // Recovery: open rebuilds mapping from raw, then dispatch reuses same seq.
    let ingress = fx.open_ingress();
    let mapping = OutboxDispatcher::lookup_idempotency(&store, &fx.request.request_id_bytes())
        .unwrap()
        .expect("rebuild must restore mapping from raw");
    assert_eq!(mapping.activation_ingest_seq, 1);

    let dispatcher = OutboxDispatcher::new();
    let metas = dispatcher.drain_pending(&store, &ingress).await.unwrap();
    assert_eq!(metas.len(), 1);
    assert_eq!(metas[0].ingest_seq, IngestSeq(1));
    // Must not append a second activation frame.
    assert_eq!(ingress.last_valid_seq(), IngestSeq(1));
    drop(ingress);
    assert_single_activation(&fx, IngestSeq(1)).await;
}

#[tokio::test]
async fn crash_after_mapping_before_delivered_recovers_one_activation() {
    let fx = Fixture::new();
    let store = fx.open_store();
    store.commit_batch(fx.stage70_batch()).unwrap();

    let ingress = fx.open_ingress();
    let dispatcher = OutboxDispatcher::new();
    let err = dispatcher
        .drain_pending_with_crash(
            &store,
            &ingress,
            ActivationCrashPoint::AfterMappingBeforeDelivered,
        )
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        DispatcherError::CrashInjected(ActivationCrashPoint::AfterMappingBeforeDelivered)
    ));

    let mapping = OutboxDispatcher::lookup_idempotency(&store, &fx.request.request_id_bytes())
        .unwrap()
        .expect("mapping durable");
    assert_eq!(mapping.activation_ingest_seq, 1);
    assert_eq!(
        store
            .get_outbox(&fx.request.request_id_bytes())
            .unwrap()
            .unwrap()
            .state,
        OutboxState::Pending
    );
    assert_eq!(ingress.last_valid_seq(), IngestSeq(1));
    drop(ingress);

    // Recovery: resend gets same seq, marks Delivered.
    let ingress = fx.open_ingress();
    let dispatcher = OutboxDispatcher::new();
    let metas = dispatcher.drain_pending(&store, &ingress).await.unwrap();
    assert_eq!(metas.len(), 1);
    assert_eq!(metas[0].ingest_seq, IngestSeq(1));
    assert_eq!(ingress.last_valid_seq(), IngestSeq(1));
    drop(ingress);
    assert_single_activation(&fx, IngestSeq(1)).await;
}

#[tokio::test]
async fn happy_path_stage70_outbox_to_reducer() {
    let fx = Fixture::new();
    let store = fx.open_store();
    assert_eq!(
        store.commit_batch(fx.stage70_batch()).unwrap(),
        CommitResult::Applied
    );
    let ingress = fx.open_ingress();
    let dispatcher = OutboxDispatcher::new();
    let metas = dispatcher.drain_pending(&store, &ingress).await.unwrap();
    assert_eq!(metas.len(), 1);
    let seq = metas[0].ingest_seq;
    drop(ingress);
    assert_single_activation(&fx, seq).await;
}

#[test]
fn activation_request_id_stable_across_rebuild() {
    let fx = Fixture::new();
    let mut cycle = CalibrationCycle::new(CalibrationConfig::for_tests(2));
    let a = intent(100);
    let b = intent(101);
    cycle.register_eligible(&a);
    cycle.register_eligible(&b);
    cycle.record_outcome(a.sample_id, completed(dec!(12)));
    cycle.record_outcome(b.sample_id, completed(dec!(18)));
    let again = ActivationRequest::from_ready_cycle(&fx.cohort, &fx.cycle_id, &cycle, [0x42u8; 32])
        .unwrap();
    assert_eq!(again.request_id, fx.request.request_id);
    assert_eq!(again.payload_hash, fx.request.payload_hash);
}
