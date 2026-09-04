//! FeedTrust transitions via semantic ingress decisions; audit channel fail-closed.

use core_domain::IngestSeq;
use market_data::{
    decode_generic, decode_semantic_decision, encode_semantic_decision, evidence_hash,
    AuditAccumulatorConfig, AuditChannelMessage, AuditEnqueueError, AuditHealth, AuditProducer,
    AuditWindowAccumulator, ClockQuality, FeedTrust, FeedTrustController, IngressCoordinator,
    SemanticTrustDecision, SemanticTrustDecisionKind, SEMANTIC_TRUST_STREAM,
};
use storage::{paths, ClockSampleRow, ObservationRow, ShadowMatchRow, TransportAuditStore};
use venue_api::{ConnectionRole, SocketReceiveStamp, TransportEventKind, TransportObservation};

fn decision(
    kind: SemanticTrustDecisionKind,
    generation: u64,
    clock: Option<ClockQuality>,
) -> SemanticTrustDecision {
    SemanticTrustDecision {
        kind,
        venue: "hyperliquid_xyz".into(),
        instrument: "xyz:NVDA".into(),
        role: ConnectionRole::Primary,
        generation,
        peer_generation: None,
        clock_quality: clock,
        evidence_hash: evidence_hash(kind.as_str().as_bytes()),
    }
}

/// Drive a feed to strict-usable via the required semantic path.
async fn bring_to_healthy(ctrl: &mut FeedTrustController, ingress: &IngressCoordinator) {
    ctrl.set_discovery_ok(true);
    ctrl.apply_semantic(
        ingress,
        decision(SemanticTrustDecisionKind::ConnectionRestored, 1, None),
    )
    .await
    .unwrap();
    ctrl.apply_semantic(
        ingress,
        decision(SemanticTrustDecisionKind::SubscriptionAccepted, 1, None),
    )
    .await
    .unwrap();
    ctrl.apply_semantic(
        ingress,
        decision(SemanticTrustDecisionKind::FirstSnapshotAccepted, 1, None),
    )
    .await
    .unwrap();
    ctrl.apply_semantic(
        ingress,
        decision(SemanticTrustDecisionKind::FeedBecameFresh, 1, None),
    )
    .await
    .unwrap();
    ctrl.apply_semantic(
        ingress,
        decision(SemanticTrustDecisionKind::AuditBackpressureCleared, 1, None),
    )
    .await
    .unwrap();
    ctrl.apply_semantic(
        ingress,
        decision(
            SemanticTrustDecisionKind::ClockQualityChanged,
            1,
            Some(ClockQuality::Valid),
        ),
    )
    .await
    .unwrap();
    // shadow_healthy starts true; continuity starts true after snapshot
}

#[test]
fn strict_usable_requires_all_flags() {
    let mut t = FeedTrust::initial();
    assert!(!t.strict_usable());

    t.discovery_ok = true;
    t.websocket_connected = true;
    t.subscription_ack = true;
    t.first_snapshot = true;
    t.continuity_healthy = true;
    t.fresh = true;
    t.shadow_healthy = true;
    t.audit_health = AuditHealth::Healthy;
    t.clock_quality = ClockQuality::Valid;
    assert!(t.strict_usable());

    t.audit_health = AuditHealth::Degraded;
    assert!(!t.strict_usable());
    t.audit_health = AuditHealth::Healthy;
    t.clock_quality = ClockQuality::Invalid;
    assert!(!t.strict_usable());
    t.clock_quality = ClockQuality::UnknownUncertainty;
    assert!(t.strict_usable()); // UnknownUncertainty is allowed
}

#[tokio::test]
async fn connection_ack_snapshot_healthy_via_semantic_ingress() {
    let dir = tempfile::tempdir().unwrap();
    let ingress = IngressCoordinator::open(dir.path()).unwrap();
    let mut ctrl = FeedTrustController::new();
    assert!(!ctrl.trust().strict_usable());

    bring_to_healthy(&mut ctrl, &ingress).await;

    let t = ctrl.trust();
    assert!(t.discovery_ok);
    assert!(t.websocket_connected);
    assert!(t.subscription_ack);
    assert!(t.first_snapshot);
    assert!(t.continuity_healthy);
    assert!(t.fresh);
    assert!(t.shadow_healthy);
    assert_eq!(t.audit_health, AuditHealth::Healthy);
    assert_eq!(t.clock_quality, ClockQuality::Valid);
    assert!(t.strict_usable());

    // Six semantic decisions durable in raw log.
    assert_eq!(ingress.last_valid_seq(), IngestSeq(6));
}

#[tokio::test]
async fn gap_then_rebuild_healthy() {
    let dir = tempfile::tempdir().unwrap();
    let ingress = IngressCoordinator::open(dir.path()).unwrap();
    let mut ctrl = FeedTrustController::new();
    bring_to_healthy(&mut ctrl, &ingress).await;
    assert!(ctrl.trust().strict_usable());

    ctrl.apply_semantic(
        &ingress,
        decision(SemanticTrustDecisionKind::ContinuityBroken, 1, None),
    )
    .await
    .unwrap();
    assert!(!ctrl.trust().continuity_healthy);
    assert!(!ctrl.trust().fresh);
    assert!(!ctrl.trust().strict_usable());

    ctrl.apply_semantic(
        &ingress,
        decision(SemanticTrustDecisionKind::RebuildStarted, 2, None),
    )
    .await
    .unwrap();
    assert!(!ctrl.trust().first_snapshot);
    assert!(!ctrl.trust().strict_usable());

    ctrl.apply_semantic(
        &ingress,
        decision(SemanticTrustDecisionKind::RebuildCompleted, 2, None),
    )
    .await
    .unwrap();
    assert!(ctrl.trust().continuity_healthy);
    assert!(ctrl.trust().first_snapshot);

    ctrl.apply_semantic(
        &ingress,
        decision(SemanticTrustDecisionKind::FeedBecameFresh, 2, None),
    )
    .await
    .unwrap();
    assert!(ctrl.trust().strict_usable());
}

#[tokio::test]
async fn audit_degraded_then_healthy() {
    let dir = tempfile::tempdir().unwrap();
    let ingress = IngressCoordinator::open(dir.path()).unwrap();
    let mut ctrl = FeedTrustController::new();
    bring_to_healthy(&mut ctrl, &ingress).await;
    assert!(ctrl.trust().strict_usable());

    ctrl.apply_semantic(
        &ingress,
        decision(SemanticTrustDecisionKind::AuditBackpressureStarted, 1, None),
    )
    .await
    .unwrap();
    assert_eq!(ctrl.trust().audit_health, AuditHealth::Degraded);
    assert!(!ctrl.trust().strict_usable());

    ctrl.apply_semantic(
        &ingress,
        decision(SemanticTrustDecisionKind::AuditBackpressureCleared, 1, None),
    )
    .await
    .unwrap();
    assert_eq!(ctrl.trust().audit_health, AuditHealth::Healthy);
    assert!(ctrl.trust().strict_usable());
}

#[tokio::test]
async fn shadow_conflict_then_healthy() {
    let dir = tempfile::tempdir().unwrap();
    let ingress = IngressCoordinator::open(dir.path()).unwrap();
    let mut ctrl = FeedTrustController::new();
    bring_to_healthy(&mut ctrl, &ingress).await;
    assert!(ctrl.trust().strict_usable());

    ctrl.apply_semantic(
        &ingress,
        decision(SemanticTrustDecisionKind::ShadowConflict, 1, None),
    )
    .await
    .unwrap();
    assert!(!ctrl.trust().shadow_healthy);
    assert!(!ctrl.trust().strict_usable());

    ctrl.apply_semantic(
        &ingress,
        decision(SemanticTrustDecisionKind::ShadowMatched, 1, None),
    )
    .await
    .unwrap();
    assert!(ctrl.trust().shadow_healthy);
    assert!(ctrl.trust().strict_usable());
}

#[tokio::test]
async fn semantic_decision_is_durable_before_apply() {
    let dir = tempfile::tempdir().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let ingress = IngressCoordinator::open(dir.path())
        .unwrap()
        .with_subscriber(move |meta, payload| {
            let _ = tx.send((meta.ingest_seq, payload.to_vec()));
        });
    let mut ctrl = FeedTrustController::new();
    ctrl.set_discovery_ok(true);

    // Before apply, trust is not connected.
    assert!(!ctrl.trust().websocket_connected);

    let meta = ctrl
        .apply_semantic(
            &ingress,
            decision(SemanticTrustDecisionKind::ConnectionRestored, 3, None),
        )
        .await
        .unwrap();

    // Subscriber saw the event (post-fsync) and trust is now connected.
    let (pub_seq, pub_payload) = rx.try_recv().expect("published after fsync");
    assert_eq!(pub_seq, meta.ingest_seq);
    assert_eq!(pub_seq, IngestSeq(1));
    let decoded = decode_semantic_decision(&pub_payload).unwrap();
    assert_eq!(decoded.kind, SemanticTrustDecisionKind::ConnectionRestored);
    assert!(ctrl.trust().websocket_connected);
    drop(ingress);

    // Envelope carries stream + generation + evidence.
    let raw = storage::RawEventLog::open_reader(dir.path()).unwrap();
    let rec = raw.scan_from(IngestSeq(1)).next().unwrap().unwrap();
    let env = decode_generic(&rec.payload).unwrap();
    assert_eq!(env.source.stream, SEMANTIC_TRUST_STREAM);
    assert_eq!(env.source.generation, Some(3));
    assert_eq!(env.wire_payload, pub_payload);
}

#[test]
fn semantic_encode_decode_roundtrip() {
    let d = decision(
        SemanticTrustDecisionKind::ClockQualityChanged,
        9,
        Some(ClockQuality::Invalid),
    );
    let bytes = encode_semantic_decision(&d);
    let back = decode_semantic_decision(&bytes).unwrap();
    assert_eq!(back, d);
}

#[test]
fn audit_queue_full_updates_health_without_enqueue() {
    let (producer, consumer) = AuditProducer::bounded(1);
    assert_eq!(producer.health(), AuditHealth::Healthy);

    let row = ObservationRow {
        venue_code: "v".into(),
        instrument: None,
        connection_id: "c".into(),
        role: "Primary".into(),
        generation: 1,
        kind: "Connected".into(),
        source_event_time_ns: None,
        cursor_text: None,
        receive_wall_utc_ns: None,
        receive_monotonic_ns: None,
        parse_done_monotonic_ns: None,
        raw_len: None,
        raw_blake3: None,
        detail_code: None,
        semantic_ingest_seq: None,
        enqueue_mono_ns: Some(1),
        dequeue_mono_ns: None,
        recorded_wall_utc_ns: 1,
        recorded_mono_ns: 1,
    };

    // Fill capacity.
    producer
        .try_enqueue(AuditChannelMessage::Observation(row.clone()))
        .unwrap();

    // Second enqueue must fail closed: health Degraded, nothing enqueued as QueueBlocked.
    let err = producer
        .try_enqueue(AuditChannelMessage::Observation(ObservationRow {
            connection_id: "c2".into(),
            recorded_mono_ns: 2,
            ..row
        }))
        .unwrap_err();
    assert_eq!(err, AuditEnqueueError::QueueBlocked);
    assert_eq!(producer.health(), AuditHealth::Degraded);

    // Only one message in the queue (the first observation), not a QueueBlocked report.
    let first = consumer.try_recv().unwrap();
    match first {
        AuditChannelMessage::Observation(o) => assert_eq!(o.connection_id, "c"),
        other => panic!("expected observation, got {other:?}"),
    }
    // Queue empty now — no QueueBlocked was stuffed into the full queue.
    assert!(consumer.try_recv().is_err());
}

#[test]
fn audit_queue_blocked_persisted_after_capacity_returns() {
    let dir = tempfile::tempdir().unwrap();
    let store = TransportAuditStore::open(&paths::transport_audit_db(dir.path())).unwrap();
    let (producer, consumer) = AuditProducer::bounded(1);

    let base = ObservationRow {
        venue_code: "hyperliquid_xyz".into(),
        instrument: Some("xyz:NVDA".into()),
        connection_id: "conn-1".into(),
        role: "Primary".into(),
        generation: 1,
        kind: "DataFrameReceived".into(),
        source_event_time_ns: None,
        cursor_text: None,
        receive_wall_utc_ns: Some(10),
        receive_monotonic_ns: Some(100),
        parse_done_monotonic_ns: Some(110),
        raw_len: Some(8),
        raw_blake3: None,
        detail_code: None,
        semantic_ingest_seq: Some(5),
        enqueue_mono_ns: Some(90),
        dequeue_mono_ns: None,
        recorded_wall_utc_ns: 20,
        recorded_mono_ns: 120,
    };

    producer
        .try_enqueue(AuditChannelMessage::Observation(base.clone()))
        .unwrap();
    // Block: health Degraded, deferred QueueBlocked pending.
    let _ = producer
        .try_enqueue(AuditChannelMessage::Observation(ObservationRow {
            connection_id: "overflow".into(),
            recorded_mono_ns: 130,
            ..base.clone()
        }))
        .unwrap_err();
    assert_eq!(producer.health(), AuditHealth::Degraded);

    // Writer drains channel (capacity returns) and persists deferred QueueBlocked
    // directly to SQLite — never by stuffing into the same full queue.
    // Real drain-time clocks (non-zero) are required; no zero-default path.
    const DRAIN_WALL: i128 = 1_700_000_000_000_000_000;
    const DRAIN_MONO: u128 = 9_001;
    let outcome = consumer
        .drain_into_store_with_recovery(&store, DRAIN_WALL, DRAIN_MONO)
        .unwrap();
    assert!(
        outcome.persisted >= 2,
        "expected observation + QueueBlocked, got {}",
        outcome.persisted
    );
    let listed = store.list_observations().unwrap();
    let kinds: Vec<_> = listed.iter().map(|o| o.row.kind.as_str()).collect();
    assert!(
        kinds.contains(&"QueueBlocked"),
        "QueueBlocked must persist after capacity returns: {kinds:?}"
    );
    assert!(kinds.contains(&"DataFrameReceived"));
    let qb = listed
        .iter()
        .find(|o| o.row.kind == "QueueBlocked")
        .expect("QueueBlocked row");
    assert_eq!(qb.row.recorded_wall_utc_ns, DRAIN_WALL);
    assert_eq!(qb.row.recorded_mono_ns, DRAIN_MONO);
    assert_eq!(qb.row.dequeue_mono_ns, Some(DRAIN_MONO));
    assert_ne!(qb.row.recorded_wall_utc_ns, 0);
    assert_ne!(qb.row.recorded_mono_ns, 0);
    let token = outcome
        .recovery
        .expect("empty connected drain yields exact recovery token");
    assert_eq!(producer.health(), AuditHealth::Degraded);
    assert!(consumer.claim_recovery(token));
    assert_eq!(producer.health(), AuditHealth::Healthy);
}

#[test]
fn audit_recovery_is_revision_safe_and_fail_closed() {
    let dir = tempfile::tempdir().unwrap();
    let store = TransportAuditStore::open(&paths::transport_audit_db(dir.path())).unwrap();
    let (producer, consumer) = AuditProducer::bounded(1);
    let row = ObservationRow {
        venue_code: "grvt".into(),
        instrument: Some("NVDA_USDT_Perp".into()),
        connection_id: "conn-1".into(),
        role: "Primary".into(),
        generation: 1,
        kind: "DataFrameReceived".into(),
        source_event_time_ns: None,
        cursor_text: None,
        receive_wall_utc_ns: None,
        receive_monotonic_ns: None,
        parse_done_monotonic_ns: None,
        raw_len: None,
        raw_blake3: None,
        detail_code: None,
        semantic_ingest_seq: None,
        enqueue_mono_ns: Some(1),
        dequeue_mono_ns: None,
        recorded_wall_utc_ns: 1,
        recorded_mono_ns: 1,
    };

    producer
        .try_enqueue(AuditChannelMessage::Observation(row.clone()))
        .unwrap();
    assert_eq!(
        producer.try_enqueue(AuditChannelMessage::Observation(row.clone())),
        Err(AuditEnqueueError::QueueBlocked)
    );
    let stale = consumer
        .drain_into_store_with_recovery(&store, 10, 10)
        .unwrap()
        .recovery
        .expect("first degraded revision token");

    producer
        .try_enqueue(AuditChannelMessage::Observation(row.clone()))
        .unwrap();
    assert_eq!(
        producer.try_enqueue(AuditChannelMessage::Observation(row.clone())),
        Err(AuditEnqueueError::QueueBlocked)
    );
    assert!(
        !consumer.claim_recovery(stale),
        "a newer queue-full revision must reject a stale clear"
    );
    assert_eq!(producer.health(), AuditHealth::Degraded);

    let current = consumer
        .drain_into_store_with_recovery(&store, 20, 20)
        .unwrap()
        .recovery
        .expect("new revision token after later durable drain");
    assert!(consumer.claim_recovery(current));
    assert_eq!(producer.health(), AuditHealth::Healthy);
}

#[test]
fn audit_recovery_requires_durable_evidence_and_connected_empty_channel() {
    let dir = tempfile::tempdir().unwrap();
    let store = TransportAuditStore::open(&paths::transport_audit_db(dir.path())).unwrap();
    let (producer, consumer) = AuditProducer::bounded(1);
    let row = ObservationRow {
        venue_code: "lighter_standard".into(),
        instrument: Some("1".into()),
        connection_id: "conn-1".into(),
        role: "Primary".into(),
        generation: 1,
        kind: "Connected".into(),
        source_event_time_ns: None,
        cursor_text: None,
        receive_wall_utc_ns: None,
        receive_monotonic_ns: None,
        parse_done_monotonic_ns: None,
        raw_len: None,
        raw_blake3: None,
        detail_code: None,
        semantic_ingest_seq: None,
        enqueue_mono_ns: Some(1),
        dequeue_mono_ns: None,
        recorded_wall_utc_ns: 1,
        recorded_mono_ns: 1,
    };
    producer
        .try_enqueue(AuditChannelMessage::Observation(row.clone()))
        .unwrap();
    assert_eq!(
        producer.try_enqueue(AuditChannelMessage::Observation(ObservationRow {
            role: "not-a-role".into(),
            ..row
        })),
        Err(AuditEnqueueError::QueueBlocked)
    );

    assert!(consumer
        .drain_into_store_with_recovery(&store, 10, 10)
        .is_err());
    assert_eq!(producer.health(), AuditHealth::Degraded);
    assert!(
        consumer
            .drain_into_store_with_recovery(&store, 20, 20)
            .is_err(),
        "failed QueueBlocked insert must remain pending for a retry"
    );

    let (producer2, consumer2) = AuditProducer::bounded(1);
    let valid = ObservationRow {
        role: "Primary".into(),
        ..base_observation_for_recovery()
    };
    producer2
        .try_enqueue(AuditChannelMessage::Observation(valid.clone()))
        .unwrap();
    assert_eq!(
        producer2.try_enqueue(AuditChannelMessage::Observation(valid)),
        Err(AuditEnqueueError::QueueBlocked)
    );
    drop(producer2);
    let disconnected = consumer2
        .drain_into_store_with_recovery(&store, 30, 30)
        .unwrap();
    assert!(
        disconnected.recovery.is_none(),
        "Disconnected is not Empty and cannot authorize recovery"
    );
}

fn base_observation_for_recovery() -> ObservationRow {
    ObservationRow {
        venue_code: "hyperliquid_xyz".into(),
        instrument: Some("xyz:NVDA".into()),
        connection_id: "conn".into(),
        role: "Primary".into(),
        generation: 1,
        kind: "Connected".into(),
        source_event_time_ns: None,
        cursor_text: None,
        receive_wall_utc_ns: None,
        receive_monotonic_ns: None,
        parse_done_monotonic_ns: None,
        raw_len: None,
        raw_blake3: None,
        detail_code: None,
        semantic_ingest_seq: None,
        enqueue_mono_ns: Some(1),
        dequeue_mono_ns: None,
        recorded_wall_utc_ns: 1,
        recorded_mono_ns: 1,
    }
}

#[test]
fn invalid_audit_health_cannot_be_recovered() {
    let dir = tempfile::tempdir().unwrap();
    let store = TransportAuditStore::open(&paths::transport_audit_db(dir.path())).unwrap();
    let (producer, consumer) = AuditProducer::bounded(1);
    let watch = producer.health_watch();
    watch.invalidate();
    let outcome = consumer
        .drain_into_store_with_recovery(&store, 10, 10)
        .unwrap();
    assert!(outcome.recovery.is_none());
    assert_eq!(producer.health(), AuditHealth::Invalid);
}

#[test]
fn shadow_match_and_clock_sample_through_audit_channel() {
    let dir = tempfile::tempdir().unwrap();
    let store = TransportAuditStore::open(&paths::transport_audit_db(dir.path())).unwrap();
    let (producer, consumer) = AuditProducer::bounded(8);

    let shadow = ShadowMatchRow {
        venue_code: "hyperliquid_xyz".into(),
        instrument: "xyz:NVDA".into(),
        primary_generation: 1,
        shadow_generation: 1,
        match_kind: "Matched".into(),
        primary_hash: Some([1u8; 32]),
        shadow_hash: Some([1u8; 32]),
        primary_cursor: Some("p1".into()),
        shadow_cursor: Some("s1".into()),
        window_start_mono_ns: Some(100),
        window_end_mono_ns: Some(200),
        semantic_ingest_seq: Some(3),
        recorded_wall_utc_ns: 50,
        recorded_mono_ns: 150,
    };
    let clock = ClockSampleRow {
        sample_kind: "exchange_offset".into(),
        quality: "Valid".into(),
        offset_ns: Some(12),
        source_age_ns: Some(5),
        detail: None,
        semantic_ingest_seq: None,
        recorded_wall_utc_ns: 51,
        recorded_mono_ns: 151,
    };

    producer.try_enqueue_shadow_match(shadow.clone()).unwrap();
    producer.try_enqueue_clock_sample(clock.clone()).unwrap();

    const DRAIN_WALL: i128 = 99;
    const DRAIN_MONO: u128 = 199;
    let n = consumer
        .drain_into_store(&store, DRAIN_WALL, DRAIN_MONO)
        .unwrap();
    assert_eq!(n, 2);

    let shadows = store.list_shadow_matches().unwrap();
    assert_eq!(shadows.len(), 1);
    assert_eq!(shadows[0].row, shadow);
    assert_ne!(shadows[0].row.recorded_mono_ns, 0);

    let clocks = store.list_clock_samples().unwrap();
    assert_eq!(clocks.len(), 1);
    assert_eq!(clocks[0].row, clock);
    assert_ne!(clocks[0].row.recorded_wall_utc_ns, 0);
}

#[test]
fn observation_to_row_preserves_fields() {
    let obs = TransportObservation {
        venue_code: "grvt".into(),
        instrument: Some("NVDA_USDT_Perp".into()),
        connection_id: "c".into(),
        role: ConnectionRole::Shadow,
        generation: 4,
        kind: TransportEventKind::SequenceGap,
        source_event_time_ns: Some(99),
        cursor: None,
        receive: Some(SocketReceiveStamp::capture(1, 2)),
        parse_done_monotonic_ns: Some(3),
        raw_len: Some(16),
        raw_blake3: Some([9u8; 32]),
        detail_code: Some("gap".into()),
    };
    let row = market_data::observation_to_row(&obs, 50, 60, Some(7), Some(40), Some(55));
    assert_eq!(row.venue_code, "grvt");
    assert_eq!(row.role, "Shadow");
    assert_eq!(row.kind, "SequenceGap");
    assert_eq!(row.semantic_ingest_seq, Some(7));
    assert_eq!(row.receive_monotonic_ns, Some(2));
    assert_eq!(row.raw_blake3, Some([9u8; 32]));
}

#[allow(clippy::too_many_arguments)]
fn audit_observation(
    venue: &str,
    instrument: Option<&str>,
    role: ConnectionRole,
    generation: u64,
    kind: TransportEventKind,
    source_event_time_ns: Option<i128>,
    receive_wall_utc_ns: Option<i128>,
    receive_mono_ns: Option<u128>,
    parse_done_mono_ns: Option<u128>,
) -> TransportObservation {
    TransportObservation {
        venue_code: venue.into(),
        instrument: instrument.map(str::to_string),
        connection_id: format!("{venue}-{role:?}-{generation}"),
        role,
        generation,
        kind,
        source_event_time_ns,
        cursor: None,
        receive: receive_wall_utc_ns
            .zip(receive_mono_ns)
            .map(|(wall, mono)| SocketReceiveStamp::capture(wall, mono)),
        parse_done_monotonic_ns: parse_done_mono_ns,
        raw_len: Some(32),
        raw_blake3: Some([7; 32]),
        detail_code: None,
    }
}

fn generated_rollups(messages: Vec<AuditChannelMessage>) -> Vec<storage::RollupRow> {
    messages
        .into_iter()
        .filter_map(|message| match message {
            AuditChannelMessage::Rollup(row) => Some(row),
            _ => None,
        })
        .collect()
}

#[test]
fn audit_window_exact_key_isolation_and_latency_percentiles() {
    let mut accumulator = AuditWindowAccumulator::new(AuditAccumulatorConfig {
        max_exchange_offset_ns: 1_000_000_000,
    });
    let first = audit_observation(
        "lighter_standard",
        Some("NVDA"),
        ConnectionRole::Primary,
        4,
        TransportEventKind::DataFrameReceived,
        Some(1_700_000_000_000_000_000),
        Some(1_700_000_000_000_000_100),
        Some(100),
        Some(110),
    );
    let second = audit_observation(
        "lighter_standard",
        Some("NVDA"),
        ConnectionRole::Primary,
        4,
        TransportEventKind::DataFrameReceived,
        Some(1_700_000_000_000_000_100),
        Some(1_700_000_000_000_000_200),
        Some(140),
        Some(160),
    );
    let shadow = audit_observation(
        "lighter_standard",
        Some("NVDA"),
        ConnectionRole::Shadow,
        9,
        TransportEventKind::DataFrameReceived,
        Some(1_700_000_000_000_000_200),
        Some(1_700_000_000_000_000_300),
        Some(200),
        Some(230),
    );
    assert!(generated_rollups(accumulator.observe(&first, 1, 100_000_000)).is_empty());
    assert!(generated_rollups(accumulator.observe(&second, 2, 200_000_000)).is_empty());
    assert!(generated_rollups(accumulator.observe(&shadow, 3, 300_000_000)).is_empty());

    let next_window = audit_observation(
        "lighter_standard",
        Some("NVDA"),
        ConnectionRole::Primary,
        4,
        TransportEventKind::DataFrameReceived,
        Some(1_700_000_000_000_000_300),
        Some(1_700_000_000_000_000_400),
        Some(1_100_000_000),
        Some(1_100_000_040),
    );
    let rows = generated_rollups(accumulator.observe(&next_window, 4, 1_100_000_000));
    assert_eq!(rows.len(), 1, "only the primary key crossed its window");
    let row = &rows[0];
    assert_eq!(row.venue_code, "lighter_standard");
    assert_eq!(row.instrument.as_deref(), Some("NVDA"));
    assert_eq!(row.role.as_deref(), Some("Primary"));
    assert_eq!(row.observation_count, 2);
    assert_eq!(row.data_frame_count, 2);
    assert_eq!(row.p50_socket_to_parse_ns, Some(10));
    assert_eq!(row.p99_socket_to_parse_ns, Some(20));
    assert_eq!(row.p50_inter_arrival_ns, Some(40));
    assert_eq!(row.p99_inter_arrival_ns, Some(40));
    assert_ne!(row.rollup_hash, [0; 32]);

    let partial = generated_rollups(accumulator.flush(5, 1_200_000_000));
    assert_eq!(partial.len(), 2, "primary and shadow partial windows flush");
    assert!(partial
        .iter()
        .any(|row| row.role.as_deref() == Some("Shadow")));
}

#[test]
fn audit_window_counts_gaps_blocks_and_stable_partial_hash() {
    fn run() -> storage::RollupRow {
        let mut accumulator = AuditWindowAccumulator::default();
        for (index, kind) in [
            TransportEventKind::Connected,
            TransportEventKind::DataFrameReceived,
            TransportEventKind::SequenceGap,
            TransportEventKind::QueueBlocked,
        ]
        .into_iter()
        .enumerate()
        {
            let obs = audit_observation(
                "grvt",
                Some("MU"),
                ConnectionRole::Shadow,
                3,
                kind,
                None,
                Some(10_000 + index as i128),
                Some(10 + index as u128),
                Some(20 + index as u128),
            );
            let _ = accumulator.observe(&obs, 20_000 + index as i128, 800_000_000 + index as u128);
        }
        generated_rollups(accumulator.flush(30_000, 900_000_000))
            .pop()
            .expect("partial rollup")
    }
    let first = run();
    let again = run();
    assert_eq!(first.observation_count, 4);
    assert_eq!(first.data_frame_count, 1);
    assert_eq!(first.gap_count, 1);
    assert_eq!(first.queue_blocked_count, 1);
    assert_eq!(first.rollup_hash, again.rollup_hash);
    assert_ne!(first.rollup_hash, [0; 32]);
}

#[test]
fn audit_window_emits_valid_unknown_and_invalid_clock_evidence_without_zero_fabrication() {
    let mut accumulator = AuditWindowAccumulator::new(AuditAccumulatorConfig {
        max_exchange_offset_ns: 1_000,
    });
    let valid = audit_observation(
        "hyperliquid_xyz",
        Some("NVDA"),
        ConnectionRole::Primary,
        1,
        TransportEventKind::DataFrameReceived,
        Some(10_000),
        Some(10_100),
        Some(100),
        Some(110),
    );
    let unknown = audit_observation(
        "hyperliquid_xyz",
        Some("TSLA"),
        ConnectionRole::Primary,
        1,
        TransportEventKind::DataFrameReceived,
        None,
        Some(10_200),
        Some(120),
        Some(130),
    );
    let invalid_order = audit_observation(
        "grvt",
        Some("NVDA"),
        ConnectionRole::Shadow,
        2,
        TransportEventKind::DataFrameReceived,
        Some(10_000),
        Some(20_000),
        Some(500),
        Some(400),
    );

    let sample = |messages: Vec<AuditChannelMessage>| {
        messages
            .into_iter()
            .find_map(|message| match message {
                AuditChannelMessage::ClockSample(row) => Some(row),
                _ => None,
            })
            .expect("clock sample")
    };
    let valid = sample(accumulator.observe(&valid, 10_100, 200));
    assert_eq!(valid.quality, "Valid");
    assert_eq!(valid.offset_ns, Some(100));
    assert_eq!(valid.source_age_ns, Some(100));
    let unknown = sample(accumulator.observe(&unknown, 10_200, 220));
    assert_eq!(unknown.quality, "UnknownUncertainty");
    assert_eq!(unknown.offset_ns, None);
    assert_eq!(unknown.source_age_ns, None);
    let invalid = sample(accumulator.observe(&invalid_order, 20_000, 240));
    assert_eq!(invalid.quality, "Invalid");
    assert!(invalid
        .detail
        .as_deref()
        .unwrap_or_default()
        .contains("mono_order"));
}

#[test]
fn audit_window_generated_rows_use_bounded_producer_and_queue_full_degrades_health() {
    let dir = tempfile::tempdir().unwrap();
    let store = TransportAuditStore::open(&paths::transport_audit_db(dir.path())).unwrap();
    let (producer, consumer) = AuditProducer::bounded(1);
    let mut accumulator = AuditWindowAccumulator::default();
    let obs = audit_observation(
        "grvt",
        Some("CRCL"),
        ConnectionRole::Primary,
        7,
        TransportEventKind::DataFrameReceived,
        Some(1_000),
        Some(1_100),
        Some(10),
        Some(20),
    );
    let messages = accumulator.observe(&obs, 1_100, 10);
    assert_eq!(messages.len(), 1, "first frame emits one clock row");
    producer.try_enqueue(messages[0].clone()).unwrap();
    let rollup = accumulator.flush(1_200, 20).pop().expect("rollup");
    assert_eq!(
        producer.try_enqueue(rollup),
        Err(AuditEnqueueError::QueueBlocked)
    );
    assert_eq!(producer.health(), AuditHealth::Degraded);
    assert_eq!(
        store.count_clock_samples().unwrap(),
        0,
        "producer never writes directly"
    );
    assert_eq!(
        store.count_rollups().unwrap(),
        0,
        "producer never writes directly"
    );
    consumer.drain_into_store(&store, 2_000, 30).unwrap();
    assert_eq!(store.count_clock_samples().unwrap(), 1);
    assert_eq!(
        store.count_rollups().unwrap(),
        0,
        "blocked generated row was not fabricated"
    );
}

#[test]
fn audit_window_generation_change_flushes_partial_and_resets_inter_arrival() {
    let mut accumulator = AuditWindowAccumulator::default();
    let first = audit_observation(
        "grvt",
        Some("NVDA"),
        ConnectionRole::Primary,
        1,
        TransportEventKind::DataFrameReceived,
        Some(1_000),
        Some(1_100),
        Some(100),
        Some(110),
    );
    let next_generation = audit_observation(
        "grvt",
        Some("NVDA"),
        ConnectionRole::Primary,
        2,
        TransportEventKind::DataFrameReceived,
        Some(2_000),
        Some(2_100),
        Some(1_000_000),
        Some(1_000_020),
    );
    let _ = accumulator.observe(&first, 1_100, 100_000_000);
    let rows = generated_rollups(accumulator.observe(&next_generation, 2_100, 400_000_000));
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].window_start_mono_ns, 0);
    assert_eq!(
        rows[0].window_end_mono_ns, 100_000_000,
        "generation reset flushes a partial window, not a fabricated full second"
    );
    let current = generated_rollups(accumulator.flush(2_200, 500_000_000));
    assert_eq!(current.len(), 1);
    assert_eq!(current[0].p50_inter_arrival_ns, None);
}

#[test]
fn audit_window_stale_generation_is_ignored_without_flushing_or_mutating_prior() {
    let mut accumulator = AuditWindowAccumulator::default();
    let current = audit_observation(
        "grvt",
        Some("NVDA"),
        ConnectionRole::Primary,
        2,
        TransportEventKind::DataFrameReceived,
        Some(1_000),
        Some(1_100),
        Some(100),
        Some(110),
    );
    let mut stale = current.clone();
    stale.generation = 1;
    stale.source_event_time_ns = Some(1_100);
    stale.receive = Some(SocketReceiveStamp::capture(1_200, 200));
    stale.parse_done_monotonic_ns = Some(210);
    let mut current_again = current.clone();
    current_again.source_event_time_ns = Some(1_200);
    current_again.receive = Some(SocketReceiveStamp::capture(1_300, 300));
    current_again.parse_done_monotonic_ns = Some(310);

    assert_eq!(accumulator.observe(&current, 1_100, 100).len(), 1);
    assert!(
        accumulator.observe(&stale, 1_200, 200).is_empty(),
        "N-1 must produce no clock sample or rollup after N is current"
    );
    let current_messages = accumulator.observe(&current_again, 1_300, 300);
    assert_eq!(
        current_messages.len(),
        1,
        "returning to N must not flush a stale N-1 window"
    );
    let row = generated_rollups(accumulator.flush(1_400, 400))
        .pop()
        .expect("current generation rollup");
    assert_eq!(row.observation_count, 2);
    assert_eq!(row.data_frame_count, 2);
    assert_eq!(row.p50_inter_arrival_ns, Some(200));
}

#[test]
fn audit_window_pending_queue_block_generation_rejects_later_stale_rows() {
    let mut accumulator = AuditWindowAccumulator::default();
    let current = audit_observation(
        "grvt",
        Some("NVDA"),
        ConnectionRole::Primary,
        5,
        TransportEventKind::DataFrameReceived,
        None,
        None,
        None,
        None,
    );
    let mut stale = current.clone();
    stale.generation = 4;

    assert!(accumulator.record_queue_blocked(&current, 100));
    assert!(
        accumulator.record_queue_blocked(&stale, 200),
        "stale evidence is ignored without exhausting bounded side state"
    );
    assert!(
        accumulator.observe(&stale, 1_200, 300).is_empty(),
        "pending generation N must reject a later N-1 observation"
    );

    let rows = generated_rollups(accumulator.flush(1_300, 400));
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].observation_count, 1);
    assert_eq!(rows[0].queue_blocked_count, 1);
    assert_eq!(rows[0].data_frame_count, 0);
}

#[test]
fn audit_window_queue_block_side_channel_defers_cross_boundary_evidence() {
    let mut accumulator = AuditWindowAccumulator::default();
    let obs = audit_observation(
        "grvt",
        Some("NVDA"),
        ConnectionRole::Primary,
        3,
        TransportEventKind::DataFrameReceived,
        Some(1_000),
        Some(1_100),
        Some(100),
        Some(110),
    );
    let _ = accumulator.observe(&obs, 1_100, 900_000_000);
    assert!(accumulator.record_queue_blocked(&obs, 1_100_000_000));

    let rows = generated_rollups(accumulator.flush(2_000, 1_200_000_000));
    assert_eq!(
        rows.len(),
        2,
        "both normal and deferred blocked windows flush"
    );
    let blocked = rows
        .iter()
        .find(|row| row.queue_blocked_count == 1)
        .expect("deferred blocked window");
    assert_eq!(blocked.window_start_mono_ns, 1_000_000_000);
    assert_eq!(blocked.observation_count, 1);
    assert_eq!(blocked.instrument.as_deref(), Some("NVDA"));
}

#[test]
fn audit_window_queue_block_side_channel_is_bounded() {
    let mut accumulator = AuditWindowAccumulator::default();
    let obs = audit_observation(
        "grvt",
        Some("NVDA"),
        ConnectionRole::Primary,
        3,
        TransportEventKind::DataFrameReceived,
        None,
        None,
        None,
        None,
    );
    for window in 0..256u128 {
        assert!(accumulator.record_queue_blocked(&obs, window * 1_000_000_000));
    }
    assert!(
        !accumulator.record_queue_blocked(&obs, 256 * 1_000_000_000),
        "a new feed-window beyond the bounded side state must fail closed"
    );
}

#[test]
fn audit_window_latency_overflow_is_invalid_evidence_not_u64_max_sample() {
    let mut accumulator = AuditWindowAccumulator::default();
    let receive = 5u128;
    let obs = audit_observation(
        "lighter_standard",
        Some("SNDK"),
        ConnectionRole::Shadow,
        9,
        TransportEventKind::DataFrameReceived,
        Some(1_000),
        Some(1_100),
        Some(receive),
        Some(receive + u128::from(u64::MAX) + 1),
    );
    let messages = accumulator.observe(&obs, 1_100, 100);
    let clock = messages
        .into_iter()
        .find_map(|message| match message {
            AuditChannelMessage::ClockSample(row) => Some(row),
            _ => None,
        })
        .expect("clock evidence");
    assert_eq!(clock.quality, "Invalid");
    assert!(clock
        .detail
        .as_deref()
        .unwrap_or_default()
        .contains("latency_overflow"));
    let row = generated_rollups(accumulator.flush(1_200, 200))
        .pop()
        .unwrap();
    assert_eq!(row.p50_socket_to_parse_ns, None);
    assert_eq!(row.p99_socket_to_parse_ns, None);
}
