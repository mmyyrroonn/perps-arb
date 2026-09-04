use super::*;

#[allow(clippy::too_many_arguments)]
fn test_pipeline(
    producer: &Arc<AuditProducer>,
    accumulator: &Arc<Mutex<AuditWindowAccumulator>>,
    clock: &Arc<Mutex<ClockQualitySupervisor>>,
    trust_tx: &SemanticTrustSender,
    trust_state: &Arc<Mutex<TrustEmitState>>,
    freshness: &Arc<Mutex<FreshnessSupervisor>>,
    dispatch: &FreshnessDispatchTasks,
    fatal: &Arc<PublicFatalState>,
    start: Instant,
) -> TrustPipeline {
    TrustPipeline {
        producer: Arc::clone(producer),
        accumulator: Arc::clone(accumulator),
        clock_quality: Arc::clone(clock),
        trust_tx: trust_tx.clone(),
        trust_state: Arc::clone(trust_state),
        freshness: Arc::clone(freshness),
        dispatch_tasks: dispatch.clone(),
        fatal: Arc::clone(fatal),
        start,
    }
}

fn feed(venue: &str, ticker: &str, role: ConnectionRole) -> FeedKey {
    FeedKey::new(venue, ticker, role)
}

#[test]
fn clock_quality_supervisor_worst_state_never_last_wins() {
    let mut supervisor = ClockQualitySupervisor::required_core();
    let invalid = supervisor
        .observe_quality(
            &feed("lighter_standard", "NVDA", ConnectionRole::Primary),
            3,
            market_data::ClockQuality::Invalid,
            b"invalid",
        )
        .expect("Unknown to Invalid edge");
    assert_eq!(
        invalid.clock_quality,
        Some(market_data::ClockQuality::Invalid)
    );
    assert_eq!(
        supervisor.committed_quality(),
        market_data::ClockQuality::UnknownUncertainty
    );
    assert!(supervisor.acknowledge_durable(&invalid).is_none());
    assert_eq!(
        supervisor.committed_quality(),
        market_data::ClockQuality::Invalid
    );

    assert!(supervisor
        .observe_quality(
            &feed("grvt", "TSLA", ConnectionRole::Shadow),
            8,
            market_data::ClockQuality::Valid,
            b"valid-other-feed",
        )
        .is_none());
    assert_eq!(
        supervisor.desired_quality(),
        market_data::ClockQuality::Invalid
    );
    assert_eq!(
        supervisor.committed_quality(),
        market_data::ClockQuality::Invalid
    );
}

#[test]
fn clock_quality_supervisor_requires_all_36_valid_and_generation_reset_is_unknown() {
    let mut supervisor = ClockQualitySupervisor::required_core();
    let mut transition = None;
    let mut count = 0;
    for venue in CORE_VENUE_CODES {
        for ticker in M0_TICKERS {
            for role in [ConnectionRole::Primary, ConnectionRole::Shadow] {
                count += 1;
                let edge = supervisor.observe_quality(
                    &feed(venue, ticker, role),
                    1,
                    market_data::ClockQuality::Valid,
                    format!("valid-{venue}-{ticker}-{role:?}").as_bytes(),
                );
                if count < 36 {
                    assert!(edge.is_none(), "{count}/36 must remain Unknown");
                } else {
                    transition = edge;
                }
            }
        }
    }
    let valid = transition.expect("36/36 creates global Valid edge");
    assert_eq!(valid.clock_quality, Some(market_data::ClockQuality::Valid));
    assert_eq!(
        supervisor.committed_quality(),
        market_data::ClockQuality::UnknownUncertainty
    );
    assert!(supervisor.acknowledge_durable(&valid).is_none());
    assert_eq!(
        supervisor.committed_quality(),
        market_data::ClockQuality::Valid
    );

    let disconnected = TransportObservation {
        venue_code: "grvt".into(),
        instrument: None,
        connection_id: "grvt-primary-1".into(),
        role: ConnectionRole::Primary,
        generation: 1,
        kind: TransportEventKind::Disconnected,
        source_event_time_ns: None,
        cursor: None,
        receive: None,
        parse_done_monotonic_ns: None,
        raw_len: None,
        raw_blake3: None,
        detail_code: None,
    };
    let unknown = supervisor
        .observe_lifecycle(&disconnected)
        .expect("disconnect resets exact venue-role feeds to Unknown");
    assert_eq!(
        unknown.clock_quality,
        Some(market_data::ClockQuality::UnknownUncertainty)
    );
}

fn exact_frame(offset_ns: i128) -> TransportObservation {
    let source = 1_700_000_000_000_000_000i128;
    TransportObservation {
        venue_code: "grvt".into(),
        instrument: Some("NVDA".into()),
        connection_id: "grvt-primary-5".into(),
        role: ConnectionRole::Primary,
        generation: 5,
        kind: TransportEventKind::DataFrameReceived,
        source_event_time_ns: Some(source),
        cursor: Some(SequenceCursor::Single { current: 8 }),
        receive: Some(venue_api::SocketReceiveStamp::capture(
            source + offset_ns,
            100,
        )),
        parse_done_monotonic_ns: Some(130),
        raw_len: Some(64),
        raw_blake3: Some([4; 32]),
        detail_code: Some("parsed_canonical_book".into()),
    }
}

#[tokio::test]
async fn full_audit_queue_cannot_create_a_freshness_edge() {
    let (producer, _consumer) = AuditProducer::bounded(1);
    let producer = Arc::new(producer);
    let accumulator = Arc::new(Mutex::new(AuditWindowAccumulator::default()));
    let clock = Arc::new(Mutex::new(ClockQualitySupervisor::required_core()));
    let freshness = Arc::new(Mutex::new(FreshnessSupervisor::new(
        FreshnessConfig::default(),
    )));
    let trust_state = Arc::new(Mutex::new(TrustEmitState::default()));
    let dispatch = FreshnessDispatchTasks::default();
    let fatal = Arc::new(PublicFatalState::default());
    let (trust_tx, _trust_rx) = mpsc::unbounded_channel();
    let start = Instant::now();

    let mut connected = exact_frame(0);
    connected.instrument = None;
    connected.kind = TransportEventKind::Connected;
    connected.detail_code = None;
    record_normalized_transport_observation(
        &test_pipeline(
            &producer,
            &accumulator,
            &clock,
            &trust_tx,
            &trust_state,
            &freshness,
            &dispatch,
            &fatal,
            start,
        ),
        connected,
    );
    assert!(!fatal.is_failed());

    record_normalized_transport_observation(
        &test_pipeline(
            &producer,
            &accumulator,
            &clock,
            &trust_tx,
            &trust_state,
            &freshness,
            &dispatch,
            &fatal,
            start,
        ),
        exact_frame(0),
    );

    assert!(
        !fatal.is_failed(),
        "queue pressure is a fail-closed degradation, not a runtime fatal"
    );
    assert!(
        freshness.lock().unwrap().pending_diagnostic().is_none(),
        "a non-enqueued canonical book must not create a freshness transition"
    );
}

#[tokio::test]
async fn normalized_audit_pipeline_persists_real_clock_and_partial_rollup() {
    let dir = tempfile::tempdir().unwrap();
    let store = TransportAuditStore::open(&paths::transport_audit_db(dir.path())).unwrap();
    let (producer, consumer) = AuditProducer::bounded(32);
    let producer = Arc::new(producer);
    let accumulator = Arc::new(Mutex::new(market_data::AuditWindowAccumulator::new(
        market_data::AuditAccumulatorConfig {
            max_exchange_offset_ns: 1_000_000_000,
        },
    )));
    let clock = Arc::new(Mutex::new(ClockQualitySupervisor::required_core()));
    let freshness = Arc::new(Mutex::new(FreshnessSupervisor::new(
        FreshnessConfig::default(),
    )));
    let trust_state = Arc::new(Mutex::new(TrustEmitState::default()));
    let dispatch = FreshnessDispatchTasks::default();
    let fatal = Arc::new(PublicFatalState::default());
    let ingress = Arc::new(IngressCoordinator::open(&dir.path().join("raw")).unwrap());
    let (trust_tx, trust_rx) = mpsc::unbounded_channel();
    let semantic = spawn_semantic_trust_ingress(ingress, trust_rx, Arc::clone(&fatal));

    record_normalized_transport_observation(
        &test_pipeline(
            &producer,
            &accumulator,
            &clock,
            &trust_tx,
            &trust_state,
            &freshness,
            &dispatch,
            &fatal,
            Instant::now(),
        ),
        exact_frame(100),
    );
    flush_audit_accumulator(
        &producer,
        &accumulator,
        &trust_state,
        &trust_tx,
        &fatal,
        2_000,
        500,
    )
    .expect("partial flush enqueue");
    let persisted = consumer.drain_into_store(&store, 2_100, 600).unwrap();
    assert_eq!(persisted, 3, "observation + clock sample + partial rollup");
    assert_eq!(store.count_clock_samples().unwrap(), 1);
    assert_eq!(store.count_rollups().unwrap(), 1);
    assert_ne!(store.list_rollups().unwrap()[0].row.rollup_hash, [0; 32]);
    drop(trust_tx);
    semantic.abort();
}

#[tokio::test]
async fn invalid_clock_transition_is_durable_before_committed_quality_changes() {
    let dir = tempfile::tempdir().unwrap();
    let ingress = Arc::new(IngressCoordinator::open(&dir.path().join("raw")).unwrap());
    let (producer, _consumer) = AuditProducer::bounded(32);
    let producer = Arc::new(producer);
    let accumulator = Arc::new(Mutex::new(market_data::AuditWindowAccumulator::new(
        market_data::AuditAccumulatorConfig {
            max_exchange_offset_ns: 1_000,
        },
    )));
    let clock = Arc::new(Mutex::new(ClockQualitySupervisor::required_core()));
    let freshness = Arc::new(Mutex::new(FreshnessSupervisor::new(
        FreshnessConfig::default(),
    )));
    let trust_state = Arc::new(Mutex::new(TrustEmitState::default()));
    let dispatch = FreshnessDispatchTasks::default();
    let fatal = Arc::new(PublicFatalState::default());
    let (trust_tx, trust_rx) = mpsc::unbounded_channel();
    let semantic = spawn_semantic_trust_ingress(Arc::clone(&ingress), trust_rx, Arc::clone(&fatal));

    record_normalized_transport_observation(
        &test_pipeline(
            &producer,
            &accumulator,
            &clock,
            &trust_tx,
            &trust_state,
            &freshness,
            &dispatch,
            &fatal,
            Instant::now(),
        ),
        exact_frame(5_000),
    );
    assert_eq!(
        clock.lock().unwrap().committed_quality(),
        market_data::ClockQuality::UnknownUncertainty,
        "dispatch must not pre-commit before ingress ack"
    );
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        clock.lock().unwrap().committed_quality(),
        market_data::ClockQuality::Invalid
    );
    assert!(ingress.last_valid_seq().0 >= 1);
    assert!(!fatal.is_failed());
    drop(trust_tx);
    semantic.abort();
}

#[tokio::test]
async fn higher_generation_raw_preparse_frame_cannot_reset_clock_or_emit_durable_edge() {
    let (producer, _consumer) = AuditProducer::bounded(16);
    let producer = Arc::new(producer);
    let accumulator = Arc::new(Mutex::new(AuditWindowAccumulator::default()));
    let mut seeded_clock = ClockQualitySupervisor::required_core();
    let mut valid_edge = None;
    for venue in CORE_VENUE_CODES {
        for ticker in M0_TICKERS {
            for role in [ConnectionRole::Primary, ConnectionRole::Shadow] {
                if let Some(edge) = seeded_clock.observe_quality(
                    &feed(venue, ticker, role),
                    5,
                    market_data::ClockQuality::Valid,
                    b"seed-valid",
                ) {
                    valid_edge = Some(edge);
                }
            }
        }
    }
    seeded_clock.acknowledge_durable(&valid_edge.expect("global valid edge"));
    assert_eq!(
        seeded_clock.committed_quality(),
        market_data::ClockQuality::Valid
    );
    let clock = Arc::new(Mutex::new(seeded_clock));
    let freshness = Arc::new(Mutex::new(FreshnessSupervisor::new(
        FreshnessConfig::default(),
    )));
    let trust_state = Arc::new(Mutex::new(TrustEmitState::default()));
    let dispatch = FreshnessDispatchTasks::default();
    let fatal = Arc::new(PublicFatalState::default());
    let (trust_tx, mut trust_rx) = mpsc::unbounded_channel();
    let mut raw = exact_frame(100);
    raw.venue_code = "lighter_standard".into();
    raw.connection_id = "lighter-primary-9".into();
    raw.generation = 9;
    raw.source_event_time_ns = None;
    raw.parse_done_monotonic_ns = None;
    raw.detail_code = Some("len=128".into());

    record_normalized_transport_observation(
        &test_pipeline(
            &producer,
            &accumulator,
            &clock,
            &trust_tx,
            &trust_state,
            &freshness,
            &dispatch,
            &fatal,
            Instant::now(),
        ),
        raw,
    );

    let clock = clock.lock().unwrap();
    assert_eq!(clock.desired_quality(), market_data::ClockQuality::Valid);
    assert_eq!(clock.committed_quality(), market_data::ClockQuality::Valid);
    assert!(
        matches!(trust_rx.try_recv(), Err(mpsc::error::TryRecvError::Empty)),
        "raw frame must not emit a durable clock-quality transition"
    );
    assert!(!fatal.is_failed());
}
#[tokio::test]
async fn queue_blocked_lifecycle_cannot_strand_clock_transition_without_durable_observation() {
    let (producer, _consumer) = AuditProducer::bounded(1);
    let producer = Arc::new(producer);
    producer
        .try_enqueue_observation(&exact_frame(50), 1_050, 50, None, Some(50), None)
        .unwrap();
    let accumulator = Arc::new(Mutex::new(AuditWindowAccumulator::default()));
    let mut seeded_clock = ClockQualitySupervisor::required_core();
    let mut valid_edge = None;
    for venue in CORE_VENUE_CODES {
        for ticker in M0_TICKERS {
            for role in [ConnectionRole::Primary, ConnectionRole::Shadow] {
                if let Some(edge) = seeded_clock.observe_quality(
                    &feed(venue, ticker, role),
                    5,
                    market_data::ClockQuality::Valid,
                    b"seed-valid",
                ) {
                    valid_edge = Some(edge);
                }
            }
        }
    }
    seeded_clock.acknowledge_durable(&valid_edge.expect("global valid edge"));
    let clock = Arc::new(Mutex::new(seeded_clock));
    let freshness = Arc::new(Mutex::new(FreshnessSupervisor::new(
        FreshnessConfig::default(),
    )));
    let trust_state = Arc::new(Mutex::new(TrustEmitState::default()));
    let dispatch = FreshnessDispatchTasks::default();
    let fatal = Arc::new(PublicFatalState::default());
    let (trust_tx, _trust_rx) = mpsc::unbounded_channel();
    let disconnected = TransportObservation {
        venue_code: "grvt".into(),
        instrument: None,
        connection_id: "grvt-primary-6".into(),
        role: ConnectionRole::Primary,
        generation: 6,
        kind: TransportEventKind::Disconnected,
        source_event_time_ns: None,
        cursor: None,
        receive: None,
        parse_done_monotonic_ns: None,
        raw_len: None,
        raw_blake3: None,
        detail_code: None,
    };

    record_normalized_transport_observation(
        &test_pipeline(
            &producer,
            &accumulator,
            &clock,
            &trust_tx,
            &trust_state,
            &freshness,
            &dispatch,
            &fatal,
            Instant::now(),
        ),
        disconnected,
    );

    let clock = clock.lock().unwrap();
    assert_eq!(clock.desired_quality(), market_data::ClockQuality::Valid);
    assert_eq!(clock.committed_quality(), market_data::ClockQuality::Valid);
    assert!(
        clock.pending_diagnostic().is_none(),
        "a dropped observation cannot leave a pending clock transition"
    );
}

#[tokio::test]
async fn lighter_raw_preparse_plus_parsed_frame_counts_only_parsed_semantics() {
    let dir = tempfile::tempdir().unwrap();
    let store = TransportAuditStore::open(&paths::transport_audit_db(dir.path())).unwrap();
    let (producer, consumer) = AuditProducer::bounded(32);
    let producer = Arc::new(producer);
    let accumulator = Arc::new(Mutex::new(AuditWindowAccumulator::default()));
    let clock = Arc::new(Mutex::new(ClockQualitySupervisor::required_core()));
    let freshness = Arc::new(Mutex::new(FreshnessSupervisor::new(
        FreshnessConfig::default(),
    )));
    let trust_state = Arc::new(Mutex::new(TrustEmitState::default()));
    let dispatch = FreshnessDispatchTasks::default();
    let fatal = Arc::new(PublicFatalState::default());
    let (trust_tx, _trust_rx) = mpsc::unbounded_channel();
    let start = Instant::now();

    let connected = TransportObservation {
        venue_code: "lighter_standard".into(),
        instrument: None,
        connection_id: "lighter-primary-6".into(),
        role: ConnectionRole::Primary,
        generation: 6,
        kind: TransportEventKind::Connected,
        source_event_time_ns: None,
        cursor: None,
        receive: None,
        parse_done_monotonic_ns: None,
        raw_len: None,
        raw_blake3: None,
        detail_code: None,
    };
    record_normalized_transport_observation(
        &test_pipeline(
            &producer,
            &accumulator,
            &clock,
            &trust_tx,
            &trust_state,
            &freshness,
            &dispatch,
            &fatal,
            start,
        ),
        connected,
    );
    let mut raw = exact_frame(100);
    raw.venue_code = "lighter_standard".into();
    raw.connection_id = "lighter-primary-6".into();
    raw.generation = 6;
    raw.source_event_time_ns = None;
    raw.parse_done_monotonic_ns = None;
    raw.detail_code = Some("len=128".into());
    record_normalized_transport_observation(
        &test_pipeline(
            &producer,
            &accumulator,
            &clock,
            &trust_tx,
            &trust_state,
            &freshness,
            &dispatch,
            &fatal,
            start,
        ),
        raw,
    );
    assert!(
        freshness.lock().unwrap().pending_diagnostic().is_none(),
        "raw pre-parse frame must not emit freshness"
    );

    let mut parsed = exact_frame(100);
    parsed.venue_code = "lighter_standard".into();
    parsed.connection_id = "lighter-primary-6-book-6".into();
    parsed.generation = 6;
    record_normalized_transport_observation(
        &test_pipeline(
            &producer,
            &accumulator,
            &clock,
            &trust_tx,
            &trust_state,
            &freshness,
            &dispatch,
            &fatal,
            start,
        ),
        parsed,
    );
    assert!(freshness.lock().unwrap().pending_diagnostic().is_some());
    flush_audit_accumulator(
        &producer,
        &accumulator,
        &trust_state,
        &trust_tx,
        &fatal,
        2_000,
        500,
    )
    .unwrap();
    consumer.drain_into_store(&store, 2_100, 600).unwrap();
    assert_eq!(store.count_clock_samples().unwrap(), 1);
    let rows = store.list_rollups().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].row.data_frame_count, 1);
    assert_eq!(rows[0].row.observation_count, 1);
}

#[tokio::test]
async fn normalized_queue_full_preserves_exact_blocked_observation_and_rollup_count() {
    let dir = tempfile::tempdir().unwrap();
    let store = TransportAuditStore::open(&paths::transport_audit_db(dir.path())).unwrap();
    let (producer, consumer) = AuditProducer::bounded(1);
    let producer = Arc::new(producer);
    producer
        .try_enqueue_observation(&exact_frame(50), 1_050, 50, None, Some(50), None)
        .unwrap();
    let accumulator = Arc::new(Mutex::new(AuditWindowAccumulator::default()));
    let clock = Arc::new(Mutex::new(ClockQualitySupervisor::required_core()));
    let freshness = Arc::new(Mutex::new(FreshnessSupervisor::new(
        FreshnessConfig::default(),
    )));
    let trust_state = Arc::new(Mutex::new(TrustEmitState::default()));
    let dispatch = FreshnessDispatchTasks::default();
    let fatal = Arc::new(PublicFatalState::default());
    let (trust_tx, _trust_rx) = mpsc::unbounded_channel();

    record_normalized_transport_observation(
        &test_pipeline(
            &producer,
            &accumulator,
            &clock,
            &trust_tx,
            &trust_state,
            &freshness,
            &dispatch,
            &fatal,
            Instant::now(),
        ),
        exact_frame(100),
    );
    assert_eq!(producer.health(), market_data::AuditHealth::Degraded);
    consumer.drain_into_store(&store, 2_000, 200).unwrap();
    let blocked = store
        .list_observations()
        .unwrap()
        .into_iter()
        .find(|stored| stored.row.kind == "QueueBlocked")
        .expect("deferred blocked observation");
    assert_eq!(blocked.row.venue_code, "grvt");
    assert_eq!(blocked.row.instrument.as_deref(), Some("NVDA"));
    assert_eq!(blocked.row.role, "Primary");
    assert_eq!(blocked.row.generation, 5);

    flush_audit_accumulator(
        &producer,
        &accumulator,
        &trust_state,
        &trust_tx,
        &fatal,
        2_100,
        300,
    )
    .expect("capacity returned for exact blocked rollup");
    consumer.drain_into_store(&store, 2_200, 400).unwrap();
    let rollup = store.list_rollups().unwrap().pop().expect("blocked rollup");
    assert_eq!(rollup.row.venue_code, "grvt");
    assert_eq!(rollup.row.instrument.as_deref(), Some("NVDA"));
    assert_eq!(rollup.row.role.as_deref(), Some("Primary"));
    assert_eq!(rollup.row.queue_blocked_count, 1);
    assert_eq!(rollup.row.observation_count, 1);
}

#[tokio::test]
async fn generated_boundary_rollup_queue_full_is_explicit_fatal() {
    let (producer, _consumer) = AuditProducer::bounded(2);
    let producer = Arc::new(producer);
    producer
        .try_enqueue_observation(&exact_frame(50), 1_050, 50, None, Some(50), None)
        .unwrap();
    let accumulator = seeded_accumulator();
    let clock = Arc::new(Mutex::new(ClockQualitySupervisor::required_core()));
    let freshness = Arc::new(Mutex::new(FreshnessSupervisor::new(
        FreshnessConfig::default(),
    )));
    let trust_state = Arc::new(Mutex::new(TrustEmitState::default()));
    let dispatch = FreshnessDispatchTasks::default();
    let fatal = Arc::new(PublicFatalState::default());
    let (trust_tx, _trust_rx) = mpsc::unbounded_channel();
    let start = Instant::now()
        .checked_sub(Duration::from_secs(2))
        .expect("test start");

    record_normalized_transport_observation(
        &test_pipeline(
            &producer,
            &accumulator,
            &clock,
            &trust_tx,
            &trust_state,
            &freshness,
            &dispatch,
            &fatal,
            start,
        ),
        exact_frame(100),
    );

    assert!(
        fatal.is_failed(),
        "lost generated boundary row must be explicit fatal"
    );
    assert!(fatal
        .diagnostic()
        .unwrap_or_default()
        .contains("generated audit row"));
}

#[test]
fn exact_queue_blocked_side_state_overflow_latches_fatal() {
    let accumulator = Arc::new(Mutex::new(AuditWindowAccumulator::default()));
    let obs = exact_frame(100);
    {
        let mut state = accumulator.lock().unwrap();
        for window in 0..256u128 {
            assert!(state.record_queue_blocked(&obs, window * 1_000_000_000));
        }
    }
    let fatal = Arc::new(PublicFatalState::default());
    record_exact_queue_blocked_side_channel(&accumulator, &obs, 256 * 1_000_000_000, &fatal);
    assert!(fatal.is_failed());
    assert!(fatal
        .diagnostic()
        .unwrap_or_default()
        .contains("side channel exhausted"));
}

fn shadow_audit_row() -> ShadowMatchRow {
    ShadowMatchRow {
        venue_code: "grvt".into(),
        instrument: "NVDA".into(),
        primary_generation: 3,
        shadow_generation: 4,
        match_kind: "Matched".into(),
        primary_hash: Some([1; 32]),
        shadow_hash: Some([1; 32]),
        primary_cursor: Some("p".into()),
        shadow_cursor: Some("s".into()),
        window_start_mono_ns: Some(10),
        window_end_mono_ns: Some(20),
        semantic_ingest_seq: None,
        recorded_wall_utc_ns: 100,
        recorded_mono_ns: 20,
    }
}

fn shadow_audit_hub(
    producer: AuditProducer,
    fatal: Arc<PublicFatalState>,
    trust_tx: SemanticTrustSender,
) -> ShadowMatchHub {
    ShadowMatchHub::new(
        Arc::new(producer),
        Instant::now(),
        Some(trust_tx),
        Arc::new(Mutex::new(TrustEmitState::default())),
        Arc::new(Mutex::new(FreshnessSupervisor::new(
            FreshnessConfig::default(),
        ))),
        FreshnessDispatchTasks::default(),
        fatal,
    )
}

#[test]
fn shared_shadow_audit_enqueue_disconnected_latches_fatal() {
    let (producer, consumer) = AuditProducer::bounded(4);
    drop(consumer);
    let fatal = Arc::new(PublicFatalState::default());
    let (trust_tx, _trust_rx) = mpsc::unbounded_channel();
    let hub = shadow_audit_hub(producer, Arc::clone(&fatal), trust_tx);

    assert!(!hub.enqueue_shadow_audit(shadow_audit_row()));
    assert!(fatal.is_failed());
    assert!(fatal
        .diagnostic()
        .unwrap_or_default()
        .contains("audit writer disconnected"));
}

#[test]
fn shared_shadow_audit_enqueue_full_emits_durable_health_edge() {
    let (producer, _consumer) = AuditProducer::bounded(1);
    producer
        .try_enqueue_shadow_match(shadow_audit_row())
        .unwrap();
    let fatal = Arc::new(PublicFatalState::default());
    let (trust_tx, mut trust_rx) = mpsc::unbounded_channel();
    let hub = shadow_audit_hub(producer, Arc::clone(&fatal), trust_tx);

    assert!(!hub.enqueue_shadow_audit(shadow_audit_row()));
    let request = trust_rx.try_recv().expect("durable audit health edge");
    assert_eq!(
        request.decision.kind,
        SemanticTrustDecisionKind::AuditBackpressureStarted
    );
    assert!(!fatal.is_failed());
}

fn seeded_accumulator() -> Arc<Mutex<AuditWindowAccumulator>> {
    let mut accumulator = AuditWindowAccumulator::default();
    let _generated = accumulator.observe(&exact_frame(100), 1_100, 100);
    Arc::new(Mutex::new(accumulator))
}

fn audit_test_runtime(
    audit_producer: Option<Arc<AuditProducer>>,
    audit_accumulator: Arc<Mutex<AuditWindowAccumulator>>,
    fatal: Arc<PublicFatalState>,
    audit_drain: Option<tokio::task::JoinHandle<()>>,
    fx_shutdown_observed: Option<Arc<AtomicBool>>,
) -> PublicRuntime {
    let (trust_tx, _trust_rx) = mpsc::unbounded_channel();
    PublicRuntime {
        hl: adapter_hyperliquid::HyperliquidAdapter::fixture(HashMap::new(), None),
        lighter: adapter_lighter::LighterAdapter::fixture(HashMap::new(), None),
        grvt: adapter_grvt::GrvtAdapter::fixture(HashMap::new(), None),
        fx: test_live_fx_with_shutdown_flag(Arc::clone(&fatal), fx_shutdown_observed),
        actors: HashMap::new(),
        bridges: Vec::new(),
        summary: PublicInitSummary::default(),
        offline: true,
        audit_producer,
        audit_accumulator,
        audit_start: Instant::now(),
        trust_tx,
        trust_state: Arc::new(Mutex::new(TrustEmitState::default())),
        audit_drain,
        audit_stop: Some(Arc::new(AtomicBool::new(false))),
        audit_recovery_enabled: Some(Arc::new(AtomicBool::new(true))),
        freshness_maintenance: None,
        freshness_dispatch: FreshnessDispatchTasks::default(),
        semantic_ingress: None,
        fatal,
    }
}

#[tokio::test]
async fn runtime_ingress_failure_latches_global_fatal() {
    let fatal = Arc::new(PublicFatalState::default());
    let mut runtime = audit_test_runtime(
        None,
        Arc::new(Mutex::new(AuditWindowAccumulator::default())),
        Arc::clone(&fatal),
        None,
        None,
    );
    let diagnostic = runtime.latch_ingress_failure("timer", "raw log poisoned");
    assert_eq!(diagnostic, "timer sample ingress failed: raw log poisoned");
    assert!(fatal.is_failed());
    assert_eq!(fatal.diagnostic().as_deref(), Some(diagnostic.as_str()));
    let later_diagnostic = runtime.latch_ingress_failure("fx", "later failure");
    assert_eq!(later_diagnostic, diagnostic);
    assert_eq!(fatal.diagnostic().as_deref(), Some(diagnostic.as_str()));

    runtime.shutdown_semantic_producers().await;
    assert!(
        runtime.audit_recovery_enabled.is_none(),
        "semantic-producer shutdown must close recovery before ingress stops"
    );
}

#[tokio::test]
async fn planned_flush_persists_partial_rollup_even_when_runtime_was_already_fatal() {
    let dir = tempfile::tempdir().unwrap();
    let store = TransportAuditStore::open(&paths::transport_audit_db(dir.path())).unwrap();
    let (producer, consumer) = AuditProducer::bounded(8);
    let fatal = Arc::new(PublicFatalState::default());
    fatal.fail("pre-existing runtime failure");
    let mut runtime = audit_test_runtime(
        Some(Arc::new(producer)),
        seeded_accumulator(),
        Arc::clone(&fatal),
        None,
        None,
    );

    runtime.flush_audit().await;
    consumer.drain_into_store(&store, 2_000, 200).unwrap();
    assert_eq!(
        store.count_rollups().unwrap(),
        1,
        "fatal state must not discard the final partial evidence"
    );
    assert!(fatal.is_failed());
}

#[tokio::test]
async fn audit_drain_panic_is_fatal_before_final_planned_status() {
    let fatal = Arc::new(PublicFatalState::default());
    let drain = tokio::spawn(async { panic!("audit writer panic") });
    let mut runtime = audit_test_runtime(
        None,
        Arc::new(Mutex::new(AuditWindowAccumulator::default())),
        Arc::clone(&fatal),
        Some(drain),
        None,
    );

    runtime.flush_audit().await;

    let mut diagnostic = None;
    let mut reason = "duration";
    assert!(!resolve_final_planned_stop(
        true,
        &mut diagnostic,
        fatal.diagnostic(),
        &mut reason,
    ));
    assert!(diagnostic.unwrap_or_default().contains("audit drain join"));
}

#[tokio::test(start_paused = true)]
async fn audit_drain_timeout_remains_owned_until_pending_writer_finishes() {
    let fatal = Arc::new(PublicFatalState::default());
    let finished = Arc::new(AtomicBool::new(false));
    let finished_writer = Arc::clone(&finished);
    let drain = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(6)).await;
        finished_writer.store(true, AtomicOrdering::SeqCst);
    });
    let mut runtime = audit_test_runtime(
        None,
        Arc::new(Mutex::new(AuditWindowAccumulator::default())),
        Arc::clone(&fatal),
        Some(drain),
        None,
    );

    runtime.flush_audit().await;

    assert!(fatal.is_failed(), "timeout must latch runtime fatal");
    assert!(
        finished.load(AtomicOrdering::SeqCst),
        "flush must keep and finally join the writer instead of detaching it"
    );
    assert!(runtime.audit_drain.is_none());
}

#[tokio::test]
async fn post_spawn_startup_error_cooperatively_cleans_runtime() {
    let fatal = Arc::new(PublicFatalState::default());
    let (producer, _consumer) = AuditProducer::bounded(8);
    let audit_stopped = Arc::new(AtomicBool::new(false));
    let audit_stopped_task = Arc::clone(&audit_stopped);
    let audit_finished = Arc::new(AtomicBool::new(false));
    let audit_finished_task = Arc::clone(&audit_finished);
    let fx_shutdown_observed = Arc::new(AtomicBool::new(false));
    let drain = tokio::spawn(async move {
        while !audit_stopped_task.load(AtomicOrdering::SeqCst) {
            tokio::task::yield_now().await;
        }
        audit_finished_task.store(true, AtomicOrdering::SeqCst);
    });
    let mut runtime = audit_test_runtime(
        Some(Arc::new(producer)),
        Arc::new(Mutex::new(AuditWindowAccumulator::default())),
        Arc::clone(&fatal),
        Some(drain),
        Some(Arc::clone(&fx_shutdown_observed)),
    );
    runtime.audit_stop = Some(Arc::clone(&audit_stopped));
    runtime.semantic_ingress = Some(tokio::spawn(std::future::pending::<()>()));
    runtime.freshness_maintenance = Some(tokio::spawn(std::future::pending::<()>()));

    let result = finish_public_startup(
        runtime,
        Err(anyhow::anyhow!("injected post-spawn startup failure")),
    )
    .await;

    let error = match result {
        Ok(_) => panic!("injected startup error must be returned"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("injected post-spawn"));
    assert!(audit_stopped.load(AtomicOrdering::SeqCst));
    assert!(audit_finished.load(AtomicOrdering::SeqCst));
    assert!(fx_shutdown_observed.load(AtomicOrdering::SeqCst));
}

#[test]
fn partial_flush_queue_full_degrades_audit_health_without_direct_write() {
    let (producer, _consumer) = AuditProducer::bounded(1);
    let producer = Arc::new(producer);
    producer
        .try_enqueue_observation(&exact_frame(100), 1_100, 100, None, Some(100), None)
        .unwrap();
    let accumulator = seeded_accumulator();
    let trust_state = Arc::new(Mutex::new(TrustEmitState::default()));
    let fatal = Arc::new(PublicFatalState::default());
    let (trust_tx, mut trust_rx) = mpsc::unbounded_channel();
    let result = flush_audit_accumulator(
        &producer,
        &accumulator,
        &trust_state,
        &trust_tx,
        &fatal,
        2_000,
        200,
    );
    assert_eq!(result, Err(AuditEnqueueError::QueueBlocked));
    assert_eq!(producer.health(), market_data::AuditHealth::Degraded);
    let request = trust_rx
        .try_recv()
        .expect("durable audit-block transition queued");
    assert_eq!(
        request.decision.kind,
        SemanticTrustDecisionKind::AuditBackpressureStarted
    );
}

#[test]
fn partial_flush_disconnected_writer_latches_fatal() {
    let (producer, consumer) = AuditProducer::bounded(4);
    drop(consumer);
    let producer = Arc::new(producer);
    let accumulator = seeded_accumulator();
    let trust_state = Arc::new(Mutex::new(TrustEmitState::default()));
    let fatal = Arc::new(PublicFatalState::default());
    let (trust_tx, _trust_rx) = mpsc::unbounded_channel();
    let result = flush_audit_accumulator(
        &producer,
        &accumulator,
        &trust_state,
        &trust_tx,
        &fatal,
        2_000,
        200,
    );
    assert_eq!(result, Err(AuditEnqueueError::Disconnected));
    assert!(fatal.is_failed());
    assert!(fatal
        .diagnostic()
        .unwrap_or_default()
        .contains("audit writer disconnected"));
}

fn audit_recovery_row() -> storage::ObservationRow {
    storage::ObservationRow {
        venue_code: "hyperliquid_xyz".into(),
        instrument: Some("xyz:NVDA".into()),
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
    }
}

fn ready_required_registry() -> market_data::RequiredFeedTrustRegistry {
    let mut registry = market_data::RequiredFeedTrustRegistry::new(
        &["hyperliquid_xyz"],
        &["xyz:NVDA"],
        &[ConnectionRole::Primary, ConnectionRole::Shadow],
    );
    registry.apply_durable(&decision_of(
        SemanticTrustDecisionKind::DiscoverySucceeded,
        "hyperliquid_xyz",
        "",
        ConnectionRole::Primary,
        1,
        None,
        b"discovered",
    ));
    for role in [ConnectionRole::Primary, ConnectionRole::Shadow] {
        for kind in [
            SemanticTrustDecisionKind::ConnectionRestored,
            SemanticTrustDecisionKind::SubscriptionAccepted,
            SemanticTrustDecisionKind::FirstSnapshotAccepted,
            SemanticTrustDecisionKind::FeedBecameFresh,
        ] {
            registry.apply_durable(&decision_of(
                kind,
                "hyperliquid_xyz",
                "xyz:NVDA",
                role,
                1,
                None,
                kind.as_str().as_bytes(),
            ));
        }
    }
    let mut shadow = decision_of(
        SemanticTrustDecisionKind::ShadowMatched,
        "hyperliquid_xyz",
        "xyz:NVDA",
        ConnectionRole::Shadow,
        1,
        None,
        b"shadow-matched",
    );
    shadow.peer_generation = Some(1);
    registry.apply_durable(&shadow);
    registry.apply_durable(&decision_of(
        SemanticTrustDecisionKind::AuditBackpressureCleared,
        "monitor",
        "",
        ConnectionRole::Primary,
        0,
        None,
        b"audit-healthy",
    ));
    registry.apply_durable(&decision_of(
        SemanticTrustDecisionKind::ClockQualityChanged,
        "monitor",
        "",
        ConnectionRole::Primary,
        0,
        Some(market_data::ClockQuality::Valid),
        b"clock-valid",
    ));
    assert!(registry.all_required_strict_usable());
    registry
}

fn decoded_semantic(payload: &[u8]) -> SemanticTrustDecision {
    market_data::decode_semantic_decision(payload).expect("semantic decision")
}

#[tokio::test]
async fn runtime_audit_recovery_is_durable_ordered_and_restores_readiness() {
    let dir = tempfile::tempdir().unwrap();
    let store = TransportAuditStore::open(&paths::transport_audit_db(dir.path())).unwrap();
    let (published_tx, mut published_rx) = mpsc::unbounded_channel::<Vec<u8>>();
    let ingress = Arc::new(
        IngressCoordinator::open(&dir.path().join("raw"))
            .unwrap()
            .with_subscriber(move |_meta, payload| {
                published_tx.send(payload.to_vec()).unwrap();
            }),
    );
    let fatal = Arc::new(PublicFatalState::default());
    let (trust_tx, trust_rx) = mpsc::unbounded_channel();
    let semantic = spawn_semantic_trust_ingress(ingress, trust_rx, Arc::clone(&fatal));
    let trust_state = Arc::new(Mutex::new(TrustEmitState::default()));
    let enabled = AtomicBool::new(true);
    let (producer, consumer) = AuditProducer::bounded(1);
    let row = audit_recovery_row();
    let mut registry = ready_required_registry();

    producer
        .try_enqueue(AuditChannelMessage::Observation(row.clone()))
        .unwrap();
    let blocked = producer
        .try_enqueue(AuditChannelMessage::Observation(row.clone()))
        .unwrap_err();
    handle_audit_enqueue_error(blocked, &trust_state, &trust_tx, &fatal, "N16 first full");
    let started = decoded_semantic(&published_rx.recv().await.expect("durable Started"));
    assert_eq!(
        started.kind,
        SemanticTrustDecisionKind::AuditBackpressureStarted
    );
    registry.apply_durable(&started);
    assert!(!registry.all_required_strict_usable());

    let stale = consumer
        .drain_into_store_with_recovery(&store, 10, 10)
        .unwrap()
        .recovery
        .expect("first recovery candidate");
    producer
        .try_enqueue(AuditChannelMessage::Observation(row.clone()))
        .unwrap();
    let newer_block = producer
        .try_enqueue(AuditChannelMessage::Observation(row))
        .unwrap_err();
    handle_audit_enqueue_error(
        newer_block,
        &trust_state,
        &trust_tx,
        &fatal,
        "N16 racing full",
    );
    assert!(!emit_audit_recovery(
        &consumer,
        stale,
        &enabled,
        &trust_state,
        &trust_tx,
        &fatal,
    ));
    assert_eq!(producer.health(), market_data::AuditHealth::Degraded);
    assert!(
        published_rx.try_recv().is_err(),
        "stale token emitted Cleared"
    );

    let step = audit_writer_step(
        &consumer,
        &store,
        &AtomicBool::new(false),
        &enabled,
        &trust_state,
        &trust_tx,
        &fatal,
        Duration::from_millis(1),
        &|| 20,
        &|| 20,
    )
    .expect("production writer timeout step");
    assert_eq!(step, AuditWriterStep::Continue { persisted: 2 });
    let cleared = decoded_semantic(&published_rx.recv().await.expect("durable Cleared"));
    assert_eq!(
        cleared.kind,
        SemanticTrustDecisionKind::AuditBackpressureCleared
    );
    registry.apply_durable(&cleared);
    assert!(registry.all_required_strict_usable());
    assert_eq!(producer.health(), market_data::AuditHealth::Healthy);
    assert!(!fatal.is_failed());
    drop(trust_tx);
    semantic.await.unwrap();
}

#[test]
fn recovery_waits_for_started_edge_before_claiming_same_revision() {
    let dir = tempfile::tempdir().unwrap();
    let store = TransportAuditStore::open(&paths::transport_audit_db(dir.path())).unwrap();
    let (producer, consumer) = AuditProducer::bounded(1);
    let row = audit_recovery_row();
    producer
        .try_enqueue(AuditChannelMessage::Observation(row.clone()))
        .unwrap();
    let blocked = producer
        .try_enqueue(AuditChannelMessage::Observation(row))
        .unwrap_err();
    let before_started = consumer
        .drain_into_store_with_recovery(&store, 10, 10)
        .unwrap()
        .recovery
        .expect("candidate before Started producer gets trust lock");
    let trust_state = Arc::new(Mutex::new(TrustEmitState::default()));
    let fatal = Arc::new(PublicFatalState::default());
    let enabled = AtomicBool::new(true);
    let (trust_tx, mut trust_rx) = mpsc::unbounded_channel();

    assert!(!emit_audit_recovery(
        &consumer,
        before_started,
        &enabled,
        &trust_state,
        &trust_tx,
        &fatal,
    ));
    assert_eq!(producer.health(), market_data::AuditHealth::Degraded);
    assert!(trust_rx.try_recv().is_err());

    handle_audit_enqueue_error(
        blocked,
        &trust_state,
        &trust_tx,
        &fatal,
        "N16 delayed Started",
    );
    assert_eq!(
        trust_rx.try_recv().unwrap().decision.kind,
        SemanticTrustDecisionKind::AuditBackpressureStarted
    );
    let after_started = consumer
        .drain_into_store_with_recovery(&store, 20, 20)
        .unwrap()
        .recovery
        .expect("same degraded revision remains claimable");
    assert!(emit_audit_recovery(
        &consumer,
        after_started,
        &enabled,
        &trust_state,
        &trust_tx,
        &fatal,
    ));
    assert_eq!(
        trust_rx.try_recv().unwrap().decision.kind,
        SemanticTrustDecisionKind::AuditBackpressureCleared
    );
    assert_eq!(producer.health(), market_data::AuditHealth::Healthy);
}

#[test]
fn writer_message_activity_and_stop_gate_cannot_emit_late_cleared() {
    let dir = tempfile::tempdir().unwrap();
    let store = TransportAuditStore::open(&paths::transport_audit_db(dir.path())).unwrap();
    let (producer, consumer) = AuditProducer::bounded(1);
    let producer = Arc::new(producer);
    let row = audit_recovery_row();
    producer
        .try_enqueue(AuditChannelMessage::Observation(row.clone()))
        .unwrap();
    let blocked = producer
        .try_enqueue(AuditChannelMessage::Observation(row.clone()))
        .unwrap_err();
    let trust_state = Arc::new(Mutex::new(TrustEmitState::default()));
    let fatal = Arc::new(PublicFatalState::default());
    let enabled = Arc::new(AtomicBool::new(true));
    let stop = AtomicBool::new(false);
    let (trust_tx, mut trust_rx) = mpsc::unbounded_channel();
    handle_audit_enqueue_error(
        blocked,
        &trust_state,
        &trust_tx,
        &fatal,
        "N16 active writer",
    );
    assert_eq!(
        trust_rx.try_recv().unwrap().decision.kind,
        SemanticTrustDecisionKind::AuditBackpressureStarted
    );

    let step = audit_writer_step_with_before_wait(
        &consumer,
        &store,
        &stop,
        enabled.as_ref(),
        &trust_state,
        &trust_tx,
        &fatal,
        Duration::from_secs(1),
        &|| 10,
        &|| 10,
        || {
            producer
                .try_enqueue(AuditChannelMessage::Observation(row))
                .unwrap();
        },
    )
    .unwrap();
    assert_eq!(step, AuditWriterStep::Continue { persisted: 3 });
    assert_eq!(producer.health(), market_data::AuditHealth::Degraded);
    assert!(
        trust_rx.try_recv().is_err(),
        "activity must cancel recovery"
    );

    disable_audit_recovery(enabled.as_ref(), &trust_state, &fatal);
    stop.store(true, AtomicOrdering::SeqCst);
    let step = audit_writer_step(
        &consumer,
        &store,
        &stop,
        enabled.as_ref(),
        &trust_state,
        &trust_tx,
        &fatal,
        Duration::from_millis(1),
        &|| 20,
        &|| 20,
    )
    .unwrap();
    assert_eq!(
        step,
        AuditWriterStep::Stop {
            persisted: 0,
            disconnected: false,
        }
    );
    assert!(trust_rx.try_recv().is_err(), "stop emitted late Cleared");
    assert!(!fatal.is_failed());
}

#[test]
fn queue_blocked_poisoned_trust_lock_latches_fatal() {
    let trust_state = Arc::new(Mutex::new(TrustEmitState::default()));
    let poison_target = Arc::clone(&trust_state);
    assert!(std::thread::spawn(move || {
        let _guard = poison_target.lock().unwrap();
        panic!("poison QueueBlocked trust lock");
    })
    .join()
    .is_err());
    let fatal = Arc::new(PublicFatalState::default());
    let (trust_tx, mut trust_rx) = mpsc::unbounded_channel();
    handle_audit_enqueue_error(
        AuditEnqueueError::QueueBlocked,
        &trust_state,
        &trust_tx,
        &fatal,
        "N16 poison",
    );
    assert!(fatal.is_failed());
    assert!(trust_rx.try_recv().is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn claim_first_race_orders_cleared_before_new_started_and_finishes_unready() {
    let dir = tempfile::tempdir().unwrap();
    let store = TransportAuditStore::open(&paths::transport_audit_db(dir.path())).unwrap();
    let (published_tx, mut published_rx) = mpsc::unbounded_channel::<Vec<u8>>();
    let ingress = Arc::new(
        IngressCoordinator::open(&dir.path().join("raw"))
            .unwrap()
            .with_subscriber(move |_meta, payload| {
                published_tx.send(payload.to_vec()).unwrap();
            }),
    );
    let fatal = Arc::new(PublicFatalState::default());
    let (trust_tx, trust_rx) = mpsc::unbounded_channel();
    let semantic = spawn_semantic_trust_ingress(ingress, trust_rx, Arc::clone(&fatal));
    let trust_state = Arc::new(Mutex::new(TrustEmitState::default()));
    let enabled = Arc::new(AtomicBool::new(true));
    let (producer, consumer) = AuditProducer::bounded(1);
    let producer = Arc::new(producer);
    let row = audit_recovery_row();
    let mut registry = ready_required_registry();

    producer
        .try_enqueue(AuditChannelMessage::Observation(row.clone()))
        .unwrap();
    let first_blocked = producer
        .try_enqueue(AuditChannelMessage::Observation(row.clone()))
        .unwrap_err();
    handle_audit_enqueue_error(
        first_blocked,
        &trust_state,
        &trust_tx,
        &fatal,
        "N16 claim-first rev1",
    );
    let first_started =
        decoded_semantic(&published_rx.recv().await.expect("durable first Started"));
    assert_eq!(
        first_started.kind,
        SemanticTrustDecisionKind::AuditBackpressureStarted
    );
    registry.apply_durable(&first_started);
    let token = consumer
        .drain_into_store_with_recovery(&store, 10, 10)
        .unwrap()
        .recovery
        .expect("rev1 recovery token");

    let claimed = Arc::new(std::sync::Barrier::new(2));
    let resume = Arc::new(std::sync::Barrier::new(2));
    let recovery_claimed = Arc::clone(&claimed);
    let recovery_resume = Arc::clone(&resume);
    let recovery_state = Arc::clone(&trust_state);
    let recovery_tx = trust_tx.clone();
    let recovery_fatal = Arc::clone(&fatal);
    let recovery_enabled = Arc::clone(&enabled);
    let recovery = std::thread::spawn(move || {
        emit_audit_recovery_with_after_claim(
            &consumer,
            token,
            recovery_enabled.as_ref(),
            &recovery_state,
            &recovery_tx,
            &recovery_fatal,
            || {
                recovery_claimed.wait();
                recovery_resume.wait();
            },
        )
    });

    claimed.wait();
    assert_eq!(producer.health(), market_data::AuditHealth::Healthy);
    producer
        .try_enqueue(AuditChannelMessage::Observation(row.clone()))
        .unwrap();
    let second_blocked = producer
        .try_enqueue(AuditChannelMessage::Observation(row))
        .unwrap_err();
    assert_eq!(producer.health(), market_data::AuditHealth::Degraded);
    let blocked_state = Arc::clone(&trust_state);
    let blocked_tx = trust_tx.clone();
    let blocked_fatal = Arc::clone(&fatal);
    let blocked = std::thread::spawn(move || {
        handle_audit_enqueue_error(
            second_blocked,
            &blocked_state,
            &blocked_tx,
            &blocked_fatal,
            "N16 claim-first rev2",
        );
    });
    assert!(
        trust_state.try_lock().is_err(),
        "recovery must retain trust lock"
    );
    resume.wait();
    assert!(recovery.join().unwrap());
    blocked.join().unwrap();

    let cleared = decoded_semantic(&published_rx.recv().await.expect("durable Cleared"));
    let second_started =
        decoded_semantic(&published_rx.recv().await.expect("durable second Started"));
    assert_eq!(
        cleared.kind,
        SemanticTrustDecisionKind::AuditBackpressureCleared
    );
    assert_eq!(
        second_started.kind,
        SemanticTrustDecisionKind::AuditBackpressureStarted
    );
    registry.apply_durable(&cleared);
    registry.apply_durable(&second_started);
    assert!(!registry.all_required_strict_usable());
    assert_eq!(producer.health(), market_data::AuditHealth::Degraded);
    assert!(!fatal.is_failed());
    semantic.abort();
}

#[test]
fn recovery_send_failure_latches_fatal_after_valid_claim() {
    let dir = tempfile::tempdir().unwrap();
    let store = TransportAuditStore::open(&paths::transport_audit_db(dir.path())).unwrap();
    let (producer, consumer) = AuditProducer::bounded(1);
    let row = audit_recovery_row();
    producer
        .try_enqueue(AuditChannelMessage::Observation(row.clone()))
        .unwrap();
    let blocked = producer
        .try_enqueue(AuditChannelMessage::Observation(row))
        .unwrap_err();
    let trust_state = Arc::new(Mutex::new(TrustEmitState::default()));
    let fatal = Arc::new(PublicFatalState::default());
    let enabled = AtomicBool::new(true);
    let (trust_tx, mut trust_rx) = mpsc::unbounded_channel();
    handle_audit_enqueue_error(
        blocked,
        &trust_state,
        &trust_tx,
        &fatal,
        "N16 recovery send failure",
    );
    assert_eq!(
        trust_rx.try_recv().unwrap().decision.kind,
        SemanticTrustDecisionKind::AuditBackpressureStarted
    );
    let token = consumer
        .drain_into_store_with_recovery(&store, 10, 10)
        .unwrap()
        .recovery
        .expect("valid recovery token");
    drop(trust_rx);

    assert!(!emit_audit_recovery(
        &consumer,
        token,
        &enabled,
        &trust_state,
        &trust_tx,
        &fatal,
    ));
    assert!(fatal.is_failed());
    assert!(
        fatal
            .diagnostic()
            .unwrap_or_default()
            .contains("semantic trust channel terminated"),
        "failed recovery semantic send must be a global fatal"
    );
    assert_eq!(
        producer.health(),
        market_data::AuditHealth::Healthy,
        "the exact token was claimed, but fatal state dominates readiness"
    );
}

#[test]
fn shutdown_gate_and_poisoned_trust_lock_never_consume_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let store = TransportAuditStore::open(&paths::transport_audit_db(dir.path())).unwrap();
    let make_candidate = || {
        let (producer, consumer) = AuditProducer::bounded(1);
        let row = audit_recovery_row();
        producer
            .try_enqueue(AuditChannelMessage::Observation(row.clone()))
            .unwrap();
        producer
            .try_enqueue(AuditChannelMessage::Observation(row))
            .unwrap_err();
        let token = consumer
            .drain_into_store_with_recovery(&store, 10, 10)
            .unwrap()
            .recovery
            .unwrap();
        (producer, consumer, token)
    };

    let (producer, consumer, token) = make_candidate();
    let trust_state = Arc::new(Mutex::new(TrustEmitState::default()));
    let fatal = Arc::new(PublicFatalState::default());
    let enabled = AtomicBool::new(true);
    disable_audit_recovery(&enabled, &trust_state, &fatal);
    let (trust_tx, trust_rx) = mpsc::unbounded_channel();
    drop(trust_rx);
    assert!(!emit_audit_recovery(
        &consumer,
        token,
        &enabled,
        &trust_state,
        &trust_tx,
        &fatal,
    ));
    assert_eq!(producer.health(), market_data::AuditHealth::Degraded);
    assert!(
        !fatal.is_failed(),
        "planned shutdown must not create a late fatal"
    );

    let (producer, consumer, token) = make_candidate();
    let poisoned = Arc::new(Mutex::new(TrustEmitState::default()));
    let poison_target = Arc::clone(&poisoned);
    assert!(std::thread::spawn(move || {
        let _guard = poison_target.lock().unwrap();
        panic!("poison audit trust lock");
    })
    .join()
    .is_err());
    let fatal = Arc::new(PublicFatalState::default());
    let (trust_tx, _trust_rx) = mpsc::unbounded_channel();
    assert!(!emit_audit_recovery(
        &consumer,
        token,
        &AtomicBool::new(true),
        &poisoned,
        &trust_tx,
        &fatal,
    ));
    assert_eq!(producer.health(), market_data::AuditHealth::Degraded);
    assert!(fatal.is_failed());
}

#[test]
fn ordinary_observation_poisoned_trust_lock_latches_fatal_without_decision() {
    let (producer, _consumer) = AuditProducer::bounded(8);
    let producer = Arc::new(producer);
    let accumulator = Arc::new(Mutex::new(AuditWindowAccumulator::default()));
    let clock = Arc::new(Mutex::new(ClockQualitySupervisor::required_core()));
    let freshness = Arc::new(Mutex::new(FreshnessSupervisor::new(
        FreshnessConfig::default(),
    )));
    let dispatch = FreshnessDispatchTasks::default();
    let trust_state = Arc::new(Mutex::new(TrustEmitState::default()));
    let poison_target = Arc::clone(&trust_state);
    assert!(std::thread::spawn(move || {
        let _guard = poison_target.lock().unwrap();
        panic!("poison ordinary observation trust lock");
    })
    .join()
    .is_err());
    let fatal = Arc::new(PublicFatalState::default());
    let (trust_tx, mut trust_rx) = mpsc::unbounded_channel();
    let mut observation = exact_frame(100);
    observation.kind = TransportEventKind::SubscribeAck;
    observation.detail_code = None;

    record_normalized_transport_observation(
        &test_pipeline(
            &producer,
            &accumulator,
            &clock,
            &trust_tx,
            &trust_state,
            &freshness,
            &dispatch,
            &fatal,
            Instant::now(),
        ),
        observation,
    );

    assert!(fatal.is_failed());
    assert!(trust_rx.try_recv().is_err());
}

#[test]
fn startup_poisoned_trust_lock_latches_fatal_without_any_seed_decision() {
    let trust_state = Arc::new(Mutex::new(TrustEmitState::default()));
    let poison_target = Arc::clone(&trust_state);
    assert!(std::thread::spawn(move || {
        let _guard = poison_target.lock().unwrap();
        panic!("poison startup trust lock");
    })
    .join()
    .is_err());
    let fatal = Arc::new(PublicFatalState::default());
    let (trust_tx, mut trust_rx) = mpsc::unbounded_channel();

    assert!(!emit_initial_trust_decisions(
        &trust_state,
        &trust_tx,
        &fatal
    ));
    assert!(fatal.is_failed());
    assert!(trust_rx.try_recv().is_err());
}

#[test]
fn shutdown_barrier_reports_poison_but_still_disables_recovery() {
    let trust_state = Arc::new(Mutex::new(TrustEmitState::default()));
    let poison_target = Arc::clone(&trust_state);
    assert!(std::thread::spawn(move || {
        let _guard = poison_target.lock().unwrap();
        panic!("poison shutdown trust lock");
    })
    .join()
    .is_err());
    let enabled = AtomicBool::new(true);
    let fatal = Arc::new(PublicFatalState::default());

    disable_audit_recovery(&enabled, &trust_state, &fatal);

    assert!(!enabled.load(AtomicOrdering::SeqCst));
    assert!(fatal.is_failed());
}
