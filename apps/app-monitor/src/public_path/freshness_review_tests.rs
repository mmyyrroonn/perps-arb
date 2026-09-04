use super::*;

fn observation(
    venue: &str,
    instrument: Option<&str>,
    role: ConnectionRole,
    generation: u64,
    kind: TransportEventKind,
) -> TransportObservation {
    TransportObservation {
        venue_code: venue.into(),
        instrument: instrument.map(str::to_string),
        connection_id: format!("{venue}-{role:?}-{generation}"),
        role,
        generation,
        kind,
        source_event_time_ns: None,
        cursor: None,
        receive: None,
        parse_done_monotonic_ns: None,
        raw_len: None,
        raw_blake3: None,
        detail_code: None,
    }
}

#[test]
fn freshness_edges_remain_pending_until_durable_ack() {
    let start = tokio::time::Instant::now();
    let mut supervisor = FreshnessSupervisor::new(FreshnessConfig::default());
    let connected = observation(
        "lighter_standard",
        None,
        ConnectionRole::Primary,
        12,
        TransportEventKind::Connected,
    );
    assert!(supervisor.observe_at(&connected, start).is_empty());
    let frame = observation(
        "lighter_standard",
        Some("MU"),
        ConnectionRole::Primary,
        12,
        TransportEventKind::DataFrameReceived,
    );
    let fresh = supervisor.observe_at(&frame, start);
    assert_eq!(fresh.len(), 1);
    assert!(supervisor.observe_at(&frame, start).is_empty());
    assert!(
        supervisor
            .collect_stale_at(start + Duration::from_secs(10))
            .is_empty(),
        "unacked fresh must never unlock a stale edge"
    );

    assert!(supervisor.acknowledge_durable(&fresh[0]).is_empty());
    let stale = supervisor.collect_stale_at(start + Duration::from_secs(10));
    assert_eq!(stale.len(), 1);
    assert!(
        supervisor
            .observe_at(&frame, start + Duration::from_secs(10))
            .is_empty(),
        "recovery is held behind the pending stale edge even at the same instant"
    );
    let followup = supervisor.acknowledge_durable(&stale[0]);
    assert_eq!(followup.len(), 1);
    assert_eq!(followup[0].kind, SemanticTrustDecisionKind::FeedBecameFresh);
}

fn connect(
    supervisor: &mut FreshnessSupervisor,
    venue: &str,
    role: ConnectionRole,
    generation: u64,
    now: tokio::time::Instant,
) {
    let connected = observation(venue, None, role, generation, TransportEventKind::Connected);
    assert!(supervisor.observe_at(&connected, now).is_empty());
}

fn book(generation: u64) -> BookWireMsg {
    use core_domain::{BookSideLevel, IngestSeq, VenueId};
    use rust_decimal_macros::dec;
    use venue_api::{BookTransportMeta, SnapshotMsg};

    BookWireMsg::Snapshot(SnapshotMsg {
        instrument: VenueInstrumentId::new(VenueId::from_str("lighter_standard"), "NVDA"),
        ingest_seq: IngestSeq::ZERO,
        cursor: SequenceCursor::Single { current: 17 },
        bids: vec![BookSideLevel {
            unit_price_usd: dec!(100),
            canonical_qty: dec!(5),
        }],
        asks: vec![BookSideLevel {
            unit_price_usd: dec!(101),
            canonical_qty: dec!(5),
        }],
        source_event_time_ns: Some(1_700_000_000_000_000_000),
        client_receive_time_ns: 1_700_000_000_000_000_100,
        schema_version: 3,
        transport: BookTransportMeta {
            generation: Some(generation),
            ..Default::default()
        },
    })
}

#[test]
fn disconnect_tombstones_same_generation_until_explicit_connected() {
    let now = tokio::time::Instant::now();
    let mut supervisor = FreshnessSupervisor::new(FreshnessConfig::default());
    connect(&mut supervisor, "grvt", ConnectionRole::Shadow, 8, now);
    let frame = observation(
        "grvt",
        Some("NVDA"),
        ConnectionRole::Shadow,
        8,
        TransportEventKind::DataFrameReceived,
    );
    assert_eq!(supervisor.observe_at(&frame, now).len(), 1);
    let disconnected = observation(
        "grvt",
        None,
        ConnectionRole::Shadow,
        8,
        TransportEventKind::Disconnected,
    );
    assert!(supervisor.observe_at(&disconnected, now).is_empty());
    assert!(
        supervisor.observe_at(&frame, now).is_empty(),
        "late parsed/audit frames from a disconnected generation must stay tombstoned"
    );
    connect(&mut supervisor, "grvt", ConnectionRole::Shadow, 9, now);
    let mut next = frame;
    next.generation = 9;
    assert_eq!(supervisor.observe_at(&next, now).len(), 1);
}

#[tokio::test(start_paused = true)]
async fn actual_25ms_maintenance_persists_stale_without_more_traffic() {
    let dir = tempfile::tempdir().unwrap();
    let observed = Arc::new(Mutex::new(Vec::new()));
    let observed_sub = Arc::clone(&observed);
    let ingress = Arc::new(
        IngressCoordinator::open(dir.path())
            .unwrap()
            .with_subscriber(move |_meta, payload| {
                observed_sub
                    .lock()
                    .unwrap()
                    .push(market_data::decode_semantic_decision(payload).unwrap());
            }),
    );
    let fatal = Arc::new(PublicFatalState::default());
    let supervisor = Arc::new(Mutex::new(FreshnessSupervisor::new(
        FreshnessConfig::default(),
    )));
    let (trust_tx, trust_rx) = mpsc::unbounded_channel::<SemanticTrustRequest>();
    let ingress_handle =
        spawn_semantic_trust_ingress(Arc::clone(&ingress), trust_rx, Arc::clone(&fatal));
    let now = tokio::time::Instant::now();
    let fresh = {
        let mut supervisor = supervisor.lock().unwrap();
        connect(
            &mut supervisor,
            "lighter_standard",
            ConnectionRole::Primary,
            21,
            now,
        );
        let frame = observation(
            "lighter_standard",
            Some("MU"),
            ConnectionRole::Primary,
            21,
            TransportEventKind::DataFrameReceived,
        );
        supervisor.observe_at(&frame, now).pop().unwrap()
    };
    assert!(
        submit_freshness_transition(
            Arc::clone(&supervisor),
            &trust_tx,
            Arc::clone(&fatal),
            fresh,
        )
        .await
    );
    let dispatch_tasks = FreshnessDispatchTasks::default();
    let maintenance = spawn_freshness_maintenance(
        Arc::clone(&supervisor),
        trust_tx.clone(),
        dispatch_tasks,
        Arc::clone(&fatal),
    );

    tokio::time::advance(Duration::from_millis(10_025)).await;
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    let decisions = observed.lock().unwrap().clone();
    assert_eq!(decisions.len(), 2);
    assert_eq!(
        decisions[0].kind,
        SemanticTrustDecisionKind::FeedBecameFresh
    );
    assert_eq!(
        decisions[1].kind,
        SemanticTrustDecisionKind::FeedBecameStale
    );
    assert!(!fatal.is_failed());
    maintenance.abort();
    drop(trust_tx);
    ingress_handle.abort();
}

async fn committed_fresh_supervisor() -> (Arc<Mutex<FreshnessSupervisor>>, tokio::time::Instant) {
    let now = tokio::time::Instant::now();
    let mut supervisor = FreshnessSupervisor::new(FreshnessConfig::default());
    connect(
        &mut supervisor,
        "lighter_standard",
        ConnectionRole::Primary,
        31,
        now,
    );
    let frame = observation(
        "lighter_standard",
        Some("SNDK"),
        ConnectionRole::Primary,
        31,
        TransportEventKind::DataFrameReceived,
    );
    let fresh = supervisor.observe_at(&frame, now).pop().unwrap();
    assert!(supervisor.acknowledge_durable(&fresh).is_empty());
    (Arc::new(Mutex::new(supervisor)), now)
}

#[tokio::test(start_paused = true)]
async fn maintenance_ingress_error_is_fatal_and_retains_pending_edge() {
    let (supervisor, _) = committed_fresh_supervisor().await;
    let fatal = Arc::new(PublicFatalState::default());
    let (trust_tx, mut trust_rx) = mpsc::unbounded_channel::<SemanticTrustRequest>();
    tokio::spawn(async move {
        let request = trust_rx.recv().await.unwrap();
        request
            .ack
            .unwrap()
            .send(Err(market_data::IngressError::Poisoned))
            .ok();
    });
    let dispatch_tasks = FreshnessDispatchTasks::default();
    let maintenance = spawn_freshness_maintenance(
        Arc::clone(&supervisor),
        trust_tx,
        dispatch_tasks,
        Arc::clone(&fatal),
    );
    tokio::time::advance(Duration::from_millis(525)).await;
    maintenance.await.unwrap();
    assert!(fatal.is_failed());
    assert!(fatal.diagnostic().unwrap().contains("ingress"));
    assert!(supervisor.lock().unwrap().pending_diagnostic().is_some());
}

#[tokio::test(start_paused = true)]
async fn maintenance_ack_cancellation_is_fatal_and_terminates() {
    let (supervisor, _) = committed_fresh_supervisor().await;
    let fatal = Arc::new(PublicFatalState::default());
    let (trust_tx, mut trust_rx) = mpsc::unbounded_channel::<SemanticTrustRequest>();
    tokio::spawn(async move {
        let request = trust_rx.recv().await.unwrap();
        drop(request.ack);
    });
    let dispatch_tasks = FreshnessDispatchTasks::default();
    let maintenance = spawn_freshness_maintenance(
        Arc::clone(&supervisor),
        trust_tx,
        dispatch_tasks,
        Arc::clone(&fatal),
    );
    tokio::time::advance(Duration::from_millis(525)).await;
    maintenance.await.unwrap();
    assert!(fatal.is_failed());
    assert!(fatal.diagnostic().unwrap().contains("ack"));
    assert!(supervisor.lock().unwrap().pending_diagnostic().is_some());
}

#[tokio::test(start_paused = true)]
async fn maintenance_channel_termination_is_fatal_and_retains_pending_edge() {
    let (supervisor, _) = committed_fresh_supervisor().await;
    let fatal = Arc::new(PublicFatalState::default());
    let (trust_tx, trust_rx) = mpsc::unbounded_channel::<SemanticTrustRequest>();
    drop(trust_rx);
    let dispatch_tasks = FreshnessDispatchTasks::default();
    let maintenance = spawn_freshness_maintenance(
        Arc::clone(&supervisor),
        trust_tx,
        dispatch_tasks,
        Arc::clone(&fatal),
    );
    tokio::time::advance(Duration::from_millis(525)).await;
    maintenance.await.unwrap();
    assert!(fatal.is_failed());
    assert!(fatal.diagnostic().unwrap().contains("channel"));
    assert!(supervisor.lock().unwrap().pending_diagnostic().is_some());
}

#[tokio::test]
async fn primary_bridge_ingress_failure_does_not_refresh_or_shadow_match() {
    let dir = tempfile::tempdir().unwrap();
    let ingress = Arc::new(IngressCoordinator::open(dir.path()).unwrap());
    let aliases = Arc::new(Mutex::new(CanonicalInstrumentAliases::default()));
    aliases
        .lock()
        .unwrap()
        .register("lighter_standard", "NVDA", "NVDA")
        .unwrap();
    let fatal = Arc::new(PublicFatalState::default());
    let freshness = Arc::new(Mutex::new(FreshnessSupervisor::new(
        FreshnessConfig::default(),
    )));
    connect(
        &mut freshness.lock().unwrap(),
        "lighter_standard",
        ConnectionRole::Primary,
        41,
        tokio::time::Instant::now(),
    );
    let (trust_tx, mut trust_rx) = mpsc::unbounded_channel::<SemanticTrustRequest>();
    let (audit, _consumer) = AuditProducer::bounded(16);
    let hub = ShadowMatchHub::new(
        Arc::new(audit),
        Instant::now(),
        Some(trust_tx),
        Arc::new(Mutex::new(TrustEmitState::default())),
        freshness,
        FreshnessDispatchTasks::default(),
        Arc::clone(&fatal),
    );
    let actor = spawn_book_actor(
        VenueInstrumentId::new(InstrumentRegistry::venue_id("lighter_standard"), "NVDA"),
        book_actor_config(SequenceMode::Single, 3),
        venue_api::SingleSequenceContinuity,
    );
    let (tx, rx) = mpsc::channel(1);
    let bridge = spawn_book_bridge(
        "lighter_standard".into(),
        "NVDA".into(),
        "NVDA".into(),
        aliases,
        rx,
        Arc::clone(&ingress),
        actor,
        Some(hub.clone()),
        Arc::clone(&fatal),
    );
    let mut invalid = book(41);
    match &mut invalid {
        BookWireMsg::Snapshot(snapshot) => {
            snapshot.transport.parse_done_monotonic_ns = Some(u64::MAX as u128)
        }
        BookWireMsg::Delta(_) => unreachable!(),
    }
    tx.send(invalid).await.unwrap();
    drop(tx);
    bridge.await.unwrap();

    assert_eq!(ingress.last_valid_seq(), IngestSeq::ZERO);
    assert_eq!(
        hub.last_primary_for("lighter_standard", "NVDA"),
        None,
        "failed raw ingress must not update shadow matcher primary state"
    );
    assert!(
        matches!(trust_rx.try_recv(), Err(mpsc::error::TryRecvError::Empty)),
        "failed raw ingress must not emit freshness or shadow trust"
    );
    assert!(
        fatal.is_failed(),
        "raw ingress failure must latch runtime fatal"
    );
    assert!(
        fatal
            .diagnostic()
            .unwrap_or_default()
            .contains("ingress book wire failed"),
        "fixture must fail inside durable ingress, after successful serialization"
    );
}
#[tokio::test]
async fn primary_bridge_actor_mailbox_failure_latches_fatal() {
    let dir = tempfile::tempdir().unwrap();
    let ingress = Arc::new(IngressCoordinator::open(dir.path()).unwrap());
    let aliases = Arc::new(Mutex::new(CanonicalInstrumentAliases::default()));
    aliases
        .lock()
        .unwrap()
        .register("lighter_standard", "NVDA", "NVDA")
        .unwrap();
    let fatal = Arc::new(PublicFatalState::default());
    let actor = spawn_book_actor(
        VenueInstrumentId::new(InstrumentRegistry::venue_id("lighter_standard"), "NVDA"),
        book_actor_config(SequenceMode::Single, 3),
        venue_api::SingleSequenceContinuity,
    );
    actor.shutdown();
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    let (tx, rx) = mpsc::channel(1);
    let bridge = spawn_book_bridge(
        "lighter_standard".into(),
        "NVDA".into(),
        "NVDA".into(),
        aliases,
        rx,
        Arc::clone(&ingress),
        actor,
        None,
        Arc::clone(&fatal),
    );
    tx.send(book(41)).await.unwrap();
    drop(tx);
    bridge.await.unwrap();

    assert_eq!(ingress.last_valid_seq(), IngestSeq(1));
    assert!(fatal.is_failed(), "closed actor mailbox must fail the run");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn planned_shutdown_with_inflight_primary_bridge_does_not_latch_actor_closed() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{mpsc as std_mpsc, Barrier};

    let dir = tempfile::tempdir().unwrap();
    let (entered_tx, entered_rx) = std_mpsc::sync_channel(1);
    let subscriber_barrier = Arc::new(Barrier::new(2));
    let bridge_barrier = Arc::clone(&subscriber_barrier);
    let ingress = Arc::new(
        IngressCoordinator::open(dir.path())
            .unwrap()
            .with_subscriber(move |_, _| {
                entered_tx.send(()).unwrap();
                bridge_barrier.wait();
            }),
    );
    let aliases = Arc::new(Mutex::new(CanonicalInstrumentAliases::default()));
    aliases
        .lock()
        .unwrap()
        .register("lighter_standard", "NVDA", "NVDA")
        .unwrap();
    let fatal = Arc::new(PublicFatalState::default());
    let actor = spawn_book_actor(
        VenueInstrumentId::new(InstrumentRegistry::venue_id("lighter_standard"), "NVDA"),
        book_actor_config(SequenceMode::Single, 3),
        venue_api::SingleSequenceContinuity,
    );
    let (tx, rx) = mpsc::channel(1);
    let bridge = spawn_book_bridge(
        "lighter_standard".into(),
        "NVDA".into(),
        "NVDA".into(),
        aliases,
        rx,
        ingress,
        actor.clone(),
        None,
        Arc::clone(&fatal),
    );
    tx.send(book(41)).await.unwrap();
    tokio::task::spawn_blocking(move || entered_rx.recv().unwrap())
        .await
        .unwrap();

    let (trust_tx, _trust_rx) = mpsc::unbounded_channel();
    let mut actors = HashMap::new();
    actors.insert("lighter_standard:NVDA".into(), actor.clone());
    let mut runtime = PublicRuntime {
        hl: adapter_hyperliquid::HyperliquidAdapter::fixture(HashMap::new(), None),
        lighter: adapter_lighter::LighterAdapter::fixture(HashMap::new(), None),
        grvt: adapter_grvt::GrvtAdapter::fixture(HashMap::new(), None),
        fx: test_live_fx(Arc::clone(&fatal)),
        actors,
        bridges: vec![bridge],
        summary: PublicInitSummary::default(),
        offline: true,
        audit_producer: None,
        audit_accumulator: Arc::new(Mutex::new(AuditWindowAccumulator::default())),
        audit_start: Instant::now(),
        trust_tx,
        trust_state: Arc::new(Mutex::new(TrustEmitState::default())),
        audit_drain: None,
        audit_stop: None,
        audit_recovery_enabled: Some(Arc::new(AtomicBool::new(true))),
        freshness_maintenance: None,
        freshness_dispatch: FreshnessDispatchTasks::default(),
        semantic_ingress: None,
        fatal: Arc::clone(&fatal),
    };
    let shutdown = tokio::spawn(async move {
        runtime.shutdown_semantic_producers().await;
        runtime
    });

    let actor_closed_before_bridge_release = Arc::new(AtomicBool::new(false));
    let actor_closed = Arc::clone(&actor_closed_before_bridge_release);
    let probe_barrier = Arc::clone(&subscriber_barrier);
    let probe = tokio::spawn(async move {
        for _ in 0..128 {
            if actor.query().await.is_err() {
                actor_closed.store(true, Ordering::SeqCst);
                break;
            }
            tokio::task::yield_now().await;
        }
        tokio::task::spawn_blocking(move || probe_barrier.wait())
            .await
            .unwrap();
    });
    probe.await.unwrap();
    let _runtime = shutdown.await.unwrap();

    assert!(
        !actor_closed_before_bridge_release.load(Ordering::SeqCst),
        "actors must remain alive until producer bridges have stopped"
    );
    assert!(
        !fatal.is_failed(),
        "planned shutdown must not turn an in-flight primary bridge into actor-closed fatal: {:?}",
        fatal.diagnostic()
    );
}

#[tokio::test]
async fn shadow_hub_routes_real_generation_books_and_deduplicates_edges() {
    let dir = tempfile::tempdir().unwrap();
    let observed = Arc::new(Mutex::new(Vec::new()));
    let observed_sub = Arc::clone(&observed);
    let ingress = Arc::new(
        IngressCoordinator::open(dir.path())
            .unwrap()
            .with_subscriber(move |_meta, payload| {
                observed_sub
                    .lock()
                    .unwrap()
                    .push(market_data::decode_semantic_decision(payload).unwrap());
            }),
    );
    let fatal = Arc::new(PublicFatalState::default());
    let supervisor = Arc::new(Mutex::new(FreshnessSupervisor::new(
        FreshnessConfig::default(),
    )));
    let now = tokio::time::Instant::now();
    {
        let mut guard = supervisor.lock().unwrap();
        connect(
            &mut guard,
            "lighter_standard",
            ConnectionRole::Primary,
            41,
            now,
        );
        connect(
            &mut guard,
            "lighter_standard",
            ConnectionRole::Shadow,
            73,
            now,
        );
    }
    let (trust_tx, trust_rx) = mpsc::unbounded_channel::<SemanticTrustRequest>();
    let ingress_handle = spawn_semantic_trust_ingress(ingress, trust_rx, Arc::clone(&fatal));
    let dispatch_tasks = FreshnessDispatchTasks::default();
    let (audit, consumer) = AuditProducer::bounded(16);
    let hub = ShadowMatchHub::new(
        Arc::new(audit),
        std::time::Instant::now(),
        Some(trust_tx.clone()),
        Arc::new(Mutex::new(TrustEmitState::default())),
        supervisor,
        dispatch_tasks.clone(),
        Arc::clone(&fatal),
    );
    let primary = book(41);
    let shadow = book(73);
    hub.observe_wire(
        "lighter_standard",
        "NVDA",
        ConnectionRole::Primary,
        &primary,
    );
    hub.observe_wire("lighter_standard", "NVDA", ConnectionRole::Shadow, &shadow);
    hub.observe_wire(
        "lighter_standard",
        "NVDA",
        ConnectionRole::Primary,
        &primary,
    );
    hub.observe_wire("lighter_standard", "NVDA", ConnectionRole::Shadow, &shadow);
    let mut pending = dispatch_tasks.close_and_take();
    while let Some(result) = pending.join_next().await {
        result.expect("tracked shadow/freshness dispatch");
    }
    let decisions = observed.lock().unwrap().clone();
    assert_eq!(
        decisions
            .iter()
            .filter(|d| d.kind == SemanticTrustDecisionKind::FeedBecameFresh)
            .count(),
        2
    );
    assert_eq!(
        decisions
            .iter()
            .filter(|d| d.kind == SemanticTrustDecisionKind::ShadowMatched)
            .count(),
        1
    );
    assert!(decisions.iter().any(|d| {
        d.kind == SemanticTrustDecisionKind::FeedBecameFresh
            && d.role == ConnectionRole::Primary
            && d.generation == 41
    }));
    assert!(decisions.iter().any(|d| {
        d.kind == SemanticTrustDecisionKind::FeedBecameFresh
            && d.role == ConnectionRole::Shadow
            && d.generation == 73
    }));
    assert!(!fatal.is_failed());
    let store = TransportAuditStore::open(&paths::transport_audit_db(dir.path())).unwrap();
    consumer.drain_into_store(&store, 2_000, 2_000).unwrap();
    let rows = store.list_shadow_matches().unwrap();
    assert_eq!(rows.len(), 1);
    assert!(
        rows[0].row.semantic_ingest_seq.is_some_and(|seq| seq > 0),
        "authoritative WS shadow row must reference its durable semantic decision"
    );
    drop(trust_tx);
    ingress_handle.abort();
}

#[tokio::test]
async fn shadow_semantic_ingress_failure_is_fatal_and_writes_no_authoritative_row() {
    let dir = tempfile::tempdir().unwrap();
    let fatal = Arc::new(PublicFatalState::default());
    let (trust_tx, mut trust_rx) = mpsc::unbounded_channel::<SemanticTrustRequest>();
    let (audit, consumer) = AuditProducer::bounded(16);
    let dispatch_tasks = FreshnessDispatchTasks::default();
    let hub = ShadowMatchHub::new(
        Arc::new(audit),
        Instant::now(),
        Some(trust_tx),
        Arc::new(Mutex::new(TrustEmitState::default())),
        Arc::new(Mutex::new(FreshnessSupervisor::new(
            FreshnessConfig::default(),
        ))),
        dispatch_tasks.clone(),
        Arc::clone(&fatal),
    );

    hub.observe_wire(
        "lighter_standard",
        "NVDA",
        ConnectionRole::Primary,
        &book(41),
    );
    hub.observe_wire(
        "lighter_standard",
        "NVDA",
        ConnectionRole::Shadow,
        &book(73),
    );
    let request = loop {
        let request = trust_rx.recv().await.expect("shadow semantic request");
        if request.decision.kind == SemanticTrustDecisionKind::ShadowMatched {
            break request;
        }
    };
    request
        .ack
        .expect("shadow semantic request must require durable ack")
        .send(Err(market_data::IngressError::Poisoned))
        .unwrap();
    let mut pending = dispatch_tasks.close_and_take();
    while let Some(result) = pending.join_next().await {
        result.expect("tracked failed shadow dispatch");
    }

    let store = TransportAuditStore::open(&paths::transport_audit_db(dir.path())).unwrap();
    consumer.drain_into_store(&store, 2_000, 2_000).unwrap();
    assert_eq!(store.count_shadow_matches().unwrap(), 0);
    assert!(fatal.is_failed());
}

fn pending_shutdown_freshness() -> (Arc<Mutex<FreshnessSupervisor>>, SemanticTrustDecision) {
    let now = tokio::time::Instant::now();
    let mut supervisor = FreshnessSupervisor::new(FreshnessConfig::default());
    connect(
        &mut supervisor,
        "lighter_standard",
        ConnectionRole::Primary,
        91,
        now,
    );
    let frame = observation(
        "lighter_standard",
        Some("NVDA"),
        ConnectionRole::Primary,
        91,
        TransportEventKind::DataFrameReceived,
    );
    let decision = supervisor.observe_at(&frame, now).pop().unwrap();
    (Arc::new(Mutex::new(supervisor)), decision)
}

fn assigned_meta() -> AssignedMeta {
    AssignedMeta {
        ingest_seq: IngestSeq(1),
        receive_wall_time_utc_ns: 2,
        receive_monotonic_ns: 3,
    }
}

#[tokio::test(start_paused = true)]
async fn ordered_shutdown_waits_for_tracked_ack_beyond_one_yield() {
    let (supervisor, decision) = pending_shutdown_freshness();
    let fatal = Arc::new(PublicFatalState::default());
    let dispatch_tasks = FreshnessDispatchTasks::default();
    let (trust_tx, mut trust_rx) = mpsc::unbounded_channel::<SemanticTrustRequest>();
    dispatch_freshness_transition(
        &dispatch_tasks,
        Arc::clone(&supervisor),
        trust_tx,
        Arc::clone(&fatal),
        decision,
    );
    let semantic = tokio::spawn(async move {
        let request = trust_rx.recv().await.unwrap();
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        request.ack.unwrap().send(Ok(assigned_meta())).unwrap();
    });
    let mut maintenance = None;
    let mut semantic = Some(semantic);

    shutdown_public_task_handles(
        &mut maintenance,
        &dispatch_tasks,
        &mut semantic,
        Arc::clone(&fatal),
        Duration::from_secs(1),
    )
    .await;

    assert!(!fatal.is_failed());
    assert!(supervisor.lock().unwrap().pending_diagnostic().is_none());
    let mut diagnostic = None;
    let mut reason = "duration";
    assert!(resolve_final_planned_stop(
        true,
        &mut diagnostic,
        fatal.diagnostic(),
        &mut reason,
    ));
}

#[tokio::test(start_paused = true)]
async fn ordered_shutdown_latches_late_ack_cancellation_after_multiple_yields() {
    let (supervisor, decision) = pending_shutdown_freshness();
    let fatal = Arc::new(PublicFatalState::default());
    let dispatch_tasks = FreshnessDispatchTasks::default();
    let (trust_tx, mut trust_rx) = mpsc::unbounded_channel::<SemanticTrustRequest>();
    dispatch_freshness_transition(
        &dispatch_tasks,
        supervisor,
        trust_tx,
        Arc::clone(&fatal),
        decision,
    );
    let semantic = tokio::spawn(async move {
        let request = trust_rx.recv().await.unwrap();
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        drop(request.ack);
    });
    let mut maintenance = None;
    let mut semantic = Some(semantic);

    shutdown_public_task_handles(
        &mut maintenance,
        &dispatch_tasks,
        &mut semantic,
        Arc::clone(&fatal),
        Duration::from_secs(1),
    )
    .await;

    assert!(fatal.diagnostic().unwrap().contains("ack cancelled"));
    let mut diagnostic = None;
    let mut reason = "duration";
    assert!(!resolve_final_planned_stop(
        true,
        &mut diagnostic,
        fatal.diagnostic(),
        &mut reason,
    ));
    assert_eq!(reason, "fatal-semantic-trust");
}

#[tokio::test(start_paused = true)]
async fn ordered_shutdown_timeout_latches_fatal_before_planned_status() {
    let (supervisor, decision) = pending_shutdown_freshness();
    let fatal = Arc::new(PublicFatalState::default());
    let dispatch_tasks = FreshnessDispatchTasks::default();
    let (trust_tx, mut trust_rx) = mpsc::unbounded_channel::<SemanticTrustRequest>();
    dispatch_freshness_transition(
        &dispatch_tasks,
        supervisor,
        trust_tx,
        Arc::clone(&fatal),
        decision,
    );
    let semantic = tokio::spawn(async move {
        let _request = trust_rx.recv().await.unwrap();
        std::future::pending::<()>().await;
    });
    let mut maintenance = None;
    let mut semantic = Some(semantic);

    shutdown_public_task_handles(
        &mut maintenance,
        &dispatch_tasks,
        &mut semantic,
        Arc::clone(&fatal),
        Duration::from_millis(100),
    )
    .await;

    assert!(fatal
        .diagnostic()
        .unwrap()
        .contains("dispatch join timed out"));
    let mut diagnostic = None;
    let mut reason = "duration";
    assert!(!resolve_final_planned_stop(
        true,
        &mut diagnostic,
        fatal.diagnostic(),
        &mut reason,
    ));
}

#[tokio::test(start_paused = true)]
async fn ordered_shutdown_drains_inflight_maintenance_ack_before_semantic_stop() {
    let (supervisor, _) = committed_fresh_supervisor().await;
    let fatal = Arc::new(PublicFatalState::default());
    let dispatch_tasks = FreshnessDispatchTasks::default();
    let (trust_tx, mut trust_rx) = mpsc::unbounded_channel::<SemanticTrustRequest>();
    let maintenance = spawn_freshness_maintenance(
        Arc::clone(&supervisor),
        trust_tx,
        dispatch_tasks.clone(),
        Arc::clone(&fatal),
    );
    let (received_tx, received_rx) = oneshot::channel();
    let semantic = tokio::spawn(async move {
        let request = trust_rx.recv().await.unwrap();
        received_tx.send(()).unwrap();
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        request.ack.unwrap().send(Ok(assigned_meta())).unwrap();
    });

    tokio::time::advance(Duration::from_millis(525)).await;
    received_rx.await.unwrap();
    let mut maintenance = Some(maintenance);
    let mut semantic = Some(semantic);
    shutdown_public_task_handles(
        &mut maintenance,
        &dispatch_tasks,
        &mut semantic,
        Arc::clone(&fatal),
        Duration::from_secs(1),
    )
    .await;

    assert!(!fatal.is_failed());
    assert!(supervisor.lock().unwrap().pending_diagnostic().is_none());
    assert!(maintenance.is_none());
    assert!(semantic.is_none());
}

#[test]
fn final_planned_status_rechecks_a_late_fatal_immediately() {
    let mut diagnostic = None;
    let mut reason = "duration";
    assert!(!resolve_final_planned_stop(
        true,
        &mut diagnostic,
        Some("late shutdown failure".into()),
        &mut reason,
    ));
    assert_eq!(diagnostic.as_deref(), Some("late shutdown failure"));
    assert_eq!(reason, "fatal-semantic-trust");
}
