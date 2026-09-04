use super::*;
use instrument_registry::load_registry_from_dir;
use std::path::PathBuf;

fn workspace_config() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../config")
}

#[test]
fn parse_duration_units() {
    assert_eq!(parse_duration_arg("10m").unwrap(), Duration::from_secs(600));
    assert_eq!(parse_duration_arg("30s").unwrap(), Duration::from_secs(30));
    assert_eq!(parse_duration_arg("1h").unwrap(), Duration::from_secs(3600));
    assert_eq!(parse_duration_arg("45").unwrap(), Duration::from_secs(45));
    assert!(parse_duration_arg("0s").is_err());
    assert!(parse_duration_arg("").is_err());
}

#[test]
fn construction_graph_has_three_core_adapters_and_fx() {
    let reg = load_registry_from_dir(&workspace_config()).expect("registry");
    let g = PublicConstructionGraph::from_registry(&reg, true);
    g.assert_public_invariants().expect("invariants");
    assert_eq!(g.core_adapters, CORE_VENUE_CODES);
    assert!(g.fx_configured);
    assert_eq!(g.fx_provider, reference_fx::KRAKEN_PROVIDER_VERSION);
    assert_eq!(g.execution_port, "NullExecution");
    assert!(!g.extended_is_core_pair);
    assert_eq!(g.enabled_pair_count, 3);
    assert!(g.candidate_venues.contains(&"extended_direct"));
    assert!(!g.planned_instruments.is_empty());
}

#[test]
fn m0_public_universe_is_the_exact_acceptance_six() {
    assert_eq!(M0_TICKERS, ["NVDA", "TSLA", "CRCL", "HOOD", "MU", "SNDK"]);
    assert!(!M0_TICKERS.contains(&"MSFT"));
}

#[test]
fn core_pairs_match_prompt() {
    for (a, b) in CORE_PAIRS {
        assert!(CORE_VENUE_CODES.contains(&a));
        assert!(CORE_VENUE_CODES.contains(&b));
        assert_ne!(a, "extended_direct");
        assert_ne!(b, "extended_direct");
    }
}

#[test]
fn assign_seq_updates_snapshot_and_delta() {
    use core_domain::VenueId;
    use venue_api::SnapshotMsg;
    let snap = BookWireMsg::Snapshot(SnapshotMsg {
        instrument: VenueInstrumentId::new(VenueId::from_str("hyperliquid_xyz"), "xyz:NVDA"),
        ingest_seq: IngestSeq::ZERO,
        cursor: SequenceCursor::FullSnapshotNoSequence,
        bids: vec![],
        asks: vec![],
        source_event_time_ns: Some(1),
        client_receive_time_ns: 2,
        schema_version: 1,
        transport: Default::default(),
    });
    let assigned = assign_ingest_seq(snap, IngestSeq(42));
    match assigned {
        BookWireMsg::Snapshot(s) => assert_eq!(s.ingest_seq, IngestSeq(42)),
        _ => panic!("expected snapshot"),
    }
}

#[test]
fn resolve_symbol_prefers_concrete_without_discovery() {
    let r = resolve_native_symbol("xyz:NVDA", "NVDA", false, &[]);
    assert_eq!(r.as_deref(), Some("xyz:NVDA"));
    let r2 = resolve_native_symbol("PLACEHOLDER:NVDA", "NVDA", true, &[]);
    assert!(r2.is_none());
}

#[test]
fn resolve_symbol_from_discovery_base() {
    let discovered = vec![VenueInstrumentMeta {
        id: VenueInstrumentId::new(InstrumentRegistry::venue_id("lighter_standard"), "12345"),
        base: "NVDA".into(),
        quote: "USDC".into(),
        contract_multiplier: rust_decimal::Decimal::ONE,
        tick_size: rust_decimal::Decimal::new(1, 2),
        lot_size: rust_decimal::Decimal::new(1, 3),
    }];
    let r = resolve_native_symbol("PLACEHOLDER:NVDA", "NVDA", true, &discovered);
    assert_eq!(r.as_deref(), Some("12345"));
}

#[test]
fn runtime_discovery_rejects_substring_and_duplicate_exact_base_matches() {
    let instrument = |native: &str, base: &str| VenueInstrumentMeta {
        id: VenueInstrumentId::new(InstrumentRegistry::venue_id("grvt"), native),
        base: base.into(),
        quote: "USDT".into(),
        contract_multiplier: rust_decimal::Decimal::ONE,
        tick_size: rust_decimal::Decimal::new(1, 2),
        lot_size: rust_decimal::Decimal::new(1, 3),
    };

    let substring_only = vec![instrument("SMU_USDT_Perp", "SMU")];
    assert_eq!(
        resolve_native_symbol("PLACEHOLDER:MU", "MU", true, &substring_only),
        None,
        "native-symbol substring must not stand in for exact discovered base"
    );

    let duplicate_exact = vec![
        instrument("MU_USDT_Perp", "MU"),
        instrument("MU_USDC_Perp", "mu"),
    ];
    assert_eq!(
        resolve_native_symbol("PLACEHOLDER:MU", "MU", true, &duplicate_exact),
        None,
        "runtime discovery must fail closed unless exact base is unique"
    );
}

#[tokio::test]
async fn offline_constructs_three_adapters_fx_and_actors() {
    let reg = load_registry_from_dir(&workspace_config()).expect("registry");
    let offline = construct_offline_public_components(&workspace_config(), &reg).expect("offline");
    assert_eq!(offline.core_adapter_codes.len(), 3);
    assert!(offline.fx_is_fixture);
    // Fixture adapters do not enable continuous WS.
    assert!(!offline.hl_ws_enabled);
    assert!(!offline.lighter_ws_enabled);
    assert!(!offline.grvt_ws_enabled);
    assert!(offline.actors_spawned >= 3 * 6);
    offline
        .graph
        .assert_public_invariants()
        .expect("graph invariants");
}

#[test]
fn instrumentless_lifecycle_bypasses_poisoned_alias_registry() {
    let aliases = Arc::new(Mutex::new(CanonicalInstrumentAliases::default()));
    let poison_target = Arc::clone(&aliases);
    assert!(std::thread::spawn(move || {
        let _guard = poison_target.lock().unwrap();
        panic!("poison alias registry for regression coverage");
    })
    .join()
    .is_err());

    let lifecycle = TransportObservation {
        venue_code: "lighter_standard".into(),
        instrument: None,
        connection_id: "lighter-primary-1".into(),
        role: ConnectionRole::Primary,
        generation: 7,
        kind: TransportEventKind::Connected,
        source_event_time_ns: None,
        cursor: None,
        receive: None,
        parse_done_monotonic_ns: None,
        raw_len: None,
        raw_blake3: None,
        detail_code: None,
    };
    assert_eq!(
        normalize_transport_observation(aliases.as_ref(), &lifecycle),
        Some(lifecycle.clone())
    );

    let mut instrumented = lifecycle;
    instrumented.instrument = Some("101".into());
    instrumented.kind = TransportEventKind::DataFrameReceived;
    assert_eq!(
        normalize_transport_observation(aliases.as_ref(), &instrumented),
        None,
        "instrument-bearing observations must fail closed after alias lock poisoning"
    );
}

fn matched_outcome(primary_generation: u64, shadow_generation: u64) -> MatchOutcome {
    MatchOutcome {
        venue_code: "grvt".into(),
        instrument: "NVDA".into(),
        match_kind: MatchKind::Matched,
        primary_generation,
        shadow_generation,
        primary_hash: Some([1; 32]),
        shadow_hash: Some([1; 32]),
        primary_cursor: None,
        shadow_cursor: None,
        window_start_mono_ns: Some(1),
        window_end_mono_ns: Some(2),
        source_event_time_ns: Some(3),
    }
}

#[test]
fn same_shadow_outcome_reemits_for_a_new_generation_pair() {
    let mut state = TrustEmitState::default();
    let gen1 = state.map_shadow(&matched_outcome(1, 1)).expect("gen1 edge");
    assert_eq!(gen1.generation, 1);
    assert_eq!(gen1.peer_generation, Some(1));
    assert!(state.map_shadow(&matched_outcome(1, 1)).is_none());

    let gen2 = state.map_shadow(&matched_outcome(2, 2)).expect("gen2 edge");
    assert_eq!(gen2.generation, 2);
    assert_eq!(gen2.peer_generation, Some(2));
}

fn freshness_observation(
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
fn freshness_supervisor_loads_fail_closed_ws_continuity_timeout() {
    let defaults = FreshnessConfig::default();
    assert_eq!(defaults.inbound_activity_timeout(), Duration::from_secs(10));

    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("transport_audit.toml"),
        "[ws_continuity]\ninbound_activity_timeout_ms = 0\n",
    )
    .unwrap();
    let loaded = load_transport_audit_runtime_config(dir.path())
        .unwrap()
        .freshness;
    assert_eq!(loaded.inbound_activity_timeout(), Duration::from_secs(10));

    std::fs::write(
        dir.path().join("transport_audit.toml"),
        "[ws_continuity]\ninbound_activity_timeout_ms = 12345\n",
    )
    .unwrap();
    let loaded = load_transport_audit_runtime_config(dir.path())
        .unwrap()
        .freshness;
    assert_eq!(
        loaded.inbound_activity_timeout(),
        Duration::from_millis(12_345)
    );
}

#[test]
fn freshness_supervisor_uses_only_exact_usable_book_frames() {
    let start = tokio::time::Instant::now();
    let mut supervisor = FreshnessSupervisor::new(FreshnessConfig::default());
    let connected = freshness_observation(
        "hyperliquid_xyz",
        None,
        ConnectionRole::Primary,
        3,
        TransportEventKind::Connected,
    );
    assert!(supervisor.observe_at(&connected, start).is_empty());
    let raw_frame = freshness_observation(
        "hyperliquid_xyz",
        None,
        ConnectionRole::Primary,
        3,
        TransportEventKind::DataFrameReceived,
    );
    assert!(supervisor.observe_at(&raw_frame, start).is_empty());

    let fresh = supervisor.observe_usable_frame_at(
        "hyperliquid_xyz",
        "NVDA",
        ConnectionRole::Primary,
        3,
        "hl-primary-3",
        start,
    );
    assert_eq!(fresh.len(), 1);
    assert_eq!(fresh[0].kind, SemanticTrustDecisionKind::FeedBecameFresh);
    assert_eq!(fresh[0].instrument, "NVDA");
    assert_eq!(fresh[0].generation, 3);
}

#[test]
fn freshness_supervisor_edges_refresh_deadline_and_recover_after_stale() {
    let start = tokio::time::Instant::now();
    let mut supervisor = FreshnessSupervisor::new(FreshnessConfig::default());
    let connected = freshness_observation(
        "lighter_standard",
        None,
        ConnectionRole::Primary,
        7,
        TransportEventKind::Connected,
    );
    assert!(supervisor.observe_at(&connected, start).is_empty());
    let frame = freshness_observation(
        "lighter_standard",
        Some("NVDA"),
        ConnectionRole::Primary,
        7,
        TransportEventKind::DataFrameReceived,
    );
    let first = supervisor.observe_at(&frame, start);
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].kind, SemanticTrustDecisionKind::FeedBecameFresh);
    assert!(supervisor.acknowledge_durable(&first[0]).is_empty());
    assert!(supervisor
        .observe_at(&frame, start + Duration::from_millis(200))
        .is_empty());
    assert!(supervisor
        .collect_stale_at(start + Duration::from_millis(10_199))
        .is_empty());
    let stale = supervisor.collect_stale_at(start + Duration::from_millis(10_200));
    assert_eq!(stale.len(), 1);
    assert_eq!(stale[0].kind, SemanticTrustDecisionKind::FeedBecameStale);
    assert_eq!(stale[0].instrument, "NVDA");
    assert_eq!(stale[0].role, ConnectionRole::Primary);
    assert_eq!(stale[0].generation, 7);
    assert!(supervisor
        .collect_stale_at(start + Duration::from_secs(12))
        .is_empty());
    let recovered = supervisor.observe_at(&frame, start + Duration::from_secs(12));
    assert!(recovered.is_empty());
    let recovered = supervisor.acknowledge_durable(&stale[0]);
    assert_eq!(recovered.len(), 1);
    assert_eq!(
        recovered[0].kind,
        SemanticTrustDecisionKind::FeedBecameFresh
    );
}

#[test]
fn freshness_supervisor_uses_inbound_lane_activity_for_ten_second_timeout() {
    let start = tokio::time::Instant::now();
    let mut supervisor = FreshnessSupervisor::new(FreshnessConfig::default());
    let connected = freshness_observation(
        "lighter_standard",
        None,
        ConnectionRole::Primary,
        7,
        TransportEventKind::Connected,
    );
    assert!(supervisor.observe_at(&connected, start).is_empty());
    let frame = freshness_observation(
        "lighter_standard",
        Some("NVDA"),
        ConnectionRole::Primary,
        7,
        TransportEventKind::DataFrameReceived,
    );
    let fresh = supervisor.observe_at(&frame, start);
    assert_eq!(fresh.len(), 1);
    assert!(supervisor.acknowledge_durable(&fresh[0]).is_empty());

    let pong = freshness_observation(
        "lighter_standard",
        None,
        ConnectionRole::Primary,
        7,
        TransportEventKind::ProtocolPongReceived,
    );
    assert!(supervisor
        .observe_at(&pong, start + Duration::from_secs(5))
        .is_empty());
    assert!(supervisor
        .collect_stale_at(start + Duration::from_secs(14))
        .is_empty());

    let stale = supervisor.collect_stale_at(start + Duration::from_secs(15));
    assert_eq!(stale.len(), 1);
    assert_eq!(stale[0].kind, SemanticTrustDecisionKind::FeedBecameStale);
    assert_eq!(stale[0].instrument, "NVDA");
    assert_eq!(stale[0].role, ConnectionRole::Primary);
}

#[test]
fn trust_emit_state_does_not_own_freshness_transitions() {
    let mut state = TrustEmitState::default();
    let frame = freshness_observation(
        "hyperliquid_xyz",
        Some("MU"),
        ConnectionRole::Primary,
        9,
        TransportEventKind::DataFrameReceived,
    );
    let decisions = state.map_observation(&frame);
    assert!(decisions
        .iter()
        .all(|d| d.kind != SemanticTrustDecisionKind::FeedBecameFresh));
    assert!(decisions
        .iter()
        .any(|d| d.kind == SemanticTrustDecisionKind::FirstSnapshotAccepted));
}

#[test]
fn parse_rejection_breaks_feed_continuity() {
    let mut state = TrustEmitState::default();
    let rejection = freshness_observation(
        "hyperliquid_xyz",
        Some("NVDA"),
        ConnectionRole::Primary,
        9,
        TransportEventKind::ParseRejected,
    );
    let decisions = state.map_observation(&rejection);
    assert!(decisions
        .iter()
        .any(|d| d.kind == SemanticTrustDecisionKind::ContinuityBroken));
}

#[test]
fn freshness_supervisor_invalidates_old_generation_rebuild_and_disconnect() {
    let start = tokio::time::Instant::now();
    let mut supervisor = FreshnessSupervisor::new(FreshnessConfig::default());
    let gen1_connected = freshness_observation(
        "grvt",
        None,
        ConnectionRole::Shadow,
        1,
        TransportEventKind::Connected,
    );
    assert!(supervisor.observe_at(&gen1_connected, start).is_empty());
    let gen1 = freshness_observation(
        "grvt",
        Some("TSLA"),
        ConnectionRole::Shadow,
        1,
        TransportEventKind::DataFrameReceived,
    );
    assert_eq!(supervisor.observe_at(&gen1, start).len(), 1);

    let gen2_connected = freshness_observation(
        "grvt",
        None,
        ConnectionRole::Shadow,
        2,
        TransportEventKind::Connected,
    );
    assert!(supervisor
        .observe_at(&gen2_connected, start + Duration::from_millis(10))
        .is_empty());
    assert!(supervisor
        .collect_stale_at(start + Duration::from_secs(1))
        .is_empty());
    assert!(supervisor
        .observe_at(&gen1, start + Duration::from_secs(2))
        .is_empty());

    let mut gen2 = gen1.clone();
    gen2.generation = 2;
    assert_eq!(
        supervisor
            .observe_at(&gen2, start + Duration::from_secs(3))
            .len(),
        1
    );
    let gap = freshness_observation(
        "grvt",
        Some("TSLA"),
        ConnectionRole::Shadow,
        2,
        TransportEventKind::SequenceGap,
    );
    assert!(supervisor
        .observe_at(&gap, start + Duration::from_millis(3_100))
        .is_empty());
    assert!(supervisor
        .collect_stale_at(start + Duration::from_secs(4))
        .is_empty());
    assert_eq!(
        supervisor
            .observe_at(&gen2, start + Duration::from_secs(5))
            .len(),
        1
    );

    let disconnect = freshness_observation(
        "grvt",
        None,
        ConnectionRole::Shadow,
        2,
        TransportEventKind::Disconnected,
    );
    assert!(supervisor
        .observe_at(&disconnect, start + Duration::from_millis(5_100))
        .is_empty());
    assert!(supervisor
        .collect_stale_at(start + Duration::from_secs(6))
        .is_empty());

    let unknown = freshness_observation(
        "grvt",
        Some("NVDA_USDT_Perp"),
        ConnectionRole::Primary,
        3,
        TransportEventKind::DataFrameReceived,
    );
    assert!(supervisor.observe_at(&unknown, start).is_empty());
}

#[test]
fn freshness_supervisor_stale_transition_is_lane_scoped() {
    let start = tokio::time::Instant::now();
    let mut supervisor = FreshnessSupervisor::new(FreshnessConfig::default());
    let primary_connected = freshness_observation(
        "lighter_standard",
        None,
        ConnectionRole::Primary,
        4,
        TransportEventKind::Connected,
    );
    let shadow_connected = freshness_observation(
        "lighter_standard",
        None,
        ConnectionRole::Shadow,
        4,
        TransportEventKind::Connected,
    );
    assert!(supervisor.observe_at(&primary_connected, start).is_empty());
    assert!(supervisor.observe_at(&shadow_connected, start).is_empty());
    let nvda = freshness_observation(
        "lighter_standard",
        Some("NVDA"),
        ConnectionRole::Primary,
        4,
        TransportEventKind::DataFrameReceived,
    );
    let tsla = freshness_observation(
        "lighter_standard",
        Some("TSLA"),
        ConnectionRole::Primary,
        4,
        TransportEventKind::DataFrameReceived,
    );
    let shadow_nvda = freshness_observation(
        "lighter_standard",
        Some("NVDA"),
        ConnectionRole::Shadow,
        4,
        TransportEventKind::DataFrameReceived,
    );
    let nvda_fresh = supervisor.observe_at(&nvda, start);
    let tsla_fresh = supervisor.observe_at(&tsla, start);
    let shadow_fresh = supervisor.observe_at(&shadow_nvda, start);
    assert_eq!(nvda_fresh.len(), 1);
    assert_eq!(tsla_fresh.len(), 1);
    assert_eq!(shadow_fresh.len(), 1);
    assert!(supervisor.acknowledge_durable(&nvda_fresh[0]).is_empty());
    assert!(supervisor.acknowledge_durable(&tsla_fresh[0]).is_empty());
    assert!(supervisor.acknowledge_durable(&shadow_fresh[0]).is_empty());
    assert!(supervisor
        .observe_at(&tsla, start + Duration::from_millis(300))
        .is_empty());
    assert!(supervisor
        .observe_at(&shadow_nvda, start + Duration::from_millis(300))
        .is_empty());

    let shadow_pong = freshness_observation(
        "lighter_standard",
        None,
        ConnectionRole::Shadow,
        4,
        TransportEventKind::ProtocolPongReceived,
    );
    assert!(supervisor
        .observe_at(&shadow_pong, start + Duration::from_secs(5))
        .is_empty());

    assert!(supervisor
        .collect_stale_at(start + Duration::from_millis(10_299))
        .is_empty());
    let stale = supervisor.collect_stale_at(start + Duration::from_millis(10_300));
    assert_eq!(stale.len(), 2);
    assert!(stale
        .iter()
        .any(|d| d.instrument == "NVDA" && d.role == ConnectionRole::Primary));
    assert!(stale
        .iter()
        .any(|d| d.instrument == "TSLA" && d.role == ConnectionRole::Primary));
    assert!(supervisor
        .collect_stale_at(start + Duration::from_millis(14_999))
        .is_empty());
    let shadow_stale = supervisor.collect_stale_at(start + Duration::from_secs(15));
    assert_eq!(shadow_stale.len(), 1);
    assert_eq!(shadow_stale[0].instrument, "NVDA");
    assert_eq!(shadow_stale[0].role, ConnectionRole::Shadow);
}

#[test]
fn trust_emit_state_prunes_old_generations_per_venue_role_lane() {
    let mut state = TrustEmitState::default();
    for generation in 1..=2_000 {
        for instrument in ["NVDA", "TSLA"] {
            for kind in [
                TransportEventKind::Connected,
                TransportEventKind::SubscribeAck,
                TransportEventKind::DataFrameReceived,
                TransportEventKind::SequenceGap,
            ] {
                let obs = freshness_observation(
                    "grvt",
                    Some(instrument),
                    ConnectionRole::Primary,
                    generation,
                    kind,
                );
                let _ = state.map_observation(&obs);
            }
        }
    }

    let (lanes, connected, acked, first_snap, rebuild_pending) = state.edge_state_sizes();
    assert_eq!(lanes, 1);
    assert!(connected <= 2 && acked <= 2 && first_snap <= 2 && rebuild_pending <= 2);

    let stale = freshness_observation(
        "grvt",
        Some("NVDA"),
        ConnectionRole::Primary,
        1,
        TransportEventKind::Connected,
    );
    assert!(state.map_observation(&stale).is_empty());
}

#[test]
fn early_connection_lifecycle_advances_generation_before_late_old_events() {
    for early_kind in [
        TransportEventKind::ReconnectScheduled,
        TransportEventKind::ConnectStarted,
    ] {
        let mut state = TrustEmitState::default();
        for kind in [
            TransportEventKind::Connected,
            TransportEventKind::SubscribeAck,
            TransportEventKind::DataFrameReceived,
            TransportEventKind::SequenceGap,
        ] {
            let old = freshness_observation("grvt", Some("NVDA"), ConnectionRole::Primary, 7, kind);
            let _ = state.map_observation(&old);
        }

        let new_lifecycle =
            freshness_observation("grvt", None, ConnectionRole::Primary, 8, early_kind);
        assert!(state.map_observation(&new_lifecycle).is_empty());
        assert_eq!(state.edge_state_sizes(), (1, 0, 0, 0, 0));

        for late_kind in [
            TransportEventKind::DataFrameReceived,
            TransportEventKind::Disconnected,
        ] {
            let late_old =
                freshness_observation("grvt", Some("NVDA"), ConnectionRole::Primary, 7, late_kind);
            assert!(state.map_observation(&late_old).is_empty());
        }

        let connected = freshness_observation(
            "grvt",
            Some("NVDA"),
            ConnectionRole::Primary,
            8,
            TransportEventKind::Connected,
        );
        assert_eq!(state.map_observation(&connected).len(), 1);
        assert!(state.map_observation(&connected).is_empty());
    }
}

#[test]
fn instrumentless_disconnect_rearms_only_its_exact_lane_generation() {
    let mut state = TrustEmitState::default();
    for (venue, role) in [
        ("grvt", ConnectionRole::Primary),
        ("grvt", ConnectionRole::Shadow),
        ("lighter_standard", ConnectionRole::Primary),
    ] {
        for instrument in ["NVDA", "TSLA"] {
            for kind in [
                TransportEventKind::Connected,
                TransportEventKind::SubscribeAck,
                TransportEventKind::DataFrameReceived,
            ] {
                let obs = freshness_observation(venue, Some(instrument), role, 7, kind);
                let _ = state.map_observation(&obs);
            }
        }
    }

    let disconnected = freshness_observation(
        "grvt",
        None,
        ConnectionRole::Primary,
        7,
        TransportEventKind::Disconnected,
    );
    assert_eq!(state.map_observation(&disconnected).len(), 1);
    assert!(state.map_observation(&disconnected).is_empty());

    for instrument in ["NVDA", "TSLA"] {
        let ack = freshness_observation(
            "grvt",
            Some(instrument),
            ConnectionRole::Primary,
            7,
            TransportEventKind::SubscribeAck,
        );
        assert_eq!(state.map_observation(&ack).len(), 1);

        for (venue, role) in [
            ("grvt", ConnectionRole::Shadow),
            ("lighter_standard", ConnectionRole::Primary),
        ] {
            let duplicate = freshness_observation(
                venue,
                Some(instrument),
                role,
                7,
                TransportEventKind::SubscribeAck,
            );
            assert!(state.map_observation(&duplicate).is_empty());
        }
    }

    let stale_disconnect = freshness_observation(
        "grvt",
        None,
        ConnectionRole::Primary,
        6,
        TransportEventKind::Disconnected,
    );
    assert!(state.map_observation(&stale_disconnect).is_empty());
}
