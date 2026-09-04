//! Online derived path: real v3-stamped books from two venues → stages 10–70
//! with non-empty real L2 normalization (V8 Task 6).

use std::sync::{Arc, Mutex};

use app_monitor::derived_worker::DerivedWorker;
use app_monitor::instrument_identity::CanonicalInstrumentAliases;
use app_monitor::public_path::source_meta_for_wire;
use core_domain::events::StageCode;
use core_domain::{BookSideLevel, IngestSeq, VenueId};
use market_data::{AssignedMeta, IngressCoordinator, RawInput, RAW_ENVELOPE_SCHEMA};
use opportunity_engine::{decode_stage_payload, NormalizationPayload};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use venue_api::{
    BookTransportMeta, BookWireMsg, DeltaMsg, SequenceCursor, SnapshotMsg, SocketReceiveStamp,
    VenueInstrumentId,
};

fn snapshot(venue: &str, symbol: &str, bid: &str, ask: &str, gen: u64) -> BookWireMsg {
    let bid_px: rust_decimal::Decimal = bid.parse().unwrap();
    let ask_px: rust_decimal::Decimal = ask.parse().unwrap();
    BookWireMsg::Snapshot(SnapshotMsg {
        instrument: VenueInstrumentId::new(VenueId::from_str(venue), symbol),
        ingest_seq: IngestSeq(0), // assigned by ingress
        cursor: SequenceCursor::Single { current: gen },
        bids: vec![
            BookSideLevel {
                unit_price_usd: bid_px,
                canonical_qty: dec!(50),
            },
            BookSideLevel {
                unit_price_usd: bid_px - dec!(0.10),
                canonical_qty: dec!(50),
            },
        ],
        asks: vec![
            BookSideLevel {
                unit_price_usd: ask_px,
                canonical_qty: dec!(50),
            },
            BookSideLevel {
                unit_price_usd: ask_px + dec!(0.10),
                canonical_qty: dec!(50),
            },
        ],
        source_event_time_ns: Some(1_700_000_000_000_000_000),
        client_receive_time_ns: 1_700_000_000_000_000_100,
        schema_version: 3,
        transport: BookTransportMeta {
            socket_receive: Some(SocketReceiveStamp {
                wall_utc_ns: 1_700_000_000_000_000_050,
                monotonic_ns: 1_000,
            }),
            parse_done_monotonic_ns: Some(2_000),
            generation: Some(gen),
            raw_blake3: Some([0xAB; 32]),
        },
    })
}

#[test]
fn two_venue_books_produce_online_stages_with_real_l2() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path();
    let derived_path = data.join("derived.db");

    let sequencer = opportunity_engine::DerivedEventSequencer::open(&derived_path).unwrap();
    let worker = Arc::new(Mutex::new(DerivedWorker::new_fixture(
        sequencer, "test-run", "test-fee", [0x11; 32], [0x22; 32],
    )));

    // Wire ingress → worker (same path as live main).
    let w = Arc::clone(&worker);
    let ingress = IngressCoordinator::open(data)
        .expect("open ingress")
        .with_subscriber(move |meta: AssignedMeta, payload: &[u8]| {
            if let Ok(mut g) = w.lock() {
                if let Err(e) = g.on_assigned(meta, payload) {
                    eprintln!("derived on_assigned error: {e:#}");
                }
            }
        });

    // Venue A (hyperliquid) — higher bids so SellA_BuyB has positive gross.
    let msg_a = snapshot("hyperliquid_xyz", "NVDA", "210.00", "210.20", 1);
    let payload_a = serde_json::to_vec(&msg_a).unwrap();
    let meta_a = futures_executor_block(ingress.ingest(RawInput {
        schema_version: RAW_ENVELOPE_SCHEMA,
        payload: payload_a,
        source: market_data::EventSourceMeta {
            venue: "hyperliquid_xyz".into(),
            instrument: "NVDA".into(),
            stream: "book_snapshot".into(),
            source_event_time_ns: Some(1_700_000_000_000_000_000),
            venue_cursor: "s:1".into(),
            adapter_schema_version: 3,
            socket_receive: Some(SocketReceiveStamp {
                wall_utc_ns: 1_700_000_000_000_000_050,
                monotonic_ns: 1_000,
            }),
            parse_done_monotonic_ns: Some(2_000),
            generation: Some(1),
            raw_blake3: Some([0xAB; 32]),
        },
    }));

    // Venue B (lighter) — lower asks.
    let msg_b = snapshot("lighter_standard", "NVDA", "208.00", "208.20", 2);
    let payload_b = serde_json::to_vec(&msg_b).unwrap();
    let meta_b = futures_executor_block(ingress.ingest(RawInput {
        schema_version: RAW_ENVELOPE_SCHEMA,
        payload: payload_b,
        source: market_data::EventSourceMeta {
            venue: "lighter_standard".into(),
            instrument: "NVDA".into(),
            stream: "book_snapshot".into(),
            source_event_time_ns: Some(1_700_000_000_000_000_200),
            venue_cursor: "s:2".into(),
            adapter_schema_version: 3,
            socket_receive: Some(SocketReceiveStamp {
                wall_utc_ns: 1_700_000_000_000_000_250,
                monotonic_ns: 3_000,
            }),
            parse_done_monotonic_ns: Some(4_000),
            generation: Some(2),
            raw_blake3: Some([0xCD; 32]),
        },
    }));

    assert!(meta_a.ingest_seq.0 >= 1);
    assert!(meta_b.ingest_seq.0 > meta_a.ingest_seq.0);

    let g = worker.lock().unwrap();
    assert!(
        g.roots_committed() >= 2,
        "expected ≥2 online roots, got {}",
        g.roots_committed()
    );
    assert!(
        g.stages_committed() >= 14,
        "expected ≥14 stage batches (2 roots × 7), got {}",
        g.stages_committed()
    );

    let store = g.sequencer().store();
    let total = store.count_all_events().unwrap();
    assert!(total > 0, "derived.db must be non-empty online");
    assert_eq!(store.count_all_batches().unwrap() % 7, 0);

    // Stage 30: at least one real L2 normalize (levels_used + Filled).
    let norms = store
        .list_events_for_stage(StageCode::Normalization.as_u16())
        .unwrap();
    assert!(
        !norms.is_empty(),
        "expected normalization events after two-venue books"
    );
    let mut filled_real = 0u32;
    for e in &norms {
        let p: NormalizationPayload = decode_stage_payload(&e.payload).unwrap();
        if p.levels_used && p.sizing_status == "Filled" {
            filled_real += 1;
            assert!(p.sell_vwap_usd.unwrap() > dec!(0));
            assert!(p.buy_vwap_usd.unwrap() > dec!(0));
            assert!(p.gross_entry_bps.is_some());
        }
    }
    assert!(
        filled_real > 0,
        "expected non-empty real L2 normalization (levels_used=true, Filled)"
    );

    // Stages 10–70 all present for the second root (full pipeline).
    for stage in [
        StageCode::VenueHealth,
        StageCode::BookState,
        StageCode::Normalization,
        StageCode::Opportunity,
        StageCode::Simulation,
        StageCode::Risk,
        StageCode::Reporting,
    ] {
        let n = store
            .count_events(meta_b.ingest_seq.0, stage.as_u16())
            .unwrap();
        // Venue/book may have events; scopes produce 30–70. At least batch exists.
        let _ = n;
        assert!(
            store
                .get_batch_manifest(meta_b.ingest_seq.0, stage.as_u16())
                .unwrap()
                .is_some(),
            "missing stage {} batch for root {}",
            stage.as_u16(),
            meta_b.ingest_seq.0
        );
    }

    println!(
        "online_derived ok roots={} stages={} events={} filled_l2={}",
        g.roots_committed(),
        g.stages_committed(),
        total,
        filled_real
    );
}

/// Drive a single async ingest on a current-thread runtime.
fn futures_executor_block(
    f: impl std::future::Future<Output = Result<AssignedMeta, market_data::IngressError>>,
) -> AssignedMeta {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(f)
        .expect("ingest")
}

#[test]
fn delta_merge_preserves_untouched_levels() {
    let dir = tempfile::tempdir().unwrap();
    let sequencer =
        opportunity_engine::DerivedEventSequencer::open(&dir.path().join("derived.db")).unwrap();
    let mut worker =
        DerivedWorker::new_fixture(sequencer, "test-run", "test-fee", [0x11; 32], [0x22; 32]);

    let snap = snapshot("lighter_standard", "NVDA", "208.00", "208.20", 1);
    worker
        .on_book_wire(1, "lighter_standard", &snap)
        .expect("snapshot root");
    let after_snap = worker
        .book_as_of("lighter_standard", "NVDA", 1)
        .expect("as-of after snap");
    assert_eq!(after_snap.bids.len(), 2);
    assert_eq!(after_snap.asks.len(), 2);

    // Delta: shrink top bid, delete second bid (qty 0), leave asks untouched.
    let bid_px: Decimal = "208.00".parse().unwrap();
    let bid2 = bid_px - dec!(0.10);
    let delta = BookWireMsg::Delta(DeltaMsg {
        instrument: VenueInstrumentId::new(VenueId::from_str("lighter_standard"), "NVDA"),
        ingest_seq: IngestSeq(0),
        cursor: SequenceCursor::Single { current: 2 },
        bids: vec![
            BookSideLevel {
                unit_price_usd: bid_px,
                canonical_qty: dec!(25),
            },
            BookSideLevel {
                unit_price_usd: bid2,
                canonical_qty: Decimal::ZERO,
            },
        ],
        asks: vec![],
        source_event_time_ns: Some(1_700_000_000_000_000_300),
        client_receive_time_ns: 1_700_000_000_000_000_400,
        schema_version: 3,
        transport: BookTransportMeta {
            generation: Some(1),
            socket_receive: None,
            parse_done_monotonic_ns: None,
            raw_blake3: None,
        },
    });
    worker
        .on_book_wire(2, "lighter_standard", &delta)
        .expect("delta root");
    let after = worker
        .book_as_of("lighter_standard", "NVDA", 2)
        .expect("as-of after delta");
    assert_eq!(
        after.bids.len(),
        1,
        "qty-0 bid must delete; only top remains"
    );
    assert_eq!(after.bids[0].canonical_qty, dec!(25));
    assert_eq!(
        after.asks.len(),
        2,
        "untouched ask levels must survive delta merge"
    );
    assert_eq!(after.local_version, 2);
    assert_eq!(after.health, "Healthy");
}

#[test]
fn canonical_native_aliases_produce_m0_source_metadata_and_two_leg_scopes() {
    let mut aliases = CanonicalInstrumentAliases::default();
    aliases.register("lighter_standard", "NVDA", "101").unwrap();
    aliases.register("grvt", "NVDA", "NVDA_USDT_Perp").unwrap();

    let lighter_native = snapshot("lighter_standard", "101", "210.00", "210.20", 1);
    let grvt_native = snapshot("grvt", "NVDA_USDT_Perp", "208.00", "208.20", 2);
    let lighter = aliases
        .canonicalize_book_wire("lighter_standard", &lighter_native)
        .unwrap();
    let grvt = aliases
        .canonicalize_book_wire("grvt", &grvt_native)
        .unwrap();

    assert_eq!(
        source_meta_for_wire("lighter_standard", &lighter).instrument,
        "NVDA"
    );
    assert_eq!(source_meta_for_wire("grvt", &grvt).instrument, "NVDA");
    match &lighter_native {
        BookWireMsg::Snapshot(s) => assert_eq!(s.instrument.native_symbol, "101"),
        BookWireMsg::Delta(_) => unreachable!(),
    }

    let dir = tempfile::tempdir().unwrap();
    let sequencer =
        opportunity_engine::DerivedEventSequencer::open(&dir.path().join("derived.db")).unwrap();
    let mut worker =
        DerivedWorker::new_fixture(sequencer, "test-run", "test-fee", [0x11; 32], [0x22; 32]);
    worker
        .on_book_wire(1, "lighter_standard", &lighter)
        .unwrap();
    worker.on_book_wire(2, "grvt", &grvt).unwrap();

    assert!(worker.book_as_of("lighter_standard", "NVDA", 2).is_some());
    assert!(worker.book_as_of("lighter_standard", "101", 2).is_none());
    let root = worker.build_root(2, [0x33; 32], None);
    assert!(
        !root.scopes.is_empty(),
        "canonical M0 books from two native-symbol feeds must form real scopes"
    );
    assert!(root.scopes.iter().all(|scope| {
        scope.instrument == core_domain::CanonicalInstrumentId::from_str("equity:US:NVDA")
    }));
    let unknown = snapshot("grvt", "UNKNOWN", "100.00", "100.20", 3);
    worker.on_book_wire(3, "grvt", &unknown).unwrap();
    assert!(
        worker.book_as_of("grvt", "UNKNOWN", 3).is_none(),
        "unknown semantic instruments must be committed only as opaque diagnostics"
    );
}

#[test]
fn stale_fresh_transitions_apply_only_after_durable_ingress() {
    let dir = tempfile::tempdir().unwrap();
    let sequencer =
        opportunity_engine::DerivedEventSequencer::open(&dir.path().join("derived.db")).unwrap();
    let worker = Arc::new(Mutex::new(DerivedWorker::new_fixture(
        sequencer, "test-run", "test-fee", [0x11; 32], [0x22; 32],
    )));
    let subscribed_worker = Arc::clone(&worker);
    let ingress = IngressCoordinator::open(dir.path())
        .unwrap()
        .with_subscriber(move |meta, payload| {
            subscribed_worker
                .lock()
                .unwrap()
                .on_assigned(meta, payload)
                .unwrap();
        });

    let frame = venue_api::TransportObservation {
        venue_code: "lighter_standard".into(),
        instrument: Some("NVDA".into()),
        connection_id: "lighter-primary-11".into(),
        role: venue_api::ConnectionRole::Primary,
        generation: 11,
        kind: venue_api::TransportEventKind::DataFrameReceived,
        source_event_time_ns: None,
        cursor: None,
        receive: None,
        parse_done_monotonic_ns: None,
        raw_len: None,
        raw_blake3: None,
        detail_code: None,
    };
    let start = tokio::time::Instant::now();
    let mut supervisor =
        app_monitor::FreshnessSupervisor::new(app_monitor::FreshnessConfig::default());
    let mut connected = frame.clone();
    connected.instrument = None;
    connected.kind = venue_api::TransportEventKind::Connected;
    assert!(supervisor.observe_at(&connected, start).is_empty());
    let fresh = supervisor.observe_at(&frame, start).pop().unwrap();
    let feed_key = market_data::FeedKey::new(
        "lighter_standard",
        "NVDA",
        venue_api::ConnectionRole::Primary,
    );
    assert!(
        !worker
            .lock()
            .unwrap()
            .trust_registry()
            .feed_lifecycle(&feed_key)
            .unwrap()
            .trust
            .fresh
    );

    let fresh_wire = market_data::encode_semantic_decision(&fresh);
    futures_executor_block(ingress.ingest(RawInput {
        schema_version: market_data::SEMANTIC_TRUST_SCHEMA,
        payload: fresh_wire,
        source: market_data::EventSourceMeta {
            venue: fresh.venue.clone(),
            instrument: fresh.instrument.clone(),
            stream: market_data::SEMANTIC_TRUST_STREAM.into(),
            generation: Some(fresh.generation),
            ..Default::default()
        },
    }));
    assert!(
        worker
            .lock()
            .unwrap()
            .trust_registry()
            .feed_lifecycle(&feed_key)
            .unwrap()
            .trust
            .fresh
    );
    assert!(supervisor.acknowledge_durable(&fresh).is_empty());

    let stale = supervisor
        .collect_stale_at(start + std::time::Duration::from_secs(10))
        .pop()
        .unwrap();
    assert!(
        worker
            .lock()
            .unwrap()
            .trust_registry()
            .feed_lifecycle(&feed_key)
            .unwrap()
            .trust
            .fresh
    );
    let stale_wire = market_data::encode_semantic_decision(&stale);
    futures_executor_block(ingress.ingest(RawInput {
        schema_version: market_data::SEMANTIC_TRUST_SCHEMA,
        payload: stale_wire,
        source: market_data::EventSourceMeta {
            venue: stale.venue.clone(),
            instrument: stale.instrument.clone(),
            stream: market_data::SEMANTIC_TRUST_STREAM.into(),
            generation: Some(stale.generation),
            ..Default::default()
        },
    }));
    assert!(
        !worker
            .lock()
            .unwrap()
            .trust_registry()
            .feed_lifecycle(&feed_key)
            .unwrap()
            .trust
            .fresh
    );
}
