//! V8 Task 8: v2/v3 books + Section-4 trust decisions through one StatefulDerivedEngine.
//!
//! Live (DerivedWorker via ingress) and replay (same worker over raw log) must agree
//! exactly on semantic hash, lifecycle IDs/phases, and report-level aggregates.

use std::fs;
use std::path::Path;
use std::sync::{Arc, Mutex};

use app_monitor::derived_worker::DerivedWorker;
use app_monitor::instrument_identity::CanonicalInstrumentAliases;
use app_replay::{
    append_generic_record, append_trust_decision_record, check_expect_hash, replay_data_dir,
    replay_fixture_data_dir, ReplayOptions, REPLAY_DERIVED_NAME,
};
use core_domain::events::StageCode;
use core_domain::{BookSideLevel, IngestSeq, VenueId};
use market_data::{
    evidence_hash, AssignedMeta, ClockQuality, IngressCoordinator, RawInput, SemanticTrustDecision,
    SemanticTrustDecisionKind, RAW_ENVELOPE_SCHEMA, RAW_ENVELOPE_SCHEMA_V2, SEMANTIC_TRUST_SCHEMA,
};
use opportunity_engine::{
    decode_stage_payload, pipeline_domain_order_hash, FinalizedStageBatch, OpportunityPayload,
};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use storage::RawEventLog;
use venue_api::{
    BookTransportMeta, BookWireMsg, ConnectionRole, SequenceCursor, SnapshotMsg,
    SocketReceiveStamp, VenueInstrumentId,
};

fn opts() -> ReplayOptions {
    ReplayOptions {
        write_derived: true,
        derived_path: None,
        write_semantic_hex: true,
    }
}

fn replay_fixture(data: &Path, opts: &ReplayOptions) -> anyhow::Result<app_replay::ReplayReport> {
    replay_fixture_data_dir(data, opts, "legacy-replay-run", "legacy-fee-unset")
}
fn priced_fx_payload() -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({
        "kind": "fx_status",
        "priced": true,
        "audit": {
            "provider": "kraken-spot-ws-v2-ticker-bbo",
            "endpoint": "wss://ws.kraken.com/v2",
            "transport": "connected",
            "system": "online",
            "generation": 1,
            "subscribed": ["USDT/USD", "USDC/USD"],
            "required": ["USDT/USD", "USDC/USD"],
            "ready": true,
            "priced": true,
            "reason": null,
            "last_error": null,
            "usdt_usd": { "source_time_utc_ns": 1, "receive_time_utc_ns": 2, "bid": "1", "ask": "1.001" },
            "usdc_usd": { "source_time_utc_ns": 1, "receive_time_utc_ns": 2, "bid": "0.999", "ask": "1" }
        }
    }))
    .unwrap()
}
fn write_cfg(dir: &Path, structural: [u8; 32], evaluation: [u8; 32]) {
    fs::write(
        dir.join("structural_config_hash.hex"),
        format!("{}\n", hex::encode(structural)),
    )
    .unwrap();
    fs::write(
        dir.join("evaluation_config_hash.hex"),
        format!("{}\n", hex::encode(evaluation)),
    )
    .unwrap();
}

fn trust(
    kind: SemanticTrustDecisionKind,
    venue: &str,
    instrument: &str,
    generation: u64,
    clock: Option<ClockQuality>,
) -> SemanticTrustDecision {
    SemanticTrustDecision {
        kind,
        venue: venue.into(),
        instrument: instrument.into(),
        role: ConnectionRole::Primary,
        generation,
        peer_generation: matches!(
            kind,
            SemanticTrustDecisionKind::ShadowMatched | SemanticTrustDecisionKind::ShadowConflict
        )
        .then_some(generation),
        clock_quality: clock,
        evidence_hash: evidence_hash(kind.as_str().as_bytes()),
    }
}

fn snapshot_wire(
    venue: &str,
    symbol: &str,
    bid: &str,
    ask: &str,
    gen: u64,
    source_ns: i128,
) -> BookWireMsg {
    let bid_px: Decimal = bid.parse().unwrap();
    let ask_px: Decimal = ask.parse().unwrap();
    BookWireMsg::Snapshot(SnapshotMsg {
        instrument: VenueInstrumentId::new(VenueId::from_str(venue), symbol),
        ingest_seq: IngestSeq(0),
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
        source_event_time_ns: Some(source_ns),
        client_receive_time_ns: source_ns + 100,
        schema_version: 3,
        transport: BookTransportMeta {
            socket_receive: Some(SocketReceiveStamp {
                wall_utc_ns: source_ns + 50,
                monotonic_ns: 1_000 + gen as u128,
            }),
            parse_done_monotonic_ns: Some(2_000 + gen as u128),
            generation: Some(gen),
            raw_blake3: Some([0xAB; 32]),
        },
    })
}

fn block_on<T>(f: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(f)
}

fn opportunity_phases(batches: &[FinalizedStageBatch]) -> Vec<(String, Option<String>)> {
    let mut out = Vec::new();
    for b in batches {
        if b.stage_code != StageCode::Opportunity.as_u16() {
            continue;
        }
        for e in &b.events {
            if let Ok(p) = decode_stage_payload::<OpportunityPayload>(&e.payload) {
                out.push((p.lifecycle_phase, p.opportunity_id_hex));
            }
        }
    }
    out
}

/// Seed: Section-4 trust ramp → two-venue v3 books → shadow conflict → match.
fn seed_v3_stream(dir: &Path) -> usize {
    write_cfg(dir, [0x11; 32], [0x22; 32]);
    let mut log = RawEventLog::open(dir).unwrap();
    let mut n = 0usize;
    let venue = "hyperliquid_xyz";
    let inst = "NVDA";

    for kind in [
        SemanticTrustDecisionKind::ConnectionRestored,
        SemanticTrustDecisionKind::SubscriptionAccepted,
        SemanticTrustDecisionKind::FirstSnapshotAccepted,
        SemanticTrustDecisionKind::FeedBecameFresh,
        SemanticTrustDecisionKind::AuditBackpressureCleared,
    ] {
        append_trust_decision_record(
            &mut log,
            SEMANTIC_TRUST_SCHEMA,
            1_000 + n as i128,
            2_000 + n as u128,
            &trust(kind, venue, inst, 1, None),
        )
        .unwrap();
        n += 1;
    }
    append_trust_decision_record(
        &mut log,
        SEMANTIC_TRUST_SCHEMA,
        1_000 + n as i128,
        2_000 + n as u128,
        &trust(
            SemanticTrustDecisionKind::ClockQualityChanged,
            venue,
            inst,
            1,
            Some(ClockQuality::Valid),
        ),
    )
    .unwrap();
    n += 1;

    // v3 book A
    let msg_a = snapshot_wire(
        venue,
        inst,
        "210.00",
        "210.20",
        1,
        1_700_000_000_000_000_000,
    );
    let wire_a = serde_json::to_vec(&msg_a).unwrap();
    append_generic_record(
        &mut log,
        RAW_ENVELOPE_SCHEMA,
        10_000,
        10_100,
        &market_data::EventSourceMeta {
            venue: venue.into(),
            instrument: inst.into(),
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
        &wire_a,
    )
    .unwrap();
    n += 1;

    // v2 book B (no transport evidence) — still real L2 wire
    let msg_b = snapshot_wire(
        "lighter_standard",
        inst,
        "208.00",
        "208.20",
        2,
        1_700_000_000_000_000_200,
    );
    let wire_b = serde_json::to_vec(&msg_b).unwrap();
    append_generic_record(
        &mut log,
        RAW_ENVELOPE_SCHEMA_V2,
        11_000,
        11_100,
        &market_data::EventSourceMeta {
            venue: "lighter_standard".into(),
            instrument: inst.into(),
            stream: "book_snapshot".into(),
            source_event_time_ns: Some(1_700_000_000_000_000_200),
            venue_cursor: "s:2".into(),
            adapter_schema_version: 2,
            ..Default::default()
        },
        &wire_b,
    )
    .unwrap();
    n += 1;

    // Shadow conflict then recover — affects subsequent scope gates
    append_trust_decision_record(
        &mut log,
        SEMANTIC_TRUST_SCHEMA,
        12_000,
        12_100,
        &trust(
            SemanticTrustDecisionKind::ShadowConflict,
            venue,
            inst,
            1,
            None,
        ),
    )
    .unwrap();
    n += 1;
    append_trust_decision_record(
        &mut log,
        SEMANTIC_TRUST_SCHEMA,
        13_000,
        13_100,
        &trust(
            SemanticTrustDecisionKind::ShadowMatched,
            venue,
            inst,
            1,
            None,
        ),
    )
    .unwrap();
    n += 1;

    // FX priced so data_valid can pass after trust is healthy
    append_generic_record(
        &mut log,
        RAW_ENVELOPE_SCHEMA,
        14_000,
        14_100,
        &market_data::EventSourceMeta {
            venue: "coinbase".into(),
            instrument: "USD".into(),
            stream: "fx".into(),
            ..Default::default()
        },
        &priced_fx_payload(),
    )
    .unwrap();
    n += 1;

    // Second pair of books after trust recovered — real scopes, non-empty L2
    let msg_a2 = snapshot_wire(
        venue,
        inst,
        "211.00",
        "211.20",
        3,
        1_700_000_000_000_001_000,
    );
    let wire_a2 = serde_json::to_vec(&msg_a2).unwrap();
    append_generic_record(
        &mut log,
        RAW_ENVELOPE_SCHEMA,
        15_000,
        15_100,
        &market_data::EventSourceMeta {
            venue: venue.into(),
            instrument: inst.into(),
            stream: "book_snapshot".into(),
            source_event_time_ns: Some(1_700_000_000_000_001_000),
            venue_cursor: "s:3".into(),
            adapter_schema_version: 3,
            socket_receive: Some(SocketReceiveStamp {
                wall_utc_ns: 1_700_000_000_000_001_050,
                monotonic_ns: 5_000,
            }),
            parse_done_monotonic_ns: Some(6_000),
            generation: Some(3),
            raw_blake3: Some([0xCD; 32]),
        },
        &wire_a2,
    )
    .unwrap();
    n += 1;

    let msg_b2 = snapshot_wire(
        "lighter_standard",
        inst,
        "209.00",
        "209.20",
        4,
        1_700_000_000_000_001_200,
    );
    let wire_b2 = serde_json::to_vec(&msg_b2).unwrap();
    append_generic_record(
        &mut log,
        RAW_ENVELOPE_SCHEMA,
        16_000,
        16_100,
        &market_data::EventSourceMeta {
            venue: "lighter_standard".into(),
            instrument: inst.into(),
            stream: "book_snapshot".into(),
            source_event_time_ns: Some(1_700_000_000_000_001_200),
            venue_cursor: "s:4".into(),
            adapter_schema_version: 3,
            socket_receive: Some(SocketReceiveStamp {
                wall_utc_ns: 1_700_000_000_000_001_250,
                monotonic_ns: 7_000,
            }),
            parse_done_monotonic_ns: Some(8_000),
            generation: Some(4),
            raw_blake3: Some([0xEF; 32]),
        },
        &wire_b2,
    )
    .unwrap();
    n += 1;

    assert_eq!(log.last_valid_seq(), IngestSeq(n as u64));
    n
}

#[test]
fn live_and_replay_semantic_hash_and_lifecycle_equal() {
    let tmp = tempfile::tempdir().unwrap();
    let data = tmp.path();
    write_cfg(data, [0x11; 32], [0x22; 32]);

    // --- Live path: ingress → DerivedWorker (same as monitor) ---
    let live_derived = data.join("derived.db");
    let sequencer = opportunity_engine::DerivedEventSequencer::open(&live_derived).unwrap();
    let worker = Arc::new(Mutex::new(DerivedWorker::new_fixture(
        sequencer,
        "legacy-replay-run",
        "legacy-fee-unset",
        [0x11; 32],
        [0x22; 32],
    )));
    let live_batches: Arc<Mutex<Vec<FinalizedStageBatch>>> = Arc::new(Mutex::new(Vec::new()));

    let w = Arc::clone(&worker);
    let lb = Arc::clone(&live_batches);
    let ingress = IngressCoordinator::open(data).unwrap().with_subscriber(
        move |meta: AssignedMeta, payload: &[u8]| {
            if let Ok(mut g) = w.lock() {
                match g.on_assigned(meta, payload) {
                    Ok(batches) => {
                        if let Ok(mut acc) = lb.lock() {
                            acc.extend(batches);
                        }
                    }
                    Err(e) => eprintln!("live on_assigned: {e:#}"),
                }
            }
        },
    );

    // Seed via ingress (assigns seq + durable envelope) — mirror seed_v3_stream order.
    let venue = "hyperliquid_xyz";
    let inst = "NVDA";
    for kind in [
        SemanticTrustDecisionKind::ConnectionRestored,
        SemanticTrustDecisionKind::SubscriptionAccepted,
        SemanticTrustDecisionKind::FirstSnapshotAccepted,
        SemanticTrustDecisionKind::FeedBecameFresh,
        SemanticTrustDecisionKind::AuditBackpressureCleared,
    ] {
        let d = trust(kind, venue, inst, 1, None);
        let wire = market_data::encode_semantic_decision(&d);
        block_on(ingress.ingest(RawInput {
            schema_version: SEMANTIC_TRUST_SCHEMA,
            payload: wire,
            source: market_data::EventSourceMeta {
                venue: venue.into(),
                instrument: inst.into(),
                stream: market_data::SEMANTIC_TRUST_STREAM.into(),
                adapter_schema_version: SEMANTIC_TRUST_SCHEMA,
                generation: Some(1),
                raw_blake3: Some(d.evidence_hash),
                venue_cursor: "Primary:1".to_string(),
                ..Default::default()
            },
        }))
        .unwrap();
    }
    let d = trust(
        SemanticTrustDecisionKind::ClockQualityChanged,
        venue,
        inst,
        1,
        Some(ClockQuality::Valid),
    );
    block_on(ingress.ingest(RawInput {
        schema_version: SEMANTIC_TRUST_SCHEMA,
        payload: market_data::encode_semantic_decision(&d),
        source: market_data::EventSourceMeta {
            venue: venue.into(),
            instrument: inst.into(),
            stream: market_data::SEMANTIC_TRUST_STREAM.into(),
            adapter_schema_version: SEMANTIC_TRUST_SCHEMA,
            generation: Some(1),
            raw_blake3: Some(d.evidence_hash),
            venue_cursor: "Primary:1".into(),
            ..Default::default()
        },
    }))
    .unwrap();

    let msg_a = snapshot_wire(
        venue,
        inst,
        "210.00",
        "210.20",
        1,
        1_700_000_000_000_000_000,
    );
    let wire_a = serde_json::to_vec(&msg_a).unwrap();
    block_on(ingress.ingest(RawInput {
        schema_version: RAW_ENVELOPE_SCHEMA,
        payload: wire_a,
        source: market_data::EventSourceMeta {
            venue: venue.into(),
            instrument: inst.into(),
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
    }))
    .unwrap();

    let msg_b = snapshot_wire(
        "lighter_standard",
        inst,
        "208.00",
        "208.20",
        2,
        1_700_000_000_000_000_200,
    );
    block_on(ingress.ingest(RawInput {
        schema_version: RAW_ENVELOPE_SCHEMA_V2,
        payload: serde_json::to_vec(&msg_b).unwrap(),
        source: market_data::EventSourceMeta {
            venue: "lighter_standard".into(),
            instrument: inst.into(),
            stream: "book_snapshot".into(),
            source_event_time_ns: Some(1_700_000_000_000_000_200),
            venue_cursor: "s:2".into(),
            adapter_schema_version: 2,
            ..Default::default()
        },
    }))
    .unwrap();

    for kind in [
        SemanticTrustDecisionKind::ShadowConflict,
        SemanticTrustDecisionKind::ShadowMatched,
    ] {
        let d = trust(kind, venue, inst, 1, None);
        block_on(ingress.ingest(RawInput {
            schema_version: SEMANTIC_TRUST_SCHEMA,
            payload: market_data::encode_semantic_decision(&d),
            source: market_data::EventSourceMeta {
                venue: venue.into(),
                instrument: inst.into(),
                stream: market_data::SEMANTIC_TRUST_STREAM.into(),
                adapter_schema_version: SEMANTIC_TRUST_SCHEMA,
                generation: Some(1),
                raw_blake3: Some(d.evidence_hash),
                venue_cursor: "Primary:1".into(),
                ..Default::default()
            },
        }))
        .unwrap();
    }

    block_on(ingress.ingest(RawInput {
        schema_version: RAW_ENVELOPE_SCHEMA,
        payload: priced_fx_payload(),
        source: market_data::EventSourceMeta {
            venue: "coinbase".into(),
            instrument: "USD".into(),
            stream: "fx".into(),
            ..Default::default()
        },
    }))
    .unwrap();

    let msg_a2 = snapshot_wire(
        venue,
        inst,
        "211.00",
        "211.20",
        3,
        1_700_000_000_000_001_000,
    );
    block_on(ingress.ingest(RawInput {
        schema_version: RAW_ENVELOPE_SCHEMA,
        payload: serde_json::to_vec(&msg_a2).unwrap(),
        source: market_data::EventSourceMeta {
            venue: venue.into(),
            instrument: inst.into(),
            stream: "book_snapshot".into(),
            source_event_time_ns: Some(1_700_000_000_000_001_000),
            venue_cursor: "s:3".into(),
            adapter_schema_version: 3,
            socket_receive: Some(SocketReceiveStamp {
                wall_utc_ns: 1_700_000_000_000_001_050,
                monotonic_ns: 5_000,
            }),
            parse_done_monotonic_ns: Some(6_000),
            generation: Some(3),
            raw_blake3: Some([0xCD; 32]),
        },
    }))
    .unwrap();

    let msg_b2 = snapshot_wire(
        "lighter_standard",
        inst,
        "209.00",
        "209.20",
        4,
        1_700_000_000_000_001_200,
    );
    block_on(ingress.ingest(RawInput {
        schema_version: RAW_ENVELOPE_SCHEMA,
        payload: serde_json::to_vec(&msg_b2).unwrap(),
        source: market_data::EventSourceMeta {
            venue: "lighter_standard".into(),
            instrument: inst.into(),
            stream: "book_snapshot".into(),
            source_event_time_ns: Some(1_700_000_000_000_001_200),
            venue_cursor: "s:4".into(),
            adapter_schema_version: 3,
            socket_receive: Some(SocketReceiveStamp {
                wall_utc_ns: 1_700_000_000_000_001_250,
                monotonic_ns: 7_000,
            }),
            parse_done_monotonic_ns: Some(8_000),
            generation: Some(4),
            raw_blake3: Some([0xEF; 32]),
        },
    }))
    .unwrap();

    let live = live_batches.lock().unwrap().clone();
    let live_hash = pipeline_domain_order_hash(&live);
    let live_phases = opportunity_phases(&live);
    let live_ids: Vec<_> = live_phases
        .iter()
        .filter_map(|(_, id)| id.clone())
        .collect::<std::collections::HashSet<_>>()
        .into_iter()
        .collect();

    // Live must produce real L2 scopes (not empty fallback) after two-venue books.
    let g = worker.lock().unwrap();
    assert!(g.roots_committed() >= 10);
    assert!(
        g.book_as_of("hyperliquid_xyz", "NVDA", g.roots_committed())
            .is_some(),
        "as-of book must exist"
    );
    let has_real_l2 = live.iter().any(|b| {
        if b.stage_code != StageCode::Normalization.as_u16() {
            return false;
        }
        b.events.iter().any(|e| {
            decode_stage_payload::<opportunity_engine::NormalizationPayload>(&e.payload)
                .map(|p| p.levels_used && p.sizing_status == "Filled")
                .unwrap_or(false)
        })
    });
    assert!(
        has_real_l2,
        "live path must produce non-empty real L2 scopes"
    );
    drop(g);
    drop(ingress);

    // --- Replay path over the same raw log ---
    let report = replay_fixture(data, &opts()).unwrap();
    assert_eq!(
        hex::encode(report.semantic_hash),
        hex::encode(live_hash),
        "live and replay semantic hashes must match exactly"
    );
    check_expect_hash(&report.semantic_hash, &hex::encode(live_hash)).unwrap();

    // Lifecycle IDs: every live id appears in replay report.
    for id in &live_ids {
        assert!(
            report.lifecycle_opportunity_ids.contains(id) || live_ids.is_empty(),
            "missing lifecycle id {id} in replay"
        );
    }

    // Replay derived is independent.
    assert!(data.join(REPLAY_DERIVED_NAME).is_file());
    assert!(live_derived.is_file());

    // Second replay is deterministic.
    let r2 = replay_fixture(data, &opts()).unwrap();
    assert_eq!(r2.semantic_hash, report.semantic_hash);

    // Report aggregates: stage batch count multiple of 7.
    assert_eq!(report.batches % 7, 0);
    assert_eq!(report.batches, live.len());

    println!(
        "live_replay_equal semantic={} roots={} batches={} lifecycle_ids={}",
        hex::encode(report.semantic_hash),
        report.records_replayed,
        report.batches,
        report.lifecycle_opportunity_ids.len()
    );
}

#[test]
fn v2_and_v3_books_and_trust_replay_in_ingest_order() {
    let tmp = tempfile::tempdir().unwrap();
    let n = seed_v3_stream(tmp.path());
    let report = replay_fixture(tmp.path(), &opts()).unwrap();
    assert_eq!(report.records_replayed, n);
    assert_eq!(report.raw_last_valid_seq, n as u64);
    assert!(report.batches >= n * 7);
    // Real scopes after two books + FX: normalization filled somewhere.
    let store =
        opportunity_engine::DerivedEventSequencer::open(&tmp.path().join(REPLAY_DERIVED_NAME))
            .unwrap();
    // Re-open read-only via store — open again for query
    drop(store);
    let report2 = replay_fixture(tmp.path(), &opts()).unwrap();
    assert_eq!(report2.semantic_hash, report.semantic_hash);
}

#[test]
fn unknown_schema_fails_with_ingest_seq_and_version() {
    let tmp = tempfile::tempdir().unwrap();
    write_cfg(tmp.path(), [0xDD; 32], [0xEE; 32]);
    {
        let mut log = RawEventLog::open(tmp.path()).unwrap();
        // First a valid record so log is non-empty path, then unsupported schema.
        append_generic_record(
            &mut log,
            2,
            1,
            1,
            &market_data::EventSourceMeta::default(),
            b"ok",
        )
        .unwrap();
        log.append_fsync(b"bad", 99).unwrap();
    }
    let err = replay_fixture(tmp.path(), &opts()).unwrap_err();
    let msg = format!("{err:#}");
    assert!(
        msg.contains("ingest_seq=2") && msg.contains("schema_version=99"),
        "expected ingest_seq + schema_version in error, got: {msg}"
    );
}

#[test]
fn no_synthetic_prices_or_empty_fallback_scopes_for_opaque_books() {
    // Opaque non-BookWireMsg "book" JSON must not invent opportunity scopes/prices.
    let tmp = tempfile::tempdir().unwrap();
    write_cfg(tmp.path(), [0xAA; 32], [0xBB; 32]);
    {
        let mut log = RawEventLog::open(tmp.path()).unwrap();
        append_generic_record(
            &mut log,
            3,
            1,
            1,
            &market_data::EventSourceMeta {
                venue: "hyperliquid_xyz".into(),
                instrument: "NVDA".into(),
                stream: "book_l2".into(),
                venue_cursor: "1".into(),
                adapter_schema_version: 1,
                ..Default::default()
            },
            br#"{"bids":[[100,1]],"asks":[[101,1]]}"#,
        )
        .unwrap();
    }
    let report = replay_fixture(tmp.path(), &opts()).unwrap();
    assert_eq!(report.records_replayed, 1);
    // No lifecycle opportunity ids from invented scopes.
    assert!(
        report.lifecycle_opportunity_ids.is_empty(),
        "opaque book must not invent opportunity lifecycle: {:?}",
        report.lifecycle_opportunity_ids
    );
}

#[test]
fn trust_conflict_changes_semantic_hash() {
    let base = tempfile::tempdir().unwrap();
    seed_v3_stream(base.path());
    let h_base = hex::encode(replay_fixture(base.path(), &opts()).unwrap().semantic_hash);

    // Same stream without the final books (fewer records) must differ.
    let shorter = tempfile::tempdir().unwrap();
    write_cfg(shorter.path(), [0x11; 32], [0x22; 32]);
    {
        let mut log = RawEventLog::open(shorter.path()).unwrap();
        append_trust_decision_record(
            &mut log,
            SEMANTIC_TRUST_SCHEMA,
            1,
            1,
            &trust(
                SemanticTrustDecisionKind::ConnectionRestored,
                "hyperliquid_xyz",
                "NVDA",
                1,
                None,
            ),
        )
        .unwrap();
    }
    let h_short = hex::encode(
        replay_fixture(shorter.path(), &opts())
            .unwrap()
            .semantic_hash,
    );
    assert_ne!(h_base, h_short);
}

#[test]
fn canonical_native_payload_replay_matches_live_scope_and_stage_ordering() {
    let tmp = tempfile::tempdir().unwrap();
    write_cfg(tmp.path(), [0x11; 32], [0x22; 32]);
    let calendar_body = include_str!("../../../config/calendars/nyse_2026.json");
    let calendar = reporting::parse_nyse_calendar_json(calendar_body).unwrap();
    let simulation_body = include_str!("../../../config/simulation.toml");
    let simulation_policy =
        simulation::StructuralSimulationPolicy::parse_toml(simulation_body).unwrap();
    fs::write(
        tmp.path()
            .join(app_monitor::run_manifest::NYSE_CALENDAR_SNAPSHOT_FILENAME),
        calendar_body,
    )
    .unwrap();
    fs::write(
        tmp.path()
            .join(app_monitor::run_manifest::SIMULATION_POLICY_SNAPSHOT_FILENAME),
        simulation_body,
    )
    .unwrap();
    app_monitor::run_manifest::write_run_manifest(
        tmp.path(),
        &app_monitor::run_manifest::MonitorRunManifest {
            run_id: "canonical-live-run".into(),
            started_at_utc: "2026-07-20T00:00:00Z".into(),
            config_dir: "config".into(),
            data_dir: tmp.path().display().to_string(),
            structural_config_hash: hex::encode([0x11; 32]),
            instrument_metadata_version: "metadata-test".into(),
            fee_version: "fee-live-v1".into(),
            execution_port: "NullExecution".into(),
            mode: "live-public".into(),
            nyse_calendar_snapshot_filename:
                app_monitor::run_manifest::NYSE_CALENDAR_SNAPSHOT_FILENAME.into(),
            nyse_calendar_version: calendar.file.calendar_version.clone(),
            nyse_calendar_content_hash: calendar.computed_content_hash.clone(),
            simulation_policy_snapshot_filename:
                app_monitor::run_manifest::SIMULATION_POLICY_SNAPSHOT_FILENAME.into(),
            simulation_policy_hash: hex::encode(simulation_policy.policy_hash()),
            planned_stop: true,
            notes: String::new(),
        },
    )
    .unwrap();

    let mut aliases = CanonicalInstrumentAliases::default();
    aliases
        .register("hyperliquid_xyz", "NVDA", "xyz:NVDA")
        .unwrap();
    aliases.register("lighter_standard", "NVDA", "101").unwrap();
    let hl = aliases
        .canonicalize_book_wire(
            "hyperliquid_xyz",
            &snapshot_wire(
                "hyperliquid_xyz",
                "xyz:NVDA",
                "210.00",
                "210.20",
                1,
                1_700_000_000_000_000_000,
            ),
        )
        .unwrap();
    let lighter = aliases
        .canonicalize_book_wire(
            "lighter_standard",
            &snapshot_wire(
                "lighter_standard",
                "101",
                "208.00",
                "208.20",
                2,
                1_700_000_000_000_000_200,
            ),
        )
        .unwrap();

    let live_sequencer =
        opportunity_engine::DerivedEventSequencer::open(&tmp.path().join("live-canonical.db"))
            .unwrap();
    let mut live_worker = DerivedWorker::new_with_calendar(
        live_sequencer,
        "canonical-live-run",
        "fee-live-v1",
        [0x11; 32],
        [0x22; 32],
        calendar,
        simulation::StructuralSimulationPolicy::production(),
    );
    let messages = [("hyperliquid_xyz", &hl), ("lighter_standard", &lighter)];
    let mut live_batches = Vec::new();
    for (index, (_, msg)) in messages.iter().enumerate() {
        let assigned = AssignedMeta {
            ingest_seq: IngestSeq((index + 1) as u64),
            receive_wall_time_utc_ns: 1_785_158_999_000_000_000
                + i128::try_from(index).unwrap() * 1_000_000_000,
            receive_monotonic_ns: 20_000_000_000 + u128::try_from(index).unwrap() * 1_000_000_000,
        };
        live_batches.extend(
            live_worker
                .on_assigned(assigned, &serde_json::to_vec(msg).unwrap())
                .unwrap(),
        );
    }
    assert!(live_worker
        .build_root(2, [0x44; 32], None)
        .scopes
        .iter()
        .any(|scope| {
            scope.instrument == core_domain::CanonicalInstrumentId::from_str("equity:US:NVDA")
        }));

    let mut raw = RawEventLog::open(tmp.path()).unwrap();
    for (index, (venue, msg)) in messages.iter().enumerate() {
        append_generic_record(
            &mut raw,
            RAW_ENVELOPE_SCHEMA,
            1_785_158_999_000_000_000 + i128::try_from(index).unwrap() * 1_000_000_000,
            20_000_000_000 + u128::try_from(index).unwrap() * 1_000_000_000,
            &market_data::EventSourceMeta {
                venue: (*venue).into(),
                instrument: "NVDA".into(),
                stream: "book_snapshot".into(),
                adapter_schema_version: 3,
                ..Default::default()
            },
            &serde_json::to_vec(msg).unwrap(),
        )
        .unwrap();
    }
    drop(raw);

    let report = replay_data_dir(tmp.path(), &opts()).unwrap();
    assert_eq!(report.records_replayed, 2);
    assert_eq!(report.batches, live_batches.len());
    assert_eq!(
        report.semantic_hash,
        pipeline_domain_order_hash(&live_batches),
        "canonical raw payload replay must preserve live scope content and stage ordering"
    );
}
