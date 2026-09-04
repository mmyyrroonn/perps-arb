//! Exact-leg trust projection into online opportunity scopes (V8 integrity Task 2).

use app_monitor::derived_worker::DerivedWorker;
use core_domain::{BookSideLevel, IngestSeq, VenueId};
use market_data::{
    encode_semantic_decision, evidence_hash, AssignedMeta, ClockQuality, SemanticTrustDecision,
    SemanticTrustDecisionKind,
};
use rust_decimal_macros::dec;
use venue_api::{
    BookTransportMeta, BookWireMsg, ConnectionRole, SequenceCursor, SnapshotMsg, VenueInstrumentId,
};

fn snapshot(venue: &str, bid: rust_decimal::Decimal, ask: rust_decimal::Decimal) -> BookWireMsg {
    BookWireMsg::Snapshot(SnapshotMsg {
        instrument: VenueInstrumentId::new(VenueId::from_str(venue), "NVDA"),
        ingest_seq: IngestSeq(0),
        cursor: SequenceCursor::Single { current: 1 },
        bids: vec![BookSideLevel {
            unit_price_usd: bid,
            canonical_qty: dec!(50),
        }],
        asks: vec![BookSideLevel {
            unit_price_usd: ask,
            canonical_qty: dec!(50),
        }],
        source_event_time_ns: Some(1_700_000_000_000_000_000),
        client_receive_time_ns: 1_700_000_000_000_000_100,
        schema_version: 3,
        transport: BookTransportMeta {
            generation: Some(1),
            ..Default::default()
        },
    })
}

fn decision(
    kind: SemanticTrustDecisionKind,
    venue: &str,
    instrument: &str,
    role: ConnectionRole,
    generation: u64,
) -> SemanticTrustDecision {
    SemanticTrustDecision {
        kind,
        venue: venue.into(),
        instrument: instrument.into(),
        role,
        generation,
        peer_generation: matches!(
            kind,
            SemanticTrustDecisionKind::ShadowMatched | SemanticTrustDecisionKind::ShadowConflict
        )
        .then_some(generation),
        clock_quality: (kind == SemanticTrustDecisionKind::ClockQualityChanged)
            .then_some(ClockQuality::Valid),
        evidence_hash: evidence_hash(
            format!(
                "{}:{venue}:{instrument}:{role:?}:{generation}",
                kind.as_str()
            )
            .as_bytes(),
        ),
    }
}

fn priced_fx_status() -> Vec<u8> {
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
fn apply(worker: &mut DerivedWorker, seq: &mut u64, item: SemanticTrustDecision) {
    *seq += 1;
    let wire = encode_semantic_decision(&item);
    worker
        .on_trust_decision(*seq, &item, &wire)
        .expect("durable decision");
}

fn ready_nvda_leg(worker: &mut DerivedWorker, seq: &mut u64, venue: &str) {
    apply(
        worker,
        seq,
        decision(
            SemanticTrustDecisionKind::DiscoverySucceeded,
            venue,
            "",
            ConnectionRole::Primary,
            0,
        ),
    );
    apply(
        worker,
        seq,
        decision(
            SemanticTrustDecisionKind::ShadowMatched,
            venue,
            "NVDA",
            ConnectionRole::Shadow,
            1,
        ),
    );
    for role in [ConnectionRole::Primary, ConnectionRole::Shadow] {
        for kind in [
            SemanticTrustDecisionKind::ConnectionRestored,
            SemanticTrustDecisionKind::SubscriptionAccepted,
            SemanticTrustDecisionKind::FirstSnapshotAccepted,
            SemanticTrustDecisionKind::FeedBecameFresh,
        ] {
            apply(worker, seq, decision(kind, venue, "NVDA", role, 1));
        }
    }
}

#[test]
fn per_feed_trust_keeps_unrelated_failure_out_of_exact_nvda_scope() {
    let dir = tempfile::tempdir().unwrap();
    let sequencer =
        opportunity_engine::DerivedEventSequencer::open(&dir.path().join("derived.db")).unwrap();
    let mut worker =
        DerivedWorker::new_fixture(sequencer, "test-run", "test-fee", [0x11; 32], [0x22; 32]);
    let mut seq = 0;
    apply(
        &mut worker,
        &mut seq,
        decision(
            SemanticTrustDecisionKind::AuditBackpressureCleared,
            "monitor",
            "",
            ConnectionRole::Primary,
            0,
        ),
    );
    apply(
        &mut worker,
        &mut seq,
        decision(
            SemanticTrustDecisionKind::ClockQualityChanged,
            "monitor",
            "",
            ConnectionRole::Primary,
            0,
        ),
    );
    ready_nvda_leg(&mut worker, &mut seq, "hyperliquid_xyz");
    ready_nvda_leg(&mut worker, &mut seq, "grvt");
    assert!(worker
        .trust_registry()
        .leg_strict_usable("hyperliquid_xyz", "NVDA"));
    assert!(worker.trust_registry().leg_strict_usable("grvt", "NVDA"));

    seq += 1;
    worker
        .on_assigned(
            AssignedMeta {
                ingest_seq: IngestSeq(seq),
                receive_wall_time_utc_ns: 1_784_552_400_000_000_000,
                receive_monotonic_ns: 10_000_000_000,
            },
            &priced_fx_status(),
        )
        .unwrap();
    seq += 1;
    worker
        .on_book_wire(
            seq,
            "hyperliquid_xyz",
            &snapshot("hyperliquid_xyz", dec!(210), dec!(210.2)),
        )
        .unwrap();
    seq += 1;
    worker
        .on_book_wire(seq, "grvt", &snapshot("grvt", dec!(208), dec!(208.2)))
        .unwrap();
    let before = worker.build_root(seq, [0x44; 32], None);
    assert!(!before.scopes.is_empty());
    assert!(before.scopes.iter().all(|scope| scope.facts.data_valid));

    apply(
        &mut worker,
        &mut seq,
        decision(
            SemanticTrustDecisionKind::ContinuityBroken,
            "hyperliquid_xyz",
            "TSLA",
            ConnectionRole::Primary,
            1,
        ),
    );
    let unrelated = worker.build_root(seq, [0x55; 32], None);
    assert!(unrelated.scopes.iter().all(|scope| scope.facts.data_valid));

    apply(
        &mut worker,
        &mut seq,
        decision(
            SemanticTrustDecisionKind::ConnectionLost,
            "hyperliquid_xyz",
            "NVDA",
            ConnectionRole::Primary,
            1,
        ),
    );
    let exact = worker.build_root(seq, [0x66; 32], None);
    assert!(exact.scopes.iter().all(|scope| !scope.facts.data_valid));
}
