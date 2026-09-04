//! Fixture-driven Hyperliquid adapter recovery tests (Task 15).
//!
//! - Cold snapshot → FullSnapshotNoSequence SnapshotMsg
//! - Reconnect bumps generation; stale-generation frames discarded
//! - Schema fail closed (non-string px, missing levels, etc.)
//! - Optional live-net public smoke (default off)

use adapter_hyperliquid::{
    accept_generation, filter_stale_generation, parse_l2_book_json, parse_ws_l2_book_json,
    parse_ws_text_frame, BookGenerationEpoch, GenerationTaggedBook, HyperliquidAdapter, HL_CURSOR,
    HL_SCHEMA_VERSION, VENUE_CODE,
};
use core_domain::VenueId;
use rust_decimal::Decimal;
use std::collections::HashMap;
use std::path::PathBuf;
use std::str::FromStr;
use tokio::sync::mpsc;
use venue_api::{
    AdapterError, BookWireMsg, MarketDataAdapter, SequenceCursor, SequenceMode, VenueInstrumentId,
};

fn fixture_path(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join(name)
}

fn load_fixture(name: &str) -> String {
    std::fs::read_to_string(fixture_path(name))
        .unwrap_or_else(|e| panic!("read fixture {name}: {e}"))
}

fn fixture_adapter() -> HyperliquidAdapter {
    let book = load_fixture("l2book_xyz_nvda.json");
    let meta = load_fixture("meta_xyz_universe.json");
    let mut books = HashMap::new();
    books.insert("xyz:NVDA".into(), book);
    HyperliquidAdapter::fixture(books, Some(meta)).with_fixed_receive_ns(9_000_000_000)
}

fn nvda_id() -> VenueInstrumentId {
    VenueInstrumentId::new(VenueId::from_str(VENUE_CODE), "xyz:NVDA")
}

// ---------------------------------------------------------------------------
// Cold snapshot
// ---------------------------------------------------------------------------

#[tokio::test]
async fn cold_snapshot_full_snapshot_no_sequence() {
    let adapter = fixture_adapter();
    assert_eq!(
        adapter.sequence_mode(),
        SequenceMode::FullSnapshotNoSequence
    );
    assert!(!adapter.capabilities().supports_deltas);
    assert_eq!(adapter.capabilities().venue_code, VENUE_CODE);

    let snap = adapter
        .fetch_snapshot(&nvda_id())
        .await
        .expect("cold snapshot");

    assert_eq!(snap.cursor, SequenceCursor::FullSnapshotNoSequence);
    assert_eq!(snap.cursor, HL_CURSOR);
    assert!(snap.cursor.is_full_snapshot_no_sequence());
    assert_eq!(snap.schema_version, HL_SCHEMA_VERSION);
    assert_eq!(snap.instrument.native_symbol, "xyz:NVDA");
    assert_eq!(snap.client_receive_time_ns, 9_000_000_000);

    // time ms 1720870000123 → ns
    assert_eq!(
        snap.source_event_time_ns,
        Some(1_720_870_000_123i128 * 1_000_000)
    );

    // Decimals from strings — no f64.
    assert_eq!(
        snap.bids[0].unit_price_usd,
        Decimal::from_str("208.39").unwrap()
    );
    assert_eq!(
        snap.bids[0].canonical_qty,
        Decimal::from_str("12.5").unwrap()
    );
    assert_eq!(
        snap.asks[0].unit_price_usd,
        Decimal::from_str("208.42").unwrap()
    );
    assert_eq!(snap.bids.len(), 3);
    assert_eq!(snap.asks.len(), 3);
}

#[tokio::test]
async fn subscribe_book_pushes_cold_snapshot() {
    let adapter = fixture_adapter();
    let (tx, mut rx) = mpsc::channel(4);
    adapter
        .subscribe_book(&nvda_id(), tx)
        .await
        .expect("subscribe");

    let msg = rx.recv().await.expect("snapshot wire msg");
    match msg {
        BookWireMsg::Snapshot(s) => {
            assert_eq!(s.cursor, SequenceCursor::FullSnapshotNoSequence);
            assert_eq!(
                s.bids[0].unit_price_usd,
                Decimal::from_str("208.39").unwrap()
            );
        }
        BookWireMsg::Delta(_) => panic!("HL must not emit deltas"),
    }
}

#[tokio::test]
async fn discover_instruments_from_meta_fixture() {
    let adapter = fixture_adapter();
    let list = adapter.discover_instruments().await.expect("meta");
    let names: Vec<_> = list.iter().map(|m| m.id.native_symbol.as_str()).collect();
    assert!(names.contains(&"xyz:NVDA"));
    assert!(names.contains(&"xyz:TSLA"));
    assert!(names.contains(&"xyz:HOOD"));
    assert!(
        names.contains(&"xyz:MSFT"),
        "discovery is venue-wide; M0 filtering belongs to app-monitor"
    );
    assert!(
        !names.contains(&"xyz:GONE"),
        "delisted instruments must be excluded"
    );

    let hood = list
        .iter()
        .find(|meta| meta.base == "HOOD")
        .expect("HOOD discovery metadata");
    assert_eq!(hood.id.native_symbol, "xyz:HOOD");
    assert_eq!(hood.quote, "USDC");
    assert_eq!(hood.contract_multiplier, Decimal::ONE);
    assert_eq!(hood.tick_size, Decimal::from_str("0.01").unwrap());
    assert_eq!(hood.lot_size, Decimal::from_str("0.001").unwrap());
    assert_eq!(list.len(), 7, "venue-wide equities minus delisted");

    let fixture: serde_json::Value =
        serde_json::from_str(&load_fixture("meta_xyz_universe.json")).expect("meta fixture JSON");
    let universe = fixture["universe"].as_array().expect("universe array");
    let expected_snapshot = [
        ("xyz:NVDA", 20, None),
        ("xyz:TSLA", 20, None),
        ("xyz:HOOD", 10, Some(true)),
        ("xyz:MSFT", 20, None),
        ("xyz:MU", 10, None),
        ("xyz:SNDK", 10, None),
        ("xyz:CRCL", 10, Some(true)),
    ];
    for (name, max_leverage, only_isolated) in expected_snapshot {
        let entry = universe
            .iter()
            .find(|entry| entry["name"] == name)
            .unwrap_or_else(|| panic!("missing {name} fixture entry"));
        assert_eq!(
            entry["maxLeverage"], max_leverage,
            "{name} public leverage snapshot"
        );
        match only_isolated {
            Some(expected) => assert_eq!(
                entry
                    .get("onlyIsolated")
                    .and_then(serde_json::Value::as_bool),
                Some(expected),
                "{name} onlyIsolated snapshot"
            ),
            None => assert!(
                entry.get("onlyIsolated").is_none(),
                "{name} onlyIsolated must be absent"
            ),
        }
    }
}

// ---------------------------------------------------------------------------
// Reconnect discards old generation
// ---------------------------------------------------------------------------

#[tokio::test]
async fn reconnect_discards_old_generation() {
    let adapter = fixture_adapter();
    assert_eq!(adapter.generation_epoch(), BookGenerationEpoch(0));

    // Simulate a live frame tagged with generation 0.
    let book_g0 = parse_l2_book_json(&load_fixture("l2book_xyz_nvda.json")).unwrap();
    let snap0 = adapter
        .apply_tagged_book(BookGenerationEpoch(0), book_g0.clone())
        .expect("gen 0 accepted while active=0");
    assert_eq!(snap0.cursor, SequenceCursor::FullSnapshotNoSequence);

    // Reconnect: generation advances; old epoch frames must be dropped.
    adapter
        .reconnect_and_rebuild(&nvda_id())
        .await
        .expect("reconnect");
    assert_eq!(adapter.generation_epoch(), BookGenerationEpoch(1));

    let discarded = adapter.apply_tagged_book(BookGenerationEpoch(0), book_g0);
    assert!(
        discarded.is_none(),
        "stale generation 0 must be discarded after reconnect"
    );

    // Fresh epoch still accepted.
    let book_g1 = parse_ws_l2_book_json(&load_fixture("l2book_ws_envelope.json")).unwrap();
    let snap1 = adapter
        .apply_tagged_book(BookGenerationEpoch(1), book_g1)
        .expect("gen 1 accepted");
    assert_eq!(
        snap1.bids[0].unit_price_usd,
        Decimal::from_str("208.40").unwrap()
    );

    assert!(!accept_generation(
        BookGenerationEpoch(1),
        BookGenerationEpoch(0)
    ));
    assert!(filter_stale_generation(
        BookGenerationEpoch(1),
        GenerationTaggedBook {
            generation: BookGenerationEpoch(0),
            book: parse_l2_book_json(&load_fixture("l2book_xyz_nvda.json")).unwrap(),
        }
    )
    .is_none());
}

// ---------------------------------------------------------------------------
// Reconnect republishes on existing subscribe_book channel
// ---------------------------------------------------------------------------

#[tokio::test]
async fn reconnect_updates_subscriber_epochs_and_republishes() {
    let adapter = fixture_adapter();
    let (tx, mut rx) = mpsc::channel(8);
    adapter
        .subscribe_book(&nvda_id(), tx)
        .await
        .expect("subscribe");

    // Cold snapshot on the subscription channel.
    let cold = rx.recv().await.expect("cold snapshot");
    match cold {
        BookWireMsg::Snapshot(s) => {
            assert_eq!(s.cursor, SequenceCursor::FullSnapshotNoSequence);
            assert_eq!(
                s.bids[0].unit_price_usd,
                Decimal::from_str("208.39").unwrap()
            );
        }
        BookWireMsg::Delta(_) => panic!("HL must not emit deltas"),
    }

    assert_eq!(adapter.generation_epoch(), BookGenerationEpoch(0));

    // Reconnect must bump generation and push a rebuild snapshot on the SAME channel.
    adapter
        .reconnect_and_rebuild(&nvda_id())
        .await
        .expect("reconnect");
    assert_eq!(adapter.generation_epoch(), BookGenerationEpoch(1));

    let rebuild = rx.recv().await.expect("rebuild snapshot on same channel");
    match rebuild {
        BookWireMsg::Snapshot(s) => {
            assert_eq!(s.cursor, SequenceCursor::FullSnapshotNoSequence);
            assert_eq!(s.instrument.native_symbol, "xyz:NVDA");
            assert_eq!(
                s.bids[0].unit_price_usd,
                Decimal::from_str("208.39").unwrap()
            );
        }
        BookWireMsg::Delta(_) => panic!("HL must not emit deltas"),
    }

    // Inbound frames tagged with the old generation are still dropped.
    let book_g0 = parse_l2_book_json(&load_fixture("l2book_xyz_nvda.json")).unwrap();
    let discarded = adapter.apply_tagged_book(BookGenerationEpoch(0), book_g0);
    assert!(
        discarded.is_none(),
        "stale generation 0 must still be discarded after reconnect"
    );
}

// ---------------------------------------------------------------------------
// Schema fail closed
// ---------------------------------------------------------------------------

#[test]
fn schema_fail_closed_numeric_px() {
    let raw = load_fixture("l2book_schema_bad.json");
    let err = parse_l2_book_json(&raw).expect_err("numeric px must fail");
    assert!(
        matches!(err, AdapterError::Schema(_)),
        "expected Schema, got {err:?}"
    );
}

#[test]
fn schema_fail_closed_missing_levels() {
    let raw = r#"{"coin":"xyz:NVDA","time":1,"levels":[]}"#;
    let err = parse_l2_book_json(raw).unwrap_err();
    assert!(matches!(err, AdapterError::Schema(_)));
}

#[test]
fn schema_fail_closed_invalid_decimal_string() {
    let raw = r#"{"coin":"xyz:NVDA","time":1,"levels":[[{"px":"not-a-number","sz":"1","n":1}],[{"px":"2","sz":"1","n":1}]]}"#;
    let err = parse_l2_book_json(raw).unwrap_err();
    assert!(matches!(err, AdapterError::Schema(_)));
}

#[test]
fn schema_fail_closed_crossed_book() {
    let raw = r#"{"coin":"xyz:NVDA","time":1,"levels":[[{"px":"210","sz":"1","n":1}],[{"px":"200","sz":"1","n":1}]]}"#;
    let err = parse_l2_book_json(raw).unwrap_err();
    assert!(matches!(err, AdapterError::Schema(_)));
}

#[test]
fn ws_envelope_parses_as_full_book() {
    let book = parse_ws_l2_book_json(&load_fixture("l2book_ws_envelope.json")).unwrap();
    assert_eq!(book.coin, "xyz:NVDA");
    assert_eq!(
        book.bids[0].unit_price_usd,
        Decimal::from_str("208.40").unwrap()
    );
}

#[test]
fn ws_subscription_response_ignored() {
    let raw = r#"{"channel":"subscriptionResponse","data":{"method":"subscribe","subscription":{"type":"l2Book","coin":"xyz:NVDA"}}}"#;
    let out = parse_ws_text_frame(raw).unwrap();
    assert!(out.is_none());
}

#[test]
fn adapter_parse_snapshot_json_fail_closed() {
    let adapter = fixture_adapter();
    let err = adapter
        .parse_snapshot_json(&load_fixture("l2book_schema_bad.json"))
        .unwrap_err();
    assert!(matches!(err, AdapterError::Schema(_)));
}

// ---------------------------------------------------------------------------
// Optional public live-net smoke (default feature off)
// ---------------------------------------------------------------------------

#[cfg(feature = "live-net")]
#[tokio::test]
async fn live_public_l2book_smoke_no_auth() {
    // Public info only — no API keys, no private endpoints.
    let adapter = HyperliquidAdapter::live();
    let id = VenueInstrumentId::new(VenueId::from_str(VENUE_CODE), "BTC");
    let snap = adapter
        .fetch_snapshot(&id)
        .await
        .expect("public l2Book for BTC");
    assert_eq!(snap.cursor, SequenceCursor::FullSnapshotNoSequence);
    assert_eq!(snap.schema_version, HL_SCHEMA_VERSION);
    assert!(
        !snap.bids.is_empty() || !snap.asks.is_empty(),
        "expected non-empty public book"
    );
    assert!(snap.source_event_time_ns.is_some());
}
