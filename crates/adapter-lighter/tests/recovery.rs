//! Fixture-driven Lighter adapter recovery tests (Task 16).
//!
//! - Cold REST snapshot → PreviousCurrent bootstrap, no source time → non-strict
//! - Gap / reorder nonce continuity
//! - Rebuild on reconnect; stale generation discarded
//! - Schema fail closed (non-string price)
//! - Optional live-net public smoke (default off)

use adapter_lighter::{
    accept_generation, cursor_from_nonces, filter_stale_generation, parse_order_book_orders_json,
    parse_ws_order_book_json, parse_ws_text_frame, BookGenerationEpoch, GenerationTaggedBook,
    LighterAdapter, LighterSequencePolicy, LIGHTER_SCHEMA_VERSION, REST_BOOTSTRAP_CURSOR,
    VENUE_CODE,
};
use core_domain::VenueId;
use rust_decimal::Decimal;
use std::collections::HashMap;
use std::path::PathBuf;
use std::str::FromStr;
use tokio::sync::mpsc;
use venue_api::{
    AdapterError, BookWireMsg, Continuity, MarketDataAdapter, SequenceContinuity, SequenceCursor,
    SequenceMode, VenueInstrumentId,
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

fn fixture_adapter() -> LighterAdapter {
    let book = load_fixture("orderbook_orders_nvda.json");
    let meta = load_fixture("order_books_meta.json");
    let mut books = HashMap::new();
    books.insert("110".into(), book);
    LighterAdapter::fixture(books, Some(meta)).with_fixed_receive_ns(9_000_000_000)
}

fn nvda_id() -> VenueInstrumentId {
    VenueInstrumentId::new(VenueId::from_str(VENUE_CODE), "110")
}

// ---------------------------------------------------------------------------
// Cold snapshot (REST) — missing source time → non-strict
// ---------------------------------------------------------------------------

#[tokio::test]
async fn cold_snapshot_previous_current_bootstrap() {
    let adapter = fixture_adapter();
    assert_eq!(adapter.sequence_mode(), SequenceMode::PreviousCurrent);
    assert!(adapter.capabilities().supports_deltas);
    assert_eq!(adapter.capabilities().venue_code, VENUE_CODE);

    let snap = adapter
        .fetch_snapshot(&nvda_id())
        .await
        .expect("cold snapshot");

    assert_eq!(snap.cursor, REST_BOOTSTRAP_CURSOR);
    assert_eq!(snap.schema_version, LIGHTER_SCHEMA_VERSION);
    assert_eq!(snap.instrument.native_symbol, "110");
    assert_eq!(snap.client_receive_time_ns, 9_000_000_000);

    // REST fixture has transaction_time=0 → no source time → non-strict.
    assert!(
        snap.source_event_time_ns.is_none(),
        "missing source time must leave source_event_time_ns None (non-strict)"
    );

    // Aggregated bids at 208.39: 8.0 + 4.5 = 12.5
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
    assert_eq!(snap.bids.len(), 2);
    assert_eq!(snap.asks.len(), 3);
}

#[tokio::test]
async fn missing_source_time_is_non_strict() {
    let book = parse_order_book_orders_json("110", &load_fixture("orderbook_orders_nvda.json"))
        .expect("parse");
    assert!(book.source_event_time_ns.is_none());

    let adapter = fixture_adapter();
    let snap = adapter.fetch_snapshot(&nvda_id()).await.expect("snapshot");
    assert!(snap.source_event_time_ns.is_none());

    // Clock hint unknown when no source times observed.
    let hint = adapter.server_time_or_clock_hint().await.unwrap();
    assert!(matches!(hint, venue_api::ClockHint::Unknown));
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
            assert_eq!(s.cursor, REST_BOOTSTRAP_CURSOR);
            assert!(s.source_event_time_ns.is_none());
        }
        BookWireMsg::Delta(_) => panic!("cold REST path emits Snapshot, not Delta"),
    }
}

#[tokio::test]
async fn discover_instruments_from_meta_fixture() {
    let adapter = fixture_adapter();
    let list = adapter.discover_instruments().await.expect("meta");
    let by_base: HashMap<_, _> = list
        .iter()
        .map(|m| (m.base.as_str(), m.id.native_symbol.as_str()))
        .collect();
    assert_eq!(by_base.get("NVDA"), Some(&"110"));
    assert_eq!(by_base.get("TSLA"), Some(&"112"));
    assert_eq!(by_base.get("HOOD"), Some(&"108"));
    assert_eq!(
        by_base.get("MSFT"),
        Some(&"115"),
        "discovery is venue-wide; M0 filtering belongs to app-monitor"
    );
    assert!(
        !by_base.contains_key("GONE"),
        "inactive instruments excluded"
    );
    assert!(!by_base.contains_key("ETH/USDC"), "spot markets excluded");

    let hood = list
        .iter()
        .find(|meta| meta.base == "HOOD")
        .expect("HOOD discovery metadata");
    assert_eq!(hood.id.native_symbol, "108");
    assert_eq!(hood.quote, "USDC");
    assert_eq!(hood.contract_multiplier, Decimal::ONE);
    assert_eq!(hood.tick_size, Decimal::from_str("0.001").unwrap());
    assert_eq!(hood.lot_size, Decimal::from_str("0.001").unwrap());
    assert_eq!(list.len(), 7, "venue-wide active equity perps");

    let fixture: serde_json::Value =
        serde_json::from_str(&load_fixture("order_books_meta.json")).expect("meta fixture JSON");
    let markets = fixture["order_books"]
        .as_array()
        .expect("order_books array");
    for (symbol, minimum) in [("HOOD", "0.100"), ("TSLA", "0.0200"), ("CRCL", "0.100")] {
        let entry = markets
            .iter()
            .find(|entry| entry["symbol"] == symbol)
            .unwrap_or_else(|| panic!("missing {symbol} fixture entry"));
        assert_eq!(
            entry["min_base_amount"].as_str(),
            Some(minimum),
            "{symbol} public min_base_amount snapshot"
        );
    }
}

// ---------------------------------------------------------------------------
// Nonce continuity: continuous / gap / reorder
// ---------------------------------------------------------------------------

#[test]
fn nonce_continuous_chain() {
    let snap =
        parse_ws_order_book_json(&load_fixture("order_book_ws_snapshot.json"), true).unwrap();
    let delta =
        parse_ws_order_book_json(&load_fixture("order_book_ws_delta_continuous.json"), false)
            .unwrap();

    assert_eq!(snap.cursor(), cursor_from_nonces(90, 100));
    assert_eq!(delta.cursor(), cursor_from_nonces(100, 110));
    assert_eq!(
        LighterSequencePolicy::is_continuous(&snap.cursor(), &delta.cursor()),
        Continuity::Continuous
    );
    assert!(snap.source_event_time_ns.is_some());
}

#[test]
fn nonce_gap_forces_rebuild_signal() {
    let snap =
        parse_ws_order_book_json(&load_fixture("order_book_ws_snapshot.json"), true).unwrap();
    let gap =
        parse_ws_order_book_json(&load_fixture("order_book_ws_delta_gap.json"), false).unwrap();

    // begin_nonce 105 != prev.nonce 100
    assert_eq!(
        LighterSequencePolicy::is_continuous(&snap.cursor(), &gap.cursor()),
        Continuity::Gap
    );
}

#[test]
fn nonce_reorder_is_stale() {
    let snap =
        parse_ws_order_book_json(&load_fixture("order_book_ws_snapshot.json"), true).unwrap();
    let older =
        parse_ws_order_book_json(&load_fixture("order_book_ws_delta_reorder.json"), false).unwrap();

    // nonce 95 < prev.nonce 100
    assert_eq!(
        LighterSequencePolicy::is_continuous(&snap.cursor(), &older.cursor()),
        Continuity::StaleOrDuplicate
    );
}

// ---------------------------------------------------------------------------
// Reconnect discards old generation + republishes rebuild
// ---------------------------------------------------------------------------

#[tokio::test]
async fn reconnect_discards_old_generation() {
    let adapter = fixture_adapter();
    assert_eq!(adapter.generation_epoch(), BookGenerationEpoch(0));

    let book_g0 =
        parse_ws_order_book_json(&load_fixture("order_book_ws_snapshot.json"), true).unwrap();
    let msg0 = adapter
        .apply_tagged_book(BookGenerationEpoch(0), book_g0.clone())
        .expect("gen 0 accepted");
    match msg0 {
        BookWireMsg::Snapshot(s) => {
            assert_eq!(
                s.cursor,
                SequenceCursor::PreviousCurrent {
                    previous: 90,
                    current: 100
                }
            );
            assert!(s.source_event_time_ns.is_some());
        }
        BookWireMsg::Delta(_) => panic!("first frame is snapshot"),
    }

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

    let book_g1 =
        parse_ws_order_book_json(&load_fixture("order_book_ws_snapshot.json"), true).unwrap();
    let msg1 = adapter
        .apply_tagged_book(BookGenerationEpoch(1), book_g1)
        .expect("gen 1 accepted");
    assert!(matches!(msg1, BookWireMsg::Snapshot(_)));

    assert!(!accept_generation(
        BookGenerationEpoch(1),
        BookGenerationEpoch(0)
    ));
    assert!(filter_stale_generation(
        BookGenerationEpoch(1),
        GenerationTaggedBook {
            generation: BookGenerationEpoch(0),
            book: parse_ws_order_book_json(&load_fixture("order_book_ws_snapshot.json"), true)
                .unwrap(),
        }
    )
    .is_none());
}

#[tokio::test]
async fn reconnect_rebuild_republishes_on_same_channel() {
    let adapter = fixture_adapter();
    let (tx, mut rx) = mpsc::channel(8);
    adapter
        .subscribe_book(&nvda_id(), tx)
        .await
        .expect("subscribe");

    let cold = rx.recv().await.expect("cold snapshot");
    match cold {
        BookWireMsg::Snapshot(s) => {
            assert!(s.source_event_time_ns.is_none());
            assert_eq!(s.cursor, REST_BOOTSTRAP_CURSOR);
        }
        BookWireMsg::Delta(_) => panic!("expected snapshot"),
    }

    adapter
        .reconnect_and_rebuild(&nvda_id())
        .await
        .expect("reconnect");
    assert_eq!(adapter.generation_epoch(), BookGenerationEpoch(1));

    let rebuild = rx.recv().await.expect("rebuild snapshot on same channel");
    match rebuild {
        BookWireMsg::Snapshot(s) => {
            assert_eq!(s.instrument.native_symbol, "110");
            assert_eq!(
                s.bids[0].unit_price_usd,
                Decimal::from_str("208.39").unwrap()
            );
        }
        BookWireMsg::Delta(_) => panic!("rebuild must emit Snapshot"),
    }
}

// ---------------------------------------------------------------------------
// Schema fail closed
// ---------------------------------------------------------------------------

#[test]
fn schema_fail_closed_numeric_price() {
    let raw = load_fixture("orderbook_schema_bad.json");
    let err = parse_order_book_orders_json("110", &raw).expect_err("numeric price must fail");
    assert!(
        matches!(err, AdapterError::Schema(_)),
        "expected Schema, got {err:?}"
    );
}

#[test]
fn schema_fail_closed_invalid_decimal_string() {
    let raw = r#"{"bids":[{"price":"not-a-number","remaining_base_amount":"1"}],"asks":[{"price":"2","remaining_base_amount":"1"}]}"#;
    let err = parse_order_book_orders_json("110", raw).unwrap_err();
    assert!(matches!(err, AdapterError::Schema(_)));
}

#[test]
fn schema_fail_closed_crossed_book() {
    let raw = r#"{"bids":[{"price":"210","remaining_base_amount":"1"}],"asks":[{"price":"200","remaining_base_amount":"1"}]}"#;
    let err = parse_order_book_orders_json("110", raw).unwrap_err();
    assert!(matches!(err, AdapterError::Schema(_)));
}

#[test]
fn ws_control_frame_ignored() {
    let raw = r#"{"type":"ping"}"#;
    let out = parse_ws_text_frame(raw, true).unwrap();
    assert!(out.is_none());
}

#[test]
fn adapter_parse_snapshot_json_fail_closed() {
    let adapter = fixture_adapter();
    let err = adapter
        .parse_snapshot_json("110", &load_fixture("orderbook_schema_bad.json"))
        .unwrap_err();
    assert!(matches!(err, AdapterError::Schema(_)));
}

// ---------------------------------------------------------------------------
// Optional public live-net smoke (default feature off)
// ---------------------------------------------------------------------------

#[cfg(feature = "live-net")]
#[tokio::test]
async fn live_public_orderbook_smoke_no_auth() {
    // Public orderBookOrders only — no API keys, no private endpoints.
    let adapter = LighterAdapter::live();
    // NVDA market_id 110 on mainnet (re-verify if discovery drifts).
    let id = VenueInstrumentId::new(VenueId::from_str(VENUE_CODE), "110");
    let snap = adapter
        .fetch_snapshot(&id)
        .await
        .expect("public orderBookOrders for market 110");
    assert_eq!(snap.schema_version, LIGHTER_SCHEMA_VERSION);
    assert!(
        !snap.bids.is_empty() || !snap.asks.is_empty(),
        "expected non-empty public book"
    );
    // REST often omits source time → non-strict is allowed.
}
