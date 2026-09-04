//! Fixture-driven Extended adapter recovery tests (Task 18).
//!
//! - Cold REST snapshot → Single bootstrap seq=0, no source time → non-strict
//! - WS SNAPSHOT seq=1 + DELTA +1 continuity; gap / reorder
//! - Rebuild on reconnect; stale generation discarded
//! - Schema fail closed (non-string price)
//! - Optional live-net public smoke (default off)

use adapter_extended::{
    accept_generation, cursor_from_seq, filter_stale_generation, parse_orderbook_rest_json,
    parse_ws_orderbook_json, parse_ws_text_frame, BookGenerationEpoch, ExtendedAdapter,
    ExtendedSequencePolicy, GenerationTaggedBook, EXTENDED_SCHEMA_VERSION, FIRST_WS_SNAPSHOT_SEQ,
    REST_BOOTSTRAP_CURSOR, VENUE_CODE,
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

fn fixture_adapter() -> ExtendedAdapter {
    let book = load_fixture("orderbook_rest_nvda.json");
    let meta = load_fixture("markets_meta.json");
    let mut books = HashMap::new();
    books.insert("NVDA_24_5-USD".into(), book);
    ExtendedAdapter::fixture(books, Some(meta)).with_fixed_receive_ns(9_000_000_000)
}

fn nvda_id() -> VenueInstrumentId {
    VenueInstrumentId::new(VenueId::from_str(VENUE_CODE), "NVDA_24_5-USD")
}

// ---------------------------------------------------------------------------
// Cold snapshot (REST) — no source ts → non-strict
// ---------------------------------------------------------------------------

#[tokio::test]
async fn cold_snapshot_rest_bootstrap_no_source_ts() {
    let adapter = fixture_adapter();
    assert_eq!(adapter.sequence_mode(), SequenceMode::Single);
    assert!(adapter.capabilities().supports_deltas);
    assert_eq!(adapter.capabilities().venue_code, VENUE_CODE);

    let snap = adapter
        .fetch_snapshot(&nvda_id())
        .await
        .expect("cold snapshot");

    assert_eq!(snap.cursor, REST_BOOTSTRAP_CURSOR);
    assert_eq!(snap.cursor, SequenceCursor::Single { current: 0 });
    assert_eq!(snap.schema_version, EXTENDED_SCHEMA_VERSION);
    assert_eq!(snap.instrument.native_symbol, "NVDA_24_5-USD");
    assert_eq!(snap.client_receive_time_ns, 9_000_000_000);

    // REST has no source timestamp → non-strict / observation-only.
    assert!(
        snap.source_event_time_ns.is_none(),
        "missing source time must leave source_event_time_ns None (non-strict)"
    );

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
async fn missing_source_time_is_non_strict() {
    let book = parse_orderbook_rest_json(&load_fixture("orderbook_rest_nvda.json")).expect("parse");
    assert!(book.source_event_time_ns.is_none());

    let adapter = fixture_adapter();
    let snap = adapter.fetch_snapshot(&nvda_id()).await.expect("snapshot");
    assert!(snap.source_event_time_ns.is_none());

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
    assert_eq!(by_base.get("NVDA"), Some(&"NVDA_24_5-USD"));
    assert_eq!(by_base.get("TSLA"), Some(&"TSLA_24_5-USD"));
    assert_eq!(by_base.get("MSFT"), Some(&"MSFT_24_5-USD"));
    assert_eq!(by_base.get("MU"), Some(&"MU_24_5-USD"));
    assert_eq!(by_base.get("SNDK"), Some(&"SNDK_24_5-USD"));
    assert_eq!(by_base.get("CRCL"), Some(&"CRCL_24_5-USD"));
    assert!(
        !by_base.contains_key("RFQONLY"),
        "RFQ-only markets excluded"
    );
    assert!(!by_base.contains_key("BTC"), "spot markets excluded");
    assert!(!by_base.contains_key("GONE"), "delisted markets excluded");
    assert_eq!(list.len(), 6, "M0 equity set");
}

// ---------------------------------------------------------------------------
// Sequence continuity: continuous / gap / reorder
// ---------------------------------------------------------------------------

#[test]
fn seq_continuous_chain_snapshot_then_delta() {
    let snap = parse_ws_orderbook_json(&load_fixture("orderbook_ws_snapshot.json")).unwrap();
    let delta =
        parse_ws_orderbook_json(&load_fixture("orderbook_ws_delta_continuous.json")).unwrap();

    assert_eq!(snap.kind, adapter_extended::BookMsgKind::Snapshot);
    assert_eq!(delta.kind, adapter_extended::BookMsgKind::Delta);
    assert_eq!(snap.cursor(), cursor_from_seq(FIRST_WS_SNAPSHOT_SEQ));
    assert_eq!(delta.cursor(), cursor_from_seq(2));
    assert_eq!(
        ExtendedSequencePolicy::is_continuous(&snap.cursor(), &delta.cursor()),
        Continuity::Continuous
    );
    // REST bootstrap → WS seq=1 is continuous.
    assert_eq!(
        ExtendedSequencePolicy::is_continuous(&REST_BOOTSTRAP_CURSOR, &snap.cursor()),
        Continuity::Continuous
    );
    assert_eq!(
        snap.source_event_time_ns,
        Some(1_701_563_440_000_000_000i128)
    );
    assert_eq!(
        delta.source_event_time_ns,
        Some(1_701_563_441_000_000_000i128)
    );
}

#[test]
fn seq_gap_forces_rebuild_signal() {
    let snap = parse_ws_orderbook_json(&load_fixture("orderbook_ws_snapshot.json")).unwrap();
    let gap = parse_ws_orderbook_json(&load_fixture("orderbook_ws_delta_gap.json")).unwrap();

    // seq 4 after seq 1 → Gap
    assert_eq!(
        ExtendedSequencePolicy::is_continuous(&snap.cursor(), &gap.cursor()),
        Continuity::Gap
    );
}

#[test]
fn seq_reorder_or_duplicate_is_stale() {
    // After continuous delta at 2, an older snapshot seq=1 is stale.
    let delta =
        parse_ws_orderbook_json(&load_fixture("orderbook_ws_delta_continuous.json")).unwrap();
    let older = parse_ws_orderbook_json(&load_fixture("orderbook_ws_delta_reorder.json")).unwrap();

    assert_eq!(delta.sequence, 2);
    assert_eq!(older.sequence, 1);
    assert_eq!(
        ExtendedSequencePolicy::is_continuous(&delta.cursor(), &older.cursor()),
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

    let book_g0 = parse_ws_orderbook_json(&load_fixture("orderbook_ws_snapshot.json")).unwrap();
    let msg0 = adapter
        .apply_tagged_book(BookGenerationEpoch(0), book_g0.clone())
        .expect("gen 0 accepted");
    match msg0 {
        BookWireMsg::Snapshot(s) => {
            assert_eq!(
                s.cursor,
                SequenceCursor::Single {
                    current: FIRST_WS_SNAPSHOT_SEQ
                }
            );
            assert!(s.source_event_time_ns.is_some());
        }
        BookWireMsg::Delta(_) => panic!("type SNAPSHOT is Snapshot"),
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

    let book_g1 = parse_ws_orderbook_json(&load_fixture("orderbook_ws_snapshot.json")).unwrap();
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
            book: parse_ws_orderbook_json(&load_fixture("orderbook_ws_snapshot.json")).unwrap(),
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
            assert_eq!(s.instrument.native_symbol, "NVDA_24_5-USD");
            assert_eq!(
                s.bids[0].unit_price_usd,
                Decimal::from_str("208.39").unwrap()
            );
            // REST rebuild still has no source ts.
            assert!(s.source_event_time_ns.is_none());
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
    let err = parse_orderbook_rest_json(&raw).expect_err("numeric price must fail");
    assert!(
        matches!(err, AdapterError::Schema(_)),
        "expected Schema, got {err:?}"
    );
}

#[test]
fn schema_fail_closed_invalid_decimal_string() {
    let raw = r#"{"status":"OK","data":{"market":"X","bid":[{"price":"not-a-number","qty":"1"}],"ask":[{"price":"2","qty":"1"}]}}"#;
    let err = parse_orderbook_rest_json(raw).unwrap_err();
    assert!(matches!(err, AdapterError::Schema(_)));
}

#[test]
fn schema_fail_closed_crossed_book() {
    let raw = r#"{"status":"OK","data":{"market":"X","bid":[{"price":"210","qty":"1"}],"ask":[{"price":"200","qty":"1"}]}}"#;
    let err = parse_orderbook_rest_json(raw).unwrap_err();
    assert!(matches!(err, AdapterError::Schema(_)));
}

#[test]
fn ws_control_without_seq_ignored() {
    let raw = r#"{"type":"PING","ts":1}"#;
    let out = parse_ws_text_frame(raw).unwrap();
    assert!(out.is_none());
}

#[test]
fn adapter_parse_snapshot_json_fail_closed() {
    let adapter = fixture_adapter();
    let err = adapter
        .parse_snapshot_json(&load_fixture("orderbook_schema_bad.json"))
        .unwrap_err();
    assert!(matches!(err, AdapterError::Schema(_)));
}

#[test]
fn ws_delta_emits_delta_wire() {
    let adapter = fixture_adapter();
    let delta =
        parse_ws_orderbook_json(&load_fixture("orderbook_ws_delta_continuous.json")).unwrap();
    let msg = adapter
        .apply_tagged_book(BookGenerationEpoch(0), delta)
        .expect("accepted");
    match msg {
        BookWireMsg::Delta(d) => {
            assert_eq!(d.cursor, SequenceCursor::Single { current: 2 });
            assert_eq!(d.source_event_time_ns, Some(1_701_563_441_000_000_000i128));
        }
        BookWireMsg::Snapshot(_) => panic!("type DELTA must be Delta"),
    }
}

// ---------------------------------------------------------------------------
// Optional public live-net smoke (default feature off)
// ---------------------------------------------------------------------------

#[cfg(feature = "live-net")]
#[tokio::test]
async fn live_public_book_smoke_no_auth() {
    // Public GET orderbook only — no API keys, no private endpoints.
    let adapter = ExtendedAdapter::live();
    let id = VenueInstrumentId::new(VenueId::from_str(VENUE_CODE), "NVDA_24_5-USD");
    let snap = adapter
        .fetch_snapshot(&id)
        .await
        .expect("public book for NVDA_24_5-USD");
    assert_eq!(snap.schema_version, EXTENDED_SCHEMA_VERSION);
    assert_eq!(snap.cursor, REST_BOOTSTRAP_CURSOR);
    // REST has no source ts.
    assert!(
        snap.source_event_time_ns.is_none(),
        "Extended REST orderbook has no source timestamp"
    );
    assert!(
        !snap.bids.is_empty() || !snap.asks.is_empty(),
        "expected non-empty public book"
    );
}
