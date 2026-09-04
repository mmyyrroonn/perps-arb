//! Fixture-driven GRVT adapter recovery tests (Task 17).
//!
//! - Cold REST snapshot → Single seq=0, event_time ns → source_event_time_ns
//! - Gap / reorder sequence continuity
//! - Rebuild on reconnect; stale generation discarded
//! - Schema fail closed (non-string price)
//! - Optional live-net public smoke (default off)

use adapter_grvt::{
    accept_generation, cursor_from_seq, filter_stale_generation, parse_book_rest_json,
    parse_ws_book_json, parse_ws_text_frame, BookGenerationEpoch, GenerationTaggedBook,
    GrvtAdapter, GrvtSequencePolicy, GRVT_SCHEMA_VERSION, REST_SNAPSHOT_CURSOR, SNAPSHOT_SEQ,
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

fn fixture_adapter() -> GrvtAdapter {
    let book = load_fixture("book_rest_nvda.json");
    let meta = load_fixture("instruments_meta.json");
    let mut books = HashMap::new();
    books.insert("NVDA_USDT_Perp".into(), book);
    GrvtAdapter::fixture(books, Some(meta)).with_fixed_receive_ns(9_000_000_000)
}

fn nvda_id() -> VenueInstrumentId {
    VenueInstrumentId::new(VenueId::from_str(VENUE_CODE), "NVDA_USDT_Perp")
}

// ---------------------------------------------------------------------------
// Cold snapshot (REST) — seq=0, event_time ns
// ---------------------------------------------------------------------------

#[tokio::test]
async fn cold_snapshot_single_seq0_event_time_ns() {
    let adapter = fixture_adapter();
    assert_eq!(adapter.sequence_mode(), SequenceMode::Single);
    assert!(adapter.capabilities().supports_deltas);
    assert!(adapter.capabilities().has_source_event_time);
    assert_eq!(adapter.capabilities().venue_code, VENUE_CODE);

    let snap = adapter
        .fetch_snapshot(&nvda_id())
        .await
        .expect("cold snapshot");

    assert_eq!(snap.cursor, REST_SNAPSHOT_CURSOR);
    assert_eq!(
        snap.cursor,
        SequenceCursor::Single {
            current: SNAPSHOT_SEQ
        }
    );
    assert_eq!(snap.schema_version, GRVT_SCHEMA_VERSION);
    assert_eq!(snap.instrument.native_symbol, "NVDA_USDT_Perp");
    assert_eq!(snap.client_receive_time_ns, 9_000_000_000);

    // event_time string ns → source_event_time_ns (no unit conversion)
    assert_eq!(
        snap.source_event_time_ns,
        Some(1_720_870_000_123_000_000i128)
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
async fn event_time_ns_maps_to_source_event_time_ns() {
    let book = parse_book_rest_json(&load_fixture("book_rest_nvda.json")).expect("parse");
    assert_eq!(
        book.source_event_time_ns,
        Some(1_720_870_000_123_000_000i128)
    );

    let adapter = fixture_adapter();
    let snap = adapter.fetch_snapshot(&nvda_id()).await.expect("snapshot");
    assert_eq!(
        snap.source_event_time_ns,
        Some(1_720_870_000_123_000_000i128)
    );

    let hint = adapter.server_time_or_clock_hint().await.unwrap();
    assert!(matches!(
        hint,
        venue_api::ClockHint::ServerWallUtcNs(1_720_870_000_123_000_000)
    ));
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
            assert_eq!(s.cursor, REST_SNAPSHOT_CURSOR);
            assert!(s.source_event_time_ns.is_some());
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
    assert_eq!(by_base.get("NVDA"), Some(&"NVDA_USDT_Perp"));
    assert_eq!(by_base.get("TSLA"), Some(&"TSLA_USDT_Perp"));
    assert_eq!(by_base.get("HOOD"), Some(&"HOOD_USDT_Perp"));
    assert_eq!(
        by_base.get("MSFT"),
        Some(&"MSFT_USDT_Perp"),
        "discovery is venue-wide; M0 filtering belongs to app-monitor"
    );
    assert_eq!(by_base.get("MU"), Some(&"MU_USDT_Perp"));
    assert_eq!(by_base.get("SNDK"), Some(&"SNDK_USDT_Perp"));
    assert_eq!(by_base.get("CRCL"), Some(&"CRCL_USDT_Perp"));
    assert!(
        !by_base.contains_key("RFQONLY"),
        "RFQ-only instruments excluded"
    );
    assert!(
        !by_base.contains_key("BTC")
            || list
                .iter()
                .all(|m| m.id.native_symbol != "BTC_USDT_Fut_20Oct23"),
        "futures excluded"
    );
    // ETH perpetual with ORDERBOOK is included (discovery is not equity-filtered here).
    assert!(by_base.contains_key("ETH"));

    let hood = list
        .iter()
        .find(|meta| meta.base == "HOOD")
        .expect("HOOD discovery metadata");
    assert_eq!(hood.id.native_symbol, "HOOD_USDT_Perp");
    assert_eq!(hood.quote, "USDT");
    assert_eq!(hood.contract_multiplier, Decimal::ONE);
    assert_eq!(hood.tick_size, Decimal::from_str("0.01").unwrap());
    assert_eq!(hood.lot_size, Decimal::from_str("0.01").unwrap());
    assert_eq!(list.len(), 8);

    let fixture: serde_json::Value =
        serde_json::from_str(&load_fixture("instruments_meta.json")).expect("meta fixture JSON");
    let instruments = fixture["result"].as_array().expect("result array");
    let hood_wire = instruments
        .iter()
        .find(|entry| entry["instrument"] == "HOOD_USDT_Perp")
        .expect("HOOD wire metadata");
    assert_eq!(
        hood_wire["min_notional"].as_str(),
        Some("5.0"),
        "HOOD public min_notional snapshot"
    );
}

// ---------------------------------------------------------------------------
// Sequence continuity: continuous / gap / reorder
// ---------------------------------------------------------------------------

#[test]
fn seq_continuous_chain_snapshot_then_delta() {
    let snap = parse_ws_book_json(&load_fixture("book_ws_snapshot.json")).unwrap();
    let delta = parse_ws_book_json(&load_fixture("book_ws_delta_continuous.json")).unwrap();

    assert_eq!(snap.kind, adapter_grvt::BookMsgKind::Snapshot);
    assert_eq!(delta.kind, adapter_grvt::BookMsgKind::Delta);
    assert_eq!(snap.cursor(), cursor_from_seq(0));
    assert_eq!(delta.cursor(), cursor_from_seq(1));
    assert_eq!(
        GrvtSequencePolicy::is_continuous(&snap.cursor(), &delta.cursor()),
        Continuity::Continuous
    );
    assert_eq!(
        snap.source_event_time_ns,
        Some(1_720_870_000_123_000_000i128)
    );
    assert_eq!(
        delta.source_event_time_ns,
        Some(1_720_870_000_223_000_000i128)
    );
}

#[test]
fn seq_gap_forces_rebuild_signal() {
    let snap = parse_ws_book_json(&load_fixture("book_ws_snapshot.json")).unwrap();
    let gap = parse_ws_book_json(&load_fixture("book_ws_delta_gap.json")).unwrap();

    // Live v1.book.d: first delta after snapshot may jump (gateway stream).
    assert_eq!(
        GrvtSequencePolicy::is_continuous(&snap.cursor(), &gap.cursor()),
        Continuity::Continuous
    );
    // After a non-snapshot tip, jumps must still Gap (rebuild).
    let tip = cursor_from_seq(1);
    assert_eq!(
        GrvtSequencePolicy::is_continuous(&tip, &gap.cursor()),
        Continuity::Gap
    );
}

#[test]
fn seq_reorder_or_duplicate_is_stale() {
    // After continuous delta at 1, a second snapshot seq=0 is stale/duplicate.
    let delta = parse_ws_book_json(&load_fixture("book_ws_delta_continuous.json")).unwrap();
    let older = parse_ws_book_json(&load_fixture("book_ws_delta_reorder.json")).unwrap();

    assert_eq!(delta.sequence, 1);
    assert_eq!(older.sequence, 0);
    assert_eq!(
        GrvtSequencePolicy::is_continuous(&delta.cursor(), &older.cursor()),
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

    let book_g0 = parse_ws_book_json(&load_fixture("book_ws_snapshot.json")).unwrap();
    let msg0 = adapter
        .apply_tagged_book(BookGenerationEpoch(0), book_g0.clone())
        .expect("gen 0 accepted");
    match msg0 {
        BookWireMsg::Snapshot(s) => {
            assert_eq!(s.cursor, SequenceCursor::Single { current: 0 });
            assert!(s.source_event_time_ns.is_some());
        }
        BookWireMsg::Delta(_) => panic!("seq=0 is snapshot"),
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

    let book_g1 = parse_ws_book_json(&load_fixture("book_ws_snapshot.json")).unwrap();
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
            book: parse_ws_book_json(&load_fixture("book_ws_snapshot.json")).unwrap(),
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
            assert!(s.source_event_time_ns.is_some());
            assert_eq!(s.cursor, REST_SNAPSHOT_CURSOR);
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
            assert_eq!(s.instrument.native_symbol, "NVDA_USDT_Perp");
            assert_eq!(
                s.bids[0].unit_price_usd,
                Decimal::from_str("208.39").unwrap()
            );
            assert_eq!(s.source_event_time_ns, Some(1_720_870_000_123_000_000i128));
        }
        BookWireMsg::Delta(_) => panic!("rebuild must emit Snapshot"),
    }
}

// ---------------------------------------------------------------------------
// Schema fail closed
// ---------------------------------------------------------------------------

#[test]
fn schema_fail_closed_numeric_price() {
    let raw = load_fixture("book_schema_bad.json");
    let err = parse_book_rest_json(&raw).expect_err("numeric price must fail");
    assert!(
        matches!(err, AdapterError::Schema(_)),
        "expected Schema, got {err:?}"
    );
}

#[test]
fn schema_fail_closed_invalid_decimal_string() {
    let raw = r#"{"result":{"event_time":"1","instrument":"X","bids":[{"price":"not-a-number","size":"1"}],"asks":[{"price":"2","size":"1"}]}}"#;
    let err = parse_book_rest_json(raw).unwrap_err();
    assert!(matches!(err, AdapterError::Schema(_)));
}

#[test]
fn schema_fail_closed_crossed_book() {
    let raw = r#"{"result":{"event_time":"1","instrument":"X","bids":[{"price":"210","size":"1"}],"asks":[{"price":"200","size":"1"}]}}"#;
    let err = parse_book_rest_json(raw).unwrap_err();
    assert!(matches!(err, AdapterError::Schema(_)));
}

#[test]
fn schema_fail_closed_bad_event_time() {
    let raw = r#"{"result":{"event_time":"not-ns","instrument":"X","bids":[],"asks":[]}}"#;
    let err = parse_book_rest_json(raw).unwrap_err();
    assert!(matches!(err, AdapterError::Schema(_)));
}

#[test]
fn ws_subscribe_ack_ignored() {
    let raw = r#"{"stream":"v1.book.s","subs":["NVDA_USDT_Perp@50-10-10"],"unsubs":[]}"#;
    let out = parse_ws_text_frame(raw).unwrap();
    assert!(out.is_none());
}

#[test]
fn adapter_parse_snapshot_json_fail_closed() {
    let adapter = fixture_adapter();
    let err = adapter
        .parse_snapshot_json(&load_fixture("book_schema_bad.json"))
        .unwrap_err();
    assert!(matches!(err, AdapterError::Schema(_)));
}

#[test]
fn ws_delta_emits_delta_wire() {
    let adapter = fixture_adapter();
    let delta = parse_ws_book_json(&load_fixture("book_ws_delta_continuous.json")).unwrap();
    let msg = adapter
        .apply_tagged_book(BookGenerationEpoch(0), delta)
        .expect("accepted");
    match msg {
        BookWireMsg::Delta(d) => {
            assert_eq!(d.cursor, SequenceCursor::Single { current: 1 });
            assert_eq!(d.source_event_time_ns, Some(1_720_870_000_223_000_000i128));
        }
        BookWireMsg::Snapshot(_) => panic!("seq≥1 must be Delta"),
    }
}

// ---------------------------------------------------------------------------
// Optional public live-net smoke (default feature off)
// ---------------------------------------------------------------------------

#[cfg(feature = "live-net")]
#[tokio::test]
async fn live_public_book_smoke_no_auth() {
    // Public POST /full/v1/book only — no API keys, no private endpoints.
    let adapter = GrvtAdapter::live();
    let id = VenueInstrumentId::new(VenueId::from_str(VENUE_CODE), "NVDA_USDT_Perp");
    let snap = adapter
        .fetch_snapshot(&id)
        .await
        .expect("public book for NVDA_USDT_Perp");
    assert_eq!(snap.schema_version, GRVT_SCHEMA_VERSION);
    assert_eq!(
        snap.cursor,
        SequenceCursor::Single {
            current: SNAPSHOT_SEQ
        }
    );
    assert!(
        snap.source_event_time_ns.is_some(),
        "GRVT REST event_time must map to source_event_time_ns"
    );
    assert!(
        !snap.bids.is_empty() || !snap.asks.is_empty(),
        "expected non-empty public book"
    );
}
