//! Official GRVT order-book JSON parsing (full encoding).
//!
//! REST `POST .../full/v1/book` body is wrapped in `{ "result": OrderbookLevels }`.
//! WS `v1.book.s` envelope: stream/selector/sequence_number + `feed` OrderbookLevels.
//!
//! - `event_time` is a **string** of unix nanoseconds → `source_event_time_ns`.
//! - Snapshot: `sequence_number = 0`; deltas: `sequence_number ≥ 1`, +1 monotonic.
//! - Prices and sizes are decimal **strings** (never coerced via `f64`).

use core_domain::BookSideLevel;
use rust_decimal::Decimal;
use serde::Deserialize;
use std::str::FromStr;
use venue_api::{AdapterError, SequenceCursor};

#[cfg(test)]
use crate::sequence::REST_SNAPSHOT_CURSOR;
use crate::sequence::{cursor_from_seq, SNAPSHOT_SEQ};

/// Schema version stamped on every Snapshot/Delta produced by this adapter.
pub const GRVT_SCHEMA_VERSION: u16 = 1;

// ---------------------------------------------------------------------------
// Wire types — OrderbookLevels (REST result / WS feed)
// ---------------------------------------------------------------------------

/// Single aggregated level.
#[derive(Clone, Debug, Deserialize)]
pub struct GrvtLevelWire {
    /// Decimal string price.
    pub price: String,
    /// Decimal string size (base units).
    pub size: String,
    #[serde(default)]
    pub num_orders: Option<u32>,
}

/// Shared book payload (REST `result` or WS `feed`).
#[derive(Clone, Debug, Deserialize)]
pub struct GrvtOrderbookLevelsWire {
    /// Unix nanoseconds as a decimal string.
    pub event_time: String,
    pub instrument: String,
    #[serde(default)]
    pub bids: Vec<GrvtLevelWire>,
    #[serde(default)]
    pub asks: Vec<GrvtLevelWire>,
}

/// REST `POST /full/v1/book` response envelope.
#[derive(Clone, Debug, Deserialize)]
pub struct GrvtBookRestEnvelope {
    pub result: GrvtOrderbookLevelsWire,
}

// ---------------------------------------------------------------------------
// Wire types — WS v1.book.s
// ---------------------------------------------------------------------------

/// WS feed data envelope for orderbook levels.
#[derive(Clone, Debug, Deserialize)]
pub struct GrvtWsBookEnvelope {
    pub stream: String,
    #[serde(default)]
    pub selector: Option<String>,
    /// Gateway sequence as a string (`"0"` snapshot, `"1"+` deltas).
    pub sequence_number: String,
    pub feed: GrvtOrderbookLevelsWire,
    #[serde(default)]
    pub prev_sequence_number: Option<String>,
}

// ---------------------------------------------------------------------------
// Wire types — instruments discovery
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Deserialize)]
pub struct GrvtInstrumentWire {
    pub instrument: String,
    #[serde(default)]
    pub instrument_hash: Option<String>,
    pub base: String,
    pub quote: String,
    #[serde(default)]
    pub kind: Option<String>,
    #[serde(default)]
    pub venues: Vec<String>,
    #[serde(default)]
    pub settlement_period: Option<String>,
    #[serde(default)]
    pub tick_size: Option<String>,
    #[serde(default)]
    pub min_size: Option<String>,
    #[serde(default)]
    pub base_decimals: Option<u32>,
    #[serde(default)]
    pub quote_decimals: Option<u32>,
    #[serde(default)]
    pub funding_interval_hours: Option<u32>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct GrvtInstrumentsWire {
    #[serde(default)]
    pub result: Vec<GrvtInstrumentWire>,
}

// ---------------------------------------------------------------------------
// Parsed domain book
// ---------------------------------------------------------------------------

/// Kind of book message for the actor mailbox.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BookMsgKind {
    /// Full replace (REST snapshot or WS seq=0).
    Snapshot,
    /// Incremental level updates (size 0 = delete).
    Delta,
}

/// Parsed book ready for SnapshotMsg / DeltaMsg construction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedOrderBook {
    /// Native venue instrument (e.g. `NVDA_USDT_Perp`).
    pub instrument: String,
    pub kind: BookMsgKind,
    pub sequence: u64,
    /// Wire `prev_sequence_number` when present (V8 chain validation).
    pub prev_sequence: Option<u64>,
    pub bids: Vec<BookSideLevel>,
    pub asks: Vec<BookSideLevel>,
    /// Always present on valid GRVT books (`event_time` is required).
    pub source_event_time_ns: Option<i128>,
}

impl ParsedOrderBook {
    pub fn cursor(&self) -> SequenceCursor {
        cursor_from_seq(self.sequence)
    }
}

// ---------------------------------------------------------------------------
// Parse entry points
// ---------------------------------------------------------------------------

/// Parse REST book JSON (`{ "result": { ... } }` or bare OrderbookLevels).
pub fn parse_book_rest_json(raw: &str) -> Result<ParsedOrderBook, AdapterError> {
    // Prefer wrapped envelope; fall back to bare levels for fixture flexibility.
    if let Ok(env) = serde_json::from_str::<GrvtBookRestEnvelope>(raw) {
        return parse_orderbook_levels(env.result, SNAPSHOT_SEQ);
    }
    let levels: GrvtOrderbookLevelsWire = serde_json::from_str(raw).map_err(|e| {
        AdapterError::Schema(format!("book REST JSON decode failed (fail closed): {e}"))
    })?;
    parse_orderbook_levels(levels, SNAPSHOT_SEQ)
}

/// Parse a WS `v1.book.d` JSON document (V8 normative stream only).
pub fn parse_ws_book_json(raw: &str) -> Result<ParsedOrderBook, AdapterError> {
    let env: GrvtWsBookEnvelope = serde_json::from_str(raw).map_err(|e| {
        AdapterError::Schema(format!("book WS envelope decode failed (fail closed): {e}"))
    })?;
    parse_ws_book_envelope(env)
}

pub fn parse_ws_book_envelope(env: GrvtWsBookEnvelope) -> Result<ParsedOrderBook, AdapterError> {
    // V8: hard-require normative delta stream; reject legacy `v1.book.s` and others.
    if env.stream != "v1.book.d" {
        return Err(AdapterError::Schema(format!(
            "rejected non-normative book stream {:?}; required v1.book.d",
            env.stream
        )));
    }
    let seq = parse_seq_string(&env.sequence_number)?;
    let prev_sequence = match env.prev_sequence_number.as_deref() {
        Some(s) => Some(parse_seq_string(s)?),
        None => None,
    };
    let mut book = parse_orderbook_levels(env.feed, seq)?;
    book.prev_sequence = prev_sequence;
    Ok(book)
}

/// Parse instruments discovery JSON.
pub fn parse_instruments_json(raw: &str) -> Result<GrvtInstrumentsWire, AdapterError> {
    serde_json::from_str(raw).map_err(|e| {
        AdapterError::Schema(format!("instruments JSON decode failed (fail closed): {e}"))
    })
}

fn parse_orderbook_levels(
    levels: GrvtOrderbookLevelsWire,
    sequence: u64,
) -> Result<ParsedOrderBook, AdapterError> {
    if levels.instrument.is_empty() {
        return Err(AdapterError::Schema("instrument is empty".into()));
    }

    let kind = if sequence == SNAPSHOT_SEQ {
        BookMsgKind::Snapshot
    } else {
        BookMsgKind::Delta
    };

    let drop_zero = matches!(kind, BookMsgKind::Snapshot);
    let bids = parse_side(&levels.bids, "bid", drop_zero)?;
    let asks = parse_side(&levels.asks, "ask", drop_zero)?;
    if matches!(kind, BookMsgKind::Snapshot) {
        check_not_crossed(&bids, &asks)?;
    }

    let source_event_time_ns = parse_event_time_ns(&levels.event_time)?;

    Ok(ParsedOrderBook {
        instrument: levels.instrument,
        kind,
        sequence,
        prev_sequence: None,
        bids,
        asks,
        source_event_time_ns: Some(source_event_time_ns),
    })
}

// ---------------------------------------------------------------------------
// Level / time helpers
// ---------------------------------------------------------------------------

fn parse_side(
    levels: &[GrvtLevelWire],
    side: &str,
    drop_zero: bool,
) -> Result<Vec<BookSideLevel>, AdapterError> {
    let mut out = Vec::with_capacity(levels.len());
    for (i, lvl) in levels.iter().enumerate() {
        let px = parse_decimal_string(&lvl.price).map_err(|e| {
            AdapterError::Schema(format!(
                "{side}[{i}].price invalid decimal {:?}: {e}",
                lvl.price
            ))
        })?;
        let sz = parse_decimal_string(&lvl.size).map_err(|e| {
            AdapterError::Schema(format!(
                "{side}[{i}].size invalid decimal {:?}: {e}",
                lvl.size
            ))
        })?;
        if px <= Decimal::ZERO {
            return Err(AdapterError::Schema(format!(
                "{side}[{i}].price must be > 0, got {px}"
            )));
        }
        if sz < Decimal::ZERO {
            return Err(AdapterError::Schema(format!(
                "{side}[{i}].size must be >= 0, got {sz}"
            )));
        }
        if drop_zero && sz.is_zero() {
            continue;
        }
        out.push(BookSideLevel {
            unit_price_usd: px,
            canonical_qty: sz,
        });
    }
    // Bids: best (highest) first; asks: best (lowest) first.
    if side == "bid" {
        out.sort_by_key(|level| std::cmp::Reverse(level.unit_price_usd));
    } else {
        out.sort_by_key(|a| a.unit_price_usd);
    }
    Ok(out)
}

fn check_not_crossed(bids: &[BookSideLevel], asks: &[BookSideLevel]) -> Result<(), AdapterError> {
    if let (Some(bb), Some(ba)) = (bids.first(), asks.first()) {
        if bb.unit_price_usd > ba.unit_price_usd {
            return Err(AdapterError::Schema(format!(
                "order book crossed: best_bid {} > best_ask {}",
                bb.unit_price_usd, ba.unit_price_usd
            )));
        }
    }
    Ok(())
}

/// Strict decimal-from-string; rejects empty and non-finite forms.
pub fn parse_decimal_string(s: &str) -> Result<Decimal, String> {
    let t = s.trim();
    if t.is_empty() {
        return Err("empty string".into());
    }
    let lower = t.to_ascii_lowercase();
    if lower == "nan" || lower == "inf" || lower == "-inf" || lower == "+inf" {
        return Err(format!("non-finite token {t:?}"));
    }
    Decimal::from_str(t).map_err(|e| e.to_string())
}

/// Parse GRVT `event_time` (unix ns as decimal string) → i128 ns.
pub fn parse_event_time_ns(s: &str) -> Result<i128, AdapterError> {
    let t = s.trim();
    if t.is_empty() {
        return Err(AdapterError::Schema("event_time is empty".into()));
    }
    let ns: i128 = t
        .parse()
        .map_err(|_| AdapterError::Schema(format!("event_time not an integer ns string: {t:?}")))?;
    if ns <= 0 {
        return Err(AdapterError::Schema(format!(
            "event_time must be > 0, got {ns}"
        )));
    }
    Ok(ns)
}

/// Parse sequence_number string → u64.
pub fn parse_seq_string(s: &str) -> Result<u64, AdapterError> {
    let t = s.trim();
    if t.is_empty() {
        return Err(AdapterError::Schema("sequence_number is empty".into()));
    }
    t.parse::<u64>()
        .map_err(|_| AdapterError::Schema(format!("sequence_number not a u64 string: {t:?}")))
}

/// Extract instrument from WS selector primary (`INSTR@...`).
pub fn parse_instrument_from_selector(selector: &str) -> Result<String, AdapterError> {
    let primary = selector.split('@').next().unwrap_or("").trim();
    if primary.is_empty() {
        return Err(AdapterError::Schema(format!(
            "invalid book selector: {selector:?}"
        )));
    }
    Ok(primary.to_string())
}

#[cfg(test)]
mod unit_tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn rest_snapshot_seq0_event_time_ns() {
        let raw = r#"{
            "result": {
                "event_time": "1720870000123000000",
                "instrument": "NVDA_USDT_Perp",
                "bids": [{"price": "208.39", "size": "12.5", "num_orders": 1}],
                "asks": [{"price": "208.42", "size": "10.0", "num_orders": 1}]
            }
        }"#;
        let p = parse_book_rest_json(raw).unwrap();
        assert_eq!(p.kind, BookMsgKind::Snapshot);
        assert_eq!(p.sequence, 0);
        assert_eq!(p.cursor(), REST_SNAPSHOT_CURSOR);
        assert_eq!(p.source_event_time_ns, Some(1_720_870_000_123_000_000));
        assert_eq!(p.bids[0].unit_price_usd, dec!(208.39));
        assert_eq!(p.asks[0].canonical_qty, dec!(10.0));
    }

    #[test]
    fn ws_delta_seq_and_delete_zero() {
        let raw = r#"{
            "stream": "v1.book.d",
            "selector": "NVDA_USDT_Perp@50",
            "sequence_number": "1",
            "prev_sequence_number": "0",
            "feed": {
                "event_time": "1720870000223000000",
                "instrument": "NVDA_USDT_Perp",
                "bids": [{"price": "208.40", "size": "3.0"}],
                "asks": [{"price": "208.42", "size": "0"}]
            }
        }"#;
        let p = parse_ws_book_json(raw).unwrap();
        assert_eq!(p.kind, BookMsgKind::Delta);
        assert_eq!(p.sequence, 1);
        assert_eq!(p.prev_sequence, Some(0));
        assert_eq!(p.asks[0].canonical_qty, Decimal::ZERO);
        assert_eq!(p.source_event_time_ns, Some(1_720_870_000_223_000_000));
    }

    #[test]
    fn reject_legacy_v1_book_s_body() {
        let raw = r#"{
            "stream": "v1.book.s",
            "selector": "NVDA_USDT_Perp@50-10-10",
            "sequence_number": "1",
            "feed": {
                "event_time": "1720870000223000000",
                "instrument": "NVDA_USDT_Perp",
                "bids": [{"price": "208.40", "size": "3.0"}],
                "asks": [{"price": "208.42", "size": "1.0"}]
            }
        }"#;
        let err = parse_ws_book_json(raw).unwrap_err();
        match err {
            AdapterError::Schema(m) => assert!(m.contains("v1.book.d"), "{m}"),
            other => panic!("expected Schema, got {other:?}"),
        }
    }

    #[test]
    fn reject_numeric_price_fail_closed() {
        let raw = r#"{
            "result": {
                "event_time": "1",
                "instrument": "X",
                "bids": [{"price": 100.5, "size": "1"}],
                "asks": []
            }
        }"#;
        let err = parse_book_rest_json(raw).unwrap_err();
        assert!(matches!(err, AdapterError::Schema(_)));
    }
}
