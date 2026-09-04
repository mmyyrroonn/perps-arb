//! Official Lighter order-book JSON parsing.
//!
//! REST `orderBookOrders`: individual orders with decimal **string** price / remaining size.
//! WS `order_book`: aggregated levels `{ "price": "...", "size": "..." }` plus
//! `begin_nonce` / `nonce` for PreviousCurrent continuity.
//!
//! Prices and sizes are never coerced via `f64`.

use core_domain::BookSideLevel;
use rust_decimal::Decimal;
use serde::Deserialize;
use std::collections::BTreeMap;
use std::str::FromStr;
use venue_api::{AdapterError, SequenceCursor};

use crate::sequence::{cursor_from_nonces, REST_BOOTSTRAP_CURSOR};

/// Schema version stamped on every Snapshot/Delta produced by this adapter.
pub const LIGHTER_SCHEMA_VERSION: u16 = 1;

// ---------------------------------------------------------------------------
// Wire types — REST orderBookOrders
// ---------------------------------------------------------------------------

/// Single resting order on the REST orderBookOrders response.
#[derive(Clone, Debug, Deserialize)]
pub struct LighterSimpleOrderWire {
    #[serde(default)]
    pub order_index: Option<u64>,
    #[serde(default)]
    pub order_id: Option<String>,
    /// Decimal string price.
    pub price: String,
    /// Remaining size at this order (decimal string).
    pub remaining_base_amount: String,
    #[serde(default)]
    pub initial_base_amount: Option<String>,
    /// Often 0 on public REST — not a reliable source event time.
    #[serde(default)]
    pub transaction_time: Option<i64>,
}

/// REST `GET /api/v1/orderBookOrders` body.
#[derive(Clone, Debug, Deserialize)]
pub struct LighterOrderBookOrdersWire {
    #[serde(default)]
    pub code: Option<i64>,
    #[serde(default)]
    pub total_asks: Option<u64>,
    #[serde(default)]
    pub total_bids: Option<u64>,
    #[serde(default)]
    pub asks: Vec<LighterSimpleOrderWire>,
    #[serde(default)]
    pub bids: Vec<LighterSimpleOrderWire>,
    /// Optional if future REST adds matching-engine nonces.
    #[serde(default)]
    pub begin_nonce: Option<u64>,
    #[serde(default)]
    pub nonce: Option<u64>,
    #[serde(default)]
    pub last_updated_at: Option<i64>,
}

// ---------------------------------------------------------------------------
// Wire types — WS order_book
// ---------------------------------------------------------------------------

/// Aggregated level on WS order_book updates.
#[derive(Clone, Debug, Deserialize)]
pub struct LighterWsLevelWire {
    pub price: String,
    pub size: String,
}

/// Inner `order_book` object on WS frames.
#[derive(Clone, Debug, Deserialize)]
pub struct LighterWsOrderBookInner {
    #[serde(default)]
    pub code: Option<i64>,
    #[serde(default)]
    pub asks: Vec<LighterWsLevelWire>,
    #[serde(default)]
    pub bids: Vec<LighterWsLevelWire>,
    #[serde(default)]
    pub offset: Option<u64>,
    pub nonce: u64,
    pub begin_nonce: u64,
    /// Microseconds UTC (matching-engine / API).
    #[serde(default)]
    pub last_updated_at: Option<i64>,
}

/// WS envelope for `update/order_book`.
#[derive(Clone, Debug, Deserialize)]
pub struct LighterWsOrderBookEnvelope {
    pub channel: String,
    #[serde(default)]
    pub offset: Option<u64>,
    pub order_book: LighterWsOrderBookInner,
    /// Outer timestamp (milliseconds).
    #[serde(default)]
    pub timestamp: Option<i64>,
    #[serde(default, rename = "type")]
    pub msg_type: Option<String>,
    #[serde(default)]
    pub last_updated_at: Option<i64>,
}

// ---------------------------------------------------------------------------
// Wire types — orderBooks metadata
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Deserialize)]
pub struct LighterMarketMetaWire {
    pub symbol: String,
    pub market_id: u32,
    #[serde(default)]
    pub market_type: Option<String>,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub supported_size_decimals: Option<u32>,
    #[serde(default)]
    pub supported_price_decimals: Option<u32>,
    #[serde(default)]
    pub min_base_amount: Option<String>,
    #[serde(default)]
    pub taker_fee: Option<String>,
    #[serde(default)]
    pub maker_fee: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct LighterOrderBooksWire {
    #[serde(default)]
    pub code: Option<i64>,
    #[serde(default)]
    pub order_books: Vec<LighterMarketMetaWire>,
}

// ---------------------------------------------------------------------------
// Parsed domain book
// ---------------------------------------------------------------------------

/// Kind of book message for the actor mailbox.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BookMsgKind {
    /// Full replace (REST snapshot or first WS frame after subscribe).
    Snapshot,
    /// Incremental level updates (size 0 = delete).
    Delta,
}

/// Parsed book ready for SnapshotMsg / DeltaMsg construction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedOrderBook {
    /// Market index as decimal string (native venue symbol for this adapter).
    pub market_id: String,
    pub kind: BookMsgKind,
    pub bids: Vec<BookSideLevel>,
    pub asks: Vec<BookSideLevel>,
    pub begin_nonce: Option<u64>,
    pub nonce: Option<u64>,
    /// `None` when the wire frame has no usable source time → non-strict books.
    pub source_event_time_ns: Option<i128>,
}

impl ParsedOrderBook {
    pub fn cursor(&self) -> SequenceCursor {
        match (self.begin_nonce, self.nonce) {
            (Some(b), Some(n)) => cursor_from_nonces(b, n),
            (None, Some(n)) => cursor_from_nonces(0, n),
            _ => REST_BOOTSTRAP_CURSOR,
        }
    }
}

// ---------------------------------------------------------------------------
// Parse entry points
// ---------------------------------------------------------------------------

/// Parse REST orderBookOrders JSON (order-level → aggregated L2).
///
/// REST does not carry matching-engine nonces or reliable source time; the
/// resulting book has `source_event_time_ns = None` (non-strict) and a
/// bootstrap PreviousCurrent cursor unless optional nonce fields appear.
pub fn parse_order_book_orders_json(
    market_id: &str,
    raw: &str,
) -> Result<ParsedOrderBook, AdapterError> {
    let wire: LighterOrderBookOrdersWire = serde_json::from_str(raw).map_err(|e| {
        AdapterError::Schema(format!(
            "orderBookOrders JSON decode failed (fail closed): {e}"
        ))
    })?;
    parse_order_book_orders_wire(market_id, wire)
}

pub fn parse_order_book_orders_wire(
    market_id: &str,
    wire: LighterOrderBookOrdersWire,
) -> Result<ParsedOrderBook, AdapterError> {
    if market_id.is_empty() {
        return Err(AdapterError::Schema("market_id is empty".into()));
    }

    let bids = aggregate_orders(&wire.bids, "bid")?;
    let asks = aggregate_orders(&wire.asks, "ask")?;
    check_not_crossed(&bids, &asks)?;

    // Prefer explicit last_updated_at (µs) if present; otherwise no source time.
    let source_event_time_ns = wire
        .last_updated_at
        .and_then(us_to_ns)
        .or_else(|| max_order_time_ns(&wire.bids, &wire.asks));

    Ok(ParsedOrderBook {
        market_id: market_id.to_string(),
        kind: BookMsgKind::Snapshot,
        bids,
        asks,
        begin_nonce: wire.begin_nonce,
        nonce: wire.nonce,
        source_event_time_ns,
    })
}

/// Parse a WS `update/order_book` JSON document.
///
/// `as_snapshot` is true for the first frame after subscribe/reconnect
/// (official full book); subsequent frames are deltas.
pub fn parse_ws_order_book_json(
    raw: &str,
    as_snapshot: bool,
) -> Result<ParsedOrderBook, AdapterError> {
    let env: LighterWsOrderBookEnvelope = serde_json::from_str(raw).map_err(|e| {
        AdapterError::Schema(format!(
            "order_book WS envelope decode failed (fail closed): {e}"
        ))
    })?;
    parse_ws_order_book_envelope(env, as_snapshot)
}

pub fn parse_ws_order_book_envelope(
    env: LighterWsOrderBookEnvelope,
    as_snapshot: bool,
) -> Result<ParsedOrderBook, AdapterError> {
    let market_id = parse_market_id_from_channel(&env.channel)?;
    let inner = env.order_book;

    let bids = parse_ws_side(&inner.bids, "bid", as_snapshot)?;
    let asks = parse_ws_side(&inner.asks, "ask", as_snapshot)?;
    if as_snapshot {
        check_not_crossed(&bids, &asks)?;
    }

    let source_event_time_ns = inner
        .last_updated_at
        .and_then(us_to_ns)
        .or_else(|| env.last_updated_at.and_then(us_to_ns))
        .or_else(|| env.timestamp.and_then(ms_to_ns));

    Ok(ParsedOrderBook {
        market_id,
        kind: if as_snapshot {
            BookMsgKind::Snapshot
        } else {
            BookMsgKind::Delta
        },
        bids,
        asks,
        begin_nonce: Some(inner.begin_nonce),
        nonce: Some(inner.nonce),
        source_event_time_ns,
    })
}

/// Parse orderBooks metadata JSON.
pub fn parse_order_books_json(raw: &str) -> Result<LighterOrderBooksWire, AdapterError> {
    serde_json::from_str(raw).map_err(|e| {
        AdapterError::Schema(format!("orderBooks JSON decode failed (fail closed): {e}"))
    })
}

/// Extract market_id from `order_book:110` or `order_book/110`.
pub fn parse_market_id_from_channel(channel: &str) -> Result<String, AdapterError> {
    let rest = channel
        .strip_prefix("order_book:")
        .or_else(|| channel.strip_prefix("order_book/"))
        .ok_or_else(|| {
            AdapterError::Schema(format!("expected order_book channel, got {channel:?}"))
        })?;
    if rest.is_empty() {
        return Err(AdapterError::Schema(
            "order_book channel missing market_id".into(),
        ));
    }
    // Validate numeric market_id.
    let _id: u32 = rest
        .parse()
        .map_err(|_| AdapterError::Schema(format!("invalid market_id in channel: {rest:?}")))?;
    Ok(rest.to_string())
}

// ---------------------------------------------------------------------------
// Level helpers
// ---------------------------------------------------------------------------

fn aggregate_orders(
    orders: &[LighterSimpleOrderWire],
    side: &str,
) -> Result<Vec<BookSideLevel>, AdapterError> {
    let mut map: BTreeMap<Decimal, Decimal> = BTreeMap::new();
    for (i, o) in orders.iter().enumerate() {
        let px = parse_decimal_string(&o.price).map_err(|e| {
            AdapterError::Schema(format!(
                "{side}[{i}].price invalid decimal {:?}: {e}",
                o.price
            ))
        })?;
        let sz = parse_decimal_string(&o.remaining_base_amount).map_err(|e| {
            AdapterError::Schema(format!(
                "{side}[{i}].remaining_base_amount invalid decimal {:?}: {e}",
                o.remaining_base_amount
            ))
        })?;
        if px <= Decimal::ZERO {
            return Err(AdapterError::Schema(format!(
                "{side}[{i}].price must be > 0, got {px}"
            )));
        }
        if sz < Decimal::ZERO {
            return Err(AdapterError::Schema(format!(
                "{side}[{i}].remaining_base_amount must be >= 0, got {sz}"
            )));
        }
        if sz.is_zero() {
            continue;
        }
        *map.entry(px).or_insert(Decimal::ZERO) += sz;
    }

    let mut levels: Vec<BookSideLevel> = map
        .into_iter()
        .map(|(unit_price_usd, canonical_qty)| BookSideLevel {
            unit_price_usd,
            canonical_qty,
        })
        .collect();

    // Bids: best (highest) first; asks: best (lowest) first.
    if side == "bid" {
        levels.sort_by_key(|level| std::cmp::Reverse(level.unit_price_usd));
    } else {
        levels.sort_by_key(|a| a.unit_price_usd);
    }
    Ok(levels)
}

fn parse_ws_side(
    levels: &[LighterWsLevelWire],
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
        // On full snapshot, omit zero-size; on delta, keep zero as delete.
        if drop_zero && sz.is_zero() {
            continue;
        }
        out.push(BookSideLevel {
            unit_price_usd: px,
            canonical_qty: sz,
        });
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

fn us_to_ns(us: i64) -> Option<i128> {
    if us <= 0 {
        return None;
    }
    (us as i128).checked_mul(1_000)
}

fn ms_to_ns(ms: i64) -> Option<i128> {
    if ms <= 0 {
        return None;
    }
    (ms as i128).checked_mul(1_000_000)
}

/// Max positive transaction_time across orders, if any look like ms timestamps.
fn max_order_time_ns(
    bids: &[LighterSimpleOrderWire],
    asks: &[LighterSimpleOrderWire],
) -> Option<i128> {
    let mut max: Option<i64> = None;
    for o in bids.iter().chain(asks.iter()) {
        if let Some(t) = o.transaction_time {
            if t > 0 {
                max = Some(max.map(|m| m.max(t)).unwrap_or(t));
            }
        }
    }
    max.and_then(ms_to_ns)
}

#[cfg(test)]
mod unit_tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn aggregate_rest_orders_by_price() {
        let raw = r#"{
            "code": 200,
            "bids": [
                {"price": "100.5", "remaining_base_amount": "1.0"},
                {"price": "100.5", "remaining_base_amount": "2.5"},
                {"price": "100.0", "remaining_base_amount": "3.0"}
            ],
            "asks": [
                {"price": "101.0", "remaining_base_amount": "1.5"}
            ]
        }"#;
        let p = parse_order_book_orders_json("110", raw).unwrap();
        assert_eq!(p.kind, BookMsgKind::Snapshot);
        assert_eq!(p.bids.len(), 2);
        assert_eq!(p.bids[0].unit_price_usd, dec!(100.5));
        assert_eq!(p.bids[0].canonical_qty, dec!(3.5));
        assert!(p.source_event_time_ns.is_none());
        assert_eq!(p.cursor(), REST_BOOTSTRAP_CURSOR);
    }

    #[test]
    fn reject_numeric_price_fail_closed() {
        let raw = r#"{"bids":[{"price":100.5,"remaining_base_amount":"1"}],"asks":[]}"#;
        let err = parse_order_book_orders_json("1", raw).unwrap_err();
        assert!(matches!(err, AdapterError::Schema(_)));
    }

    #[test]
    fn ws_nonce_cursor() {
        let raw = r#"{
            "channel":"order_book:110",
            "order_book":{
                "asks":[{"price":"208.42","size":"10.0"}],
                "bids":[{"price":"208.39","size":"12.5"}],
                "nonce":100,
                "begin_nonce":90,
                "last_updated_at":1720870000123000
            },
            "timestamp":1720870000123,
            "type":"update/order_book"
        }"#;
        let p = parse_ws_order_book_json(raw, true).unwrap();
        assert_eq!(p.market_id, "110");
        assert_eq!(p.begin_nonce, Some(90));
        assert_eq!(p.nonce, Some(100));
        assert_eq!(p.cursor(), cursor_from_nonces(90, 100));
        assert!(p.source_event_time_ns.is_some());
        assert_eq!(p.bids[0].unit_price_usd, dec!(208.39));
    }
}
