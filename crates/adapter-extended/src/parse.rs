//! Official Extended order-book JSON parsing.
//!
//! REST `GET .../info/markets/{market}/orderbook`:
//! ```json
//! { "status":"OK", "data": { "market":"...", "bid":[{"qty","price"}], "ask":[...] } }
//! ```
//! No source timestamp → `source_event_time_ns = None` (non-strict / observation-only).
//!
//! WS `.../orderbooks/{market}`:
//! ```json
//! { "ts": <ms>, "type":"SNAPSHOT"|"DELTA", "data":{"m","b":[{"p","q","c"}],"a":[...]}, "seq": N }
//! ```
//! - `seq=1` first snapshot; subsequent must increase by 1 (gap → rebuild).
//! - `ts` epoch ms → `source_event_time_ns`.
//! - Level size prefers absolute `c` when present; else `q`.
//!
//! Prices/sizes are decimal **strings** (never `f64`).

use core_domain::BookSideLevel;
use rust_decimal::Decimal;
use serde::Deserialize;
use std::str::FromStr;
use venue_api::{AdapterError, SequenceCursor};

use crate::sequence::{cursor_from_seq, REST_BOOTSTRAP_CURSOR};

/// Schema version stamped on every Snapshot/Delta produced by this adapter.
pub const EXTENDED_SCHEMA_VERSION: u16 = 1;

// ---------------------------------------------------------------------------
// Wire types — REST orderbook
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Deserialize)]
pub struct ExtendedRestLevelWire {
    pub price: String,
    pub qty: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct ExtendedRestBookData {
    pub market: String,
    #[serde(default)]
    pub bid: Vec<ExtendedRestLevelWire>,
    #[serde(default)]
    pub ask: Vec<ExtendedRestLevelWire>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct ExtendedRestBookEnvelope {
    #[serde(default)]
    pub status: Option<String>,
    pub data: ExtendedRestBookData,
    #[serde(default)]
    pub error: Option<serde_json::Value>,
}

// ---------------------------------------------------------------------------
// Wire types — WS orderbooks
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Deserialize)]
pub struct ExtendedWsLevelWire {
    /// Price (decimal string).
    pub p: String,
    /// Size: absolute on SNAPSHOT; change on DELTA when `c` absent.
    pub q: String,
    /// Absolute size after update (preferred when present).
    #[serde(default)]
    pub c: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct ExtendedWsBookData {
    /// Market name.
    pub m: String,
    #[serde(default)]
    pub b: Vec<ExtendedWsLevelWire>,
    #[serde(default)]
    pub a: Vec<ExtendedWsLevelWire>,
    /// Optional duplicate type inside data.
    #[serde(default, rename = "t")]
    pub inner_type: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct ExtendedWsBookEnvelope {
    /// Epoch milliseconds when the system generated the data.
    pub ts: i64,
    /// `SNAPSHOT` or `DELTA`.
    #[serde(rename = "type")]
    pub msg_type: String,
    pub data: ExtendedWsBookData,
    /// Monotonic sequence; 1 = first snapshot.
    pub seq: u64,
}

// ---------------------------------------------------------------------------
// Wire types — markets discovery
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Deserialize)]
pub struct ExtendedTradingConfigWire {
    #[serde(default, rename = "minOrderSize")]
    pub min_order_size: Option<String>,
    #[serde(default, rename = "minOrderSizeChange")]
    pub min_order_size_change: Option<String>,
    #[serde(default, rename = "minPriceChange")]
    pub min_price_change: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct ExtendedMarketWire {
    pub name: String,
    #[serde(default, rename = "type")]
    pub market_type: Option<String>,
    #[serde(default, rename = "assetName")]
    pub asset_name: Option<String>,
    #[serde(default, rename = "assetPrecision")]
    pub asset_precision: Option<u32>,
    #[serde(default, rename = "collateralAssetName")]
    pub collateral_asset_name: Option<String>,
    #[serde(default)]
    pub active: Option<bool>,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default, rename = "isRfq")]
    pub is_rfq: Option<bool>,
    #[serde(default, rename = "tradingConfig")]
    pub trading_config: Option<ExtendedTradingConfigWire>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct ExtendedMarketsWire {
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub data: Vec<ExtendedMarketWire>,
}

// ---------------------------------------------------------------------------
// Parsed domain book
// ---------------------------------------------------------------------------

/// Kind of book message for the actor mailbox.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BookMsgKind {
    /// Full replace (REST snapshot or WS SNAPSHOT).
    Snapshot,
    /// Incremental level updates (size 0 = delete).
    Delta,
}

/// Parsed book ready for SnapshotMsg / DeltaMsg construction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedOrderBook {
    /// Native venue market (e.g. `NVDA_24_5-USD`).
    pub market: String,
    pub kind: BookMsgKind,
    /// Wire sequence when known; REST uses 0 bootstrap.
    pub sequence: u64,
    pub bids: Vec<BookSideLevel>,
    pub asks: Vec<BookSideLevel>,
    /// `None` when REST / missing ts → non-strict books.
    pub source_event_time_ns: Option<i128>,
}

impl ParsedOrderBook {
    pub fn cursor(&self) -> SequenceCursor {
        if self.sequence == 0 && matches!(self.kind, BookMsgKind::Snapshot) {
            // REST bootstrap path (no wire seq).
            REST_BOOTSTRAP_CURSOR
        } else {
            cursor_from_seq(self.sequence)
        }
    }
}

// ---------------------------------------------------------------------------
// Parse entry points
// ---------------------------------------------------------------------------

/// Parse REST orderbook JSON. Always Snapshot; no source time; seq bootstrap 0.
pub fn parse_orderbook_rest_json(raw: &str) -> Result<ParsedOrderBook, AdapterError> {
    let env: ExtendedRestBookEnvelope = serde_json::from_str(raw).map_err(|e| {
        AdapterError::Schema(format!(
            "orderbook REST JSON decode failed (fail closed): {e}"
        ))
    })?;
    if let Some(ref st) = env.status {
        if !st.eq_ignore_ascii_case("ok") {
            return Err(AdapterError::Schema(format!(
                "orderbook REST status not ok: {st:?}"
            )));
        }
    }
    if env.data.market.is_empty() {
        return Err(AdapterError::Schema("REST book market is empty".into()));
    }

    let bids = parse_rest_side(&env.data.bid, "bid", true)?;
    let asks = parse_rest_side(&env.data.ask, "ask", true)?;
    check_not_crossed(&bids, &asks)?;

    Ok(ParsedOrderBook {
        market: env.data.market,
        kind: BookMsgKind::Snapshot,
        sequence: 0,
        bids,
        asks,
        // REST has no source timestamp → non-strict / observation-only.
        source_event_time_ns: None,
    })
}

/// Parse a WS orderbooks stream JSON document.
pub fn parse_ws_orderbook_json(raw: &str) -> Result<ParsedOrderBook, AdapterError> {
    let env: ExtendedWsBookEnvelope = serde_json::from_str(raw).map_err(|e| {
        AdapterError::Schema(format!(
            "orderbook WS envelope decode failed (fail closed): {e}"
        ))
    })?;
    parse_ws_orderbook_envelope(env)
}

pub fn parse_ws_orderbook_envelope(
    env: ExtendedWsBookEnvelope,
) -> Result<ParsedOrderBook, AdapterError> {
    let kind = match env.msg_type.to_ascii_uppercase().as_str() {
        "SNAPSHOT" => BookMsgKind::Snapshot,
        "DELTA" => BookMsgKind::Delta,
        other => {
            return Err(AdapterError::Schema(format!(
                "unknown WS book type {other:?}"
            )));
        }
    };

    if env.data.m.is_empty() {
        return Err(AdapterError::Schema("WS book market (m) is empty".into()));
    }
    if env.seq == 0 {
        return Err(AdapterError::Schema(
            "WS seq must be >= 1 (1 = first snapshot)".into(),
        ));
    }

    let drop_zero = matches!(kind, BookMsgKind::Snapshot);
    let bids = parse_ws_side(&env.data.b, "bid", drop_zero)?;
    let asks = parse_ws_side(&env.data.a, "ask", drop_zero)?;
    if matches!(kind, BookMsgKind::Snapshot) {
        check_not_crossed(&bids, &asks)?;
    }

    let source_event_time_ns = parse_ts_ms_to_ns(env.ts)?;

    Ok(ParsedOrderBook {
        market: env.data.m,
        kind,
        sequence: env.seq,
        bids,
        asks,
        source_event_time_ns: Some(source_event_time_ns),
    })
}

/// Parse markets discovery JSON.
pub fn parse_markets_json(raw: &str) -> Result<ExtendedMarketsWire, AdapterError> {
    serde_json::from_str(raw)
        .map_err(|e| AdapterError::Schema(format!("markets JSON decode failed (fail closed): {e}")))
}

// ---------------------------------------------------------------------------
// Level / time helpers
// ---------------------------------------------------------------------------

fn parse_rest_side(
    levels: &[ExtendedRestLevelWire],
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
        let sz = parse_decimal_string(&lvl.qty).map_err(|e| {
            AdapterError::Schema(format!(
                "{side}[{i}].qty invalid decimal {:?}: {e}",
                lvl.qty
            ))
        })?;
        push_level(&mut out, side, i, px, sz, drop_zero)?;
    }
    sort_side(&mut out, side);
    Ok(out)
}

fn parse_ws_side(
    levels: &[ExtendedWsLevelWire],
    side: &str,
    drop_zero: bool,
) -> Result<Vec<BookSideLevel>, AdapterError> {
    let mut out = Vec::with_capacity(levels.len());
    for (i, lvl) in levels.iter().enumerate() {
        let px = parse_decimal_string(&lvl.p).map_err(|e| {
            AdapterError::Schema(format!("{side}[{i}].p invalid decimal {:?}: {e}", lvl.p))
        })?;
        // Prefer absolute `c`; fall back to `q`.
        let sz_raw = lvl.c.as_deref().unwrap_or(lvl.q.as_str());
        let sz = parse_decimal_string(sz_raw).map_err(|e| {
            AdapterError::Schema(format!("{side}[{i}] size invalid decimal {sz_raw:?}: {e}"))
        })?;
        push_level(&mut out, side, i, px, sz, drop_zero)?;
    }
    sort_side(&mut out, side);
    Ok(out)
}

fn push_level(
    out: &mut Vec<BookSideLevel>,
    side: &str,
    i: usize,
    px: Decimal,
    sz: Decimal,
    drop_zero: bool,
) -> Result<(), AdapterError> {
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
        return Ok(());
    }
    out.push(BookSideLevel {
        unit_price_usd: px,
        canonical_qty: sz,
    });
    Ok(())
}

fn sort_side(out: &mut [BookSideLevel], side: &str) {
    if side == "bid" {
        out.sort_by_key(|level| std::cmp::Reverse(level.unit_price_usd));
    } else {
        out.sort_by_key(|a| a.unit_price_usd);
    }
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

/// WS `ts` epoch milliseconds → nanoseconds.
pub fn parse_ts_ms_to_ns(ts_ms: i64) -> Result<i128, AdapterError> {
    if ts_ms <= 0 {
        return Err(AdapterError::Schema(format!(
            "ts must be > 0 ms, got {ts_ms}"
        )));
    }
    Ok((ts_ms as i128).saturating_mul(1_000_000))
}

/// Strip TradFi hours suffix `_HH_H` from assetName (`NVDA_24_5` → `NVDA`).
pub fn base_from_asset_name(asset: &str) -> String {
    let parts: Vec<&str> = asset.split('_').collect();
    if parts.len() >= 3 {
        let n = parts.len();
        let last_ok = parts[n - 1].chars().all(|c| c.is_ascii_digit());
        let prev_ok = parts[n - 2].chars().all(|c| c.is_ascii_digit());
        if last_ok && prev_ok {
            return parts[..n - 2].join("_");
        }
    }
    asset.to_string()
}

#[cfg(test)]
mod unit_tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn rest_snapshot_no_source_ts() {
        let raw = r#"{
            "status": "OK",
            "data": {
                "market": "NVDA_24_5-USD",
                "bid": [{"qty": "12.5", "price": "208.39"}],
                "ask": [{"qty": "10.0", "price": "208.42"}]
            }
        }"#;
        let p = parse_orderbook_rest_json(raw).unwrap();
        assert_eq!(p.kind, BookMsgKind::Snapshot);
        assert_eq!(p.sequence, 0);
        assert_eq!(p.cursor(), REST_BOOTSTRAP_CURSOR);
        assert!(p.source_event_time_ns.is_none());
        assert_eq!(p.bids[0].unit_price_usd, dec!(208.39));
        assert_eq!(p.asks[0].canonical_qty, dec!(10.0));
    }

    #[test]
    fn ws_snapshot_seq1_ts_ms() {
        let raw = r#"{
            "ts": 1701563440000,
            "type": "SNAPSHOT",
            "data": {
                "m": "NVDA_24_5-USD",
                "b": [{"p": "208.39", "q": "12.5", "c": "12.5"}],
                "a": [{"p": "208.42", "q": "10.0", "c": "10.0"}]
            },
            "seq": 1
        }"#;
        let p = parse_ws_orderbook_json(raw).unwrap();
        assert_eq!(p.kind, BookMsgKind::Snapshot);
        assert_eq!(p.sequence, 1);
        assert_eq!(p.source_event_time_ns, Some(1_701_563_440_000_000_000));
    }

    #[test]
    fn ws_delta_prefers_absolute_c() {
        let raw = r#"{
            "ts": 1701563441000,
            "type": "DELTA",
            "data": {
                "m": "NVDA_24_5-USD",
                "b": [{"p": "208.40", "q": "1.0", "c": "3.0"}],
                "a": [{"p": "208.42", "q": "-10.0", "c": "0"}]
            },
            "seq": 2
        }"#;
        let p = parse_ws_orderbook_json(raw).unwrap();
        assert_eq!(p.kind, BookMsgKind::Delta);
        assert_eq!(p.sequence, 2);
        assert_eq!(p.bids[0].canonical_qty, dec!(3.0));
        assert_eq!(p.asks[0].canonical_qty, Decimal::ZERO);
    }

    #[test]
    fn reject_numeric_price_fail_closed() {
        let raw = r#"{
            "status": "OK",
            "data": {
                "market": "X",
                "bid": [{"qty": "1", "price": 100.5}],
                "ask": []
            }
        }"#;
        let err = parse_orderbook_rest_json(raw).unwrap_err();
        assert!(matches!(err, AdapterError::Schema(_)));
    }

    #[test]
    fn base_from_asset_strips_hours() {
        assert_eq!(base_from_asset_name("NVDA_24_5"), "NVDA");
        assert_eq!(base_from_asset_name("BTC"), "BTC");
    }
}
