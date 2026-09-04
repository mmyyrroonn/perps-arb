//! Official Hyperliquid l2Book JSON parsing.
//!
//! Prices and sizes are decimal **strings** on the wire. We never coerce via `f64`.

use core_domain::BookSideLevel;
use rust_decimal::Decimal;
use serde::Deserialize;
use std::str::FromStr;
use venue_api::AdapterError;

/// Schema version stamped on every `SnapshotMsg` produced by this adapter.
pub const HL_SCHEMA_VERSION: u16 = 1;

/// Wire level: `{ "px": "...", "sz": "...", "n": <u32> }`.
#[derive(Clone, Debug, Deserialize)]
pub struct HlLevelWire {
    pub px: String,
    pub sz: String,
    /// Order count at the level (informational; not mapped into `BookSideLevel`).
    #[serde(default)]
    pub n: Option<u32>,
}

/// REST `l2Book` body / WS `data` payload.
///
/// ```json
/// { "coin": "xyz:NVDA", "time": 1754450974231, "levels": [ [bids...], [asks...] ] }
/// ```
#[derive(Clone, Debug, Deserialize)]
pub struct HlL2BookWire {
    pub coin: String,
    /// Exchange event time in milliseconds since Unix epoch.
    pub time: u64,
    /// Exactly two sides: index 0 = bids (best first), index 1 = asks (best first).
    pub levels: Vec<Vec<HlLevelWire>>,
}

/// WS envelope: `{ "channel": "l2Book", "data": { ... HlL2BookWire ... } }`.
#[derive(Clone, Debug, Deserialize)]
pub struct HlWsEnvelope {
    pub channel: String,
    pub data: HlL2BookWire,
}

/// Parsed book ready for `SnapshotMsg` construction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedL2Book {
    pub coin: String,
    /// `time` field converted to nanoseconds UTC.
    pub source_event_time_ns: i128,
    pub bids: Vec<BookSideLevel>,
    pub asks: Vec<BookSideLevel>,
}

impl ParsedL2Book {
    /// Source time in ms (original wire units).
    pub fn source_time_ms(&self) -> u64 {
        (self.source_event_time_ns / 1_000_000) as u64
    }
}

/// Parse a REST l2Book JSON document (no WS envelope).
pub fn parse_l2_book_json(raw: &str) -> Result<ParsedL2Book, AdapterError> {
    let wire: HlL2BookWire = serde_json::from_str(raw).map_err(|e| {
        AdapterError::Schema(format!("l2Book JSON decode failed (fail closed): {e}"))
    })?;
    parse_l2_book_wire(wire)
}

/// Parse a WS l2Book envelope JSON document.
pub fn parse_ws_l2_book_json(raw: &str) -> Result<ParsedL2Book, AdapterError> {
    let env: HlWsEnvelope = serde_json::from_str(raw).map_err(|e| {
        AdapterError::Schema(format!(
            "l2Book WS envelope decode failed (fail closed): {e}"
        ))
    })?;
    if env.channel != "l2Book" {
        return Err(AdapterError::Schema(format!(
            "expected channel l2Book, got {:?}",
            env.channel
        )));
    }
    parse_l2_book_wire(env.data)
}

/// Validate and convert a deserialised wire book into domain levels.
pub fn parse_l2_book_wire(wire: HlL2BookWire) -> Result<ParsedL2Book, AdapterError> {
    if wire.coin.is_empty() {
        return Err(AdapterError::Schema("l2Book coin is empty".into()));
    }
    if wire.levels.len() != 2 {
        return Err(AdapterError::Schema(format!(
            "l2Book levels must be [bids, asks] (len=2), got {}",
            wire.levels.len()
        )));
    }

    let bids = parse_side(&wire.levels[0], "bid")?;
    let asks = parse_side(&wire.levels[1], "ask")?;

    // Fail closed on crossed book (best bid > best ask) — indicates corrupt feed.
    if let (Some(bb), Some(ba)) = (bids.first(), asks.first()) {
        if bb.unit_price_usd > ba.unit_price_usd {
            return Err(AdapterError::Schema(format!(
                "l2Book crossed: best_bid {} > best_ask {}",
                bb.unit_price_usd, ba.unit_price_usd
            )));
        }
    }

    let source_event_time_ns = ms_to_ns(wire.time)?;

    Ok(ParsedL2Book {
        coin: wire.coin,
        source_event_time_ns,
        bids,
        asks,
    })
}

fn parse_side(levels: &[HlLevelWire], side: &str) -> Result<Vec<BookSideLevel>, AdapterError> {
    let mut out = Vec::with_capacity(levels.len());
    for (i, lvl) in levels.iter().enumerate() {
        let px = parse_decimal_string(&lvl.px).map_err(|e| {
            AdapterError::Schema(format!("{side}[{i}].px invalid decimal {:?}: {e}", lvl.px))
        })?;
        let sz = parse_decimal_string(&lvl.sz).map_err(|e| {
            AdapterError::Schema(format!("{side}[{i}].sz invalid decimal {:?}: {e}", lvl.sz))
        })?;
        if px <= Decimal::ZERO {
            return Err(AdapterError::Schema(format!(
                "{side}[{i}].px must be > 0, got {px}"
            )));
        }
        if sz < Decimal::ZERO {
            return Err(AdapterError::Schema(format!(
                "{side}[{i}].sz must be >= 0, got {sz}"
            )));
        }
        // Zero size levels are treated as absent (HL normally omits them).
        if sz.is_zero() {
            continue;
        }
        out.push(BookSideLevel {
            unit_price_usd: px,
            canonical_qty: sz,
        });
    }
    Ok(out)
}

/// Strict decimal-from-string; rejects empty and non-finite forms.
pub fn parse_decimal_string(s: &str) -> Result<Decimal, String> {
    let t = s.trim();
    if t.is_empty() {
        return Err("empty string".into());
    }
    // Explicitly reject NaN/Inf tokens if they ever appear as strings.
    let lower = t.to_ascii_lowercase();
    if lower == "nan" || lower == "inf" || lower == "-inf" || lower == "+inf" {
        return Err(format!("non-finite token {t:?}"));
    }
    Decimal::from_str(t).map_err(|e| e.to_string())
}

fn ms_to_ns(ms: u64) -> Result<i128, AdapterError> {
    let ns = i128::from(ms)
        .checked_mul(1_000_000)
        .ok_or_else(|| AdapterError::Schema(format!("time ms overflow: {ms}")))?;
    Ok(ns)
}

/// HIP-3 / main meta universe entry (subset used for discovery).
#[derive(Clone, Debug, Deserialize)]
pub struct HlUniverseEntry {
    pub name: String,
    #[serde(default)]
    pub sz_decimals: Option<u32>,
    #[serde(rename = "szDecimals", default)]
    pub sz_decimals_camel: Option<u32>,
    #[serde(default)]
    pub is_delisted: Option<bool>,
    #[serde(rename = "isDelisted", default)]
    pub is_delisted_camel: Option<bool>,
}

impl HlUniverseEntry {
    pub fn sz_decimals(&self) -> u32 {
        self.sz_decimals.or(self.sz_decimals_camel).unwrap_or(0)
    }

    pub fn is_delisted(&self) -> bool {
        self.is_delisted.or(self.is_delisted_camel).unwrap_or(false)
    }
}

#[derive(Clone, Debug, Deserialize)]
pub struct HlMetaWire {
    pub universe: Vec<HlUniverseEntry>,
}

/// Parse `meta` response JSON: `{ "universe": [ ... ] }`.
pub fn parse_meta_json(raw: &str) -> Result<HlMetaWire, AdapterError> {
    serde_json::from_str(raw)
        .map_err(|e| AdapterError::Schema(format!("meta JSON decode failed (fail closed): {e}")))
}

#[cfg(test)]
mod unit_tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn decimal_strings_not_f64() {
        // High-precision string must survive as Decimal, not f64 round-trip.
        let s = r#"{"coin":"BTC","time":1,"levels":[[{"px":"0.1","sz":"1.0","n":1}],[{"px":"0.2","sz":"1.0","n":1}]]}"#;
        let p = parse_l2_book_json(s).unwrap();
        assert_eq!(p.bids[0].unit_price_usd, dec!(0.1));
        assert_eq!(p.asks[0].unit_price_usd, dec!(0.2));
    }

    #[test]
    fn reject_numeric_px_fail_closed() {
        // Official wire uses strings; bare numbers fail schema.
        let s = r#"{"coin":"BTC","time":1,"levels":[[{"px":1.5,"sz":"1","n":1}],[{"px":"2","sz":"1","n":1}]]}"#;
        let err = parse_l2_book_json(s).unwrap_err();
        assert!(matches!(err, AdapterError::Schema(_)));
    }
}
