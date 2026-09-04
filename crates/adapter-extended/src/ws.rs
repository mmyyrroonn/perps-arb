//! Extended public WS helpers for orderbooks stream.
//!
//! Official stream base (SDK / docs):
//! `wss://api.starknet.extended.exchange/stream.extended.exchange/v1`
//!
//! Subscribe path: `GET /orderbooks/{market}` (full book; depth=1 for BBO only).
//! Continuity: seq=1 first SNAPSHOT; subsequent +1; gap → reconnect.
//! **No auth. No private channels.** User-Agent required.

use crate::parse::{parse_ws_orderbook_json, ParsedOrderBook};
use crate::sequence::BookGenerationEpoch;
use venue_api::{AdapterError, AdapterResult};

/// Default public WebSocket stream base (mainnet).
pub const DEFAULT_WS_URL: &str = "wss://api.starknet.extended.exchange/stream.extended.exchange/v1";

/// Full orderbook stream path segment.
pub const ORDERBOOKS_PATH: &str = "orderbooks";

/// Build the WS subscribe URL for a market (full book).
pub fn orderbook_stream_url(ws_base: &str, market: &str) -> String {
    let base = ws_base.trim_end_matches('/');
    format!("{base}/{ORDERBOOKS_PATH}/{market}")
}

/// Build the WS subscribe URL for best bid/ask only.
pub fn orderbook_bbo_stream_url(ws_base: &str, market: &str) -> String {
    format!("{}?depth=1", orderbook_stream_url(ws_base, market))
}

/// Subscribe "message" is path-based for Extended (no JSON subscribe frame).
/// Returned for parity with other adapters / logging.
pub fn subscribe_book_msg(market: &str) -> serde_json::Value {
    serde_json::json!({
        "stream": ORDERBOOKS_PATH,
        "market": market,
        "method": "subscribe_path",
        "url_path": format!("/{ORDERBOOKS_PATH}/{market}"),
    })
}

/// A parsed WS frame tagged with the generation epoch active at subscribe time.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GenerationTaggedBook {
    pub generation: BookGenerationEpoch,
    pub book: ParsedOrderBook,
}

/// Parse a raw WS text frame into a book message when applicable.
///
/// Control / heartbeat frames without `type`+`data`+`seq` return `Ok(None)`.
/// Schema violations fail closed as `AdapterError::Schema`.
pub fn parse_ws_text_frame(raw: &str) -> AdapterResult<Option<ParsedOrderBook>> {
    let v: serde_json::Value = serde_json::from_str(raw)
        .map_err(|e| AdapterError::Schema(format!("WS JSON decode failed (fail closed): {e}")))?;

    // Heartbeat / control: no type or no data.
    let msg_type = v.get("type").and_then(|t| t.as_str()).unwrap_or("");
    if msg_type.is_empty() {
        return Ok(None);
    }
    if v.get("data").is_none() || v.get("seq").is_none() {
        return Ok(None);
    }

    let upper = msg_type.to_ascii_uppercase();
    if upper == "SNAPSHOT" || upper == "DELTA" {
        let book = parse_ws_orderbook_json(raw)?;
        return Ok(Some(book));
    }

    tracing::debug!(msg_type = msg_type, "ignoring non-book WS type");
    Ok(None)
}

/// Drop messages whose generation no longer matches the active subscription.
pub fn filter_stale_generation(
    active: BookGenerationEpoch,
    msg: GenerationTaggedBook,
) -> Option<ParsedOrderBook> {
    if crate::sequence::accept_generation(active, msg.generation) {
        Some(msg.book)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stream_url_shape() {
        let u = orderbook_stream_url(DEFAULT_WS_URL, "NVDA_24_5-USD");
        assert!(u.ends_with("/orderbooks/NVDA_24_5-USD"));
        assert!(u.starts_with("wss://"));
    }

    #[test]
    fn subscribe_payload_shape() {
        let m = subscribe_book_msg("NVDA_24_5-USD");
        assert_eq!(m["stream"], ORDERBOOKS_PATH);
        assert_eq!(m["market"], "NVDA_24_5-USD");
    }

    #[test]
    fn heartbeat_ignored() {
        let raw = r#"{"type":"","ts":1}"#;
        // empty type → None
        assert!(parse_ws_text_frame(r#"{"ping":1}"#).unwrap().is_none());
        let _ = raw;
    }
}
