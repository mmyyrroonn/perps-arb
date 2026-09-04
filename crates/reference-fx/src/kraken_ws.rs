//! Kraken Spot WebSocket v2 public ticker source for direct stablecoin/USD marks.
//!
//! Pricing freshness is deliberately separate from transport health. Heartbeats,
//! pongs, and subscription acknowledgements never renew a quote timestamp.

use crate::{
    evaluate_pricing, FxPair, FxPricingStatus, KrakenLiveConfig, QuoteFxSnapshot, UnpricedReason,
};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeSet, HashMap};
use std::str::FromStr;

pub const KRAKEN_WS_V2_URL: &str = "wss://ws.kraken.com/v2";
pub const KRAKEN_PROVIDER_VERSION: &str = "kraken-spot-ws-v2-ticker-bbo";
pub const KRAKEN_SYMBOLS: [&str; 2] = ["USDT/USD", "USDC/USD"];
const MAX_FUTURE_SOURCE_SKEW_NS: u128 = 2_000_000_000;

#[derive(Debug, thiserror::Error, Clone, PartialEq, Eq)]
pub enum KrakenWsError {
    #[error("Kraken WS JSON decode failed: {0}")]
    Json(String),
    #[error("Kraken WS protocol error: {0}")]
    Protocol(String),
    #[error("Kraken WS ticker schema error: {0}")]
    TickerSchema(String),
    #[error("Kraken WS transport error: {0}")]
    Transport(String),
}

impl KrakenWsError {
    pub fn is_recoverable_frame_error(&self) -> bool {
        matches!(self, Self::Json(_) | Self::TickerSchema(_))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KrakenSystemStatus {
    Online,
    CancelOnly,
    Maintenance,
    PostOnly,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KrakenWsEvent {
    Ticker(QuoteFxSnapshot),
    SubscriptionAck { pair: FxPair },
    Status(KrakenSystemStatus),
    Heartbeat,
    Pong,
}

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub enum KrakenTransportHealth {
    #[default]
    Disconnected,
    Connecting {
        generation: u64,
    },
    Connected {
        generation: u64,
    },
}

/// Stable pair-level mark fields persisted in the live FX audit payload.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct KrakenFxAuditMark {
    pub source_time_utc_ns: Option<i128>,
    pub receive_time_utc_ns: i128,
    pub bid: Decimal,
    pub ask: Decimal,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct KrakenFrameDiagnostics {
    #[serde(default)]
    pub cumulative_frame_drops: u64,
    #[serde(default)]
    pub consecutive_frame_drops: u32,
    #[serde(default)]
    pub last_soft_drop_receive_time_utc_ns: Option<i128>,
    #[serde(default)]
    pub last_frame_error: Option<String>,
}

/// Stable, network-free snapshot consumed by the app supervisor and raw ingress.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct KrakenFxAuditSnapshot {
    pub provider: String,
    pub endpoint: String,
    pub transport: String,
    pub system: Option<String>,
    pub generation: u64,
    pub last_inbound_receive_time_utc_ns: Option<i128>,
    #[serde(default)]
    pub frame_diagnostics: KrakenFrameDiagnostics,
    pub subscribed: Vec<String>,
    pub required: Vec<String>,
    pub ready: bool,
    pub priced: bool,
    pub reason: Option<UnpricedReason>,
    pub last_error: Option<String>,
    pub usdt_usd: Option<KrakenFxAuditMark>,
    pub usdc_usd: Option<KrakenFxAuditMark>,
}

#[derive(Clone, Debug, Default)]
pub struct KrakenFxState {
    transport: KrakenTransportHealth,
    generation: u64,
    system_status: Option<KrakenSystemStatus>,
    subscribed: BTreeSet<FxPair>,
    marks: HashMap<FxPair, QuoteFxSnapshot>,
    last_inbound_receive_time_utc_ns: Option<i128>,
    frame_diagnostics: KrakenFrameDiagnostics,
    last_error: Option<String>,
}

impl KrakenFxState {
    pub fn begin_connecting(&mut self) -> u64 {
        self.generation = self.generation.saturating_add(1);
        self.connecting(self.generation);
        self.generation
    }

    pub fn connecting(&mut self, generation: u64) {
        self.generation = self.generation.max(generation);
        self.transport = KrakenTransportHealth::Connecting {
            generation: self.generation,
        };
        self.system_status = None;
        self.subscribed.clear();
        self.marks.clear();
        self.last_inbound_receive_time_utc_ns = None;
        self.frame_diagnostics.consecutive_frame_drops = 0;
        self.last_error = None;
    }

    pub fn connected(&mut self, generation: u64) {
        self.generation = self.generation.max(generation);
        self.transport = KrakenTransportHealth::Connected {
            generation: self.generation,
        };
        self.system_status = None;
        self.subscribed.clear();
        self.marks.clear();
        self.last_inbound_receive_time_utc_ns = None;
        self.frame_diagnostics.consecutive_frame_drops = 0;
        self.last_error = None;
    }

    pub fn disconnected(&mut self, error: impl Into<String>) {
        self.transport = KrakenTransportHealth::Disconnected;
        self.system_status = None;
        self.subscribed.clear();
        self.marks.clear();
        self.last_inbound_receive_time_utc_ns = None;
        self.last_error = Some(error.into());
    }

    pub fn transport_health(&self) -> KrakenTransportHealth {
        self.transport.clone()
    }

    pub fn transport_ready(&self) -> bool {
        matches!(self.transport, KrakenTransportHealth::Connected { .. })
            && self.system_status == Some(KrakenSystemStatus::Online)
            && self.subscribed.len() == FxPair::ALL.len()
    }

    pub fn system_status(&self) -> Option<KrakenSystemStatus> {
        self.system_status
    }

    pub fn last_error(&self) -> Option<&str> {
        self.last_error.as_deref()
    }

    pub(crate) fn record_recoverable_frame_drop(
        &mut self,
        receive_time_utc_ns: i128,
        error: &KrakenWsError,
    ) -> u32 {
        self.frame_diagnostics.cumulative_frame_drops = self
            .frame_diagnostics
            .cumulative_frame_drops
            .saturating_add(1);
        self.frame_diagnostics.consecutive_frame_drops = self
            .frame_diagnostics
            .consecutive_frame_drops
            .saturating_add(1);
        self.frame_diagnostics.last_soft_drop_receive_time_utc_ns = Some(receive_time_utc_ns);
        self.frame_diagnostics.last_frame_error = Some(error.to_string());
        self.frame_diagnostics.consecutive_frame_drops
    }

    pub(crate) fn record_valid_text_event(&mut self) {
        self.frame_diagnostics.consecutive_frame_drops = 0;
    }

    pub fn mark(&self, pair: FxPair) -> Option<&QuoteFxSnapshot> {
        self.marks.get(&pair)
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn subscribed_pairs(&self) -> Vec<FxPair> {
        self.subscribed.iter().copied().collect()
    }

    pub fn audit_snapshot(
        &self,
        config: &KrakenLiveConfig,
        now_utc_ns: i128,
    ) -> KrakenFxAuditSnapshot {
        let pricing = evaluate_pricing(
            self.marks.get(&FxPair::UsdtUsd),
            self.marks.get(&FxPair::UsdcUsd),
            now_utc_ns,
            config.max_source_age_ms,
            config.max_pair_receive_skew_ms,
        );
        let config_valid = config.validate().is_ok();
        let ready = config_valid && self.transport_ready();
        let (priced, reason) = if !ready {
            (false, Some(UnpricedReason::NoHealthySource))
        } else {
            match pricing {
                FxPricingStatus::Priced { .. } => (true, None),
                FxPricingStatus::Unpriced { reason } => (false, Some(reason)),
            }
        };
        KrakenFxAuditSnapshot {
            provider: config.provider.clone(),
            endpoint: config.endpoint.clone(),
            transport: match self.transport {
                KrakenTransportHealth::Disconnected => "disconnected",
                KrakenTransportHealth::Connecting { .. } => "connecting",
                KrakenTransportHealth::Connected { .. } => "connected",
            }
            .into(),
            system: self.system_status.map(|status| {
                match status {
                    KrakenSystemStatus::Online => "online",
                    KrakenSystemStatus::CancelOnly => "cancel_only",
                    KrakenSystemStatus::Maintenance => "maintenance",
                    KrakenSystemStatus::PostOnly => "post_only",
                }
                .into()
            }),
            generation: self.generation,
            last_inbound_receive_time_utc_ns: self.last_inbound_receive_time_utc_ns,
            frame_diagnostics: self.frame_diagnostics.clone(),
            subscribed: self
                .subscribed
                .iter()
                .map(|pair| kraken_symbol_for_pair(*pair).into())
                .collect(),
            required: config.symbols.clone(),
            ready,
            priced,
            reason,
            last_error: self.last_error.clone(),
            usdt_usd: self
                .marks
                .get(&FxPair::UsdtUsd)
                .map(KrakenFxAuditMark::from),
            usdc_usd: self
                .marks
                .get(&FxPair::UsdcUsd)
                .map(KrakenFxAuditMark::from),
        }
    }

    /// Records the receive time of a parsed inbound WebSocket event without
    /// changing the BBO timestamp stored in a ticker event.
    pub fn apply_at(
        &mut self,
        event: KrakenWsEvent,
        receive_time_utc_ns: i128,
    ) -> Result<(), KrakenWsError> {
        if matches!(self.transport, KrakenTransportHealth::Connected { .. }) {
            self.last_inbound_receive_time_utc_ns = Some(
                self.last_inbound_receive_time_utc_ns
                    .map_or(receive_time_utc_ns, |previous| {
                        previous.max(receive_time_utc_ns)
                    }),
            );
        }
        self.apply(event)
    }

    pub fn apply(&mut self, event: KrakenWsEvent) -> Result<(), KrakenWsError> {
        match event {
            KrakenWsEvent::Ticker(mark) => {
                if matches!(self.transport, KrakenTransportHealth::Connected { .. })
                    && self.system_status == Some(KrakenSystemStatus::Online)
                {
                    self.marks.insert(mark.pair, mark);
                }
            }
            KrakenWsEvent::SubscriptionAck { pair } => {
                self.subscribed.insert(pair);
            }
            KrakenWsEvent::Heartbeat | KrakenWsEvent::Pong => {}
            KrakenWsEvent::Status(status) => {
                let was_online = self.system_status == Some(KrakenSystemStatus::Online);
                self.system_status = Some(status);
                if status != KrakenSystemStatus::Online || !was_online {
                    self.marks.clear();
                }
            }
        }
        Ok(())
    }

    pub fn pricing_status(&self, now_utc_ns: i128) -> FxPricingStatus {
        if !self.transport_ready() {
            return FxPricingStatus::Unpriced {
                reason: crate::UnpricedReason::NoHealthySource,
            };
        }
        evaluate_pricing(
            self.marks.get(&FxPair::UsdtUsd),
            self.marks.get(&FxPair::UsdcUsd),
            now_utc_ns,
            crate::DEFAULT_MAX_SOURCE_AGE_MS,
            crate::DEFAULT_MAX_PAIR_RECEIVE_SKEW_MS,
        )
    }
}

impl From<&QuoteFxSnapshot> for KrakenFxAuditMark {
    fn from(mark: &QuoteFxSnapshot) -> Self {
        Self {
            source_time_utc_ns: mark.source_time_utc_ns,
            receive_time_utc_ns: mark.receive_time_utc_ns,
            bid: mark.bid,
            ask: mark.ask,
        }
    }
}

fn kraken_symbol_for_pair(pair: FxPair) -> &'static str {
    match pair {
        FxPair::UsdtUsd => "USDT/USD",
        FxPair::UsdcUsd => "USDC/USD",
    }
}

pub fn kraken_ticker_subscribe_message(req_id: u64) -> Value {
    json!({
        "method": "subscribe",
        "params": {
            "channel": "ticker",
            "event_trigger": "bbo",
            "snapshot": true,
            "symbol": KRAKEN_SYMBOLS,
        },
        "req_id": req_id,
    })
}

pub fn kraken_ping_message(req_id: u64) -> Value {
    json!({ "method": "ping", "req_id": req_id })
}

pub fn next_kraken_reconnect_backoff(current_ms: u64, max_ms: u64) -> u64 {
    current_ms.saturating_mul(2).min(max_ms)
}

pub fn parse_kraken_ws_text(
    raw: &str,
    receive_time_utc_ns: i128,
) -> Result<KrakenWsEvent, KrakenWsError> {
    let value: Value = serde_json::from_str(raw).map_err(|e| KrakenWsError::Json(e.to_string()))?;

    if value.get("channel").and_then(Value::as_str) == Some("status") {
        let kind = required_protocol_str(&value, "type")?;
        if kind != "update" {
            return Err(KrakenWsError::Protocol(format!(
                "unsupported status type {kind:?}"
            )));
        }
        let data = value
            .get("data")
            .and_then(Value::as_array)
            .ok_or_else(|| KrakenWsError::Protocol("status data array missing".into()))?;
        if data.len() != 1 {
            return Err(KrakenWsError::Protocol(format!(
                "expected exactly one status item, got {}",
                data.len()
            )));
        }
        let status = match required_protocol_str(&data[0], "system")? {
            "online" => KrakenSystemStatus::Online,
            "cancel_only" => KrakenSystemStatus::CancelOnly,
            "maintenance" => KrakenSystemStatus::Maintenance,
            "post_only" => KrakenSystemStatus::PostOnly,
            other => {
                return Err(KrakenWsError::Protocol(format!(
                    "unsupported Kraken system status {other:?}"
                )))
            }
        };
        return Ok(KrakenWsEvent::Status(status));
    }

    if value.get("channel").and_then(Value::as_str) == Some("heartbeat") {
        return Ok(KrakenWsEvent::Heartbeat);
    }
    if value.get("method").and_then(Value::as_str) == Some("pong") {
        match value.get("success").and_then(Value::as_bool) {
            Some(true) => return Ok(KrakenWsEvent::Pong),
            Some(false) => {
                return Err(KrakenWsError::Protocol(protocol_error_text(&value, "pong")))
            }
            None => return Err(KrakenWsError::Protocol("pong success bool missing".into())),
        }
    }
    if value.get("method").and_then(Value::as_str) == Some("subscribe") {
        if value.get("success").and_then(Value::as_bool) != Some(true) {
            return Err(KrakenWsError::Protocol(protocol_error_text(
                &value,
                "subscribe",
            )));
        }
        let result = value
            .get("result")
            .ok_or_else(|| KrakenWsError::Protocol("subscribe result missing".into()))?;
        let channel = required_protocol_str(result, "channel")?;
        let event_trigger = optional_protocol_str(result, "event_trigger")?;
        let snapshot = required_protocol_bool(result, "snapshot")?;
        if channel != "ticker"
            || matches!(event_trigger, Some(trigger) if trigger != "bbo")
            || !snapshot
        {
            return Err(KrakenWsError::Protocol(
                "subscribe ack did not confirm ticker/bbo/snapshot=true".into(),
            ));
        }
        let symbol = required_protocol_str(result, "symbol")?;
        let pair = protocol_pair_from_kraken_symbol(symbol)?;
        return Ok(KrakenWsEvent::SubscriptionAck { pair });
    }
    if value.get("channel").and_then(Value::as_str) != Some("ticker") {
        return Err(KrakenWsError::Protocol(format!(
            "unexpected frame channel/method: {value}"
        )));
    }
    let kind = required_ticker_str(&value, "type")?;
    if kind != "snapshot" && kind != "update" {
        return Err(KrakenWsError::TickerSchema(format!(
            "unsupported ticker type {kind:?}"
        )));
    }
    let data = value
        .get("data")
        .and_then(Value::as_array)
        .ok_or_else(|| KrakenWsError::TickerSchema("ticker data array missing".into()))?;
    if data.len() != 1 {
        return Err(KrakenWsError::TickerSchema(format!(
            "expected exactly one ticker item, got {}",
            data.len()
        )));
    }
    let item = &data[0];
    let symbol = required_ticker_str(item, "symbol")?;
    let pair = pair_from_kraken_symbol(symbol)?;
    let bid = required_decimal(item, "bid")?;
    let ask = required_decimal(item, "ask")?;
    if bid <= Decimal::ZERO || ask <= Decimal::ZERO || bid > ask {
        return Err(KrakenWsError::TickerSchema(format!(
            "invalid {symbol} quote bid={bid} ask={ask}"
        )));
    }
    let timestamp = required_ticker_str(item, "timestamp")?;
    let source_time_utc_ns = parse_rfc3339_ns(timestamp)?;
    if source_time_utc_ns > receive_time_utc_ns
        && source_time_utc_ns.abs_diff(receive_time_utc_ns) > MAX_FUTURE_SOURCE_SKEW_NS
    {
        return Err(KrakenWsError::TickerSchema(format!(
            "source timestamp exceeds 2s future-skew tolerance: source={source_time_utc_ns} receive={receive_time_utc_ns}"
        )));
    }
    Ok(KrakenWsEvent::Ticker(QuoteFxSnapshot {
        pair,
        bid,
        ask,
        source: format!("kraken_ws_v2:{symbol}"),
        source_time_utc_ns: Some(source_time_utc_ns),
        receive_time_utc_ns,
        provider_version: KRAKEN_PROVIDER_VERSION.into(),
    }))
}

fn protocol_error_text(value: &Value, operation: &str) -> String {
    let detail = value
        .get("error")
        .and_then(Value::as_str)
        .unwrap_or("unspecified protocol failure");
    format!("{operation} failed: {detail}")
}

fn required_protocol_str<'a>(value: &'a Value, field: &str) -> Result<&'a str, KrakenWsError> {
    value
        .get(field)
        .and_then(Value::as_str)
        .ok_or_else(|| KrakenWsError::Protocol(format!("{field} string missing")))
}

fn optional_protocol_str<'a>(
    value: &'a Value,
    field: &str,
) -> Result<Option<&'a str>, KrakenWsError> {
    match value.get(field) {
        None => Ok(None),
        Some(Value::String(text)) => Ok(Some(text)),
        Some(_) => Err(KrakenWsError::Protocol(format!(
            "{field} string required when present"
        ))),
    }
}

fn required_protocol_bool(value: &Value, field: &str) -> Result<bool, KrakenWsError> {
    value
        .get(field)
        .and_then(Value::as_bool)
        .ok_or_else(|| KrakenWsError::Protocol(format!("{field} bool missing")))
}

fn required_ticker_str<'a>(value: &'a Value, field: &str) -> Result<&'a str, KrakenWsError> {
    value
        .get(field)
        .and_then(Value::as_str)
        .ok_or_else(|| KrakenWsError::TickerSchema(format!("{field} string missing")))
}

fn required_decimal(value: &Value, field: &str) -> Result<Decimal, KrakenWsError> {
    let raw = value
        .get(field)
        .ok_or_else(|| KrakenWsError::TickerSchema(format!("{field} missing")))?;
    let text = match raw {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        _ => {
            return Err(KrakenWsError::TickerSchema(format!(
                "{field} must be number or decimal string"
            )))
        }
    };
    Decimal::from_str(&text)
        .map_err(|e| KrakenWsError::TickerSchema(format!("invalid {field} {text:?}: {e}")))
}

fn protocol_pair_from_kraken_symbol(symbol: &str) -> Result<FxPair, KrakenWsError> {
    match symbol {
        "USDT/USD" => Ok(FxPair::UsdtUsd),
        "USDC/USD" => Ok(FxPair::UsdcUsd),
        other => Err(KrakenWsError::Protocol(format!(
            "unsupported Kraken FX subscription symbol {other:?}"
        ))),
    }
}

fn pair_from_kraken_symbol(symbol: &str) -> Result<FxPair, KrakenWsError> {
    match symbol {
        "USDT/USD" => Ok(FxPair::UsdtUsd),
        "USDC/USD" => Ok(FxPair::UsdcUsd),
        other => Err(KrakenWsError::TickerSchema(format!(
            "unsupported Kraken FX symbol {other:?}"
        ))),
    }
}

fn parse_rfc3339_ns(timestamp: &str) -> Result<i128, KrakenWsError> {
    let parsed = DateTime::parse_from_rfc3339(timestamp).map_err(|e| {
        KrakenWsError::TickerSchema(format!("invalid timestamp {timestamp:?}: {e}"))
    })?;
    let utc: DateTime<Utc> = parsed.with_timezone(&Utc);
    utc.timestamp_nanos_opt()
        .map(i128::from)
        .ok_or_else(|| KrakenWsError::TickerSchema(format!("timestamp out of range {timestamp:?}")))
}
