//! Coinbase Exchange public ticker wire support — **replay/fixture compat only**.
//!
//! Status (T21 decision, 2026-07-26): the live FX primary is **Kraken Spot
//! WS v2** (`config/reference_fx.toml`, ADR-0001 as amended). This module is
//! retained because:
//! - committed run directories / replay fixtures contain `venue: "coinbase"`
//!   frames recorded while Coinbase was primary — deterministic replay must
//!   keep parsing them indefinitely;
//! - the offline fixture FX path and pricing-health tests exercise this wire
//!   shape.
//!
//! It must **not** be wired as the live primary again without an ADR update.
//!
//! Historical endpoint (original ADR 0001):
//! `GET https://api.exchange.coinbase.com/products/{id}/ticker`
//! Response fields used: `bid`, `ask`, `time` (RFC3339). No auth.

use crate::adapter::{FxError, FxPair, FxResult, QuoteFxSnapshot};
use crate::health::{
    evaluate_pricing, FxPricingStatus, DEFAULT_MAX_PAIR_RECEIVE_SKEW_MS, DEFAULT_MAX_SOURCE_AGE_MS,
};
use crate::kraken_runner::KrakenReconnectPolicy;
use crate::kraken_ws::{KRAKEN_PROVIDER_VERSION, KRAKEN_SYMBOLS, KRAKEN_WS_V2_URL};
use chrono::{DateTime, Utc};
use core_domain::domain_hash;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::str::FromStr;
use std::time::Duration;

/// Wire format for Coinbase Exchange product ticker.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct CoinbaseTickerWire {
    pub bid: String,
    pub ask: String,
    #[serde(default)]
    pub price: Option<String>,
    #[serde(default)]
    pub time: Option<String>,
    #[serde(default)]
    pub trade_id: Option<u64>,
    #[serde(default)]
    pub size: Option<String>,
    #[serde(default)]
    pub volume: Option<String>,
}

/// One offline fixture tick used by tests and replay without network.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FixtureTick {
    pub pair: FxPair,
    pub bid: Decimal,
    pub ask: Decimal,
    pub source_time_utc_ns: Option<i128>,
    pub receive_time_utc_ns: i128,
}

/// Runtime mode: live HTTP or offline fixtures.
#[derive(Clone, Debug)]
pub enum FxSourceMode {
    /// Live Coinbase public REST (not used in unit tests).
    Live,
    /// Deterministic offline ticks keyed by pair.
    Fixture(HashMap<FxPair, FixtureTick>),
}

/// Loaded `reference_fx.toml` settings.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReferenceFxConfig {
    pub config_version: String,
    pub provider_version: String,
    pub max_source_age_ms: u64,
    pub max_pair_receive_skew_ms: u64,
    #[serde(default)]
    pub allow_unit_stablecoin_assumption: bool,
    pub primary: PrimaryConfig,
    #[serde(default)]
    pub fallback: Option<FallbackConfig>,
    #[serde(default)]
    pub kraken_live: Option<KrakenLiveConfig>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrimaryConfig {
    pub name: String,
    pub base_url: String,
    pub ticker_path_template: String,
    #[serde(default)]
    pub verified_at_utc: Option<String>,
    #[serde(default)]
    pub pairs: Vec<PairConfig>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PairConfig {
    pub fx_pair: String,
    pub product_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct FallbackConfig {
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub base_url: String,
    #[serde(default)]
    pub enabled_for_stablecoins: bool,
    #[serde(default)]
    pub notes: String,
}

/// Exact public Kraken Spot WebSocket v2 policy used by live runtime.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct KrakenLiveConfig {
    pub provider: String,
    pub endpoint: String,
    pub channel: String,
    pub event_trigger: String,
    pub symbols: Vec<String>,
    pub max_source_age_ms: u64,
    pub max_pair_receive_skew_ms: u64,
    pub reconnect_initial_backoff_ms: u64,
    pub reconnect_max_backoff_ms: u64,
    pub read_timeout_ms: u64,
}

impl KrakenLiveConfig {
    pub fn validate(&self) -> FxResult<()> {
        if self.provider != KRAKEN_PROVIDER_VERSION {
            return Err(FxError::Config(format!(
                "Kraken provider must be {KRAKEN_PROVIDER_VERSION:?}"
            )));
        }
        if self.endpoint != KRAKEN_WS_V2_URL {
            return Err(FxError::Config(format!(
                "Kraken endpoint must be {KRAKEN_WS_V2_URL:?}"
            )));
        }
        if self.channel != "ticker" || self.event_trigger != "bbo" {
            return Err(FxError::Config(
                "Kraken live feed must use ticker with event_trigger=bbo".into(),
            ));
        }
        let symbols: Vec<&str> = self.symbols.iter().map(String::as_str).collect();
        if symbols != KRAKEN_SYMBOLS {
            return Err(FxError::Config(format!(
                "Kraken symbols must be exactly {:?}",
                KRAKEN_SYMBOLS
            )));
        }
        if self.max_source_age_ms != DEFAULT_MAX_SOURCE_AGE_MS
            || self.max_pair_receive_skew_ms != DEFAULT_MAX_PAIR_RECEIVE_SKEW_MS
        {
            return Err(FxError::Config(format!(
                "Kraken freshness limits must be exactly source_age={}ms receive_skew={}ms",
                DEFAULT_MAX_SOURCE_AGE_MS, DEFAULT_MAX_PAIR_RECEIVE_SKEW_MS
            )));
        }
        if self.reconnect_initial_backoff_ms == 0
            || self.reconnect_initial_backoff_ms > self.reconnect_max_backoff_ms
        {
            return Err(FxError::Config(
                "Kraken reconnect backoff must satisfy 0 < initial <= max".into(),
            ));
        }
        if self.read_timeout_ms == 0 {
            return Err(FxError::Config(
                "Kraken read_timeout_ms must be greater than zero".into(),
            ));
        }
        Ok(())
    }

    pub fn reconnect_policy(&self) -> KrakenReconnectPolicy {
        KrakenReconnectPolicy {
            initial_backoff: Duration::from_millis(self.reconnect_initial_backoff_ms),
            max_backoff: Duration::from_millis(self.reconnect_max_backoff_ms),
            read_timeout: Duration::from_millis(self.read_timeout_ms),
        }
    }
}

impl Default for KrakenLiveConfig {
    fn default() -> Self {
        Self {
            provider: KRAKEN_PROVIDER_VERSION.into(),
            endpoint: KRAKEN_WS_V2_URL.into(),
            channel: "ticker".into(),
            event_trigger: "bbo".into(),
            symbols: KRAKEN_SYMBOLS
                .iter()
                .map(|symbol| (*symbol).into())
                .collect(),
            max_source_age_ms: DEFAULT_MAX_SOURCE_AGE_MS,
            max_pair_receive_skew_ms: DEFAULT_MAX_PAIR_RECEIVE_SKEW_MS,
            reconnect_initial_backoff_ms: 100,
            reconnect_max_backoff_ms: 5_000,
            read_timeout_ms: 30_000,
        }
    }
}

impl ReferenceFxConfig {
    pub fn load_from_path(path: impl AsRef<Path>) -> FxResult<Self> {
        let text = fs::read_to_string(path.as_ref())
            .map_err(|e| FxError::Config(format!("read {}: {e}", path.as_ref().display())))?;
        Self::parse_toml(&text)
    }

    pub fn parse_toml(text: &str) -> FxResult<Self> {
        let cfg: Self = toml::from_str(text).map_err(|e| FxError::Config(e.to_string()))?;
        if cfg.allow_unit_stablecoin_assumption {
            return Err(FxError::UnitStableForbidden);
        }
        if cfg.max_source_age_ms == 0 {
            return Err(FxError::Config("max_source_age_ms must be > 0".into()));
        }
        if cfg.kraken_live.is_some() {
            cfg.kraken_live_config()?;
        }
        Ok(cfg)
    }

    pub fn kraken_live_config(&self) -> FxResult<&KrakenLiveConfig> {
        if self.allow_unit_stablecoin_assumption {
            return Err(FxError::UnitStableForbidden);
        }
        let live = self.kraken_live.as_ref().ok_or_else(|| {
            FxError::Config("kraken_live config is required for live mode".into())
        })?;
        live.validate()?;
        if self.provider_version != live.provider {
            return Err(FxError::Config(
                "provider_version must match kraken_live.provider".into(),
            ));
        }
        if self.max_source_age_ms != live.max_source_age_ms
            || self.max_pair_receive_skew_ms != live.max_pair_receive_skew_ms
        {
            return Err(FxError::Config(
                "legacy and kraken_live freshness limits must match".into(),
            ));
        }
        Ok(live)
    }

    pub fn product_id_for(&self, pair: FxPair) -> Option<&str> {
        self.primary
            .pairs
            .iter()
            .find(|p| FxPair::parse(&p.fx_pair) == Some(pair))
            .map(|p| p.product_id.as_str())
    }

    pub fn ticker_url(&self, pair: FxPair) -> FxResult<String> {
        let product = self
            .product_id_for(pair)
            .unwrap_or_else(|| pair.coinbase_product_id());
        let path = self
            .primary
            .ticker_path_template
            .replace("{product_id}", product);
        let base = self.primary.base_url.trim_end_matches('/');
        Ok(format!("{base}{path}"))
    }

    /// Structural digest of FX provider policy (enters structural_config_hash).
    ///
    /// Covers provider identity, age/skew gates, the legacy pair map, and the
    /// exact Kraken endpoint/channel/BBO/symbol/reconnect/read-timeout policy.
    /// Unit-stable assumption is hashed even though live validation forbids it.
    pub fn structural_hash(&self) -> [u8; 32] {
        let mut pairs = self.primary.pairs.clone();
        pairs.sort_by(|a, b| a.fx_pair.cmp(&b.fx_pair));

        let mut parts: Vec<Vec<u8>> = vec![
            b"fx_structural_v2".to_vec(),
            self.config_version.as_bytes().to_vec(),
            self.provider_version.as_bytes().to_vec(),
            self.max_source_age_ms.to_le_bytes().to_vec(),
            self.max_pair_receive_skew_ms.to_le_bytes().to_vec(),
            [u8::from(self.allow_unit_stablecoin_assumption)].to_vec(),
            self.primary.name.as_bytes().to_vec(),
            self.primary.base_url.as_bytes().to_vec(),
            self.primary.ticker_path_template.as_bytes().to_vec(),
        ];
        for p in &pairs {
            parts.push(b"fx_pair".to_vec());
            parts.push(p.fx_pair.as_bytes().to_vec());
            parts.push(p.product_id.as_bytes().to_vec());
        }
        if let Some(live) = &self.kraken_live {
            parts.push(b"kraken_live".to_vec());
            parts.push(live.provider.as_bytes().to_vec());
            parts.push(live.endpoint.as_bytes().to_vec());
            parts.push(live.channel.as_bytes().to_vec());
            parts.push(live.event_trigger.as_bytes().to_vec());
            for symbol in &live.symbols {
                parts.push(b"kraken_symbol".to_vec());
                parts.push(symbol.as_bytes().to_vec());
            }
            parts.push(live.max_source_age_ms.to_le_bytes().to_vec());
            parts.push(live.max_pair_receive_skew_ms.to_le_bytes().to_vec());
            parts.push(live.reconnect_initial_backoff_ms.to_le_bytes().to_vec());
            parts.push(live.reconnect_max_backoff_ms.to_le_bytes().to_vec());
            parts.push(live.read_timeout_ms.to_le_bytes().to_vec());
        } else {
            parts.push(b"no_kraken_live".to_vec());
        }
        if let Some(fb) = &self.fallback {
            parts.push(b"fallback".to_vec());
            parts.push(fb.name.as_bytes().to_vec());
            parts.push(fb.base_url.as_bytes().to_vec());
            parts.push([u8::from(fb.enabled_for_stablecoins)].to_vec());
        } else {
            parts.push(b"no_fallback".to_vec());
        }
        let refs: Vec<&[u8]> = parts.iter().map(|p| p.as_slice()).collect();
        domain_hash(&refs)
    }
}

impl Default for ReferenceFxConfig {
    fn default() -> Self {
        Self {
            config_version: "default".into(),
            provider_version: "coinbase-exchange-public-ticker".into(),
            max_source_age_ms: DEFAULT_MAX_SOURCE_AGE_MS,
            max_pair_receive_skew_ms: DEFAULT_MAX_PAIR_RECEIVE_SKEW_MS,
            allow_unit_stablecoin_assumption: false,
            primary: PrimaryConfig {
                name: "coinbase_exchange".into(),
                base_url: "https://api.exchange.coinbase.com".into(),
                ticker_path_template: "/products/{product_id}/ticker".into(),
                verified_at_utc: None,
                pairs: vec![
                    PairConfig {
                        fx_pair: "USDTUSD".into(),
                        product_id: "USDT-USD".into(),
                    },
                    PairConfig {
                        fx_pair: "USDCUSD".into(),
                        product_id: "USDC-USD".into(),
                    },
                ],
            },
            fallback: None,
            kraken_live: None,
        }
    }
}

/// Parse Coinbase RFC3339 `time` into UTC nanoseconds.
pub fn parse_coinbase_time_ns(time: &str) -> FxResult<i128> {
    let dt = DateTime::parse_from_rfc3339(time)
        .map_err(|e| FxError::Parse(format!("coinbase time '{time}': {e}")))?;
    let utc: DateTime<Utc> = dt.with_timezone(&Utc);
    match utc.timestamp_nanos_opt() {
        Some(ns) => Ok(ns as i128),
        None => Ok(utc.timestamp() as i128 * 1_000_000_000),
    }
}

/// Map a Coinbase ticker wire body into a domain snapshot.
pub fn snapshot_from_coinbase_wire(
    pair: FxPair,
    wire: &CoinbaseTickerWire,
    receive_time_utc_ns: i128,
    provider_version: &str,
    source: &str,
) -> FxResult<QuoteFxSnapshot> {
    let bid = Decimal::from_str(wire.bid.trim())
        .map_err(|e| FxError::Parse(format!("bid '{}': {e}", wire.bid)))?;
    let ask = Decimal::from_str(wire.ask.trim())
        .map_err(|e| FxError::Parse(format!("ask '{}': {e}", wire.ask)))?;
    if bid <= Decimal::ZERO || ask <= Decimal::ZERO || bid > ask {
        return Err(FxError::InvalidQuote { pair, bid, ask });
    }
    let source_time_utc_ns = match &wire.time {
        Some(t) if !t.is_empty() => Some(parse_coinbase_time_ns(t)?),
        _ => None,
    };
    Ok(QuoteFxSnapshot {
        pair,
        bid,
        ask,
        source: source.into(),
        source_time_utc_ns,
        receive_time_utc_ns,
        provider_version: provider_version.into(),
    })
}

/// Public reference FX adapter (Coinbase primary + fixture mode).
pub struct ReferenceFxAdapter {
    config: ReferenceFxConfig,
    mode: FxSourceMode,
    /// Optional live HTTP client (created lazily for Live mode).
    http: Option<reqwest::Client>,
}

impl ReferenceFxAdapter {
    /// Offline fixture mode — no network I/O.
    pub fn fixture(config: ReferenceFxConfig, ticks: HashMap<FxPair, FixtureTick>) -> Self {
        Self {
            config,
            mode: FxSourceMode::Fixture(ticks),
            http: None,
        }
    }

    /// Retained for source compatibility; synchronous Coinbase REST live mode is disabled.
    pub fn live(_config: ReferenceFxConfig) -> FxResult<Self> {
        Err(FxError::Config(
            "legacy Coinbase REST live constructor is disabled; use supervised Kraken WebSocket runtime"
                .into(),
        ))
    }

    pub fn config(&self) -> &ReferenceFxConfig {
        &self.config
    }

    pub fn is_fixture_mode(&self) -> bool {
        matches!(self.mode, FxSourceMode::Fixture(_))
    }

    /// Fetch one pair (fixture map or live HTTP).
    pub async fn fetch_pair(&self, pair: FxPair) -> FxResult<QuoteFxSnapshot> {
        match &self.mode {
            FxSourceMode::Fixture(map) => {
                let tick = map
                    .get(&pair)
                    .ok_or_else(|| FxError::MissingFixture(pair.as_str().into()))?;
                let snap = QuoteFxSnapshot {
                    pair: tick.pair,
                    bid: tick.bid,
                    ask: tick.ask,
                    source: format!("fixture:{}", self.config.primary.name),
                    source_time_utc_ns: tick.source_time_utc_ns,
                    receive_time_utc_ns: tick.receive_time_utc_ns,
                    provider_version: self.config.provider_version.clone(),
                };
                if !snap.quotes_valid() {
                    return Err(FxError::InvalidQuote {
                        pair,
                        bid: snap.bid,
                        ask: snap.ask,
                    });
                }
                Ok(snap)
            }
            FxSourceMode::Live => {
                let client = self
                    .http
                    .as_ref()
                    .ok_or_else(|| FxError::Network("http client missing".into()))?;
                let url = self.config.ticker_url(pair)?;
                let receive_time_utc_ns = wall_now_utc_ns();
                let resp = client
                    .get(&url)
                    .send()
                    .await
                    .map_err(|e| FxError::Network(e.to_string()))?;
                if !resp.status().is_success() {
                    return Err(FxError::Network(format!(
                        "HTTP {} from {url}",
                        resp.status()
                    )));
                }
                let wire: CoinbaseTickerWire = resp
                    .json()
                    .await
                    .map_err(|e| FxError::Parse(e.to_string()))?;
                snapshot_from_coinbase_wire(
                    pair,
                    &wire,
                    receive_time_utc_ns,
                    &self.config.provider_version,
                    &format!("coinbase:{}", pair.coinbase_product_id()),
                )
            }
        }
    }

    /// Fetch both M0 pairs and evaluate fail-closed pricing health.
    pub async fn evaluate(&self, now_utc_ns: i128) -> FxPricingStatus {
        let usdt = self.fetch_pair(FxPair::UsdtUsd).await.ok();
        let usdc = self.fetch_pair(FxPair::UsdcUsd).await.ok();
        evaluate_pricing(
            usdt.as_ref(),
            usdc.as_ref(),
            now_utc_ns,
            self.config.max_source_age_ms,
            self.config.max_pair_receive_skew_ms,
        )
    }

    /// Synchronous evaluate using already-fetched snapshots (unit tests / pipeline).
    pub fn evaluate_snapshots(
        &self,
        usdt: Option<&QuoteFxSnapshot>,
        usdc: Option<&QuoteFxSnapshot>,
        now_utc_ns: i128,
    ) -> FxPricingStatus {
        evaluate_pricing(
            usdt,
            usdc,
            now_utc_ns,
            self.config.max_source_age_ms,
            self.config.max_pair_receive_skew_ms,
        )
    }
}

fn wall_now_utc_ns() -> i128 {
    match Utc::now().timestamp_nanos_opt() {
        Some(ns) => ns as i128,
        None => Utc::now().timestamp() as i128 * 1_000_000_000,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn parses_coinbase_ticker_wire() {
        let json = r#"{
            "trade_id": 1,
            "price": "1.0001",
            "size": "100",
            "bid": "0.9999",
            "ask": "1.0002",
            "volume": "1e6",
            "time": "2026-07-16T12:00:00.000000Z"
        }"#;
        let wire: CoinbaseTickerWire = serde_json::from_str(json).unwrap();
        let snap =
            snapshot_from_coinbase_wire(FxPair::UsdtUsd, &wire, 1_000, "v1", "coinbase:USDT-USD")
                .unwrap();
        assert_eq!(snap.bid, dec!(0.9999));
        assert_eq!(snap.ask, dec!(1.0002));
        assert!(snap.source_time_utc_ns.is_some());
        // price/mid field is ignored for conversion
        assert_eq!(snap.rate_for_buy_leg(), dec!(1.0002));
        assert_eq!(snap.rate_for_sell_leg(), dec!(0.9999));
    }

    #[test]
    fn rejects_unit_stable_config() {
        let toml = r#"
config_version = "x"
provider_version = "x"
max_source_age_ms = 250
max_pair_receive_skew_ms = 50
allow_unit_stablecoin_assumption = true
[primary]
name = "c"
base_url = "https://example"
ticker_path_template = "/p/{product_id}"
"#;
        let err = ReferenceFxConfig::parse_toml(toml).unwrap_err();
        assert!(matches!(err, FxError::UnitStableForbidden));
    }
}
