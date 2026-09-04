//! Reference FX adapter types and conversion accessors.
//!
//! Conversion rules (ADR 0001 / executable spec):
//! - **Buy** leg (need quote asset → pay more USD): use **ask**
//! - **Sell** leg (dispose quote asset → receive less USD): use **bid**
//! - **Mid is never exposed** and must not be used to invent spreads.

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// Stablecoin / USD FX pairs monitored in M0.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum FxPair {
    /// USDT-USD
    UsdtUsd,
    /// USDC-USD
    UsdcUsd,
}

impl FxPair {
    pub const ALL: [FxPair; 2] = [FxPair::UsdtUsd, FxPair::UsdcUsd];

    pub fn as_str(self) -> &'static str {
        match self {
            FxPair::UsdtUsd => "USDTUSD",
            FxPair::UsdcUsd => "USDCUSD",
        }
    }

    /// Coinbase Exchange product id (e.g. `USDT-USD`).
    pub fn coinbase_product_id(self) -> &'static str {
        match self {
            FxPair::UsdtUsd => "USDT-USD",
            FxPair::UsdcUsd => "USDC-USD",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_uppercase().as_str() {
            "USDTUSD" | "USDT-USD" | "USDT/USD" => Some(FxPair::UsdtUsd),
            "USDCUSD" | "USDC-USD" | "USDC/USD" => Some(FxPair::UsdcUsd),
            _ => None,
        }
    }
}

/// One bid/ask FX mark with provenance for health and audit.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuoteFxSnapshot {
    pub pair: FxPair,
    pub bid: Decimal,
    pub ask: Decimal,
    pub source: String,
    pub source_time_utc_ns: Option<i128>,
    pub receive_time_utc_ns: i128,
    pub provider_version: String,
}

impl QuoteFxSnapshot {
    /// Rate used when **buying** the quote asset (pay USD): the market **ask**.
    #[inline]
    pub fn rate_for_buy_leg(&self) -> Decimal {
        self.ask
    }

    /// Rate used when **selling** the quote asset (receive USD): the market **bid**.
    #[inline]
    pub fn rate_for_sell_leg(&self) -> Decimal {
        self.bid
    }

    /// Convert a quote-asset notional into USD for a buy-side conversion (uses ask).
    pub fn convert_buy_quote_to_usd(&self, quote_amount: Decimal) -> Decimal {
        quote_amount * self.rate_for_buy_leg()
    }

    /// Convert a quote-asset notional into USD for a sell-side conversion (uses bid).
    pub fn convert_sell_quote_to_usd(&self, quote_amount: Decimal) -> Decimal {
        quote_amount * self.rate_for_sell_leg()
    }

    /// Source age relative to `now_utc_ns` when source time is known.
    pub fn source_age_ns(&self, now_utc_ns: i128) -> Option<i128> {
        self.source_time_utc_ns
            .map(|src| now_utc_ns.saturating_sub(src))
    }

    /// Source age in whole milliseconds (floored), if source time is known.
    pub fn source_age_ms(&self, now_utc_ns: i128) -> Option<u64> {
        self.source_age_ns(now_utc_ns).map(|age| {
            if age <= 0 {
                0
            } else {
                (age as u128 / 1_000_000) as u64
            }
        })
    }

    /// True when bid/ask are positive and bid ≤ ask (no crossed book).
    pub fn quotes_valid(&self) -> bool {
        self.bid > Decimal::ZERO && self.ask > Decimal::ZERO && self.bid <= self.ask
    }
}

/// Errors from FX fetch / parse / config (fail closed → Unpriced upstream).
#[derive(Debug, thiserror::Error)]
pub enum FxError {
    #[error("config error: {0}")]
    Config(String),
    #[error("network error: {0}")]
    Network(String),
    #[error("parse error: {0}")]
    Parse(String),
    #[error("missing pair fixture: {0}")]
    MissingFixture(String),
    #[error("invalid quote for {pair:?}: bid={bid} ask={ask}")]
    InvalidQuote {
        pair: FxPair,
        bid: Decimal,
        ask: Decimal,
    },
    #[error("unit stablecoin assumption is forbidden")]
    UnitStableForbidden,
}

pub type FxResult<T> = Result<T, FxError>;
