//! FX health assessment — fail closed to `Unpriced` when stale or invalid.
//!
//! M0 defaults (ADR 0001 / executable spec):
//! - max source age ≤ 250ms for Healthy
//! - pair receive skew ≤ 50ms
//! - no mid; missing / stale / invalid → Unpriced

use crate::adapter::{FxPair, QuoteFxSnapshot};
use serde::{Deserialize, Serialize};

/// Default maximum FX source age for a healthy mark (milliseconds).
pub const DEFAULT_MAX_SOURCE_AGE_MS: u64 = 250;

/// Default maximum receive-time skew between two FX pairs (milliseconds).
pub const DEFAULT_MAX_PAIR_RECEIVE_SKEW_MS: u64 = 50;

/// Per-snapshot health after age / validity checks.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FxMarkHealth {
    Healthy,
    /// Source time present but older than the configured max age.
    Stale {
        age_ms: u64,
    },
    /// Provider omitted source time — cannot enter strict pricing.
    MissingSourceTime,
    /// Non-positive or crossed bid/ask.
    InvalidQuote,
}

impl FxMarkHealth {
    pub fn is_healthy(self) -> bool {
        matches!(self, FxMarkHealth::Healthy)
    }
}

/// Why strict FX pricing failed (maps to domain `Unpriced`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum UnpricedReason {
    Stale { pair: FxPair, age_ms: u64 },
    MissingSourceTime { pair: FxPair },
    InvalidQuote { pair: FxPair },
    MissingSnapshot { pair: FxPair },
    PairReceiveSkew { skew_ms: u64 },
    NoHealthySource,
}

/// Strict pricing view: either both required pairs are healthy, or Unpriced.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[allow(clippy::large_enum_variant)]
pub enum FxPricingStatus {
    /// All required pairs healthy under age and skew gates.
    Priced {
        usdt_usd: QuoteFxSnapshot,
        usdc_usd: QuoteFxSnapshot,
    },
    /// Fail closed — raw books may still be stored; no net-edge pricing.
    Unpriced { reason: UnpricedReason },
}

impl FxPricingStatus {
    pub fn is_priced(&self) -> bool {
        matches!(self, FxPricingStatus::Priced { .. })
    }

    pub fn is_unpriced(&self) -> bool {
        matches!(self, FxPricingStatus::Unpriced { .. })
    }
}

const NS_PER_MS: u128 = 1_000_000;

fn limit_ns(max_ms: u64) -> u128 {
    u128::from(max_ms) * NS_PER_MS
}

fn elapsed_ns(now_utc_ns: i128, source_time_utc_ns: i128) -> u128 {
    if now_utc_ns <= source_time_utc_ns {
        0
    } else {
        now_utc_ns.abs_diff(source_time_utc_ns)
    }
}

fn ceil_ms(ns: u128) -> u64 {
    let whole_ms = ns / NS_PER_MS + u128::from(!ns.is_multiple_of(NS_PER_MS));
    u64::try_from(whole_ms).unwrap_or(u64::MAX)
}

/// Assess a single snapshot against max source age.
///
/// The nanosecond age is compared directly: exactly the configured millisecond
/// boundary is healthy, while even one nanosecond above it is stale.
pub fn assess_snapshot(
    snap: &QuoteFxSnapshot,
    now_utc_ns: i128,
    max_source_age_ms: u64,
) -> FxMarkHealth {
    if !snap.quotes_valid() {
        return FxMarkHealth::InvalidQuote;
    }
    match snap.source_time_utc_ns {
        None => FxMarkHealth::MissingSourceTime,
        Some(source_time_utc_ns) => {
            let effective_source_time_utc_ns = source_time_utc_ns.min(snap.receive_time_utc_ns);
            let age_ns = elapsed_ns(now_utc_ns, effective_source_time_utc_ns);
            if age_ns > limit_ns(max_source_age_ms) {
                FxMarkHealth::Stale {
                    age_ms: ceil_ms(age_ns),
                }
            } else {
                FxMarkHealth::Healthy
            }
        }
    }
}

fn receive_skew_ns(a: &QuoteFxSnapshot, b: &QuoteFxSnapshot) -> u128 {
    a.receive_time_utc_ns.abs_diff(b.receive_time_utc_ns)
}

/// Absolute receive-time skew rounded up to milliseconds for stable reporting.
pub fn receive_skew_ms(a: &QuoteFxSnapshot, b: &QuoteFxSnapshot) -> u64 {
    ceil_ms(receive_skew_ns(a, b))
}

/// Build a strict pricing status from optional pair snapshots.
///
/// Requires both USDTUSD and USDCUSD healthy and within receive skew.
pub fn evaluate_pricing(
    usdt: Option<&QuoteFxSnapshot>,
    usdc: Option<&QuoteFxSnapshot>,
    now_utc_ns: i128,
    max_source_age_ms: u64,
    max_pair_receive_skew_ms: u64,
) -> FxPricingStatus {
    let usdt = match usdt {
        Some(s) => s,
        None => {
            return FxPricingStatus::Unpriced {
                reason: UnpricedReason::MissingSnapshot {
                    pair: FxPair::UsdtUsd,
                },
            };
        }
    };
    let usdc = match usdc {
        Some(s) => s,
        None => {
            return FxPricingStatus::Unpriced {
                reason: UnpricedReason::MissingSnapshot {
                    pair: FxPair::UsdcUsd,
                },
            };
        }
    };

    match assess_snapshot(usdt, now_utc_ns, max_source_age_ms) {
        FxMarkHealth::Healthy => {}
        FxMarkHealth::Stale { age_ms } => {
            return FxPricingStatus::Unpriced {
                reason: UnpricedReason::Stale {
                    pair: FxPair::UsdtUsd,
                    age_ms,
                },
            };
        }
        FxMarkHealth::MissingSourceTime => {
            return FxPricingStatus::Unpriced {
                reason: UnpricedReason::MissingSourceTime {
                    pair: FxPair::UsdtUsd,
                },
            };
        }
        FxMarkHealth::InvalidQuote => {
            return FxPricingStatus::Unpriced {
                reason: UnpricedReason::InvalidQuote {
                    pair: FxPair::UsdtUsd,
                },
            };
        }
    }

    match assess_snapshot(usdc, now_utc_ns, max_source_age_ms) {
        FxMarkHealth::Healthy => {}
        FxMarkHealth::Stale { age_ms } => {
            return FxPricingStatus::Unpriced {
                reason: UnpricedReason::Stale {
                    pair: FxPair::UsdcUsd,
                    age_ms,
                },
            };
        }
        FxMarkHealth::MissingSourceTime => {
            return FxPricingStatus::Unpriced {
                reason: UnpricedReason::MissingSourceTime {
                    pair: FxPair::UsdcUsd,
                },
            };
        }
        FxMarkHealth::InvalidQuote => {
            return FxPricingStatus::Unpriced {
                reason: UnpricedReason::InvalidQuote {
                    pair: FxPair::UsdcUsd,
                },
            };
        }
    }

    let skew_ns = receive_skew_ns(usdt, usdc);
    if skew_ns > limit_ns(max_pair_receive_skew_ms) {
        return FxPricingStatus::Unpriced {
            reason: UnpricedReason::PairReceiveSkew {
                skew_ms: ceil_ms(skew_ns),
            },
        };
    }

    FxPricingStatus::Priced {
        usdt_usd: usdt.clone(),
        usdc_usd: usdc.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn snap(pair: FxPair, bid: &str, ask: &str, src: i128, recv: i128) -> QuoteFxSnapshot {
        QuoteFxSnapshot {
            pair,
            bid: bid.parse().unwrap(),
            ask: ask.parse().unwrap(),
            source: "test".into(),
            source_time_utc_ns: Some(src),
            receive_time_utc_ns: recv,
            provider_version: "test".into(),
        }
    }

    #[test]
    fn age_equal_max_is_healthy() {
        let now = 10_000_000_000i128;
        let s = snap(FxPair::UsdtUsd, "0.999", "1.001", now - 250_000_000, now);
        assert_eq!(
            assess_snapshot(&s, now, DEFAULT_MAX_SOURCE_AGE_MS),
            FxMarkHealth::Healthy
        );
    }

    #[test]
    fn age_over_max_is_stale() {
        let now = 10_000_000_000i128;
        let s = snap(FxPair::UsdtUsd, "0.999", "1.001", now - 251_000_000, now);
        assert_eq!(
            assess_snapshot(&s, now, DEFAULT_MAX_SOURCE_AGE_MS),
            FxMarkHealth::Stale { age_ms: 251 }
        );
    }

    #[test]
    fn future_source_time_cannot_extend_freshness_beyond_receive_time() {
        let receive = 10_000_000_000i128;
        let s = snap(
            FxPair::UsdtUsd,
            "0.999",
            "1.001",
            receive + 1_000_000_000,
            receive,
        );
        assert_eq!(
            assess_snapshot(&s, receive + 251_000_000, DEFAULT_MAX_SOURCE_AGE_MS),
            FxMarkHealth::Stale { age_ms: 251 }
        );
    }

    #[test]
    fn invalid_crossed_quote() {
        let now = 1_000i128;
        let s = QuoteFxSnapshot {
            pair: FxPair::UsdcUsd,
            bid: dec!(1.01),
            ask: dec!(0.99),
            source: "t".into(),
            source_time_utc_ns: Some(now),
            receive_time_utc_ns: now,
            provider_version: "t".into(),
        };
        assert_eq!(
            assess_snapshot(&s, now, DEFAULT_MAX_SOURCE_AGE_MS),
            FxMarkHealth::InvalidQuote
        );
    }
}
