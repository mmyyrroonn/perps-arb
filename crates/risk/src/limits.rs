//! Configurable pre-trade and in-flight risk limits (M0 simulation bounds).

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// Hard ceiling on a single intent's risk notional (USD). M0: $50k.
pub const DEFAULT_MAX_RISK_NOTIONAL_USD: u32 = 50_000;

/// Default max single-leg naked exposure notional (USD).
pub const DEFAULT_MAX_LEG_EXPOSURE_USD: u32 = 50_000;

/// Default max single-leg naked exposure duration (milliseconds).
pub const DEFAULT_MAX_LEG_EXPOSURE_MS: u64 = 5_000;

/// Pre-trade and exposure limits applied by [`crate::gate::RiskGate`].
///
/// Live account / leverage limits are out of M0 scope; these bounds apply to
/// simulated `OrderIntent` checks only.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RiskLimits {
    /// Reject when `risk_notional_usd` exceeds this (hard M0 cap: 50_000).
    pub max_risk_notional_usd: Decimal,
    /// Max open single-leg exposure notional (USD).
    pub max_leg_exposure_usd: Decimal,
    /// Max open single-leg exposure age (ms).
    pub max_leg_exposure_ms: u64,
    /// Minimum net edge (bps) required to allow the intent.
    pub min_net_edge_bps: Decimal,
}

impl RiskLimits {
    /// Production M0 defaults: $50k notional cap, $50k / 5s leg exposure, 0 bps min edge.
    pub fn production() -> Self {
        Self {
            max_risk_notional_usd: Decimal::from(DEFAULT_MAX_RISK_NOTIONAL_USD),
            max_leg_exposure_usd: Decimal::from(DEFAULT_MAX_LEG_EXPOSURE_USD),
            max_leg_exposure_ms: DEFAULT_MAX_LEG_EXPOSURE_MS,
            min_net_edge_bps: Decimal::ZERO,
        }
    }
}

impl Default for RiskLimits {
    fn default() -> Self {
        Self::production()
    }
}
