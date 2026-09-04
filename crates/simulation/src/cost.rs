//! Unique cost observation: zero_latency_exec + latency_adverse + failure_recovery (v5).
//!
//! p95 is computed on the **total** only (nearest-rank), never sum of component p95s.

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Formula version embedded in `structural_simulation_policy_hash`.
pub const COST_OBSERVATION_FORMULA_VERSION: &str = "v5_unique_cost_observation";

/// Path-level PnL and cost inputs for one scenario.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PathPnL {
    /// Realized path PnL in USD (after fees).
    pub pnl_usd: Decimal,
    /// Total entry+exit fees in USD (each component floored at 0 for cost).
    pub fees_usd: Decimal,
    /// Total L2 depth slippage vs same-side BBO in USD (floored at 0).
    pub slippage_usd: Decimal,
    /// Whether the path returned to flat within the simulation horizon.
    pub flat: bool,
}

/// Three additive components of `cost_observation_bps`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CostComponents {
    pub zero_latency_execution_cost_bps: Decimal,
    pub latency_adverse_bps: Decimal,
    pub failure_recovery_bps: Decimal,
}

impl CostComponents {
    pub fn total(&self) -> Decimal {
        self.zero_latency_execution_cost_bps + self.latency_adverse_bps + self.failure_recovery_bps
    }
}

/// Reasons a sample cannot produce a completed cost observation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum IncompleteReason {
    /// Path did not return to flat within simulation horizon.
    NotFlat,
    /// Missing exit book / as-of state within exit_lookup_tolerance.
    MissingExitState,
    /// Fee schedule unavailable for a leg.
    MissingFee,
    /// FX quote unavailable / unhealthy.
    MissingFx,
    /// Forced recovery failed or incomplete.
    RecoveryFailed,
    /// Unexpected structural boundary during path.
    StructuralBoundary,
    /// Risk notional non-positive (fail closed).
    InvalidRiskNotional,
    /// No failure scenarios provided when set is required.
    EmptyFailureSet,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum CostError {
    #[error("incomplete: {0:?}")]
    Incomplete(IncompleteReason),
}

/// Simulation path result: completed with cost, or incomplete.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SimulationOutcome {
    Completed {
        cost_observation_bps: Decimal,
        components: CostComponents,
    },
    Incomplete {
        reason: IncompleteReason,
    },
}

/// `zero_latency_execution_cost_bps = 10000 × (fees + slippage) / risk`, floors at 0.
pub fn zero_latency_execution_cost_bps(z: &PathPnL, risk_notional_usd: Decimal) -> Decimal {
    if risk_notional_usd <= Decimal::ZERO {
        return Decimal::ZERO;
    }
    let fees = z.fees_usd.max(Decimal::ZERO);
    let slip = z.slippage_usd.max(Decimal::ZERO);
    Decimal::from(10_000) * (fees + slip) / risk_notional_usd
}

/// `latency_adverse_bps = max(0, 10000 × (pnl_z - pnl_d) / risk)`.
pub fn latency_adverse_bps(z: &PathPnL, d: &PathPnL, risk_notional_usd: Decimal) -> Decimal {
    if risk_notional_usd <= Decimal::ZERO {
        return Decimal::ZERO;
    }
    let raw = Decimal::from(10_000) * (z.pnl_usd - d.pnl_usd) / risk_notional_usd;
    raw.max(Decimal::ZERO)
}

/// `failure_recovery_bps = max over failures of max(0, 10000 × (pnl_d - pnl_f) / risk)`.
pub fn failure_recovery_bps(
    d: &PathPnL,
    failures: &[PathPnL],
    risk_notional_usd: Decimal,
) -> Decimal {
    if risk_notional_usd <= Decimal::ZERO || failures.is_empty() {
        return Decimal::ZERO;
    }
    let mut best = Decimal::ZERO;
    for f in failures {
        let raw = Decimal::from(10_000) * (d.pnl_usd - f.pnl_usd) / risk_notional_usd;
        let v = raw.max(Decimal::ZERO);
        if v > best {
            best = v;
        }
    }
    best
}

/// Decompose the three components (does not check flatness).
pub fn cost_components(
    z: &PathPnL,
    d: &PathPnL,
    failures: &[PathPnL],
    risk_notional_usd: Decimal,
) -> CostComponents {
    CostComponents {
        zero_latency_execution_cost_bps: zero_latency_execution_cost_bps(z, risk_notional_usd),
        latency_adverse_bps: latency_adverse_bps(z, d, risk_notional_usd),
        failure_recovery_bps: failure_recovery_bps(d, failures, risk_notional_usd),
    }
}

/// Unique cost observation total (v5 formula).
///
/// ```text
/// cost_observation_bps =
///   zero_latency_execution_cost_bps
///   + latency_adverse_bps
///   + failure_recovery_bps
/// ```
pub fn cost_observation_bps(
    z: &PathPnL,
    d: &PathPnL,
    failures: &[PathPnL],
    risk_notional_usd: Decimal,
) -> Decimal {
    cost_components(z, d, failures, risk_notional_usd).total()
}

/// Full outcome: Incomplete if any path is not flat or risk invalid; else Completed.
pub fn observe_cost(
    z: &PathPnL,
    d: &PathPnL,
    failures: &[PathPnL],
    risk_notional_usd: Decimal,
) -> SimulationOutcome {
    if risk_notional_usd <= Decimal::ZERO {
        return SimulationOutcome::Incomplete {
            reason: IncompleteReason::InvalidRiskNotional,
        };
    }
    if !z.flat || !d.flat {
        return SimulationOutcome::Incomplete {
            reason: IncompleteReason::NotFlat,
        };
    }
    if failures.is_empty() {
        return SimulationOutcome::Incomplete {
            reason: IncompleteReason::EmptyFailureSet,
        };
    }
    for f in failures {
        if !f.flat {
            return SimulationOutcome::Incomplete {
                reason: IncompleteReason::RecoveryFailed,
            };
        }
    }
    let components = cost_components(z, d, failures, risk_notional_usd);
    SimulationOutcome::Completed {
        cost_observation_bps: components.total(),
        components,
    }
}

/// Nearest-rank p95 on a slice of totals (v3/v5).
///
/// Sort ascending; take 1-based rank `ceil(0.95 × N)`. Empty → None.
pub fn p95_nearest_rank(totals: &[Decimal]) -> Option<Decimal> {
    if totals.is_empty() {
        return None;
    }
    let mut sorted = totals.to_vec();
    sorted.sort();
    let n = sorted.len() as u64;
    // ceil(0.95 * N) via div_ceil — 1-based rank, at least 1 when n>=1
    let rank = (95 * n).div_ceil(100);
    let idx = (rank as usize).saturating_sub(1).min(sorted.len() - 1);
    Some(sorted[idx])
}

/// Open threshold from frozen p95 (v5): p95 + max(5bp, 0.5 × p95).
pub fn open_threshold_bps(p95: Decimal) -> Decimal {
    let half = p95 * Decimal::new(5, 1); // 0.5 × p95
    let floor = Decimal::from(5);
    p95 + half.max(floor)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn p95_nearest_rank_basic() {
        // N=20 → ceil(0.95*20)=19 → 19th value (1-based) = index 18
        let vals: Vec<Decimal> = (1..=20).map(Decimal::from).collect();
        assert_eq!(p95_nearest_rank(&vals), Some(dec!(19)));
    }

    #[test]
    fn open_threshold_uses_floor_of_5bp() {
        // p95=4 → 0.5*4=2 < 5 → open = 4+5 = 9
        assert_eq!(open_threshold_bps(dec!(4)), dec!(9));
        // p95=20 → 0.5*20=10 > 5 → open = 20+10 = 30
        assert_eq!(open_threshold_bps(dec!(20)), dec!(30));
    }
}
