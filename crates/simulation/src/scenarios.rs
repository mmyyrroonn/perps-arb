//! Versioned path scenarios: zero-latency, delayed, and failure set (v5/v6).
//!
//! All paths share the same entry/exit signals, common quantity, and config
//! versions. Random paths derive seed from sample id (deterministic).

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::cost::PathPnL;
use crate::fill::TakerFill;
use crate::sample::SampleId;

/// Version string for the M0 failure scenario set (structural).
pub const FAILURE_SCENARIO_SET_VERSION: &str = "m0_v1";
/// Recovery policy: force flat within horizon or Incomplete.
pub const RECOVERY_POLICY_VERSION: &str = "force_flat_v1";
/// Seed = blake3(sample_id || scenario_name).
pub const SEED_DERIVATION_VERSION: &str = "sample_id_blake3_v1";
pub const PRICE_PROTECTION_RULES: &str = "none_v1";

/// Named scenario kinds run for every completed sample.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ScenarioKind {
    ZeroLatencyMatched,
    DelayedMatched,
    PartialFill,
    SecondLegReject,
    PriceProtectionFail,
    VenueDown,
}

impl ScenarioKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ZeroLatencyMatched => "zero_latency_matched",
            Self::DelayedMatched => "delayed_matched",
            Self::PartialFill => "partial_fill",
            Self::SecondLegReject => "second_leg_reject",
            Self::PriceProtectionFail => "price_protection_fail",
            Self::VenueDown => "venue_down",
        }
    }

    /// Fixed M0 failure set (order is structural / deterministic).
    pub const fn failure_set() -> [ScenarioKind; 4] {
        [
            Self::PartialFill,
            Self::SecondLegReject,
            Self::PriceProtectionFail,
            Self::VenueDown,
        ]
    }
}

/// Deterministic u64 seed derived from sample id + scenario name.
pub fn scenario_seed(sample_id: &SampleId, kind: ScenarioKind) -> u64 {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"scenario_seed");
    hasher.update(sample_id.as_bytes());
    hasher.update(kind.as_str().as_bytes());
    let hash = hasher.finalize();
    let bytes = hash.as_bytes();
    u64::from_le_bytes(bytes[0..8].try_into().expect("blake3 provides 32 bytes"))
}

/// Build PathPnL for a zero-latency matched roundtrip from entry + exit fills.
///
/// PnL = sell_entry + sell_exit - buy_entry - buy_exit - all fees.
/// (Symmetric roundtrip of short-the-expensive / long-the-cheap then reverse.)
///
/// For the cost formula, only fees+slippage of the zero-latency path enter
/// `zero_latency_execution_cost_bps`; PnL differentials drive the other two legs.
pub fn path_from_roundtrip(entry: &TakerFill, exit: &TakerFill, flat: bool) -> PathPnL {
    // Entry: sell high venue, buy low venue. Exit: reverse (buy back sell-side, sell buy-side).
    let entry_proceeds = entry.sell.notional_usd;
    let entry_cost = entry.buy.notional_usd;
    let exit_proceeds = exit.sell.notional_usd;
    let exit_cost = exit.buy.notional_usd;
    let fees = entry.total_fees_usd() + exit.total_fees_usd();
    let slippage = entry.total_slippage_usd() + exit.total_slippage_usd();
    let pnl_usd = entry_proceeds + exit_proceeds - entry_cost - exit_cost - fees;
    PathPnL {
        pnl_usd,
        fees_usd: fees,
        slippage_usd: slippage,
        flat,
    }
}

/// Apply a deterministic adverse PnL shock for a failure scenario (test/sim helper).
///
/// Production will replace shocks with full force-flat recovery paths. The shock
/// is non-random when `extra_loss_usd` is supplied explicitly.
pub fn apply_failure_loss(base_delayed: &PathPnL, extra_loss_usd: Decimal, flat: bool) -> PathPnL {
    PathPnL {
        pnl_usd: base_delayed.pnl_usd - extra_loss_usd.max(Decimal::ZERO),
        fees_usd: base_delayed.fees_usd + extra_loss_usd.max(Decimal::ZERO),
        slippage_usd: base_delayed.slippage_usd,
        flat,
    }
}

/// Degrade a zero-latency path into a delayed path by subtracting adverse move.
pub fn apply_latency_adverse(zero: &PathPnL, adverse_usd: Decimal, flat: bool) -> PathPnL {
    PathPnL {
        pnl_usd: zero.pnl_usd - adverse_usd.max(Decimal::ZERO),
        fees_usd: zero.fees_usd,
        slippage_usd: zero.slippage_usd + adverse_usd.max(Decimal::ZERO),
        flat,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sample::SampleId;

    #[test]
    fn seed_is_deterministic() {
        let id = SampleId::from_bytes([7u8; 32]);
        assert_eq!(
            scenario_seed(&id, ScenarioKind::PartialFill),
            scenario_seed(&id, ScenarioKind::PartialFill)
        );
        assert_ne!(
            scenario_seed(&id, ScenarioKind::PartialFill),
            scenario_seed(&id, ScenarioKind::VenueDown)
        );
    }

    #[test]
    fn failure_set_has_four_named_scenarios() {
        assert_eq!(ScenarioKind::failure_set().len(), 4);
    }
}
