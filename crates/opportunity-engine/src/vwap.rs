//! VWAP spread formulas and cumulative sizing glue (stage 30/40).
//!
//! `gross_entry_bps = (sell_bid_vwap / buy_ask_vwap - 1) * 10000`

use core_domain::sizing::{size_target_bucket, SizedBucket, SizingOutcome};
use core_domain::BookSideLevel;
use rust_decimal::Decimal;
use thiserror::Error;

/// Ten thousand as Decimal for bps conversion.
const BPS_SCALE: Decimal = Decimal::from_parts(10000, 0, 0, false, 0);

/// Errors from VWAP / gross-entry computation.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum VwapError {
    #[error("VWAP must be positive")]
    NonPositiveVwap,
    #[error("buy_ask_vwap must be positive (division by zero)")]
    ZeroBuyVwap,
}

/// Gross entry spread in basis points from sell-bid and buy-ask VWAPs.
///
/// ```text
/// gross_entry_bps = (sell_bid_vwap / buy_ask_vwap - 1) * 10000
/// ```
pub fn gross_entry_bps(
    sell_bid_vwap: Decimal,
    buy_ask_vwap: Decimal,
) -> Result<Decimal, VwapError> {
    if sell_bid_vwap <= Decimal::ZERO {
        return Err(VwapError::NonPositiveVwap);
    }
    if buy_ask_vwap <= Decimal::ZERO {
        return Err(VwapError::ZeroBuyVwap);
    }
    Ok((sell_bid_vwap / buy_ask_vwap - Decimal::ONE) * BPS_SCALE)
}

/// Executable net edge (Section 3): gross filled VWAP spread minus one full cost.
///
/// ```text
/// executable_net_edge_bps = gross_entry_bps - conservative_full_cost_bps
/// ```
///
/// `conservative_full_cost_bps` is the single `cost_observation_bps` total —
/// do not subtract any component twice. Exact `Decimal`; no rounding.
pub fn executable_net_edge_bps(gross_entry_bps: Decimal, cost_observation_bps: Decimal) -> Decimal {
    gross_entry_bps - cost_observation_bps
}

/// Absolute difference in bps (for fixture regression against float baselines).
pub fn abs_bps_error(computed: Decimal, baseline: Decimal) -> Decimal {
    (computed - baseline).abs()
}

/// True when `|computed - baseline| <= max_abs_err_bps`.
pub fn within_bps_tolerance(
    computed: Decimal,
    baseline: Decimal,
    max_abs_err_bps: Decimal,
) -> bool {
    abs_bps_error(computed, baseline) <= max_abs_err_bps
}

/// Size a target USD bucket on normalized L2 books, then attach gross_entry_bps.
pub fn size_and_gross(
    sell_bids: &[BookSideLevel],
    buy_asks: &[BookSideLevel],
    common_canonical_lot: Decimal,
    target_bucket_usd: Decimal,
) -> (SizingOutcome, Option<Decimal>) {
    let outcome = size_target_bucket(sell_bids, buy_asks, common_canonical_lot, target_bucket_usd);
    let gross = match &outcome {
        SizingOutcome::Filled(bucket) => {
            gross_entry_bps(bucket.sell_vwap_usd, bucket.buy_vwap_usd).ok()
        }
        _ => None,
    };
    (outcome, gross)
}

/// Convenience: extract VWAP pair from a filled sized bucket.
pub fn vwaps_from_bucket(bucket: &SizedBucket) -> (Decimal, Decimal) {
    (bucket.sell_vwap_usd, bucket.buy_vwap_usd)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn gross_positive_when_sell_above_buy() {
        let g = gross_entry_bps(dec!(208.18), dec!(208.16)).unwrap();
        // (208.18/208.16 - 1) * 10000 ≈ 0.9608
        assert!(g > dec!(0.96) && g < dec!(0.97));
    }

    #[test]
    fn gross_negative_when_inverted() {
        let g = gross_entry_bps(dec!(100), dec!(101)).unwrap();
        assert!(g < Decimal::ZERO);
    }

    #[test]
    fn tolerance_helper() {
        assert!(within_bps_tolerance(
            dec!(1.0),
            dec!(1.0000005),
            dec!(0.000001)
        ));
        assert!(!within_bps_tolerance(dec!(1.0), dec!(1.1), dec!(0.000001)));
    }
}
