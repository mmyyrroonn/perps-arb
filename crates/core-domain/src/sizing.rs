//! Cumulative L2 target-bucket sizing (v5).
//!
//! Finds the maximum common canonical quantity that both sides can fully fill
//! with `RiskNotionalUsd(q) <= target_bucket_usd`, using Decimal-only arithmetic.

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

pub use crate::book::BookSideLevel;

/// Result of sizing a target USD bucket against cumulative L2 depth.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SizingOutcome {
    Filled(SizedBucket),
    InsufficientDepth,
    TargetBelowMinimumCommonLot,
    NormalizationInvariantViolation(&'static str),
}

/// Sized bucket fields produced by the v5 cumulative L2 solver.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SizedBucket {
    pub common_canonical_qty: Decimal,
    pub sell_vwap_usd: Decimal,
    pub buy_vwap_usd: Decimal,
    pub reference_unit_price_usd: Decimal,
    pub actual_sell_notional_usd: Decimal,
    pub actual_buy_notional_usd: Decimal,
    pub risk_notional_usd: Decimal,
    pub rounding_residual_usd: Decimal,
    pub capacity_fill_ratio: Decimal,
}

/// Cumulative notional for fully walking `qty` through `levels` (best first).
/// Returns `None` if displayed depth cannot complete `qty`.
fn walk_notional(levels: &[BookSideLevel], qty: Decimal) -> Option<Decimal> {
    if qty <= Decimal::ZERO {
        return None;
    }
    let mut remaining = qty;
    let mut notional = Decimal::ZERO;
    for level in levels {
        if remaining.is_zero() {
            break;
        }
        let take = remaining.min(level.canonical_qty);
        notional += take * level.unit_price_usd;
        remaining -= take;
    }
    if remaining > Decimal::ZERO {
        None
    } else {
        Some(notional)
    }
}

fn risk_notional(
    sell_bids: &[BookSideLevel],
    buy_asks: &[BookSideLevel],
    qty: Decimal,
) -> Option<Decimal> {
    let sell = walk_notional(sell_bids, qty)?;
    let buy = walk_notional(buy_asks, qty)?;
    Some(sell.max(buy))
}

fn total_depth(levels: &[BookSideLevel]) -> Decimal {
    levels
        .iter()
        .fold(Decimal::ZERO, |acc, l| acc + l.canonical_qty)
}

/// Validate positive prices/qty and mono price ordering on each side.
fn validate_sides(
    sell_bids: &[BookSideLevel],
    buy_asks: &[BookSideLevel],
) -> Result<(), &'static str> {
    for level in sell_bids.iter().chain(buy_asks.iter()) {
        if level.unit_price_usd <= Decimal::ZERO {
            return Err("level unit_price_usd must be positive");
        }
        if level.canonical_qty <= Decimal::ZERO {
            return Err("level canonical_qty must be positive");
        }
    }
    // sell_bids: best first, non-increasing price
    for w in sell_bids.windows(2) {
        if w[1].unit_price_usd > w[0].unit_price_usd {
            return Err("sell_bids prices must be non-increasing (best first)");
        }
    }
    // buy_asks: best first, non-decreasing price
    for w in buy_asks.windows(2) {
        if w[1].unit_price_usd < w[0].unit_price_usd {
            return Err("buy_asks prices must be non-decreasing (best first)");
        }
    }
    Ok(())
}

fn build_filled(
    sell_bids: &[BookSideLevel],
    buy_asks: &[BookSideLevel],
    qty: Decimal,
    target_bucket_usd: Decimal,
) -> Option<SizedBucket> {
    let actual_sell_notional_usd = walk_notional(sell_bids, qty)?;
    let actual_buy_notional_usd = walk_notional(buy_asks, qty)?;
    let risk_notional_usd = actual_sell_notional_usd.max(actual_buy_notional_usd);
    if qty.is_zero() || target_bucket_usd.is_zero() {
        return None;
    }
    let sell_vwap_usd = actual_sell_notional_usd / qty;
    let buy_vwap_usd = actual_buy_notional_usd / qty;
    let reference_unit_price_usd = sell_vwap_usd.max(buy_vwap_usd);
    let rounding_residual_usd = target_bucket_usd - risk_notional_usd;
    let capacity_fill_ratio = risk_notional_usd / target_bucket_usd;
    Some(SizedBucket {
        common_canonical_qty: qty,
        sell_vwap_usd,
        buy_vwap_usd,
        reference_unit_price_usd,
        actual_sell_notional_usd,
        actual_buy_notional_usd,
        risk_notional_usd,
        rounding_residual_usd,
        capacity_fill_ratio,
    })
}

/// Size the maximum common canonical quantity for `target_bucket_usd` using
/// cumulative L2 depth on both legs (v5).
///
/// - `sell_bids`: bids on the sell venue, best first (non-increasing price)
/// - `buy_asks`: asks on the buy venue, best first (non-decreasing price)
/// - `common_canonical_lot`: positive common lot step
/// - `target_bucket_usd`: positive target risk notional
pub fn size_target_bucket(
    sell_bids: &[BookSideLevel],
    buy_asks: &[BookSideLevel],
    common_canonical_lot: Decimal,
    target_bucket_usd: Decimal,
) -> SizingOutcome {
    if common_canonical_lot <= Decimal::ZERO {
        return SizingOutcome::NormalizationInvariantViolation(
            "common_canonical_lot must be positive",
        );
    }
    if target_bucket_usd <= Decimal::ZERO {
        return SizingOutcome::NormalizationInvariantViolation(
            "target_bucket_usd must be positive",
        );
    }
    if let Err(msg) = validate_sides(sell_bids, buy_asks) {
        return SizingOutcome::NormalizationInvariantViolation(msg);
    }
    if sell_bids.is_empty() || buy_asks.is_empty() {
        return SizingOutcome::InsufficientDepth;
    }

    let max_depth = total_depth(sell_bids).min(total_depth(buy_asks));
    // Max integer k with k * lot <= max_depth.
    let max_k = (max_depth / common_canonical_lot).trunc();
    if max_k < Decimal::ONE {
        return SizingOutcome::InsufficientDepth;
    }

    // Binary search max k in [1, max_k] with RiskNotional(k*lot) <= target.
    // Uses integer Decimal values only (no f64).
    let mut lo = Decimal::ZERO;
    let mut hi = max_k;
    while lo < hi {
        let mid = ((lo + hi + Decimal::ONE) / Decimal::TWO).trunc();
        let q = mid * common_canonical_lot;
        match risk_notional(sell_bids, buy_asks, q) {
            Some(risk) if risk <= target_bucket_usd => lo = mid,
            Some(_) => hi = mid - Decimal::ONE,
            // Incomplete depth at mid should not happen if max_k is correct;
            // treat as infeasible.
            None => hi = mid - Decimal::ONE,
        }
    }

    if lo < Decimal::ONE {
        // One lot fills in depth (max_k >= 1) but exceeds target, or is incomplete.
        let one_q = common_canonical_lot;
        match risk_notional(sell_bids, buy_asks, one_q) {
            Some(risk) if risk > target_bucket_usd => {
                return SizingOutcome::TargetBelowMinimumCommonLot;
            }
            _ => return SizingOutcome::InsufficientDepth,
        }
    }

    let q_star = lo * common_canonical_lot;
    let risk_star = match risk_notional(sell_bids, buy_asks, q_star) {
        Some(r) => r,
        None => return SizingOutcome::InsufficientDepth,
    };

    // Validity proof: exact match OR next lot in depth with risk > target.
    let exact = risk_star == target_bucket_usd;
    let next_k = lo + Decimal::ONE;
    let next_in_depth = next_k <= max_k;
    let next_exceeds = if next_in_depth {
        let next_q = next_k * common_canonical_lot;
        match risk_notional(sell_bids, buy_asks, next_q) {
            Some(r) => r > target_bucket_usd,
            None => false,
        }
    } else {
        false
    };

    if !exact && !next_exceeds {
        return SizingOutcome::InsufficientDepth;
    }

    match build_filled(sell_bids, buy_asks, q_star, target_bucket_usd) {
        Some(bucket) => SizingOutcome::Filled(bucket),
        None => SizingOutcome::NormalizationInvariantViolation(
            "failed to build sized bucket from feasible quantity",
        ),
    }
}
