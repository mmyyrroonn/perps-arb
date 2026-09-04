//! Taker-taker L2 fill model (structural).
//!
//! Walks displayed depth best-first for a fixed canonical quantity.
//! Slippage is relative to the same-side BBO; price improvement is floored at 0.

use core_domain::book::BookSideLevel;
use rust_decimal::Decimal;
use thiserror::Error;

/// Version string embedded in `structural_simulation_policy_hash`.
pub const FILL_MODEL_VERSION: &str = "taker_taker_l2_v1";

/// Result of walking one book side for a fixed quantity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SideFill {
    /// Total notional paid/received for the filled quantity.
    pub notional_usd: Decimal,
    /// Best-of-book unit price at decision time (same-side BBO).
    pub bbo_unit_price_usd: Decimal,
    /// Absolute L2 depth slippage vs BBO notional (non-negative).
    pub slippage_usd: Decimal,
    /// Quantity successfully filled (equals requested when complete).
    pub filled_qty: Decimal,
    /// True when the full requested quantity was filled.
    pub complete: bool,
}

/// Round-trip taker fill of both legs at entry (and later exit).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TakerFill {
    pub sell: SideFill,
    pub buy: SideFill,
    /// Fee paid on sell notional at taker rate (non-negative contribution).
    pub sell_fee_usd: Decimal,
    /// Fee paid on buy notional at taker rate (non-negative contribution).
    pub buy_fee_usd: Decimal,
}

impl TakerFill {
    pub fn total_fees_usd(&self) -> Decimal {
        self.sell_fee_usd + self.buy_fee_usd
    }

    pub fn total_slippage_usd(&self) -> Decimal {
        self.sell.slippage_usd + self.buy.slippage_usd
    }

    pub fn complete(&self) -> bool {
        self.sell.complete && self.buy.complete
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum FillError {
    #[error("empty book side")]
    EmptyBook,
    #[error("non-positive quantity")]
    NonPositiveQty,
    #[error("non-positive taker fee bps")]
    InvalidFee,
}

/// Walk one book side for `qty` (best first).
///
/// For **bids** (selling into the book): BBO is highest bid; walking deeper
/// yields lower prices → sell proceeds decline → slippage = bbo_notional - actual.
/// For **asks** (buying from the book): BBO is lowest ask; walking deeper
/// yields higher prices → buy cost rises → slippage = actual - bbo_notional.
pub fn walk_side(
    levels: &[BookSideLevel],
    qty: Decimal,
    is_buy: bool,
) -> Result<SideFill, FillError> {
    if qty <= Decimal::ZERO {
        return Err(FillError::NonPositiveQty);
    }
    if levels.is_empty() {
        return Err(FillError::EmptyBook);
    }
    let bbo = levels[0].unit_price_usd;
    if bbo <= Decimal::ZERO {
        return Err(FillError::EmptyBook);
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

    let filled_qty = qty - remaining;
    let complete = remaining.is_zero();
    let bbo_notional = filled_qty * bbo;
    // Slippage never negative: price improvement floors at 0.
    let slippage_usd = if is_buy {
        (notional - bbo_notional).max(Decimal::ZERO)
    } else {
        (bbo_notional - notional).max(Decimal::ZERO)
    };

    Ok(SideFill {
        notional_usd: notional,
        bbo_unit_price_usd: bbo,
        slippage_usd,
        filled_qty,
        complete,
    })
}

/// Fee on notional: `notional * fee_bps / 10000`, floored at 0 (negative maker rebates
/// do not reduce execution cost in zero_latency_execution_cost).
pub fn fee_usd(notional: Decimal, taker_fee_bps: Decimal) -> Decimal {
    let raw = notional * taker_fee_bps / Decimal::from(10_000);
    raw.max(Decimal::ZERO)
}

/// Simultaneous taker sell + taker buy of the same canonical quantity.
pub fn taker_taker_fill(
    sell_bids: &[BookSideLevel],
    buy_asks: &[BookSideLevel],
    qty: Decimal,
    sell_taker_fee_bps: Decimal,
    buy_taker_fee_bps: Decimal,
) -> Result<TakerFill, FillError> {
    let sell = walk_side(sell_bids, qty, false)?;
    let buy = walk_side(buy_asks, qty, true)?;
    Ok(TakerFill {
        sell_fee_usd: fee_usd(sell.notional_usd, sell_taker_fee_bps),
        buy_fee_usd: fee_usd(buy.notional_usd, buy_taker_fee_bps),
        sell,
        buy,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn lvl(price: Decimal, qty: Decimal) -> BookSideLevel {
        BookSideLevel {
            unit_price_usd: price,
            canonical_qty: qty,
        }
    }

    #[test]
    fn buy_slippage_vs_bbo_is_non_negative() {
        let asks = [lvl(dec!(100), dec!(1)), lvl(dec!(101), dec!(1))];
        let fill = walk_side(&asks, dec!(2), true).unwrap();
        assert!(fill.complete);
        // actual = 100+101 = 201; bbo = 200; slip = 1
        assert_eq!(fill.notional_usd, dec!(201));
        assert_eq!(fill.slippage_usd, dec!(1));
    }

    #[test]
    fn sell_slippage_vs_bbo_is_non_negative() {
        let bids = [lvl(dec!(100), dec!(1)), lvl(dec!(99), dec!(1))];
        let fill = walk_side(&bids, dec!(2), false).unwrap();
        assert_eq!(fill.notional_usd, dec!(199));
        assert_eq!(fill.slippage_usd, dec!(1));
    }

    #[test]
    fn fee_floors_negative_rebate_at_zero() {
        assert_eq!(fee_usd(dec!(1000), dec!(-1)), Decimal::ZERO);
        assert_eq!(fee_usd(dec!(1000), dec!(10)), dec!(1));
    }
}
