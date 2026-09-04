//! Stage 30 foundations: venue price unit → USD unit prices (v3).
//!
//! - `QuotePerCanonicalUnit`: venue price is already per share / canonical unit.
//! - `QuotePerContract`: venue price is per contract; divide by `contract_size_canonical`.
//! - Sell leg uses FX **bid**; buy leg uses FX **ask** (never mid).

use core_domain::BookSideLevel;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// How a venue quotes its price levels.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum VenuePriceUnit {
    /// Price is already per canonical underlying unit (share).
    QuotePerCanonicalUnit,
    /// Price is per contract; must divide by `contract_size_canonical`.
    QuotePerContract,
}

/// Errors from price / lot normalization (fail closed).
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum NormalizeError {
    #[error("contract_size_canonical must be positive")]
    NonPositiveContractSize,
    #[error("venue_price must be positive")]
    NonPositiveVenuePrice,
    #[error("canonical_qty / contract qty must be positive")]
    NonPositiveQuantity,
    #[error("FX rate must be positive")]
    NonPositiveFxRate,
    #[error("lot step must be positive")]
    NonPositiveLotStep,
    #[error("unhedgeable lot: canonical quantities differ after quantization")]
    UnhedgeableLot,
    #[error("LCM of lot steps overflowed scaled integer mantissas")]
    LotStepLcmOverflow,
}

/// Convert a raw venue price into quote-currency unit price per canonical unit.
pub fn unit_price_quote(
    venue_price: Decimal,
    unit: VenuePriceUnit,
    contract_size_canonical: Decimal,
) -> Result<Decimal, NormalizeError> {
    if venue_price <= Decimal::ZERO {
        return Err(NormalizeError::NonPositiveVenuePrice);
    }
    match unit {
        VenuePriceUnit::QuotePerCanonicalUnit => Ok(venue_price),
        VenuePriceUnit::QuotePerContract => {
            if contract_size_canonical <= Decimal::ZERO {
                return Err(NormalizeError::NonPositiveContractSize);
            }
            Ok(venue_price / contract_size_canonical)
        }
    }
}

/// Sell-side USD unit price: quote unit price × FX bid.
pub fn sell_unit_price_usd(
    bid_unit_price_quote: Decimal,
    quote_fx_bid: Decimal,
) -> Result<Decimal, NormalizeError> {
    if bid_unit_price_quote <= Decimal::ZERO {
        return Err(NormalizeError::NonPositiveVenuePrice);
    }
    if quote_fx_bid <= Decimal::ZERO {
        return Err(NormalizeError::NonPositiveFxRate);
    }
    Ok(bid_unit_price_quote * quote_fx_bid)
}

/// Buy-side USD unit price: quote unit price × FX ask.
pub fn buy_unit_price_usd(
    ask_unit_price_quote: Decimal,
    quote_fx_ask: Decimal,
) -> Result<Decimal, NormalizeError> {
    if ask_unit_price_quote <= Decimal::ZERO {
        return Err(NormalizeError::NonPositiveVenuePrice);
    }
    if quote_fx_ask <= Decimal::ZERO {
        return Err(NormalizeError::NonPositiveFxRate);
    }
    Ok(ask_unit_price_quote * quote_fx_ask)
}

/// Normalize one sell-side (bid) venue level into USD unit price + canonical qty.
pub fn normalize_sell_level(
    venue_price: Decimal,
    venue_qty: Decimal,
    unit: VenuePriceUnit,
    contract_size_canonical: Decimal,
    quote_fx_bid: Decimal,
) -> Result<BookSideLevel, NormalizeError> {
    let unit_q = unit_price_quote(venue_price, unit, contract_size_canonical)?;
    let unit_price_usd = sell_unit_price_usd(unit_q, quote_fx_bid)?;
    let canonical_qty = venue_qty_to_canonical(venue_qty, unit, contract_size_canonical)?;
    Ok(BookSideLevel {
        unit_price_usd,
        canonical_qty,
    })
}

/// Normalize one buy-side (ask) venue level into USD unit price + canonical qty.
pub fn normalize_buy_level(
    venue_price: Decimal,
    venue_qty: Decimal,
    unit: VenuePriceUnit,
    contract_size_canonical: Decimal,
    quote_fx_ask: Decimal,
) -> Result<BookSideLevel, NormalizeError> {
    let unit_q = unit_price_quote(venue_price, unit, contract_size_canonical)?;
    let unit_price_usd = buy_unit_price_usd(unit_q, quote_fx_ask)?;
    let canonical_qty = venue_qty_to_canonical(venue_qty, unit, contract_size_canonical)?;
    Ok(BookSideLevel {
        unit_price_usd,
        canonical_qty,
    })
}

/// Map venue quantity display into canonical underlying quantity.
pub fn venue_qty_to_canonical(
    venue_qty: Decimal,
    unit: VenuePriceUnit,
    contract_size_canonical: Decimal,
) -> Result<Decimal, NormalizeError> {
    if venue_qty <= Decimal::ZERO {
        return Err(NormalizeError::NonPositiveQuantity);
    }
    match unit {
        // Venue qty already expressed in canonical units (shares).
        VenuePriceUnit::QuotePerCanonicalUnit => Ok(venue_qty),
        // Venue qty is contract count.
        VenuePriceUnit::QuotePerContract => {
            if contract_size_canonical <= Decimal::ZERO {
                return Err(NormalizeError::NonPositiveContractSize);
            }
            Ok(venue_qty * contract_size_canonical)
        }
    }
}

/// Canonical lot step for a venue listing.
///
/// `canonical_lot_step = contract_size_canonical × contract_lot_step` for contract venues.
pub fn canonical_lot_step(
    unit: VenuePriceUnit,
    contract_size_canonical: Decimal,
    contract_lot_step: Decimal,
) -> Result<Decimal, NormalizeError> {
    if contract_lot_step <= Decimal::ZERO {
        return Err(NormalizeError::NonPositiveLotStep);
    }
    match unit {
        VenuePriceUnit::QuotePerCanonicalUnit => Ok(contract_lot_step),
        VenuePriceUnit::QuotePerContract => {
            if contract_size_canonical <= Decimal::ZERO {
                return Err(NormalizeError::NonPositiveContractSize);
            }
            Ok(contract_size_canonical * contract_lot_step)
        }
    }
}

/// Apply FX snapshot bid/ask to quote unit prices (never mid).
pub fn apply_fx_to_unit_prices(
    bid_unit_price_quote: Decimal,
    ask_unit_price_quote: Decimal,
    fx: &reference_fx::QuoteFxSnapshot,
) -> Result<(Decimal, Decimal), NormalizeError> {
    let sell = sell_unit_price_usd(bid_unit_price_quote, fx.rate_for_sell_leg())?;
    let buy = buy_unit_price_usd(ask_unit_price_quote, fx.rate_for_buy_leg())?;
    Ok((sell, buy))
}

/// Prefer registry `contract_multiplier` as contract_size_canonical when listing is present.
pub fn contract_size_from_listing(listing: &instrument_registry::VenueListing) -> Decimal {
    listing.contract_multiplier
}

/// Minimum common expressible canonical lot step across two venues (v3/v5).
///
/// This is the **least common multiple** of both venues' `canonical_lot_step`
/// (not GCD). Quantities in `Q = { k × common | k ≥ 1 }` must be expressible
/// as integer multiples of each venue step.
///
/// Examples: LCM(0.1, 0.2) = 0.2; LCM(0.3, 0.2) = 0.6; LCM(0.1, 0.1) = 0.1.
pub fn common_canonical_lot_step(
    step_a: Decimal,
    step_b: Decimal,
) -> Result<Decimal, NormalizeError> {
    if step_a <= Decimal::ZERO || step_b <= Decimal::ZERO {
        return Err(NormalizeError::NonPositiveLotStep);
    }
    // Scale both values to a common integer mantissa, take LCM, scale back.
    let scale = step_a.scale().max(step_b.scale());
    let scale_factor = ten_pow_u32(scale);
    let a = (step_a * scale_factor).trunc().mantissa();
    let b = (step_b * scale_factor).trunc().mantissa();
    if a <= 0 || b <= 0 {
        return Err(NormalizeError::NonPositiveLotStep);
    }
    // Overflow-safe LCM: a/gcd * b (divide first).
    let g = gcd_i128(a, b);
    let a_div = a / g;
    let lcm = a_div
        .checked_mul(b)
        .ok_or(NormalizeError::LotStepLcmOverflow)?;
    let common = Decimal::from_i128_with_scale(lcm, scale);
    if common <= Decimal::ZERO {
        return Err(NormalizeError::NonPositiveLotStep);
    }
    Ok(common)
}

fn ten_pow_u32(scale: u32) -> Decimal {
    let mut d = Decimal::ONE;
    for _ in 0..scale {
        d *= Decimal::TEN;
    }
    d
}

fn gcd_i128(mut a: i128, mut b: i128) -> i128 {
    a = a.abs();
    b = b.abs();
    while b != 0 {
        let t = a % b;
        a = b;
        b = t;
    }
    a
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn quote_per_contract_divides_by_size() {
        let u = unit_price_quote(dec!(200), VenuePriceUnit::QuotePerContract, dec!(10)).unwrap();
        assert_eq!(u, dec!(20));
    }

    #[test]
    fn quote_per_canonical_passthrough() {
        let u =
            unit_price_quote(dec!(208.18), VenuePriceUnit::QuotePerCanonicalUnit, dec!(1)).unwrap();
        assert_eq!(u, dec!(208.18));
    }

    #[test]
    fn sell_uses_bid_buy_uses_ask() {
        let sell = sell_unit_price_usd(dec!(100), dec!(0.999)).unwrap();
        let buy = buy_unit_price_usd(dec!(100), dec!(1.001)).unwrap();
        assert_eq!(sell, dec!(99.9));
        assert_eq!(buy, dec!(100.1));
        assert!(sell < buy);
    }

    #[test]
    fn common_lot_of_equal_steps() {
        let c = common_canonical_lot_step(dec!(0.1), dec!(0.1)).unwrap();
        assert_eq!(c, dec!(0.1));
    }

    #[test]
    fn common_lot_lcm_unequal_steps_0_1_and_0_2() {
        // Minimum common expressible step is LCM, not GCD: LCM(0.1, 0.2) = 0.2
        let c = common_canonical_lot_step(dec!(0.1), dec!(0.2)).unwrap();
        assert_eq!(c, dec!(0.2));
    }

    #[test]
    fn common_lot_lcm_unequal_steps_0_3_and_0_2() {
        // LCM(0.3, 0.2) = 0.6 (GCD would wrongly yield 0.1)
        let c = common_canonical_lot_step(dec!(0.3), dec!(0.2)).unwrap();
        assert_eq!(c, dec!(0.6));
    }
}
