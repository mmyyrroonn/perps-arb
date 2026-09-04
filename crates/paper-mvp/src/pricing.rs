use crate::{BookState, FxValuationEvidence, Health, Venue};
use rust_decimal::Decimal;
use std::collections::BTreeMap;
use thiserror::Error;

const BPS: Decimal = Decimal::from_parts(10_000, 0, 0, false, 0);
/// Basis tolerance used by both entry admission and reference-triggered exits.
///
/// An entry whose modeled net edge does not clear this tolerance can be
/// negative solely because the exit trigger is allowed to stop 0.5 bps away
/// from the frozen reference.
pub const REFERENCE_EXIT_TOLERANCE_BPS: Decimal = Decimal::from_parts(5, 0, 0, false, 1);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum Capacity {
    Usd1k = 0,
    Usd5k = 1,
    Usd10k = 2,
    Usd20k = 3,
}

impl Capacity {
    pub const ALL: [Self; 4] = [Self::Usd1k, Self::Usd5k, Self::Usd10k, Self::Usd20k];

    pub const fn decision_notional(self) -> Decimal {
        match self {
            Self::Usd1k => Decimal::from_parts(1_000, 0, 0, false, 0),
            Self::Usd5k => Decimal::from_parts(5_000, 0, 0, false, 0),
            Self::Usd10k => Decimal::from_parts(10_000, 0, 0, false, 0),
            Self::Usd20k => Decimal::from_parts(20_000, 0, 0, false, 0),
        }
    }
}

#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[repr(u8)]
pub enum Direction {
    SellLeftBuyRight = 0,
    BuyLeftSellRight = 1,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CapacityStatus {
    Available,
    UnavailableBook,
    UnavailableMinimums,
    UnavailableInsufficientDepth,
    UnavailableFundingCalendar,
    UnavailableFundingWindow,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VenuePricingTerms {
    pub taker_fee_bps: Decimal,
    pub latency_ms: u64,
}

impl VenuePricingTerms {
    pub const fn new(taker_fee_bps: Decimal, latency_ms: u64) -> Self {
        Self {
            taker_fee_bps,
            latency_ms,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InstrumentPricingMeta {
    pub lot_size: Decimal,
    pub min_quantity: Decimal,
    pub min_notional_usd: Decimal,
}

impl InstrumentPricingMeta {
    pub const fn new(lot_size: Decimal, min_quantity: Decimal, min_notional_usd: Decimal) -> Self {
        Self {
            lot_size,
            min_quantity,
            min_notional_usd,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FxBbo {
    pub bid_usd_per_quote: Decimal,
    pub ask_usd_per_quote: Decimal,
}

impl FxBbo {
    pub const fn new(bid_usd_per_quote: Decimal, ask_usd_per_quote: Decimal) -> Self {
        Self {
            bid_usd_per_quote,
            ask_usd_per_quote,
        }
    }

    pub const fn usd() -> Self {
        Self::new(Decimal::ONE, Decimal::ONE)
    }

    pub fn mid(self) -> Decimal {
        (self.bid_usd_per_quote + self.ask_usd_per_quote) / Decimal::TWO
    }
}

#[derive(Clone, Debug)]
pub struct PricingLegInput {
    pub venue: Venue,
    pub book: BookState,
    pub metadata: InstrumentPricingMeta,
    pub fx: FxValuationEvidence,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FundingCalendarSnapshot {
    available: bool,
    settlements_ms: BTreeMap<Venue, Vec<i64>>,
}

impl FundingCalendarSnapshot {
    pub fn available(settlements_ms: BTreeMap<Venue, Vec<i64>>) -> Self {
        Self {
            available: true,
            settlements_ms,
        }
    }

    pub fn unavailable() -> Self {
        Self {
            available: false,
            settlements_ms: BTreeMap::new(),
        }
    }

    fn has_settlement_inclusive(&self, venue: Venue, start_ms: i64, end_ms: i64) -> bool {
        self.settlements_ms.get(&venue).is_some_and(|times| {
            times
                .iter()
                .any(|time| *time >= start_ms && *time <= end_ms)
        })
    }
}

#[derive(Clone, Debug)]
pub struct PricingInputs {
    pub left: PricingLegInput,
    pub right: PricingLegInput,
    pub reference_basis_bps: Decimal,
    pub observation_time_ms: i64,
    pub max_hold_ms: u64,
    pub venue_terms: BTreeMap<Venue, VenuePricingTerms>,
    pub funding: FundingCalendarSnapshot,
    pub latency_failure_reserve_bps: Decimal,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CapacityQuote {
    pub capacity: Capacity,
    pub status: CapacityStatus,
    pub quantity: Decimal,
    pub decision_risk_notional_usd: Decimal,
    pub normalized_mid_left_usd: Option<Decimal>,
    pub normalized_mid_right_usd: Option<Decimal>,
    pub entry_notional_left_usd: Option<Decimal>,
    pub entry_notional_right_usd: Option<Decimal>,
    pub entry_left: Option<EntrySweepEvidence>,
    pub entry_right: Option<EntrySweepEvidence>,
    pub executable_entry_basis_bps: Option<Decimal>,
    pub gross_convergence_capture_bps: Option<Decimal>,
    pub open_taker_fees_bps: Option<Decimal>,
    pub reserved_close_taker_fees_bps: Option<Decimal>,
    pub exit_liquidity_reserve_bps: Option<Decimal>,
    pub latency_failure_reserve_bps: Option<Decimal>,
    pub funding_reserve_bps: Option<Decimal>,
    pub candidate_net_bps: Option<Decimal>,
}

impl CapacityQuote {
    fn unavailable(
        capacity: Capacity,
        status: CapacityStatus,
        quantity: Decimal,
        decision_risk_notional_usd: Decimal,
        mids: Option<(Decimal, Decimal)>,
    ) -> Self {
        Self {
            capacity,
            status,
            quantity,
            decision_risk_notional_usd,
            normalized_mid_left_usd: mids.map(|value| value.0),
            normalized_mid_right_usd: mids.map(|value| value.1),
            entry_notional_left_usd: None,
            entry_notional_right_usd: None,
            entry_left: None,
            entry_right: None,
            executable_entry_basis_bps: None,
            gross_convergence_capture_bps: None,
            open_taker_fees_bps: None,
            reserved_close_taker_fees_bps: None,
            exit_liquidity_reserve_bps: None,
            latency_failure_reserve_bps: None,
            funding_reserve_bps: None,
            candidate_net_bps: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Candidate {
    pub direction: Direction,
    pub buckets: BTreeMap<Capacity, CapacityQuote>,
    pub market_eligible_10k: bool,
}

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum PricingError {
    #[error("missing versioned pricing terms for venue {0:?}")]
    MissingVenueTerms(Venue),
    #[error("invalid fee, latency, lot, minimum, FX, or hold configuration")]
    InvalidConfig,
    #[error("common lot calculation overflowed")]
    LotOverflow,
}

#[derive(Clone, Copy)]
enum TradeSide {
    Buy,
    Sell,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct EntrySweepEvidence {
    pub vwap_native: Decimal,
    pub vwap_usd: Decimal,
    pub notional_native: Decimal,
    pub notional_usd: Decimal,
    pub worst_price_native: Decimal,
}

pub fn price_candidate(
    inputs: &PricingInputs,
    direction: Direction,
) -> Result<Candidate, PricingError> {
    validate_inputs(inputs)?;
    let left_terms = inputs
        .venue_terms
        .get(&inputs.left.venue)
        .copied()
        .ok_or(PricingError::MissingVenueTerms(inputs.left.venue))?;
    let right_terms = inputs
        .venue_terms
        .get(&inputs.right.venue)
        .copied()
        .ok_or(PricingError::MissingVenueTerms(inputs.right.venue))?;
    let mids = normalized_mids(inputs);
    let common_lot = common_lot(
        inputs.left.metadata.lot_size,
        inputs.right.metadata.lot_size,
    )?;
    let funding_status = funding_status(inputs, left_terms, right_terms);
    let mut buckets = BTreeMap::new();

    for capacity in Capacity::ALL {
        let target = capacity.decision_notional();
        let raw_quantity = target / mids.0.max(mids.1);
        let quantity = (raw_quantity / common_lot).floor() * common_lot;
        let risk_notional = quantity * mids.0.max(mids.1);
        let minimums_ok = quantity > Decimal::ZERO
            && quantity >= inputs.left.metadata.min_quantity
            && quantity >= inputs.right.metadata.min_quantity
            && quantity * mids.0 >= inputs.left.metadata.min_notional_usd
            && quantity * mids.1 >= inputs.right.metadata.min_notional_usd;
        if !minimums_ok {
            buckets.insert(
                capacity,
                CapacityQuote::unavailable(
                    capacity,
                    CapacityStatus::UnavailableMinimums,
                    quantity,
                    risk_notional,
                    Some(mids),
                ),
            );
            continue;
        }
        if let Some(status) = funding_status {
            buckets.insert(
                capacity,
                CapacityQuote::unavailable(capacity, status, quantity, risk_notional, Some(mids)),
            );
            continue;
        }

        let (entry_left_side, entry_right_side) = match direction {
            Direction::SellLeftBuyRight => (TradeSide::Sell, TradeSide::Buy),
            Direction::BuyLeftSellRight => (TradeSide::Buy, TradeSide::Sell),
        };
        let Some(entry_left) = sweep(&inputs.left, entry_left_side, quantity) else {
            buckets.insert(
                capacity,
                CapacityQuote::unavailable(
                    capacity,
                    CapacityStatus::UnavailableInsufficientDepth,
                    quantity,
                    risk_notional,
                    Some(mids),
                ),
            );
            continue;
        };
        let Some(entry_right) = sweep(&inputs.right, entry_right_side, quantity) else {
            buckets.insert(
                capacity,
                CapacityQuote::unavailable(
                    capacity,
                    CapacityStatus::UnavailableInsufficientDepth,
                    quantity,
                    risk_notional,
                    Some(mids),
                ),
            );
            continue;
        };
        let Some(close_left) = sweep(&inputs.left, opposite(entry_left_side), quantity) else {
            buckets.insert(
                capacity,
                CapacityQuote::unavailable(
                    capacity,
                    CapacityStatus::UnavailableInsufficientDepth,
                    quantity,
                    risk_notional,
                    Some(mids),
                ),
            );
            continue;
        };
        let Some(close_right) = sweep(&inputs.right, opposite(entry_right_side), quantity) else {
            buckets.insert(
                capacity,
                CapacityQuote::unavailable(
                    capacity,
                    CapacityStatus::UnavailableInsufficientDepth,
                    quantity,
                    risk_notional,
                    Some(mids),
                ),
            );
            continue;
        };

        let reference_ratio = Decimal::ONE + inputs.reference_basis_bps / BPS;
        let anchor_sum = mids.0 + mids.1;
        let reference_exit_right = anchor_sum / (Decimal::ONE + reference_ratio);
        let reference_exit_left = reference_ratio * reference_exit_right;
        let (executable_basis, gross_capture_usd, exit_reserve_usd) = match direction {
            Direction::SellLeftBuyRight => (
                BPS * (entry_left.vwap_usd / entry_right.vwap_usd - Decimal::ONE),
                quantity
                    * (entry_left.vwap_usd - entry_right.vwap_usd - reference_exit_left
                        + reference_exit_right),
                quantity * (close_left.vwap_usd - mids.0).max(Decimal::ZERO)
                    + quantity * (mids.1 - close_right.vwap_usd).max(Decimal::ZERO),
            ),
            Direction::BuyLeftSellRight => (
                BPS * (entry_left.vwap_usd / entry_right.vwap_usd - Decimal::ONE),
                quantity
                    * (-entry_left.vwap_usd + entry_right.vwap_usd + reference_exit_left
                        - reference_exit_right),
                quantity * (mids.0 - close_left.vwap_usd).max(Decimal::ZERO)
                    + quantity * (close_right.vwap_usd - mids.1).max(Decimal::ZERO),
            ),
        };
        let open_fee_usd = fee(entry_left.notional_usd, left_terms.taker_fee_bps)
            + fee(entry_right.notional_usd, right_terms.taker_fee_bps);
        let close_fee_usd = fee(close_left.notional_usd, left_terms.taker_fee_bps)
            + fee(close_right.notional_usd, right_terms.taker_fee_bps);
        let gross_bps = BPS * gross_capture_usd / risk_notional;
        let open_fee_bps = BPS * open_fee_usd / risk_notional;
        let close_fee_bps = BPS * close_fee_usd / risk_notional;
        let exit_reserve_bps = BPS * exit_reserve_usd / risk_notional;
        let funding_reserve_bps = Decimal::ZERO;
        let candidate_net_bps = gross_bps
            - open_fee_bps
            - close_fee_bps
            - exit_reserve_bps
            - inputs.latency_failure_reserve_bps
            - funding_reserve_bps;
        buckets.insert(
            capacity,
            CapacityQuote {
                capacity,
                status: CapacityStatus::Available,
                quantity,
                decision_risk_notional_usd: risk_notional,
                normalized_mid_left_usd: Some(mids.0),
                normalized_mid_right_usd: Some(mids.1),
                entry_notional_left_usd: Some(entry_left.notional_usd),
                entry_notional_right_usd: Some(entry_right.notional_usd),
                entry_left: Some(entry_left),
                entry_right: Some(entry_right),
                executable_entry_basis_bps: Some(executable_basis),
                gross_convergence_capture_bps: Some(gross_bps),
                open_taker_fees_bps: Some(open_fee_bps),
                reserved_close_taker_fees_bps: Some(close_fee_bps),
                exit_liquidity_reserve_bps: Some(exit_reserve_bps),
                latency_failure_reserve_bps: Some(inputs.latency_failure_reserve_bps),
                funding_reserve_bps: Some(funding_reserve_bps),
                candidate_net_bps: Some(candidate_net_bps),
            },
        );
    }

    let market_eligible_10k = buckets.get(&Capacity::Usd10k).is_some_and(|bucket| {
        bucket.status == CapacityStatus::Available
            && bucket
                .candidate_net_bps
                .is_some_and(|net| net > REFERENCE_EXIT_TOLERANCE_BPS)
    });
    Ok(Candidate {
        direction,
        buckets,
        market_eligible_10k,
    })
}

fn validate_inputs(inputs: &PricingInputs) -> Result<(), PricingError> {
    let valid_meta = |meta: InstrumentPricingMeta| {
        meta.lot_size > Decimal::ZERO
            && meta.min_quantity >= Decimal::ZERO
            && meta.min_notional_usd >= Decimal::ZERO
    };
    if inputs.left.venue == inputs.right.venue
        || inputs.max_hold_ms == 0
        || !valid_meta(inputs.left.metadata)
        || !valid_meta(inputs.right.metadata)
        || inputs.left.fx.validate().is_err()
        || inputs.right.fx.validate().is_err()
        || inputs.latency_failure_reserve_bps < Decimal::ZERO
    {
        return Err(PricingError::InvalidConfig);
    }
    for terms in inputs.venue_terms.values() {
        if terms.taker_fee_bps < Decimal::ZERO || terms.latency_ms == 0 {
            return Err(PricingError::InvalidConfig);
        }
    }
    Ok(())
}

fn normalized_mids(inputs: &PricingInputs) -> (Decimal, Decimal) {
    (
        raw_mid(&inputs.left.book).unwrap_or_default() * evidence_mid(&inputs.left.fx),
        raw_mid(&inputs.right.book).unwrap_or_default() * evidence_mid(&inputs.right.fx),
    )
}

fn raw_mid(book: &BookState) -> Option<Decimal> {
    if book.health() != Health::Healthy {
        return None;
    }
    Some((book.bids().first()?.price + book.asks().first()?.price) / Decimal::TWO)
}

fn sweep(leg: &PricingLegInput, side: TradeSide, quantity: Decimal) -> Option<EntrySweepEvidence> {
    if leg.book.health() != Health::Healthy || quantity <= Decimal::ZERO {
        return None;
    }
    let (levels, fx) = match side {
        TradeSide::Buy => (leg.book.asks(), evidence_rate(&leg.fx, TradeSide::Buy)),
        TradeSide::Sell => (leg.book.bids(), evidence_rate(&leg.fx, TradeSide::Sell)),
    };
    let mut remaining = quantity;
    let mut notional_native = Decimal::ZERO;
    for level in levels {
        let filled = remaining.min(level.quantity);
        notional_native += filled * level.price;
        remaining -= filled;
        if remaining.is_zero() {
            let notional_usd = notional_native * fx;
            return Some(EntrySweepEvidence {
                vwap_native: notional_native / quantity,
                vwap_usd: notional_usd / quantity,
                notional_native,
                notional_usd,
                worst_price_native: level.price,
            });
        }
    }
    None
}

fn evidence_rate(evidence: &FxValuationEvidence, side: TradeSide) -> Decimal {
    match evidence.public_bid_ask() {
        Some((bid, ask)) => match side {
            TradeSide::Buy => ask,
            TradeSide::Sell => bid,
        },
        None => evidence.selected_rate_usd_per_quote(),
    }
}

fn evidence_mid(evidence: &FxValuationEvidence) -> Decimal {
    evidence.public_bid_ask().map_or_else(
        || evidence.selected_rate_usd_per_quote(),
        |(bid, ask)| (bid + ask) / Decimal::TWO,
    )
}

fn opposite(side: TradeSide) -> TradeSide {
    match side {
        TradeSide::Buy => TradeSide::Sell,
        TradeSide::Sell => TradeSide::Buy,
    }
}

fn fee(notional_usd: Decimal, fee_bps: Decimal) -> Decimal {
    notional_usd.abs() * fee_bps / BPS
}

fn funding_status(
    inputs: &PricingInputs,
    left: VenuePricingTerms,
    right: VenuePricingTerms,
) -> Option<CapacityStatus> {
    if !inputs.funding.available {
        return Some(CapacityStatus::UnavailableFundingCalendar);
    }
    let min_deadline = inputs.observation_time_ms
        + i64::try_from(left.latency_ms.min(right.latency_ms)).unwrap_or(i64::MAX);
    let max_latency = left.latency_ms.max(right.latency_ms);
    let end = inputs
        .observation_time_ms
        .saturating_add(i64::try_from(max_latency).unwrap_or(i64::MAX))
        .saturating_add(i64::try_from(inputs.max_hold_ms).unwrap_or(i64::MAX))
        .saturating_add(i64::try_from(max_latency).unwrap_or(i64::MAX));
    if inputs
        .funding
        .has_settlement_inclusive(inputs.left.venue, min_deadline, end)
        || inputs
            .funding
            .has_settlement_inclusive(inputs.right.venue, min_deadline, end)
    {
        Some(CapacityStatus::UnavailableFundingWindow)
    } else {
        None
    }
}

fn common_lot(left: Decimal, right: Decimal) -> Result<Decimal, PricingError> {
    let scale = left.scale().max(right.scale());
    let left_factor = 10_i128
        .checked_pow(scale - left.scale())
        .ok_or(PricingError::LotOverflow)?;
    let right_factor = 10_i128
        .checked_pow(scale - right.scale())
        .ok_or(PricingError::LotOverflow)?;
    let left_units = left
        .mantissa()
        .checked_mul(left_factor)
        .ok_or(PricingError::LotOverflow)?;
    let right_units = right
        .mantissa()
        .checked_mul(right_factor)
        .ok_or(PricingError::LotOverflow)?;
    let gcd = gcd(left_units.abs(), right_units.abs());
    let lcm = left_units
        .checked_div(gcd)
        .and_then(|value| value.checked_mul(right_units))
        .map(i128::abs)
        .ok_or(PricingError::LotOverflow)?;
    Ok(Decimal::from_i128_with_scale(lcm, scale))
}

fn gcd(mut left: i128, mut right: i128) -> i128 {
    while right != 0 {
        let remainder = left % right;
        left = right;
        right = remainder;
    }
    left.max(1)
}
