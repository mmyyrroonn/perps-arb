//! Stage 30/40 pipeline glue: normalize levels → size bucket → gross entry → lifecycle hook.

use crate::lifecycle::{LifecycleEngine, LifecycleEvent, MarketObservation, StrictStateCounter};
use crate::normalize::{normalize_buy_level, normalize_sell_level, NormalizeError, VenuePriceUnit};
use crate::vwap::{gross_entry_bps, size_and_gross, VwapError};
use core_domain::sizing::SizingOutcome;
use core_domain::BookSideLevel;
use rust_decimal::Decimal;
use thiserror::Error;

/// Pipeline-level error.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum PipelineError {
    #[error(transparent)]
    Normalize(#[from] NormalizeError),
    #[error(transparent)]
    Vwap(#[from] VwapError),
}

/// Raw venue book level before normalization.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RawVenueLevel {
    pub venue_price: Decimal,
    pub venue_qty: Decimal,
}

/// Inputs for one directional pair evaluation at a target bucket.
#[derive(Clone, Debug)]
pub struct NormalizeInput {
    pub sell_levels: Vec<RawVenueLevel>,
    pub buy_levels: Vec<RawVenueLevel>,
    pub sell_unit: VenuePriceUnit,
    pub buy_unit: VenuePriceUnit,
    pub sell_contract_size: Decimal,
    pub buy_contract_size: Decimal,
    pub quote_fx_bid: Decimal,
    pub quote_fx_ask: Decimal,
    pub common_canonical_lot: Decimal,
    pub target_bucket_usd: Decimal,
}

/// Result of stage-30 normalization + sizing + gross.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NormalizedOpportunity {
    pub sell_bids_usd: Vec<BookSideLevel>,
    pub buy_asks_usd: Vec<BookSideLevel>,
    pub sizing: SizingOutcome,
    pub gross_entry_bps: Option<Decimal>,
}

/// Normalize both legs, size the target bucket, compute gross_entry_bps.
pub fn run_normalization(input: &NormalizeInput) -> Result<NormalizedOpportunity, PipelineError> {
    let mut sell_bids_usd = Vec::with_capacity(input.sell_levels.len());
    for lvl in &input.sell_levels {
        sell_bids_usd.push(normalize_sell_level(
            lvl.venue_price,
            lvl.venue_qty,
            input.sell_unit,
            input.sell_contract_size,
            input.quote_fx_bid,
        )?);
    }
    let mut buy_asks_usd = Vec::with_capacity(input.buy_levels.len());
    for lvl in &input.buy_levels {
        buy_asks_usd.push(normalize_buy_level(
            lvl.venue_price,
            lvl.venue_qty,
            input.buy_unit,
            input.buy_contract_size,
            input.quote_fx_ask,
        )?);
    }

    let (sizing, gross) = size_and_gross(
        &sell_bids_usd,
        &buy_asks_usd,
        input.common_canonical_lot,
        input.target_bucket_usd,
    );

    Ok(NormalizedOpportunity {
        sell_bids_usd,
        buy_asks_usd,
        sizing,
        gross_entry_bps: gross,
    })
}

/// Combined stage 40 step: optional strict-state count + lifecycle observation.
pub fn evaluate_lifecycle(
    engine: &mut LifecycleEngine,
    counter: &mut StrictStateCounter,
    obs: &MarketObservation<'_>,
) -> Vec<LifecycleEvent> {
    if obs.is_new_strict_state {
        counter.record_strict(obs.state_id);
    } else {
        counter.timer_tick();
    }
    engine.on_observation(obs)
}

/// Recompute gross from two VWAP decimals (fixture path).
pub fn recompute_gross_from_vwaps(
    sell_bid_vwap: Decimal,
    buy_ask_vwap: Decimal,
) -> Result<Decimal, VwapError> {
    gross_entry_bps(sell_bid_vwap, buy_ask_vwap)
}
