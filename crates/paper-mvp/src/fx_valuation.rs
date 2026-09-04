use crate::{
    FxBbo, FxPair, FxValuationEvidence, MonotonicNs, Side, StablecoinUsdMode, StateVersion, Venue,
};
use rust_decimal::Decimal;
use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};
use thiserror::Error;

#[derive(Clone, Copy, Debug)]
struct FxValuationMark {
    version: StateVersion,
    source_time: MonotonicNs,
    source_utc_ns: Option<i128>,
    admission_time: MonotonicNs,
    bbo: FxBbo,
}

type PublicMarks = BTreeMap<FxPair, BTreeMap<(MonotonicNs, StateVersion), FxValuationMark>>;

#[derive(Clone, Debug)]
pub struct StablecoinValuator {
    mode: StablecoinUsdMode,
    public_marks: Arc<RwLock<PublicMarks>>,
}

#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
#[error("stablecoin FX valuation evidence is unavailable")]
pub struct FxUnavailable;

impl StablecoinValuator {
    pub fn new(mode: StablecoinUsdMode) -> Self {
        Self {
            mode,
            public_marks: Arc::new(RwLock::new(BTreeMap::new())),
        }
    }

    pub const fn mode(&self) -> StablecoinUsdMode {
        self.mode
    }

    pub fn record_public_mark(
        &self,
        pair: FxPair,
        version: StateVersion,
        source_time: MonotonicNs,
        source_utc_ns: Option<i128>,
        admission_time: MonotonicNs,
        bbo: FxBbo,
    ) -> Result<(), FxUnavailable> {
        if version.0 == 0
            || source_time > admission_time
            || bbo.bid_usd_per_quote <= Decimal::ZERO
            || bbo.ask_usd_per_quote < bbo.bid_usd_per_quote
        {
            return Err(FxUnavailable);
        }
        self.public_marks
            .write()
            .map_err(|_| FxUnavailable)?
            .entry(pair)
            .or_default()
            .insert(
                (admission_time, version),
                FxValuationMark {
                    version,
                    source_time,
                    source_utc_ns,
                    admission_time,
                    bbo,
                },
            );
        Ok(())
    }

    pub fn evidence_at(
        &self,
        venue: Venue,
        side: Side,
        at: MonotonicNs,
        strict_before: bool,
        freshness: MonotonicNs,
    ) -> Result<FxValuationEvidence, FxUnavailable> {
        self.evidence_for_pair_at(pair_for_venue(venue), side, at, strict_before, freshness)
    }

    pub fn evidence_for_pair_at(
        &self,
        pair: FxPair,
        side: Side,
        at: MonotonicNs,
        strict_before: bool,
        freshness: MonotonicNs,
    ) -> Result<FxValuationEvidence, FxUnavailable> {
        if self.mode == StablecoinUsdMode::Parity {
            return Ok(FxValuationEvidence::Parity {
                pair,
                selected_rate_usd_per_quote: Decimal::ONE,
            });
        }

        let marks = self.public_marks.read().map_err(|_| FxUnavailable)?;
        let mark = marks
            .get(&pair)
            .ok_or(FxUnavailable)?
            .iter()
            .rev()
            .find(|((admission_time, _), _)| {
                if strict_before {
                    *admission_time < at
                } else {
                    *admission_time <= at
                }
            })
            .map(|(_, mark)| *mark)
            .ok_or(FxUnavailable)?;
        let age = at.0.checked_sub(mark.source_time.0).ok_or(FxUnavailable)?;
        if age > freshness.0 {
            return Err(FxUnavailable);
        }
        let selected_rate_usd_per_quote = match side {
            Side::Buy => mark.bbo.ask_usd_per_quote,
            Side::Sell => mark.bbo.bid_usd_per_quote,
        };
        Ok(FxValuationEvidence::Public {
            pair,
            version: mark.version,
            source_time: Some(mark.source_time),
            source_utc_ns: mark.source_utc_ns,
            admission_time: mark.admission_time,
            bid_usd_per_quote: mark.bbo.bid_usd_per_quote,
            ask_usd_per_quote: mark.bbo.ask_usd_per_quote,
            selected_rate_usd_per_quote,
        })
    }

    pub fn prune_public_marks(&self, completed_query_floor: MonotonicNs, retention: MonotonicNs) {
        let Ok(mut public_marks) = self.public_marks.write() else {
            return;
        };
        for marks in public_marks.values_mut() {
            let Some(((newest_admission, _), _)) = marks.last_key_value() else {
                continue;
            };
            let anchor = completed_query_floor.0.min(newest_admission.0);
            let cutoff = anchor.saturating_sub(retention.0);
            while let Some(((oldest_admission, _), _)) = marks.first_key_value() {
                if oldest_admission.0 >= cutoff {
                    break;
                }
                marks.pop_first();
            }
        }
    }

    pub fn public_mark_count(&self, pair: FxPair) -> usize {
        self.public_marks
            .read()
            .ok()
            .and_then(|marks| marks.get(&pair).map(BTreeMap::len))
            .unwrap_or_default()
    }
}

pub const fn pair_for_venue(venue: Venue) -> FxPair {
    match venue {
        Venue::HyperliquidXyz | Venue::LighterStandard => FxPair::UsdcUsd,
        Venue::Grvt => FxPair::UsdtUsd,
    }
}
