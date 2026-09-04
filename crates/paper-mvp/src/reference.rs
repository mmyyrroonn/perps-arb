use crate::{BeforeTimeBundle, CanonicalPair, MonotonicNs, Ticker};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, VecDeque};
use thiserror::Error;

pub const REFERENCE_SAMPLE_INTERVAL_NS: u64 = 1_000_000_000;
pub const DEFAULT_REFERENCE_WINDOW_NS: u64 = 4 * 60 * 60 * REFERENCE_SAMPLE_INTERVAL_NS;
pub const DEFAULT_MAX_MOVE_BPS_PER_MINUTE: Decimal = Decimal::ONE;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReferenceMode {
    Zero,
    Adaptive,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum MarketSession {
    PreMarket = 0,
    Regular = 1,
    PostMarket = 2,
    OvernightClosed = 3,
    Weekend = 4,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ReferenceScope {
    pub ticker: Ticker,
    pub pair: CanonicalPair,
    pub session: MarketSession,
}

impl ReferenceScope {
    pub const fn new(ticker: Ticker, pair: CanonicalPair, session: MarketSession) -> Self {
        Self {
            ticker,
            pair,
            session,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReferenceSampleTick {
    pub id: u64,
    pub economic_time: MonotonicNs,
}

impl ReferenceSampleTick {
    pub fn anchored(run_start: MonotonicNs, id: u64) -> Result<Self, ReferenceError> {
        if id == 0 {
            return Err(ReferenceError::InvalidTickId);
        }
        let offset = id
            .checked_mul(REFERENCE_SAMPLE_INTERVAL_NS)
            .ok_or(ReferenceError::TimeOverflow)?;
        let economic_time = run_start
            .0
            .checked_add(offset)
            .map(MonotonicNs)
            .ok_or(ReferenceError::TimeOverflow)?;
        Ok(Self { id, economic_time })
    }
}

#[derive(Clone, Debug)]
pub struct ReferenceConfig {
    pub mode: ReferenceMode,
    pub run_start: MonotonicNs,
    pub model_version: String,
    pub bootstrap_samples: u64,
    pub full_transition_samples: u64,
    pub rolling_window: MonotonicNs,
    pub max_move_bps_per_minute: Decimal,
}

impl ReferenceConfig {
    pub fn default_for_run(run_start: MonotonicNs, model_version: impl Into<String>) -> Self {
        Self {
            mode: ReferenceMode::Adaptive,
            run_start,
            model_version: model_version.into(),
            bootstrap_samples: 60,
            full_transition_samples: 600,
            rolling_window: MonotonicNs(DEFAULT_REFERENCE_WINDOW_NS),
            max_move_bps_per_minute: DEFAULT_MAX_MOVE_BPS_PER_MINUTE,
        }
    }

    fn validate(&self) -> Result<(), ReferenceError> {
        if self.bootstrap_samples == 0
            || self.full_transition_samples < self.bootstrap_samples
            || self.rolling_window.0 == 0
            || self.max_move_bps_per_minute.is_sign_negative()
        {
            return Err(ReferenceError::InvalidConfig);
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StopReason {
    Duration,
    Other,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoricalReferenceSeed {
    pub scope: ReferenceScope,
    pub model_version: String,
    pub age_calendar_days: u8,
    pub planned_stop: bool,
    pub stop_reason: StopReason,
    pub valid_samples: u64,
    pub reference_bps: Decimal,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SeedSource {
    SuccessfulRun,
    TickerConfig,
    PairConfig,
    BootstrapMedian,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct SeedSelection {
    value: Decimal,
    source: SeedSource,
}

#[derive(Clone, Debug, Default)]
pub struct ReferenceSeedCatalog {
    historical: Vec<HistoricalReferenceSeed>,
    ticker_overrides: BTreeMap<(Ticker, MarketSession), Decimal>,
    pair_defaults: BTreeMap<(CanonicalPair, MarketSession), Decimal>,
}

impl ReferenceSeedCatalog {
    pub fn insert_historical(&mut self, seed: HistoricalReferenceSeed) {
        self.historical.push(seed);
    }

    pub fn insert_ticker_override(
        &mut self,
        ticker: Ticker,
        session: MarketSession,
        reference_bps: Decimal,
    ) {
        self.ticker_overrides
            .insert((ticker, session), reference_bps);
    }

    pub fn insert_pair_default(
        &mut self,
        pair: CanonicalPair,
        session: MarketSession,
        reference_bps: Decimal,
    ) {
        self.pair_defaults.insert((pair, session), reference_bps);
    }

    fn resolve(&self, scope: ReferenceScope, model_version: &str) -> Option<SeedSelection> {
        if let Some(seed) = self
            .historical
            .iter()
            .filter(|seed| {
                seed.scope == scope
                    && seed.model_version == model_version
                    && seed.age_calendar_days <= 7
                    && seed.planned_stop
                    && seed.stop_reason == StopReason::Duration
                    && seed.valid_samples >= 600
            })
            .min_by_key(|seed| seed.age_calendar_days)
        {
            return Some(SeedSelection {
                value: seed.reference_bps,
                source: SeedSource::SuccessfulRun,
            });
        }
        if let Some(value) = self.ticker_overrides.get(&(scope.ticker, scope.session)) {
            return Some(SeedSelection {
                value: *value,
                source: SeedSource::TickerConfig,
            });
        }
        self.pair_defaults
            .get(&(scope.pair, scope.session))
            .map(|value| SeedSelection {
                value: *value,
                source: SeedSource::PairConfig,
            })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReferenceReadiness {
    ObservingNoSeed,
    ReadyZero,
    ReadySeeded,
    ReadyBootstrapped,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReferenceState {
    pub valid_samples: u64,
    pub last_attempted_tick_id: u64,
    pub last_valid_time: Option<MonotonicNs>,
    pub bootstrap_seed_bps: Option<Decimal>,
    pub seed_source: Option<SeedSource>,
    pub rolling_median_bps: Option<Decimal>,
    pub rolling_mad_bps: Option<Decimal>,
    pub target_reference_bps: Option<Decimal>,
    pub applied_reference_bps: Option<Decimal>,
    pub readiness: ReferenceReadiness,
    samples: VecDeque<(MonotonicNs, Decimal)>,
}

impl ReferenceState {
    fn new(seed: Option<SeedSelection>, mode: ReferenceMode) -> Self {
        let zero = mode == ReferenceMode::Zero;
        Self {
            valid_samples: 0,
            last_attempted_tick_id: 0,
            last_valid_time: None,
            bootstrap_seed_bps: seed.map(|seed| seed.value),
            seed_source: seed.map(|seed| seed.source),
            rolling_median_bps: None,
            rolling_mad_bps: None,
            target_reference_bps: zero.then_some(Decimal::ZERO),
            applied_reference_bps: zero.then_some(Decimal::ZERO),
            readiness: if zero {
                ReferenceReadiness::ReadyZero
            } else {
                ReferenceReadiness::ObservingNoSeed
            },
            samples: VecDeque::new(),
        }
    }

    fn is_ready(&self) -> bool {
        matches!(
            self.readiness,
            ReferenceReadiness::ReadyZero
                | ReferenceReadiness::ReadySeeded
                | ReferenceReadiness::ReadyBootstrapped
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReferenceSnapshot {
    pub scope: ReferenceScope,
    pub tick: ReferenceSampleTick,
    pub valid_samples: u64,
    pub last_attempted_tick_id: u64,
    pub ready: bool,
    pub readiness: ReferenceReadiness,
    pub seed_source: Option<SeedSource>,
    pub bootstrap_seed_bps: Option<Decimal>,
    pub rolling_median_bps: Option<Decimal>,
    pub rolling_mad_bps: Option<Decimal>,
    pub target_reference_bps: Option<Decimal>,
    pub applied_reference_bps: Option<Decimal>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FrozenReference {
    pub scope: ReferenceScope,
    pub reference_basis_at_entry_bps: Decimal,
    pub valid_samples: u64,
    pub last_valid_time: MonotonicNs,
}

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum ReferenceError {
    #[error("reference sample tick id must be greater than zero")]
    InvalidTickId,
    #[error("reference sample tick timestamp overflow")]
    TimeOverflow,
    #[error("reference config is invalid")]
    InvalidConfig,
    #[error("reference tick does not match the run-start anchor")]
    TickAnchorMismatch,
    #[error("reference tick must be strictly newer for its scope")]
    TickNotIncreasing,
    #[error("BeforeTimeBundle economic time does not match the sample tick")]
    BundleTimeMismatch,
    #[error("reference is not ready for entry")]
    NotReady,
}

pub struct ReferenceBasisEstimator {
    config: ReferenceConfig,
    seeds: ReferenceSeedCatalog,
    states: BTreeMap<ReferenceScope, ReferenceState>,
}

impl ReferenceBasisEstimator {
    pub fn new(config: ReferenceConfig) -> Self {
        Self::with_seed_catalog(config, ReferenceSeedCatalog::default())
    }

    pub fn with_seed_catalog(config: ReferenceConfig, seeds: ReferenceSeedCatalog) -> Self {
        Self {
            config,
            seeds,
            states: BTreeMap::new(),
        }
    }

    pub fn state(&self, scope: &ReferenceScope) -> Option<&ReferenceState> {
        self.states.get(scope)
    }

    pub fn on_sample_tick(
        &mut self,
        scope: ReferenceScope,
        tick: ReferenceSampleTick,
        signed_mid_basis_bps: Option<Decimal>,
    ) -> Result<ReferenceSnapshot, ReferenceError> {
        match signed_mid_basis_bps {
            Some(basis) => self.sample(scope, tick, basis),
            None => self.skip_invalid(scope, tick),
        }
    }

    pub fn sample_from_bundle(
        &mut self,
        scope: ReferenceScope,
        tick: ReferenceSampleTick,
        bundle: &BeforeTimeBundle,
        signed_mid_basis_bps: Decimal,
    ) -> Result<ReferenceSnapshot, ReferenceError> {
        if bundle.economic_time() != tick.economic_time {
            return Err(ReferenceError::BundleTimeMismatch);
        }
        self.sample(scope, tick, signed_mid_basis_bps)
    }

    pub fn sample(
        &mut self,
        scope: ReferenceScope,
        tick: ReferenceSampleTick,
        signed_mid_basis_bps: Decimal,
    ) -> Result<ReferenceSnapshot, ReferenceError> {
        self.validate_tick(tick)?;
        let config = self.config.clone();
        let state = self.state_mut(scope);
        Self::begin_tick(state, tick)?;

        let previous_valid_time = state.last_valid_time;
        state.valid_samples = state.valid_samples.saturating_add(1);
        state
            .samples
            .push_back((tick.economic_time, signed_mid_basis_bps));
        Self::prune_window(state, tick.economic_time, config.rolling_window);
        let mut values: Vec<_> = state.samples.iter().map(|(_, value)| *value).collect();
        let rolling_median = median_in_place(&mut values).expect("a just-added sample must exist");
        let mut deviations: Vec<_> = values
            .iter()
            .map(|value| (*value - rolling_median).abs())
            .collect();
        let rolling_mad = median_in_place(&mut deviations).expect("a just-added sample must exist");
        state.rolling_median_bps = Some(rolling_median);
        state.rolling_mad_bps = Some(rolling_mad);

        if config.mode == ReferenceMode::Zero {
            state.target_reference_bps = Some(Decimal::ZERO);
            state.applied_reference_bps = Some(Decimal::ZERO);
            state.readiness = ReferenceReadiness::ReadyZero;
            state.last_valid_time = Some(tick.economic_time);
            return Ok(Self::snapshot(scope, tick, state));
        }

        if state.bootstrap_seed_bps.is_none() && state.valid_samples == config.bootstrap_samples {
            state.bootstrap_seed_bps = Some(rolling_median);
            state.seed_source = Some(SeedSource::BootstrapMedian);
        }

        Self::update_reference(state, tick, previous_valid_time, &config, rolling_median);
        state.last_valid_time = Some(tick.economic_time);
        Ok(Self::snapshot(scope, tick, state))
    }

    pub fn skip_invalid(
        &mut self,
        scope: ReferenceScope,
        tick: ReferenceSampleTick,
    ) -> Result<ReferenceSnapshot, ReferenceError> {
        self.validate_tick(tick)?;
        let mode = self.config.mode;
        let state = self.state_mut(scope);
        Self::begin_tick(state, tick)?;
        if mode == ReferenceMode::Zero {
            state.target_reference_bps = Some(Decimal::ZERO);
            state.applied_reference_bps = Some(Decimal::ZERO);
            state.readiness = ReferenceReadiness::ReadyZero;
            state.last_valid_time = Some(tick.economic_time);
        }
        Ok(Self::snapshot(scope, tick, state))
    }

    pub fn freeze_for_entry(
        &self,
        scope: ReferenceScope,
    ) -> Result<FrozenReference, ReferenceError> {
        let state = self.states.get(&scope).ok_or(ReferenceError::NotReady)?;
        if !state.is_ready() {
            return Err(ReferenceError::NotReady);
        }
        Ok(FrozenReference {
            scope,
            reference_basis_at_entry_bps: state
                .applied_reference_bps
                .ok_or(ReferenceError::NotReady)?,
            valid_samples: state.valid_samples,
            last_valid_time: state.last_valid_time.ok_or(ReferenceError::NotReady)?,
        })
    }

    fn validate_tick(&self, tick: ReferenceSampleTick) -> Result<(), ReferenceError> {
        self.config.validate()?;
        let expected = ReferenceSampleTick::anchored(self.config.run_start, tick.id)?;
        if expected.economic_time != tick.economic_time {
            return Err(ReferenceError::TickAnchorMismatch);
        }
        Ok(())
    }

    fn state_mut(&mut self, scope: ReferenceScope) -> &mut ReferenceState {
        let seed = self.seeds.resolve(scope, &self.config.model_version);
        let mode = self.config.mode;
        self.states
            .entry(scope)
            .or_insert_with(|| ReferenceState::new(seed, mode))
    }

    fn begin_tick(
        state: &mut ReferenceState,
        tick: ReferenceSampleTick,
    ) -> Result<(), ReferenceError> {
        if tick.id <= state.last_attempted_tick_id {
            return Err(ReferenceError::TickNotIncreasing);
        }
        state.last_attempted_tick_id = tick.id;
        Ok(())
    }

    fn prune_window(state: &mut ReferenceState, now: MonotonicNs, window: MonotonicNs) {
        while state.samples.front().is_some_and(|(time, _)| {
            now.0 >= time.0 && now.saturating_elapsed_since(*time).0 > window.0
        }) {
            state.samples.pop_front();
        }
    }

    fn update_reference(
        state: &mut ReferenceState,
        tick: ReferenceSampleTick,
        previous_valid_time: Option<MonotonicNs>,
        config: &ReferenceConfig,
        rolling_median: Decimal,
    ) {
        let Some(seed) = state.bootstrap_seed_bps else {
            state.readiness = ReferenceReadiness::ObservingNoSeed;
            return;
        };

        let bootstrapped = state.seed_source == Some(SeedSource::BootstrapMedian);
        if bootstrapped && state.valid_samples < config.bootstrap_samples {
            state.readiness = ReferenceReadiness::ObservingNoSeed;
            return;
        }
        state.readiness = if bootstrapped {
            ReferenceReadiness::ReadyBootstrapped
        } else {
            ReferenceReadiness::ReadySeeded
        };

        let target = if state.valid_samples < config.bootstrap_samples {
            seed
        } else {
            let denominator = config
                .full_transition_samples
                .saturating_sub(config.bootstrap_samples);
            let weight = if denominator == 0 {
                Decimal::ONE
            } else {
                let numerator = state
                    .valid_samples
                    .saturating_sub(config.bootstrap_samples)
                    .min(denominator);
                Decimal::from(numerator) / Decimal::from(denominator)
            };
            seed * (Decimal::ONE - weight) + rolling_median * weight
        };
        state.target_reference_bps = Some(target);

        let Some(current) = state.applied_reference_bps else {
            state.applied_reference_bps = Some(target);
            return;
        };
        if state.valid_samples < config.bootstrap_samples {
            state.applied_reference_bps = Some(seed);
            return;
        }
        let elapsed = previous_valid_time
            .map(|previous| tick.economic_time.saturating_elapsed_since(previous))
            .unwrap_or(MonotonicNs::ZERO);
        let max_move = config.max_move_bps_per_minute * Decimal::from(elapsed.0)
            / Decimal::from(60 * REFERENCE_SAMPLE_INTERVAL_NS);
        state.applied_reference_bps = Some(clamp_decimal(
            target,
            current - max_move,
            current + max_move,
        ));
    }

    fn snapshot(
        scope: ReferenceScope,
        tick: ReferenceSampleTick,
        state: &ReferenceState,
    ) -> ReferenceSnapshot {
        ReferenceSnapshot {
            scope,
            tick,
            valid_samples: state.valid_samples,
            last_attempted_tick_id: state.last_attempted_tick_id,
            ready: state.is_ready(),
            readiness: state.readiness,
            seed_source: state.seed_source,
            bootstrap_seed_bps: state.bootstrap_seed_bps,
            rolling_median_bps: state.rolling_median_bps,
            rolling_mad_bps: state.rolling_mad_bps,
            target_reference_bps: state.target_reference_bps,
            applied_reference_bps: state.applied_reference_bps,
        }
    }
}

fn median_in_place(values: &mut [Decimal]) -> Option<Decimal> {
    if values.is_empty() {
        return None;
    }
    let middle = values.len() / 2;
    let (_, upper, _) = values.select_nth_unstable(middle);
    let upper = *upper;
    if values.len().is_multiple_of(2) {
        let lower = values[..middle]
            .iter()
            .copied()
            .max()
            .expect("an even non-empty slice has a lower partition");
        Some((lower + upper) / Decimal::TWO)
    } else {
        Some(upper)
    }
}

fn clamp_decimal(value: Decimal, minimum: Decimal, maximum: Decimal) -> Decimal {
    if value < minimum {
        minimum
    } else if value > maximum {
        maximum
    } else {
        value
    }
}

#[cfg(test)]
mod n15_tests {
    use super::*;

    fn sorted_oracle(values: &[Decimal]) -> Option<Decimal> {
        if values.is_empty() {
            return None;
        }
        let mut values = values.to_vec();
        values.sort();
        let middle = values.len() / 2;
        if values.len().is_multiple_of(2) {
            Some((values[middle - 1] + values[middle]) / Decimal::TWO)
        } else {
            Some(values[middle])
        }
    }

    #[test]
    fn selection_median_matches_sorted_oracle_for_edges_and_generated_samples() {
        let cases = vec![
            vec![],
            vec![Decimal::new(5, 0)],
            vec![Decimal::new(9, 0), Decimal::new(-1, 0)],
            vec![
                Decimal::new(2, 0),
                Decimal::new(2, 0),
                Decimal::new(2, 0),
                Decimal::new(-4, 0),
            ],
        ];
        for mut values in cases {
            let expected = sorted_oracle(&values);
            assert_eq!(median_in_place(&mut values), expected);
        }

        for len in 0..=64 {
            let mut values: Vec<_> = (0..len)
                .map(|index| Decimal::new(((index * 37 + len * 11) % 29) as i64 - 14, 2))
                .collect();
            values.reverse();
            let expected = sorted_oracle(&values);
            assert_eq!(median_in_place(&mut values), expected, "len={len}");
        }
    }
}
