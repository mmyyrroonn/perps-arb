//! Opportunity lifecycle: Observed / Opened / Updated / Closed* (v4/v5).
//!
//! Rules (summary):
//! - net >= open_threshold -> Opened (or Observed when cold_start).
//! - inactive + net below open_threshold -> emit nothing (not Observed every tick).
//! - subsequent net >= close_threshold -> Updated.
//! - net < close_threshold -> ClosedBelowThreshold.
//! - stale / gap / invalid / unhealthy -> ClosedDataInvalid.
//! - report date / session / cost-model boundary -> ClosedBoundary; new segment, same root.
//! - structural config / FX / fee / instrument / adapter schema -> ClosedConfigChanged; root ends.
//! - 25ms timer re-evaluates age/health; does **not** create a new strict StateId count.
//! - stable books do **not** auto-close without real stale / threshold / boundary.

use crate::cohort::{ConfigChangeKind, VersionField};
use core_domain::{
    Direction, OpportunityId, OpportunityParts, PairId, RootOpportunityId, RootOpportunityParts,
    SessionClass, StateId, TargetBucketUsd,
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

/// Lifecycle phase emitted for a key (pair x direction x bucket).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum LifecyclePhase {
    Observed,
    Opened,
    Updated,
    ClosedBelowThreshold,
    ClosedDataInvalid,
    ClosedConfigChanged,
    ClosedBoundary,
}

impl LifecyclePhase {
    /// Stable serialized name shared by derived producers and report consumers.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Observed => "Observed",
            Self::Opened => "Opened",
            Self::Updated => "Updated",
            Self::ClosedBelowThreshold => "ClosedBelowThreshold",
            Self::ClosedDataInvalid => "ClosedDataInvalid",
            Self::ClosedConfigChanged => "ClosedConfigChanged",
            Self::ClosedBoundary => "ClosedBoundary",
        }
    }

    pub fn is_closed(self) -> bool {
        matches!(
            self,
            Self::ClosedBelowThreshold
                | Self::ClosedDataInvalid
                | Self::ClosedConfigChanged
                | Self::ClosedBoundary
        )
    }

    pub fn is_open_active(self) -> bool {
        matches!(self, Self::Opened | Self::Updated)
    }
}

/// Why a boundary close occurred (segment continues under same root when applicable).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum BoundaryReason {
    ReportDate,
    SessionClass,
    CostModel,
    EvaluationPolicy,
}

/// Active segment bookkeeping for one opportunity key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActiveSegment {
    pub root_opportunity_id: RootOpportunityId,
    pub opportunity_id: OpportunityId,
    pub segment_index: u32,
    pub segment_open_ingest_seq: u64,
    pub original_open_state_id: StateId,
    pub report_date_shanghai: String,
    pub session_class: SessionClass,
    pub cost_model_version: String,
    pub structural_config_version: String,
    pub phase: LifecyclePhase,
}

/// Identity of a lifecycle stream (four buckets x two directions each own one).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct OpportunityKey {
    pub pair_id: PairId,
    pub direction: Direction,
    pub target_bucket_usd: TargetBucketUsd,
}

/// Threshold configuration for open/close with 1bp hysteresis by default.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LifecycleThresholds {
    pub open_threshold_bps: Decimal,
    pub close_threshold_bps: Decimal,
}

impl LifecycleThresholds {
    /// `close = open - hysteresis_bps` (default hysteresis 1bp).
    pub fn from_open(open_threshold_bps: Decimal, hysteresis_bps: Decimal) -> Self {
        Self {
            open_threshold_bps,
            close_threshold_bps: open_threshold_bps - hysteresis_bps,
        }
    }
}

/// Emitted lifecycle transition.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LifecycleEvent {
    pub key: OpportunityKey,
    pub phase: LifecyclePhase,
    pub root_opportunity_id: RootOpportunityId,
    pub opportunity_id: OpportunityId,
    pub segment_index: u32,
    pub segment_open_ingest_seq: u64,
    pub net_bps: Option<Decimal>,
    pub boundary_reason: Option<BoundaryReason>,
}

/// Inputs for evaluating one opportunity key against a market observation.
#[derive(Clone, Debug)]
pub struct MarketObservation<'a> {
    pub key: OpportunityKey,
    pub net_bps: Decimal,
    pub state_id: StateId,
    pub ingest_seq: u64,
    pub report_date_shanghai: &'a str,
    pub session_class: SessionClass,
    pub cost_model_version: &'a str,
    pub structural_config_version: &'a str,
    /// When false, this is a timer / health re-eval -- not a new strict state.
    pub is_new_strict_state: bool,
    /// Books/FX still satisfy age, skew, and health gates.
    pub data_valid: bool,
}

/// Strict synchronized state counter: only records when `is_new_strict_state`.
///
/// Timer ticks (25ms) must call [`StrictStateCounter::timer_tick`] which never
/// inserts, so they do not inflate the strict state count.
#[derive(Clone, Debug, Default)]
pub struct StrictStateCounter {
    seen: HashSet<StateId>,
    timer_ticks: u64,
}

/// Bounded rollback data for strict states touched by one root.
pub(crate) struct StrictStateUndo {
    states: Vec<(StateId, bool)>,
    timer_ticks: u64,
}

impl StrictStateCounter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record a strict market state. Returns true if this StateId is new.
    pub fn record_strict(&mut self, state_id: StateId) -> bool {
        self.seen.insert(state_id)
    }

    /// 25ms timer: maintain lifecycle only -- never increments unique state count.
    pub fn timer_tick(&mut self) {
        self.timer_ticks = self.timer_ticks.saturating_add(1);
    }

    pub fn unique_strict_count(&self) -> usize {
        self.seen.len()
    }

    pub fn timer_tick_count(&self) -> u64 {
        self.timer_ticks
    }

    pub(crate) fn snapshot_for_states(
        &self,
        states: impl IntoIterator<Item = StateId>,
    ) -> StrictStateUndo {
        let mut unique = HashSet::new();
        let states = states
            .into_iter()
            .filter(|state| unique.insert(*state))
            .map(|state| (state, self.seen.contains(&state)))
            .collect();
        StrictStateUndo {
            states,
            timer_ticks: self.timer_ticks,
        }
    }

    pub(crate) fn restore_snapshot(&mut self, undo: StrictStateUndo) {
        for (state, existed) in undo.states {
            if existed {
                self.seen.insert(state);
            } else {
                self.seen.remove(&state);
            }
        }
        self.timer_ticks = undo.timer_ticks;
    }
}

/// Per-key opportunity lifecycle engine.
#[derive(Clone, Debug)]
pub struct LifecycleEngine {
    thresholds: LifecycleThresholds,
    /// Cold start: emit Observed instead of Opened (no Candidate For Paper).
    cold_start: bool,
    active: HashMap<OpportunityKey, ActiveSegment>,
}

/// Bounded rollback data for lifecycle keys touched by one root.
pub(crate) struct LifecycleUndo {
    active: Vec<(OpportunityKey, Option<ActiveSegment>)>,
}

impl LifecycleEngine {
    pub fn new(thresholds: LifecycleThresholds, cold_start: bool) -> Self {
        Self {
            thresholds,
            cold_start,
            active: HashMap::new(),
        }
    }

    pub fn active_segment(&self, key: &OpportunityKey) -> Option<&ActiveSegment> {
        self.active.get(key)
    }

    pub(crate) fn snapshot_for_keys(
        &self,
        keys: impl IntoIterator<Item = OpportunityKey>,
    ) -> LifecycleUndo {
        let mut unique = HashSet::new();
        let active = keys
            .into_iter()
            .filter(|key| unique.insert(*key))
            .map(|key| (key, self.active.get(&key).cloned()))
            .collect();
        LifecycleUndo { active }
    }

    pub(crate) fn restore_snapshot(&mut self, undo: LifecycleUndo) {
        for (key, previous) in undo.active {
            if let Some(segment) = previous {
                self.active.insert(key, segment);
            } else {
                self.active.remove(&key);
            }
        }
    }

    /// Process a market observation (book/FX update or timer re-eval).
    pub fn on_observation(&mut self, obs: &MarketObservation<'_>) -> Vec<LifecycleEvent> {
        let mut out = Vec::new();

        let open_ok = obs.net_bps >= self.thresholds.open_threshold_bps;
        let boundary_reason = self.active.get(&obs.key).and_then(|active| {
            if !active.phase.is_open_active() {
                None
            } else if active.report_date_shanghai != obs.report_date_shanghai {
                Some(BoundaryReason::ReportDate)
            } else if active.session_class != obs.session_class {
                Some(BoundaryReason::SessionClass)
            } else if active.cost_model_version != obs.cost_model_version {
                Some(BoundaryReason::CostModel)
            } else {
                None
            }
        });
        if let Some(reason) = boundary_reason {
            return self.on_boundary(
                obs.key,
                reason,
                obs.ingest_seq,
                obs.report_date_shanghai,
                obs.session_class,
                obs.cost_model_version,
                obs.data_valid && open_ok,
                obs.net_bps,
                obs.state_id,
            );
        }

        if !obs.data_valid {
            if let Some(ev) = self.close_active(
                obs.key,
                LifecyclePhase::ClosedDataInvalid,
                obs.net_bps,
                None,
            ) {
                out.push(ev);
            }
            return out;
        }

        let stay_ok = obs.net_bps >= self.thresholds.close_threshold_bps;
        let is_active = self
            .active
            .get(&obs.key)
            .map(|s| s.phase.is_open_active())
            .unwrap_or(false);

        if !is_active {
            // Inactive + below open threshold: emit nothing (not Observed every tick).
            // Inactive + open_ok + cold_start -> Observed; open_ok + !cold_start -> Opened.
            if open_ok {
                if let Some(ev) = self.open_new(obs) {
                    out.push(ev);
                }
            }
            return out;
        }

        // Active open segment.
        if stay_ok {
            // A timer/repeated root maintains the active snapshot but is not a
            // semantic market-state transition. Only a newly admitted strict
            // StateId may advance an active segment to Updated.
            if obs.is_new_strict_state {
                if let Some(seg) = self.active.get_mut(&obs.key) {
                    seg.phase = LifecyclePhase::Updated;
                    out.push(LifecycleEvent {
                        key: obs.key,
                        phase: LifecyclePhase::Updated,
                        root_opportunity_id: seg.root_opportunity_id,
                        opportunity_id: seg.opportunity_id,
                        segment_index: seg.segment_index,
                        segment_open_ingest_seq: seg.segment_open_ingest_seq,
                        net_bps: Some(obs.net_bps),
                        boundary_reason: None,
                    });
                }
            }
        } else if let Some(ev) = self.close_active(
            obs.key,
            LifecyclePhase::ClosedBelowThreshold,
            obs.net_bps,
            None,
        ) {
            out.push(ev);
        }

        out
    }

    /// Report-date / session / cost-model boundary: close segment, optionally reopen same root.
    #[allow(clippy::too_many_arguments)]
    pub fn on_boundary(
        &mut self,
        key: OpportunityKey,
        reason: BoundaryReason,
        boundary_ingest_seq: u64,
        new_report_date_shanghai: &str,
        new_session_class: SessionClass,
        new_cost_model_version: &str,
        still_open_eligible: bool,
        net_bps: Decimal,
        _state_id: StateId,
    ) -> Vec<LifecycleEvent> {
        let mut out = Vec::new();
        let prev = match self.active.remove(&key) {
            Some(s) if s.phase.is_open_active() => s,
            Some(_) | None => return out,
        };

        out.push(LifecycleEvent {
            key,
            phase: LifecyclePhase::ClosedBoundary,
            root_opportunity_id: prev.root_opportunity_id,
            opportunity_id: prev.opportunity_id,
            segment_index: prev.segment_index,
            segment_open_ingest_seq: prev.segment_open_ingest_seq,
            net_bps: Some(net_bps),
            boundary_reason: Some(reason),
        });

        if !still_open_eligible {
            return out;
        }

        let new_index = prev.segment_index.saturating_add(1);
        let new_opp = OpportunityId::compute(&OpportunityParts {
            root_opportunity_id: prev.root_opportunity_id,
            segment_index: new_index,
            segment_open_ingest_seq: boundary_ingest_seq,
            report_date_shanghai: new_report_date_shanghai,
            session_class: new_session_class,
            cost_model_version: new_cost_model_version,
        });

        if self.cold_start {
            out.push(LifecycleEvent {
                key,
                phase: LifecyclePhase::Observed,
                root_opportunity_id: prev.root_opportunity_id,
                opportunity_id: new_opp,
                segment_index: new_index,
                segment_open_ingest_seq: boundary_ingest_seq,
                net_bps: Some(net_bps),
                boundary_reason: None,
            });
            return out;
        }

        self.active.insert(
            key,
            ActiveSegment {
                root_opportunity_id: prev.root_opportunity_id,
                opportunity_id: new_opp,
                segment_index: new_index,
                segment_open_ingest_seq: boundary_ingest_seq,
                original_open_state_id: prev.original_open_state_id,
                report_date_shanghai: new_report_date_shanghai.to_string(),
                session_class: new_session_class,
                cost_model_version: new_cost_model_version.to_string(),
                structural_config_version: prev.structural_config_version,
                phase: LifecyclePhase::Opened,
            },
        );
        out.push(LifecycleEvent {
            key,
            phase: LifecyclePhase::Opened,
            root_opportunity_id: prev.root_opportunity_id,
            opportunity_id: new_opp,
            segment_index: new_index,
            segment_open_ingest_seq: boundary_ingest_seq,
            net_bps: Some(net_bps),
            boundary_reason: None,
        });

        out
    }

    /// Structural config / provider / fee / instrument change: permanently end root.
    pub fn on_structural_config_changed(
        &mut self,
        key: OpportunityKey,
        net_bps: Decimal,
    ) -> Vec<LifecycleEvent> {
        let mut out = Vec::new();
        if let Some(ev) = self.close_active(key, LifecyclePhase::ClosedConfigChanged, net_bps, None)
        {
            out.push(ev);
        }
        out
    }

    /// Route a version field change to boundary or structural close.
    #[allow(clippy::too_many_arguments)]
    pub fn on_version_field_change(
        &mut self,
        key: OpportunityKey,
        field: VersionField,
        boundary_ingest_seq: u64,
        new_report_date_shanghai: &str,
        new_session_class: SessionClass,
        new_cost_model_version: &str,
        still_open_eligible: bool,
        net_bps: Decimal,
        state_id: StateId,
    ) -> Vec<LifecycleEvent> {
        match field.change_kind() {
            ConfigChangeKind::Structural => self.on_structural_config_changed(key, net_bps),
            ConfigChangeKind::EvaluationOnly => {
                let reason = match field {
                    VersionField::ReportDateShanghai => BoundaryReason::ReportDate,
                    VersionField::SessionClass => BoundaryReason::SessionClass,
                    VersionField::CostModel => BoundaryReason::CostModel,
                    VersionField::EvaluationPolicy => BoundaryReason::EvaluationPolicy,
                    _ => BoundaryReason::CostModel,
                };
                self.on_boundary(
                    key,
                    reason,
                    boundary_ingest_seq,
                    new_report_date_shanghai,
                    new_session_class,
                    new_cost_model_version,
                    still_open_eligible,
                    net_bps,
                    state_id,
                )
            }
        }
    }

    fn observed_event(&self, obs: &MarketObservation<'_>) -> LifecycleEvent {
        let root = RootOpportunityId::compute(&RootOpportunityParts {
            pair_id: obs.key.pair_id,
            direction: obs.key.direction,
            target_bucket_usd: obs.key.target_bucket_usd,
            original_open_state_id: obs.state_id,
            structural_config_version: obs.structural_config_version,
        });
        let opp = OpportunityId::compute(&OpportunityParts {
            root_opportunity_id: root,
            segment_index: 0,
            segment_open_ingest_seq: obs.ingest_seq,
            report_date_shanghai: obs.report_date_shanghai,
            session_class: obs.session_class,
            cost_model_version: obs.cost_model_version,
        });
        LifecycleEvent {
            key: obs.key,
            phase: LifecyclePhase::Observed,
            root_opportunity_id: root,
            opportunity_id: opp,
            segment_index: 0,
            segment_open_ingest_seq: obs.ingest_seq,
            net_bps: Some(obs.net_bps),
            boundary_reason: None,
        }
    }

    fn open_new(&mut self, obs: &MarketObservation<'_>) -> Option<LifecycleEvent> {
        self.active.remove(&obs.key);

        if self.cold_start {
            return Some(self.observed_event(obs));
        }

        let root = RootOpportunityId::compute(&RootOpportunityParts {
            pair_id: obs.key.pair_id,
            direction: obs.key.direction,
            target_bucket_usd: obs.key.target_bucket_usd,
            original_open_state_id: obs.state_id,
            structural_config_version: obs.structural_config_version,
        });
        let opp = OpportunityId::compute(&OpportunityParts {
            root_opportunity_id: root,
            segment_index: 0,
            segment_open_ingest_seq: obs.ingest_seq,
            report_date_shanghai: obs.report_date_shanghai,
            session_class: obs.session_class,
            cost_model_version: obs.cost_model_version,
        });
        self.active.insert(
            obs.key,
            ActiveSegment {
                root_opportunity_id: root,
                opportunity_id: opp,
                segment_index: 0,
                segment_open_ingest_seq: obs.ingest_seq,
                original_open_state_id: obs.state_id,
                report_date_shanghai: obs.report_date_shanghai.to_string(),
                session_class: obs.session_class,
                cost_model_version: obs.cost_model_version.to_string(),
                structural_config_version: obs.structural_config_version.to_string(),
                phase: LifecyclePhase::Opened,
            },
        );
        Some(LifecycleEvent {
            key: obs.key,
            phase: LifecyclePhase::Opened,
            root_opportunity_id: root,
            opportunity_id: opp,
            segment_index: 0,
            segment_open_ingest_seq: obs.ingest_seq,
            net_bps: Some(obs.net_bps),
            boundary_reason: None,
        })
    }

    fn close_active(
        &mut self,
        key: OpportunityKey,
        phase: LifecyclePhase,
        net_bps: Decimal,
        boundary_reason: Option<BoundaryReason>,
    ) -> Option<LifecycleEvent> {
        let seg = self.active.remove(&key)?;
        if !seg.phase.is_open_active() {
            return None;
        }
        Some(LifecycleEvent {
            key,
            phase,
            root_opportunity_id: seg.root_opportunity_id,
            opportunity_id: seg.opportunity_id,
            segment_index: seg.segment_index,
            segment_open_ingest_seq: seg.segment_open_ingest_seq,
            net_bps: Some(net_bps),
            boundary_reason,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn key() -> OpportunityKey {
        OpportunityKey {
            pair_id: PairId::from_bytes([9; 32]),
            direction: Direction::SellABuyB,
            target_bucket_usd: TargetBucketUsd::U1k,
        }
    }

    fn sid(n: u8) -> StateId {
        StateId::from_bytes([n; 32])
    }

    #[test]
    fn timer_does_not_inflate_strict_count() {
        let mut c = StrictStateCounter::new();
        assert!(c.record_strict(sid(1)));
        c.timer_tick();
        c.timer_tick();
        c.timer_tick();
        assert!(!c.record_strict(sid(1)));
        assert_eq!(c.unique_strict_count(), 1);
        assert_eq!(c.timer_tick_count(), 3);
    }

    #[test]
    fn stable_book_no_auto_close_when_data_valid() {
        let mut eng =
            LifecycleEngine::new(LifecycleThresholds::from_open(dec!(10), dec!(1)), false);
        let k = key();
        let obs = MarketObservation {
            key: k,
            net_bps: dec!(15),
            state_id: sid(1),
            ingest_seq: 1,
            report_date_shanghai: "2026-07-13",
            session_class: SessionClass::Regular,
            cost_model_version: "cm1",
            structural_config_version: "sc1",
            is_new_strict_state: true,
            data_valid: true,
        };
        let open = eng.on_observation(&obs);
        assert_eq!(open[0].phase, LifecyclePhase::Opened);

        // Timer re-eval maintains the active snapshot but must not fabricate
        // an Updated transition without a new strict StateId.
        let mut tick = obs;
        tick.is_new_strict_state = false;
        tick.ingest_seq = 2;
        let ev = eng.on_observation(&tick);
        assert!(ev.is_empty());
        assert_eq!(
            eng.active_segment(&k).map(|segment| segment.phase),
            Some(LifecyclePhase::Opened)
        );
    }

    #[test]
    fn inactive_below_open_emits_nothing() {
        // Warm engine (!cold_start), net below open: many ticks -> empty events.
        let mut eng =
            LifecycleEngine::new(LifecycleThresholds::from_open(dec!(10), dec!(1)), false);
        let mut counter = StrictStateCounter::new();
        let k = key();
        let sid = sid(42);

        // One strict state with net below open threshold.
        assert!(counter.record_strict(sid));
        let obs = MarketObservation {
            key: k,
            net_bps: dec!(5), // open_threshold = 10
            state_id: sid,
            ingest_seq: 1,
            report_date_shanghai: "2026-07-13",
            session_class: SessionClass::Regular,
            cost_model_version: "cm1",
            structural_config_version: "sc1",
            is_new_strict_state: true,
            data_valid: true,
        };
        let ev = eng.on_observation(&obs);
        assert!(
            ev.is_empty(),
            "inactive below open must emit nothing, got {ev:?}"
        );
        assert!(eng.active_segment(&k).is_none());

        // Many timer ticks with same below-open net -> still empty; strict count unchanged.
        let mut tick = obs;
        tick.is_new_strict_state = false;
        for seq in 2..52 {
            tick.ingest_seq = seq;
            counter.timer_tick();
            let ev = eng.on_observation(&tick);
            assert!(
                ev.is_empty(),
                "timer tick seq={seq} must emit nothing when inactive below open, got {ev:?}"
            );
        }
        assert_eq!(counter.unique_strict_count(), 1);
        assert_eq!(counter.timer_tick_count(), 50);
        assert!(eng.active_segment(&k).is_none());
    }
}

#[cfg(test)]
mod undo_tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn key(byte: u8) -> OpportunityKey {
        OpportunityKey {
            pair_id: PairId::from_bytes([byte; 32]),
            direction: Direction::SellABuyB,
            target_bucket_usd: TargetBucketUsd::U1k,
        }
    }

    fn state(byte: u8) -> StateId {
        StateId::from_bytes([byte; 32])
    }

    fn observation(
        key: OpportunityKey,
        state_id: StateId,
        ingest_seq: u64,
    ) -> MarketObservation<'static> {
        MarketObservation {
            key,
            net_bps: dec!(15),
            state_id,
            ingest_seq,
            report_date_shanghai: "2026-07-20",
            session_class: SessionClass::Regular,
            cost_model_version: "cm1",
            structural_config_version: "sc1",
            is_new_strict_state: true,
            data_valid: true,
        }
    }

    #[test]
    fn bounded_undo_restores_only_touched_lifecycle_keys() {
        let mut engine =
            LifecycleEngine::new(LifecycleThresholds::from_open(dec!(10), dec!(1)), false);
        let old_key = key(1);
        let new_key = key(2);
        engine.on_observation(&observation(old_key, state(1), 1));
        let old_segment = engine.active_segment(&old_key).cloned().unwrap();

        let undo = engine.snapshot_for_keys([old_key, new_key]);
        engine.on_observation(&observation(old_key, state(2), 2));
        engine.on_observation(&observation(new_key, state(3), 2));
        assert_eq!(
            engine.active_segment(&old_key).unwrap().phase,
            LifecyclePhase::Updated
        );
        assert!(engine.active_segment(&new_key).is_some());

        engine.restore_snapshot(undo);
        assert_eq!(engine.active_segment(&old_key), Some(&old_segment));
        assert!(engine.active_segment(&new_key).is_none());
    }

    #[test]
    fn bounded_undo_preserves_old_strict_states_removes_new_and_restores_timer() {
        let mut counter = StrictStateCounter::new();
        assert!(counter.record_strict(state(1)));
        counter.timer_tick();
        counter.timer_tick();

        let undo = counter.snapshot_for_states([state(1), state(2)]);
        assert!(!counter.record_strict(state(1)));
        assert!(counter.record_strict(state(2)));
        counter.timer_tick();
        assert_eq!(counter.unique_strict_count(), 2);
        assert_eq!(counter.timer_tick_count(), 3);

        counter.restore_snapshot(undo);
        assert_eq!(counter.unique_strict_count(), 1);
        assert_eq!(counter.timer_tick_count(), 2);
        assert!(!counter.record_strict(state(1)), "old state must remain");
        assert!(counter.record_strict(state(2)), "new state must be removed");
    }
    #[test]
    fn bounded_undo_size_depends_only_on_unique_touched_items() {
        fn numbered_state(number: u64) -> StateId {
            let mut bytes = [0_u8; 32];
            bytes[0..8].copy_from_slice(&number.to_le_bytes());
            StateId::from_bytes(bytes)
        }

        fn numbered_key(number: u64) -> OpportunityKey {
            let mut bytes = [0_u8; 32];
            bytes[0..8].copy_from_slice(&number.to_le_bytes());
            OpportunityKey {
                pair_id: PairId::from_bytes(bytes),
                direction: Direction::SellABuyB,
                target_bucket_usd: TargetBucketUsd::U1k,
            }
        }

        let mut counter = StrictStateCounter::new();
        for number in 0..10_000 {
            assert!(counter.record_strict(numbered_state(number)));
        }
        let touched_states: Vec<_> = (20_000..20_128)
            .flat_map(|number| [numbered_state(number), numbered_state(number)])
            .collect();
        let strict_undo = counter.snapshot_for_states(touched_states);
        assert_eq!(
            strict_undo.states.len(),
            128,
            "undo size must equal unique root-touched states, not 10k history"
        );
        assert_eq!(counter.unique_strict_count(), 10_000);

        let engine = LifecycleEngine::new(LifecycleThresholds::from_open(dec!(10), dec!(1)), false);
        let touched_keys: Vec<_> = (30_000..30_128)
            .flat_map(|number| [numbered_key(number), numbered_key(number)])
            .collect();
        let lifecycle_undo = engine.snapshot_for_keys(touched_keys);
        assert_eq!(
            lifecycle_undo.active.len(),
            128,
            "duplicate root keys must be represented once in undo"
        );
    }
}
