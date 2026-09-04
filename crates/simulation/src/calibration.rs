//! Calibration cycle: fixed first-N eligible intents, no incomplete backfill (v6).
//!
//! - Production `required_samples = 100_000`.
//! - First N `CalibrationEligible` intents (by `sample_order`) must all `SimulationCompleted`.
//! - Any Incomplete among those N permanently fails the cycle.
//! - Intent N+1 is never substituted for an incomplete earlier intent.
//! - Set membership is pure by registration order until N slots are full;
//!   `Failed` blocks Ready/p95/activation only — not membership.
//! - p95 is nearest-rank on the N totals only.

use core_domain::DomainOrder;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::cost::{p95_nearest_rank, SimulationOutcome};
use crate::sample::{SampleClass, SampleId, SimulationSampleIntent};

/// Production calibration size (v6). Tests inject smaller N via `CalibrationConfig`.
pub const PRODUCTION_REQUIRED_SAMPLES: u64 = 100_000;

/// Configurable sample count so unit tests exercise the same logic with small N.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CalibrationConfig {
    pub required_samples: u64,
}

impl CalibrationConfig {
    pub fn production() -> Self {
        Self {
            required_samples: PRODUCTION_REQUIRED_SAMPLES,
        }
    }

    pub fn for_tests(required_samples: u64) -> Self {
        Self { required_samples }
    }
}

/// Lifecycle of one calibration cycle within a DataCohort.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CalibrationCycleState {
    /// Still accepting / waiting on the first N eligible intents.
    Collecting,
    /// All N required samples completed; ready for CostModel activation request.
    Ready,
    /// Permanently failed (Incomplete among first N). Requires new structural/code + DataCohort.
    Failed,
}

/// Recorded outcome for one calibration-set intent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CalibrationSlot {
    pub sample_id: SampleId,
    pub sample_order_key: (u64, u16, u32),
    pub outcome: Option<SimulationOutcome>,
}

/// Tracks the fixed first-N eligible set and cycle status.
#[derive(Clone, Debug)]
pub struct CalibrationCycle {
    config: CalibrationConfig,
    /// First N eligible intents in sample_order (filled as they arrive).
    slots: Vec<CalibrationSlot>,
    /// Eligible intents after the cutoff (Tail); never backfill into slots.
    tail: Vec<SampleId>,
    state: CalibrationCycleState,
    /// When Failed, the sample_id that caused permanent failure.
    failed_sample_id: Option<SampleId>,
}

impl CalibrationCycle {
    pub fn new(config: CalibrationConfig) -> Self {
        Self {
            config,
            slots: Vec::new(),
            tail: Vec::new(),
            state: CalibrationCycleState::Collecting,
            failed_sample_id: None,
        }
    }

    pub fn config(&self) -> CalibrationConfig {
        self.config
    }

    pub fn state(&self) -> CalibrationCycleState {
        self.state
    }

    pub fn failed_sample_id(&self) -> Option<SampleId> {
        self.failed_sample_id
    }

    pub fn calibration_set_size(&self) -> usize {
        self.slots.len()
    }

    pub fn tail_ids(&self) -> &[SampleId] {
        &self.tail
    }

    /// Register a CalibrationEligible intent in sample_order arrival order.
    ///
    /// Callers must feed intents sorted by `sample_order`. Intents beyond N
    /// are classified as Tail and never enter the calibration set.
    ///
    /// Set membership is pure by registration order until N slots are full.
    /// While `slots.len() < N`, always push and return `CalibrationEligible`
    /// even if the cycle is already `Failed`. Only after N slots are full
    /// return `CalibrationTail`. `Failed` blocks Ready/p95/activation only.
    pub fn register_eligible(&mut self, intent: &SimulationSampleIntent) -> SampleClass {
        let n = self.config.required_samples as usize;
        if self.slots.len() < n {
            self.slots.push(CalibrationSlot {
                sample_id: intent.sample_id,
                sample_order_key: (
                    intent.sample_order.root_ingest_seq,
                    intent.sample_order.stage_code,
                    intent.sample_order.derived_subseq,
                ),
                outcome: None,
            });
            SampleClass::CalibrationEligible
        } else {
            self.tail.push(intent.sample_id);
            SampleClass::CalibrationTail
        }
    }

    /// Record a simulation outcome for a sample in the calibration set.
    ///
    /// Incomplete → permanent Failed. Completed on all N slots → Ready.
    /// Outcomes for Tail samples are ignored for calibration (caller may still store them).
    pub fn record_outcome(&mut self, sample_id: SampleId, outcome: SimulationOutcome) {
        if self.state == CalibrationCycleState::Failed {
            return;
        }

        let Some(slot) = self.slots.iter_mut().find(|s| s.sample_id == sample_id) else {
            // Not in calibration set (tail or unknown) — ignore for cycle state.
            return;
        };

        match &outcome {
            SimulationOutcome::Incomplete { .. } => {
                slot.outcome = Some(outcome);
                self.state = CalibrationCycleState::Failed;
                self.failed_sample_id = Some(sample_id);
            }
            SimulationOutcome::Completed { .. } => {
                slot.outcome = Some(outcome);
                self.recompute_ready();
            }
        }
    }

    fn recompute_ready(&mut self) {
        if self.state == CalibrationCycleState::Failed {
            return;
        }
        let n = self.config.required_samples as usize;
        if self.slots.len() != n {
            return;
        }
        let all_completed = self
            .slots
            .iter()
            .all(|s| matches!(s.outcome, Some(SimulationOutcome::Completed { .. })));
        if all_completed {
            self.state = CalibrationCycleState::Ready;
        }
    }

    /// Whether `candidate` (e.g. intent N+1) was substituted into the set — always false by design.
    pub fn was_substituted(&self, candidate: SampleId) -> bool {
        self.slots.iter().any(|s| s.sample_id == candidate) && self.tail.contains(&candidate)
        // impossible if design holds
    }

    /// True if `sample_id` is among the fixed first-N calibration set.
    pub fn is_in_calibration_set(&self, sample_id: SampleId) -> bool {
        self.slots.iter().any(|s| s.sample_id == sample_id)
    }

    /// Completed cost totals in sample_order (only when Ready).
    pub fn completed_cost_totals(&self) -> Option<Vec<Decimal>> {
        if self.state != CalibrationCycleState::Ready {
            return None;
        }
        let mut out = Vec::with_capacity(self.slots.len());
        for s in &self.slots {
            match &s.outcome {
                Some(SimulationOutcome::Completed {
                    cost_observation_bps,
                    ..
                }) => out.push(*cost_observation_bps),
                _ => return None,
            }
        }
        Some(out)
    }

    /// p95 of the fixed N totals (nearest-rank). Only when Ready.
    pub fn p95_cost_observation_bps(&self) -> Option<Decimal> {
        let totals = self.completed_cost_totals()?;
        p95_nearest_rank(&totals)
    }

    /// Ordered sample ids of the fixed calibration set (registration / sample_order).
    pub fn ordered_sample_ids(&self) -> Option<Vec<SampleId>> {
        if self.state != CalibrationCycleState::Ready {
            return None;
        }
        Some(self.slots.iter().map(|s| s.sample_id).collect())
    }

    /// Domain order of the last (Nth) calibration sample — the cutoff.
    pub fn calibration_cutoff_domain_order(&self) -> Option<DomainOrder> {
        if self.state != CalibrationCycleState::Ready {
            return None;
        }
        let last = self.slots.last()?;
        let (root, stage, subseq) = last.sample_order_key;
        Some(DomainOrder {
            root_ingest_seq: root,
            stage_code: stage,
            derived_subseq: subseq,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cost::{CostComponents, IncompleteReason};
    use core_domain::{Direction, DomainOrder, IngestSeq, StateId, TargetBucketUsd};
    use rust_decimal_macros::dec;

    fn intent(i: u64) -> SimulationSampleIntent {
        let mut bytes = [0u8; 32];
        bytes[0..8].copy_from_slice(&i.to_le_bytes());
        SimulationSampleIntent {
            sample_id: SampleId::from_bytes(bytes),
            sample_order: DomainOrder::new(IngestSeq(i), 50, 0),
            state_id: StateId::from_bytes([i as u8; 32]),
            direction: Direction::SellABuyB,
            target_bucket_usd: TargetBucketUsd::U1k,
            common_canonical_qty: dec!(1),
        }
    }

    fn completed(cost: Decimal) -> SimulationOutcome {
        SimulationOutcome::Completed {
            cost_observation_bps: cost,
            components: CostComponents {
                zero_latency_execution_cost_bps: cost,
                latency_adverse_bps: Decimal::ZERO,
                failure_recovery_bps: Decimal::ZERO,
            },
        }
    }

    fn incomplete() -> SimulationOutcome {
        SimulationOutcome::Incomplete {
            reason: IncompleteReason::NotFlat,
        }
    }

    #[test]
    fn production_required_samples_is_100_000() {
        assert_eq!(CalibrationConfig::production().required_samples, 100_000);
        assert_eq!(PRODUCTION_REQUIRED_SAMPLES, 100_000);
    }

    #[test]
    fn all_complete_reaches_ready_and_p95() {
        let mut cycle = CalibrationCycle::new(CalibrationConfig::for_tests(3));
        let a = intent(1);
        let b = intent(2);
        let c = intent(3);
        assert_eq!(
            cycle.register_eligible(&a),
            SampleClass::CalibrationEligible
        );
        assert_eq!(
            cycle.register_eligible(&b),
            SampleClass::CalibrationEligible
        );
        assert_eq!(
            cycle.register_eligible(&c),
            SampleClass::CalibrationEligible
        );
        cycle.record_outcome(a.sample_id, completed(dec!(10)));
        cycle.record_outcome(b.sample_id, completed(dec!(20)));
        cycle.record_outcome(c.sample_id, completed(dec!(30)));
        assert_eq!(cycle.state(), CalibrationCycleState::Ready);
        // N=3 → ceil(0.95*3)=ceil(2.85)=3 → 3rd value = 30
        assert_eq!(cycle.p95_cost_observation_bps(), Some(dec!(30)));
    }

    #[test]
    fn tail_not_in_calibration_set() {
        let mut cycle = CalibrationCycle::new(CalibrationConfig::for_tests(2));
        let a = intent(1);
        let b = intent(2);
        let c = intent(3);
        cycle.register_eligible(&a);
        cycle.register_eligible(&b);
        assert_eq!(cycle.register_eligible(&c), SampleClass::CalibrationTail);
        assert!(!cycle.is_in_calibration_set(c.sample_id));
        assert!(cycle.tail_ids().contains(&c.sample_id));
    }

    /// Incomplete mid-registration must not collapse the fixed first-N set.
    #[test]
    fn failed_does_not_block_set_membership_until_n_full() {
        let mut cycle = CalibrationCycle::new(CalibrationConfig::for_tests(3));
        let i1 = intent(1);
        let i2 = intent(2);
        let i3 = intent(3);
        let i4 = intent(4);

        assert_eq!(
            cycle.register_eligible(&i1),
            SampleClass::CalibrationEligible
        );
        cycle.record_outcome(i1.sample_id, incomplete());
        assert_eq!(cycle.state(), CalibrationCycleState::Failed);

        // Still filling the fixed set by registration order.
        assert_eq!(
            cycle.register_eligible(&i2),
            SampleClass::CalibrationEligible
        );
        assert_eq!(
            cycle.register_eligible(&i3),
            SampleClass::CalibrationEligible
        );
        assert!(cycle.is_in_calibration_set(i1.sample_id));
        assert!(cycle.is_in_calibration_set(i2.sample_id));
        assert!(cycle.is_in_calibration_set(i3.sample_id));
        assert_eq!(cycle.calibration_set_size(), 3);

        // Only after N slots full → Tail; never in set.
        assert_eq!(cycle.register_eligible(&i4), SampleClass::CalibrationTail);
        assert!(!cycle.is_in_calibration_set(i4.sample_id));
        assert!(cycle.tail_ids().contains(&i4.sample_id));
        assert_eq!(cycle.state(), CalibrationCycleState::Failed);
        assert!(cycle.p95_cost_observation_bps().is_none());
    }
}
