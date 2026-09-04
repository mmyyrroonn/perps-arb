//! Independent evaluation window + M1 gate compute (v5 §4, v6 policy split).
//!
//! Metrics only count samples where:
//!   `root_ingest_seq > activation_ingest_seq` **and** sample UTC ∈ evaluation window.
//!
//! ```text
//! evaluation_window = [
//!   cost_model_activation_utc,
//!   min(data_cohort_close, cost_model_replacement, policy_change, MonitorWindow.end)
//! )
//! ```
//!
//! Structural config → new DataCohort/root; evaluation-only policy → new evaluation
//! cohort/segment with metrics reset (no inheritance). `Candidate For Paper` is emitted
//! only when all M1 gates pass.

use crate::cohort::{
    compute_data_cohort, compute_evaluation_cohort, ConfigChangeKind, VersionField,
};
use chrono::{DateTime, Utc};
use core_domain::{DataCohortId, DataCohortParts, EvaluationCohortId, EvaluationCohortParts};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------
// Evaluation window
// ---------------------------------------------------------------------------

/// Half-open evaluation window `[start_utc, end_utc)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EvaluationWindow {
    pub start_utc: DateTime<Utc>,
    pub end_utc: DateTime<Utc>,
}

/// Boundary inputs for [`EvaluationWindow::compute`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EvaluationWindowBounds {
    pub activation_utc: DateTime<Utc>,
    pub data_cohort_close_utc: Option<DateTime<Utc>>,
    pub cost_model_replacement_utc: Option<DateTime<Utc>>,
    pub evaluation_policy_change_utc: Option<DateTime<Utc>>,
    pub monitor_window_end_utc: DateTime<Utc>,
}

impl EvaluationWindow {
    /// Build window ending at the earliest closing boundary after activation.
    pub fn compute(bounds: EvaluationWindowBounds) -> Self {
        let mut end = bounds.monitor_window_end_utc;
        for cand in [
            bounds.data_cohort_close_utc,
            bounds.cost_model_replacement_utc,
            bounds.evaluation_policy_change_utc,
        ]
        .into_iter()
        .flatten()
        {
            if cand < end {
                end = cand;
            }
        }
        Self {
            start_utc: bounds.activation_utc,
            end_utc: end,
        }
    }

    /// Half-open containment: `start <= t < end`.
    pub fn contains_utc(&self, t: DateTime<Utc>) -> bool {
        t >= self.start_utc && t < self.end_utc
    }

    pub fn is_empty(&self) -> bool {
        self.end_utc <= self.start_utc
    }

    pub fn duration_ms(&self) -> u64 {
        if self.is_empty() {
            return 0;
        }
        self.end_utc
            .signed_duration_since(self.start_utc)
            .num_milliseconds()
            .max(0) as u64
    }
}

/// Sample/metric membership for the independent evaluation window.
///
/// Both order and time must hold: seq after activation **and** UTC inside window.
pub fn sample_in_evaluation(
    root_ingest_seq: u64,
    activation_ingest_seq: u64,
    sample_utc: DateTime<Utc>,
    window: &EvaluationWindow,
) -> bool {
    root_ingest_seq > activation_ingest_seq && window.contains_utc(sample_utc)
}

// ---------------------------------------------------------------------------
// Evaluation metrics (activation-isolated)
// ---------------------------------------------------------------------------

/// Accumulator that only accepts post-activation, in-window samples.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EvaluationMetrics {
    pub strict_state_count: u64,
    pub simulation_completed_count: u64,
    pub rejected_pre_activation: u64,
    pub rejected_outside_window: u64,
}

impl EvaluationMetrics {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record a strict state if and only if it is evaluation-eligible.
    pub fn record_strict_state(
        &mut self,
        root_ingest_seq: u64,
        activation_ingest_seq: u64,
        sample_utc: DateTime<Utc>,
        window: &EvaluationWindow,
    ) -> bool {
        if root_ingest_seq <= activation_ingest_seq {
            self.rejected_pre_activation = self.rejected_pre_activation.saturating_add(1);
            return false;
        }
        if !window.contains_utc(sample_utc) {
            self.rejected_outside_window = self.rejected_outside_window.saturating_add(1);
            return false;
        }
        self.strict_state_count = self.strict_state_count.saturating_add(1);
        true
    }

    pub fn record_simulation_completed(
        &mut self,
        root_ingest_seq: u64,
        activation_ingest_seq: u64,
        sample_utc: DateTime<Utc>,
        window: &EvaluationWindow,
    ) -> bool {
        if !sample_in_evaluation(root_ingest_seq, activation_ingest_seq, sample_utc, window) {
            if root_ingest_seq <= activation_ingest_seq {
                self.rejected_pre_activation = self.rejected_pre_activation.saturating_add(1);
            } else {
                self.rejected_outside_window = self.rejected_outside_window.saturating_add(1);
            }
            return false;
        }
        self.simulation_completed_count = self.simulation_completed_count.saturating_add(1);
        true
    }

    /// Fresh metrics for a new evaluation cohort (policy change / model replacement).
    pub fn reset_for_new_cohort() -> Self {
        Self::new()
    }
}

// ---------------------------------------------------------------------------
// Policy split → cohort identity
// ---------------------------------------------------------------------------

/// Result of applying a version-field change to cohort identity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CohortTransition {
    /// Structural: new DataCohort (and therefore new EvaluationCohort); root chain ends.
    NewDataCohort {
        data_cohort_id: DataCohortId,
        evaluation_cohort_id: EvaluationCohortId,
    },
    /// Evaluation-only: DataCohort unchanged; new EvaluationCohort; metrics must reset.
    NewEvaluationCohort {
        data_cohort_id: DataCohortId,
        evaluation_cohort_id: EvaluationCohortId,
    },
}

/// Compute the cohort transition for a version field change.
///
/// Callers supply **new** version strings already applied to `data_parts` /
/// evaluation policy fields as appropriate.
pub fn cohort_transition_on_change(
    field: VersionField,
    data_parts: &DataCohortParts<'_>,
    cost_model_version: &str,
    evaluation_policy_version: &str,
) -> CohortTransition {
    let data_id = compute_data_cohort(data_parts);
    let eval_id = compute_evaluation_cohort(&EvaluationCohortParts {
        data_cohort_id: data_id,
        cost_model_version,
        evaluation_policy_version,
    });
    match field.change_kind() {
        ConfigChangeKind::Structural => CohortTransition::NewDataCohort {
            data_cohort_id: data_id,
            evaluation_cohort_id: eval_id,
        },
        ConfigChangeKind::EvaluationOnly => CohortTransition::NewEvaluationCohort {
            data_cohort_id: data_id,
            evaluation_cohort_id: eval_id,
        },
    }
}

// ---------------------------------------------------------------------------
// M1 gates + report conclusion
// ---------------------------------------------------------------------------

/// Production M1 thresholds (v5).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct M1GateThresholds {
    pub required_state_count: u64,
    /// Required valid-time ratio as `numer/denom` (default 999/1000 = 99.9%).
    pub required_valid_time_numer: u64,
    pub required_valid_time_denom: u64,
    pub required_rebuild_success_numer: u64,
    pub required_rebuild_success_denom: u64,
    pub required_rebuild_p99_ms: u64,
    pub min_closed_segments_per_survivorship_bucket: u64,
    pub candidate_min_margin_bps: Decimal,
}

impl M1GateThresholds {
    pub fn production() -> Self {
        Self {
            required_state_count: 100_000,
            required_valid_time_numer: 999,
            required_valid_time_denom: 1000,
            required_rebuild_success_numer: 1,
            required_rebuild_success_denom: 1,
            required_rebuild_p99_ms: 5_000,
            min_closed_segments_per_survivorship_bucket: 30,
            candidate_min_margin_bps: Decimal::new(5, 0),
        }
    }
}

/// Observed evaluation-cohort statistics used for M1 gate checks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct M1GateInputs {
    pub strict_state_count: u64,
    pub valid_time_numerator_ms: u64,
    pub valid_time_denominator_ms: u64,
    pub rebuild_success_count: u64,
    pub rebuild_attempt_count: u64,
    pub rebuild_p99_ms: u64,
    /// Closed segments with duration >= 50 / 100 / 250 / 500 ms (cumulative).
    pub closed_segments_ge_50ms: u64,
    pub closed_segments_ge_100ms: u64,
    pub closed_segments_ge_250ms: u64,
    pub closed_segments_ge_500ms: u64,
    /// Best observed net margin after full cost model (bps).
    pub best_net_margin_bps: Decimal,
    pub monitor_healthy: bool,
    /// True when at least one lifecycle segment opened (or would open) in evaluation.
    pub has_open_eligible_lifecycle: bool,
}

/// Per-gate pass/fail detail.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct M1GateResult {
    pub states_ok: bool,
    pub coverage_ok: bool,
    pub rebuild_ok: bool,
    pub survivorship_ok: bool,
    pub margin_ok: bool,
    pub monitor_healthy: bool,
    pub all_pass: bool,
}

impl M1GateResult {
    pub fn evaluate(inputs: &M1GateInputs, thresholds: &M1GateThresholds) -> Self {
        let states_ok = inputs.strict_state_count >= thresholds.required_state_count;

        let coverage_ok = if inputs.valid_time_denominator_ms == 0 {
            false
        } else {
            let left = (inputs.valid_time_numerator_ms as u128)
                .saturating_mul(thresholds.required_valid_time_denom as u128);
            let right = (inputs.valid_time_denominator_ms as u128)
                .saturating_mul(thresholds.required_valid_time_numer as u128);
            left >= right
        };

        let rebuild_ratio_ok = if inputs.rebuild_attempt_count == 0 {
            // No rebuilds observed: treat as vacuously meeting success ratio,
            // still subject to p99 (0) and overall monitor health.
            true
        } else {
            let left = (inputs.rebuild_success_count as u128)
                .saturating_mul(thresholds.required_rebuild_success_denom as u128);
            let right = (inputs.rebuild_attempt_count as u128)
                .saturating_mul(thresholds.required_rebuild_success_numer as u128);
            left >= right
        };
        let rebuild_ok =
            rebuild_ratio_ok && inputs.rebuild_p99_ms <= thresholds.required_rebuild_p99_ms;

        let need = thresholds.min_closed_segments_per_survivorship_bucket;
        let survivorship_ok = inputs.closed_segments_ge_50ms >= need
            && inputs.closed_segments_ge_100ms >= need
            && inputs.closed_segments_ge_250ms >= need
            && inputs.closed_segments_ge_500ms >= need;

        let margin_ok = inputs.best_net_margin_bps >= thresholds.candidate_min_margin_bps;
        let monitor_healthy = inputs.monitor_healthy;

        let all_pass = states_ok
            && coverage_ok
            && rebuild_ok
            && survivorship_ok
            && margin_ok
            && monitor_healthy;

        Self {
            states_ok,
            coverage_ok,
            rebuild_ok,
            survivorship_ok,
            margin_ok,
            monitor_healthy,
            all_pass,
        }
    }
}

/// M0/M1 report conclusions. `CandidateForPaper` requires all M1 gates true.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ReportConclusion {
    NoOpportunity,
    DataInsufficient,
    MonitorUnhealthy,
    CandidateForPaper,
}

/// Derive report conclusion from M1 gates and lifecycle presence.
///
/// Rules:
/// - Monitor unhealthy → `MonitorUnhealthy` (never Candidate).
/// - M1 not all_pass → never `CandidateForPaper`.
/// - M1 all_pass + open-eligible lifecycle + margin → `CandidateForPaper`.
/// - Healthy but insufficient samples/coverage/survivorship → `DataInsufficient`.
/// - Healthy, M1 sample gates pass-ish but no opportunity → `NoOpportunity`.
///
/// On fixtures / M0 cold paths, gates fail → never Candidate.
pub fn report_conclusion(inputs: &M1GateInputs, thresholds: &M1GateThresholds) -> ReportConclusion {
    let gates = M1GateResult::evaluate(inputs, thresholds);

    if !inputs.monitor_healthy {
        return ReportConclusion::MonitorUnhealthy;
    }

    if gates.all_pass && inputs.has_open_eligible_lifecycle {
        return ReportConclusion::CandidateForPaper;
    }

    // Data-quality gates failed while monitor claims healthy.
    if !gates.states_ok || !gates.coverage_ok || !gates.rebuild_ok || !gates.survivorship_ok {
        return ReportConclusion::DataInsufficient;
    }

    // Enough data, but no margin and/or no lifecycle opportunity.
    ReportConclusion::NoOpportunity
}

/// Hard guard used by report paths: Candidate only when all M1 gates pass.
pub fn may_emit_candidate_for_paper(gates: &M1GateResult) -> bool {
    gates.all_pass
}
