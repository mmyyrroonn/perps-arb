//! Simulation sample intents and eligibility (v6: decoupled from open/close thresholds).

use core_domain::{domain_hash, DataCohortId, Direction, DomainOrder, StateId, TargetBucketUsd};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use crate::cost::COST_OBSERVATION_FORMULA_VERSION;
use crate::fill::FILL_MODEL_VERSION;
use crate::scenarios::{
    FAILURE_SCENARIO_SET_VERSION, PRICE_PROTECTION_RULES, RECOVERY_POLICY_VERSION,
    SEED_DERIVATION_VERSION,
};

/// Stable sample identity (v6).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct SampleId(pub [u8; 32]);

impl SampleId {
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    pub fn to_bytes(self) -> [u8; 32] {
        self.0
    }

    /// ```text
    /// sample_id = hash(
    ///   data_cohort_id, state_id, direction, target_bucket_usd,
    ///   structural_simulation_policy_hash
    /// )
    /// ```
    pub fn compute(
        data_cohort_id: &DataCohortId,
        state_id: &StateId,
        direction: Direction,
        target_bucket_usd: TargetBucketUsd,
        structural_simulation_policy_hash: &[u8; 32],
    ) -> Self {
        Self(domain_hash(&[
            b"sample_id",
            data_cohort_id.as_bytes().as_slice(),
            state_id.as_bytes().as_slice(),
            &[direction.sort_key()],
            &target_bucket_usd.as_u32().to_le_bytes(),
            structural_simulation_policy_hash.as_slice(),
        ]))
    }
}

/// Intent created for each strict StateId × direction × target_bucket (at most one).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SimulationSampleIntent {
    pub sample_id: SampleId,
    pub sample_order: DomainOrder,
    pub state_id: StateId,
    pub direction: Direction,
    pub target_bucket_usd: TargetBucketUsd,
    pub common_canonical_qty: Decimal,
}

/// Classification relative to calibration cutoff / activation (v5/v6).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SampleClass {
    /// Among the first N CalibrationEligible intents of the DataCohort.
    CalibrationEligible,
    /// After cutoff, before CostModel activation — neither cal nor eval.
    CalibrationTail,
    /// After activation boundary (evaluation window).
    Evaluation,
}

/// Structural simulation policy fields that enter DataCohort via policy hash (v6).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StructuralSimulationPolicy {
    pub simulation_horizon_ms: u64,
    pub exit_lookup_tolerance_ms: u64,
    /// Concatenated venue → latency model version map (stable string).
    pub venue_latency_model_versions: String,
    /// Concatenated venue → taker latency ms map (stable string).
    pub venue_taker_latency_ms: String,
    pub fill_model_version: String,
    pub failure_scenario_set_version: String,
    pub recovery_policy_version: String,
    pub price_protection_rules: String,
    pub seed_derivation_version: String,
    pub cost_observation_formula_version: String,
}

impl StructuralSimulationPolicy {
    /// Production defaults aligned with `config/simulation.toml`.
    pub fn production() -> Self {
        Self {
            simulation_horizon_ms: 5_000,
            exit_lookup_tolerance_ms: 1_000,
            venue_latency_model_versions: encode_sorted_map(&[
                ("extended_direct", "extended_latency_v1"),
                ("grvt", "grvt_latency_v1"),
                ("hyperliquid_xyz", "hl_latency_v1"),
                ("lighter_standard", "lighter_latency_v1"),
            ]),
            venue_taker_latency_ms: encode_sorted_u64_map(&[
                ("extended_direct", 50),
                ("grvt", 50),
                ("hyperliquid_xyz", 50),
                ("lighter_standard", 300),
            ]),
            fill_model_version: FILL_MODEL_VERSION.to_string(),
            failure_scenario_set_version: FAILURE_SCENARIO_SET_VERSION.to_string(),
            recovery_policy_version: RECOVERY_POLICY_VERSION.to_string(),
            price_protection_rules: PRICE_PROTECTION_RULES.to_string(),
            seed_derivation_version: SEED_DERIVATION_VERSION.to_string(),
            cost_observation_formula_version: COST_OBSERVATION_FORMULA_VERSION.to_string(),
        }
    }

    /// Load structural simulation policy from `config/simulation.toml`.
    pub fn load_from_path(path: impl AsRef<Path>) -> Result<Self, String> {
        let text = fs::read_to_string(path.as_ref())
            .map_err(|e| format!("read {}: {e}", path.as_ref().display()))?;
        Self::parse_toml(&text)
    }

    /// Parse structural simulation policy TOML text.
    pub fn parse_toml(text: &str) -> Result<Self, String> {
        let file: SimulationTomlFile =
            toml::from_str(text).map_err(|e| format!("parse simulation.toml: {e}"))?;
        if file.calibration_sample_size != crate::calibration::PRODUCTION_REQUIRED_SAMPLES {
            return Err(format!(
                "calibration_sample_size must equal the production invariant {} (got {})",
                crate::calibration::PRODUCTION_REQUIRED_SAMPLES,
                file.calibration_sample_size
            ));
        }
        if file.venue_latency_model_versions.is_empty() {
            return Err("venue_latency_model_versions must not be empty".into());
        }
        if file.venue_taker_latency_ms.is_empty() {
            return Err("venue_taker_latency_ms must not be empty".into());
        }
        // BTreeMap already sorted; encode as stable `k=v;...` strings.
        let model_pairs: Vec<(&str, &str)> = file
            .venue_latency_model_versions
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        let taker_pairs: Vec<(&str, u64)> = file
            .venue_taker_latency_ms
            .iter()
            .map(|(k, v)| (k.as_str(), *v))
            .collect();
        Ok(Self {
            simulation_horizon_ms: file.simulation_horizon_ms,
            exit_lookup_tolerance_ms: file.exit_lookup_tolerance_ms,
            venue_latency_model_versions: encode_sorted_map(&model_pairs),
            venue_taker_latency_ms: encode_sorted_u64_map(&taker_pairs),
            fill_model_version: file.fill_model_version,
            failure_scenario_set_version: file.failure_scenario_set_version,
            recovery_policy_version: file.recovery_policy_version,
            price_protection_rules: file.price_protection_rules,
            seed_derivation_version: file.seed_derivation_version,
            cost_observation_formula_version: file.cost_observation_formula_version,
        })
    }

    /// Blake3 domain hash of all structural fields (enters DataCohort).
    pub fn policy_hash(&self) -> [u8; 32] {
        domain_hash(&[
            b"structural_simulation_policy",
            &self.simulation_horizon_ms.to_le_bytes(),
            &self.exit_lookup_tolerance_ms.to_le_bytes(),
            self.venue_latency_model_versions.as_bytes(),
            self.venue_taker_latency_ms.as_bytes(),
            self.fill_model_version.as_bytes(),
            self.failure_scenario_set_version.as_bytes(),
            self.recovery_policy_version.as_bytes(),
            self.price_protection_rules.as_bytes(),
            self.seed_derivation_version.as_bytes(),
            self.cost_observation_formula_version.as_bytes(),
        ])
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SimulationTomlFile {
    simulation_horizon_ms: u64,
    exit_lookup_tolerance_ms: u64,
    calibration_sample_size: u64,
    fill_model_version: String,
    failure_scenario_set_version: String,
    recovery_policy_version: String,
    price_protection_rules: String,
    seed_derivation_version: String,
    cost_observation_formula_version: String,
    venue_latency_model_versions: BTreeMap<String, String>,
    venue_taker_latency_ms: BTreeMap<String, u64>,
}

fn encode_sorted_map(entries: &[(&str, &str)]) -> String {
    let mut owned: Vec<(&str, &str)> = entries.to_vec();
    owned.sort_by(|a, b| a.0.cmp(b.0));
    owned
        .into_iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join(";")
}

fn encode_sorted_u64_map(entries: &[(&str, u64)]) -> String {
    let mut owned: Vec<(&str, u64)> = entries.to_vec();
    owned.sort_by(|a, b| a.0.cmp(b.0));
    owned
        .into_iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join(";")
}

/// Inputs for CalibrationEligible classification.
///
/// **Deliberately excludes open/close thresholds** — eligibility is independent
/// of evaluation policy (v6).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EligibilityFacts {
    /// v5 cumulative L2 sizing produced a valid common quantity.
    pub sizing_valid: bool,
    /// Strict state, fee, FX, clock, storage all healthy.
    pub health_ok: bool,
    /// Remaining time (ms) to nearest known session boundary / planned stop / window end.
    pub remaining_to_boundary_ms: u64,
    pub simulation_horizon_ms: u64,
    pub exit_lookup_tolerance_ms: u64,
    /// Whether this sample_id was already created (duplicate → not eligible).
    pub sample_id_already_created: bool,
}

impl EligibilityFacts {
    /// True iff the intent may be classed `CalibrationEligible`.
    pub fn is_calibration_eligible(&self) -> bool {
        if !self.sizing_valid || !self.health_ok || self.sample_id_already_created {
            return false;
        }
        let need = self
            .simulation_horizon_ms
            .saturating_add(self.exit_lookup_tolerance_ms);
        self.remaining_to_boundary_ms > need
    }
}

/// Evaluation-only fields that must **not** affect sample ids / eligibility / structural hash.
///
/// Changes to these fields open a new evaluation cohort / segment only (v5/v6).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EvaluationPolicy {
    /// Absolute open threshold used by lifecycle (may be frozen from cost model p95).
    pub open_threshold_bps: Decimal,
    pub close_hysteresis_bps: Decimal,
    pub candidate_min_margin_bps: Decimal,
    /// Formula version for open threshold derivation (eval-only).
    pub open_threshold_formula_version: String,
    pub required_state_count: u64,
    pub required_valid_time_numer: u64,
    pub required_valid_time_denom: u64,
    pub rebuild_acceptance_rules_version: String,
    pub survivorship_thresholds_version: String,
    pub minimum_closed_segments: u64,
}

impl EvaluationPolicy {
    /// Production M0/M1 evaluation defaults (v5 thresholds).
    pub fn production() -> Self {
        Self {
            open_threshold_bps: Decimal::new(15, 0),
            close_hysteresis_bps: Decimal::new(1, 0),
            candidate_min_margin_bps: Decimal::new(5, 0),
            open_threshold_formula_version: "p95_plus_10_floor_5_v1".into(),
            required_state_count: 100_000,
            required_valid_time_numer: 999,
            required_valid_time_denom: 1000,
            rebuild_acceptance_rules_version: "success_ratio_1_1_p99_5000ms_v1".into(),
            survivorship_thresholds_version: "closed_ge_50_100_250_500ms_v1".into(),
            minimum_closed_segments: 30,
        }
    }

    /// Independent evaluation-config hash (does **not** enter DataCohort / structural hash).
    pub fn policy_hash(&self) -> [u8; 32] {
        let open = self.open_threshold_bps.normalize().to_string();
        let hyst = self.close_hysteresis_bps.normalize().to_string();
        let margin = self.candidate_min_margin_bps.normalize().to_string();
        domain_hash(&[
            b"evaluation_policy_v1",
            open.as_bytes(),
            hyst.as_bytes(),
            margin.as_bytes(),
            self.open_threshold_formula_version.as_bytes(),
            &self.required_state_count.to_le_bytes(),
            &self.required_valid_time_numer.to_le_bytes(),
            &self.required_valid_time_denom.to_le_bytes(),
            self.rebuild_acceptance_rules_version.as_bytes(),
            self.survivorship_thresholds_version.as_bytes(),
            &self.minimum_closed_segments.to_le_bytes(),
        ])
    }
}

/// Build a sample intent from cohort/state keys. Thresholds are not inputs.
pub fn build_sample_intent(
    data_cohort_id: &DataCohortId,
    state_id: StateId,
    direction: Direction,
    target_bucket_usd: TargetBucketUsd,
    common_canonical_qty: Decimal,
    sample_order: DomainOrder,
    structural_policy: &StructuralSimulationPolicy,
) -> SimulationSampleIntent {
    let sample_id = SampleId::compute(
        data_cohort_id,
        &state_id,
        direction,
        target_bucket_usd,
        &structural_policy.policy_hash(),
    );
    SimulationSampleIntent {
        sample_id,
        sample_order,
        state_id,
        direction,
        target_bucket_usd,
        common_canonical_qty,
    }
}

/// Collect sample_ids of intents that pass eligibility under a fixed structural policy.
///
/// `open_threshold` is accepted only to prove it is ignored (threshold decoupling).
pub fn eligible_sample_ids(
    intents: &[SimulationSampleIntent],
    facts_for: &dyn Fn(&SimulationSampleIntent) -> EligibilityFacts,
    _open_threshold_bps: Decimal,
) -> Vec<SampleId> {
    let mut out = Vec::new();
    for intent in intents {
        let facts = facts_for(intent);
        if facts.is_calibration_eligible() {
            out.push(intent.sample_id);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use core_domain::{DataCohortId, DomainOrder, IngestSeq, StateId};

    #[test]
    fn policy_hash_changes_with_horizon() {
        let mut a = StructuralSimulationPolicy::production();
        let h1 = a.policy_hash();
        a.simulation_horizon_ms = 9_000;
        assert_ne!(h1, a.policy_hash());
    }

    #[test]
    fn sample_id_stable_for_same_inputs() {
        let cohort = DataCohortId::from_bytes([1u8; 32]);
        let state = StateId::from_bytes([2u8; 32]);
        let pol = StructuralSimulationPolicy::production();
        let a = SampleId::compute(
            &cohort,
            &state,
            Direction::SellABuyB,
            TargetBucketUsd::U1k,
            &pol.policy_hash(),
        );
        let b = SampleId::compute(
            &cohort,
            &state,
            Direction::SellABuyB,
            TargetBucketUsd::U1k,
            &pol.policy_hash(),
        );
        assert_eq!(a, b);
    }

    #[test]
    fn boundary_distance_gates_eligibility() {
        let facts = EligibilityFacts {
            sizing_valid: true,
            health_ok: true,
            remaining_to_boundary_ms: 6_000,
            simulation_horizon_ms: 5_000,
            exit_lookup_tolerance_ms: 1_000,
            sample_id_already_created: false,
        };
        // need > 6000; remaining == 6000 is not enough
        assert!(!facts.is_calibration_eligible());
        let mut ok = facts;
        ok.remaining_to_boundary_ms = 6_001;
        assert!(ok.is_calibration_eligible());
    }

    #[test]
    fn domain_order_is_sample_order() {
        let order = DomainOrder::new(IngestSeq(10), 40, 2);
        assert_eq!(order.root_ingest_seq, 10);
        assert_eq!(order.stage_code, 40);
        assert_eq!(order.derived_subseq, 2);
    }
}
