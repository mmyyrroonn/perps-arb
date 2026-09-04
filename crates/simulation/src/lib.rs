//! Taker-taker simulation: cost observation + v6 calibration rules.
//!
//! - Unique `cost_observation_bps` = zero_latency_exec + latency_adverse + failure_recovery.
//! - Sample eligibility independent of open/close thresholds.
//! - First N CalibrationEligible intents must all complete; Incomplete fails permanently;
//!   no backfill from intent N+1.
//! - p95 nearest-rank on totals only.
//! - CostModel activation request ID + idempotent reducer (v6 outbox).
//! - Structural simulation policy hash fields enter DataCohort.
//!
//! No live trading. `ExecutionPort` remains outside this crate.

pub mod activation;
pub mod calibration;
pub mod cost;
pub mod fill;
pub mod ledger;
pub mod sample;
pub mod scenarios;

pub use activation::{
    activation_request_id, ordered_sample_id_hash, ActivationError, ActivationRequest,
    ActiveCostModel, ApplyResult, CalibrationCycleId, CostModelPayload, CostModelReducer,
    COST_MODEL_PAYLOAD_SCHEMA,
};
pub use calibration::{
    CalibrationConfig, CalibrationCycle, CalibrationCycleState, CalibrationSlot,
    PRODUCTION_REQUIRED_SAMPLES,
};
pub use cost::{
    cost_components, cost_observation_bps, failure_recovery_bps, latency_adverse_bps, observe_cost,
    open_threshold_bps, p95_nearest_rank, zero_latency_execution_cost_bps, CostComponents,
    CostError, IncompleteReason, PathPnL, SimulationOutcome, COST_OBSERVATION_FORMULA_VERSION,
};
pub use fill::{
    fee_usd, taker_taker_fill, walk_side, FillError, SideFill, TakerFill, FILL_MODEL_VERSION,
};
pub use ledger::{
    build_simulation_ledger_row, sim_realized_pnl_usd, LedgerCashComponents, LedgerError,
    SimulationLedgerRow, ACTUAL_REALIZED_PNL_STATUS_UNAVAILABLE,
};
pub use sample::{
    build_sample_intent, eligible_sample_ids, EligibilityFacts, EvaluationPolicy, SampleClass,
    SampleId, SimulationSampleIntent, StructuralSimulationPolicy,
};
pub use scenarios::{
    apply_failure_loss, apply_latency_adverse, path_from_roundtrip, scenario_seed, ScenarioKind,
    FAILURE_SCENARIO_SET_VERSION, PRICE_PROTECTION_RULES, RECOVERY_POLICY_VERSION,
    SEED_DERIVATION_VERSION,
};
