//! Opportunity engine: stage 30 normalization + stage 40 lifecycle foundations
//! and the fixed 10–70 derived pipeline sequencer.
//!
//! - Normalize venue quotes (`QuotePerCanonicalUnit` / `QuotePerContract`) with FX bid/ask.
//! - Cumulative L2 target-bucket sizing (via `core_domain::sizing`) and `gross_entry_bps`.
//! - Opportunity lifecycle (Observed / Opened / Updated / Closed*) with root vs segment rules.
//! - Cohort helpers for structural vs evaluation-only config changes.
//! - Independent evaluation window, M1 gates (compute), and UTC coverage unions.
//! - Stages 10–70 orchestrator: v4 sort, `derived_subseq`, `ordered_batch_hash`,
//!   commit only via [`stages::DerivedEventSequencer`].
//!
//! Simulation cost model and calibration intents live in the `simulation` crate.

pub mod cohort;
pub mod coverage;
pub mod evaluation;
pub mod lifecycle;
pub mod live;
pub mod normalize;
pub mod payloads;
pub mod pipeline;
pub mod stages;
pub mod vwap;

pub use cohort::{compute_data_cohort, compute_evaluation_cohort, ConfigChangeKind, VersionField};
pub use coverage::{
    aggregate_run_coverage, run_effective_end_utc, split_run_coverage, total_union_duration_ms,
    union_intervals, unions_overlap, CoverageRatio, HalfOpenInterval, MonitorWindow,
    RunCoverageInput,
};
pub use evaluation::{
    cohort_transition_on_change, may_emit_candidate_for_paper, report_conclusion,
    sample_in_evaluation, CohortTransition, EvaluationMetrics, EvaluationWindow,
    EvaluationWindowBounds, M1GateInputs, M1GateResult, M1GateThresholds, ReportConclusion,
};
pub use lifecycle::{
    ActiveSegment, BoundaryReason, LifecycleEngine, LifecycleEvent, LifecyclePhase,
    LifecycleThresholds, MarketObservation, OpportunityKey, StrictStateCounter,
};
pub use live::{EngineConfig, StatefulDerivedEngine};
pub use normalize::{
    apply_fx_to_unit_prices, buy_unit_price_usd, canonical_lot_step, common_canonical_lot_step,
    contract_size_from_listing, normalize_buy_level, normalize_sell_level, sell_unit_price_usd,
    unit_price_quote, venue_qty_to_canonical, NormalizeError, VenuePriceUnit,
};
pub use payloads::{
    decode_stage_payload, encode_stage_payload, hex32, is_legacy_label_placeholder,
    BookStatePayload, LifecycleTransitionPayload, NormalizationPayload, OpportunityPayload,
    ReportingPayload, RiskPayload, SimulationPayload, VenueHealthPayload,
    STAGE_PAYLOAD_SCHEMA_VERSION,
};
pub use pipeline::{
    evaluate_lifecycle, recompute_gross_from_vwaps, run_normalization, NormalizeInput,
    NormalizedOpportunity, PipelineError, RawVenueLevel,
};
pub use stages::{
    compute_ordered_batch_hash, edge_gates_ok, emit_book_state, emit_normalization,
    emit_opportunity, emit_opportunity_at_root, emit_reporting, emit_reporting_with_activation,
    emit_risk, emit_simulation, emit_simulation_at_root, emit_venue_health, finalize_stage_batch,
    pipeline_domain_order_hash, process_root_with_lifecycle, shuffle_with_seed, BookStateFact,
    DerivedEventSequencer, DerivedPipeline, DraftDerivedEvent, EventSortKey, FinalizedStageBatch,
    OpportunityScopeFact, OrderedDerivedEvent, RootPipelineInput, ScheduleNoise, ScopeDomainFacts,
    ScopeLevelFact, ScopeSimulationPaths, StagesError, StagesResult, VenueHealthFact,
    DEFAULT_PROCESSOR_ID, DERIVED_SCHEMA_VERSION, STAGE_ORDER,
};
pub use vwap::{
    abs_bps_error, executable_net_edge_bps, gross_entry_bps, size_and_gross, vwaps_from_bucket,
    within_bps_tolerance, VwapError,
};
