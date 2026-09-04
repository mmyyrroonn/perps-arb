//! Fixed derived pipeline stages 10-70 with deterministic `domain_order`.
//!
//! For each root input the pipeline produces complete stage batches in order:
//! 10 VenueHealth -> 20 BookState -> 30 Normalization -> 40 Opportunity ->
//! 50 Simulation -> 60 Risk -> 70 Reporting.
//!
//! Within a stage, draft events may arrive in any collection order (simulating
//! actor/thread schedule). Finalization sorts by the v4 tuple, assigns
//! `derived_subseq = 0..N-1`, computes `ordered_batch_hash`, and commits only
//! through [`DerivedEventSequencer`] (storage `DerivedStore`).

use crate::lifecycle::{
    LifecycleEngine, LifecycleThresholds, MarketObservation, OpportunityKey, StrictStateCounter,
};
use crate::normalize::VenuePriceUnit;
use crate::payloads::{
    encode_stage_payload, hex32, BookStatePayload, LifecycleTransitionPayload,
    NormalizationPayload, OpportunityPayload, ReportingPayload, RiskPayload, SimulationPayload,
    VenueHealthPayload, STAGE_PAYLOAD_SCHEMA_VERSION,
};
use crate::pipeline::{run_normalization, NormalizeInput, RawVenueLevel};
use crate::vwap::executable_net_edge_bps;
use core_domain::events::StageCode;
use core_domain::hash::{domain_hash, stable_payload_hash};
use core_domain::ids::{CanonicalInstrumentId, DataCohortId, DomainOrder, PairId, StateId};
use core_domain::sizing::SizingOutcome;
use core_domain::{Direction, SessionClass, TargetBucketUsd};
use risk::{GateDecision, RiskCheckInput, RiskGate, RiskLimits};
use rust_decimal::Decimal;
use simulation::{
    build_sample_intent, observe_cost, EligibilityFacts, IncompleteReason, PathPnL,
    SimulationOutcome, StructuralSimulationPolicy,
};
#[cfg(test)]
use std::cell::Cell;
use std::collections::{HashMap, HashSet};
use storage::{
    ActivationOutboxInsert, CheckpointUpdate, CommitResult, DerivedBatchCommit, DerivedEventRow,
    DerivedStore, PipelineCommitOutcome, StorageError, StorageResult,
};
use thiserror::Error;
use venue_api::BookHealth;

/// Schema version written into derived event / batch rows for M0.
pub const DERIVED_SCHEMA_VERSION: u32 = 3;

/// Default processor id recorded on checkpoint rows.
pub const DEFAULT_PROCESSOR_ID: &str = "derived-sequencer";

/// Stable event-type codes used in the v4 sort tuple (and storage `event_type` string).
pub mod event_type {
    pub const VENUE_HEALTH: u16 = 1_010;
    pub const BOOK_STATE: u16 = 2_020;
    pub const NORMALIZATION: u16 = 3_030;
    pub const OPPORTUNITY: u16 = 4_040;
    pub const SIMULATION: u16 = 5_050;
    pub const RISK: u16 = 6_060;
    pub const REPORTING: u16 = 7_070;

    pub fn name(code: u16) -> &'static str {
        match code {
            VENUE_HEALTH => "VenueHealth",
            BOOK_STATE => "BookState",
            NORMALIZATION => "Normalization",
            OPPORTUNITY => "Opportunity",
            SIMULATION => "Simulation",
            RISK => "Risk",
            REPORTING => "Reporting",
            _ => "Unknown",
        }
    }
}

/// All stage codes in pipeline order.
pub const STAGE_ORDER: [StageCode; 7] = [
    StageCode::VenueHealth,
    StageCode::BookState,
    StageCode::Normalization,
    StageCode::Opportunity,
    StageCode::Simulation,
    StageCode::Risk,
    StageCode::Reporting,
];

/// Pipeline / sequencer error.
#[derive(Debug, Error)]
pub enum StagesError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error("determinism violation at root={root} stage={stage}")]
    DeterminismViolation { root: u64, stage: u16 },
}

pub type StagesResult<T> = Result<T, StagesError>;

// ---------------------------------------------------------------------------
// Sort key + draft events
// ---------------------------------------------------------------------------

/// v4 in-batch sort tuple (before `derived_subseq` assignment).
///
/// ```text
/// canonical_instrument_id
/// pair_id
/// direction_code          # SellA_BuyB < SellB_BuyA
/// target_bucket_usd       # 1000 < 5000 < 10000 < 50000
/// event_type_code
/// stable_payload_hash
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EventSortKey {
    pub instrument: [u8; 32],
    pub pair_id: [u8; 32],
    pub direction_code: u8,
    pub target_bucket_usd: u32,
    pub event_type_code: u16,
    pub stable_payload_hash: [u8; 32],
}

/// Unordered draft event produced by a stage reducer (pre-subseq).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DraftDerivedEvent {
    pub instrument: CanonicalInstrumentId,
    pub pair_id: PairId,
    pub direction: Direction,
    pub target_bucket: TargetBucketUsd,
    pub event_type_code: u16,
    pub payload: Vec<u8>,
    pub derived_schema_version: u32,
}

impl DraftDerivedEvent {
    pub fn sort_key(&self) -> EventSortKey {
        EventSortKey {
            instrument: self.instrument.to_bytes(),
            pair_id: self.pair_id.to_bytes(),
            direction_code: self.direction.sort_key(),
            target_bucket_usd: self.target_bucket.as_u32(),
            event_type_code: self.event_type_code,
            stable_payload_hash: stable_payload_hash(&self.payload),
        }
    }
}

/// One ordered event after finalization.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderedDerivedEvent {
    pub domain_order: DomainOrder,
    pub event_type_code: u16,
    pub event_type: String,
    pub stable_payload_hash: [u8; 32],
    pub derived_schema_version: u32,
    pub payload: Vec<u8>,
}

/// Fully finalized stage batch ready for commit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FinalizedStageBatch {
    pub root_ingest_seq: u64,
    pub stage_code: u16,
    pub events: Vec<OrderedDerivedEvent>,
    pub ordered_batch_hash: [u8; 32],
    pub stage_complete: bool,
    pub checkpoint: CheckpointUpdate,
    pub activation_outbox: Option<ActivationOutboxInsert>,
}

impl FinalizedStageBatch {
    /// Convert to the storage commit request type.
    pub fn to_commit(&self) -> DerivedBatchCommit {
        DerivedBatchCommit {
            root_ingest_seq: self.root_ingest_seq,
            stage_code: self.stage_code,
            events: self
                .events
                .iter()
                .map(|e| DerivedEventRow {
                    derived_subseq: e.domain_order.derived_subseq,
                    event_type: e.event_type.clone(),
                    stable_payload_hash: e.stable_payload_hash,
                    derived_schema_version: e.derived_schema_version,
                    payload: e.payload.clone(),
                })
                .collect(),
            ordered_batch_hash: self.ordered_batch_hash,
            checkpoint: self.checkpoint.clone(),
            activation_outbox: self.activation_outbox.clone(),
        }
    }
}

// ---------------------------------------------------------------------------
// ordered_batch_hash (v6)
// ---------------------------------------------------------------------------

/// ```text
/// ordered_batch_hash = hash(
///   root_ingest_seq,
///   stage_code,
///   event_count,
///   ordered list of (derived_subseq, event_type, stable_payload_hash),
///   derived_schema_version
/// )
/// ```
pub fn compute_ordered_batch_hash(
    root_ingest_seq: u64,
    stage_code: u16,
    events: &[(
        u32,      /* subseq */
        &str,     /* event_type */
        [u8; 32], /* payload hash */
    )],
    derived_schema_version: u32,
) -> [u8; 32] {
    let mut parts: Vec<Vec<u8>> = Vec::with_capacity(4 + events.len() * 3);
    parts.push(b"ordered_batch_hash".to_vec());
    parts.push(root_ingest_seq.to_le_bytes().to_vec());
    parts.push(stage_code.to_le_bytes().to_vec());
    parts.push((events.len() as u32).to_le_bytes().to_vec());
    for (subseq, etype, ph) in events {
        parts.push(subseq.to_le_bytes().to_vec());
        parts.push(etype.as_bytes().to_vec());
        parts.push(ph.to_vec());
    }
    parts.push(derived_schema_version.to_le_bytes().to_vec());
    let refs: Vec<&[u8]> = parts.iter().map(|p| p.as_slice()).collect();
    domain_hash(&refs)
}

/// Canonical semantic hash over all domain-ordered events in stage order.
///
/// Excludes process time / run-local noise: only `(domain_order, event_type_code,
/// stable_payload_hash, ordered_batch_hash)` per stage.
pub fn pipeline_domain_order_hash(batches: &[FinalizedStageBatch]) -> [u8; 32] {
    let mut parts: Vec<Vec<u8>> = Vec::new();
    parts.push(b"pipeline_domain_order".to_vec());
    for b in batches {
        parts.push(b.root_ingest_seq.to_le_bytes().to_vec());
        parts.push(b.stage_code.to_le_bytes().to_vec());
        parts.push(b.ordered_batch_hash.to_vec());
        parts.push((b.events.len() as u32).to_le_bytes().to_vec());
        for e in &b.events {
            parts.push(e.domain_order.root_ingest_seq.to_le_bytes().to_vec());
            parts.push(e.domain_order.stage_code.to_le_bytes().to_vec());
            parts.push(e.domain_order.derived_subseq.to_le_bytes().to_vec());
            parts.push(e.event_type_code.to_le_bytes().to_vec());
            parts.push(e.stable_payload_hash.to_vec());
        }
    }
    let refs: Vec<&[u8]> = parts.iter().map(|p| p.as_slice()).collect();
    domain_hash(&refs)
}

// ---------------------------------------------------------------------------
// Finalize: sort -> subseq -> hash
// ---------------------------------------------------------------------------

/// Sort drafts by v4 tuple, assign `derived_subseq`, compute batch hash + checkpoint.
pub fn finalize_stage_batch(
    root_ingest_seq: u64,
    stage: StageCode,
    mut drafts: Vec<DraftDerivedEvent>,
    processor_id: &str,
    root_raw_segment_hash: [u8; 32],
    structural_config_hash: [u8; 32],
    activation_outbox: Option<ActivationOutboxInsert>,
) -> FinalizedStageBatch {
    // Stable sort on full v4 key (payload hash breaks ties deterministically).
    drafts.sort_by_key(|d| d.sort_key());

    let stage_code = stage.as_u16();
    let schema = drafts
        .first()
        .map(|d| d.derived_schema_version)
        .unwrap_or(DERIVED_SCHEMA_VERSION);

    let mut events = Vec::with_capacity(drafts.len());
    let mut hash_rows: Vec<(u32, String, [u8; 32])> = Vec::with_capacity(drafts.len());

    for (i, d) in drafts.into_iter().enumerate() {
        let subseq = i as u32;
        let ph = stable_payload_hash(&d.payload);
        let etype = event_type::name(d.event_type_code).to_string();
        hash_rows.push((subseq, etype.clone(), ph));
        events.push(OrderedDerivedEvent {
            domain_order: DomainOrder {
                root_ingest_seq,
                stage_code,
                derived_subseq: subseq,
            },
            event_type_code: d.event_type_code,
            event_type: etype,
            stable_payload_hash: ph,
            derived_schema_version: d.derived_schema_version,
            payload: d.payload,
        });
    }

    let hash_refs: Vec<(u32, &str, [u8; 32])> = hash_rows
        .iter()
        .map(|(s, n, h)| (*s, n.as_str(), *h))
        .collect();
    let ordered_batch_hash =
        compute_ordered_batch_hash(root_ingest_seq, stage_code, &hash_refs, schema);

    let last_subseq = events
        .last()
        .map(|e| e.domain_order.derived_subseq)
        .unwrap_or(0);

    FinalizedStageBatch {
        root_ingest_seq,
        stage_code,
        events,
        ordered_batch_hash,
        stage_complete: true,
        checkpoint: CheckpointUpdate {
            processor_id: processor_id.to_string(),
            last_committed_domain_order_root: root_ingest_seq,
            last_committed_stage: stage_code,
            last_committed_subseq: last_subseq,
            root_raw_segment_hash,
            structural_config_hash,
            derived_schema_version: schema,
        },
        // Outbox only attaches to stage 70 in the pipeline runner.
        activation_outbox: if stage == StageCode::Reporting {
            activation_outbox
        } else {
            None
        },
    }
}

// ---------------------------------------------------------------------------
// Root input facts -> stage drafts
// ---------------------------------------------------------------------------

/// Venue-scoped fact for stage 10 (venue/FX/clock/storage health).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VenueHealthFact {
    pub venue_code: String,
    /// Adapter connectivity: Connected / Degraded / Connecting / …
    pub adapter_health: String,
    pub fx_healthy: bool,
    pub clock_skew_ms: i64,
    pub storage_writable: bool,
}

impl VenueHealthFact {
    /// Convenience for fixture paths (FX/clock/storage healthy defaults).
    pub fn connected(venue_code: impl Into<String>) -> Self {
        Self {
            venue_code: venue_code.into(),
            adapter_health: "Connected".into(),
            fx_healthy: true,
            clock_skew_ms: 0,
            storage_writable: true,
        }
    }

    pub fn with_adapter(venue_code: impl Into<String>, adapter_health: impl Into<String>) -> Self {
        Self {
            venue_code: venue_code.into(),
            adapter_health: adapter_health.into(),
            fx_healthy: true,
            clock_skew_ms: 0,
            storage_writable: true,
        }
    }
}

/// Book-scoped fact for stage 20.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BookStateFact {
    pub instrument: CanonicalInstrumentId,
    pub venue_code: String,
    pub book_generation: u64,
    pub local_version: u64,
    /// BookHealth discriminant name (Healthy / Stale / Rebuilding / …).
    pub health: String,
    pub cursor: u64,
    pub has_gap: bool,
    pub is_rebuild: bool,
    pub bid_levels: u32,
    pub ask_levels: u32,
    pub best_bid_usd: Option<Decimal>,
    pub best_ask_usd: Option<Decimal>,
}

impl BookStateFact {
    /// Minimal healthy book fact (fixture / determinism helpers).
    pub fn healthy(
        instrument: CanonicalInstrumentId,
        venue_code: impl Into<String>,
        book_generation: u64,
        local_version: u64,
    ) -> Self {
        Self {
            instrument,
            venue_code: venue_code.into(),
            book_generation,
            local_version,
            health: "Healthy".into(),
            cursor: local_version,
            has_gap: false,
            is_rebuild: false,
            bid_levels: 1,
            ask_levels: 1,
            best_bid_usd: None,
            best_ask_usd: None,
        }
    }
}

/// One L2 level in venue units (for real stage-30 normalize path).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScopeLevelFact {
    pub venue_price: Decimal,
    pub venue_qty: Decimal,
}
/// Cost paths are explicit fixture/simulator inputs. Live scopes remain unavailable
/// until a real path simulator supplies exit-state-derived paths.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ScopeSimulationPaths {
    Available {
        zero: PathPnL,
        delayed: PathPnL,
        failures: Vec<PathPnL>,
    },
    Unavailable(IncompleteReason),
}

/// Domain facts for one pair × direction × bucket (stages 30–70).
///
/// Carries observation inputs and precomputed fallbacks. When `sell_levels` /
/// `buy_levels` are non-empty, stage 30 runs real normalize + cumulative sizing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScopeDomainFacts {
    pub venue_a: String,
    pub venue_b: String,
    pub ticker: String,
    pub common_canonical_lot: Decimal,
    pub quote_fx_bid: Decimal,
    pub quote_fx_ask: Decimal,
    pub sell_unit: VenuePriceUnit,
    pub buy_unit: VenuePriceUnit,
    pub sell_contract_size: Decimal,
    pub buy_contract_size: Decimal,
    pub sell_levels: Vec<ScopeLevelFact>,
    pub buy_levels: Vec<ScopeLevelFact>,
    /// Precomputed sizing (used when levels empty, or as seed before recompute).
    pub sizing_status: String,
    pub common_canonical_qty: Option<Decimal>,
    pub sell_vwap_usd: Option<Decimal>,
    pub buy_vwap_usd: Option<Decimal>,
    pub risk_notional_usd: Option<Decimal>,
    pub gross_entry_bps: Option<Decimal>,
    /// Explicit net used only when [`Self::inject_net_bps`] is true (tests/fixtures).
    pub net_bps: Decimal,
    /// When true, stages use `net_bps` as-is. Live path sets false so net is
    /// computed as `gross_entry_bps - cost_observation_bps` (Section 3).
    pub inject_net_bps: bool,
    pub open_threshold_bps: Decimal,
    pub close_threshold_bps: Decimal,
    pub data_valid: bool,
    /// 32-byte state id (strict market state).
    pub state_id: [u8; 32],
    pub report_date_shanghai: String,
    pub session_class: SessionClass,
    pub cost_model_version: String,
    pub structural_config_version: String,
    pub cold_start: bool,
    /// Remaining ms to nearest boundary (sample eligibility).
    pub remaining_to_boundary_ms: u64,
    pub simulation_horizon_ms: u64,
    pub exit_lookup_tolerance_ms: u64,
    pub entry_asof_mono_ms: u64,
    pub exit_asof_mono_ms: u64,
    /// Explicit path inputs, or the fail-closed reason no paths are available.
    pub simulation_paths: ScopeSimulationPaths,
    pub sample_class_hint: String,
    pub calibration_required_n: u64,
    pub venue_a_allowed: bool,
    pub venue_b_allowed: bool,
    pub ticker_allowed: bool,
    pub pair_allowed: bool,
    pub book_a_health: BookHealth,
    pub book_b_health: BookHealth,
    pub has_sequence_gap_a: bool,
    pub has_sequence_gap_b: bool,
    pub source_time_known_a: bool,
    pub source_time_known_b: bool,
    pub fx_healthy: bool,
    /// Both legs listed/supported for this pair×ticker.
    pub leg_a_supported: bool,
    pub leg_b_supported: bool,
    /// Per-leg freshness (source age within policy).
    pub leg_a_fresh: bool,
    pub leg_b_fresh: bool,
    /// Primary/shadow agreement for each leg.
    pub shadow_healthy_a: bool,
    pub shadow_healthy_b: bool,
    /// `false` when wall/exchange clock quality is Invalid.
    pub clock_not_invalid: bool,
    /// Source-time skew between legs within maximum skew.
    pub source_skew_ok: bool,
    pub min_net_edge_bps: Decimal,
    pub coverage_included: bool,
}

impl ScopeDomainFacts {
    /// Synthetic domain facts for fixtures / determinism tests (no live L2).
    pub fn synthetic(venue_a: &str, venue_b: &str, ticker: &str, net_bps: i64) -> Self {
        let net = Decimal::from(net_bps);
        let open = dec_i64(5);
        let close = dec_i64(4);
        let gross = net + dec_i64(2);
        let notional = Decimal::from(1_000u32);
        let flat_path = PathPnL {
            pnl_usd: Decimal::from(1),
            fees_usd: Decimal::new(5, 1),      // 0.5
            slippage_usd: Decimal::new(25, 2), // 0.25
            flat: true,
        };
        let delayed = PathPnL {
            pnl_usd: Decimal::ZERO,
            fees_usd: flat_path.fees_usd,
            slippage_usd: flat_path.slippage_usd + Decimal::new(1, 1), // +0.1
            flat: true,
        };
        let failure = PathPnL {
            pnl_usd: Decimal::from(-1),
            fees_usd: flat_path.fees_usd,
            slippage_usd: flat_path.slippage_usd,
            flat: true,
        };
        let mut state_id = [0u8; 32];
        // Mix net into state_id for per-scope uniqueness (deterministic).
        state_id[0..8].copy_from_slice(&(net_bps as u64).to_le_bytes());
        state_id[8..16]
            .copy_from_slice(&domain_hash(&[ticker.as_bytes(), venue_a.as_bytes()])[..8]);
        Self {
            venue_a: venue_a.into(),
            venue_b: venue_b.into(),
            ticker: ticker.into(),
            common_canonical_lot: Decimal::ONE,
            quote_fx_bid: Decimal::ONE,
            quote_fx_ask: Decimal::ONE,
            sell_unit: VenuePriceUnit::QuotePerCanonicalUnit,
            buy_unit: VenuePriceUnit::QuotePerCanonicalUnit,
            sell_contract_size: Decimal::ONE,
            buy_contract_size: Decimal::ONE,
            sell_levels: Vec::new(),
            buy_levels: Vec::new(),
            sizing_status: "Filled".into(),
            common_canonical_qty: Some(Decimal::from(5)),
            sell_vwap_usd: Some(Decimal::from(100)),
            buy_vwap_usd: Some(Decimal::from(99)),
            risk_notional_usd: Some(notional),
            gross_entry_bps: Some(gross),
            net_bps: net,
            // Test helpers retain explicit net; live scopes set false.
            inject_net_bps: true,
            open_threshold_bps: open,
            close_threshold_bps: close,
            data_valid: true,
            state_id,
            report_date_shanghai: "2026-07-13".into(),
            session_class: SessionClass::Regular,
            cost_model_version: "cm_v1".into(),
            structural_config_version: "struct_v1".into(),
            cold_start: false,
            remaining_to_boundary_ms: 60_000,
            simulation_horizon_ms: 5_000,
            exit_lookup_tolerance_ms: 1_000,
            entry_asof_mono_ms: 1_000,
            exit_asof_mono_ms: 3_000,
            simulation_paths: ScopeSimulationPaths::Available {
                zero: flat_path,
                delayed,
                failures: vec![failure],
            },
            sample_class_hint: "CalibrationEligible".into(),
            calibration_required_n: simulation::PRODUCTION_REQUIRED_SAMPLES,
            venue_a_allowed: true,
            venue_b_allowed: true,
            ticker_allowed: true,
            pair_allowed: true,
            book_a_health: BookHealth::Healthy,
            book_b_health: BookHealth::Healthy,
            has_sequence_gap_a: false,
            has_sequence_gap_b: false,
            source_time_known_a: true,
            source_time_known_b: true,
            fx_healthy: true,
            leg_a_supported: true,
            leg_b_supported: true,
            leg_a_fresh: true,
            leg_b_fresh: true,
            shadow_healthy_a: true,
            shadow_healthy_b: true,
            clock_not_invalid: true,
            source_skew_ok: true,
            min_net_edge_bps: Decimal::ZERO,
            coverage_included: true,
        }
    }

    /// Live facts never inherit fixture sizing, identity, edge, or PnL paths.
    #[allow(clippy::too_many_arguments)]
    pub fn live(
        venue_a: &str,
        venue_b: &str,
        ticker: &str,
        report_date_shanghai: &str,
        session_class: SessionClass,
        cost_model_version: &str,
        structural_config_version: &str,
        entry_asof_mono_ms: u64,
        remaining_to_boundary_ms: u64,
    ) -> Self {
        Self {
            venue_a: venue_a.into(),
            venue_b: venue_b.into(),
            ticker: ticker.into(),
            common_canonical_lot: Decimal::ONE,
            quote_fx_bid: Decimal::ONE,
            quote_fx_ask: Decimal::ONE,
            sell_unit: VenuePriceUnit::QuotePerCanonicalUnit,
            buy_unit: VenuePriceUnit::QuotePerCanonicalUnit,
            sell_contract_size: Decimal::ONE,
            buy_contract_size: Decimal::ONE,
            sell_levels: Vec::new(),
            buy_levels: Vec::new(),
            sizing_status: "Unavailable".into(),
            common_canonical_qty: None,
            sell_vwap_usd: None,
            buy_vwap_usd: None,
            risk_notional_usd: None,
            gross_entry_bps: None,
            net_bps: Decimal::ZERO,
            inject_net_bps: false,
            open_threshold_bps: dec_i64(5),
            close_threshold_bps: dec_i64(4),
            data_valid: false,
            state_id: [0; 32],
            report_date_shanghai: report_date_shanghai.into(),
            session_class,
            cost_model_version: cost_model_version.into(),
            structural_config_version: structural_config_version.into(),
            cold_start: false,
            remaining_to_boundary_ms,
            simulation_horizon_ms: 5_000,
            exit_lookup_tolerance_ms: 1_000,
            entry_asof_mono_ms,
            exit_asof_mono_ms: 0,
            simulation_paths: ScopeSimulationPaths::Unavailable(IncompleteReason::MissingExitState),
            sample_class_hint: "CalibrationEligible".into(),
            calibration_required_n: simulation::PRODUCTION_REQUIRED_SAMPLES,
            venue_a_allowed: true,
            venue_b_allowed: true,
            ticker_allowed: true,
            pair_allowed: true,
            book_a_health: BookHealth::Initializing,
            book_b_health: BookHealth::Initializing,
            has_sequence_gap_a: false,
            has_sequence_gap_b: false,
            source_time_known_a: false,
            source_time_known_b: false,
            fx_healthy: false,
            leg_a_supported: false,
            leg_b_supported: false,
            leg_a_fresh: false,
            leg_b_fresh: false,
            shadow_healthy_a: false,
            shadow_healthy_b: false,
            clock_not_invalid: false,
            source_skew_ok: false,
            min_net_edge_bps: Decimal::ZERO,
            coverage_included: false,
        }
    }
}

#[cfg(test)]
std::thread_local! {
    static NORMALIZATION_RESOLUTION_CALLS: Cell<usize> = const { Cell::new(0) };
    static COST_RESOLUTION_CALLS: Cell<usize> = const { Cell::new(0) };
    static RISK_RESOLUTION_CALLS: Cell<usize> = const { Cell::new(0) };
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ResolutionCallCounts {
    normalization: usize,
    cost: usize,
    risk: usize,
}

#[cfg(test)]
fn reset_resolution_call_counts() {
    NORMALIZATION_RESOLUTION_CALLS.with(|calls| calls.set(0));
    COST_RESOLUTION_CALLS.with(|calls| calls.set(0));
    RISK_RESOLUTION_CALLS.with(|calls| calls.set(0));
}

#[cfg(test)]
fn resolution_call_counts() -> ResolutionCallCounts {
    ResolutionCallCounts {
        normalization: NORMALIZATION_RESOLUTION_CALLS.with(Cell::get),
        cost: COST_RESOLUTION_CALLS.with(Cell::get),
        risk: RISK_RESOLUTION_CALLS.with(Cell::get),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ResolvedCost {
    outcome: SimulationOutcome,
    paths_available: bool,
    path_flat: bool,
}

/// Single resolution point for both executable edge and stage-50 payloads.
fn resolve_cost(facts: &ScopeDomainFacts, risk_notional_usd: Decimal) -> ResolvedCost {
    #[cfg(test)]
    COST_RESOLUTION_CALLS.with(|calls| calls.set(calls.get() + 1));

    match &facts.simulation_paths {
        ScopeSimulationPaths::Available {
            zero,
            delayed,
            failures,
        } => ResolvedCost {
            outcome: observe_cost(zero, delayed, failures, risk_notional_usd),
            paths_available: true,
            path_flat: zero.flat && delayed.flat,
        },
        ScopeSimulationPaths::Unavailable(reason) => ResolvedCost {
            outcome: SimulationOutcome::Incomplete {
                reason: reason.clone(),
            },
            paths_available: false,
            path_flat: false,
        },
    }
}

/// Gate numeric edge on both legs supported, strict, fresh, shadow-healthy,
/// clock-not-invalid, gap-free, FX-healthy, and within maximum skew.
pub fn edge_gates_ok(f: &ScopeDomainFacts) -> bool {
    f.leg_a_supported
        && f.leg_b_supported
        && f.book_a_health.is_strict_usable()
        && f.book_b_health.is_strict_usable()
        && f.leg_a_fresh
        && f.leg_b_fresh
        && f.shadow_healthy_a
        && f.shadow_healthy_b
        && f.clock_not_invalid
        && !f.has_sequence_gap_a
        && !f.has_sequence_gap_b
        && f.fx_healthy
        && f.source_skew_ok
}

/// Resolved executable edge for stages 40/60/70.
#[derive(Clone, Debug, PartialEq, Eq)]
struct ResolvedEdge {
    /// Executable net edge when gates + formula succeed; else zero placeholder.
    net_bps: Decimal,
    /// Gross from filled VWAP when available.
    gross_entry_bps: Option<Decimal>,
    /// Single cost observation when Completed.
    cost_observation_bps: Option<Decimal>,
    /// True only when a numeric edge may drive lifecycle/risk.
    data_valid: bool,
}

fn executable_edge_needs_cost(scope: &OpportunityScopeFact, norm: &NormResolved) -> bool {
    let f = &scope.facts;
    !f.inject_net_bps
        && edge_gates_ok(f)
        && f.data_valid
        && norm.sizing_status == "Filled"
        && norm.gross_entry_bps.or(f.gross_entry_bps).is_some()
}

/// Compute Section 3 executable net edge from filled VWAP + one cost observation.
///
/// When `inject_net_bps` is true (synthetic tests), keeps explicit `net_bps`.
/// Live path (`inject_net_bps = false`) never uses caller-supplied net.
fn resolve_executable_edge(scope: &OpportunityScopeFact, norm: &NormResolved) -> ResolvedEdge {
    let risk_notional = norm
        .risk_notional_usd
        .or(scope.facts.risk_notional_usd)
        .unwrap_or(Decimal::ZERO);
    let cost =
        executable_edge_needs_cost(scope, norm).then(|| resolve_cost(&scope.facts, risk_notional));
    resolve_executable_edge_with_cost(scope, norm, cost.as_ref())
}

/// Resolve executable edge while reusing a caller-owned cost observation.
///
/// `cost` may be absent only when the injected or fail-closed branches do not
/// consume a cost observation. Production root processing always supplies its
/// per-scope cached value.
fn resolve_executable_edge_with_cost(
    scope: &OpportunityScopeFact,
    norm: &NormResolved,
    cost: Option<&ResolvedCost>,
) -> ResolvedEdge {
    let f = &scope.facts;
    let gross = norm.gross_entry_bps.or(f.gross_entry_bps);

    if f.inject_net_bps {
        return ResolvedEdge {
            net_bps: f.net_bps,
            gross_entry_bps: gross,
            cost_observation_bps: None,
            data_valid: f.data_valid,
        };
    }

    // Live / computed path: require full edge gates before any numeric edge.
    if !edge_gates_ok(f) || !f.data_valid {
        return ResolvedEdge {
            net_bps: Decimal::ZERO,
            gross_entry_bps: gross,
            cost_observation_bps: None,
            data_valid: false,
        };
    }

    let filled = norm.sizing_status == "Filled";
    let Some(gross_bps) = gross.filter(|_| filled) else {
        return ResolvedEdge {
            net_bps: Decimal::ZERO,
            gross_entry_bps: gross,
            cost_observation_bps: None,
            data_valid: false,
        };
    };

    match &cost
        .expect("computed executable edge requires resolved cost")
        .outcome
    {
        SimulationOutcome::Completed {
            cost_observation_bps,
            ..
        } => ResolvedEdge {
            net_bps: executable_net_edge_bps(gross_bps, *cost_observation_bps),
            gross_entry_bps: Some(gross_bps),
            cost_observation_bps: Some(*cost_observation_bps),
            data_valid: true,
        },
        SimulationOutcome::Incomplete { .. } => ResolvedEdge {
            net_bps: Decimal::ZERO,
            gross_entry_bps: Some(gross_bps),
            cost_observation_bps: None,
            data_valid: false,
        },
    }
}

fn dec_i64(v: i64) -> Decimal {
    Decimal::from(v)
}

/// Pair × direction × bucket fact feeding stages 30–70.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OpportunityScopeFact {
    pub instrument: CanonicalInstrumentId,
    pub pair_id: PairId,
    pub direction: Direction,
    pub target_bucket: TargetBucketUsd,
    pub facts: ScopeDomainFacts,
}

/// One root raw input's facts for the full 10–70 pipeline.
#[derive(Clone, Debug)]
pub struct RootPipelineInput {
    pub root_ingest_seq: u64,
    pub processor_id: String,
    pub root_raw_segment_hash: [u8; 32],
    pub structural_config_hash: [u8; 32],
    pub venues: Vec<VenueHealthFact>,
    pub books: Vec<BookStateFact>,
    pub scopes: Vec<OpportunityScopeFact>,
    /// Optional activation outbox inserted with stage 70 in the same TX.
    pub activation_outbox: Option<ActivationOutboxInsert>,
}

impl RootPipelineInput {
    pub fn new(root_ingest_seq: u64) -> Self {
        Self {
            root_ingest_seq,
            processor_id: DEFAULT_PROCESSOR_ID.into(),
            root_raw_segment_hash: [0u8; 32],
            structural_config_hash: [0u8; 32],
            venues: Vec::new(),
            books: Vec::new(),
            scopes: Vec::new(),
            activation_outbox: None,
        }
    }
}

/// Zero instrument used for venue-only events.
fn zero_instrument() -> CanonicalInstrumentId {
    CanonicalInstrumentId::from_bytes([0u8; 32])
}

fn venue_pair_proxy(venue_code: &str) -> PairId {
    // Deterministic stand-in so venue-level events still sort by a stable 32-byte key.
    PairId::from_bytes(domain_hash(&[b"venue_scope", venue_code.as_bytes()]))
}

fn draft(
    instrument: CanonicalInstrumentId,
    pair_id: PairId,
    direction: Direction,
    bucket: TargetBucketUsd,
    event_type_code: u16,
    payload: Vec<u8>,
) -> DraftDerivedEvent {
    DraftDerivedEvent {
        instrument,
        pair_id,
        direction,
        target_bucket: bucket,
        event_type_code,
        payload,
        derived_schema_version: DERIVED_SCHEMA_VERSION,
    }
}

fn book_health_strict_usable(health: &str) -> bool {
    health.eq_ignore_ascii_case("Healthy")
}

/// Emit stage 10 drafts (venue health). Order of `facts` must not matter after finalize.
pub fn emit_venue_health(facts: &[VenueHealthFact]) -> Vec<DraftDerivedEvent> {
    facts
        .iter()
        .map(|f| {
            let payload = encode_stage_payload(&VenueHealthPayload {
                schema_version: STAGE_PAYLOAD_SCHEMA_VERSION,
                venue_code: f.venue_code.clone(),
                adapter_health: f.adapter_health.clone(),
                fx_healthy: f.fx_healthy,
                clock_skew_ms: f.clock_skew_ms,
                storage_writable: f.storage_writable,
            });
            draft(
                zero_instrument(),
                venue_pair_proxy(&f.venue_code),
                Direction::SellABuyB,
                TargetBucketUsd::U1k,
                event_type::VENUE_HEALTH,
                payload,
            )
        })
        .collect()
}

/// Emit stage 20 drafts (book state).
pub fn emit_book_state(facts: &[BookStateFact]) -> Vec<DraftDerivedEvent> {
    facts
        .iter()
        .map(|f| {
            let payload = encode_stage_payload(&BookStatePayload {
                schema_version: STAGE_PAYLOAD_SCHEMA_VERSION,
                venue_code: f.venue_code.clone(),
                instrument_hex: hex32(&f.instrument.to_bytes()),
                book_generation: f.book_generation,
                local_version: f.local_version,
                cursor: f.cursor,
                health: f.health.clone(),
                strict_usable: book_health_strict_usable(&f.health),
                has_gap: f.has_gap,
                is_rebuild: f.is_rebuild,
                bid_levels: f.bid_levels,
                ask_levels: f.ask_levels,
                best_bid_usd: f.best_bid_usd,
                best_ask_usd: f.best_ask_usd,
            });
            draft(
                f.instrument,
                venue_pair_proxy(&f.venue_code),
                Direction::SellABuyB,
                TargetBucketUsd::U1k,
                event_type::BOOK_STATE,
                payload,
            )
        })
        .collect()
}

/// Resolved stage-30 sizing used by later stages for one scope.
#[derive(Clone, Debug)]
struct NormResolved {
    sizing_status: String,
    common_canonical_qty: Option<Decimal>,
    sell_vwap_usd: Option<Decimal>,
    buy_vwap_usd: Option<Decimal>,
    risk_notional_usd: Option<Decimal>,
    gross_entry_bps: Option<Decimal>,
    levels_used: bool,
    insufficient_depth: bool,
}

fn resolve_normalization(scope: &OpportunityScopeFact) -> NormResolved {
    #[cfg(test)]
    NORMALIZATION_RESOLUTION_CALLS.with(|calls| calls.set(calls.get() + 1));

    let f = &scope.facts;
    if !f.sell_levels.is_empty() && !f.buy_levels.is_empty() {
        let input = NormalizeInput {
            sell_levels: f
                .sell_levels
                .iter()
                .map(|l| RawVenueLevel {
                    venue_price: l.venue_price,
                    venue_qty: l.venue_qty,
                })
                .collect(),
            buy_levels: f
                .buy_levels
                .iter()
                .map(|l| RawVenueLevel {
                    venue_price: l.venue_price,
                    venue_qty: l.venue_qty,
                })
                .collect(),
            sell_unit: f.sell_unit,
            buy_unit: f.buy_unit,
            sell_contract_size: f.sell_contract_size,
            buy_contract_size: f.buy_contract_size,
            quote_fx_bid: f.quote_fx_bid,
            quote_fx_ask: f.quote_fx_ask,
            common_canonical_lot: f.common_canonical_lot,
            target_bucket_usd: scope.target_bucket.as_decimal(),
        };
        match run_normalization(&input) {
            Ok(norm) => match &norm.sizing {
                SizingOutcome::Filled(b) => NormResolved {
                    sizing_status: "Filled".into(),
                    common_canonical_qty: Some(b.common_canonical_qty),
                    sell_vwap_usd: Some(b.sell_vwap_usd),
                    buy_vwap_usd: Some(b.buy_vwap_usd),
                    risk_notional_usd: Some(b.risk_notional_usd),
                    gross_entry_bps: norm.gross_entry_bps,
                    levels_used: true,
                    insufficient_depth: false,
                },
                SizingOutcome::InsufficientDepth => NormResolved {
                    sizing_status: "InsufficientDepth".into(),
                    common_canonical_qty: None,
                    sell_vwap_usd: None,
                    buy_vwap_usd: None,
                    risk_notional_usd: None,
                    gross_entry_bps: None,
                    levels_used: true,
                    insufficient_depth: true,
                },
                SizingOutcome::TargetBelowMinimumCommonLot => NormResolved {
                    sizing_status: "TargetBelowMinimumCommonLot".into(),
                    common_canonical_qty: None,
                    sell_vwap_usd: None,
                    buy_vwap_usd: None,
                    risk_notional_usd: None,
                    gross_entry_bps: None,
                    levels_used: true,
                    insufficient_depth: true,
                },
                SizingOutcome::NormalizationInvariantViolation(msg) => NormResolved {
                    sizing_status: format!("NormalizationInvariantViolation:{msg}"),
                    common_canonical_qty: None,
                    sell_vwap_usd: None,
                    buy_vwap_usd: None,
                    risk_notional_usd: None,
                    gross_entry_bps: None,
                    levels_used: true,
                    insufficient_depth: true,
                },
            },
            Err(_) => NormResolved {
                sizing_status: "NormalizationError".into(),
                common_canonical_qty: None,
                sell_vwap_usd: None,
                buy_vwap_usd: None,
                risk_notional_usd: None,
                gross_entry_bps: None,
                levels_used: true,
                insufficient_depth: true,
            },
        }
    } else {
        NormResolved {
            sizing_status: f.sizing_status.clone(),
            common_canonical_qty: f.common_canonical_qty,
            sell_vwap_usd: f.sell_vwap_usd,
            buy_vwap_usd: f.buy_vwap_usd,
            risk_notional_usd: f.risk_notional_usd,
            gross_entry_bps: f.gross_entry_bps,
            levels_used: false,
            insufficient_depth: f.sizing_status != "Filled",
        }
    }
}

/// Immutable per-scope pure resolutions shared by production root stages.
#[derive(Clone, Debug)]
struct RootScopeResolved {
    norm: NormResolved,
    cost: ResolvedCost,
    edge: ResolvedEdge,
}

fn resolve_root_scope(scope: &OpportunityScopeFact) -> RootScopeResolved {
    let norm = resolve_normalization(scope);
    let risk_notional = norm
        .risk_notional_usd
        .or(scope.facts.risk_notional_usd)
        .unwrap_or(Decimal::ZERO);
    let cost = resolve_cost(&scope.facts, risk_notional);
    let edge = resolve_executable_edge_with_cost(scope, &norm, Some(&cost));
    RootScopeResolved { norm, cost, edge }
}

/// Emit stage 30 normalization drafts (real sizing/VWAP when levels present).
pub fn emit_normalization(scopes: &[OpportunityScopeFact]) -> Vec<DraftDerivedEvent> {
    let resolved: Vec<_> = scopes.iter().map(resolve_normalization).collect();
    emit_normalization_from_resolved(scopes, &resolved)
}

fn emit_normalization_from_resolved(
    scopes: &[OpportunityScopeFact],
    resolved: &[NormResolved],
) -> Vec<DraftDerivedEvent> {
    debug_assert_eq!(scopes.len(), resolved.len());
    scopes
        .iter()
        .zip(resolved)
        .map(|(scope, norm)| normalization_draft(scope, norm))
        .collect()
}

fn emit_normalization_from_root_resolved(
    scopes: &[OpportunityScopeFact],
    resolved: &[RootScopeResolved],
) -> Vec<DraftDerivedEvent> {
    debug_assert_eq!(scopes.len(), resolved.len());
    scopes
        .iter()
        .zip(resolved)
        .map(|(scope, resolved)| normalization_draft(scope, &resolved.norm))
        .collect()
}

fn normalization_draft(scope: &OpportunityScopeFact, norm: &NormResolved) -> DraftDerivedEvent {
    let f = &scope.facts;
    let payload = encode_stage_payload(&NormalizationPayload {
        schema_version: STAGE_PAYLOAD_SCHEMA_VERSION,
        pair_id_hex: hex32(&scope.pair_id.to_bytes()),
        direction: scope.direction.sort_key(),
        target_bucket_usd: scope.target_bucket.as_u32(),
        common_canonical_lot: f.common_canonical_lot,
        quote_fx_bid: f.quote_fx_bid,
        quote_fx_ask: f.quote_fx_ask,
        sizing_status: norm.sizing_status.clone(),
        common_canonical_qty: norm.common_canonical_qty,
        sell_vwap_usd: norm.sell_vwap_usd,
        buy_vwap_usd: norm.buy_vwap_usd,
        risk_notional_usd: norm.risk_notional_usd,
        gross_entry_bps: norm.gross_entry_bps,
        levels_used: norm.levels_used,
    });
    draft(
        scope.instrument,
        scope.pair_id,
        scope.direction,
        scope.target_bucket,
        event_type::NORMALIZATION,
        payload,
    )
}

/// Resolve stage-40 lifecycle using a **caller-owned** engine (no per-call `new`).
///
/// Lifecycle and strict-state counters must persist across roots for identity continuity.
fn strict_state_markers(
    scopes: &[OpportunityScopeFact],
    counter: &mut StrictStateCounter,
) -> Vec<bool> {
    let mut valid_states = HashSet::new();
    for scope in scopes {
        // Strict market-state validity is a domain fact. It must not be
        // conflated with per-bucket executable-edge/sizing validity.
        if scope.facts.data_valid {
            valid_states.insert(StateId::from_bytes(scope.facts.state_id));
        }
    }

    let mut new_by_state = HashMap::new();
    for state_id in valid_states {
        new_by_state.insert(state_id, counter.record_strict(state_id));
    }
    if !new_by_state.values().any(|is_new| *is_new) {
        counter.timer_tick();
    }

    scopes
        .iter()
        .map(|scope| {
            new_by_state
                .get(&StateId::from_bytes(scope.facts.state_id))
                .copied()
                .unwrap_or(false)
        })
        .collect()
}

fn one_shot_scope_markers(
    scopes: &[OpportunityScopeFact],
    markers: impl IntoIterator<Item = bool>,
) -> Vec<bool> {
    let mut seen = HashSet::new();
    scopes
        .iter()
        .zip(markers)
        .map(|(scope, marker)| {
            let key = (
                scope.pair_id,
                scope.direction,
                scope.target_bucket,
                StateId::from_bytes(scope.facts.state_id),
            );
            marker && seen.insert(key)
        })
        .collect()
}
/// Resolve stage-40 lifecycle using a **caller-owned** engine (no per-call `new`).
///
/// The strict-state marker is computed once per unique data-valid StateId before
/// evaluating any direction/bucket scopes, so a state cannot be counted eight times.
fn resolve_lifecycle(
    engine: &mut LifecycleEngine,
    scope: &OpportunityScopeFact,
    root_ingest_seq: u64,
    norm: &NormResolved,
    is_new_strict_state: bool,
) -> OpportunityPayload {
    let edge = resolve_executable_edge(scope, norm);
    resolve_lifecycle_with_edge(engine, scope, root_ingest_seq, &edge, is_new_strict_state)
}

fn resolve_lifecycle_with_edge(
    engine: &mut LifecycleEngine,
    scope: &OpportunityScopeFact,
    root_ingest_seq: u64,
    edge: &ResolvedEdge,
    is_new_strict_state: bool,
) -> OpportunityPayload {
    let f = &scope.facts;
    let key = OpportunityKey {
        pair_id: scope.pair_id,
        direction: scope.direction,
        target_bucket_usd: scope.target_bucket,
    };
    let state_id = StateId::from_bytes(f.state_id);
    let obs = MarketObservation {
        key,
        net_bps: edge.net_bps,
        state_id,
        ingest_seq: root_ingest_seq,
        report_date_shanghai: f.report_date_shanghai.as_str(),
        session_class: f.session_class,
        cost_model_version: f.cost_model_version.as_str(),
        structural_config_version: f.structural_config_version.as_str(),
        is_new_strict_state,
        data_valid: edge.data_valid,
    };
    let events = engine.on_observation(&obs);
    let transition_emitted = !events.is_empty();
    let lifecycle_transitions = events
        .iter()
        .map(|event| LifecycleTransitionPayload {
            lifecycle_phase: event.phase.as_str().to_string(),
            root_opportunity_id_hex: hex32(event.root_opportunity_id.as_bytes()),
            opportunity_id_hex: hex32(event.opportunity_id.as_bytes()),
            segment_index: event.segment_index,
            segment_open_ingest_seq: event.segment_open_ingest_seq,
            net_bps: event.net_bps,
            boundary_reason: event.boundary_reason.map(|reason| format!("{reason:?}")),
        })
        .collect();
    let (phase, root_hex, opp_hex, segment_index) = if let Some(ev) = events.last() {
        (
            ev.phase.as_str().to_string(),
            Some(hex32(ev.root_opportunity_id.as_bytes())),
            Some(hex32(ev.opportunity_id.as_bytes())),
            ev.segment_index,
        )
    } else if let Some(active) = engine.active_segment(&key) {
        (
            active.phase.as_str().to_string(),
            Some(hex32(active.root_opportunity_id.as_bytes())),
            Some(hex32(active.opportunity_id.as_bytes())),
            active.segment_index,
        )
    } else {
        ("Inactive".into(), None, None, 0u32)
    };
    OpportunityPayload {
        schema_version: STAGE_PAYLOAD_SCHEMA_VERSION,
        pair_id_hex: hex32(&scope.pair_id.to_bytes()),
        direction: scope.direction.sort_key(),
        target_bucket_usd: scope.target_bucket.as_u32(),
        gross_entry_bps: edge.gross_entry_bps,
        net_bps: edge.net_bps,
        lifecycle_phase: phase,
        root_opportunity_id_hex: root_hex,
        opportunity_id_hex: opp_hex,
        segment_index,
        open_threshold_bps: f.open_threshold_bps,
        close_threshold_bps: f.close_threshold_bps,
        data_valid: edge.data_valid,
        state_id_hex: hex32(&f.state_id),
        is_new_strict_state,
        transition_emitted,
        lifecycle_transitions,
    }
}
fn ephemeral_lifecycle_for_scopes(scopes: &[OpportunityScopeFact]) -> LifecycleEngine {
    let thresholds = scopes
        .first()
        .map(|s| LifecycleThresholds {
            open_threshold_bps: s.facts.open_threshold_bps,
            close_threshold_bps: s.facts.close_threshold_bps,
        })
        .unwrap_or_else(|| LifecycleThresholds::from_open(Decimal::from(5), Decimal::ONE));
    let cold = scopes.first().map(|s| s.facts.cold_start).unwrap_or(false);
    LifecycleEngine::new(thresholds, cold)
}

/// Emit stage 40 opportunity drafts (lifecycle IDs + gross/net bps).
///
/// Uses a one-shot engine (single-root helpers/tests). Prefer
/// [`process_root_with_lifecycle`] / [`crate::live::StatefulDerivedEngine`] for multi-root.
pub fn emit_opportunity(scopes: &[OpportunityScopeFact]) -> Vec<DraftDerivedEvent> {
    let mut engine = ephemeral_lifecycle_for_scopes(scopes);
    let mut counter = StrictStateCounter::new();
    emit_opportunity_at_root(scopes, 0, &mut engine, &mut counter)
}

/// Stage 40 with explicit root ingest and **shared** lifecycle state.
pub fn emit_opportunity_at_root(
    scopes: &[OpportunityScopeFact],
    root_ingest_seq: u64,
    engine: &mut LifecycleEngine,
    counter: &mut StrictStateCounter,
) -> Vec<DraftDerivedEvent> {
    let markers = one_shot_scope_markers(scopes, strict_state_markers(scopes, counter));
    scopes
        .iter()
        .zip(markers)
        .map(|(s, is_new_strict_state)| {
            let n = resolve_normalization(s);
            let payload = encode_stage_payload(&resolve_lifecycle(
                engine,
                s,
                root_ingest_seq,
                &n,
                is_new_strict_state,
            ));
            draft(
                s.instrument,
                s.pair_id,
                s.direction,
                s.target_bucket,
                event_type::OPPORTUNITY,
                payload,
            )
        })
        .collect()
}

/// Stage 40 drafts from precomputed opportunity payloads (no second lifecycle pass).
fn emit_opportunity_from_payloads(
    scopes: &[OpportunityScopeFact],
    opps: &[OpportunityPayload],
) -> Vec<DraftDerivedEvent> {
    debug_assert_eq!(scopes.len(), opps.len());
    scopes
        .iter()
        .zip(opps.iter())
        .map(|(s, opp)| {
            draft(
                s.instrument,
                s.pair_id,
                s.direction,
                s.target_bucket,
                event_type::OPPORTUNITY,
                encode_stage_payload(opp),
            )
        })
        .collect()
}

fn resolve_simulation(
    scope: &OpportunityScopeFact,
    root_ingest_seq: u64,
    norm: &NormResolved,
    is_new_strict_state: bool,
    structural: &StructuralSimulationPolicy,
) -> SimulationPayload {
    let risk_notional = norm
        .risk_notional_usd
        .or(scope.facts.risk_notional_usd)
        .unwrap_or(Decimal::ZERO);
    let cost = resolve_cost(&scope.facts, risk_notional);
    resolve_simulation_with_cost(
        scope,
        root_ingest_seq,
        norm,
        is_new_strict_state,
        structural,
        &cost,
    )
}

fn resolve_simulation_with_cost(
    scope: &OpportunityScopeFact,
    root_ingest_seq: u64,
    norm: &NormResolved,
    is_new_strict_state: bool,
    structural: &StructuralSimulationPolicy,
    resolved_cost: &ResolvedCost,
) -> SimulationPayload {
    let f = &scope.facts;
    let state_id = StateId::from_bytes(f.state_id);
    // Data cohort seed from pair/direction/bucket (deterministic, no process time).
    let data_cohort = DataCohortId::from_bytes(domain_hash(&[
        b"stage50_cohort",
        scope.pair_id.as_bytes().as_slice(),
        &[scope.direction.sort_key()],
        &scope.target_bucket.as_u32().to_le_bytes(),
        f.structural_config_version.as_bytes(),
    ]));
    let qty = norm
        .common_canonical_qty
        .or(f.common_canonical_qty)
        .unwrap_or(Decimal::ZERO);
    let sample_order = DomainOrder {
        root_ingest_seq,
        stage_code: StageCode::Simulation.as_u16(),
        derived_subseq: 0,
    };
    let intent = build_sample_intent(
        &data_cohort,
        state_id,
        scope.direction,
        scope.target_bucket,
        qty,
        sample_order,
        structural,
    );
    let sizing_valid = norm.sizing_status == "Filled" && qty > Decimal::ZERO;
    let health_ok = f.data_valid && f.fx_healthy;
    let eligibility = EligibilityFacts {
        sizing_valid,
        health_ok,
        remaining_to_boundary_ms: f.remaining_to_boundary_ms,
        simulation_horizon_ms: structural.simulation_horizon_ms,
        exit_lookup_tolerance_ms: structural.exit_lookup_tolerance_ms,
        sample_id_already_created: !is_new_strict_state,
    };
    let sample_eligible = eligibility.is_calibration_eligible();
    let sample_class = if sample_eligible {
        f.sample_class_hint.clone()
    } else {
        "Ineligible".into()
    };

    let risk_notional = norm
        .risk_notional_usd
        .or(f.risk_notional_usd)
        .unwrap_or(Decimal::ZERO);
    let (
        outcome_tag,
        incomplete_reason,
        cost_observation_bps,
        zero_latency_exec_bps,
        latency_adverse_bps,
        failure_recovery_bps,
        path_flat,
    ) = if !resolved_cost.paths_available {
        let SimulationOutcome::Incomplete { reason } = &resolved_cost.outcome else {
            unreachable!("unavailable paths cannot produce a completed cost")
        };
        (
            "Incomplete".to_string(),
            Some(format!("{reason:?}")),
            None,
            None,
            None,
            None,
            false,
        )
    } else if !sample_eligible {
        (
            "Incomplete".to_string(),
            Some("NotCalibrationEligible".to_string()),
            None,
            None,
            None,
            None,
            false,
        )
    } else {
        match &resolved_cost.outcome {
            SimulationOutcome::Completed {
                cost_observation_bps,
                components,
            } => (
                "Completed".to_string(),
                None,
                Some(*cost_observation_bps),
                Some(components.zero_latency_execution_cost_bps),
                Some(components.latency_adverse_bps),
                Some(components.failure_recovery_bps),
                true,
            ),
            SimulationOutcome::Incomplete { reason } => (
                "Incomplete".to_string(),
                Some(format!("{reason:?}")),
                None,
                None,
                None,
                None,
                resolved_cost.path_flat,
            ),
        }
    };
    SimulationPayload {
        schema_version: STAGE_PAYLOAD_SCHEMA_VERSION,
        pair_id_hex: hex32(&scope.pair_id.to_bytes()),
        direction: scope.direction.sort_key(),
        target_bucket_usd: scope.target_bucket.as_u32(),
        risk_notional_usd: (risk_notional > Decimal::ZERO).then_some(risk_notional),
        sample_id_hex: hex32(intent.sample_id.as_bytes()),
        sample_eligible,
        sample_class,
        outcome: outcome_tag,
        incomplete_reason,
        cost_observation_bps,
        zero_latency_exec_bps,
        latency_adverse_bps,
        failure_recovery_bps,
        path_flat,
        calibration_required_n: f.calibration_required_n,
        entry_asof_mono_ms: f.entry_asof_mono_ms,
        exit_asof_mono_ms: f.exit_asof_mono_ms,
    }
}

fn resolve_simulations<I>(
    scopes: &[OpportunityScopeFact],
    root_ingest_seq: u64,
    structural: &StructuralSimulationPolicy,
    markers: I,
) -> Vec<SimulationPayload>
where
    I: IntoIterator<Item = bool>,
{
    let markers = one_shot_scope_markers(scopes, markers);
    scopes
        .iter()
        .zip(markers)
        .map(|(scope, marker)| {
            let norm = resolve_normalization(scope);
            resolve_simulation(scope, root_ingest_seq, &norm, marker, structural)
        })
        .collect()
}
/// Emit stage 50 simulation drafts (sample eligibility + cost observation).
pub fn emit_simulation(scopes: &[OpportunityScopeFact]) -> Vec<DraftDerivedEvent> {
    emit_simulation_at_root(scopes, 0)
}

/// Stage 50 with explicit root for sample_order.
pub fn emit_simulation_at_root(
    scopes: &[OpportunityScopeFact],
    root_ingest_seq: u64,
) -> Vec<DraftDerivedEvent> {
    let mut counter = StrictStateCounter::new();
    let markers = strict_state_markers(scopes, &mut counter);
    let structural = StructuralSimulationPolicy::production();
    let simulations = resolve_simulations(scopes, root_ingest_seq, &structural, markers);

    emit_simulation_from_payloads(scopes, &simulations)
}

fn emit_simulation_from_payloads(
    scopes: &[OpportunityScopeFact],
    simulations: &[SimulationPayload],
) -> Vec<DraftDerivedEvent> {
    debug_assert_eq!(scopes.len(), simulations.len());
    scopes
        .iter()
        .zip(simulations)
        .map(|(scope, simulation)| {
            draft(
                scope.instrument,
                scope.pair_id,
                scope.direction,
                scope.target_bucket,
                event_type::SIMULATION,
                encode_stage_payload(simulation),
            )
        })
        .collect()
}
fn resolve_risk(scope: &OpportunityScopeFact, norm: &NormResolved) -> RiskPayload {
    let edge = resolve_executable_edge(scope, norm);
    resolve_risk_with_edge(scope, norm, &edge)
}

fn resolve_risk_with_edge(
    scope: &OpportunityScopeFact,
    norm: &NormResolved,
    edge: &ResolvedEdge,
) -> RiskPayload {
    #[cfg(test)]
    RISK_RESOLUTION_CALLS.with(|calls| calls.set(calls.get() + 1));

    let f = &scope.facts;
    let risk_notional = norm
        .risk_notional_usd
        .or(f.risk_notional_usd)
        .unwrap_or(Decimal::ZERO);
    if !edge.data_valid {
        return RiskPayload {
            schema_version: STAGE_PAYLOAD_SCHEMA_VERSION,
            pair_id_hex: hex32(&scope.pair_id.to_bytes()),
            direction: scope.direction.sort_key(),
            target_bucket_usd: scope.target_bucket.as_u32(),
            decision: "Reject".into(),
            reject_reason: Some("ExecutableEdgeUnavailable".into()),
            net_edge_bps: Decimal::ZERO,
            risk_notional_usd: risk_notional,
            min_net_edge_bps: f.min_net_edge_bps,
        };
    }

    let mut limits = RiskLimits::production();
    // Allow fixture scopes to inject an evaluation minimum without changing defaults globally.
    limits.min_net_edge_bps = f.min_net_edge_bps;
    let gate = RiskGate::new(limits);
    let input = RiskCheckInput {
        domain_order: DomainOrder {
            root_ingest_seq: 0,
            stage_code: StageCode::Risk.as_u16(),
            derived_subseq: 0,
        },
        pair_id: Some(scope.pair_id),
        venue_a: f.venue_a.clone(),
        venue_b: f.venue_b.clone(),
        ticker: f.ticker.clone(),
        venue_a_allowed: f.venue_a_allowed,
        venue_b_allowed: f.venue_b_allowed,
        ticker_allowed: f.ticker_allowed,
        pair_allowed: f.pair_allowed,
        book_a_health: f.book_a_health,
        book_b_health: f.book_b_health,
        has_sequence_gap_a: f.has_sequence_gap_a,
        has_sequence_gap_b: f.has_sequence_gap_b,
        source_time_known_a: f.source_time_known_a,
        source_time_known_b: f.source_time_known_b,
        fx_healthy: f.fx_healthy,
        risk_notional_usd: risk_notional,
        insufficient_depth: norm.insufficient_depth,
        net_edge_bps: edge.net_bps,
        unhedgeable_lot: norm.sizing_status.contains("Unhedgeable")
            || norm.sizing_status.contains("NormalizationInvariant"),
        normalization_invariant_violation: norm
            .sizing_status
            .starts_with("NormalizationInvariantViolation"),
        current_leg_exposure_usd: Decimal::ZERO,
        current_leg_exposure_ms: 0,
        second_leg_reject: false,
        price_protection_failed: false,
    };
    let decision = gate.check(&input);
    let (decision_tag, reject_reason) = match decision {
        GateDecision::Allow => ("Allow".to_string(), None),
        GateDecision::Reject { reason } => ("Reject".to_string(), Some(format!("{reason:?}"))),
    };
    RiskPayload {
        schema_version: STAGE_PAYLOAD_SCHEMA_VERSION,
        pair_id_hex: hex32(&scope.pair_id.to_bytes()),
        direction: scope.direction.sort_key(),
        target_bucket_usd: scope.target_bucket.as_u32(),
        decision: decision_tag,
        reject_reason,
        net_edge_bps: edge.net_bps,
        risk_notional_usd: risk_notional,
        min_net_edge_bps: f.min_net_edge_bps,
    }
}

/// Emit stage 60 risk drafts (RiskGate Allow/Reject only).
pub fn emit_risk(scopes: &[OpportunityScopeFact]) -> Vec<DraftDerivedEvent> {
    let risks: Vec<_> = scopes
        .iter()
        .map(|scope| {
            let norm = resolve_normalization(scope);
            resolve_risk(scope, &norm)
        })
        .collect();
    emit_risk_from_payloads(scopes, &risks)
}

fn emit_risk_from_payloads(
    scopes: &[OpportunityScopeFact],
    risks: &[RiskPayload],
) -> Vec<DraftDerivedEvent> {
    debug_assert_eq!(scopes.len(), risks.len());
    scopes
        .iter()
        .zip(risks)
        .map(|(s, risk)| {
            let payload = encode_stage_payload(risk);
            draft(
                s.instrument,
                s.pair_id,
                s.direction,
                s.target_bucket,
                event_type::RISK,
                payload,
            )
        })
        .collect()
}

/// Emit stage 70 reporting drafts (projection + coverage/activation hooks).
///
/// One-shot helper: ephemeral lifecycle (must not be used for multi-root identity).
pub fn emit_reporting(scopes: &[OpportunityScopeFact]) -> Vec<DraftDerivedEvent> {
    let mut engine = ephemeral_lifecycle_for_scopes(scopes);
    let mut counter = StrictStateCounter::new();
    let markers = one_shot_scope_markers(scopes, strict_state_markers(scopes, &mut counter));
    let opps: Vec<_> = scopes
        .iter()
        .zip(markers)
        .map(|(scope, marker)| {
            let norm = resolve_normalization(scope);
            resolve_lifecycle(&mut engine, scope, 0, &norm, marker)
        })
        .collect();
    emit_reporting_with_activation(scopes, 0, false, &opps)
}

/// Stage 70 with root + whether an activation outbox is attached on this root.
///
/// `opps` must be the **same** opportunity payloads used for stage 40 (no re-run of lifecycle).
pub fn emit_reporting_with_activation(
    scopes: &[OpportunityScopeFact],
    root_ingest_seq: u64,
    activation_outbox_attached: bool,
    opps: &[OpportunityPayload],
) -> Vec<DraftDerivedEvent> {
    let structural = StructuralSimulationPolicy::production();
    let simulations = resolve_simulations(
        scopes,
        root_ingest_seq,
        &structural,
        opps.iter().map(|opp| opp.is_new_strict_state),
    );
    emit_reporting_from_payloads(scopes, activation_outbox_attached, opps, &simulations)
}

fn emit_reporting_from_payloads(
    scopes: &[OpportunityScopeFact],
    activation_outbox_attached: bool,
    opps: &[OpportunityPayload],
    simulations: &[SimulationPayload],
) -> Vec<DraftDerivedEvent> {
    let risks: Vec<_> = scopes
        .iter()
        .map(|scope| {
            let norm = resolve_normalization(scope);
            resolve_risk(scope, &norm)
        })
        .collect();
    emit_reporting_from_resolved_payloads(
        scopes,
        activation_outbox_attached,
        opps,
        simulations,
        &risks,
    )
}

fn emit_reporting_from_resolved_payloads(
    scopes: &[OpportunityScopeFact],
    activation_outbox_attached: bool,
    opps: &[OpportunityPayload],
    simulations: &[SimulationPayload],
    risks: &[RiskPayload],
) -> Vec<DraftDerivedEvent> {
    debug_assert_eq!(scopes.len(), opps.len());
    debug_assert_eq!(scopes.len(), simulations.len());
    debug_assert_eq!(scopes.len(), risks.len());
    scopes
        .iter()
        .zip(opps)
        .zip(simulations)
        .zip(risks)
        .map(|(((scope, opp), simulation), risk)| {
            // Prefer stage-40 resolved net (executable edge), not caller injection.
            let payload = encode_stage_payload(&ReportingPayload {
                schema_version: STAGE_PAYLOAD_SCHEMA_VERSION,
                pair_id_hex: hex32(&scope.pair_id.to_bytes()),
                direction: scope.direction.sort_key(),
                target_bucket_usd: scope.target_bucket.as_u32(),
                lifecycle_phase: opp.lifecycle_phase.clone(),
                net_bps: opp.net_bps,
                gross_entry_bps: opp.gross_entry_bps,
                simulation_outcome: simulation.outcome.clone(),
                cost_observation_bps: simulation.cost_observation_bps,
                risk_decision: risk.decision.clone(),
                coverage_included: scope.facts.coverage_included,
                activation_outbox_attached,
                sample_id_hex: Some(simulation.sample_id_hex.clone()),
                root_opportunity_id_hex: opp.root_opportunity_id_hex.clone(),
                opportunity_id_hex: opp.opportunity_id_hex.clone(),
                segment_index: opp.segment_index,
                is_new_strict_state: opp.is_new_strict_state,
                transition_emitted: opp.transition_emitted,
            });
            draft(
                scope.instrument,
                scope.pair_id,
                scope.direction,
                scope.target_bucket,
                event_type::REPORTING,
                payload,
            )
        })
        .collect()
}
// ---------------------------------------------------------------------------
// Schedule noise (thread-schedule independence)
// ---------------------------------------------------------------------------

/// Optional shuffle of draft collection order (simulates actor scheduling).
///
/// Finalization always re-sorts by the v4 tuple, so semantic domain_order is
/// independent of this noise.
#[derive(Clone, Copy, Debug, Default)]
pub enum ScheduleNoise {
    /// Preserve emit order (still sorted on finalize).
    #[default]
    None,
    /// Deterministic Fisher-Yates with `seed` before finalize.
    Shuffle { seed: u64 },
}

/// Deterministic LCG + Fisher-Yates (no `rand` dependency).
pub fn shuffle_with_seed<T>(items: &mut [T], seed: u64) {
    if items.len() < 2 {
        return;
    }
    let mut state = seed | 1; // avoid zero period
    for i in (1..items.len()).rev() {
        // Numerical Recipes LCG
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
        let j = (state as usize) % (i + 1);
        items.swap(i, j);
    }
}

fn apply_noise(drafts: &mut [DraftDerivedEvent], noise: ScheduleNoise) {
    if let ScheduleNoise::Shuffle { seed } = noise {
        shuffle_with_seed(drafts, seed);
    }
}

// ---------------------------------------------------------------------------
// Pipeline runner
// ---------------------------------------------------------------------------

/// Run stages 10–70 with a **caller-owned** lifecycle engine and strict-state counter.
///
/// Lifecycle is evaluated **once** per scope per root (shared between stages 40 and 70).
pub fn process_root_with_lifecycle(
    input: &RootPipelineInput,
    noise: ScheduleNoise,
    structural: &StructuralSimulationPolicy,
    lifecycle: &mut LifecycleEngine,
    strict_states: &mut StrictStateCounter,
) -> Vec<FinalizedStageBatch> {
    let root = input.root_ingest_seq;
    let proc = input.processor_id.as_str();
    let raw_h = input.root_raw_segment_hash;
    let cfg_h = input.structural_config_hash;
    let activation_attached = input.activation_outbox.is_some();

    // Compute each unique data-valid strict state once, then share its marker
    // across every direction/bucket scope for that market state.
    let markers = one_shot_scope_markers(
        &input.scopes,
        strict_state_markers(&input.scopes, strict_states),
    );
    let resolved_scopes: Vec<RootScopeResolved> =
        input.scopes.iter().map(resolve_root_scope).collect();
    let opp_payloads: Vec<OpportunityPayload> = input
        .scopes
        .iter()
        .zip(&resolved_scopes)
        .zip(markers)
        .map(|((scope, resolved), marker)| {
            resolve_lifecycle_with_edge(lifecycle, scope, root, &resolved.edge, marker)
        })
        .collect();
    let simulation_payloads: Vec<_> = input
        .scopes
        .iter()
        .zip(&resolved_scopes)
        .zip(&opp_payloads)
        .map(|((scope, resolved), opp)| {
            resolve_simulation_with_cost(
                scope,
                root,
                &resolved.norm,
                opp.is_new_strict_state,
                structural,
                &resolved.cost,
            )
        })
        .collect();
    let risk_payloads: Vec<_> = input
        .scopes
        .iter()
        .zip(&resolved_scopes)
        .map(|(scope, resolved)| resolve_risk_with_edge(scope, &resolved.norm, &resolved.edge))
        .collect();
    let stage_emitters: [(StageCode, Vec<DraftDerivedEvent>); 7] = [
        (StageCode::VenueHealth, emit_venue_health(&input.venues)),
        (StageCode::BookState, emit_book_state(&input.books)),
        (
            StageCode::Normalization,
            emit_normalization_from_root_resolved(&input.scopes, &resolved_scopes),
        ),
        (
            StageCode::Opportunity,
            emit_opportunity_from_payloads(&input.scopes, &opp_payloads),
        ),
        (
            StageCode::Simulation,
            emit_simulation_from_payloads(&input.scopes, &simulation_payloads),
        ),
        (
            StageCode::Risk,
            emit_risk_from_payloads(&input.scopes, &risk_payloads),
        ),
        (
            StageCode::Reporting,
            emit_reporting_from_resolved_payloads(
                &input.scopes,
                activation_attached,
                &opp_payloads,
                &simulation_payloads,
                &risk_payloads,
            ),
        ),
    ];

    // Noise only hits within-stage draft order (the thread-schedule dimension
    // that must not affect domain_order). Stages still run 10..70 in order.
    let mut batches = Vec::with_capacity(7);
    for (stage, mut drafts) in stage_emitters {
        let stage_noise = match noise {
            ScheduleNoise::None => ScheduleNoise::None,
            ScheduleNoise::Shuffle { seed } => ScheduleNoise::Shuffle {
                seed: seed
                    .wrapping_mul(0x9E37_79B9_7F4A_7C15)
                    .wrapping_add(stage.as_u16() as u64),
            },
        };
        apply_noise(&mut drafts, stage_noise);

        let outbox = if stage == StageCode::Reporting {
            input.activation_outbox.clone()
        } else {
            None
        };

        batches.push(finalize_stage_batch(
            root, stage, drafts, proc, raw_h, cfg_h, outbox,
        ));
    }
    batches
}

/// Test oracle retaining the pre-N23 orchestration and its repeated pure
/// resolutions. Keeping formulas in the production helpers makes this a
/// semantic comparison of orchestration only.
#[cfg(test)]
fn uncached_process_root_reference(
    input: &RootPipelineInput,
    noise: ScheduleNoise,
    structural: &StructuralSimulationPolicy,
    lifecycle: &mut LifecycleEngine,
    strict_states: &mut StrictStateCounter,
) -> Vec<FinalizedStageBatch> {
    let root = input.root_ingest_seq;
    let proc = input.processor_id.as_str();
    let raw_h = input.root_raw_segment_hash;
    let cfg_h = input.structural_config_hash;
    let activation_attached = input.activation_outbox.is_some();

    let markers = one_shot_scope_markers(
        &input.scopes,
        strict_state_markers(&input.scopes, strict_states),
    );
    let opp_payloads: Vec<OpportunityPayload> = input
        .scopes
        .iter()
        .zip(markers)
        .map(|(scope, marker)| {
            let norm = resolve_normalization(scope);
            resolve_lifecycle(lifecycle, scope, root, &norm, marker)
        })
        .collect();
    let simulation_payloads = resolve_simulations(
        &input.scopes,
        root,
        structural,
        opp_payloads.iter().map(|opp| opp.is_new_strict_state),
    );
    let stage_emitters: [(StageCode, Vec<DraftDerivedEvent>); 7] = [
        (StageCode::VenueHealth, emit_venue_health(&input.venues)),
        (StageCode::BookState, emit_book_state(&input.books)),
        (StageCode::Normalization, emit_normalization(&input.scopes)),
        (
            StageCode::Opportunity,
            emit_opportunity_from_payloads(&input.scopes, &opp_payloads),
        ),
        (
            StageCode::Simulation,
            emit_simulation_from_payloads(&input.scopes, &simulation_payloads),
        ),
        (StageCode::Risk, emit_risk(&input.scopes)),
        (
            StageCode::Reporting,
            emit_reporting_from_payloads(
                &input.scopes,
                activation_attached,
                &opp_payloads,
                &simulation_payloads,
            ),
        ),
    ];

    let mut batches = Vec::with_capacity(7);
    for (stage, mut drafts) in stage_emitters {
        let stage_noise = match noise {
            ScheduleNoise::None => ScheduleNoise::None,
            ScheduleNoise::Shuffle { seed } => ScheduleNoise::Shuffle {
                seed: seed
                    .wrapping_mul(0x9E37_79B9_7F4A_7C15)
                    .wrapping_add(stage.as_u16() as u64),
            },
        };
        apply_noise(&mut drafts, stage_noise);

        let outbox = if stage == StageCode::Reporting {
            input.activation_outbox.clone()
        } else {
            None
        };

        batches.push(finalize_stage_batch(
            root, stage, drafts, proc, raw_h, cfg_h, outbox,
        ));
    }
    batches
}

/// Thin 10-70 orchestrator. Stage reducers are pure; only the sequencer persists.
///
/// For multi-root lifecycle identity use [`crate::live::StatefulDerivedEngine`].
#[derive(Clone, Debug, Default)]
pub struct DerivedPipeline;

impl DerivedPipeline {
    pub fn new() -> Self {
        Self
    }

    /// Run stages 10-70 for one root input. Draft collection may be shuffled by
    /// `noise`; ordered batches and domain_order remain deterministic.
    ///
    /// Uses an ephemeral lifecycle engine (one-shot root). Online / multi-root
    /// paths must use [`crate::live::StatefulDerivedEngine`].
    pub fn process_root(
        &self,
        input: &RootPipelineInput,
        noise: ScheduleNoise,
    ) -> Vec<FinalizedStageBatch> {
        let mut lifecycle = ephemeral_lifecycle_for_scopes(&input.scopes);
        let mut strict_states = StrictStateCounter::new();
        let structural = StructuralSimulationPolicy::production();
        process_root_with_lifecycle(
            input,
            noise,
            &structural,
            &mut lifecycle,
            &mut strict_states,
        )
    }

    /// Process root then commit every stage batch via the sequencer only.
    pub fn process_and_commit(
        &self,
        sequencer: &DerivedEventSequencer,
        input: &RootPipelineInput,
        noise: ScheduleNoise,
    ) -> StagesResult<Vec<FinalizedStageBatch>> {
        let batches = self.process_root(input, noise);
        sequencer.commit_pipeline(&batches)?;
        Ok(batches)
    }
}

// ---------------------------------------------------------------------------
// DerivedEventSequencer -- sole persistence entry point
// ---------------------------------------------------------------------------

/// Sole writer of derived events. Processors/actors must not touch `DerivedStore`
/// directly for stage batches.
pub struct DerivedEventSequencer {
    store: DerivedStore,
}

impl DerivedEventSequencer {
    /// Open or create the derived SQLite store.
    pub fn open(path: &std::path::Path) -> StorageResult<Self> {
        Ok(Self {
            store: DerivedStore::open(path)?,
        })
    }

    /// Borrow the underlying store (reads / tests only).
    pub fn store(&self) -> &DerivedStore {
        &self.store
    }

    /// Commit one fully-built stage batch (events + manifest + checkpoint [+ outbox]).
    pub fn commit(&self, batch: &FinalizedStageBatch) -> StorageResult<CommitResult> {
        debug_assert!(
            batch.stage_complete,
            "DerivedEventSequencer refuses incomplete batches"
        );
        self.store.commit_batch(batch.to_commit())
    }

    /// Commit every stage batch for a root, in stage order.
    pub fn commit_pipeline(
        &self,
        batches: &[FinalizedStageBatch],
    ) -> StagesResult<Vec<CommitResult>> {
        if let Some(batch) = batches.iter().find(|batch| !batch.stage_complete) {
            return Err(StagesError::DeterminismViolation {
                root: batch.root_ingest_seq,
                stage: batch.stage_code,
            });
        }
        let commits: Vec<DerivedBatchCommit> =
            batches.iter().map(FinalizedStageBatch::to_commit).collect();
        match self.store.commit_pipeline(&commits)? {
            PipelineCommitOutcome::Committed(results) => Ok(results),
            PipelineCommitOutcome::DeterminismViolation { stage_code } => {
                Err(StagesError::DeterminismViolation {
                    root: batches
                        .first()
                        .map(|batch| batch.root_ingest_seq)
                        .unwrap_or(0),
                    stage: stage_code,
                })
            }
        }
    }
}

#[cfg(test)]
mod unit_tests {
    use super::*;
    use crate::payloads::{decode_stage_payload, is_legacy_label_placeholder, OpportunityPayload};
    use core_domain::ids::VenueId;
    use simulation::IncompleteReason;

    fn scope(
        inst: &str,
        va: &str,
        vb: &str,
        dir: Direction,
        bucket: TargetBucketUsd,
        net_bps: i64,
    ) -> OpportunityScopeFact {
        let instrument = CanonicalInstrumentId::from_str(inst);
        let ticker = inst.rsplit(':').next().unwrap_or("TICK");
        OpportunityScopeFact {
            instrument,
            pair_id: PairId::new(instrument, VenueId::from_str(va), VenueId::from_str(vb)),
            direction: dir,
            target_bucket: bucket,
            facts: ScopeDomainFacts::synthetic(va, vb, ticker, net_bps),
        }
    }

    #[test]
    fn live_constructor_starts_without_fixture_outputs_or_simulation_paths() {
        let facts = ScopeDomainFacts::live(
            "hyperliquid_xyz",
            "lighter_standard",
            "NVDA",
            "2026-07-27",
            SessionClass::PreMarket,
            "fee-live-v3",
            "struct-live-v9",
            42_000,
            17_000,
        );

        assert_eq!(facts.report_date_shanghai, "2026-07-27");
        assert_eq!(facts.session_class, SessionClass::PreMarket);
        assert_eq!(facts.cost_model_version, "fee-live-v3");
        assert_eq!(facts.structural_config_version, "struct-live-v9");
        assert_eq!(facts.entry_asof_mono_ms, 42_000);
        assert_eq!(facts.remaining_to_boundary_ms, 17_000);
        assert_eq!(facts.exit_asof_mono_ms, 0);
        assert_eq!(
            facts.simulation_paths,
            ScopeSimulationPaths::Unavailable(IncompleteReason::MissingExitState)
        );
        assert!(!facts.inject_net_bps);
        assert_eq!(facts.net_bps, Decimal::ZERO);
        assert!(!facts.data_valid);
        assert_ne!(facts.sizing_status, "Filled");
        assert_eq!(facts.common_canonical_qty, None);
        assert_eq!(facts.sell_vwap_usd, None);
        assert_eq!(facts.buy_vwap_usd, None);
        assert_eq!(facts.risk_notional_usd, None);
        assert_eq!(facts.gross_entry_bps, None);
    }

    #[test]
    fn synthetic_constructor_keeps_explicit_available_paths_and_formula() {
        let facts = ScopeDomainFacts::synthetic("hyperliquid_xyz", "lighter_standard", "NVDA", 12);
        let ScopeSimulationPaths::Available {
            zero,
            delayed,
            failures,
        } = &facts.simulation_paths
        else {
            panic!("synthetic fixtures must carry explicit simulation paths");
        };

        assert_eq!(
            observe_cost(zero, delayed, failures, Decimal::from(1_000)),
            SimulationOutcome::Completed {
                cost_observation_bps: Decimal::new(275, 1),
                components: simulation::CostComponents {
                    zero_latency_execution_cost_bps: Decimal::new(75, 1),
                    latency_adverse_bps: Decimal::from(10),
                    failure_recovery_bps: Decimal::from(10),
                },
            }
        );
    }

    #[test]
    fn v4_sort_sell_a_before_sell_b_and_bucket_order() {
        let s_b_5k = scope(
            "equity:US:NVDA",
            "hyperliquid_xyz",
            "lighter_standard",
            Direction::SellBBuyA,
            TargetBucketUsd::U5k,
            10,
        );
        let s_a_1k = scope(
            "equity:US:NVDA",
            "hyperliquid_xyz",
            "lighter_standard",
            Direction::SellABuyB,
            TargetBucketUsd::U1k,
            10,
        );
        let s_a_50k = scope(
            "equity:US:NVDA",
            "hyperliquid_xyz",
            "lighter_standard",
            Direction::SellABuyB,
            TargetBucketUsd::U50k,
            10,
        );

        let mut drafts = emit_opportunity(&[s_b_5k, s_a_50k, s_a_1k]);
        // reverse emit order
        drafts.reverse();
        let batch = finalize_stage_batch(
            42,
            StageCode::Opportunity,
            drafts,
            DEFAULT_PROCESSOR_ID,
            [1u8; 32],
            [2u8; 32],
            None,
        );

        assert_eq!(batch.events.len(), 3);
        assert_eq!(batch.events[0].domain_order.derived_subseq, 0);
        assert_eq!(batch.events[1].domain_order.derived_subseq, 1);
        assert_eq!(batch.events[2].domain_order.derived_subseq, 2);

        // SellA@1k < SellA@50k < SellB@5k (direction then bucket)
        let decoded: Vec<OpportunityPayload> = batch
            .events
            .iter()
            .map(|e| {
                assert!(!is_legacy_label_placeholder(&e.payload));
                decode_stage_payload(&e.payload).expect("opp payload")
            })
            .collect();
        assert_eq!(decoded[0].direction, Direction::SellABuyB.sort_key());
        assert_eq!(decoded[0].target_bucket_usd, 1000);
        assert_eq!(decoded[1].target_bucket_usd, 50_000);
        assert_eq!(decoded[2].direction, Direction::SellBBuyA.sort_key());
    }

    #[test]
    fn zero_event_batch_is_complete_with_hash() {
        let batch = finalize_stage_batch(
            7,
            StageCode::Simulation,
            vec![],
            DEFAULT_PROCESSOR_ID,
            [0u8; 32],
            [0u8; 32],
            None,
        );
        assert!(batch.stage_complete);
        assert!(batch.events.is_empty());
        assert_eq!(
            batch.ordered_batch_hash,
            compute_ordered_batch_hash(7, 50, &[], DERIVED_SCHEMA_VERSION)
        );
    }

    fn computed_scope(
        direction: Direction,
        target_bucket: TargetBucketUsd,
    ) -> OpportunityScopeFact {
        let mut scope = scope(
            "equity:US:NVDA",
            "hyperliquid_xyz",
            "lighter_standard",
            direction,
            target_bucket,
            999,
        );
        scope.facts.inject_net_bps = false;
        scope.facts.sell_levels = vec![ScopeLevelFact {
            venue_price: Decimal::new(10_050, 2),
            venue_qty: Decimal::from(1_000),
        }];
        scope.facts.buy_levels = vec![ScopeLevelFact {
            venue_price: Decimal::from(100),
            venue_qty: Decimal::from(1_000),
        }];
        scope
    }

    fn eight_computed_scopes() -> Vec<OpportunityScopeFact> {
        [Direction::SellABuyB, Direction::SellBBuyA]
            .into_iter()
            .flat_map(|direction| {
                [
                    TargetBucketUsd::U1k,
                    TargetBucketUsd::U5k,
                    TargetBucketUsd::U10k,
                    TargetBucketUsd::U50k,
                ]
                .into_iter()
                .map(move |bucket| computed_scope(direction, bucket))
            })
            .collect()
    }

    #[test]
    fn production_root_resolves_each_scope_once() {
        let mut input = RootPipelineInput::new(91);
        input.scopes = eight_computed_scopes();

        reset_resolution_call_counts();
        let batches = DerivedPipeline::new().process_root(&input, ScheduleNoise::None);

        assert_eq!(batches.len(), STAGE_ORDER.len());
        assert_eq!(
            resolution_call_counts(),
            ResolutionCallCounts {
                normalization: input.scopes.len(),
                cost: input.scopes.len(),
                risk: input.scopes.len(),
            }
        );
    }

    #[test]
    fn cached_root_matches_uncached_reference_across_two_roots() {
        let mut first = RootPipelineInput::new(101);
        first.root_raw_segment_hash = [0x11; 32];
        first.structural_config_hash = [0x22; 32];
        first.scopes = eight_computed_scopes();
        first.activation_outbox = Some(ActivationOutboxInsert {
            activation_request_id: vec![0x33; 32],
            cost_model_payload: b"n23-equivalence".to_vec(),
            cost_model_payload_hash: [0x44; 32],
            created_utc_ns: 1_700_000_000_000_000_000,
        });
        let mut second = first.clone();
        second.root_ingest_seq = 102;
        second.root_raw_segment_hash = [0x55; 32];

        let structural = StructuralSimulationPolicy::production();
        let mut cached_lifecycle = ephemeral_lifecycle_for_scopes(&first.scopes);
        let mut cached_strict_states = StrictStateCounter::new();
        let mut reference_lifecycle = ephemeral_lifecycle_for_scopes(&first.scopes);
        let mut reference_strict_states = StrictStateCounter::new();
        let noise = ScheduleNoise::Shuffle { seed: 73 };

        for input in [&first, &second] {
            let cached = process_root_with_lifecycle(
                input,
                noise,
                &structural,
                &mut cached_lifecycle,
                &mut cached_strict_states,
            );
            let reference = uncached_process_root_reference(
                input,
                noise,
                &structural,
                &mut reference_lifecycle,
                &mut reference_strict_states,
            );

            assert_eq!(
                cached, reference,
                "cached root must preserve all seven payloads, hashes, domain orders, \
                 checkpoints, outbox, lifecycle markers, and decisions at root {}",
                input.root_ingest_seq
            );
        }
    }

    #[test]
    fn stage_order_is_fixed_10_to_70() {
        assert_eq!(
            STAGE_ORDER.map(|s| s.as_u16()),
            [10, 20, 30, 40, 50, 60, 70]
        );
    }
}
