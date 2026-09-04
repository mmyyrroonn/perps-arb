use crate::{
    Direction, FxPair, FxValuationEvidence, Health, Level, MonotonicNs, ReferenceMode, ScopeKey,
    StablecoinUsdMode, StateVersion, Ticker, Venue,
};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};
use thiserror::Error;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LedgerFatal {
    pub message: String,
}

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum LedgerError {
    #[error("paper ledger is fatal: {0:?}")]
    Fatal(LedgerFatal),
    #[error("paper mutex is already held for {ticker:?} on {venue:?}")]
    MutexConflict { ticker: Ticker, venue: Venue },
    #[error("insufficient capital on {venue:?}: available={available}, required={required}")]
    InsufficientCapital {
        venue: Venue,
        available: Decimal,
        required: Decimal,
    },
    #[error("invalid ledger mutation: {0}")]
    Validation(String),
    #[error("referenced ledger entity does not exist: {0}")]
    NotFound(String),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LedgerMutationOutcome {
    Committed,
    AlreadyCommitted,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunSpec {
    pub run_id: String,
    pub started_at_ms: i64,
    pub config_json: String,
    pub config_hash: String,
    pub fee_version: String,
    pub latency_model_version: String,
    pub reference_model_version: String,
    pub stablecoin_usd_mode: StablecoinUsdMode,
    pub effective_model_label: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u8)]
pub enum Side {
    Buy = 0,
    Sell = 1,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u8)]
pub enum IntentKind {
    Open = 0,
    Close = 1,
    Recovery = 2,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExecutionAttemptOutcome {
    Filled,
    LimitFokRejected,
    MarketFokRejected,
    BookUnavailable,
    ContinuityUnavailable,
    FxUnavailable,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum ExecutionAttemptFxState {
    Evaluated { evidence: FxValuationEvidence },
    NotEvaluatedBeforeGate { pair: FxPair },
    Unavailable { pair: FxPair },
}

impl ExecutionAttemptFxState {
    pub fn pair(&self) -> FxPair {
        match self {
            Self::Evaluated { evidence } => evidence.pair(),
            Self::NotEvaluatedBeforeGate { pair } | Self::Unavailable { pair } => *pair,
        }
    }

    pub fn evaluated(&self) -> Option<&FxValuationEvidence> {
        match self {
            Self::Evaluated { evidence } => Some(evidence),
            Self::NotEvaluatedBeforeGate { .. } | Self::Unavailable { .. } => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum ExecutionBookState {
    Unavailable,
    ContinuityUnavailable { health: Health },
    Eligible { health: Health },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionAttemptEvidence {
    pub attempt_id: String,
    pub intent_id: String,
    pub trade_id: String,
    pub kind: IntentKind,
    pub venue: Venue,
    pub side: Side,
    pub deadline_monotonic_ns: u64,
    pub book_state: ExecutionBookState,
    pub book_generation: Option<u64>,
    pub book_version: Option<u64>,
    pub book_cursor: Option<u64>,
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
    pub requested_quantity: Decimal,
    pub limit_price_native: Option<Decimal>,
    pub consumed_levels: Vec<Level>,
    pub vwap_native: Option<Decimal>,
    pub worst_price_native: Option<Decimal>,
    pub stablecoin_usd_mode: StablecoinUsdMode,
    pub fx: ExecutionAttemptFxState,
    pub outcome: ExecutionAttemptOutcome,
    pub grvt_bundle_ids: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IntentRecord {
    pub intent_id: String,
    pub leg_id: String,
    pub venue: Venue,
    pub side: Side,
    pub kind: IntentKind,
    pub quantity: Decimal,
    pub t0_monotonic_ns: u64,
    pub deadline_monotonic_ns: u64,
    pub configured_latency_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct EntryDecisionLegEvidence {
    pub intent_id: String,
    pub venue: Venue,
    pub side: Side,
    pub quantity: Decimal,
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
    pub book_health: Health,
    pub book_generation: Option<u64>,
    pub book_version: u64,
    pub book_cursor: Option<u64>,
    pub book_source_time_ns: Option<u64>,
    pub book_source_utc_ns: Option<i128>,
    pub book_admission_time_ns: Option<u64>,
    pub quote_asset: String,
    pub lot_size: Decimal,
    pub min_quantity: Decimal,
    pub min_notional_usd: Decimal,
    pub fx_evidence: FxValuationEvidence,
    pub vwap_native: Decimal,
    pub vwap_usd: Decimal,
    pub notional_native: Decimal,
    pub notional_usd: Decimal,
    pub worst_price_native: Decimal,
    pub limit_price_native: Decimal,
}

#[derive(Deserialize)]
struct EntryDecisionLegCommonDto {
    intent_id: String,
    venue: Venue,
    side: Side,
    quantity: Decimal,
    bids: Vec<Level>,
    asks: Vec<Level>,
    book_health: Health,
    book_generation: Option<u64>,
    book_version: u64,
    book_cursor: Option<u64>,
    book_source_time_ns: Option<u64>,
    book_source_utc_ns: Option<i128>,
    book_admission_time_ns: Option<u64>,
    quote_asset: String,
    lot_size: Decimal,
    min_quantity: Decimal,
    min_notional_usd: Decimal,
    vwap_native: Decimal,
    vwap_usd: Decimal,
    notional_native: Decimal,
    notional_usd: Decimal,
    worst_price_native: Decimal,
    limit_price_native: Decimal,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum FxValuationEvidenceCompat {
    Tagged { fx_evidence: FxValuationEvidence },
    Legacy(serde_json::Value),
}

#[derive(Deserialize)]
struct LegacyFxValuationEvidenceDto {
    fx_pair: FxPair,
    fx_version: u64,
    fx_source_time_ns: Option<u64>,
    fx_source_utc_ns: Option<i128>,
    fx_admission_time_ns: Option<u64>,
    fx_bid_usd_per_quote: Decimal,
    fx_ask_usd_per_quote: Decimal,
    selected_fx_rate_usd_per_quote: Decimal,
}

impl<'de> Deserialize<'de> for EntryDecisionLegEvidence {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let mut value = serde_json::Value::deserialize(deserializer)?;
        let object = value
            .as_object_mut()
            .ok_or_else(|| serde::de::Error::custom("entry decision leg must be an object"))?;
        let tagged_fx_evidence = object.remove("fx_evidence");
        let fx = if let Some(tagged_fx_evidence) = tagged_fx_evidence {
            FxValuationEvidenceCompat::Tagged {
                fx_evidence: serde_json::from_value(tagged_fx_evidence)
                    .map_err(serde::de::Error::custom)?,
            }
        } else {
            let mut fx_fields = serde_json::Map::new();
            for field in [
                "fx_pair",
                "fx_version",
                "fx_source_time_ns",
                "fx_source_utc_ns",
                "fx_admission_time_ns",
                "fx_bid_usd_per_quote",
                "fx_ask_usd_per_quote",
                "selected_fx_rate_usd_per_quote",
            ] {
                if let Some(field_value) = object.remove(field) {
                    fx_fields.insert(field.into(), field_value);
                }
            }
            serde_json::from_value::<FxValuationEvidenceCompat>(serde_json::Value::Object(
                fx_fields,
            ))
            .map_err(serde::de::Error::custom)?
        };
        let dto = serde_json::from_value::<EntryDecisionLegCommonDto>(value)
            .map_err(serde::de::Error::custom)?;
        let fx_evidence = match fx {
            FxValuationEvidenceCompat::Tagged { fx_evidence } => fx_evidence,
            FxValuationEvidenceCompat::Legacy(value) => {
                let LegacyFxValuationEvidenceDto {
                    fx_pair,
                    fx_version,
                    fx_source_time_ns,
                    fx_source_utc_ns,
                    fx_admission_time_ns,
                    fx_bid_usd_per_quote,
                    fx_ask_usd_per_quote,
                    selected_fx_rate_usd_per_quote,
                } = serde_json::from_value(value).map_err(serde::de::Error::custom)?;
                if fx_version == 0 {
                    return Err(serde::de::Error::custom(
                        "legacy public FX evidence version must be nonzero",
                    ));
                }
                let admission_time = fx_admission_time_ns.ok_or_else(|| {
                    serde::de::Error::custom("legacy public FX evidence admission time is required")
                })?;
                FxValuationEvidence::Public {
                    pair: fx_pair,
                    version: StateVersion(fx_version),
                    source_time: fx_source_time_ns.map(MonotonicNs),
                    source_utc_ns: fx_source_utc_ns,
                    admission_time: MonotonicNs(admission_time),
                    bid_usd_per_quote: fx_bid_usd_per_quote,
                    ask_usd_per_quote: fx_ask_usd_per_quote,
                    selected_rate_usd_per_quote: selected_fx_rate_usd_per_quote,
                }
            }
        };
        Ok(Self {
            intent_id: dto.intent_id,
            venue: dto.venue,
            side: dto.side,
            quantity: dto.quantity,
            bids: dto.bids,
            asks: dto.asks,
            book_health: dto.book_health,
            book_generation: dto.book_generation,
            book_version: dto.book_version,
            book_cursor: dto.book_cursor,
            book_source_time_ns: dto.book_source_time_ns,
            book_source_utc_ns: dto.book_source_utc_ns,
            book_admission_time_ns: dto.book_admission_time_ns,
            quote_asset: dto.quote_asset,
            lot_size: dto.lot_size,
            min_quantity: dto.min_quantity,
            min_notional_usd: dto.min_notional_usd,
            fx_evidence,
            vwap_native: dto.vwap_native,
            vwap_usd: dto.vwap_usd,
            notional_native: dto.notional_native,
            notional_usd: dto.notional_usd,
            worst_price_native: dto.worst_price_native,
            limit_price_native: dto.limit_price_native,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EntryDecisionEvidence {
    pub decision_id: String,
    pub economic_time_ns: u64,
    pub wall_time_ms: i64,
    pub scope: ScopeKey,
    pub session: u8,
    pub reference_mode: ReferenceMode,
    pub applied_reference_basis_bps: Decimal,
    pub target_quantity: Decimal,
    pub decision_risk_notional_usd: Decimal,
    pub gross_convergence_capture_bps: Decimal,
    pub open_taker_fees_bps: Decimal,
    pub reserved_close_taker_fees_bps: Decimal,
    pub exit_liquidity_reserve_bps: Decimal,
    pub latency_failure_reserve_bps: Decimal,
    pub funding_reserve_bps: Decimal,
    pub candidate_net_bps: Decimal,
    pub account_available: bool,
    pub mutex_available: bool,
    pub legs: [EntryDecisionLegEvidence; 2],
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EntryCommit {
    pub run_id: String,
    pub episode_id: String,
    pub trade_id: String,
    pub ticker: Ticker,
    pub direction: Direction,
    pub quantity: Decimal,
    pub decision_risk_notional_usd: Decimal,
    pub frozen_reference_bps: Decimal,
    pub committed_at_ms: i64,
    pub left_reserve_usd: Decimal,
    pub right_reserve_usd: Decimal,
    pub decision: EntryDecisionEvidence,
    pub intents: [IntentRecord; 2],
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FillRecord {
    pub fill_id: String,
    pub intent_id: String,
    pub trade_id: String,
    pub venue: Venue,
    pub side: Side,
    pub kind: IntentKind,
    pub quantity: Decimal,
    pub vwap_usd: Decimal,
    pub notional_usd: Decimal,
    pub fx_evidence: FxValuationEvidence,
    pub signed_cash_flow_usd: Decimal,
    pub fee_usd: Decimal,
    pub committed_at_ms: i64,
    pub book_generation: u64,
    pub book_version: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CashEventRecord {
    pub event_id: String,
    pub run_id: String,
    pub trade_id: String,
    pub venue: Venue,
    pub kind: String,
    pub signed_amount_usd: Decimal,
    pub committed_at_ms: i64,
    pub evidence_status: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TerminalCommit {
    pub run_id: String,
    pub trade_id: String,
    pub status: String,
    pub reason: String,
    pub realized_net_pnl_usd: Option<Decimal>,
    pub committed_at_ms: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ValuationRecord {
    pub valuation_id: String,
    pub run_id: String,
    pub trade_id: Option<String>,
    pub boundary_time_ms: i64,
    pub as_of_monotonic_ns: u64,
    pub value_usd: Option<Decimal>,
    pub unavailable_reason: Option<String>,
    pub payload_json: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthRollupRecord {
    pub rollup_id: String,
    pub run_id: String,
    pub at_ms: i64,
    pub payload_json: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClockCalibrationRecord {
    pub calibration_id: String,
    pub run_id: String,
    pub at_ms: i64,
    pub record_kind: String,
    pub host: Option<String>,
    pub resolved_ip: Option<String>,
    pub status: String,
    pub local_minus_utc_ns: Option<i128>,
    pub uncertainty_ns: Option<u64>,
    pub round_trip_ns: Option<u64>,
    pub detail_json: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReferenceSnapshotRecord {
    pub snapshot_id: String,
    pub run_id: String,
    pub scope_key: String,
    pub session: u8,
    pub tick_id: String,
    pub sample_count: u64,
    pub applied_reference_bps: Option<Decimal>,
    pub payload_json: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpportunityEpisodeRecord {
    pub episode_id: String,
    pub run_id: String,
    pub scope_key: String,
    pub direction: u8,
    pub status: String,
    pub started_at_ms: i64,
    pub ended_at_ms: Option<i64>,
    pub payload_json: String,
}

pub struct PaperLedger {
    connection: RefCell<Connection>,
    fatal: RefCell<Option<LedgerFatal>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LedgerReportSnapshot {
    pub run_ids: Vec<String>,
    pub initial_capital_usd: Decimal,
    pub closed_realized_pnl_usd: Decimal,
    pub open_liquidation_pnl_usd: Option<Decimal>,
    pub total_fees_usd: Decimal,
    pub funding_cash_flow_usd: Decimal,
    pub run_count: u64,
    pub all_runs_planned_duration: bool,
    pub trade_count: u64,
    pub fill_count: u64,
    pub ledger_fatal: bool,
    pub account_cash_equation_ok: bool,
    pub pending_intent_count: u64,
    pub active_mutex_count: u64,
    pub funding_unavailable_count: u64,
    pub unresolved_trade_count: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct VenueLatencyMs {
    pub hyperliquid_xyz: Option<u64>,
    pub grvt: Option<u64>,
    pub lighter_standard: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LedgerExecutionBreakdown {
    pub reference_mode: Option<ReferenceMode>,
    pub venue_latency_ms: VenueLatencyMs,
    pub opportunity_count: u64,
    pub entry_decision_count: u64,
    pub entry_decision_leg_count: u64,
    pub entry_evidence_integrity_ok: bool,
    pub entry_fill_count: u64,
    pub limit_fok_rejected_count: u64,
    pub market_fok_rejected_count: u64,
    pub book_unavailable_count: u64,
    pub ws_continuity_unavailable_count: u64,
    pub fx_unavailable_count: u64,
    pub recovery_fill_count: u64,
    pub recovery_fees_usd: Decimal,
    pub recovery_pnl_usd: Option<Decimal>,
    pub normal_exit_fill_count: u64,
    pub normal_exit_fees_usd: Decimal,
    pub normal_exit_pnl_usd: Option<Decimal>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct EntryEvidenceIntegrity {
    pub decision_count: u64,
    pub leg_count: u64,
    pub ok: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LedgerRunInterval {
    pub run_id: String,
    pub started_at_ms: i64,
    pub stopped_at_ms: Option<i64>,
    pub initial_capital_usd: Decimal,
    pub planned_stop: bool,
    pub stop_reason: Option<String>,
    pub stablecoin_usd_mode: StablecoinUsdMode,
    pub effective_model_label: String,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LedgerCalendarSnapshot {
    pub run_id: String,
    pub initial_capital_usd: Decimal,
    pub opening_equity_usd: Option<Decimal>,
    pub ending_equity_usd: Option<Decimal>,
    pub trade_close_attribution_usd: Decimal,
    pub total_fees_usd: Decimal,
    pub funding_cash_flow_usd: Decimal,
    pub trade_count: u64,
    pub fill_count: u64,
    pub funding_unavailable_count: u64,
    pub planned_duration: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EntryAdmission {
    pub account_available: bool,
    pub mutex_available: bool,
}

// ---------------------------------------------------------------------------
// Module layout (T18 split; pure moves). Inherent impl blocks for PaperLedger
// live in the submodules; every public item keeps its original
// `paper_mvp::ledger::X` path.
// ---------------------------------------------------------------------------

mod core;
mod queries;
mod support;
mod telemetry;
mod trading;
mod writer;

pub use writer::*;

use self::support::*;
