//! Versioned structured payloads for derived stages 10–70.
//!
//! Payloads are JSON (`serde_json::to_vec`) with fixed field order and
//! `schema_version`. Decimals serialize as strings (`rust_decimal` serde-with-str).
//! No process-time / run-local noise fields.

use rust_decimal::Decimal;
use serde::{de::DeserializeOwned, Deserialize, Serialize};

/// Shared schema version for M0 stage payloads.
pub const STAGE_PAYLOAD_SCHEMA_VERSION: u32 = 3;

/// Encode a stage payload for durable storage / hashing.
pub fn encode_stage_payload<T: Serialize>(value: &T) -> Vec<u8> {
    serde_json::to_vec(value).expect("stage payload must serialize")
}

/// Decode a stage payload (tests / replay projection).
pub fn decode_stage_payload<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, serde_json::Error> {
    serde_json::from_slice(bytes)
}

/// True when bytes look like a legacy label placeholder (`norm:…`, `sim:…`, …).
pub fn is_legacy_label_placeholder(payload: &[u8]) -> bool {
    let Ok(s) = std::str::from_utf8(payload) else {
        return false;
    };
    const PREFIXES: &[&str] = &[
        "norm:", "opp:", "sim:", "risk:", "report:", "venue:", "book:",
    ];
    PREFIXES.iter().any(|p| s.starts_with(p))
}

// ---------------------------------------------------------------------------
// Stage 10 — Health
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VenueHealthPayload {
    pub schema_version: u32,
    pub venue_code: String,
    /// `VenueAdapterHealth` discriminant name (Connected/Degraded/…).
    pub adapter_health: String,
    pub fx_healthy: bool,
    pub clock_skew_ms: i64,
    pub storage_writable: bool,
}

// ---------------------------------------------------------------------------
// Stage 20 — Book
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BookStatePayload {
    pub schema_version: u32,
    pub venue_code: String,
    pub instrument_hex: String,
    pub book_generation: u64,
    pub local_version: u64,
    pub cursor: u64,
    /// BookHealth discriminant name.
    pub health: String,
    pub strict_usable: bool,
    pub has_gap: bool,
    pub is_rebuild: bool,
    pub bid_levels: u32,
    pub ask_levels: u32,
    pub best_bid_usd: Option<Decimal>,
    pub best_ask_usd: Option<Decimal>,
}

// ---------------------------------------------------------------------------
// Stage 30 — Normalization
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NormalizationPayload {
    pub schema_version: u32,
    pub pair_id_hex: String,
    pub direction: u8,
    pub target_bucket_usd: u32,
    pub common_canonical_lot: Decimal,
    pub quote_fx_bid: Decimal,
    pub quote_fx_ask: Decimal,
    /// `Filled` | `InsufficientDepth` | `TargetBelowMinimumCommonLot` | `NormalizationInvariantViolation` | `SkippedNoLevels`
    pub sizing_status: String,
    pub common_canonical_qty: Option<Decimal>,
    pub sell_vwap_usd: Option<Decimal>,
    pub buy_vwap_usd: Option<Decimal>,
    pub risk_notional_usd: Option<Decimal>,
    pub gross_entry_bps: Option<Decimal>,
    pub levels_used: bool,
}

// ---------------------------------------------------------------------------
// Stage 40 — Opportunity / lifecycle
// ---------------------------------------------------------------------------

/// One ordered lifecycle event embedded in the single stage-40 scope row.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LifecycleTransitionPayload {
    pub lifecycle_phase: String,
    pub root_opportunity_id_hex: String,
    pub opportunity_id_hex: String,
    pub segment_index: u32,
    pub segment_open_ingest_seq: u64,
    pub net_bps: Option<Decimal>,
    pub boundary_reason: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpportunityPayload {
    pub schema_version: u32,
    pub pair_id_hex: String,
    pub direction: u8,
    pub target_bucket_usd: u32,
    pub gross_entry_bps: Option<Decimal>,
    pub net_bps: Decimal,
    /// LifecyclePhase name or `Inactive`.
    pub lifecycle_phase: String,
    pub root_opportunity_id_hex: Option<String>,
    pub opportunity_id_hex: Option<String>,
    pub segment_index: u32,
    pub open_threshold_bps: Decimal,
    pub close_threshold_bps: Decimal,
    pub data_valid: bool,
    pub state_id_hex: String,
    /// True only when this data-valid strict StateId is first observed.
    /// Missing on schema-v1 payloads and defaults fail-closed to false.
    #[serde(default)]
    pub is_new_strict_state: bool,
    /// True only when this root emitted a lifecycle transition.
    /// Active snapshots and schema-v1 payloads default fail-closed to false.
    #[serde(default)]
    pub transition_emitted: bool,
    /// Ordered transitions for this scope/root. Empty on active snapshots and legacy payloads.
    #[serde(default)]
    pub lifecycle_transitions: Vec<LifecycleTransitionPayload>,
}

// ---------------------------------------------------------------------------
// Stage 50 — Simulation
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SimulationPayload {
    pub schema_version: u32,
    pub pair_id_hex: String,
    pub direction: u8,
    pub target_bucket_usd: u32,
    /// Exact stage-30 denominator used to express simulation cash costs in bps.
    #[serde(default)]
    pub risk_notional_usd: Option<Decimal>,
    pub sample_id_hex: String,
    pub sample_eligible: bool,
    /// `CalibrationEligible` | `CalibrationTail` | `Evaluation` | `Ineligible`
    pub sample_class: String,
    /// `Completed` | `Incomplete`
    pub outcome: String,
    pub incomplete_reason: Option<String>,
    pub cost_observation_bps: Option<Decimal>,
    pub zero_latency_exec_bps: Option<Decimal>,
    pub latency_adverse_bps: Option<Decimal>,
    pub failure_recovery_bps: Option<Decimal>,
    pub path_flat: bool,
    pub calibration_required_n: u64,
    /// Entry/exit fixed as-of markers (monotonic domain facts, not wall clock).
    pub entry_asof_mono_ms: u64,
    pub exit_asof_mono_ms: u64,
}

// ---------------------------------------------------------------------------
// Stage 60 — Risk
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RiskPayload {
    pub schema_version: u32,
    pub pair_id_hex: String,
    pub direction: u8,
    pub target_bucket_usd: u32,
    /// `Allow` | `Reject`
    pub decision: String,
    pub reject_reason: Option<String>,
    pub net_edge_bps: Decimal,
    pub risk_notional_usd: Decimal,
    pub min_net_edge_bps: Decimal,
}

// ---------------------------------------------------------------------------
// Stage 70 — Reporting projection
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReportingPayload {
    pub schema_version: u32,
    pub pair_id_hex: String,
    pub direction: u8,
    pub target_bucket_usd: u32,
    pub lifecycle_phase: String,
    pub net_bps: Decimal,
    pub gross_entry_bps: Option<Decimal>,
    pub simulation_outcome: String,
    pub cost_observation_bps: Option<Decimal>,
    pub risk_decision: String,
    pub coverage_included: bool,
    pub activation_outbox_attached: bool,
    pub sample_id_hex: Option<String>,
    pub root_opportunity_id_hex: Option<String>,
    /// Same strict-state marker persisted by Stage 40.
    #[serde(default)]
    pub is_new_strict_state: bool,
    /// Current segment identity copied from stage 40. Legacy payloads default empty.
    #[serde(default)]
    pub opportunity_id_hex: Option<String>,
    /// Current segment index copied from stage 40. Legacy payloads default zero.
    #[serde(default)]
    pub segment_index: u32,
    /// Same lifecycle-transition marker persisted by Stage 40.
    #[serde(default)]
    pub transition_emitted: bool,
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Lowercase hex encoding of a 32-byte domain id.
pub fn hex32(bytes: &[u8; 32]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(64);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0xf) as usize] as char);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn roundtrip_normalization_payload() {
        let p = NormalizationPayload {
            schema_version: STAGE_PAYLOAD_SCHEMA_VERSION,
            pair_id_hex: "aa".repeat(32),
            direction: 0,
            target_bucket_usd: 1000,
            common_canonical_lot: dec!(1),
            quote_fx_bid: dec!(1),
            quote_fx_ask: dec!(1),
            sizing_status: "Filled".into(),
            common_canonical_qty: Some(dec!(5)),
            sell_vwap_usd: Some(dec!(100)),
            buy_vwap_usd: Some(dec!(99.5)),
            risk_notional_usd: Some(dec!(500)),
            gross_entry_bps: Some(dec!(50.25)),
            levels_used: true,
        };
        let bytes = encode_stage_payload(&p);
        assert!(!is_legacy_label_placeholder(&bytes));
        let back: NormalizationPayload = decode_stage_payload(&bytes).unwrap();
        assert_eq!(back, p);
    }

    #[test]
    fn legacy_reporting_segment_identity_defaults_fail_closed() {
        let payload = ReportingPayload {
            schema_version: STAGE_PAYLOAD_SCHEMA_VERSION,
            pair_id_hex: "aa".repeat(32),
            direction: 0,
            target_bucket_usd: 1_000,
            lifecycle_phase: "Opened".into(),
            net_bps: dec!(12),
            gross_entry_bps: Some(dec!(20)),
            simulation_outcome: "Completed".into(),
            cost_observation_bps: Some(dec!(8)),
            risk_decision: "Allow".into(),
            coverage_included: true,
            activation_outbox_attached: false,
            sample_id_hex: None,
            root_opportunity_id_hex: Some("root".into()),
            opportunity_id_hex: Some("opportunity".into()),
            segment_index: 3,
            is_new_strict_state: true,
            transition_emitted: true,
        };
        let mut legacy = serde_json::to_value(payload).unwrap();
        let object = legacy.as_object_mut().unwrap();
        object.remove("opportunity_id_hex");
        object.remove("segment_index");

        let decoded: ReportingPayload = serde_json::from_value(legacy).unwrap();
        assert_eq!(decoded.opportunity_id_hex, None);
        assert_eq!(decoded.segment_index, 0);
    }

    #[test]
    fn legacy_labels_detected() {
        assert!(is_legacy_label_placeholder(b"norm:0:1000:net=8"));
        assert!(is_legacy_label_placeholder(b"sim:1:5000:x"));
        assert!(!is_legacy_label_placeholder(br#"{"schema_version":1}"#));
    }
}
