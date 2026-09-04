//! Daily report orchestration → `reports/YYYY-MM-DD/*`.

use crate::csv::{render_opportunities_csv, render_venue_health_csv};
use crate::json::{
    render_cross_boundary_chains_json, render_run_manifest_json, render_simulation_json,
};
use crate::markdown::{conclusion_label, render_summary_md, stats_from_opportunities};
use crate::pnl::{render_simulation_ledger_csv, SimulationLedgerRow};
use crate::session::ReportingConfig;
use crate::transport::{
    render_continuity_report_md, render_latency_report_md, ContinuityReport, LatencyReport,
};
use opportunity_engine::{
    may_emit_candidate_for_paper, report_conclusion, M1GateInputs, M1GateResult, M1GateThresholds,
    ReportConclusion,
};
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::{Path, PathBuf};

/// Expected filenames under the report directory (V8 includes audit evidence).
pub const OUTPUT_FILES: &[&str] = &[
    "summary.md",
    "opportunities.csv",
    "venue_health.csv",
    "simulation.json",
    "run_manifest.json",
    "cross_boundary_chains.json",
    "simulation_ledger.csv",
    "latency_report.md",
    "continuity_report.md",
];

#[derive(Debug, thiserror::Error)]
pub enum ReportError {
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("json: {0}")]
    Json(#[from] serde_json::Error),
    #[error("candidate for paper blocked: M1 gates not all_pass")]
    CandidateBlocked,
    #[error("{0}")]
    Other(String),
}

pub type ReportResult<T> = Result<T, ReportError>;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpportunityRow {
    pub opportunity_id: String,
    pub root_opportunity_id: String,
    pub pair_id: String,
    pub ticker: String,
    pub direction: String,
    pub target_bucket_usd: u64,
    pub session_class: String,
    pub report_date_shanghai: String,
    pub duration_ms: u64,
    /// Gross entry edge (bps).
    pub gross_entry_bps: String,
    /// Full conservative cost observation (bps).
    #[serde(default)]
    pub full_cost_bps: String,
    /// Executable net edge = gross − full cost (bps). Also mirrored as net_margin_bps.
    #[serde(default)]
    pub executable_net_bps: String,
    /// Alias of executable net (legacy column name).
    pub net_margin_bps: String,
    pub notional_usd: String,
    pub phase: String,
    /// True when net margin after full cost meets threshold.
    #[serde(default)]
    pub meets_full_cost_threshold: bool,
    /// Leg A source age (ms) when known.
    #[serde(default)]
    pub source_age_a_ms: String,
    /// Leg B source age (ms) when known.
    #[serde(default)]
    pub source_age_b_ms: String,
    /// Absolute leg skew (ms) when known.
    #[serde(default)]
    pub leg_skew_ms: String,
    /// FeedTrust summary (strict_usable + flags).
    #[serde(default)]
    pub feed_trust: String,
    /// Stale / gap / trust block reason when opportunity not executable.
    #[serde(default)]
    pub stale_gap_reason: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VenueHealthRow {
    pub venue: String,
    pub status: String,
    pub stale_count: u64,
    pub gap_count: u64,
    pub reconnect_count: u64,
    pub rebuild_success: u64,
    pub rebuild_attempt: u64,
    pub max_source_age_ms: u64,
    pub valid_time_ratio: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SimulationSummary {
    pub complete_samples: u64,
    pub incomplete_samples: u64,
    pub fill_rate: String,
    pub partial_fills: u64,
    pub single_leg_exposure_events: u64,
    /// Simulated realized PnL in bps (not cost). From ledger when available.
    pub total_pnl_bps: String,
    /// Sum of `cost_observation_bps` across simulation events (cost only; never mirrored into PnL).
    #[serde(default)]
    pub total_cost_observation_bps: String,
    /// Exact Decimal sum of ledger `sim_realized_pnl_usd` (string).
    #[serde(default)]
    pub total_sim_realized_pnl_usd: String,
    pub cost_model_version: String,
    pub calibration_status: String,
    pub evaluation_status: String,
    #[serde(default)]
    pub notes: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunManifest {
    pub run_id: String,
    pub report_date_shanghai: String,
    pub report_timezone: String,
    pub session_timezone: String,
    pub nyse_calendar_version: String,
    pub nyse_calendar_content_hash: String,
    pub nyse_calendar_source_url: String,
    pub config_version: String,
    pub code_version: String,
    pub started_at_utc: String,
    pub ended_at_utc: String,
    pub conclusion: String,
    #[serde(default)]
    pub notes: String,
    /// Whether transport_audit.db was present for this report.
    #[serde(default)]
    pub transport_audit_present: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CrossBoundaryChain {
    pub root_opportunity_id: String,
    pub segment_count: u64,
    pub total_duration_ms: u64,
    pub first_report_date_shanghai: String,
    pub last_report_date_shanghai: String,
    pub first_session_class: String,
    pub last_session_class: String,
    pub pair_id: String,
    pub ticker: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PairTickerBucketStat {
    pub pair_id: String,
    pub ticker: String,
    pub target_bucket_usd: u64,
    pub session_class: String,
    pub count: u64,
    pub total_duration_ms: u64,
    pub best_net_margin_bps: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthIncidentStats {
    pub stale_count: u64,
    pub gap_count: u64,
    pub reconnect_count: u64,
    pub rebuild_success: u64,
    pub rebuild_attempt: u64,
    pub max_source_age_ms: u64,
}

/// Full input needed to emit one Shanghai-date report directory.
#[derive(Clone, Debug)]
pub struct DailyReportInput {
    pub report_date_shanghai: String,
    pub opportunities: Vec<OpportunityRow>,
    pub venue_health: Vec<VenueHealthRow>,
    pub simulation: SimulationSummary,
    pub run_manifest: RunManifest,
    pub cross_boundary_chains: Vec<CrossBoundaryChain>,
    pub stats: Vec<PairTickerBucketStat>,
    pub health_incidents: HealthIncidentStats,
    pub m1_inputs: M1GateInputs,
    pub m1_thresholds: M1GateThresholds,
    pub reporting_config: ReportingConfig,
    /// Simulation ledger rows → `simulation_ledger.csv`.
    pub simulation_ledger: Vec<SimulationLedgerRow>,
    pub latency_report: LatencyReport,
    pub continuity_report: ContinuityReport,
    /// V8: when true, missing `transport_audit.db` forces DataInsufficient.
    pub v8_require_transport_audit: bool,
    pub transport_audit_present: bool,
}

#[derive(Clone, Debug)]
pub struct WriteResult {
    pub report_dir: PathBuf,
    pub conclusion: ReportConclusion,
    pub gates: M1GateResult,
    pub files: Vec<PathBuf>,
}

/// Derive conclusion, enforce Candidate policy, write all artifacts.
pub fn write_daily_report(
    output_root: impl AsRef<Path>,
    mut input: DailyReportInput,
) -> ReportResult<WriteResult> {
    if input.stats.is_empty() && !input.opportunities.is_empty() {
        input.stats = stats_from_opportunities(&input.opportunities);
    }
    if input.health_incidents == HealthIncidentStats::default() {
        input.health_incidents = aggregate_health(&input.venue_health);
    }

    let gates = M1GateResult::evaluate(&input.m1_inputs, &input.m1_thresholds);
    let mut conclusion = report_conclusion(&input.m1_inputs, &input.m1_thresholds);

    // Hard guard: never emit Candidate unless policy + M1 allow.
    if conclusion == ReportConclusion::CandidateForPaper {
        let cfg = &input.reporting_config;
        if !cfg.allow_candidate_for_paper
            || (cfg.require_m1_gates_for_candidate && !may_emit_candidate_for_paper(&gates))
        {
            conclusion = if gates.states_ok
                && gates.coverage_ok
                && gates.rebuild_ok
                && gates.survivorship_ok
            {
                ReportConclusion::NoOpportunity
            } else {
                ReportConclusion::DataInsufficient
            };
        }
    }

    // V8: missing transport_audit.db is DataInsufficient.
    if input.v8_require_transport_audit && !input.transport_audit_present {
        conclusion = ReportConclusion::DataInsufficient;
    }

    let label = conclusion_label(conclusion);
    input.run_manifest.conclusion = label.to_string();
    input.run_manifest.report_date_shanghai = input.report_date_shanghai.clone();
    input.run_manifest.report_timezone = input.reporting_config.report_timezone.clone();
    input.run_manifest.session_timezone = input.reporting_config.session_timezone.clone();
    input.run_manifest.transport_audit_present = input.transport_audit_present;

    let report_dir = output_root.as_ref().join(&input.report_date_shanghai);
    fs::create_dir_all(&report_dir)?;

    let cfg = &input.reporting_config;
    let mut files = Vec::new();

    let summary = render_summary_md(&input, conclusion, &gates);
    let p = report_dir.join(&cfg.summary_filename);
    fs::write(&p, summary)?;
    files.push(p);

    let p = report_dir.join(&cfg.opportunities_filename);
    fs::write(&p, render_opportunities_csv(&input.opportunities))?;
    files.push(p);

    let p = report_dir.join(&cfg.venue_health_filename);
    fs::write(&p, render_venue_health_csv(&input.venue_health))?;
    files.push(p);

    let p = report_dir.join(&cfg.simulation_filename);
    fs::write(&p, render_simulation_json(&input.simulation)?)?;
    files.push(p);

    let p = report_dir.join(&cfg.run_manifest_filename);
    fs::write(&p, render_run_manifest_json(&input.run_manifest)?)?;
    files.push(p);

    let p = report_dir.join(&cfg.cross_boundary_chains_filename);
    fs::write(
        &p,
        render_cross_boundary_chains_json(&input.cross_boundary_chains)?,
    )?;
    files.push(p);

    let ledger_name = cfg
        .simulation_ledger_filename
        .clone()
        .unwrap_or_else(|| "simulation_ledger.csv".into());
    let p = report_dir.join(&ledger_name);
    fs::write(&p, render_simulation_ledger_csv(&input.simulation_ledger))?;
    files.push(p);

    let latency_name = cfg
        .latency_report_filename
        .clone()
        .unwrap_or_else(|| "latency_report.md".into());
    let p = report_dir.join(&latency_name);
    fs::write(&p, render_latency_report_md(&input.latency_report))?;
    files.push(p);

    let continuity_name = cfg
        .continuity_report_filename
        .clone()
        .unwrap_or_else(|| "continuity_report.md".into());
    let p = report_dir.join(&continuity_name);
    fs::write(&p, render_continuity_report_md(&input.continuity_report))?;
    files.push(p);

    Ok(WriteResult {
        report_dir,
        conclusion,
        gates,
        files,
    })
}

fn aggregate_health(rows: &[VenueHealthRow]) -> HealthIncidentStats {
    let mut h = HealthIncidentStats::default();
    for r in rows {
        h.stale_count = h.stale_count.saturating_add(r.stale_count);
        h.gap_count = h.gap_count.saturating_add(r.gap_count);
        h.reconnect_count = h.reconnect_count.saturating_add(r.reconnect_count);
        h.rebuild_success = h.rebuild_success.saturating_add(r.rebuild_success);
        h.rebuild_attempt = h.rebuild_attempt.saturating_add(r.rebuild_attempt);
        h.max_source_age_ms = h.max_source_age_ms.max(r.max_source_age_ms);
    }
    h
}
