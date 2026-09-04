//! Daily reporting + versioned NYSE calendar (M0/V8).
//!
//! - Report directory date: `Asia/Shanghai` (`reports/YYYY-MM-DD/`).
//! - Session class: `America/New_York` + `config/calendars/nyse_*.json`.
//! - Chinese Markdown summary + CSV/JSON artifacts.
//! - V8 audit evidence: `simulation_ledger.csv`, `latency_report.md`, `continuity_report.md`.
//! - Conclusions via `opportunity_engine::report_conclusion` (Candidate only if M1 gates).
//! - Real run projection from `derived.db` + raw log + optional `transport_audit.db`.

pub mod csv;
pub mod daily;
pub mod json;
pub mod markdown;
pub mod pnl;
pub mod project;
pub mod session;
pub mod transport;

pub use daily::{
    write_daily_report, CrossBoundaryChain, DailyReportInput, HealthIncidentStats, OpportunityRow,
    PairTickerBucketStat, ReportError, RunManifest, SimulationSummary, VenueHealthRow, WriteResult,
    OUTPUT_FILES,
};
pub use opportunity_engine::{
    may_emit_candidate_for_paper, report_conclusion, M1GateInputs, M1GateResult, M1GateThresholds,
    ReportConclusion,
};
pub use pnl::{
    assert_negative_net_positive_cost_not_positive_pnl, cash_components_from_cost_bps,
    completed_ledger_row, incomplete_ledger_row, render_simulation_ledger_csv,
    sum_sim_realized_pnl_usd, LedgerCashComponents, SimulationLedgerRow,
    ACTUAL_REALIZED_PNL_STATUS_UNAVAILABLE,
};
pub use project::{
    discover_run_dir, is_run_dir, project_run, ProjectError, ProjectionCounts, RunProjection,
    CANDIDATE_VENUE_CODES, CORE_VENUE_CODES,
};
pub use session::{
    classify_session, compute_calendar_content_hash, format_date, load_nyse_calendar,
    load_reporting_config, next_session_class_boundary_utc, next_shanghai_date_boundary_utc,
    ny_session_date, parse_nyse_calendar_json, parse_report_date, shanghai_date, NyseCalendar,
    NyseCalendarError, ReportingConfig, SessionKind, DEFAULT_NYSE_CALENDAR_REL,
    DEFAULT_REPORTING_TOML_REL,
};
pub use transport::{
    load_transport_evidence, render_continuity_report_md, render_latency_report_md,
    transport_audit_exists, ContinuityReport, LatencyReport, LatencyStats,
};
