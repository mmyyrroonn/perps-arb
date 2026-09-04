use crate::{
    FxGatingRole, LedgerError, PaperLedger, ReferenceMode, StablecoinUsdMode, VenueLatencyMs,
};
use chrono::{FixedOffset, TimeZone};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use thiserror::Error;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunReportModel {
    pub run_id: String,
    #[serde(default)]
    pub stablecoin_usd_mode: Option<StablecoinUsdMode>,
    #[serde(default)]
    pub fx_gating_role: Option<FxGatingRole>,
    #[serde(default)]
    pub effective_model_label: Option<String>,
    pub initial_capital_usd: Decimal,
    pub closed_realized_pnl_usd: Decimal,
    pub open_liquidation_pnl_usd: Option<Decimal>,
    pub total_pnl_usd: Option<Decimal>,
    pub ending_equity_usd: Option<Decimal>,
    pub total_fees_usd: Decimal,
    pub funding_cash_flow_usd: Decimal,
    pub trade_count: u64,
    pub fill_count: u64,
    pub reconciliation: String,
    pub return_bps: Option<Decimal>,
    pub run_count: u64,
    pub report_kind: String,
    pub calendar_date: Option<String>,
    pub account_cash_equation_ok: bool,
    pub pending_intent_count: u64,
    pub active_mutex_count: u64,
    pub funding_unavailable_count: u64,
    pub unresolved_trade_count: u64,
    #[serde(default)]
    pub reference_mode: Option<ReferenceMode>,
    #[serde(default)]
    pub venue_latency_ms: VenueLatencyMs,
    #[serde(default)]
    pub opportunity_count: u64,
    #[serde(default)]
    pub entry_decision_count: u64,
    #[serde(default)]
    pub entry_decision_leg_count: u64,
    #[serde(default)]
    pub entry_evidence_integrity_ok: bool,
    #[serde(default)]
    pub entry_fill_count: u64,
    #[serde(default)]
    pub limit_fok_rejected_count: u64,
    #[serde(default)]
    pub market_fok_rejected_count: u64,
    #[serde(default)]
    pub book_unavailable_count: u64,
    #[serde(default)]
    pub ws_continuity_unavailable_count: u64,
    #[serde(default)]
    pub fx_unavailable_count: u64,
    #[serde(default)]
    pub recovery_fill_count: u64,
    #[serde(default)]
    pub recovery_fees_usd: Decimal,
    #[serde(default)]
    pub recovery_pnl_usd: Option<Decimal>,
    #[serde(default)]
    pub normal_exit_fill_count: u64,
    #[serde(default)]
    pub normal_exit_fees_usd: Decimal,
    #[serde(default)]
    pub normal_exit_pnl_usd: Option<Decimal>,
    #[serde(default = "unavailable_public_data_only")]
    pub actual_account_pnl_status: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReportOutput {
    pub model: RunReportModel,
    pub json: RunReportModel,
    pub csv_model: RunReportModel,
    pub markdown: String,
    pub csv: String,
    pub json_text: String,
}

#[derive(Debug, Error)]
pub enum ReportError {
    #[error(transparent)]
    Ledger(#[from] LedgerError),
    #[error("paper report JSON serialization failed: {0}")]
    Json(#[from] serde_json::Error),
    #[error("paper report file I/O failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("paper ledger has no run")]
    NoRun,
    #[error("unsafe paper report path component for {field}: {value}")]
    UnsafePathComponent { field: &'static str, value: String },
}

pub struct PaperReportBuilder<'a> {
    ledger: &'a PaperLedger,
}

impl<'a> PaperReportBuilder<'a> {
    pub const fn from_ledger(ledger: &'a PaperLedger) -> Self {
        Self { ledger }
    }

    pub fn run_report(&self) -> Result<ReportOutput, ReportError> {
        let snapshot = self.ledger.report_snapshot()?;
        let execution = self.ledger.execution_breakdown()?;
        let intervals = self.ledger.run_intervals()?;
        if snapshot.run_ids.is_empty() {
            return Err(ReportError::NoRun);
        }
        let total_pnl = snapshot
            .open_liquidation_pnl_usd
            .map(|open| snapshot.closed_realized_pnl_usd + open);
        let ending_equity = total_pnl.map(|pnl| snapshot.initial_capital_usd + pnl);
        let reconciliation = if snapshot.ledger_fatal {
            "ReconciliationFailed"
        } else if !snapshot.all_runs_planned_duration {
            "IncompleteRun"
        } else if snapshot.run_count > 1 {
            "UnavailableMultipleIndependentRuns"
        } else if !execution.entry_evidence_integrity_ok {
            "ReconciliationFailed"
        } else if snapshot.funding_unavailable_count > 0 {
            "FundingUnavailable"
        } else if snapshot.unresolved_trade_count > 0 {
            "UnresolvedTrades"
        } else if snapshot.pending_intent_count > 0 || snapshot.active_mutex_count > 0 {
            "IncompleteExecution"
        } else if !snapshot.account_cash_equation_ok {
            "ReconciliationFailed"
        } else if total_pnl.is_none() {
            "Unavailable"
        } else {
            "PASS"
        };
        let return_bps = if snapshot.run_count == 1 {
            total_pnl.map(|pnl| pnl * Decimal::from(10_000) / snapshot.initial_capital_usd)
        } else {
            None
        };
        let (stablecoin_usd_mode, effective_model_label) = if intervals.len() == 1 {
            (
                Some(intervals[0].stablecoin_usd_mode),
                Some(intervals[0].effective_model_label.clone()),
            )
        } else {
            (None, None)
        };
        let model = RunReportModel {
            run_id: snapshot.run_ids.join("+"),
            stablecoin_usd_mode,
            fx_gating_role: stablecoin_usd_mode.map(fx_gating_role),
            effective_model_label,
            initial_capital_usd: snapshot.initial_capital_usd,
            closed_realized_pnl_usd: snapshot.closed_realized_pnl_usd,
            open_liquidation_pnl_usd: snapshot.open_liquidation_pnl_usd,
            total_pnl_usd: total_pnl,
            ending_equity_usd: ending_equity,
            total_fees_usd: snapshot.total_fees_usd,
            funding_cash_flow_usd: snapshot.funding_cash_flow_usd,
            trade_count: snapshot.trade_count,
            fill_count: snapshot.fill_count,
            reconciliation: reconciliation.into(),
            return_bps,
            run_count: snapshot.run_count,
            report_kind: "Run".into(),
            calendar_date: None,
            account_cash_equation_ok: snapshot.account_cash_equation_ok,
            pending_intent_count: snapshot.pending_intent_count,
            active_mutex_count: snapshot.active_mutex_count,
            funding_unavailable_count: snapshot.funding_unavailable_count,
            unresolved_trade_count: snapshot.unresolved_trade_count,
            reference_mode: execution.reference_mode,
            venue_latency_ms: execution.venue_latency_ms,
            opportunity_count: execution.opportunity_count,
            entry_decision_count: execution.entry_decision_count,
            entry_decision_leg_count: execution.entry_decision_leg_count,
            entry_evidence_integrity_ok: execution.entry_evidence_integrity_ok,
            entry_fill_count: execution.entry_fill_count,
            limit_fok_rejected_count: execution.limit_fok_rejected_count,
            market_fok_rejected_count: execution.market_fok_rejected_count,
            book_unavailable_count: execution.book_unavailable_count,
            ws_continuity_unavailable_count: execution.ws_continuity_unavailable_count,
            fx_unavailable_count: execution.fx_unavailable_count,
            recovery_fill_count: execution.recovery_fill_count,
            recovery_fees_usd: execution.recovery_fees_usd,
            recovery_pnl_usd: execution.recovery_pnl_usd,
            normal_exit_fill_count: execution.normal_exit_fill_count,
            normal_exit_fees_usd: execution.normal_exit_fees_usd,
            normal_exit_pnl_usd: execution.normal_exit_pnl_usd,
            actual_account_pnl_status: unavailable_public_data_only(),
        };
        report_output(model)
    }

    pub fn calendar_reports(&self) -> Result<Vec<ReportOutput>, ReportError> {
        let mut reports = Vec::new();
        for interval in self.ledger.run_intervals()? {
            let mut date = shanghai_date(interval.started_at_ms);
            let end_ms = interval.stopped_at_ms.unwrap_or(interval.started_at_ms);
            let end_date = shanghai_date(end_ms.saturating_sub(1).max(interval.started_at_ms));
            loop {
                let (day_start_ms, day_end_ms) = shanghai_day_bounds(date);
                let interval_start_ms = interval.started_at_ms.max(day_start_ms);
                let interval_end_ms = end_ms.min(day_end_ms);
                let snapshot = self.ledger.calendar_snapshot(
                    &interval.run_id,
                    interval_start_ms,
                    interval_end_ms,
                )?;
                let execution = self.ledger.execution_breakdown_for_interval(
                    &interval.run_id,
                    interval_start_ms,
                    interval_end_ms,
                )?;
                let total_pnl = snapshot
                    .opening_equity_usd
                    .zip(snapshot.ending_equity_usd)
                    .map(|(opening, ending)| ending - opening);
                let account_cash_equation_ok = snapshot
                    .opening_equity_usd
                    .zip(snapshot.ending_equity_usd)
                    .zip(total_pnl)
                    .is_some_and(|((opening, ending), pnl)| opening + pnl == ending);
                let reconciliation = if self.ledger.is_fatal() {
                    "ReconciliationFailed"
                } else if !snapshot.planned_duration {
                    "IncompleteRun"
                } else if !execution.entry_evidence_integrity_ok {
                    "ReconciliationFailed"
                } else if snapshot.funding_unavailable_count > 0 {
                    "FundingUnavailable"
                } else if total_pnl.is_none() {
                    "CalendarBoundaryUnavailable"
                } else if !account_cash_equation_ok {
                    "ReconciliationFailed"
                } else {
                    "PASS"
                };
                let return_bps =
                    snapshot
                        .opening_equity_usd
                        .zip(total_pnl)
                        .and_then(|(opening, pnl)| {
                            (!opening.is_zero()).then_some(pnl * Decimal::from(10_000) / opening)
                        });
                reports.push(report_output(RunReportModel {
                    run_id: snapshot.run_id,
                    stablecoin_usd_mode: Some(interval.stablecoin_usd_mode),
                    fx_gating_role: Some(fx_gating_role(interval.stablecoin_usd_mode)),
                    effective_model_label: Some(interval.effective_model_label.clone()),
                    initial_capital_usd: snapshot.initial_capital_usd,
                    closed_realized_pnl_usd: snapshot.trade_close_attribution_usd,
                    open_liquidation_pnl_usd: snapshot
                        .ending_equity_usd
                        .map(|equity| equity - snapshot.initial_capital_usd),
                    total_pnl_usd: total_pnl,
                    ending_equity_usd: snapshot.ending_equity_usd,
                    total_fees_usd: snapshot.total_fees_usd,
                    funding_cash_flow_usd: snapshot.funding_cash_flow_usd,
                    trade_count: snapshot.trade_count,
                    fill_count: snapshot.fill_count,
                    reconciliation: reconciliation.into(),
                    return_bps,
                    run_count: 1,
                    report_kind: "CalendarDay".into(),
                    calendar_date: Some(date.to_string()),
                    account_cash_equation_ok,
                    pending_intent_count: 0,
                    active_mutex_count: 0,
                    funding_unavailable_count: snapshot.funding_unavailable_count,
                    unresolved_trade_count: u64::from(total_pnl.is_none()),
                    reference_mode: execution.reference_mode,
                    venue_latency_ms: execution.venue_latency_ms,
                    opportunity_count: execution.opportunity_count,
                    entry_decision_count: execution.entry_decision_count,
                    entry_decision_leg_count: execution.entry_decision_leg_count,
                    entry_evidence_integrity_ok: execution.entry_evidence_integrity_ok,
                    entry_fill_count: execution.entry_fill_count,
                    limit_fok_rejected_count: execution.limit_fok_rejected_count,
                    market_fok_rejected_count: execution.market_fok_rejected_count,
                    book_unavailable_count: execution.book_unavailable_count,
                    ws_continuity_unavailable_count: execution.ws_continuity_unavailable_count,
                    fx_unavailable_count: execution.fx_unavailable_count,
                    recovery_fill_count: execution.recovery_fill_count,
                    recovery_fees_usd: execution.recovery_fees_usd,
                    recovery_pnl_usd: execution.recovery_pnl_usd,
                    normal_exit_fill_count: execution.normal_exit_fill_count,
                    normal_exit_fees_usd: execution.normal_exit_fees_usd,
                    normal_exit_pnl_usd: execution.normal_exit_pnl_usd,
                    actual_account_pnl_status: unavailable_public_data_only(),
                })?);
                if date >= end_date {
                    break;
                }
                let Some(next) = date.succ_opt() else {
                    break;
                };
                date = next;
            }
        }
        Ok(reports)
    }

    pub fn write_all(&self, directory: impl AsRef<Path>) -> Result<ReportOutput, ReportError> {
        let output = self.run_report()?;
        let calendars = self.calendar_reports()?;
        let mut date_counts = BTreeMap::new();
        for calendar in &calendars {
            *date_counts
                .entry(calendar.model.calendar_date.clone().unwrap_or_default())
                .or_insert(0_u64) += 1;
        }
        for calendar in &calendars {
            let date = calendar.model.calendar_date.as_deref().unwrap_or("unknown");
            validate_report_path_component("calendar_date", date)?;
            validate_report_path_component("run_id", &calendar.model.run_id)?;
        }

        // Validate every data-derived path before creating even the fixed files.
        fs::create_dir_all(directory.as_ref())?;
        fs::write(directory.as_ref().join("paper-run.md"), &output.markdown)?;
        fs::write(directory.as_ref().join("paper-run.csv"), &output.csv)?;
        fs::write(directory.as_ref().join("paper-run.json"), &output.json_text)?;
        for calendar in calendars {
            let date = calendar.model.calendar_date.as_deref().unwrap_or("unknown");
            let mut day_dir = directory.as_ref().join("calendar").join(date);
            if date_counts.get(date).copied().unwrap_or_default() > 1 {
                day_dir = day_dir.join(&calendar.model.run_id);
            }
            fs::create_dir_all(&day_dir)?;
            fs::write(day_dir.join("paper-calendar.md"), &calendar.markdown)?;
            fs::write(day_dir.join("paper-calendar.csv"), &calendar.csv)?;
            fs::write(day_dir.join("paper-calendar.json"), &calendar.json_text)?;
        }
        Ok(output)
    }
}

fn report_output(model: RunReportModel) -> Result<ReportOutput, ReportError> {
    let markdown = render_markdown(&model);
    let csv = render_csv(&model);
    let json_text = serde_json::to_string(&model)?;
    Ok(ReportOutput {
        model: model.clone(),
        json: model.clone(),
        csv_model: model,
        markdown,
        csv,
        json_text,
    })
}

fn validate_report_path_component(field: &'static str, value: &str) -> Result<(), ReportError> {
    let is_portable_component = !value.is_empty()
        && value != "."
        && value != ".."
        && !value.ends_with('.')
        && !value.ends_with(' ')
        && !value
            .chars()
            .any(|character| matches!(character, '/' | '\\' | ':') || character.is_control());
    let mut components = Path::new(value).components();
    if is_portable_component
        && matches!(components.next(), Some(std::path::Component::Normal(_)))
        && components.next().is_none()
    {
        Ok(())
    } else {
        Err(ReportError::UnsafePathComponent {
            field,
            value: value.to_owned(),
        })
    }
}

fn shanghai_date(utc_ms: i64) -> chrono::NaiveDate {
    let offset = FixedOffset::east_opt(8 * 3_600).expect("valid Shanghai offset");
    let timestamp = offset
        .timestamp_millis_opt(utc_ms)
        .single()
        .unwrap_or_else(|| offset.timestamp_millis_opt(0).single().expect("Unix epoch"));
    timestamp.date_naive()
}

fn shanghai_day_bounds(date: chrono::NaiveDate) -> (i64, i64) {
    let offset = FixedOffset::east_opt(8 * 3_600).expect("valid Shanghai offset");
    let start_local = date.and_hms_opt(0, 0, 0).expect("valid local midnight");
    let next_date = date.succ_opt().unwrap_or(date);
    let end_local = next_date
        .and_hms_opt(0, 0, 0)
        .expect("valid next local midnight");
    let start = offset
        .from_local_datetime(&start_local)
        .single()
        .expect("fixed offset has one local mapping");
    let end = offset
        .from_local_datetime(&end_local)
        .single()
        .expect("fixed offset has one local mapping");
    (start.timestamp_millis(), end.timestamp_millis())
}

fn render_markdown(model: &RunReportModel) -> String {
    format!(
        "# Paper MVP {} {}\n\n- Calendar date: {}\n- stablecoin_usd_mode={}\n- fx_gating_role={}\n- Effective model label: {}\n- Initial capital: {} USD\n- Closed realized PnL: {} USD\n- Open liquidation PnL: {}\n- Total PnL: {}\n- Ending equity: {}\n- Fees: {} USD\n- Funding cash flow: {} USD\n- Trades/fills: {}/{}\n- Return: {}\n- Run count: {}\n- Account cash equation: {}\n- Pending intents: {}\n- Active mutexes: {}\n- Funding unavailable: {}\n- Unresolved trades: {}\n- Reconciliation: {}\n\n## Execution breakdown\n\n- Reference mode: {}\n- Venue latency (HL/GRVT/Lighter): {}/{}/{} ms\n- Opportunities: {}\n- Entry decisions: {}\n- Entry decision legs: {}\n- Entry evidence integrity: {}\n- Entry fills: {}\n- Limit FOK rejected: {}\n- Market FOK rejected: {}\n- Book unavailable: {}\n- WS continuity unavailable: {}\n- FX unavailable: {}\n- Recovery fills: {}\n- Recovery fees: {} USD\n- Recovery PnL: {}\n- Normal exit fills: {}\n- Normal exit fees: {} USD\n- Normal exit PnL: {}\n- actual_account_pnl_status={}\n",
        model.run_id,
        model.report_kind,
        model.calendar_date.as_deref().unwrap_or("N/A"),
        model
            .stablecoin_usd_mode
            .map(StablecoinUsdMode::as_str)
            .unwrap_or("N/A"),
        model
            .fx_gating_role
            .map(FxGatingRole::as_str)
            .unwrap_or("N/A"),
        model.effective_model_label.as_deref().unwrap_or("N/A"),
        decimal_text(model.initial_capital_usd),
        decimal_text(model.closed_realized_pnl_usd),
        optional_decimal(model.open_liquidation_pnl_usd, " USD"),
        optional_decimal(model.total_pnl_usd, " USD"),
        optional_decimal(model.ending_equity_usd, " USD"),
        decimal_text(model.total_fees_usd),
        decimal_text(model.funding_cash_flow_usd),
        model.trade_count,
        model.fill_count,
        optional_decimal(model.return_bps, " bps"),
        model.run_count,
        if model.account_cash_equation_ok {
            "PASS"
        } else {
            "FAIL"
        },
        model.pending_intent_count,
        model.active_mutex_count,
        model.funding_unavailable_count,
        model.unresolved_trade_count,
        model.reconciliation,
        reference_mode_text(model.reference_mode),
        optional_u64(model.venue_latency_ms.hyperliquid_xyz),
        optional_u64(model.venue_latency_ms.grvt),
        optional_u64(model.venue_latency_ms.lighter_standard),
        model.opportunity_count,
        model.entry_decision_count,
        model.entry_decision_leg_count,
        if model.entry_evidence_integrity_ok {
            "PASS"
        } else {
            "FAIL"
        },
        model.entry_fill_count,
        model.limit_fok_rejected_count,
        model.market_fok_rejected_count,
        model.book_unavailable_count,
        model.ws_continuity_unavailable_count,
        model.fx_unavailable_count,
        model.recovery_fill_count,
        decimal_text(model.recovery_fees_usd),
        optional_decimal(model.recovery_pnl_usd, " USD"),
        model.normal_exit_fill_count,
        decimal_text(model.normal_exit_fees_usd),
        optional_decimal(model.normal_exit_pnl_usd, " USD"),
        model.actual_account_pnl_status,
    )
}

const fn fx_gating_role(mode: StablecoinUsdMode) -> FxGatingRole {
    match mode {
        StablecoinUsdMode::Parity => FxGatingRole::DiagnosticOnly,
        StablecoinUsdMode::PublicFx => FxGatingRole::Blocking,
    }
}

fn render_csv(model: &RunReportModel) -> String {
    format!(
        "run_id,initial_capital_usd,closed_realized_pnl_usd,open_liquidation_pnl_usd,total_pnl_usd,ending_equity_usd,total_fees_usd,funding_cash_flow_usd,trade_count,fill_count,reconciliation,return_bps,run_count,report_kind,calendar_date,account_cash_equation_ok,pending_intent_count,active_mutex_count,funding_unavailable_count,unresolved_trade_count,reference_mode,hyperliquid_xyz_latency_ms,grvt_latency_ms,lighter_standard_latency_ms,opportunity_count,entry_decision_count,entry_decision_leg_count,entry_evidence_integrity_ok,entry_fill_count,limit_fok_rejected_count,market_fok_rejected_count,book_unavailable_count,ws_continuity_unavailable_count,fx_unavailable_count,recovery_fill_count,recovery_fees_usd,recovery_pnl_usd,normal_exit_fill_count,normal_exit_fees_usd,normal_exit_pnl_usd,actual_account_pnl_status,stablecoin_usd_mode,fx_gating_role,effective_model_label\n{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{}\n",
        model.run_id,
        decimal_text(model.initial_capital_usd),
        decimal_text(model.closed_realized_pnl_usd),
        model.open_liquidation_pnl_usd.map(decimal_text).unwrap_or_default(),
        model.total_pnl_usd.map(decimal_text).unwrap_or_default(),
        model.ending_equity_usd.map(decimal_text).unwrap_or_default(),
        decimal_text(model.total_fees_usd),
        decimal_text(model.funding_cash_flow_usd),
        model.trade_count,
        model.fill_count,
        model.reconciliation,
        model.return_bps.map(decimal_text).unwrap_or_default(),
        model.run_count,
        model.report_kind,
        model.calendar_date.as_deref().unwrap_or_default(),
        model.account_cash_equation_ok,
        model.pending_intent_count,
        model.active_mutex_count,
        model.funding_unavailable_count,
        model.unresolved_trade_count,
        reference_mode_text(model.reference_mode),
        model
            .venue_latency_ms
            .hyperliquid_xyz
            .map(|value| value.to_string())
            .unwrap_or_default(),
        model
            .venue_latency_ms
            .grvt
            .map(|value| value.to_string())
            .unwrap_or_default(),
        model
            .venue_latency_ms
            .lighter_standard
            .map(|value| value.to_string())
            .unwrap_or_default(),
        model.opportunity_count,
        model.entry_decision_count,
        model.entry_decision_leg_count,
        model.entry_evidence_integrity_ok,
        model.entry_fill_count,
        model.limit_fok_rejected_count,
        model.market_fok_rejected_count,
        model.book_unavailable_count,
        model.ws_continuity_unavailable_count,
        model.fx_unavailable_count,
        model.recovery_fill_count,
        decimal_text(model.recovery_fees_usd),
        model.recovery_pnl_usd.map(decimal_text).unwrap_or_default(),
        model.normal_exit_fill_count,
        decimal_text(model.normal_exit_fees_usd),
        model.normal_exit_pnl_usd.map(decimal_text).unwrap_or_default(),
        model.actual_account_pnl_status,
        model
            .stablecoin_usd_mode
            .map(StablecoinUsdMode::as_str)
            .unwrap_or_default(),
        model
            .fx_gating_role
            .map(FxGatingRole::as_str)
            .unwrap_or_default(),
        model.effective_model_label.as_deref().unwrap_or_default(),
    )
}

fn unavailable_public_data_only() -> String {
    "UnavailablePublicDataOnly".into()
}

fn reference_mode_text(mode: Option<ReferenceMode>) -> &'static str {
    match mode {
        Some(ReferenceMode::Zero) => "zero",
        Some(ReferenceMode::Adaptive) => "adaptive",
        None => "Unavailable",
    }
}

fn optional_u64(value: Option<u64>) -> String {
    value
        .map(|value| value.to_string())
        .unwrap_or_else(|| "Unavailable".into())
}

fn optional_decimal(value: Option<Decimal>, suffix: &str) -> String {
    value
        .map(|value| format!("{}{suffix}", decimal_text(value)))
        .unwrap_or_else(|| "Unavailable".into())
}

fn decimal_text(value: Decimal) -> String {
    value.normalize().to_string()
}
