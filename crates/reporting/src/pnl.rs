//! Simulation ledger CSV + PnL projection helpers (V8 Section 3 / Task 9).
//!
//! ```text
//! sim_realized_pnl_usd
//!   = gross_closed_path_pnl_usd - fees - slippage - latency adverse - funding - failure recovery
//! actual_realized_pnl_status = UnavailablePublicDataOnly
//! ```
//!
//! Negative executable net with positive cost must never surface as positive
//! realized PnL. Cost is never mirrored into PnL fields.

use rust_decimal::Decimal;
use std::str::FromStr;

pub use simulation::{
    build_simulation_ledger_row, sim_realized_pnl_usd, LedgerCashComponents, LedgerError,
    SimulationLedgerRow, ACTUAL_REALIZED_PNL_STATUS_UNAVAILABLE,
};

/// Render `simulation_ledger.csv`.
pub fn render_simulation_ledger_csv(rows: &[SimulationLedgerRow]) -> String {
    let mut out = String::from(
        "sample_id,opportunity_id,status,gross_pnl_usd,fees_usd,slippage_usd,latency_adverse_usd,funding_usd,failure_recovery_usd,sim_realized_pnl_usd,actual_realized_pnl_status,flat,incomplete_reason\n",
    );
    for r in rows {
        out.push_str(&format!(
            "{},{},{},{},{},{},{},{},{},{},{},{},{}\n",
            esc(&r.sample_id),
            esc(&r.opportunity_id),
            esc(&r.status),
            opt(&r.gross_pnl_usd),
            opt(&r.fees_usd),
            opt(&r.slippage_usd),
            opt(&r.latency_adverse_usd),
            opt(&r.funding_usd),
            opt(&r.failure_recovery_usd),
            opt(&r.sim_realized_pnl_usd),
            esc(&r.actual_realized_pnl_status),
            r.flat,
            opt(&r.incomplete_reason),
        ));
    }
    out
}

fn opt(v: &Option<String>) -> String {
    match v {
        Some(s) => esc(s),
        None => String::new(),
    }
}

fn esc(s: &str) -> String {
    if s.contains(',') || s.contains('"') || s.contains('\n') {
        format!("\"{}\"", s.replace('"', "\"\""))
    } else {
        s.to_string()
    }
}

/// Exact Decimal sum of `sim_realized_pnl_usd` over completed rows (None skipped).
pub fn sum_sim_realized_pnl_usd(rows: &[SimulationLedgerRow]) -> Decimal {
    let mut total = Decimal::ZERO;
    for r in rows {
        if let Some(s) = &r.sim_realized_pnl_usd {
            if let Ok(d) = Decimal::from_str(s) {
                total += d;
            }
        }
    }
    total
}

/// Regression guard: when executable net is negative and full cost is positive,
/// realized / report PnL must not be positive (cost must never appear as profit).
pub fn assert_negative_net_positive_cost_not_positive_pnl(
    executable_net_bps: Decimal,
    full_cost_bps: Decimal,
    report_pnl: Decimal,
) -> bool {
    if executable_net_bps < Decimal::ZERO && full_cost_bps > Decimal::ZERO {
        report_pnl <= Decimal::ZERO
    } else {
        true
    }
}

/// Build a completed ledger row from cash components (wrapper).
pub fn completed_ledger_row(
    sample_id: impl Into<String>,
    opportunity_id: impl Into<String>,
    components: LedgerCashComponents,
) -> SimulationLedgerRow {
    build_simulation_ledger_row(
        sample_id,
        opportunity_id,
        true,
        true,
        Some(components),
        None,
    )
    .expect("completed flat ledger")
}

/// Incomplete ledger row with reason (no realized number).
pub fn incomplete_ledger_row(
    sample_id: impl Into<String>,
    opportunity_id: impl Into<String>,
    flat: bool,
    reason: impl Into<String>,
) -> SimulationLedgerRow {
    build_simulation_ledger_row(
        sample_id,
        opportunity_id,
        false,
        flat,
        None,
        Some(reason.into()),
    )
    .expect("incomplete ledger")
}

/// Convert stage-50 bps fields into cash components for public ledger projection.
///
/// Stage payloads store cost components in bps of risk notional, not path cash.
/// Gross closed-path PnL is not persisted on stage-50; use `gross_pnl_usd` when
/// known, else `Decimal::ZERO` so realized equals −(fees+slip+funding+recovery)
/// and cost is never shown as positive profit.
pub fn cash_components_from_cost_bps(
    risk_notional_usd: Decimal,
    zero_latency_exec_bps: Option<Decimal>,
    latency_adverse_bps: Option<Decimal>,
    failure_recovery_bps: Option<Decimal>,
    gross_pnl_usd: Decimal,
) -> LedgerCashComponents {
    let scale = if risk_notional_usd > Decimal::ZERO {
        risk_notional_usd / Decimal::from(10_000u32)
    } else {
        Decimal::ZERO
    };
    let zero = zero_latency_exec_bps.unwrap_or(Decimal::ZERO) * scale;
    let adverse = latency_adverse_bps.unwrap_or(Decimal::ZERO) * scale;
    let recovery = failure_recovery_bps.unwrap_or(Decimal::ZERO) * scale;
    // zero_latency = fees + slippage; split entirely into fees (slippage 0) so
    // totals are preserved exactly without inventing a fee/slip ratio.
    LedgerCashComponents {
        gross_closed_path_pnl_usd: gross_pnl_usd,
        fees_usd: zero,
        slippage_usd: Decimal::ZERO,
        latency_adverse_usd: adverse,
        funding_usd: Decimal::ZERO,
        failure_recovery_usd: recovery,
    }
}

/// Ensure every ledger row carries UnavailablePublicDataOnly.
pub fn actual_status_ok(rows: &[SimulationLedgerRow]) -> bool {
    rows.iter()
        .all(|r| r.actual_realized_pnl_status == ACTUAL_REALIZED_PNL_STATUS_UNAVAILABLE)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn ledger_csv_header() {
        let row = completed_ledger_row(
            "s1",
            "o1",
            LedgerCashComponents {
                gross_closed_path_pnl_usd: dec!(10),
                fees_usd: dec!(1),
                slippage_usd: dec!(1),
                latency_adverse_usd: dec!(0),
                funding_usd: dec!(1),
                failure_recovery_usd: dec!(1),
            },
        );
        let csv = render_simulation_ledger_csv(&[row]);
        assert_eq!(
            csv.lines().next().unwrap(),
            "sample_id,opportunity_id,status,gross_pnl_usd,fees_usd,slippage_usd,latency_adverse_usd,funding_usd,failure_recovery_usd,sim_realized_pnl_usd,actual_realized_pnl_status,flat,incomplete_reason"
        );
        assert!(csv.contains("UnavailablePublicDataOnly"));
        assert!(csv.contains("6")); // 10-1-1-1-1
    }

    #[test]
    fn negative_net_positive_cost_guard() {
        assert!(assert_negative_net_positive_cost_not_positive_pnl(
            dec!(-5),
            dec!(20),
            dec!(0)
        ));
        assert!(assert_negative_net_positive_cost_not_positive_pnl(
            dec!(-5),
            dec!(20),
            dec!(-3)
        ));
        assert!(!assert_negative_net_positive_cost_not_positive_pnl(
            dec!(-5),
            dec!(20),
            dec!(20) // cost wrongly used as PnL
        ));
    }
}
