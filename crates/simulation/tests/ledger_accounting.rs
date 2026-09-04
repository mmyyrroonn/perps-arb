//! Task 7: simulation ledger cash components and realized PnL accounting.
//!
//! ```text
//! sim_realized_pnl_usd
//!   = gross_closed_path_pnl_usd
//!   - fees_usd
//!   - slippage_usd
//!   - latency_adverse_usd
//!   - funding_usd
//!   - failure_recovery_usd
//! actual_realized_pnl_status = UnavailablePublicDataOnly
//! ```
//!
//! Completed non-flat is an invariant failure. Incomplete/non-flat has no
//! realized PnL number.

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use simulation::{
    build_simulation_ledger_row, sim_realized_pnl_usd, LedgerCashComponents, LedgerError,
    SimulationLedgerRow, ACTUAL_REALIZED_PNL_STATUS_UNAVAILABLE,
};

fn components() -> LedgerCashComponents {
    // Hand numbers: gross 100 − fees 12 − slip 8 − funding 3 − recovery 7 = 70
    LedgerCashComponents {
        gross_closed_path_pnl_usd: dec!(100),
        fees_usd: dec!(12),
        slippage_usd: dec!(8),
        latency_adverse_usd: dec!(0),
        funding_usd: dec!(3),
        failure_recovery_usd: dec!(7),
    }
}

#[test]
fn sim_realized_exact_decimal_subtraction() {
    let c = components();
    let realized = sim_realized_pnl_usd(&c);
    assert_eq!(realized, dec!(70));
    // No rounding: recompute component-wise with exact Decimal.
    let manual = c.gross_closed_path_pnl_usd
        - c.fees_usd
        - c.slippage_usd
        - c.latency_adverse_usd
        - c.funding_usd
        - c.failure_recovery_usd;
    assert_eq!(realized, manual);
}

#[test]
fn completed_flat_row_has_components_and_unavailable_actual() {
    let c = components();
    let row = build_simulation_ledger_row(
        "sample_aa",
        "opp_bb",
        true, // completed
        true, // flat
        Some(c.clone()),
        None,
    )
    .expect("completed flat must build");

    assert_eq!(
        row,
        SimulationLedgerRow {
            sample_id: "sample_aa".into(),
            opportunity_id: "opp_bb".into(),
            status: "Completed".into(),
            gross_pnl_usd: Some(dec!(100).normalize().to_string()),
            fees_usd: Some(dec!(12).normalize().to_string()),
            slippage_usd: Some(dec!(8).normalize().to_string()),
            latency_adverse_usd: Some(dec!(0).normalize().to_string()),
            funding_usd: Some(dec!(3).normalize().to_string()),
            failure_recovery_usd: Some(dec!(7).normalize().to_string()),
            sim_realized_pnl_usd: Some(dec!(70).normalize().to_string()),
            actual_realized_pnl_status: ACTUAL_REALIZED_PNL_STATUS_UNAVAILABLE.into(),
            flat: true,
            incomplete_reason: None,
        }
    );
    assert_eq!(row.actual_realized_pnl_status, "UnavailablePublicDataOnly");
    // Parse back exact Decimals — presentation strings must round-trip.
    let realized: Decimal = row.sim_realized_pnl_usd.unwrap().parse().unwrap();
    assert_eq!(realized, dec!(70));
}

#[test]
fn incomplete_has_reason_and_no_realized_pnl() {
    let row = build_simulation_ledger_row(
        "sample_x",
        "opp_y",
        false, // incomplete
        false, // not flat
        None,
        Some("NotFlat".into()),
    )
    .expect("incomplete must build");

    assert_eq!(row.status, "Incomplete");
    assert!(!row.flat);
    assert_eq!(row.incomplete_reason.as_deref(), Some("NotFlat"));
    assert!(row.sim_realized_pnl_usd.is_none());
    assert!(row.gross_pnl_usd.is_none());
    assert!(row.fees_usd.is_none());
    assert!(row.slippage_usd.is_none());
    assert!(row.latency_adverse_usd.is_none());
    assert!(row.funding_usd.is_none());
    assert!(row.failure_recovery_usd.is_none());
    assert_eq!(
        row.actual_realized_pnl_status,
        ACTUAL_REALIZED_PNL_STATUS_UNAVAILABLE
    );
}

#[test]
fn completed_non_flat_is_invariant_failure() {
    let err = build_simulation_ledger_row(
        "s",
        "o",
        true,  // completed
        false, // non-flat — forbidden
        Some(components()),
        None,
    )
    .expect_err("completed non-flat must fail");
    assert_eq!(err, LedgerError::CompletedNonFlat);
}

#[test]
fn every_row_status_is_unavailable_public_data_only() {
    let completed =
        build_simulation_ledger_row("a", "b", true, true, Some(components()), None).unwrap();
    let incomplete =
        build_simulation_ledger_row("c", "d", false, true, None, Some("MissingExitState".into()))
            .unwrap();
    for row in [completed, incomplete] {
        assert_eq!(row.actual_realized_pnl_status, "UnavailablePublicDataOnly");
    }
}
