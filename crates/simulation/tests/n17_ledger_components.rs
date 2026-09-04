use rust_decimal_macros::dec;
use simulation::{build_simulation_ledger_row, sim_realized_pnl_usd, LedgerCashComponents};

#[test]
fn latency_adverse_and_funding_are_distinct_and_each_subtracted_once() {
    let components = LedgerCashComponents {
        gross_closed_path_pnl_usd: dec!(100),
        fees_usd: dec!(10),
        slippage_usd: dec!(5),
        latency_adverse_usd: dec!(2),
        funding_usd: dec!(3),
        failure_recovery_usd: dec!(4),
    };

    assert_eq!(sim_realized_pnl_usd(&components), dec!(76));
    let row =
        build_simulation_ledger_row("sample", "opportunity", true, true, Some(components), None)
            .unwrap();
    assert_eq!(row.latency_adverse_usd.as_deref(), Some("2"));
    assert_eq!(row.funding_usd.as_deref(), Some("3"));
    assert_eq!(row.sim_realized_pnl_usd.as_deref(), Some("76"));
}

#[test]
fn legacy_ledger_json_defaults_new_latency_field_without_reclassifying_funding() {
    let components: LedgerCashComponents = serde_json::from_str(
        r#"{
            "gross_closed_path_pnl_usd":"10",
            "fees_usd":"1",
            "slippage_usd":"2",
            "funding_usd":"3",
            "failure_recovery_usd":"4"
        }"#,
    )
    .unwrap();
    assert_eq!(components.latency_adverse_usd, dec!(0));
    assert_eq!(components.funding_usd, dec!(3));
    assert_eq!(sim_realized_pnl_usd(&components), dec!(0));

    let row: simulation::SimulationLedgerRow = serde_json::from_str(
        r#"{
            "sample_id":"legacy-sample",
            "opportunity_id":"legacy-opportunity",
            "status":"Completed",
            "gross_pnl_usd":"10",
            "fees_usd":"1",
            "slippage_usd":"2",
            "funding_usd":"3",
            "failure_recovery_usd":"4",
            "sim_realized_pnl_usd":"0",
            "actual_realized_pnl_status":"UnavailablePublicDataOnly",
            "flat":true,
            "incomplete_reason":null
        }"#,
    )
    .unwrap();
    assert_eq!(row.latency_adverse_usd, None);
    assert_eq!(row.funding_usd.as_deref(), Some("3"));
    assert_eq!(row.sim_realized_pnl_usd.as_deref(), Some("0"));
}
