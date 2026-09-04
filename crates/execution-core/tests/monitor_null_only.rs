//! Type-system / module boundary: app-monitor only constructs NullExecution.

use core_domain::{
    CanonicalInstrumentId, Direction, DomainOrder, IngestSeq, PairId, StateId, StateIdParts,
    VenueId,
};
use execution_core::{
    AckStatus, ExecutionPort, IntentId, NullExecution, OrderIntent, SimExecution, M0_PORT_KINDS,
};
use rust_decimal_macros::dec;

fn sample_intent(risk_approved: bool) -> OrderIntent {
    let inst = CanonicalInstrumentId::from_static("equity:US:NVDA");
    let a = VenueId::from_static("hyperliquid_xyz");
    let b = VenueId::from_static("lighter_standard");
    let pair_id = PairId::new(inst, a, b);
    let state_id = StateId::compute(&StateIdParts {
        run_id: "test",
        instrument: inst,
        pair_id,
        book_generation_a: 1,
        local_version_a: 1,
        book_generation_b: 1,
        local_version_b: 1,
        fx_version_set: "fx1",
        fee_version: "fee1",
        config_version: "cfg1",
    });
    let risk_notional_usd = dec!(1000);
    let notional_le = 1000u64.to_le_bytes();
    let intent_id = IntentId::compute(&pair_id, &state_id, Direction::SellABuyB, &notional_le);
    OrderIntent {
        intent_id,
        domain_order: DomainOrder::new(IngestSeq(1), 50, 0),
        pair_id,
        state_id,
        opportunity_id: None,
        direction: Direction::SellABuyB,
        risk_notional_usd,
        common_canonical_qty: dec!(1),
        risk_approved,
    }
}

/// Compile-time module: `app_monitor::execution::default_port() -> NullExecution`
#[test]
fn monitor_binary_links_null_execution_only() {
    let port = app_monitor::execution::default_port();

    // Type assertion: return type is NullExecution, not dyn ExecutionPort / Sim.
    fn assert_is_null_execution(_: &NullExecution) {}
    assert_is_null_execution(&port);

    // Same type as NullExecution::new()
    let _: NullExecution = port;
}

#[tokio::test]
async fn null_execution_returns_noop_for_risk_approved() {
    let port = app_monitor::execution::default_port();
    let intent = sample_intent(true);
    let ack = port.execute(intent.clone()).await.expect("execute");
    assert_eq!(ack.intent_id, intent.intent_id);
    assert_eq!(ack.status, AckStatus::Noop);
    assert_eq!(ack.ack_time_ns, 0);
}

#[tokio::test]
async fn null_execution_rejects_unapproved_intent() {
    let port = NullExecution::new();
    let intent = sample_intent(false);
    let err = port.execute(intent).await.expect_err("must reject");
    assert!(matches!(
        err,
        execution_core::ExecutionError::NotRiskApproved
    ));
}

#[tokio::test]
async fn sim_execution_accepts_with_sim_clock() {
    let sim = SimExecution::new(1_000_000);
    let intent = sample_intent(true);
    let ack = sim.execute(intent.clone()).await.expect("sim execute");
    assert_eq!(ack.status, AckStatus::Accepted);
    assert_eq!(ack.ack_time_ns, 1_000_000);
    assert_eq!(sim.accepted_count(), 1);

    sim.advance_ns(500);
    let ack2 = sim.execute(sample_intent(true)).await.expect("second");
    assert_eq!(ack2.ack_time_ns, 1_000_500);
}

#[test]
fn m0_port_kinds_are_null_and_sim_only() {
    assert_eq!(M0_PORT_KINDS, &["NullExecution", "SimExecution"]);
    assert!(!M0_PORT_KINDS
        .iter()
        .any(|k| k.to_lowercase().contains("live")));
}
