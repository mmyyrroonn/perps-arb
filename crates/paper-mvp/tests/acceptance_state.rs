use paper_mvp::{
    all_core_scopes, ns, AcceptanceState, BookKey, ClockAcceptanceEvidence, FxGatingRole, FxPair,
    QualifiedReadyGate, ReadinessReason, StablecoinUsdMode, Ticker, Venue,
};
use std::time::Duration;

fn mark_all_ready(state: &mut AcceptanceState, at: paper_mvp::MonotonicNs) {
    for venue in Venue::ALL {
        for ticker in Ticker::ALL {
            state.mark_feed_ready_at(BookKey::new(venue, ticker), at);
        }
    }
    for scope in all_core_scopes() {
        state.mark_scope_ready_at(scope, at);
    }
    state.mark_fx_ready_at(FxPair::UsdtUsd, at);
    state.mark_fx_ready_at(FxPair::UsdcUsd, at);
    state.mark_reference_heartbeat(at);
    state.mark_opportunity_heartbeat(at);
    state.set_funding_calendar_healthy(true);
    state.set_ledger_healthy(true);
    state.set_clock_evidence(clock_evidence(true, 2, 0));
}

#[test]
fn qualified_ready_accumulates_only_eligible_intervals_and_stops_at_one_hour() {
    let mut gate = QualifiedReadyGate::new(Duration::from_secs(3_600));
    gate.observe(ns(0), false);
    gate.observe(ns(1_000_000_000), true);
    gate.observe(ns(2_000_000_000), false);
    assert_eq!(gate.elapsed(), Duration::from_secs(1));

    gate.observe(ns(3_000_000_000), true);
    gate.observe(ns(3_603_000_000_000), true);
    assert_eq!(gate.elapsed(), Duration::from_secs(3_600));
    assert!(gate.complete());
}

#[test]
fn readiness_requires_all_18_feeds_18_scopes_two_fx_and_both_heartbeats() {
    let mut state = AcceptanceState::one_hour();
    for venue in Venue::ALL {
        for ticker in Ticker::ALL {
            state.mark_feed_ready(BookKey::new(venue, ticker));
        }
    }
    for scope in all_core_scopes() {
        state.mark_scope_ready(scope);
    }
    state.mark_fx_ready(FxPair::UsdtUsd);
    assert!(!state.qualified_ready());
    state.mark_fx_ready(FxPair::UsdcUsd);
    state.mark_reference_heartbeat(ns(1));
    state.set_funding_calendar_healthy(true);
    state.mark_opportunity_heartbeat(ns(1));
    state.set_ledger_healthy(true);
    state.set_clock_evidence(clock_evidence(true, 2, 0));
    assert!(state.qualified_ready());
    let report = state.report();
    assert_eq!(report.ready_feed_count, 18);
    assert_eq!(report.ready_scope_count, 18);
    assert_eq!(report.ready_fx_count, 2);
    assert!(report.no_synthetic_facts);
    assert!(report.no_real_execution);
}

#[test]
fn parity_readiness_keeps_public_fx_outages_diagnostic_only() {
    let mut state =
        AcceptanceState::with_target_and_mode(Duration::from_secs(10), StablecoinUsdMode::Parity);
    for venue in Venue::ALL {
        for ticker in Ticker::ALL {
            state.mark_feed_ready_at(BookKey::new(venue, ticker), ns(0));
        }
    }
    for scope in all_core_scopes() {
        state.mark_scope_ready_at(scope, ns(0));
    }
    state.mark_fx_unready_with_reason(FxPair::UsdtUsd, ReadinessReason::FxStale);
    state.mark_fx_unready_with_reason(FxPair::UsdcUsd, ReadinessReason::FxUnpriced);
    state.mark_reference_heartbeat(ns(0));
    state.mark_opportunity_heartbeat(ns(0));
    state.set_funding_calendar_healthy(true);
    state.set_ledger_healthy(true);
    state.set_clock_evidence(clock_evidence(true, 2, 0));
    state.observe(ns(0));

    let report = state.report();
    assert!(report.qualified_ready);
    assert_eq!(report.stablecoin_usd_mode, StablecoinUsdMode::Parity);
    assert_eq!(report.fx_gating_role, FxGatingRole::DiagnosticOnly);
    assert!(report.fx_blocking_reasons.is_empty());
    assert_eq!(report.diagnostic_only_fx.len(), 2);
}

#[test]
fn interruptions_and_ledger_fatal_stop_qualified_accumulation() {
    let mut state = AcceptanceState::with_target(Duration::from_secs(10));
    mark_all_ready(&mut state, ns(0));
    state.observe(ns(0));
    mark_all_ready(&mut state, ns(1_000_000_000));
    state.observe(ns(1_000_000_000));
    state.record_interruption("feed_gap");
    state.observe(ns(2_000_000_000));
    state.observe(ns(3_000_000_000));
    assert_eq!(state.report().qualified_ready_elapsed_ms, 1_000);
    assert_eq!(state.report().interruptions, 1);

    state.clear_interruptions();
    state.set_ledger_healthy(false);
    state.observe(ns(4_000_000_000));
    state.observe(ns(5_000_000_000));
    assert_eq!(state.report().qualified_ready_elapsed_ms, 1_000);
}

#[test]
fn stale_inputs_and_time_regressions_never_accumulate_qualified_time() {
    let mut state = AcceptanceState::with_target(Duration::from_secs(10));
    mark_all_ready(&mut state, ns(0));
    state.observe(ns(0));
    state.observe(ns(3_000_000_000));
    assert_eq!(state.report().ready_feed_count, 0);
    assert_eq!(state.report().ready_scope_count, 0);
    assert!(!state.report().qualified_ready);
    state.observe(ns(1_000_000_000));
    assert_eq!(state.report().time_regressions, 1);
    assert_eq!(state.report().qualified_ready_elapsed_ms, 0);
}

#[test]
fn database_metrics_and_coverage_are_machine_readable_json() {
    let mut state = AcceptanceState::one_hour();
    state.set_database_metrics(12_345, 678, 99);
    let json = serde_json::to_string(&state.report()).unwrap();
    assert!(json.contains("\"database_bytes\":12345"));
    assert!(json.contains("\"wal_bytes\":678"));
    assert!(json.contains("\"database_rows\":99"));
    assert!(json.contains("\"qualified_ready_elapsed_ms\":0"));
}
#[test]
fn safety_claims_and_coverage_are_derived_from_observations() {
    let mut state = AcceptanceState::with_target(Duration::from_secs(10));
    mark_all_ready(&mut state, ns(0));
    state.observe(ns(0));
    mark_all_ready(&mut state, ns(1_000_000_000));
    state.observe(ns(1_000_000_000));
    let report = state.report();
    assert_eq!(report.minimum_feed_coverage_bps, 10_000);
    assert_eq!(report.minimum_scope_coverage_bps, 10_000);
    assert_eq!(report.minimum_fx_coverage_bps, 10_000);
    assert_eq!(report.reference_heartbeat_coverage_bps, 10_000);
    assert_eq!(report.opportunity_heartbeat_coverage_bps, 10_000);

    state.record_synthetic_fact();
    state.record_real_execution_attempt();
    let report = state.report();
    assert_eq!(report.synthetic_fact_count, 1);
    assert_eq!(report.real_execution_attempt_count, 1);
    assert!(!report.no_synthetic_facts);
    assert!(!report.no_real_execution);
}

#[test]
fn coverage_window_starts_at_first_all_ready_instead_of_process_start() {
    let mut state = AcceptanceState::with_target(Duration::from_secs(10));
    state.observe(ns(0));
    state.observe(ns(9_000_000_000));

    mark_all_ready(&mut state, ns(10_000_000_000));
    state.observe(ns(10_000_000_000));
    mark_all_ready(&mut state, ns(11_000_000_000));
    state.observe(ns(11_000_000_000));

    let report = state.report();
    assert_eq!(report.first_all_ready_ms, Some(10_000));
    assert_eq!(report.coverage_elapsed_ms, 1_000);
    assert_eq!(report.minimum_feed_coverage_bps, 10_000);
    assert_eq!(report.minimum_scope_coverage_bps, 10_000);
    assert_eq!(report.minimum_fx_coverage_bps, 10_000);
}

#[test]
fn longest_feed_outage_is_measured_inside_the_qualified_enclosing_window() {
    let mut state = AcceptanceState::with_target(Duration::from_secs(10));
    mark_all_ready(&mut state, ns(0));
    state.observe(ns(0));
    mark_all_ready(&mut state, ns(1_000_000_000));
    state.observe(ns(1_000_000_000));
    state.mark_feed_unready(BookKey::new(Venue::Grvt, Ticker::Crcl), "gap");
    state.observe(ns(2_000_000_000));
    mark_all_ready(&mut state, ns(4_000_000_000));
    state.clear_active_interruption();
    state.observe(ns(4_000_000_000));

    let report = state.report();
    assert_eq!(report.maximum_feed_outage_ms, 3_000);
    assert_eq!(report.maximum_fx_outage_ms, 0);
}

#[test]
fn historical_safety_failures_permanently_block_qualified_ready() {
    let mut state = AcceptanceState::with_target(Duration::from_secs(1));
    mark_all_ready(&mut state, ns(0));
    state.observe(ns(0));
    state.record_funding_unavailable();
    state.record_queue_overflow();
    state.record_l2_invariant_violation();
    state.record_reconciliation_failure();
    mark_all_ready(&mut state, ns(1_000_000_000));
    state.observe(ns(1_000_000_000));

    let report = state.report();
    assert!(!report.qualified_ready);
    assert!(!report.qualified_ready_complete);
    assert_eq!(report.funding_unavailable_count, 1);
    assert_eq!(report.queue_overflow_count, 1);
    assert_eq!(report.l2_invariant_violation_count, 1);
    assert_eq!(report.reconciliation_failure_count, 1);
}

#[test]
fn clock_invalid_prevents_qualified_readiness() {
    let mut state = AcceptanceState::with_target(Duration::from_secs(1));
    mark_all_ready(&mut state, ns(0));
    state.set_clock_evidence(clock_evidence(false, 0, 1));
    state.observe(ns(1_000_000_000));

    let report = state.report();
    assert!(!report.qualified_ready);
    assert!(!report.clock_healthy);
    assert_eq!(report.ready_feed_count, 0);
    assert_eq!(report.ready_scope_count, 0);
}

fn clock_evidence(
    healthy: bool,
    source_count: usize,
    local_minus_utc_ns: i128,
) -> ClockAcceptanceEvidence {
    ClockAcceptanceEvidence {
        healthy,
        source_count,
        local_minus_utc_ns: Some(local_minus_utc_ns),
        uncertainty_ns: Some(10_000_000),
        last_refresh_age_ms: 0,
        refresh_failures: 0,
        discontinuity_count: 0,
    }
}

#[test]
fn acceptance_reports_last_machine_readable_reason_for_each_unready_feed() {
    let mut state = AcceptanceState::one_hour();
    let key = BookKey::new(Venue::LighterStandard, Ticker::Nvda);
    state.mark_feed_unready_with_reason(key, ReadinessReason::MissingSourceTime);

    let report = state.report();
    assert_eq!(report.feed_blocking_reasons.len(), 1);
    assert_eq!(report.feed_blocking_reasons[0].key, key);
    assert_eq!(
        report.feed_blocking_reasons[0].reason,
        ReadinessReason::MissingSourceTime
    );
    assert!(serde_json::to_string(&report)
        .unwrap()
        .contains("missing_source_time"));
}
