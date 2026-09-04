//! Independent evaluation window isolation + M1 gate / policy-split tests (Task 13).

use chrono::{TimeZone, Utc};
use core_domain::{
    DataCohortParts, Direction, EvaluationCohortParts, PairId, SessionClass, TargetBucketUsd,
};
use opportunity_engine::{
    cohort_transition_on_change, compute_data_cohort, compute_evaluation_cohort,
    may_emit_candidate_for_paper, report_conclusion, sample_in_evaluation, CohortTransition,
    EvaluationMetrics, EvaluationWindow, EvaluationWindowBounds, M1GateInputs, M1GateResult,
    M1GateThresholds, ReportConclusion, VersionField,
};
use rust_decimal_macros::dec;

fn t(h: u32, m: u32, s: u32) -> chrono::DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 7, 13, h, m, s).unwrap()
}

fn base_data_parts(structural: &str) -> DataCohortParts<'_> {
    DataCohortParts {
        code_version: "0.1.0",
        structural_config_version: structural,
        instrument_metadata_version: "i1",
        fx_provider_version: "fx1",
        fee_version: "fee1",
        adapter_schema_versions: "a1",
        pair_id: PairId::from_bytes([7; 32]),
        direction: Direction::SellABuyB,
        target_bucket_usd: TargetBucketUsd::U1k,
        session_class: SessionClass::Regular,
    }
}

#[test]
fn evaluation_window_ends_at_earliest_boundary() {
    let window = EvaluationWindow::compute(EvaluationWindowBounds {
        activation_utc: t(10, 0, 0),
        data_cohort_close_utc: Some(t(18, 0, 0)),
        cost_model_replacement_utc: Some(t(14, 0, 0)),
        evaluation_policy_change_utc: Some(t(16, 0, 0)),
        monitor_window_end_utc: t(20, 0, 0),
    });
    assert_eq!(window.start_utc, t(10, 0, 0));
    assert_eq!(window.end_utc, t(14, 0, 0)); // replacement is earliest
    assert!(window.contains_utc(t(13, 59, 59)));
    assert!(!window.contains_utc(t(14, 0, 0))); // half-open
}

#[test]
fn evaluation_window_defaults_to_monitor_end() {
    let window = EvaluationWindow::compute(EvaluationWindowBounds {
        activation_utc: t(10, 0, 0),
        data_cohort_close_utc: None,
        cost_model_replacement_utc: None,
        evaluation_policy_change_utc: None,
        monitor_window_end_utc: t(20, 0, 0),
    });
    assert_eq!(window.end_utc, t(20, 0, 0));
}

#[test]
fn metrics_require_seq_after_activation_and_utc_in_window() {
    let window = EvaluationWindow {
        start_utc: t(12, 0, 0),
        end_utc: t(18, 0, 0),
    };
    let activation_seq = 1_000u64;

    // Pre-activation seq — reject even if UTC is inside window.
    assert!(!sample_in_evaluation(
        999,
        activation_seq,
        t(13, 0, 0),
        &window
    ));
    assert!(!sample_in_evaluation(
        1_000,
        activation_seq,
        t(13, 0, 0),
        &window
    ));

    // Post-activation but outside window.
    assert!(!sample_in_evaluation(
        1_001,
        activation_seq,
        t(11, 0, 0),
        &window
    ));
    assert!(!sample_in_evaluation(
        1_001,
        activation_seq,
        t(18, 0, 0),
        &window
    ));

    // Both conditions.
    assert!(sample_in_evaluation(
        1_001,
        activation_seq,
        t(12, 0, 0),
        &window
    ));
    assert!(sample_in_evaluation(
        2_000,
        activation_seq,
        t(17, 59, 59),
        &window
    ));
}

#[test]
fn evaluation_metrics_exclude_calibration_and_pre_window() {
    let window = EvaluationWindow {
        start_utc: t(12, 0, 0),
        end_utc: t(18, 0, 0),
    };
    let act = 500u64;
    let mut m = EvaluationMetrics::new();

    // Calibration-era samples.
    assert!(!m.record_strict_state(100, act, t(10, 0, 0), &window));
    assert!(!m.record_strict_state(500, act, t(12, 0, 0), &window));
    // Tail after cutoff but before / equal activation — still excluded by seq.
    assert!(!m.record_strict_state(499, act, t(12, 30, 0), &window));

    // Post-activation but UTC before window start.
    assert!(!m.record_strict_state(501, act, t(11, 59, 59), &window));

    // Eligible.
    assert!(m.record_strict_state(501, act, t(12, 0, 0), &window));
    assert!(m.record_strict_state(502, act, t(15, 0, 0), &window));
    assert!(m.record_simulation_completed(503, act, t(16, 0, 0), &window));

    assert_eq!(m.strict_state_count, 2);
    assert_eq!(m.simulation_completed_count, 1);
    assert!(m.rejected_pre_activation >= 3);
    assert!(m.rejected_outside_window >= 1);
}

#[test]
fn policy_change_new_evaluation_cohort_resets_metrics_same_data_cohort() {
    let parts = base_data_parts("struct-v1");
    let data_id = compute_data_cohort(&parts);
    let eval_v1 = compute_evaluation_cohort(&EvaluationCohortParts {
        data_cohort_id: data_id,
        cost_model_version: "cm-v1",
        evaluation_policy_version: "ep-v1",
    });

    let mut metrics = EvaluationMetrics::new();
    let window = EvaluationWindow {
        start_utc: t(12, 0, 0),
        end_utc: t(18, 0, 0),
    };
    assert!(metrics.record_strict_state(10, 5, t(13, 0, 0), &window));
    assert_eq!(metrics.strict_state_count, 1);

    // Evaluation policy change → new evaluation cohort, same data cohort.
    let transition =
        cohort_transition_on_change(VersionField::EvaluationPolicy, &parts, "cm-v1", "ep-v2");
    match transition {
        CohortTransition::NewEvaluationCohort {
            data_cohort_id,
            evaluation_cohort_id,
        } => {
            assert_eq!(data_cohort_id, data_id);
            assert_ne!(evaluation_cohort_id, eval_v1);
        }
        other => panic!("expected NewEvaluationCohort, got {other:?}"),
    }

    // Metrics must not be inherited.
    let reset = EvaluationMetrics::reset_for_new_cohort();
    assert_eq!(reset.strict_state_count, 0);
    assert_eq!(reset.simulation_completed_count, 0);
}

#[test]
fn structural_change_new_data_cohort_and_root() {
    let parts_v1 = base_data_parts("struct-v1");
    let parts_v2 = base_data_parts("struct-v2");
    let data_v1 = compute_data_cohort(&parts_v1);

    let transition =
        cohort_transition_on_change(VersionField::StructuralConfig, &parts_v2, "cm-v1", "ep-v1");
    match transition {
        CohortTransition::NewDataCohort {
            data_cohort_id,
            evaluation_cohort_id: _,
        } => {
            assert_ne!(data_cohort_id, data_v1);
        }
        other => panic!("expected NewDataCohort, got {other:?}"),
    }

    assert!(VersionField::StructuralConfig.terminates_root());
    assert!(VersionField::EvaluationPolicy.continues_root());
    assert!(VersionField::CostModel.continues_root());
}

#[test]
fn m1_gates_fail_on_fixture_scale_never_candidate() {
    // Fixture-scale inputs: far below 100k states — M0 path must not Candidate.
    let thresholds = M1GateThresholds::production();
    assert_eq!(thresholds.required_state_count, 100_000);

    let inputs = M1GateInputs {
        strict_state_count: 42, // fixture scale
        valid_time_numerator_ms: 900,
        valid_time_denominator_ms: 1000,
        rebuild_success_count: 0,
        rebuild_attempt_count: 0,
        rebuild_p99_ms: 0,
        closed_segments_ge_50ms: 0,
        closed_segments_ge_100ms: 0,
        closed_segments_ge_250ms: 0,
        closed_segments_ge_500ms: 0,
        best_net_margin_bps: dec!(20),
        monitor_healthy: true,
        has_open_eligible_lifecycle: true,
    };

    let gates = M1GateResult::evaluate(&inputs, &thresholds);
    assert!(!gates.all_pass);
    assert!(!gates.states_ok);
    assert!(!may_emit_candidate_for_paper(&gates));

    let conclusion = report_conclusion(&inputs, &thresholds);
    assert_ne!(conclusion, ReportConclusion::CandidateForPaper);
    assert_eq!(conclusion, ReportConclusion::DataInsufficient);
}

#[test]
fn m1_all_gates_true_allows_candidate() {
    let thresholds = M1GateThresholds::production();
    let inputs = M1GateInputs {
        strict_state_count: 100_000,
        valid_time_numerator_ms: 999,
        valid_time_denominator_ms: 1000,
        rebuild_success_count: 10,
        rebuild_attempt_count: 10,
        rebuild_p99_ms: 4_000,
        closed_segments_ge_50ms: 30,
        closed_segments_ge_100ms: 30,
        closed_segments_ge_250ms: 30,
        closed_segments_ge_500ms: 30,
        best_net_margin_bps: dec!(5),
        monitor_healthy: true,
        has_open_eligible_lifecycle: true,
    };
    let gates = M1GateResult::evaluate(&inputs, &thresholds);
    assert!(gates.all_pass);
    assert!(may_emit_candidate_for_paper(&gates));
    assert_eq!(
        report_conclusion(&inputs, &thresholds),
        ReportConclusion::CandidateForPaper
    );
}

#[test]
fn monitor_unhealthy_blocks_candidate_even_if_counts_look_good() {
    let thresholds = M1GateThresholds::production();
    let inputs = M1GateInputs {
        strict_state_count: 100_000,
        valid_time_numerator_ms: 1000,
        valid_time_denominator_ms: 1000,
        rebuild_success_count: 5,
        rebuild_attempt_count: 5,
        rebuild_p99_ms: 100,
        closed_segments_ge_50ms: 30,
        closed_segments_ge_100ms: 30,
        closed_segments_ge_250ms: 30,
        closed_segments_ge_500ms: 30,
        best_net_margin_bps: dec!(10),
        monitor_healthy: false,
        has_open_eligible_lifecycle: true,
    };
    assert_eq!(
        report_conclusion(&inputs, &thresholds),
        ReportConclusion::MonitorUnhealthy
    );
    assert!(!may_emit_candidate_for_paper(&M1GateResult::evaluate(
        &inputs,
        &thresholds
    )));
}

#[test]
fn healthy_enough_data_but_no_lifecycle_is_no_opportunity() {
    let thresholds = M1GateThresholds::production();
    let inputs = M1GateInputs {
        strict_state_count: 100_000,
        valid_time_numerator_ms: 1000,
        valid_time_denominator_ms: 1000,
        rebuild_success_count: 0,
        rebuild_attempt_count: 0,
        rebuild_p99_ms: 0,
        closed_segments_ge_50ms: 30,
        closed_segments_ge_100ms: 30,
        closed_segments_ge_250ms: 30,
        closed_segments_ge_500ms: 30,
        best_net_margin_bps: dec!(0), // margin fails → NoOpportunity path after data gates
        monitor_healthy: true,
        has_open_eligible_lifecycle: false,
    };
    // Data gates pass except margin; conclusion is NoOpportunity (not Candidate).
    let gates = M1GateResult::evaluate(&inputs, &thresholds);
    assert!(gates.states_ok && gates.coverage_ok && gates.rebuild_ok && gates.survivorship_ok);
    assert!(!gates.margin_ok);
    assert_eq!(
        report_conclusion(&inputs, &thresholds),
        ReportConclusion::NoOpportunity
    );
}
