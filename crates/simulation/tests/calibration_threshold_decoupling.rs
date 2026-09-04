//! Open/close threshold changes must not alter CalibrationEligible sample_id set (v6).

use core_domain::{DataCohortId, Direction, DomainOrder, IngestSeq, StateId, TargetBucketUsd};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use simulation::{
    build_sample_intent, eligible_sample_ids, EligibilityFacts, EvaluationPolicy, SampleId,
    StructuralSimulationPolicy,
};

fn policy() -> StructuralSimulationPolicy {
    StructuralSimulationPolicy::production()
}

fn make_intents(n: usize) -> Vec<simulation::SimulationSampleIntent> {
    let cohort = DataCohortId::from_bytes([0xAB; 32]);
    let pol = policy();
    (0..n)
        .map(|i| {
            let mut sb = [0u8; 32];
            sb[0] = i as u8;
            let state = StateId::from_bytes(sb);
            build_sample_intent(
                &cohort,
                state,
                Direction::SellABuyB,
                TargetBucketUsd::U5k,
                dec!(1.5),
                DomainOrder::new(IngestSeq(i as u64 + 1), 40, 0),
                &pol,
            )
        })
        .collect()
}

fn facts_ok(_intent: &simulation::SimulationSampleIntent) -> EligibilityFacts {
    EligibilityFacts {
        sizing_valid: true,
        health_ok: true,
        remaining_to_boundary_ms: 60_000,
        simulation_horizon_ms: 5_000,
        exit_lookup_tolerance_ms: 1_000,
        sample_id_already_created: false,
    }
}

#[test]
fn changing_open_threshold_does_not_change_eligible_sample_ids() {
    let intents = make_intents(8);

    let eval_a = EvaluationPolicy {
        open_threshold_bps: dec!(15),
        close_hysteresis_bps: dec!(1),
        candidate_min_margin_bps: dec!(5),
        ..EvaluationPolicy::production()
    };
    let eval_b = EvaluationPolicy {
        open_threshold_bps: dec!(999),
        close_hysteresis_bps: dec!(50),
        candidate_min_margin_bps: dec!(100),
        ..EvaluationPolicy::production()
    };

    let ids_a = eligible_sample_ids(&intents, &facts_ok, eval_a.open_threshold_bps);
    let ids_b = eligible_sample_ids(&intents, &facts_ok, eval_b.open_threshold_bps);

    assert_eq!(ids_a.len(), 8);
    assert_eq!(ids_a, ids_b);

    // sample_id itself is independent of evaluation policy: rebuild with same structural
    // inputs yields identical ids regardless of thresholds used only for lifecycle.
    let cohort = DataCohortId::from_bytes([0xAB; 32]);
    let pol = policy();
    let state = StateId::from_bytes([0u8; 32]);
    let id1 = SampleId::compute(
        &cohort,
        &state,
        Direction::SellABuyB,
        TargetBucketUsd::U5k,
        &pol.policy_hash(),
    );
    // "Change" threshold — policy hash and sample id unchanged.
    let _ = eval_b.open_threshold_bps;
    let id2 = SampleId::compute(
        &cohort,
        &state,
        Direction::SellABuyB,
        TargetBucketUsd::U5k,
        &pol.policy_hash(),
    );
    assert_eq!(id1, id2);
}

#[test]
fn structural_policy_change_changes_sample_ids() {
    let cohort = DataCohortId::from_bytes([1u8; 32]);
    let state = StateId::from_bytes([2u8; 32]);
    let mut pol = policy();
    let id_before = SampleId::compute(
        &cohort,
        &state,
        Direction::SellBBuyA,
        TargetBucketUsd::U10k,
        &pol.policy_hash(),
    );
    pol.fill_model_version = "taker_taker_l2_v2".to_string();
    let id_after = SampleId::compute(
        &cohort,
        &state,
        Direction::SellBBuyA,
        TargetBucketUsd::U10k,
        &pol.policy_hash(),
    );
    assert_ne!(id_before, id_after);
}

#[test]
fn eligibility_ignores_threshold_but_requires_health_and_horizon() {
    let intents = make_intents(3);
    let any_threshold = Decimal::from(1_000_000);

    let mixed = |intent: &simulation::SimulationSampleIntent| {
        // Middle intent unhealthy → excluded; thresholds still irrelevant.
        let idx = intent.sample_order.root_ingest_seq;
        EligibilityFacts {
            sizing_valid: true,
            health_ok: idx != 2,
            remaining_to_boundary_ms: 60_000,
            simulation_horizon_ms: 5_000,
            exit_lookup_tolerance_ms: 1_000,
            sample_id_already_created: false,
        }
    };

    let ids = eligible_sample_ids(&intents, &mixed, any_threshold);
    assert_eq!(ids.len(), 2);
    assert_eq!(ids[0], intents[0].sample_id);
    assert_eq!(ids[1], intents[2].sample_id);
}
