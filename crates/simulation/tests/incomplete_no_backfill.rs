//! First-N incomplete permanently fails the cycle; intent N+1 never backfills (v6).

use core_domain::{Direction, DomainOrder, IngestSeq, StateId, TargetBucketUsd};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use simulation::{
    CalibrationConfig, CalibrationCycle, CalibrationCycleState, CostComponents, IncompleteReason,
    SampleClass, SampleId, SimulationOutcome, SimulationSampleIntent, PRODUCTION_REQUIRED_SAMPLES,
};

fn intent(i: u64) -> SimulationSampleIntent {
    let mut bytes = [0u8; 32];
    bytes[0..8].copy_from_slice(&i.to_le_bytes());
    SimulationSampleIntent {
        sample_id: SampleId::from_bytes(bytes),
        sample_order: DomainOrder::new(IngestSeq(i), 50, 0),
        state_id: StateId::from_bytes([(i % 255) as u8; 32]),
        direction: Direction::SellABuyB,
        target_bucket_usd: TargetBucketUsd::U1k,
        common_canonical_qty: dec!(1),
    }
}

fn completed(cost: Decimal) -> SimulationOutcome {
    SimulationOutcome::Completed {
        cost_observation_bps: cost,
        components: CostComponents {
            zero_latency_execution_cost_bps: cost,
            latency_adverse_bps: Decimal::ZERO,
            failure_recovery_bps: Decimal::ZERO,
        },
    }
}

fn incomplete() -> SimulationOutcome {
    SimulationOutcome::Incomplete {
        reason: IncompleteReason::NotFlat,
    }
}

#[test]
fn production_required_samples_is_100_000() {
    assert_eq!(CalibrationConfig::production().required_samples, 100_000);
    assert_eq!(PRODUCTION_REQUIRED_SAMPLES, 100_000);
}

#[test]
fn one_incomplete_in_first_n_fails_cycle_permanently() {
    // required_samples=3 stands in for 100_000; same control flow.
    let mut cycle = CalibrationCycle::new(CalibrationConfig::for_tests(3));

    let i1 = intent(1);
    let i2 = intent(2);
    let i3 = intent(3);
    let i4 = intent(4); // N+1 — must not substitute

    assert_eq!(
        cycle.register_eligible(&i1),
        SampleClass::CalibrationEligible
    );
    assert_eq!(
        cycle.register_eligible(&i2),
        SampleClass::CalibrationEligible
    );
    assert_eq!(
        cycle.register_eligible(&i3),
        SampleClass::CalibrationEligible
    );
    assert_eq!(cycle.register_eligible(&i4), SampleClass::CalibrationTail);

    cycle.record_outcome(i1.sample_id, completed(dec!(10)));
    // Intent #2 of the fixed first-3 is Incomplete.
    cycle.record_outcome(i2.sample_id, incomplete());
    cycle.record_outcome(i3.sample_id, completed(dec!(30)));

    assert_eq!(cycle.state(), CalibrationCycleState::Failed);
    assert_eq!(cycle.failed_sample_id(), Some(i2.sample_id));

    // Intent 4 is Tail only — never enters calibration set.
    assert!(!cycle.is_in_calibration_set(i4.sample_id));
    assert!(cycle.tail_ids().contains(&i4.sample_id));

    // Completing the tail does not resurrect the cycle.
    cycle.record_outcome(i4.sample_id, completed(dec!(40)));
    assert_eq!(cycle.state(), CalibrationCycleState::Failed);
    assert!(cycle.p95_cost_observation_bps().is_none());
}

#[test]
fn one_incomplete_in_first_100k_fails_cycle_permanently() {
    // Same semantics as production N=100_000, exercised with N=5 and "slot 50" analogy:
    // mark the middle of the fixed set Incomplete; later eligible intent is not substituted.
    let n = 5u64;
    let mut cycle = CalibrationCycle::new(CalibrationConfig::for_tests(n));

    let mut intents = Vec::new();
    for i in 1..=(n + 1) {
        let it = intent(i);
        let class = cycle.register_eligible(&it);
        if i <= n {
            assert_eq!(class, SampleClass::CalibrationEligible);
        } else {
            assert_eq!(class, SampleClass::CalibrationTail);
        }
        intents.push(it);
    }

    // Complete all except index 2 (the " #50 " of a reduced set).
    for (idx, it) in intents.iter().enumerate().take(n as usize) {
        if idx == 2 {
            cycle.record_outcome(it.sample_id, incomplete());
        } else {
            cycle.record_outcome(it.sample_id, completed(Decimal::from(idx as u64 + 1)));
        }
    }

    assert_eq!(cycle.state(), CalibrationCycleState::Failed);
    let backfill_candidate = &intents[n as usize];
    assert!(
        !cycle.is_in_calibration_set(backfill_candidate.sample_id),
        "intent N+1 must not be substituted into the calibration set"
    );
    // Even if we "complete" N+1, cycle stays Failed and set membership unchanged.
    cycle.record_outcome(backfill_candidate.sample_id, completed(dec!(99)));
    assert_eq!(cycle.state(), CalibrationCycleState::Failed);
    assert_eq!(cycle.calibration_set_size(), n as usize);
}

#[test]
fn incomplete_after_ready_is_not_applicable_set_is_fixed() {
    let mut cycle = CalibrationCycle::new(CalibrationConfig::for_tests(2));
    let a = intent(10);
    let b = intent(11);
    let c = intent(12);
    cycle.register_eligible(&a);
    cycle.register_eligible(&b);
    cycle.register_eligible(&c);
    cycle.record_outcome(a.sample_id, completed(dec!(1)));
    cycle.record_outcome(b.sample_id, completed(dec!(2)));
    assert_eq!(cycle.state(), CalibrationCycleState::Ready);
    // Tail incomplete does not flip Ready → Failed.
    cycle.record_outcome(c.sample_id, incomplete());
    assert_eq!(cycle.state(), CalibrationCycleState::Ready);
}

#[test]
fn incomplete_before_n_registered_still_fills_fixed_set() {
    // N=3; Incomplete after only slot 1 must not collapse membership.
    let mut cycle = CalibrationCycle::new(CalibrationConfig::for_tests(3));
    let i1 = intent(1);
    let i2 = intent(2);
    let i3 = intent(3);
    let i4 = intent(4);

    assert_eq!(
        cycle.register_eligible(&i1),
        SampleClass::CalibrationEligible
    );
    cycle.record_outcome(i1.sample_id, incomplete());
    assert_eq!(cycle.state(), CalibrationCycleState::Failed);

    assert_eq!(
        cycle.register_eligible(&i2),
        SampleClass::CalibrationEligible
    );
    assert_eq!(
        cycle.register_eligible(&i3),
        SampleClass::CalibrationEligible
    );
    assert!(cycle.is_in_calibration_set(i2.sample_id));
    assert!(cycle.is_in_calibration_set(i3.sample_id));
    assert_eq!(cycle.calibration_set_size(), 3);

    assert_eq!(cycle.register_eligible(&i4), SampleClass::CalibrationTail);
    assert!(!cycle.is_in_calibration_set(i4.sample_id));
    assert!(cycle.tail_ids().contains(&i4.sample_id));
    assert_eq!(cycle.state(), CalibrationCycleState::Failed);
}
