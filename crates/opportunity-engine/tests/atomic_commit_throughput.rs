//! Repeatable persistence-only comparison: legacy 7 TX/root vs atomic 1 TX/root.

use std::time::Instant;

use core_domain::ids::{CanonicalInstrumentId, PairId, VenueId};
use core_domain::{Direction, TargetBucketUsd};
use opportunity_engine::{
    DerivedEventSequencer, DerivedPipeline, OpportunityScopeFact, RootPipelineInput, ScheduleNoise,
    ScopeDomainFacts,
};
use storage::CommitResult;

const ROOTS: u64 = 128;
const STATEFUL_ROOTS: u64 = 512;
const SCOPES_PER_ROOT: usize = 128;

fn fixed_root(root: u64) -> RootPipelineInput {
    let mut input = RootPipelineInput::new(root);
    input.root_raw_segment_hash[0..8].copy_from_slice(&root.to_le_bytes());
    input.structural_config_hash = [0x42; 32];
    input.scopes = (0..SCOPES_PER_ROOT)
        .map(|index| {
            let instrument = CanonicalInstrumentId::from_str(&format!("equity:US:FIXED{index:03}"));
            let venue_a = VenueId::from_str("hyperliquid_xyz");
            let venue_b = VenueId::from_str("lighter_standard");
            OpportunityScopeFact {
                instrument,
                pair_id: PairId::new(instrument, venue_a, venue_b),
                direction: if index % 2 == 0 {
                    Direction::SellABuyB
                } else {
                    Direction::SellBBuyA
                },
                target_bucket: TargetBucketUsd::U1k,
                facts: ScopeDomainFacts::synthetic(
                    "hyperliquid_xyz",
                    "lighter_standard",
                    &format!("FIXED{index:03}"),
                    12,
                ),
            }
        })
        .collect();
    input
}

#[test]
#[ignore = "release-mode persistence throughput benchmark"]
fn compare_legacy_seven_transactions_with_atomic_root_transaction() {
    let pipeline = DerivedPipeline::new();
    let batches: Vec<_> = (1..=ROOTS)
        .map(|root| pipeline.process_root(&fixed_root(root), ScheduleNoise::None))
        .collect();
    let expected_events: u64 = batches
        .iter()
        .flatten()
        .map(|batch| batch.events.len() as u64)
        .sum();

    let legacy_dir = tempfile::tempdir().unwrap();
    let legacy = DerivedEventSequencer::open(&legacy_dir.path().join("derived.db")).unwrap();
    let legacy_started = Instant::now();
    for root_batches in &batches {
        for batch in root_batches {
            assert_eq!(legacy.commit(batch).unwrap(), CommitResult::Applied);
        }
    }
    let legacy_elapsed = legacy_started.elapsed();
    let legacy_roots_per_second = ROOTS as f64 / legacy_elapsed.as_secs_f64();

    let atomic_dir = tempfile::tempdir().unwrap();
    let atomic = DerivedEventSequencer::open(&atomic_dir.path().join("derived.db")).unwrap();
    let atomic_started = Instant::now();
    for root_batches in &batches {
        assert_eq!(
            atomic.commit_pipeline(root_batches).unwrap(),
            vec![CommitResult::Applied; 7]
        );
    }
    let atomic_elapsed = atomic_started.elapsed();
    let atomic_roots_per_second = ROOTS as f64 / atomic_elapsed.as_secs_f64();

    eprintln!(
        "derived persistence benchmark: roots={ROOTS} scopes_per_root={SCOPES_PER_ROOT} \
         legacy_7tx_rps={legacy_roots_per_second:.2} atomic_1tx_rps={atomic_roots_per_second:.2} \
         speedup={:.2}x",
        atomic_roots_per_second / legacy_roots_per_second
    );
    assert!(
        atomic_roots_per_second > 88.3,
        "atomic persistence must exceed measured live input 88.3 roots/s; got {atomic_roots_per_second:.2}"
    );
    assert!(
        atomic_roots_per_second > legacy_roots_per_second,
        "one root TX must outperform seven stage TXs"
    );
    assert_eq!(atomic.store().count_all_batches().unwrap(), ROOTS * 7);
    assert_eq!(atomic.store().count_all_events().unwrap(), expected_events);
    let checkpoint = atomic
        .store()
        .get_checkpoint("derived-sequencer")
        .unwrap()
        .unwrap();
    assert_eq!(checkpoint.last_committed_domain_order_root, ROOTS);
    assert_eq!(checkpoint.last_committed_stage, 70);
}

fn growing_history_root(root: u64) -> RootPipelineInput {
    let mut input = fixed_root(root);
    for (index, scope) in input.scopes.iter_mut().enumerate() {
        let mut state_id = [0_u8; 32];
        state_id[0..8].copy_from_slice(&root.to_le_bytes());
        state_id[8..16].copy_from_slice(&(index as u64).to_le_bytes());
        scope.facts.state_id = state_id;
    }
    input
}

fn stateful_engine() -> opportunity_engine::StatefulDerivedEngine {
    opportunity_engine::StatefulDerivedEngine::new(opportunity_engine::EngineConfig {
        structural_config_hash: [0x42; 32],
        evaluation_config_hash: [0x43; 32],
        lifecycle_thresholds: opportunity_engine::LifecycleThresholds::from_open(
            rust_decimal::Decimal::from(10),
            rust_decimal::Decimal::ONE,
        ),
        simulation_policy: simulation::StructuralSimulationPolicy::production(),
    })
}

#[test]
#[ignore = "release-mode stateful end-to-end SQLite throughput benchmark"]
fn stateful_multi_root_history_growth_stays_above_live_input() {
    let dir = tempfile::tempdir().unwrap();
    let sequencer = DerivedEventSequencer::open(&dir.path().join("derived.db")).unwrap();
    let mut engine = stateful_engine();
    let inputs: Vec<_> = (1..=STATEFUL_ROOTS).map(growing_history_root).collect();
    let started = Instant::now();
    let mut first_half_elapsed = None;
    let mut expected_events = 0_u64;

    for (index, input) in inputs.iter().enumerate() {
        let root = index as u64 + 1;
        let batches = engine
            .process_and_commit(&sequencer, input, ScheduleNoise::None)
            .unwrap();
        assert_eq!(batches.len(), 7);
        expected_events += batches
            .iter()
            .map(|batch| batch.events.len() as u64)
            .sum::<u64>();
        if root == STATEFUL_ROOTS / 2 {
            first_half_elapsed = Some(started.elapsed());
        }
    }
    let elapsed = started.elapsed();
    let first_half = first_half_elapsed.unwrap();
    let second_half = elapsed - first_half;
    let roots_per_second = STATEFUL_ROOTS as f64 / elapsed.as_secs_f64();

    for root in 1..=STATEFUL_ROOTS {
        for stage in [10_u16, 20, 30, 40, 50, 60, 70] {
            assert!(
                sequencer
                    .store()
                    .get_batch_manifest(root, stage)
                    .unwrap()
                    .is_some(),
                "missing durable manifest root={root} stage={stage}"
            );
        }
    }
    assert_eq!(
        sequencer.store().count_all_batches().unwrap(),
        STATEFUL_ROOTS * 7
    );
    assert_eq!(
        sequencer.store().count_all_events().unwrap(),
        expected_events
    );
    let checkpoint = sequencer
        .store()
        .get_checkpoint("derived-sequencer")
        .unwrap()
        .unwrap();
    assert_eq!(checkpoint.last_committed_domain_order_root, STATEFUL_ROOTS);
    assert_eq!(checkpoint.last_committed_stage, 70);
    assert_eq!(
        engine.strict_state_count(),
        STATEFUL_ROOTS as usize * SCOPES_PER_ROOT
    );

    eprintln!(
        "stateful derived benchmark: roots={STATEFUL_ROOTS} scopes_per_root={SCOPES_PER_ROOT}          roots_per_second={roots_per_second:.2} first_half_ms={:.2} second_half_ms={:.2}          second_over_first={:.2}x",
        first_half.as_secs_f64() * 1000.0,
        second_half.as_secs_f64() * 1000.0,
        second_half.as_secs_f64() / first_half.as_secs_f64(),
    );
    assert!(
        roots_per_second > 88.3,
        "stateful process_and_commit must exceed live input 88.3 roots/s; got {roots_per_second:.2}"
    );
    assert!(
        second_half.as_secs_f64() / first_half.as_secs_f64() <= 1.5,
        "history growth regression: second half exceeded first half by more than 1.5x"
    );
}
