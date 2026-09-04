//! N8 Task 7 RED: EngineConfig simulation policy is the runtime authority.

use core_domain::ids::{CanonicalInstrumentId, PairId, VenueId};
use core_domain::{Direction, TargetBucketUsd};
use opportunity_engine::{
    decode_stage_payload, EngineConfig, LifecycleThresholds, OpportunityScopeFact,
    RootPipelineInput, ScheduleNoise, ScopeDomainFacts, SimulationPayload, StatefulDerivedEngine,
};
use rust_decimal_macros::dec;
use simulation::StructuralSimulationPolicy;

fn root_with_opposite_fact_timing() -> RootPipelineInput {
    let instrument = CanonicalInstrumentId::from_str("equity:US:NVDA");
    let pair_id = PairId::new(
        instrument,
        VenueId::from_str("hyperliquid_xyz"),
        VenueId::from_str("lighter_standard"),
    );
    let mut facts = ScopeDomainFacts::synthetic("hyperliquid_xyz", "lighter_standard", "NVDA", 12);
    facts.state_id = [0x5a; 32];
    facts.remaining_to_boundary_ms = 7_000;
    // Deliberately contradict EngineConfig: if these scope fields win, both
    // production and custom engines incorrectly classify the sample eligible.
    facts.simulation_horizon_ms = 1;
    facts.exit_lookup_tolerance_ms = 1;

    let mut root = RootPipelineInput::new(41);
    root.structural_config_hash = [0x42; 32];
    root.root_raw_segment_hash = [0x43; 32];
    root.scopes = vec![OpportunityScopeFact {
        instrument,
        pair_id,
        direction: Direction::SellABuyB,
        target_bucket: TargetBucketUsd::U1k,
        facts,
    }];
    root
}

fn custom_policy() -> StructuralSimulationPolicy {
    let mut policy = StructuralSimulationPolicy::production();
    policy.simulation_horizon_ms = 9_000;
    policy.exit_lookup_tolerance_ms = 2_000;
    policy.seed_derivation_version = "sample_id_blake3_n8_test".into();
    policy
}

fn run(policy: StructuralSimulationPolicy) -> SimulationPayload {
    let mut engine = StatefulDerivedEngine::new(EngineConfig {
        structural_config_hash: [0x42; 32],
        evaluation_config_hash: [0x44; 32],
        lifecycle_thresholds: LifecycleThresholds::from_open(dec!(5), dec!(1)),
        simulation_policy: policy,
    });
    let batches = engine.process_root(&root_with_opposite_fact_timing(), ScheduleNoise::None);
    decode_stage_payload(&batches[4].events[0].payload).unwrap()
}

#[test]
fn engine_config_policy_changes_durable_sample_identity() {
    let production = run(StructuralSimulationPolicy::production());
    let custom = run(custom_policy());

    assert_ne!(
        production.sample_id_hex, custom.sample_id_hex,
        "sample identity must include the exact EngineConfig simulation policy"
    );
}

#[test]
fn engine_config_policy_overrides_contradictory_scope_horizon_and_tolerance() {
    let production = run(StructuralSimulationPolicy::production());
    let custom = run(custom_policy());

    assert!(
        production.sample_eligible,
        "7000ms exceeds production 5000ms horizon + 1000ms tolerance"
    );
    assert!(
        !custom.sample_eligible,
        "7000ms does not exceed custom 9000ms horizon + 2000ms tolerance"
    );
}
