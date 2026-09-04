use core_domain::ids::{CanonicalInstrumentId, PairId, VenueId};
use core_domain::{Direction, TargetBucketUsd};
use opportunity_engine::{
    DerivedEventSequencer, EngineConfig, LifecyclePhase, LifecycleThresholds, OpportunityScopeFact,
    RootPipelineInput, ScheduleNoise, ScopeDomainFacts, StatefulDerivedEngine,
};
use reporting::project_run;
use rust_decimal_macros::dec;
use simulation::StructuralSimulationPolicy;

fn scope(net_bps: i64, state_byte: u8, data_valid: bool) -> OpportunityScopeFact {
    let instrument = CanonicalInstrumentId::from_str("equity:US:NVDA");
    let pair_id = PairId::new(
        instrument,
        VenueId::from_str("hyperliquid_xyz"),
        VenueId::from_str("lighter_standard"),
    );
    let mut facts =
        ScopeDomainFacts::synthetic("hyperliquid_xyz", "lighter_standard", "NVDA", net_bps);
    facts.open_threshold_bps = dec!(10);
    facts.close_threshold_bps = dec!(9);
    facts.state_id = [state_byte; 32];
    facts.data_valid = data_valid;
    facts.gross_entry_bps = None;
    OpportunityScopeFact {
        instrument,
        pair_id,
        direction: Direction::SellABuyB,
        target_bucket: TargetBucketUsd::U1k,
        facts,
    }
}

fn input(seq: u64, net_bps: i64, state_byte: u8, data_valid: bool) -> RootPipelineInput {
    let mut input = RootPipelineInput::new(seq);
    input.structural_config_hash = [0x42; 32];
    input.root_raw_segment_hash[..8].copy_from_slice(&seq.to_le_bytes());
    input.scopes = vec![scope(net_bps, state_byte, data_valid)];
    input
}

fn engine() -> StatefulDerivedEngine {
    StatefulDerivedEngine::new(EngineConfig {
        structural_config_hash: [0x42; 32],
        evaluation_config_hash: [0x43; 32],
        lifecycle_thresholds: LifecycleThresholds::from_open(dec!(10), dec!(1)),
        simulation_policy: StructuralSimulationPolicy::production(),
    })
}

#[test]
fn lifecycle_phase_has_one_stable_string_contract() {
    let cases = [
        (LifecyclePhase::Observed, "Observed"),
        (LifecyclePhase::Opened, "Opened"),
        (LifecyclePhase::Updated, "Updated"),
        (LifecyclePhase::ClosedBelowThreshold, "ClosedBelowThreshold"),
        (LifecyclePhase::ClosedDataInvalid, "ClosedDataInvalid"),
        (LifecyclePhase::ClosedConfigChanged, "ClosedConfigChanged"),
        (LifecyclePhase::ClosedBoundary, "ClosedBoundary"),
    ];
    for (phase, expected) in cases {
        assert_eq!(phase.as_str(), expected);
    }
}

#[test]
fn stateful_engine_to_derived_db_to_reporting_preserves_close_semantics() {
    let dir = tempfile::tempdir().unwrap();
    let sequencer = DerivedEventSequencer::open(&dir.path().join("derived.db")).unwrap();
    let mut engine = engine();

    for root in [
        input(1, 20, 1, true),
        input(2, 8, 2, true),
        input(3, 20, 3, true),
        input(4, 20, 4, false),
    ] {
        engine
            .process_and_commit(&sequencer, &root, ScheduleNoise::None)
            .unwrap();
    }

    let projection = project_run(dir.path(), "2026-07-27").unwrap();
    let threshold_close = projection
        .opportunities
        .iter()
        .find(|row| row.phase == LifecyclePhase::ClosedBelowThreshold.as_str())
        .expect("real threshold-close payload must survive reporting projection");
    assert!(threshold_close.meets_full_cost_threshold);
    assert_eq!(threshold_close.feed_trust, "strict_usable=true");

    let invalid_close = projection
        .opportunities
        .iter()
        .find(|row| row.phase == LifecyclePhase::ClosedDataInvalid.as_str())
        .expect("real invalid-close payload must survive reporting projection");
    assert!(!invalid_close.meets_full_cost_threshold);
    assert_eq!(invalid_close.feed_trust, "strict_usable=false");
    assert_eq!(invalid_close.stale_gap_reason, "data_valid=false");
}
