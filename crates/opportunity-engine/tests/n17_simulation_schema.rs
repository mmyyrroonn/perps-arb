use core_domain::events::StageCode;
use core_domain::ids::{CanonicalInstrumentId, PairId, VenueId};
use core_domain::{Direction, TargetBucketUsd};
use opportunity_engine::{
    decode_stage_payload, DerivedPipeline, NormalizationPayload, OpportunityScopeFact,
    RootPipelineInput, ScheduleNoise, ScopeDomainFacts, ScopeLevelFact, ScopeSimulationPaths,
    SimulationPayload, DERIVED_SCHEMA_VERSION, STAGE_PAYLOAD_SCHEMA_VERSION,
};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

#[test]
fn stage_50_carries_exact_stage_30_risk_notional_not_target_bucket() {
    assert_eq!(STAGE_PAYLOAD_SCHEMA_VERSION, 3);
    assert_eq!(DERIVED_SCHEMA_VERSION, 3);

    let instrument = CanonicalInstrumentId::from_str("equity:US:NVDA");
    let pair_id = PairId::new(
        instrument,
        VenueId::from_str("hyperliquid_xyz"),
        VenueId::from_str("lighter_standard"),
    );
    let mut facts = ScopeDomainFacts::synthetic("hyperliquid_xyz", "lighter_standard", "NVDA", 20);
    facts.sell_levels = vec![ScopeLevelFact {
        venue_price: dec!(101),
        venue_qty: dec!(100),
    }];
    facts.buy_levels = vec![ScopeLevelFact {
        venue_price: dec!(99),
        venue_qty: dec!(100),
    }];
    // Poison the fixture fallback: real L2 normalization must override this value.
    facts.risk_notional_usd = Some(dec!(1234.56));

    let mut root = RootPipelineInput::new(17);
    root.root_raw_segment_hash = [0x17; 32];
    root.structural_config_hash = [0x42; 32];
    root.scopes = vec![OpportunityScopeFact {
        instrument,
        pair_id,
        direction: Direction::SellABuyB,
        target_bucket: TargetBucketUsd::U5k,
        facts,
    }];

    let batches = DerivedPipeline::new().process_root(&root, ScheduleNoise::None);
    let normalization: NormalizationPayload = decode_stage_payload(
        &batches
            .iter()
            .find(|batch| batch.stage_code == StageCode::Normalization.as_u16())
            .unwrap()
            .events[0]
            .payload,
    )
    .unwrap();
    let simulation: SimulationPayload = decode_stage_payload(
        &batches
            .iter()
            .find(|batch| batch.stage_code == StageCode::Simulation.as_u16())
            .unwrap()
            .events[0]
            .payload,
    )
    .unwrap();

    assert!(normalization.levels_used);
    assert_eq!(normalization.sizing_status, "Filled");
    let sized_risk = normalization.risk_notional_usd.unwrap();
    assert_eq!(sized_risk, dec!(4949));
    assert_ne!(
        sized_risk,
        dec!(5000),
        "sizing rounds below the target bucket"
    );
    assert_ne!(
        sized_risk,
        dec!(1234.56),
        "stage 30 must not use the poisoned fixture fallback"
    );

    let carried_risk = simulation.risk_notional_usd.unwrap();
    assert_eq!(carried_risk, sized_risk);
    assert_eq!(simulation.outcome, "Completed");

    let ScopeSimulationPaths::Available {
        zero,
        delayed,
        failures,
    } = &root.scopes[0].facts.simulation_paths
    else {
        panic!("synthetic paths must be available")
    };
    let scale = Decimal::from(10_000u32) / carried_risk;
    let zero_cash = zero.fees_usd.max(Decimal::ZERO) + zero.slippage_usd.max(Decimal::ZERO);
    let latency_cash = (zero.pnl_usd - delayed.pnl_usd).max(Decimal::ZERO);
    let failure_cash = failures.iter().fold(Decimal::ZERO, |worst, failure| {
        worst.max((delayed.pnl_usd - failure.pnl_usd).max(Decimal::ZERO))
    });
    assert_eq!(simulation.zero_latency_exec_bps, Some(zero_cash * scale));
    assert_eq!(simulation.latency_adverse_bps, Some(latency_cash * scale));
    assert_eq!(simulation.failure_recovery_bps, Some(failure_cash * scale));
    assert_eq!(
        simulation.cost_observation_bps,
        Some((zero_cash + latency_cash + failure_cash) * scale)
    );
}

#[test]
fn schema_v2_payload_without_risk_notional_remains_decodable_as_legacy() {
    let payload = br#"{
        "schema_version":2,
        "pair_id_hex":"aa",
        "direction":0,
        "target_bucket_usd":1000,
        "sample_id_hex":"bb",
        "sample_eligible":true,
        "sample_class":"Evaluation",
        "outcome":"Completed",
        "incomplete_reason":null,
        "cost_observation_bps":"1",
        "zero_latency_exec_bps":"1",
        "latency_adverse_bps":"0",
        "failure_recovery_bps":"0",
        "path_flat":true,
        "calibration_required_n":100,
        "entry_asof_mono_ms":1,
        "exit_asof_mono_ms":2
    }"#;
    let decoded: SimulationPayload = decode_stage_payload(payload).unwrap();
    assert_eq!(decoded.schema_version, 2);
    assert_eq!(decoded.risk_notional_usd, None);
}
