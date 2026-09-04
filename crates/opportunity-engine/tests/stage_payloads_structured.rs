//! Phase 4–5: rich RootPipelineInput → real structured stage 10–70 payloads.
//!
//! Asserts:
//! - no legacy label placeholders (`norm:…`, `sim:…`, …)
//! - real normalize path from L2 levels (levels_used=true, Filled)
//! - lifecycle phase + IDs on openable net
//! - simulation Completed with cost components; eligibility decoupled from open threshold
//! - RiskGate Allow/Reject decisions
//! - reporting projection fields + activation outbox same-TX on stage 70
//! - production calibration N default on synthetic scopes

use core_domain::events::StageCode;
use core_domain::ids::{CanonicalInstrumentId, PairId, VenueId};
use core_domain::{Direction, TargetBucketUsd};
use opportunity_engine::{
    decode_stage_payload, is_legacy_label_placeholder, BookStateFact, BookStatePayload,
    DerivedEventSequencer, DerivedPipeline, NormalizationPayload, OpportunityPayload,
    OpportunityScopeFact, ReportingPayload, RiskPayload, RootPipelineInput, ScheduleNoise,
    ScopeDomainFacts, ScopeLevelFact, ScopeSimulationPaths, SimulationPayload, VenueHealthFact,
    VenueHealthPayload, STAGE_ORDER, STAGE_PAYLOAD_SCHEMA_VERSION,
};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use simulation::PRODUCTION_REQUIRED_SAMPLES;
use storage::ActivationOutboxInsert;

fn rich_root(root: u64) -> RootPipelineInput {
    let nvda = CanonicalInstrumentId::from_str("equity:US:NVDA");
    let mut input = RootPipelineInput::new(root);
    input.root_raw_segment_hash = [0x11; 32];
    input.structural_config_hash = [0x22; 32];

    input.venues = vec![
        VenueHealthFact {
            venue_code: "hyperliquid_xyz".into(),
            adapter_health: "Connected".into(),
            fx_healthy: true,
            clock_skew_ms: 2,
            storage_writable: true,
        },
        VenueHealthFact {
            venue_code: "lighter_standard".into(),
            adapter_health: "Connected".into(),
            fx_healthy: true,
            clock_skew_ms: 1,
            storage_writable: true,
        },
        VenueHealthFact {
            venue_code: "grvt".into(),
            adapter_health: "Degraded".into(),
            fx_healthy: true,
            clock_skew_ms: 5,
            storage_writable: true,
        },
    ];

    input.books = vec![
        {
            let mut b = BookStateFact::healthy(nvda, "hyperliquid_xyz", 3, 10);
            b.best_bid_usd = Some(dec!(208.20));
            b.best_ask_usd = Some(dec!(208.25));
            b.bid_levels = 2;
            b.ask_levels = 2;
            b.cursor = 42;
            b
        },
        {
            let mut b = BookStateFact::healthy(nvda, "lighter_standard", 3, 11);
            b.best_bid_usd = Some(dec!(208.10));
            b.best_ask_usd = Some(dec!(208.15));
            b.bid_levels = 2;
            b.ask_levels = 2;
            b.cursor = 43;
            b
        },
        {
            let mut b = BookStateFact::healthy(nvda, "grvt", 1, 1);
            b.health = "Stale".into();
            b.has_gap = true;
            b
        },
    ];

    let pair = PairId::new(
        nvda,
        VenueId::from_str("hyperliquid_xyz"),
        VenueId::from_str("lighter_standard"),
    );

    // Openable scope with real L2 levels for normalize/VWAP.
    let mut open_facts = ScopeDomainFacts::synthetic(
        "hyperliquid_xyz",
        "lighter_standard",
        "NVDA",
        12, // net >= open(5) → Opened
    );
    open_facts.sell_levels = vec![
        ScopeLevelFact {
            venue_price: dec!(208.20),
            venue_qty: dec!(100),
        },
        ScopeLevelFact {
            venue_price: dec!(208.10),
            venue_qty: dec!(100),
        },
    ];
    open_facts.buy_levels = vec![
        ScopeLevelFact {
            venue_price: dec!(207.90),
            venue_qty: dec!(100),
        },
        ScopeLevelFact {
            venue_price: dec!(208.00),
            venue_qty: dec!(100),
        },
    ];
    open_facts.calibration_required_n = PRODUCTION_REQUIRED_SAMPLES;

    // Below open threshold → Inactive lifecycle; still emits structured payloads.
    let mut quiet_facts = ScopeDomainFacts::synthetic(
        "hyperliquid_xyz",
        "lighter_standard",
        "NVDA",
        1, // net < open
    );
    quiet_facts.calibration_required_n = PRODUCTION_REQUIRED_SAMPLES;

    // Risk reject path: pair not allowlisted.
    let mut reject_facts =
        ScopeDomainFacts::synthetic("hyperliquid_xyz", "lighter_standard", "NVDA", 20);
    reject_facts.pair_allowed = false;
    reject_facts.calibration_required_n = PRODUCTION_REQUIRED_SAMPLES;

    // Incomplete simulation: non-flat zero path.
    let mut incomplete_facts =
        ScopeDomainFacts::synthetic("hyperliquid_xyz", "lighter_standard", "NVDA", 15);
    let ScopeSimulationPaths::Available { zero, .. } = &mut incomplete_facts.simulation_paths
    else {
        panic!("synthetic fixture paths")
    };
    zero.flat = false;
    incomplete_facts.calibration_required_n = 100; // tests may use small N

    input.scopes = vec![
        OpportunityScopeFact {
            instrument: nvda,
            pair_id: pair,
            direction: Direction::SellABuyB,
            target_bucket: TargetBucketUsd::U1k,
            facts: open_facts,
        },
        OpportunityScopeFact {
            instrument: nvda,
            pair_id: pair,
            direction: Direction::SellBBuyA,
            target_bucket: TargetBucketUsd::U1k,
            facts: quiet_facts,
        },
        OpportunityScopeFact {
            instrument: nvda,
            pair_id: pair,
            direction: Direction::SellABuyB,
            target_bucket: TargetBucketUsd::U5k,
            facts: reject_facts,
        },
        OpportunityScopeFact {
            instrument: nvda,
            pair_id: pair,
            direction: Direction::SellBBuyA,
            target_bucket: TargetBucketUsd::U5k,
            facts: incomplete_facts,
        },
    ];

    input.activation_outbox = Some(ActivationOutboxInsert {
        activation_request_id: vec![0xAB; 32],
        cost_model_payload: b"cost_model_activation_v1".to_vec(),
        cost_model_payload_hash: [0xCD; 32],
        created_utc_ns: 1_700_000_000_000_000_000,
    });

    input
}

#[test]
fn rich_root_produces_structured_stage_payloads() {
    let pipeline = DerivedPipeline::new();
    let input = rich_root(900);
    let batches = pipeline.process_root(&input, ScheduleNoise::Shuffle { seed: 7 });

    assert_eq!(batches.len(), 7);
    for (i, b) in batches.iter().enumerate() {
        assert_eq!(b.stage_code, STAGE_ORDER[i].as_u16());
        assert!(b.stage_complete);
        for e in &b.events {
            assert!(
                !is_legacy_label_placeholder(&e.payload),
                "placeholder at stage {}: {}",
                b.stage_code,
                String::from_utf8_lossy(&e.payload)
            );
        }
    }

    // Stage 10 health facts
    let mut venue_codes = Vec::new();
    for e in &batches[0].events {
        let p: VenueHealthPayload = decode_stage_payload(&e.payload).unwrap();
        assert_eq!(p.schema_version, STAGE_PAYLOAD_SCHEMA_VERSION);
        assert!(p.storage_writable);
        venue_codes.push(p.venue_code);
    }
    assert!(venue_codes.iter().any(|v| v == "hyperliquid_xyz"));

    // Stage 20 book: generation/cursor/gap
    let books: Vec<BookStatePayload> = batches[1]
        .events
        .iter()
        .map(|e| decode_stage_payload(&e.payload).unwrap())
        .collect();
    assert!(books.iter().any(|b| b.cursor == 42 && b.strict_usable));
    assert!(books.iter().any(|b| b.has_gap && b.health == "Stale"));

    // Stage 30: at least one real L2 normalize path
    let norms: Vec<NormalizationPayload> = batches[2]
        .events
        .iter()
        .map(|e| decode_stage_payload(&e.payload).unwrap())
        .collect();
    let filled_levels: Vec<_> = norms
        .iter()
        .filter(|n| n.levels_used && n.sizing_status == "Filled")
        .collect();
    assert!(
        !filled_levels.is_empty(),
        "expected real L2 normalize with Filled"
    );
    let n0 = filled_levels[0];
    assert!(n0.gross_entry_bps.is_some());
    assert!(n0.sell_vwap_usd.unwrap() > Decimal::ZERO);
    assert!(n0.buy_vwap_usd.unwrap() > Decimal::ZERO);
    assert!(n0.risk_notional_usd.unwrap() > Decimal::ZERO);

    // Stage 40 lifecycle
    let opps: Vec<OpportunityPayload> = batches[3]
        .events
        .iter()
        .map(|e| decode_stage_payload(&e.payload).unwrap())
        .collect();
    assert!(
        opps.iter().any(|o| o.lifecycle_phase == "Opened"),
        "expected Opened phase for net>=open"
    );
    assert!(
        opps.iter().any(|o| o.lifecycle_phase == "Inactive"),
        "expected Inactive for net<open"
    );
    let opened = opps.iter().find(|o| o.lifecycle_phase == "Opened").unwrap();
    assert!(opened.root_opportunity_id_hex.is_some());
    assert!(opened.opportunity_id_hex.is_some());
    assert!(opened.net_bps >= opened.open_threshold_bps);

    // Stage 50 simulation
    let sims: Vec<SimulationPayload> = batches[4]
        .events
        .iter()
        .map(|e| decode_stage_payload(&e.payload).unwrap())
        .collect();
    assert!(sims.iter().any(|s| s.outcome == "Completed"));
    assert!(sims.iter().any(|s| s.outcome == "Incomplete"));
    let completed = sims.iter().find(|s| s.outcome == "Completed").unwrap();
    assert!(completed.cost_observation_bps.is_some());
    assert!(completed.zero_latency_exec_bps.is_some());
    assert_eq!(
        completed.calibration_required_n,
        PRODUCTION_REQUIRED_SAMPLES
    );
    let incomplete = sims
        .iter()
        .find(|s| s.outcome == "Incomplete")
        .expect("explicit non-flat synthetic path");
    assert_eq!(incomplete.incomplete_reason.as_deref(), Some("NotFlat"));
    assert_eq!(incomplete.cost_observation_bps, None);
    assert_eq!(incomplete.zero_latency_exec_bps, None);
    assert_eq!(incomplete.latency_adverse_bps, None);
    assert_eq!(incomplete.failure_recovery_bps, None);
    // Eligibility is computed without open/close thresholds (sample may still be eligible
    // when net is low if sizing/health/horizon OK — quiet scope net=1 still eligible).
    assert!(sims.iter().any(|s| s.sample_eligible));

    // Stage 60 risk
    let risks: Vec<RiskPayload> = batches[5]
        .events
        .iter()
        .map(|e| decode_stage_payload(&e.payload).unwrap())
        .collect();
    assert!(risks.iter().any(|r| r.decision == "Allow"));
    assert!(risks.iter().any(|r| r.decision == "Reject"));
    let rejected = risks.iter().find(|r| r.decision == "Reject").unwrap();
    assert!(rejected.reject_reason.is_some());

    // Stage 70 reporting + activation outbox same batch
    assert!(batches[6].activation_outbox.is_some());
    let reps: Vec<ReportingPayload> = batches[6]
        .events
        .iter()
        .map(|e| decode_stage_payload(&e.payload).unwrap())
        .collect();
    assert!(reps.iter().all(|r| r.activation_outbox_attached));
    assert!(reps.iter().any(|r| r.lifecycle_phase == "Opened"));
    assert!(reps.iter().any(|r| r.risk_decision == "Reject"));
}

#[test]
fn activation_outbox_commits_with_stage_70_same_tx() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("derived.db");
    let sequencer = DerivedEventSequencer::open(&path).unwrap();
    let pipeline = DerivedPipeline::new();
    let input = rich_root(901);

    let batches = pipeline
        .process_and_commit(&sequencer, &input, ScheduleNoise::None)
        .unwrap();

    // Only stage 70 carries outbox.
    for b in &batches {
        if b.stage_code == StageCode::Reporting.as_u16() {
            assert!(b.activation_outbox.is_some());
        } else {
            assert!(b.activation_outbox.is_none());
        }
    }

    let row = sequencer
        .store()
        .get_outbox(&[0xAB; 32])
        .unwrap()
        .expect("activation outbox row");
    assert_eq!(row.activation_request_id, vec![0xAB; 32]);
    assert_eq!(row.state, storage::OutboxState::Pending);
}
