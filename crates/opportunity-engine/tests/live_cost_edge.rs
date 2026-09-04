//! Task 7: executable net edge from filled VWAP − one cost observation.
//!
//! ```text
//! gross_entry_bps = (sell_bid_vwap / buy_ask_vwap - 1) * 10000
//! executable_net_edge_bps = gross_entry_bps - cost_observation_bps
//! ```
//!
//! Numeric edge is gated on both legs supported/strict/fresh/shadow-healthy/
//! clock-not-invalid/gap-free/FX-healthy/within max skew. Live path must not
//! inject caller net_bps.

use core_domain::ids::{CanonicalInstrumentId, PairId, VenueId};
use core_domain::{Direction, TargetBucketUsd};
use opportunity_engine::{
    decode_stage_payload, edge_gates_ok, executable_net_edge_bps, gross_entry_bps, DerivedPipeline,
    NormalizationPayload, OpportunityPayload, OpportunityScopeFact, RootPipelineInput,
    ScheduleNoise, ScopeDomainFacts, ScopeLevelFact, ScopeSimulationPaths, SimulationPayload,
};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use simulation::{cost_observation_bps, observe_cost, PathPnL, SimulationOutcome};
use venue_api::BookHealth;

/// Hand-sized L2 books so filled VWAPs are exact.
///
/// Sell bids: 1 unit @ 100.50 → sell VWAP = 100.50
/// Buy asks:  1 unit @ 100.00 → buy VWAP  = 100.00
/// gross = (100.50/100.00 - 1) * 10000 = 50 bps
fn filled_levels() -> (Vec<ScopeLevelFact>, Vec<ScopeLevelFact>) {
    (
        vec![ScopeLevelFact {
            venue_price: dec!(100.50),
            venue_qty: dec!(20),
        }],
        vec![ScopeLevelFact {
            venue_price: dec!(100.00),
            venue_qty: dec!(20),
        }],
    )
}

/// Path inputs sized so cost is exact at a given risk_notional.
///
/// At risk = R:
///   zero: fees=0.0005*R, slip=0.0005*R → exec = 10 bps; pnl = 0.002*R
///   delayed: pnl = 0.0015*R → adverse = 5 bps
///   failure: same as delayed → recovery = 0
///   total = 15 bps (independent of R when fees/slip/pnl scale with R)
fn cost_paths_15_bps_at(risk: Decimal) -> (PathPnL, PathPnL, Vec<PathPnL>) {
    let z = PathPnL {
        pnl_usd: risk * dec!(0.002),
        fees_usd: risk * dec!(0.0005),
        slippage_usd: risk * dec!(0.0005),
        flat: true,
    };
    let d = PathPnL {
        pnl_usd: risk * dec!(0.0015),
        fees_usd: risk * dec!(0.0005),
        slippage_usd: risk * dec!(0.0005),
        flat: true,
    };
    let failures = vec![PathPnL {
        pnl_usd: risk * dec!(0.0015),
        fees_usd: risk * dec!(0.0005),
        slippage_usd: risk * dec!(0.0005),
        flat: true,
    }];
    (z, d, failures)
}

fn live_scope(mut facts: ScopeDomainFacts) -> OpportunityScopeFact {
    let instrument = CanonicalInstrumentId::from_str("equity:US:NVDA");
    let pair = PairId::new(
        instrument,
        VenueId::from_str("hyperliquid_xyz"),
        VenueId::from_str("lighter_standard"),
    );
    // Live path: never inject net.
    facts.inject_net_bps = false;
    OpportunityScopeFact {
        instrument,
        pair_id: pair,
        direction: Direction::SellABuyB,
        target_bucket: TargetBucketUsd::U1k,
        facts,
    }
}

fn base_live_facts() -> ScopeDomainFacts {
    // Paths scaled to the ~U1k sized risk so cost stays ~15 bps on the filled path.
    // Exact cost is re-derived from sized risk in the pipeline assertion.
    let approx_risk = dec!(1000);
    let (z, d, failures) = cost_paths_15_bps_at(approx_risk);
    let (sell, buy) = filled_levels();
    let mut f = ScopeDomainFacts::synthetic("hyperliquid_xyz", "lighter_standard", "NVDA", 999);
    // Poison injected net so any injection leak fails assertions loudly.
    f.net_bps = dec!(999);
    f.inject_net_bps = false;
    f.sell_levels = sell;
    f.buy_levels = buy;
    f.simulation_paths = ScopeSimulationPaths::Available {
        zero: z,
        delayed: d,
        failures,
    };
    f.risk_notional_usd = Some(approx_risk);
    f.open_threshold_bps = dec!(5);
    f.close_threshold_bps = dec!(4);
    // All edge gates healthy by default.
    f.leg_a_supported = true;
    f.leg_b_supported = true;
    f.leg_a_fresh = true;
    f.leg_b_fresh = true;
    f.shadow_healthy_a = true;
    f.shadow_healthy_b = true;
    f.clock_not_invalid = true;
    f.source_skew_ok = true;
    f.book_a_health = BookHealth::Healthy;
    f.book_b_health = BookHealth::Healthy;
    f.has_sequence_gap_a = false;
    f.has_sequence_gap_b = false;
    f.fx_healthy = true;
    f.data_valid = true;
    f
}

#[test]
fn formula_helpers_exact_decimal() {
    let gross = gross_entry_bps(dec!(100.50), dec!(100.00)).unwrap();
    assert_eq!(gross, dec!(50));
    let net = executable_net_edge_bps(gross, dec!(15));
    assert_eq!(net, dec!(35));
}

#[test]
fn live_edge_from_filled_vwap_minus_one_cost_observation() {
    // Hand-check: at risk=1000, scaled paths yield exactly 15 bps cost.
    let (z_hand, d_hand, f_hand) = cost_paths_15_bps_at(dec!(1000));
    assert_eq!(
        cost_observation_bps(&z_hand, &d_hand, &f_hand, dec!(1000)),
        dec!(15)
    );
    let expected_gross = gross_entry_bps(dec!(100.50), dec!(100.00)).unwrap();
    assert_eq!(expected_gross, dec!(50));
    assert_eq!(executable_net_edge_bps(expected_gross, dec!(15)), dec!(35));

    let facts = base_live_facts();
    assert!(
        edge_gates_ok(&facts),
        "healthy live facts must pass edge gates"
    );
    let ScopeSimulationPaths::Available {
        zero: path_z,
        delayed: path_d,
        failures: path_f,
    } = &facts.simulation_paths
    else {
        panic!("explicit computed-path fixture")
    };
    let path_z = path_z.clone();
    let path_d = path_d.clone();
    let path_f = path_f.clone();

    let mut input = RootPipelineInput::new(7);
    input.scopes = vec![live_scope(facts)];
    let batches = DerivedPipeline::new().process_root(&input, ScheduleNoise::None);

    let norms: Vec<NormalizationPayload> = batches[2]
        .events
        .iter()
        .map(|e| decode_stage_payload(&e.payload).unwrap())
        .collect();
    assert_eq!(norms.len(), 1);
    assert_eq!(norms[0].sizing_status, "Filled");
    assert!(norms[0].levels_used);
    assert_eq!(norms[0].sell_vwap_usd, Some(dec!(100.50)));
    assert_eq!(norms[0].buy_vwap_usd, Some(dec!(100.00)));
    assert_eq!(norms[0].gross_entry_bps, Some(expected_gross));

    // Cost uses the sized risk_notional from the filled bucket (exact Decimal).
    let sized_risk = norms[0].risk_notional_usd.expect("filled risk");
    assert!(sized_risk > Decimal::ZERO);
    let expected_cost = cost_observation_bps(&path_z, &path_d, &path_f, sized_risk);
    let expected_net = executable_net_edge_bps(expected_gross, expected_cost);

    let sims: Vec<SimulationPayload> = batches[4]
        .events
        .iter()
        .map(|e| decode_stage_payload(&e.payload).unwrap())
        .collect();
    assert_eq!(sims[0].outcome, "Completed");
    assert_eq!(sims[0].cost_observation_bps, Some(expected_cost));

    let opps: Vec<OpportunityPayload> = batches[3]
        .events
        .iter()
        .map(|e| decode_stage_payload(&e.payload).unwrap())
        .collect();
    // Must equal Section 3 formula — never the poisoned 999 injection.
    assert_eq!(opps[0].net_bps, expected_net);
    assert_eq!(opps[0].gross_entry_bps, Some(expected_gross));
    assert_eq!(opps[0].net_bps, expected_gross - expected_cost);
    assert_ne!(opps[0].net_bps, dec!(999));
    // Cost is a subtraction from gross, never treated as profit.
    assert!(expected_cost > Decimal::ZERO);
    assert!(opps[0].net_bps < expected_gross);
    assert!(opps[0].data_valid);
    // ~15 bps cost on ~U1k fill → net ~35 → Opened (open threshold 5).
    assert!(
        expected_net >= dec!(5),
        "expected openable net, got {expected_net} (cost={expected_cost}, risk={sized_risk})"
    );
    assert_eq!(opps[0].lifecycle_phase, "Opened");
}

#[test]
fn edge_gate_blocks_numeric_edge_when_shadow_unhealthy() {
    let mut facts = base_live_facts();
    facts.shadow_healthy_a = false;
    assert!(!edge_gates_ok(&facts));

    let mut input = RootPipelineInput::new(8);
    input.scopes = vec![live_scope(facts)];
    let batches = DerivedPipeline::new().process_root(&input, ScheduleNoise::None);
    let opps: Vec<OpportunityPayload> = batches[3]
        .events
        .iter()
        .map(|e| decode_stage_payload(&e.payload).unwrap())
        .collect();
    // No numeric edge → fail closed (data_valid false, Inactive).
    assert!(!opps[0].data_valid);
    assert_eq!(opps[0].lifecycle_phase, "Inactive");
    // Must not surface the poisoned injected 999 as "edge".
    assert_ne!(opps[0].net_bps, dec!(999));
}

#[test]
fn edge_gate_blocks_on_gap_fx_skew_clock_fresh_support() {
    type Mutate = Box<dyn Fn(&mut ScopeDomainFacts)>;
    let cases: Vec<(&str, Mutate)> = vec![
        ("gap_a", Box::new(|f| f.has_sequence_gap_a = true)),
        ("fx", Box::new(|f| f.fx_healthy = false)),
        ("skew", Box::new(|f| f.source_skew_ok = false)),
        ("clock", Box::new(|f| f.clock_not_invalid = false)),
        ("fresh_b", Box::new(|f| f.leg_b_fresh = false)),
        ("support_a", Box::new(|f| f.leg_a_supported = false)),
        (
            "strict_b",
            Box::new(|f| f.book_b_health = BookHealth::Stale),
        ),
        ("shadow_b", Box::new(|f| f.shadow_healthy_b = false)),
    ];
    for (name, mutate) in cases {
        let mut facts = base_live_facts();
        mutate(&mut facts);
        assert!(
            !edge_gates_ok(&facts),
            "gate {name} should block edge eligibility"
        );
        let mut input = RootPipelineInput::new(100);
        input.scopes = vec![live_scope(facts)];
        let batches = DerivedPipeline::new().process_root(&input, ScheduleNoise::None);
        let opp: OpportunityPayload = decode_stage_payload(&batches[3].events[0].payload).unwrap();
        assert!(
            !opp.data_valid,
            "gate {name}: data_valid must be false when edge blocked"
        );
        assert_ne!(
            opp.net_bps,
            dec!(999),
            "gate {name}: must not use injected net"
        );
    }
}

#[test]
fn synthetic_helper_may_retain_explicit_net_input() {
    // inject_net_bps defaults true on synthetic — pipeline keeps explicit net.
    let facts = ScopeDomainFacts::synthetic("hyperliquid_xyz", "lighter_standard", "NVDA", 12);
    assert!(facts.inject_net_bps);
    let mut input = RootPipelineInput::new(9);
    let instrument = CanonicalInstrumentId::from_str("equity:US:NVDA");
    input.scopes = vec![OpportunityScopeFact {
        instrument,
        pair_id: PairId::new(
            instrument,
            VenueId::from_str("hyperliquid_xyz"),
            VenueId::from_str("lighter_standard"),
        ),
        direction: Direction::SellABuyB,
        target_bucket: TargetBucketUsd::U1k,
        facts,
    }];
    let batches = DerivedPipeline::new().process_root(&input, ScheduleNoise::None);
    let opp: OpportunityPayload = decode_stage_payload(&batches[3].events[0].payload).unwrap();
    assert_eq!(opp.net_bps, dec!(12));
    assert_eq!(opp.lifecycle_phase, "Opened");
}

#[test]
fn synthetic_fixture_paths_keep_the_hand_checked_cost_formula() {
    let facts = ScopeDomainFacts::synthetic("hyperliquid_xyz", "lighter_standard", "NVDA", 12);
    let ScopeSimulationPaths::Available {
        zero,
        delayed,
        failures,
    } = &facts.simulation_paths
    else {
        panic!("synthetic fixtures must carry explicit paths")
    };

    assert_eq!(
        observe_cost(zero, delayed, failures, dec!(1000)),
        SimulationOutcome::Completed {
            cost_observation_bps: dec!(27.5),
            components: simulation::CostComponents {
                zero_latency_execution_cost_bps: dec!(7.5),
                latency_adverse_bps: dec!(10),
                failure_recovery_bps: dec!(10),
            },
        }
    );
}
