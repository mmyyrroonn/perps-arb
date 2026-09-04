//! Table-driven structural vs evaluation policy hash field flips (V7 Phase 8).

use rust_decimal_macros::dec;
use simulation::{EvaluationPolicy, StructuralSimulationPolicy};

type StructuralMut = Box<dyn Fn(&mut StructuralSimulationPolicy)>;
type EvaluationMut = Box<dyn Fn(&mut EvaluationPolicy)>;

#[test]
fn structural_policy_field_table_each_flip_changes_hash() {
    let base = StructuralSimulationPolicy::production();
    let base_h = base.policy_hash();

    let cases: [(&str, StructuralMut); 9] = [
        (
            "simulation_horizon_ms",
            Box::new(|p| p.simulation_horizon_ms = 9_000),
        ),
        (
            "exit_lookup_tolerance_ms",
            Box::new(|p| p.exit_lookup_tolerance_ms = 2_500),
        ),
        (
            "venue_latency_model_versions",
            Box::new(|p| p.venue_latency_model_versions = "grvt=grvt_latency_v2".into()),
        ),
        (
            "venue_taker_latency_ms",
            Box::new(|p| p.venue_taker_latency_ms = "grvt=120".into()),
        ),
        (
            "fill_model_version",
            Box::new(|p| p.fill_model_version = "alt_fill_v2".into()),
        ),
        (
            "failure_scenario_set_version",
            Box::new(|p| p.failure_scenario_set_version = "m0_v2".into()),
        ),
        (
            "recovery_policy_version",
            Box::new(|p| p.recovery_policy_version = "force_flat_v2".into()),
        ),
        (
            "price_protection_rules",
            Box::new(|p| p.price_protection_rules = "strict_v1".into()),
        ),
        (
            "cost_observation_formula_version",
            Box::new(|p| p.cost_observation_formula_version = "v6_unique".into()),
        ),
    ];

    for (name, mutate) in cases {
        let mut p = base.clone();
        mutate(&mut p);
        assert_ne!(
            p.policy_hash(),
            base_h,
            "structural field {name} must change structural simulation policy hash"
        );
    }
}

#[test]
fn evaluation_policy_field_table_each_flip_changes_hash_not_structural() {
    let base_sim = StructuralSimulationPolicy::production();
    let sim_h = base_sim.policy_hash();
    let base = EvaluationPolicy::production();
    let base_h = base.policy_hash();

    let cases: [(&str, EvaluationMut); 9] = [
        (
            "open_threshold_bps",
            Box::new(|p| p.open_threshold_bps = dec!(42)),
        ),
        (
            "close_hysteresis_bps",
            Box::new(|p| p.close_hysteresis_bps = dec!(3)),
        ),
        (
            "candidate_min_margin_bps",
            Box::new(|p| p.candidate_min_margin_bps = dec!(9)),
        ),
        (
            "open_threshold_formula_version",
            Box::new(|p| p.open_threshold_formula_version = "other_v2".into()),
        ),
        (
            "required_state_count",
            Box::new(|p| p.required_state_count = 1_000),
        ),
        (
            "required_valid_time_numer",
            Box::new(|p| p.required_valid_time_numer = 950),
        ),
        (
            "required_valid_time_denom",
            Box::new(|p| p.required_valid_time_denom = 1001),
        ),
        (
            "rebuild_acceptance_rules_version",
            Box::new(|p| p.rebuild_acceptance_rules_version = "rebuild_alt".into()),
        ),
        (
            "minimum_closed_segments",
            Box::new(|p| p.minimum_closed_segments = 5),
        ),
    ];

    for (name, mutate) in cases {
        let mut p = base.clone();
        mutate(&mut p);
        assert_ne!(
            p.policy_hash(),
            base_h,
            "evaluation field {name} must change evaluation policy hash"
        );
        // Structural simulation policy is independent.
        assert_eq!(
            StructuralSimulationPolicy::production().policy_hash(),
            sim_h,
            "evaluation field {name} must not affect structural simulation policy hash"
        );
    }
}

#[test]
fn load_workspace_simulation_toml_matches_production() {
    let path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config/simulation.toml");
    let loaded = StructuralSimulationPolicy::load_from_path(&path).expect("load");
    assert_eq!(loaded, StructuralSimulationPolicy::production());
}
