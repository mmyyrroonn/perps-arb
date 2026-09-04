use simulation::{StructuralSimulationPolicy, PRODUCTION_REQUIRED_SAMPLES};

fn valid_scalar_fields() -> String {
    format!(
        r#"simulation_horizon_ms = 5_000
exit_lookup_tolerance_ms = 1_000
calibration_sample_size = {PRODUCTION_REQUIRED_SAMPLES}
fill_model_version = "taker_taker_l2_v1"
failure_scenario_set_version = "m0_v1"
recovery_policy_version = "force_flat_v1"
price_protection_rules = "none_v1"
seed_derivation_version = "sample_id_blake3_v1"
cost_observation_formula_version = "v5_unique_cost_observation"
"#
    )
}

fn valid_model_map() -> &'static str {
    r#"[venue_latency_model_versions]
hyperliquid_xyz = "hl_latency_v1"
lighter_standard = "lighter_latency_v1"
grvt = "grvt_latency_v1"
extended_direct = "extended_latency_v1"
"#
}

fn valid_taker_map() -> &'static str {
    r#"[venue_taker_latency_ms]
hyperliquid_xyz = 50
lighter_standard = 300
grvt = 50
extended_direct = 50
"#
}

fn assert_rejected(body: &str, expected: &str) {
    let error = StructuralSimulationPolicy::parse_toml(body).unwrap_err();
    assert!(
        error.contains(expected),
        "expected {expected:?} in {error:?}"
    );
}

#[test]
fn unknown_scalar_and_misspelled_venue_table_are_rejected() {
    let workspace = include_str!("../../../config/simulation.toml");
    assert_rejected(&format!("unknown_scalar = 1\n{workspace}"), "unknown field");
    assert_rejected(
        &workspace.replace(
            "[venue_taker_latency_ms]",
            "[venue_taker_latency_milliseconds]",
        ),
        "unknown field",
    );
}

#[test]
fn both_venue_maps_are_required_and_must_be_nonempty() {
    let scalars = valid_scalar_fields();
    assert_rejected(
        &format!("{scalars}\n{}", valid_taker_map()),
        "venue_latency_model_versions",
    );
    assert_rejected(
        &format!("{scalars}\n{}", valid_model_map()),
        "venue_taker_latency_ms",
    );
    assert_rejected(
        &format!(
            "{scalars}\n[venue_latency_model_versions]\n\n{}",
            valid_taker_map()
        ),
        "venue_latency_model_versions",
    );
    assert_rejected(
        &format!(
            "{scalars}\n{}\n[venue_taker_latency_ms]\n",
            valid_model_map()
        ),
        "venue_taker_latency_ms",
    );
}

#[test]
fn calibration_sample_size_is_a_fixed_non_structural_assertion() {
    let workspace = include_str!("../../../config/simulation.toml");
    let expected = StructuralSimulationPolicy::production();
    let loaded = StructuralSimulationPolicy::parse_toml(workspace).unwrap();
    assert_eq!(loaded, expected);
    assert_eq!(loaded.policy_hash(), expected.policy_hash());

    let changed = workspace.replace(
        "calibration_sample_size = 100_000",
        "calibration_sample_size = 99_999",
    );
    assert_rejected(&changed, "calibration_sample_size");
    assert_rejected(&changed, "100000");
}
