//! Production replay is bound to exact run-local simulation policy bytes.

use std::fs;

use app_monitor::run_manifest::{MonitorRunManifest, SIMULATION_POLICY_SNAPSHOT_FILENAME};
use app_replay::load_pinned_simulation_policy;
use simulation::StructuralSimulationPolicy;

fn manifest(policy_hash: Option<&str>) -> MonitorRunManifest {
    let mut value = serde_json::json!({
        "run_id": "policy-contract-run",
        "started_at_utc": "2026-07-27T00:00:00Z",
        "config_dir": "config",
        "data_dir": "unused-in-loader-contract",
        "structural_config_hash": "11".repeat(32),
        "instrument_metadata_version": "metadata-v1",
        "fee_version": "fees-v1",
        "execution_port": "NullExecution",
        "mode": "live-public",
        "nyse_calendar_snapshot_filename": "nyse_calendar.snapshot.json",
        "nyse_calendar_version": "nyse_2026_v1",
        "nyse_calendar_content_hash": "22".repeat(32),
        "simulation_policy_snapshot_filename": SIMULATION_POLICY_SNAPSHOT_FILENAME
    });
    if let Some(hash) = policy_hash {
        value["simulation_policy_hash"] = serde_json::json!(hash);
    }
    serde_json::from_value(value).unwrap()
}

fn write_snapshot(data: &std::path::Path, body: &str) {
    fs::write(data.join(SIMULATION_POLICY_SNAPSHOT_FILENAME), body).unwrap();
}

#[test]
fn production_policy_loader_rejects_missing_or_mismatched_manifest_identity() {
    let tmp = tempfile::tempdir().unwrap();
    let body = include_str!("../../../config/simulation.toml");
    write_snapshot(tmp.path(), body);

    let missing = load_pinned_simulation_policy(tmp.path(), &manifest(None)).unwrap_err();
    assert!(missing.to_string().contains("simulation_policy_hash"));

    let mismatch =
        load_pinned_simulation_policy(tmp.path(), &manifest(Some(&"00".repeat(32)))).unwrap_err();
    assert!(mismatch.to_string().contains("simulation_policy_hash"));
    assert!(mismatch.to_string().contains("mismatch"));
}

#[test]
fn matching_manifest_identity_returns_the_exact_supported_production_policy() {
    let tmp = tempfile::tempdir().unwrap();
    let body = include_str!("../../../config/simulation.toml");
    assert!(body.contains("calibration_sample_size = 100_000"));
    write_snapshot(tmp.path(), body);
    let expected = StructuralSimulationPolicy::production();
    let hash = hex::encode(expected.policy_hash());
    let pinned = load_pinned_simulation_policy(tmp.path(), &manifest(Some(&hash))).unwrap();

    assert_eq!(pinned, expected);
}

#[test]
fn pinned_snapshot_with_unknown_key_fails_closed() {
    let tmp = tempfile::tempdir().unwrap();
    let body = format!(
        "unknown_snapshot_key = true\n{}",
        include_str!("../../../config/simulation.toml")
    );
    write_snapshot(tmp.path(), &body);
    let hash = hex::encode(StructuralSimulationPolicy::production().policy_hash());

    let error = load_pinned_simulation_policy(tmp.path(), &manifest(Some(&hash))).unwrap_err();
    let message = format!("{error:#}");
    assert!(message.contains("unknown field"), "{message}");
}

#[test]
fn semantically_pinned_but_unsupported_old_policy_fails_closed() {
    let tmp = tempfile::tempdir().unwrap();
    let body = include_str!("../../../config/simulation.toml").replace(
        "simulation_horizon_ms = 5_000",
        "simulation_horizon_ms = 5_001",
    );
    let unsupported = StructuralSimulationPolicy::parse_toml(&body).unwrap();
    assert_ne!(unsupported, StructuralSimulationPolicy::production());
    write_snapshot(tmp.path(), &body);

    let hash = hex::encode(unsupported.policy_hash());
    let error = load_pinned_simulation_policy(tmp.path(), &manifest(Some(&hash))).unwrap_err();
    let message = format!("{error:#}");
    assert!(message.contains("unsupported"), "{message}");
    assert!(message.contains("exact match"), "{message}");
}
