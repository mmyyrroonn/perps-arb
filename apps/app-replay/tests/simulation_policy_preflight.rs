//! Review RED: policy identity fails before replay-derived evidence is created.

use std::fs;

use app_monitor::run_manifest::{
    write_run_manifest, MonitorRunManifest, NYSE_CALENDAR_SNAPSHOT_FILENAME,
    SIMULATION_POLICY_SNAPSHOT_FILENAME,
};
use app_replay::{append_generic_record, replay_data_dir, ReplayOptions, REPLAY_DERIVED_NAME};
use market_data::{EventSourceMeta, RAW_ENVELOPE_SCHEMA};
use storage::RawEventLog;

fn write_valid_run_except_policy(data: &std::path::Path, policy_hash: Option<&str>) {
    let calendar_body = include_str!("../../../config/calendars/nyse_2026.json");
    let calendar = reporting::parse_nyse_calendar_json(calendar_body).unwrap();
    let simulation_body = include_str!("../../../config/simulation.toml");
    fs::write(data.join(NYSE_CALENDAR_SNAPSHOT_FILENAME), calendar_body).unwrap();
    fs::write(
        data.join(SIMULATION_POLICY_SNAPSHOT_FILENAME),
        simulation_body,
    )
    .unwrap();
    fs::write(
        data.join("structural_config_hash.hex"),
        format!("{}\n", "11".repeat(32)),
    )
    .unwrap();

    let mut value = serde_json::json!({
        "run_id": "policy-preflight-run",
        "started_at_utc": "2026-07-27T00:00:00Z",
        "config_dir": "config",
        "data_dir": data.display().to_string(),
        "structural_config_hash": "11".repeat(32),
        "instrument_metadata_version": "metadata-v1",
        "fee_version": "fees-v1",
        "execution_port": "NullExecution",
        "mode": "live-public",
        "nyse_calendar_snapshot_filename": NYSE_CALENDAR_SNAPSHOT_FILENAME,
        "nyse_calendar_version": calendar.file.calendar_version,
        "nyse_calendar_content_hash": calendar.computed_content_hash,
        "simulation_policy_snapshot_filename": SIMULATION_POLICY_SNAPSHOT_FILENAME
    });
    if let Some(hash) = policy_hash {
        value["simulation_policy_hash"] = serde_json::json!(hash);
    }
    let manifest: MonitorRunManifest = serde_json::from_value(value).unwrap();
    write_run_manifest(data, &manifest).unwrap();

    let mut raw = RawEventLog::open(data).unwrap();
    append_generic_record(
        &mut raw,
        RAW_ENVELOPE_SCHEMA,
        1_785_158_999_000_000_000,
        20_000_000_000,
        &EventSourceMeta::default(),
        b"opaque-policy-preflight",
    )
    .unwrap();
}

#[test]
fn missing_or_mismatched_policy_pin_fails_before_replay_derived_evidence() {
    for policy_hash in [None, Some("00".repeat(32))] {
        let tmp = tempfile::tempdir().unwrap();
        write_valid_run_except_policy(tmp.path(), policy_hash.as_deref());
        let derived = tmp.path().join(REPLAY_DERIVED_NAME);

        let error = replay_data_dir(
            tmp.path(),
            &ReplayOptions {
                write_derived: true,
                derived_path: None,
                write_semantic_hex: false,
            },
        )
        .expect_err("production replay policy identity must fail closed");

        let message = format!("{error:#}");
        assert!(message.contains("simulation_policy_hash"), "{message}");
        assert!(
            !derived.exists(),
            "no replay derived DB before policy validation"
        );
        assert!(!tmp.path().join("semantic_hash.hex").exists());
    }
}
