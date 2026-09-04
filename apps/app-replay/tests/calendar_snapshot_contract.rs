//! N8 Task 5 RED: production replay is bound to the manifest-pinned calendar bytes.

use app_monitor::run_manifest::MonitorRunManifest;
use app_replay::load_pinned_nyse_calendar;
use std::fs;

#[test]
fn production_calendar_loader_rejects_snapshot_body_hash_mismatch() {
    let tmp = tempfile::tempdir().unwrap();
    let body = include_str!("../../../config/calendars/nyse_2026.json");
    fs::write(tmp.path().join("nyse_calendar.snapshot.json"), body).unwrap();
    let parsed: serde_json::Value = serde_json::from_str(body).unwrap();
    let version = parsed["calendar_version"].as_str().unwrap();
    let body_hash = parsed["content_hash"].as_str().unwrap();
    assert_ne!(body_hash, "00".repeat(32));

    let manifest: MonitorRunManifest = serde_json::from_value(serde_json::json!({
        "run_id": "production-run",
        "started_at_utc": "2026-07-27T00:00:00Z",
        "config_dir": "config",
        "data_dir": tmp.path().display().to_string(),
        "structural_config_hash": "11".repeat(32),
        "instrument_metadata_version": "metadata-v1",
        "fee_version": "fees-v1",
        "execution_port": "NullExecution",
        "mode": "production",
        "nyse_calendar_snapshot_filename": "nyse_calendar.snapshot.json",
        "nyse_calendar_version": version,
        "nyse_calendar_content_hash": "00".repeat(32)
    }))
    .unwrap();

    let err = load_pinned_nyse_calendar(tmp.path(), &manifest, false).unwrap_err();
    let message = format!("{err:#}");
    assert!(
        message.contains("calendar") && message.contains("hash") && message.contains("manifest"),
        "{message}"
    );
}
