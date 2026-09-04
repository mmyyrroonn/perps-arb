use app_monitor::public_path::load_transport_audit_runtime_config;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::Duration;

fn workspace_config() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config")
}

fn copy_tree(source: &Path, destination: &Path) {
    fs::create_dir_all(destination).unwrap();
    for entry in fs::read_dir(source).unwrap() {
        let entry = entry.unwrap();
        let target = destination.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &target);
        } else {
            fs::copy(entry.path(), target).unwrap();
        }
    }
}

fn config_with_transport(body: &str) -> (tempfile::TempDir, PathBuf) {
    let temp = tempfile::tempdir().unwrap();
    let config = temp.path().join("config");
    copy_tree(&workspace_config(), &config);
    fs::write(config.join("transport_audit.toml"), body).unwrap();
    (temp, config)
}

fn monitor(config: &Path, data: &Path, args: &[&str]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_perps-monitor"));
    command
        .args(args)
        .arg("--config")
        .arg(config)
        .arg("--data")
        .arg(data)
        .output()
        .expect("run perps-monitor")
}

fn assert_transport_error(output: &Output) {
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("transport_audit.toml"), "stderr: {stderr}");
    assert!(stderr.contains("unknown field"), "stderr: {stderr}");
}

#[test]
fn strict_transport_loader_rejects_unknown_top_level_and_nested_keys() {
    for body in [
        "[readinesz]\nstrict_usable_required = true\n",
        "[readiness]\nstrict_usable_required = true\nunready_reset_timer_mz = 5_000\n",
    ] {
        let (_temp, config) = config_with_transport(body);
        let error = load_transport_audit_runtime_config(&config).unwrap_err();
        let message = format!("{error:#}");
        assert!(message.contains("transport_audit.toml"), "{message}");
        assert!(message.contains("unknown field"), "{message}");
    }
}

#[test]
fn present_transport_file_propagates_parse_and_io_errors() {
    let (_temp, config) = config_with_transport("[readiness]\nstrict_usable_required = \"yes\"\n");
    let parse_error = load_transport_audit_runtime_config(&config).unwrap_err();
    assert!(format!("{parse_error:#}").contains("parse transport_audit.toml"));

    let temp = tempfile::tempdir().unwrap();
    fs::create_dir(temp.path().join("transport_audit.toml")).unwrap();
    let io_error = load_transport_audit_runtime_config(temp.path()).unwrap_err();
    assert!(format!("{io_error:#}").contains("read transport_audit.toml"));
}

#[test]
fn zero_transport_values_keep_the_previous_safe_normalization() {
    let (_temp, config) = config_with_transport(
        "[ws_continuity]\ninbound_activity_timeout_ms = 0\n\
         [skew]\nmax_exchange_offset_ms = 0\n\
         [readiness]\nstrict_usable_required = false\nunready_reset_timer_ms = 0\n",
    );
    let loaded = load_transport_audit_runtime_config(&config).unwrap();

    assert_eq!(
        loaded.freshness.inbound_activity_timeout(),
        Duration::from_secs(10)
    );
    assert_eq!(loaded.accumulator.max_exchange_offset_ns, 1_000_000_000);
    assert!(!loaded.readiness.strict_usable_required);
    assert_eq!(
        loaded.readiness.unready_reset_timer,
        Duration::from_millis(1)
    );
}

#[test]
fn missing_transport_file_uses_fail_closed_runtime_defaults() {
    let temp = tempfile::tempdir().unwrap();
    let loaded = load_transport_audit_runtime_config(temp.path()).unwrap();

    assert_eq!(
        loaded.freshness.inbound_activity_timeout(),
        Duration::from_secs(10)
    );
    assert_eq!(loaded.accumulator.max_exchange_offset_ns, 1_000_000_000);
    assert!(loaded.readiness.strict_usable_required);
    assert_eq!(loaded.readiness.unready_reset_timer, Duration::from_secs(5));
}

#[test]
fn workspace_transport_keys_map_to_their_runtime_consumers() {
    let loaded = load_transport_audit_runtime_config(&workspace_config()).unwrap();

    assert_eq!(
        loaded.freshness.inbound_activity_timeout(),
        Duration::from_millis(10_000)
    );
    assert_eq!(loaded.accumulator.max_exchange_offset_ns, 1_000_000_000);
    assert!(loaded.readiness.strict_usable_required);
    assert_eq!(
        loaded.readiness.unready_reset_timer,
        Duration::from_millis(5_000)
    );
}

#[test]
fn misspelled_transport_table_fails_legacy_before_data_artifacts() {
    let (temp, config) = config_with_transport(
        "[readinesz]\nstrict_usable_required = true\nunready_reset_timer_ms = 5000\n",
    );
    let data = temp.path().join("legacy-output");
    let output = monitor(&config, &data, &["--legacy-monitor"]);

    assert_transport_error(&output);
    assert!(
        !data.exists(),
        "legacy preflight created {}",
        data.display()
    );
}

#[test]
fn misspelled_transport_table_fails_paper_before_output_and_on_dry_run() {
    for args in [&["--paper-mvp"][..], &["--paper-mvp", "--dry-run"][..]] {
        let (temp, config) = config_with_transport(
            "[readinesz]\nstrict_usable_required = true\nunready_reset_timer_ms = 5000\n",
        );
        let data = temp.path().join("paper-output");
        let output = monitor(&config, &data, args);

        assert_transport_error(&output);
        assert!(!data.exists(), "paper preflight created {}", data.display());
        assert!(!data.join("paper.sqlite").exists());
    }
}
