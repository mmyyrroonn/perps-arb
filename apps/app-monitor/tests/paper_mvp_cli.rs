use app_monitor::paper_mvp::PaperMvpRuntime;
use paper_mvp::{AcceptanceReport, ClockAcceptanceEvidence};
use std::path::Path;
use std::process::Command;

#[test]
fn paper_mvp_dry_run_has_no_execution_capability_or_legacy_write_paths() {
    let output = Command::new(env!("CARGO_BIN_EXE_perps-monitor"))
        .args(["--paper-mvp", "--dry-run", "--config", "../../config"])
        .output()
        .expect("run perps-monitor dry-run");
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains("PaperExecutionPort"));
    assert!(stdout.contains("core_feeds=18"));
    assert!(stdout.contains("scopes=18"));
    assert!(stdout.contains("raw_writes=0"));
    assert!(stdout.contains("derived_writes=0"));
    assert!(stdout.contains("replay_writes=0"));
    assert!(stdout.contains("auth=none"));
    assert!(stdout.contains("signing=none"));
    assert!(stdout.contains("order_submission=none"));
}

#[test]
fn paper_mvp_finish_writes_real_acceptance_state_without_claiming_readiness() {
    let output = tempfile::tempdir().unwrap();
    let config = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
    let runtime = PaperMvpRuntime::start(&config, output.path()).unwrap();

    runtime.finish().unwrap();

    let report: AcceptanceReport = serde_json::from_slice(
        &std::fs::read(output.path().join("acceptance_state.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(report.ready_feed_count, 0);
    assert_eq!(report.ready_scope_count, 0);
    assert_eq!(report.ready_fx_count, 0);
    assert!(report.ledger_healthy);
    assert!(report.database_bytes > 0);
    assert!(report.database_rows > 0);
    assert!(!report.qualified_ready);
    assert!(!report.qualified_ready_complete);
    assert!(report.no_synthetic_facts);
    assert!(report.no_real_execution);
    assert_eq!(report.reconciliation_failure_count, 0);
}

#[test]
fn compact_paper_mvp_is_the_default_cli_route() {
    let output = Command::new(env!("CARGO_BIN_EXE_perps-monitor"))
        .args(["--dry-run", "--config", "../../config"])
        .output()
        .expect("run default perps-monitor dry-run");
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains("PaperMvpRuntime ready"));
    assert!(stdout.contains("raw_writes=0"));
    assert!(stdout.contains("order_submission=none"));
}

#[test]
fn paper_mvp_serializes_healthy_clock_evidence() {
    let output = tempfile::tempdir().unwrap();
    let config = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
    let mut runtime = PaperMvpRuntime::start(&config, output.path()).unwrap();
    runtime.set_clock_evidence(ClockAcceptanceEvidence {
        healthy: true,
        source_count: 2,
        local_minus_utc_ns: Some(1_305_000_000),
        uncertainty_ns: Some(12_000_000),
        last_refresh_age_ms: 0,
        refresh_failures: 0,
        discontinuity_count: 0,
    });

    runtime.finish().unwrap();

    let report: AcceptanceReport = serde_json::from_slice(
        &std::fs::read(output.path().join("acceptance_state.json")).unwrap(),
    )
    .unwrap();
    assert!(report.clock_healthy);
    assert_eq!(report.clock_source_count, 2);
    assert_eq!(report.clock_local_minus_utc_ns, Some(1_305_000_000));
    assert_eq!(report.clock_uncertainty_ns, Some(12_000_000));
}
