//! Report projection from real derived.db / raw must match SQLite + raw counts.
//!
//! Fixture: `fixtures/synthetic/m0_smoke` (Phase 6 golden).

use core_domain::events::StageCode;
use core_domain::IngestSeq;
use opportunity_engine::{M1GateThresholds, ReportConclusion};
use reporting::{
    discover_run_dir, is_run_dir, load_nyse_calendar, load_reporting_config, project_run,
    write_daily_report, DailyReportInput, RunManifest, CANDIDATE_VENUE_CODES, CORE_VENUE_CODES,
    OUTPUT_FILES,
};
use rusqlite::Connection;
use std::fs;
use std::path::PathBuf;
use storage::{DerivedStore, RawEventLog};

fn workspace_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn m0_smoke() -> PathBuf {
    workspace_root().join("fixtures/synthetic/m0_smoke")
}

fn copy_dir_bytes(source: &std::path::Path, destination: &std::path::Path) {
    fs::create_dir_all(destination).unwrap();
    for entry in fs::read_dir(source).unwrap() {
        let entry = entry.unwrap();
        let source_path = entry.path();
        let destination_path = destination.join(entry.file_name());
        let file_type = entry.file_type().unwrap();
        if file_type.is_dir() {
            copy_dir_bytes(&source_path, &destination_path);
        } else if file_type.is_file() {
            fs::copy(&source_path, &destination_path).unwrap();
        } else {
            panic!("unsupported fixture entry {}", source_path.display());
        }
    }
}

fn isolated_m0_smoke() -> (tempfile::TempDir, PathBuf) {
    let temp = tempfile::tempdir().unwrap();
    let smoke = temp.path().join("m0_smoke");
    copy_dir_bytes(&m0_smoke(), &smoke);
    (temp, smoke)
}

#[test]
fn m0_smoke_is_run_dir_and_discoverable() {
    let smoke = m0_smoke();
    assert!(smoke.is_dir(), "missing fixture {}", smoke.display());
    assert!(is_run_dir(&smoke));
    let discovered = discover_run_dir(&smoke).expect("discover");
    assert_eq!(discovered, smoke);

    // Parent discovery: fixtures/synthetic → first child that is a run dir.
    let parent = smoke.parent().unwrap();
    let from_parent = discover_run_dir(parent).expect("discover parent");
    assert!(is_run_dir(&from_parent));
}

#[test]
fn projection_counts_match_sqlite_and_raw() {
    let (_fixture_temp, smoke) = isolated_m0_smoke();
    let proj = project_run(&smoke, "2026-07-13").expect("project");

    assert!(proj.has_data, "m0_smoke must have data");
    assert_eq!(proj.run_id, "m0_smoke");

    // --- Raw records ---
    let reader = RawEventLog::open_reader(&smoke).expect("raw reader");
    let raw_n = reader.scan_from(IngestSeq(1)).filter(|r| r.is_ok()).count() as u64;
    assert_eq!(proj.counts.raw_records, raw_n);
    assert!(raw_n >= 1, "smoke fixture has ≥1 raw record");

    // --- SQLite via DerivedStore API ---
    let store = DerivedStore::open(&smoke.join("derived.db")).expect("derived");
    assert_eq!(
        proj.counts.derived_events,
        store.count_all_events().unwrap()
    );
    assert_eq!(
        proj.counts.derived_batches,
        store.count_all_batches().unwrap()
    );
    assert_eq!(
        proj.counts.venue_health_events,
        store
            .count_events_for_stage(StageCode::VenueHealth.as_u16())
            .unwrap()
    );
    assert_eq!(
        proj.counts.opportunity_events,
        store
            .count_events_for_stage(StageCode::Opportunity.as_u16())
            .unwrap()
    );
    assert_eq!(
        proj.counts.simulation_events,
        store
            .count_events_for_stage(StageCode::Simulation.as_u16())
            .unwrap()
    );
    assert_eq!(
        proj.counts.reporting_events,
        store
            .count_events_for_stage(StageCode::Reporting.as_u16())
            .unwrap()
    );

    // --- Independent SQLite COUNT(*) (not via DerivedStore) ---
    let conn = Connection::open(smoke.join("derived.db")).expect("sqlite");
    let sql_events: i64 = conn
        .query_row("SELECT COUNT(*) FROM derived_events", [], |r| r.get(0))
        .unwrap();
    let sql_batches: i64 = conn
        .query_row("SELECT COUNT(*) FROM derived_batches", [], |r| r.get(0))
        .unwrap();
    let sql_opp: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM derived_events WHERE stage_code = 40",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let sql_sim: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM derived_events WHERE stage_code = 50",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let sql_venue: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM derived_events WHERE stage_code = 10",
            [],
            |r| r.get(0),
        )
        .unwrap();

    assert_eq!(proj.counts.derived_events, sql_events as u64);
    assert_eq!(proj.counts.derived_batches, sql_batches as u64);
    assert_eq!(proj.counts.opportunity_events, sql_opp as u64);
    assert_eq!(proj.counts.simulation_events, sql_sim as u64);
    assert_eq!(proj.counts.venue_health_events, sql_venue as u64);

    // Report rows track event counts (not hard-coded zero).
    assert_eq!(
        proj.opportunities.len() as u64,
        proj.counts.opportunity_events
    );
    assert!(proj.counts.opportunity_events >= 2);
    assert_eq!(
        proj.counts.complete_samples + proj.counts.incomplete_samples,
        proj.counts.simulation_events
    );
    // This checked-in legacy fixture predates the exact simulation denominator.
    // It remains readable, but every would-be completed row must fail closed.
    assert_eq!(proj.counts.complete_samples, 0);
    assert_eq!(
        proj.counts.incomplete_samples,
        proj.counts.simulation_events
    );
    assert!(proj.simulation_ledger.iter().all(|row| {
        row.status == "Incomplete"
            && row.incomplete_reason.as_deref() == Some("LegacyMissingRiskNotionalUsd")
            && row.sim_realized_pnl_usd.is_none()
    }));
    assert_eq!(
        proj.simulation.complete_samples,
        proj.counts.complete_samples
    );
    assert_eq!(
        proj.simulation.incomplete_samples,
        proj.counts.incomplete_samples
    );

    // Venue health: core + Extended candidate column present; not all Unknown.
    let venues: Vec<&str> = proj.venue_health.iter().map(|v| v.venue.as_str()).collect();
    for core in CORE_VENUE_CODES {
        assert!(
            venues.contains(core),
            "missing core venue {core} in {:?}",
            venues
        );
    }
    for cand in CANDIDATE_VENUE_CODES {
        assert!(
            venues.contains(cand),
            "missing candidate venue {cand} (Extended separate column)"
        );
    }
    assert!(
        proj.venue_health
            .iter()
            .any(|v| v.status != "Unknown" && CORE_VENUE_CODES.contains(&v.venue.as_str())),
        "core venues must not stay Unknown when stage-10 data exists"
    );
    // Extended candidate rows counted separately from core coverage.
    assert!(
        proj.counts.extended_candidate_rows >= 1,
        "Extended candidate must appear in venue stage"
    );
    // Core coverage uses ReportingPayload.coverage_included (HL↔Lighter scopes).
    assert_eq!(
        proj.counts.core_coverage_included,
        proj.counts.reporting_events
    );

    // The checked-in schema-v1 fixture has no explicit strict-state marker and
    // therefore contributes zero to M1 (fail closed; no data_valid-row fallback).
    assert_eq!(proj.m1_inputs.strict_state_count, 0);
    assert!(proj.m1_inputs.valid_time_denominator_ms > 0);
    assert!(proj.m1_inputs.has_open_eligible_lifecycle);
    // Post-cost residual on m0_smoke is negative (cost_observation > net); still non-default.
    assert_ne!(
        proj.m1_inputs.best_net_margin_bps,
        rust_decimal::Decimal::ZERO
    );

    // Fixture-scale still cannot pass M1 production thresholds → Data Insufficient.
    // But must NOT be the hard-coded empty skeleton path.
    assert_ne!(proj.counts.derived_events, 0);
    assert_ne!(proj.opportunities.len(), 0);
}

#[test]
fn projected_report_writes_artifacts_with_real_counts() {
    let root = workspace_root();
    let (_fixture_temp, smoke) = isolated_m0_smoke();
    let cfg = load_reporting_config(root.join("config/reporting.toml")).expect("cfg");
    let cal = load_nyse_calendar(root.join("config/calendars/nyse_2026.json")).expect("cal");
    let proj = project_run(&smoke, "2026-07-13").expect("project");

    let tmp = tempfile::tempdir().expect("tmp");
    let input = DailyReportInput {
        report_date_shanghai: "2026-07-13".into(),
        opportunities: proj.opportunities.clone(),
        venue_health: proj.venue_health.clone(),
        simulation: proj.simulation.clone(),
        run_manifest: RunManifest {
            run_id: proj.run_id.clone(),
            report_date_shanghai: "2026-07-13".into(),
            report_timezone: "Asia/Shanghai".into(),
            session_timezone: "America/New_York".into(),
            nyse_calendar_version: cal.file.calendar_version.clone(),
            nyse_calendar_content_hash: cal.computed_content_hash.clone(),
            nyse_calendar_source_url: cal.source_url().to_string(),
            config_version: proj.config_version.clone(),
            code_version: "test".into(),
            started_at_utc: proj.started_at_utc.clone(),
            ended_at_utc: proj.ended_at_utc.clone(),
            conclusion: String::new(),
            notes: "project_from_derived test".into(),
            transport_audit_present: proj.transport_audit_present,
        },
        cross_boundary_chains: proj.cross_boundary_chains.clone(),
        stats: vec![],
        health_incidents: Default::default(),
        m1_inputs: proj.m1_inputs.clone(),
        m1_thresholds: M1GateThresholds::production(),
        reporting_config: cfg,
        simulation_ledger: proj.simulation_ledger.clone(),
        latency_report: proj.latency_report.clone(),
        continuity_report: proj.continuity_report.clone(),
        // m0_smoke has no transport_audit.db; V8 path would force DataInsufficient either way.
        v8_require_transport_audit: true,
        transport_audit_present: proj.transport_audit_present,
    };

    let result = write_daily_report(tmp.path(), input).expect("write");
    // Fixture scale → Data Insufficient (not Candidate; not hard-zero skeleton).
    assert_eq!(result.conclusion, ReportConclusion::DataInsufficient);

    let dir = tmp.path().join("2026-07-13");
    for name in OUTPUT_FILES {
        assert!(dir.join(name).is_file(), "missing {name}");
    }

    let opps = fs::read_to_string(dir.join("opportunities.csv")).unwrap();
    // Header + one row per stage-40 event.
    assert_eq!(
        opps.lines().count() as u64,
        1 + proj.counts.opportunity_events
    );

    let health = fs::read_to_string(dir.join("venue_health.csv")).unwrap();
    assert!(health.contains("hyperliquid_xyz"));
    assert!(health.contains("extended_direct"));
    assert!(
        !health.lines().skip(1).all(|l| l.contains(",Unknown,")),
        "must not emit all-Unknown health when derived has venue events"
    );

    let sim: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(dir.join("simulation.json")).unwrap()).unwrap();
    assert_eq!(
        sim["complete_samples"].as_u64().unwrap(),
        proj.counts.complete_samples
    );
    assert_eq!(sim["incomplete_samples"], proj.counts.simulation_events);

    let summary = fs::read_to_string(dir.join("summary.md")).unwrap();
    assert!(summary.contains("Data Insufficient"));
    assert!(summary.contains("# 日报 2026-07-13"));
    // Real best net, not hard-coded 0 when opportunities exist.
    assert!(
        !summary.contains("最优净边际 **0 bp**") || proj.m1_inputs.best_net_margin_bps.is_zero()
    );

    let manifest: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(dir.join("run_manifest.json")).unwrap()).unwrap();
    assert_eq!(manifest["report_timezone"], "Asia/Shanghai");
    assert_eq!(manifest["session_timezone"], "America/New_York");
    assert_eq!(manifest["run_id"], "m0_smoke");
}

#[test]
fn empty_dir_projection_is_insufficient_not_crash() {
    let tmp = tempfile::tempdir().unwrap();
    let proj = project_run(tmp.path(), "2026-07-13").expect("empty project");
    assert!(!proj.has_data);
    assert_eq!(proj.counts.derived_events, 0);
    assert_eq!(proj.counts.raw_records, 0);
    assert!(proj.opportunities.is_empty());
    assert_eq!(proj.simulation.complete_samples, 0);
}
