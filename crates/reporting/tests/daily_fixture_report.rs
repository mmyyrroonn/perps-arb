//! Fixture-driven daily report: Asia/Shanghai dir layout + Chinese summary + conclusion gates.

use chrono::{TimeZone, Utc};
use chrono_tz::America::New_York;
use opportunity_engine::{M1GateInputs, M1GateThresholds, ReportConclusion};
use reporting::{
    classify_session, load_nyse_calendar, load_reporting_config, write_daily_report,
    CrossBoundaryChain, DailyReportInput, OpportunityRow, RunManifest, SessionKind,
    SimulationSummary, VenueHealthRow, OUTPUT_FILES,
};
use rust_decimal_macros::dec;
use std::fs;
use std::path::{Path, PathBuf};

fn workspace_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn fixture_input(
    report_date: &str,
    cal_hash: &str,
    cal_version: &str,
    source: &str,
) -> DailyReportInput {
    let cfg = load_reporting_config(workspace_root().join("config/reporting.toml"))
        .expect("reporting.toml");

    // Fixture-scale M1 inputs → Data Insufficient (never Candidate).
    let m1_inputs = M1GateInputs {
        strict_state_count: 42,
        valid_time_numerator_ms: 900,
        valid_time_denominator_ms: 1000,
        rebuild_success_count: 1,
        rebuild_attempt_count: 2,
        rebuild_p99_ms: 800,
        closed_segments_ge_50ms: 1,
        closed_segments_ge_100ms: 0,
        closed_segments_ge_250ms: 0,
        closed_segments_ge_500ms: 0,
        best_net_margin_bps: dec!(2),
        monitor_healthy: true,
        has_open_eligible_lifecycle: false,
    };

    DailyReportInput {
        report_date_shanghai: report_date.into(),
        opportunities: vec![OpportunityRow {
            opportunity_id: "opp_fixture_1".into(),
            root_opportunity_id: "root_fixture_1".into(),
            pair_id: "extended_direct|hyperliquid_xyz".into(),
            ticker: "NVDA".into(),
            direction: "SellABuyB".into(),
            target_bucket_usd: 1000,
            session_class: "regular".into(),
            report_date_shanghai: report_date.into(),
            duration_ms: 120,
            gross_entry_bps: "8.5".into(),
            full_cost_bps: "6.5".into(),
            executable_net_bps: "2.0".into(),
            net_margin_bps: "2.0".into(),
            notional_usd: "1000".into(),
            phase: opportunity_engine::LifecyclePhase::ClosedBelowThreshold
                .as_str()
                .into(),
            meets_full_cost_threshold: false,
            source_age_a_ms: "10".into(),
            source_age_b_ms: "12".into(),
            leg_skew_ms: "2".into(),
            feed_trust: "strict_usable=true".into(),
            stale_gap_reason: String::new(),
        }],
        venue_health: vec![
            VenueHealthRow {
                venue: "hyperliquid_xyz".into(),
                status: "Healthy".into(),
                stale_count: 2,
                gap_count: 1,
                reconnect_count: 1,
                rebuild_success: 1,
                rebuild_attempt: 1,
                max_source_age_ms: 180,
                valid_time_ratio: "0.99".into(),
            },
            VenueHealthRow {
                venue: "lighter_standard".into(),
                status: "Healthy".into(),
                stale_count: 3,
                gap_count: 0,
                reconnect_count: 2,
                rebuild_success: 2,
                rebuild_attempt: 2,
                max_source_age_ms: 220,
                valid_time_ratio: "0.98".into(),
            },
        ],
        simulation: SimulationSummary {
            complete_samples: 10,
            incomplete_samples: 2,
            fill_rate: "0.80".into(),
            partial_fills: 1,
            single_leg_exposure_events: 0,
            total_pnl_bps: "-1.5".into(),
            total_cost_observation_bps: "12.0".into(),
            total_sim_realized_pnl_usd: "0".into(),
            cost_model_version: "taker_taker_l2_v1".into(),
            calibration_status: "Incomplete".into(),
            evaluation_status: "NotStarted".into(),
            notes: "fixture-scale".into(),
        },
        run_manifest: RunManifest {
            run_id: "run_fixture_2026-07-13".into(),
            report_date_shanghai: report_date.into(),
            report_timezone: "Asia/Shanghai".into(),
            session_timezone: "America/New_York".into(),
            nyse_calendar_version: cal_version.into(),
            nyse_calendar_content_hash: cal_hash.into(),
            nyse_calendar_source_url: source.into(),
            config_version: cfg.config_version.clone(),
            code_version: "m0-test".into(),
            started_at_utc: "2026-07-13T00:00:00Z".into(),
            ended_at_utc: "2026-07-13T16:00:00Z".into(),
            conclusion: String::new(),
            notes: "daily_fixture_report".into(),
            transport_audit_present: true,
        },
        cross_boundary_chains: vec![CrossBoundaryChain {
            root_opportunity_id: "root_fixture_1".into(),
            segment_count: 2,
            total_duration_ms: 500,
            first_report_date_shanghai: "2026-07-13".into(),
            last_report_date_shanghai: "2026-07-14".into(),
            first_session_class: "regular".into(),
            last_session_class: "post_market".into(),
            pair_id: "extended_direct|hyperliquid_xyz".into(),
            ticker: "NVDA".into(),
        }],
        stats: vec![],
        health_incidents: Default::default(),
        m1_inputs,
        m1_thresholds: M1GateThresholds::production(),
        reporting_config: cfg,
        simulation_ledger: vec![],
        latency_report: Default::default(),
        continuity_report: Default::default(),
        // Fixture path: do not force V8 audit requirement (legacy fixture).
        v8_require_transport_audit: false,
        transport_audit_present: true,
    }
}

#[test]
fn daily_fixture_writes_shanghai_layout_and_chinese_summary() {
    let root = workspace_root();
    let cal =
        load_nyse_calendar(root.join("config/calendars/nyse_2026.json")).expect("nyse calendar");
    assert_eq!(cal.year(), 2026);
    assert!(!cal.computed_content_hash.is_empty());
    assert!(cal.is_holiday(chrono::NaiveDate::from_ymd_opt(2026, 7, 3).expect("date")));
    assert!(cal.is_early_close(chrono::NaiveDate::from_ymd_opt(2026, 11, 27).expect("date")));

    let tmp = tempfile::tempdir().expect("tmp");
    let input = fixture_input(
        "2026-07-13",
        &cal.computed_content_hash,
        &cal.file.calendar_version,
        cal.source_url(),
    );
    let result = write_daily_report(tmp.path(), input).expect("write report");

    assert_eq!(result.conclusion, ReportConclusion::DataInsufficient);
    assert_ne!(result.conclusion, ReportConclusion::CandidateForPaper);

    let dir = tmp.path().join("2026-07-13");
    assert_eq!(result.report_dir, dir);
    assert!(dir.is_dir());

    for name in OUTPUT_FILES {
        let p = dir.join(name);
        assert!(p.is_file(), "missing {name}");
        let meta = fs::metadata(&p).expect("meta");
        assert!(meta.len() > 0, "empty {name}");
    }

    let summary = fs::read_to_string(dir.join("summary.md")).expect("summary");
    // Chinese section headers
    assert!(summary.contains("# 日报 2026-07-13"));
    assert!(summary.contains("是否存在扣全成本后达阈值机会"));
    assert!(summary.contains("数据是否足够"));
    assert!(summary.contains("pair / ticker / bucket / session"));
    assert!(summary.contains("stale / gap / 重连"));
    assert!(summary.contains("模拟结果"));
    assert!(summary.contains("结论枚举"));
    assert!(summary.contains("Data Insufficient"));
    assert!(!summary.contains("Candidate For Paper") || summary.contains("仅当 M1"));

    let opps = fs::read_to_string(dir.join("opportunities.csv")).expect("opps");
    assert!(opps.contains("opportunity_id,"));
    assert!(opps.contains("NVDA"));

    let health = fs::read_to_string(dir.join("venue_health.csv")).expect("health");
    assert!(health.contains("hyperliquid_xyz"));

    let sim: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(dir.join("simulation.json")).unwrap()).unwrap();
    assert_eq!(sim["complete_samples"], 10);

    let manifest: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(dir.join("run_manifest.json")).unwrap()).unwrap();
    assert_eq!(manifest["report_date_shanghai"], "2026-07-13");
    assert_eq!(manifest["report_timezone"], "Asia/Shanghai");
    assert_eq!(manifest["session_timezone"], "America/New_York");
    assert_eq!(manifest["conclusion"], "Data Insufficient");
    assert_eq!(
        manifest["nyse_calendar_content_hash"],
        cal.computed_content_hash
    );

    let chains: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(dir.join("cross_boundary_chains.json")).unwrap())
            .unwrap();
    assert_eq!(chains["chains"][0]["ticker"], "NVDA");
}

#[test]
fn fixture_never_emits_candidate_for_paper() {
    let root = workspace_root();
    let cal = load_nyse_calendar(root.join("config/calendars/nyse_2026.json")).unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let mut input = fixture_input(
        "2026-07-13",
        &cal.computed_content_hash,
        &cal.file.calendar_version,
        cal.source_url(),
    );
    // Even with optimistic flags, fixture counts stay below 100k.
    input.m1_inputs.has_open_eligible_lifecycle = true;
    input.m1_inputs.best_net_margin_bps = dec!(20);
    let result = write_daily_report(tmp.path(), input).unwrap();
    assert_ne!(result.conclusion, ReportConclusion::CandidateForPaper);
    assert_eq!(result.conclusion, ReportConclusion::DataInsufficient);
}

#[test]
fn monitor_unhealthy_conclusion() {
    let root = workspace_root();
    let cal = load_nyse_calendar(root.join("config/calendars/nyse_2026.json")).unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let mut input = fixture_input(
        "2026-07-14",
        &cal.computed_content_hash,
        &cal.file.calendar_version,
        cal.source_url(),
    );
    input.m1_inputs.monitor_healthy = false;
    let result = write_daily_report(tmp.path(), input).unwrap();
    assert_eq!(result.conclusion, ReportConclusion::MonitorUnhealthy);
    let summary = fs::read_to_string(result.report_dir.join("summary.md")).unwrap();
    assert!(summary.contains("Monitor Unhealthy"));
}

#[test]
fn nyse_session_classes_from_shipped_calendar() {
    let cal = load_nyse_calendar(workspace_root().join("config/calendars/nyse_2026.json")).unwrap();

    let et = |y, m, d, hh, mm| {
        New_York
            .with_ymd_and_hms(y, m, d, hh, mm, 0)
            .single()
            .unwrap()
            .with_timezone(&Utc)
    };

    assert_eq!(
        classify_session(et(2026, 7, 13, 12, 0), &cal),
        SessionKind::Regular
    );
    assert_eq!(
        classify_session(et(2026, 7, 13, 5, 0), &cal),
        SessionKind::PreMarket
    );
    assert_eq!(
        classify_session(et(2026, 7, 13, 18, 0), &cal),
        SessionKind::PostMarket
    );
    assert_eq!(
        classify_session(et(2026, 7, 3, 11, 0), &cal),
        SessionKind::OvernightClosed
    );
    assert_eq!(
        classify_session(et(2026, 11, 27, 13, 30), &cal),
        SessionKind::PostMarket
    );
    assert_eq!(
        classify_session(et(2026, 7, 11, 12, 0), &cal),
        SessionKind::Weekend
    );
}

#[test]
fn reporting_toml_loads() {
    let cfg = load_reporting_config(workspace_root().join("config/reporting.toml")).unwrap();
    assert_eq!(cfg.report_timezone, "Asia/Shanghai");
    assert_eq!(cfg.session_timezone, "America/New_York");
    assert!(cfg.require_m1_gates_for_candidate);
}

/// Ensure markdown references the six required answer sections.
#[test]
fn summary_answers_six_required_questions() {
    let root = workspace_root();
    let cal = load_nyse_calendar(root.join("config/calendars/nyse_2026.json")).unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let result = write_daily_report(
        tmp.path(),
        fixture_input(
            "2026-07-13",
            &cal.computed_content_hash,
            &cal.file.calendar_version,
            cal.source_url(),
        ),
    )
    .unwrap();
    let summary = fs::read_to_string(result.report_dir.join("summary.md")).unwrap();
    for needle in ["## 1.", "## 2.", "## 3.", "## 4.", "## 5.", "## 6."] {
        assert!(summary.contains(needle), "missing section {needle}");
    }
    // Output file set is complete (6 legacy + simulation_ledger + latency + continuity)
    assert_eq!(OUTPUT_FILES.len(), 9);
    assert!(Path::new("summary.md").file_name().is_some());
}
