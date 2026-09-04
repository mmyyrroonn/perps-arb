//! V8 Task 9: PnL projection regression + transport audit evidence reports.
//!
//! - Negative executable net + positive cost never yields positive PnL.
//! - simulation_ledger.csv sums equal Decimal ledger aggregation.
//! - latency/continuity reports expose required metrics; SQL counts match.
//! - Missing transport_audit.db → DataInsufficient under V8.

use opportunity_engine::{M1GateInputs, M1GateThresholds, ReportConclusion};
use reporting::transport::{
    fixture_observation, open_or_create_audit, sql_count_kind, sql_count_observations,
};
use reporting::{
    assert_negative_net_positive_cost_not_positive_pnl, completed_ledger_row,
    incomplete_ledger_row, load_nyse_calendar, load_reporting_config, load_transport_evidence,
    project_run, sum_sim_realized_pnl_usd, transport_audit_exists, write_daily_report,
    ContinuityReport, DailyReportInput, LatencyReport, LedgerCashComponents, OpportunityRow,
    RunManifest, SimulationSummary, VenueHealthRow, OUTPUT_FILES,
};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::fs;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use storage::{ClockSampleRow, ShadowMatchRow};

fn workspace_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn copy_dir_bytes(source: &Path, destination: &Path) {
    fs::create_dir_all(destination).unwrap();
    for entry in fs::read_dir(source).unwrap() {
        let entry = entry.unwrap();
        let source_path = entry.path();
        let destination_path = destination.join(entry.file_name());
        let file_type = entry.file_type().unwrap();
        if file_type.is_dir() {
            copy_dir_bytes(&source_path, &destination_path);
        } else if file_type.is_file() {
            if source_path.file_name() == Some(std::ffi::OsStr::new("SNAPSHOT_LOCK")) {
                continue;
            }
            fs::copy(&source_path, &destination_path).unwrap();
        } else {
            panic!("unsupported fixture entry {}", source_path.display());
        }
    }
}

fn isolated_m0_smoke() -> (tempfile::TempDir, PathBuf) {
    let temp = tempfile::tempdir().unwrap();
    let smoke = temp.path().join("m0_smoke");
    copy_dir_bytes(
        &workspace_root().join("fixtures/synthetic/m0_smoke"),
        &smoke,
    );
    (temp, smoke)
}

fn m1_insufficient() -> M1GateInputs {
    M1GateInputs {
        strict_state_count: 1,
        valid_time_numerator_ms: 1,
        valid_time_denominator_ms: 1000,
        rebuild_success_count: 0,
        rebuild_attempt_count: 0,
        rebuild_p99_ms: 0,
        closed_segments_ge_50ms: 0,
        closed_segments_ge_100ms: 0,
        closed_segments_ge_250ms: 0,
        closed_segments_ge_500ms: 0,
        best_net_margin_bps: dec!(-20),
        monitor_healthy: true,
        has_open_eligible_lifecycle: false,
    }
}

#[test]
fn negative_net_plus_positive_cost_never_positive_pnl() {
    let gross = dec!(10);
    let cost = dec!(30);
    let executable_net = gross - cost; // −20
    assert!(executable_net < Decimal::ZERO);
    assert!(cost > Decimal::ZERO);

    // Cost must never be written into PnL fields.
    let report_total_pnl_bps = Decimal::ZERO;
    assert!(assert_negative_net_positive_cost_not_positive_pnl(
        executable_net,
        cost,
        report_total_pnl_bps
    ));

    // Ledger: gross 0, positive cost components → negative or zero realized, never +cost.
    let components = LedgerCashComponents {
        gross_closed_path_pnl_usd: Decimal::ZERO,
        fees_usd: dec!(2),
        slippage_usd: dec!(1),
        latency_adverse_usd: Decimal::ZERO,
        funding_usd: Decimal::ZERO,
        failure_recovery_usd: dec!(0.5),
    };
    let row = completed_ledger_row("sample_neg", "opp_neg", components);
    let realized = Decimal::from_str(row.sim_realized_pnl_usd.as_ref().unwrap()).unwrap();
    assert!(realized < Decimal::ZERO);
    assert_ne!(realized, cost);
    assert!(assert_negative_net_positive_cost_not_positive_pnl(
        executable_net,
        cost,
        realized
    ));

    // Write report and assert simulation.json does not put cost into total_pnl_bps.
    let root = workspace_root();
    let cfg = load_reporting_config(root.join("config/reporting.toml")).unwrap();
    let cal = load_nyse_calendar(root.join("config/calendars/nyse_2026.json")).unwrap();
    let tmp = tempfile::tempdir().unwrap();

    let opp = OpportunityRow {
        opportunity_id: "opp_neg".into(),
        root_opportunity_id: "root_neg".into(),
        pair_id: "aa".into(),
        ticker: "NVDA".into(),
        direction: "SellABuyB".into(),
        target_bucket_usd: 1000,
        session_class: "regular".into(),
        report_date_shanghai: "2026-07-13".into(),
        duration_ms: 50,
        gross_entry_bps: gross.to_string(),
        full_cost_bps: cost.to_string(),
        executable_net_bps: executable_net.to_string(),
        net_margin_bps: executable_net.to_string(),
        notional_usd: "1000".into(),
        phase: "Opened".into(),
        meets_full_cost_threshold: false,
        source_age_a_ms: "5".into(),
        source_age_b_ms: "8".into(),
        leg_skew_ms: "3".into(),
        feed_trust: "strict_usable=true".into(),
        stale_gap_reason: String::new(),
    };

    let ledger = vec![row];
    let ledger_sum = sum_sim_realized_pnl_usd(&ledger);

    let input = DailyReportInput {
        report_date_shanghai: "2026-07-13".into(),
        opportunities: vec![opp],
        venue_health: vec![VenueHealthRow {
            venue: "hyperliquid_xyz".into(),
            status: "Connected".into(),
            stale_count: 0,
            gap_count: 0,
            reconnect_count: 0,
            rebuild_success: 0,
            rebuild_attempt: 0,
            max_source_age_ms: 0,
            valid_time_ratio: "1".into(),
        }],
        simulation: SimulationSummary {
            complete_samples: 1,
            incomplete_samples: 0,
            fill_rate: "1".into(),
            partial_fills: 0,
            single_leg_exposure_events: 0,
            total_pnl_bps: "0".into(),
            total_cost_observation_bps: cost.to_string(),
            total_sim_realized_pnl_usd: ledger_sum.to_string(),
            cost_model_version: "taker_taker_l2_v1".into(),
            calibration_status: "Incomplete".into(),
            evaluation_status: "Projected".into(),
            notes: "neg-net regression".into(),
        },
        run_manifest: RunManifest {
            run_id: "neg_net_test".into(),
            report_date_shanghai: "2026-07-13".into(),
            report_timezone: "Asia/Shanghai".into(),
            session_timezone: "America/New_York".into(),
            nyse_calendar_version: cal.file.calendar_version.clone(),
            nyse_calendar_content_hash: cal.computed_content_hash.clone(),
            nyse_calendar_source_url: cal.source_url().to_string(),
            config_version: "test".into(),
            code_version: "test".into(),
            started_at_utc: "2026-07-13T00:00:00Z".into(),
            ended_at_utc: "2026-07-13T01:00:00Z".into(),
            conclusion: String::new(),
            notes: "neg net".into(),
            transport_audit_present: true,
        },
        cross_boundary_chains: vec![],
        stats: vec![],
        health_incidents: Default::default(),
        m1_inputs: m1_insufficient(),
        m1_thresholds: M1GateThresholds::production(),
        reporting_config: cfg,
        simulation_ledger: ledger,
        latency_report: LatencyReport {
            transport_audit_present: true,
            ..Default::default()
        },
        continuity_report: ContinuityReport {
            transport_audit_present: true,
            ..Default::default()
        },
        v8_require_transport_audit: true,
        transport_audit_present: true,
    };

    let result = write_daily_report(tmp.path(), input).unwrap();
    let sim: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(result.report_dir.join("simulation.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(sim["total_pnl_bps"], "0");
    assert_ne!(
        sim["total_pnl_bps"].as_str().unwrap(),
        sim["total_cost_observation_bps"].as_str().unwrap()
    );
    let cost_str = cost.to_string();
    assert_eq!(sim["total_cost_observation_bps"], cost_str);
    let realized_report =
        Decimal::from_str(sim["total_sim_realized_pnl_usd"].as_str().unwrap()).unwrap();
    assert_eq!(realized_report, ledger_sum);
    assert!(realized_report <= Decimal::ZERO);

    let opps = fs::read_to_string(result.report_dir.join("opportunities.csv")).unwrap();
    assert!(opps.contains("full_cost_bps"));
    assert!(opps.contains("executable_net_bps"));
    assert!(opps.contains("feed_trust"));
    assert!(opps.contains(&executable_net.to_string()));
}

#[test]
fn simulation_ledger_csv_sum_equals_decimal_sum() {
    let rows = vec![
        completed_ledger_row(
            "s1",
            "o1",
            LedgerCashComponents {
                gross_closed_path_pnl_usd: dec!(100.25),
                fees_usd: dec!(12.5),
                slippage_usd: dec!(3.25),
                latency_adverse_usd: dec!(0),
                funding_usd: dec!(1.5),
                failure_recovery_usd: dec!(2.0),
            },
        ),
        completed_ledger_row(
            "s2",
            "o2",
            LedgerCashComponents {
                gross_closed_path_pnl_usd: dec!(-10),
                fees_usd: dec!(1),
                slippage_usd: dec!(0),
                latency_adverse_usd: dec!(0),
                funding_usd: dec!(0),
                failure_recovery_usd: dec!(0),
            },
        ),
        incomplete_ledger_row("s3", "o3", false, "NotFlat"),
    ];
    // 100.25 - 12.5 - 3.25 - 1.5 - 2.0 = 81; plus (-10 - 1) = -11 → total 70
    let expected = dec!(70);
    let sum = sum_sim_realized_pnl_usd(&rows);
    assert_eq!(sum, expected);

    let root = workspace_root();
    let cfg = load_reporting_config(root.join("config/reporting.toml")).unwrap();
    let cal = load_nyse_calendar(root.join("config/calendars/nyse_2026.json")).unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let input = DailyReportInput {
        report_date_shanghai: "2026-07-13".into(),
        opportunities: vec![],
        venue_health: vec![],
        simulation: SimulationSummary {
            complete_samples: 2,
            incomplete_samples: 1,
            fill_rate: "0.6667".into(),
            partial_fills: 0,
            single_leg_exposure_events: 0,
            total_pnl_bps: "0".into(),
            total_cost_observation_bps: "0".into(),
            total_sim_realized_pnl_usd: sum.to_string(),
            cost_model_version: "taker_taker_l2_v1".into(),
            calibration_status: "Incomplete".into(),
            evaluation_status: "Projected".into(),
            notes: "ledger sum test".into(),
        },
        run_manifest: RunManifest {
            run_id: "ledger_sum".into(),
            report_date_shanghai: "2026-07-13".into(),
            report_timezone: "Asia/Shanghai".into(),
            session_timezone: "America/New_York".into(),
            nyse_calendar_version: cal.file.calendar_version.clone(),
            nyse_calendar_content_hash: cal.computed_content_hash.clone(),
            nyse_calendar_source_url: cal.source_url().to_string(),
            config_version: "test".into(),
            code_version: "test".into(),
            started_at_utc: "".into(),
            ended_at_utc: "".into(),
            conclusion: String::new(),
            notes: "".into(),
            transport_audit_present: true,
        },
        cross_boundary_chains: vec![],
        stats: vec![],
        health_incidents: Default::default(),
        m1_inputs: m1_insufficient(),
        m1_thresholds: M1GateThresholds::production(),
        reporting_config: cfg,
        simulation_ledger: rows.clone(),
        latency_report: LatencyReport {
            transport_audit_present: true,
            ..Default::default()
        },
        continuity_report: ContinuityReport {
            transport_audit_present: true,
            ..Default::default()
        },
        v8_require_transport_audit: true,
        transport_audit_present: true,
    };
    let result = write_daily_report(tmp.path(), input).unwrap();
    let csv = fs::read_to_string(result.report_dir.join("simulation_ledger.csv")).unwrap();
    assert!(csv.starts_with("sample_id,"));
    assert_eq!(csv.lines().count(), 1 + rows.len());
    assert!(csv.contains("UnavailablePublicDataOnly"));
    // Re-sum CSV realized column and match.
    let mut from_csv = Decimal::ZERO;
    let mut lines = csv.lines();
    let header: Vec<&str> = lines.next().unwrap().split(',').collect();
    let realized_index = header
        .iter()
        .position(|name| *name == "sim_realized_pnl_usd")
        .unwrap();
    for line in lines {
        let cols: Vec<&str> = line.split(',').collect();
        if cols.len() > realized_index && !cols[realized_index].is_empty() {
            from_csv += Decimal::from_str(cols[realized_index]).unwrap();
        }
    }
    assert_eq!(from_csv, expected);
    assert_eq!(from_csv, sum);
}

#[test]
fn latency_and_continuity_from_transport_audit_match_sql() {
    let tmp = tempfile::tempdir().unwrap();
    let run_dir = tmp.path();
    let store = open_or_create_audit(run_dir).unwrap();

    // Ack + first snapshot + updates with inter-arrival and parse latency.
    let mut subscribe_ack = fixture_observation(
        "hyperliquid_xyz",
        "c1",
        "Primary",
        1,
        "SubscribeAck",
        Some(1_000),
        None,
        None,
        Some(1_000),
        None,
        None,
        None,
    );
    subscribe_ack.instrument = None;
    store.insert_observation(&subscribe_ack).unwrap();
    store
        .insert_observation(&fixture_observation(
            "hyperliquid_xyz",
            "c1",
            "Primary",
            1,
            "DataFrameReceived",
            Some(2_000_000),
            Some(2_000_500),
            Some(1_999_000),
            Some(2_000_100),
            Some("parsed_canonical_book"),
            None,
            None,
        ))
        .unwrap();
    store
        .insert_observation(&fixture_observation(
            "hyperliquid_xyz",
            "c1",
            "Primary",
            1,
            "DataFrameReceived",
            Some(3_000_000),
            Some(3_001_000),
            Some(2_999_000),
            Some(3_000_200),
            Some("parsed_canonical_book"),
            None,
            None,
        ))
        .unwrap();
    store
        .insert_observation(&fixture_observation(
            "hyperliquid_xyz",
            "c1",
            "Primary",
            1,
            "SequenceGap",
            Some(3_100_000),
            None,
            None,
            None,
            None,
            None,
            None,
        ))
        .unwrap();
    store
        .insert_observation(&fixture_observation(
            "hyperliquid_xyz",
            "c1",
            "Primary",
            1,
            "Duplicate",
            Some(3_200_000),
            None,
            None,
            None,
            None,
            None,
            None,
        ))
        .unwrap();
    store
        .insert_observation(&fixture_observation(
            "hyperliquid_xyz",
            "c1",
            "Primary",
            1,
            "ReconnectScheduled",
            Some(4_000_000),
            None,
            None,
            None,
            None,
            None,
            None,
        ))
        .unwrap();
    store
        .insert_observation(&fixture_observation(
            "hyperliquid_xyz",
            "c1",
            "Primary",
            1,
            "ApplicationPingSent",
            Some(5_000_000),
            None,
            None,
            None,
            None,
            None,
            None,
        ))
        .unwrap();
    store
        .insert_observation(&fixture_observation(
            "hyperliquid_xyz",
            "c1",
            "Primary",
            1,
            "ApplicationPongReceived",
            Some(5_002_000),
            None,
            None,
            None,
            None,
            None,
            None,
        ))
        .unwrap();
    store
        .insert_observation(&fixture_observation(
            "hyperliquid_xyz",
            "c1",
            "Primary",
            1,
            "QueueBlocked",
            Some(6_000_000),
            None,
            None,
            None,
            None,
            Some(5_900_000),
            Some(6_000_000),
        ))
        .unwrap();

    store
        .insert_shadow_match(&ShadowMatchRow {
            venue_code: "hyperliquid_xyz".into(),
            instrument: "NVDA".into(),
            primary_generation: 1,
            shadow_generation: 1,
            match_kind: "Matched".into(),
            primary_hash: Some([1u8; 32]),
            shadow_hash: Some([1u8; 32]),
            primary_cursor: Some("1".into()),
            shadow_cursor: Some("1".into()),
            window_start_mono_ns: Some(0),
            window_end_mono_ns: Some(1),
            semantic_ingest_seq: None,
            recorded_wall_utc_ns: 0,
            recorded_mono_ns: 0,
        })
        .unwrap();
    store
        .insert_clock_sample(&ClockSampleRow {
            sample_kind: "exchange_offset:hyperliquid_xyz:NVDA:Primary:1".into(),
            quality: "Valid".into(),
            offset_ns: Some(0),
            source_age_ns: Some(1_200),
            detail: None,
            semantic_ingest_seq: None,
            recorded_wall_utc_ns: 0,
            recorded_mono_ns: 0,
        })
        .unwrap();

    assert!(transport_audit_exists(run_dir));
    let (lat, cont) = load_transport_evidence(run_dir, 2).unwrap();
    assert!(lat.transport_audit_present);
    assert!(cont.transport_audit_present);

    // SQL equality
    let sql_obs = sql_count_observations(run_dir).unwrap();
    assert_eq!(lat.observation_count, sql_obs);
    assert_eq!(sql_obs, store.count_observations().unwrap());
    assert_eq!(cont.acks, sql_count_kind(run_dir, "SubscribeAck").unwrap());
    assert_eq!(
        cont.updates,
        sql_count_kind(run_dir, "DataFrameReceived").unwrap()
    );
    assert_eq!(cont.gaps, sql_count_kind(run_dir, "SequenceGap").unwrap());
    assert_eq!(
        cont.duplicates,
        sql_count_kind(run_dir, "Duplicate").unwrap()
    );
    assert_eq!(
        cont.reconnects,
        sql_count_kind(run_dir, "ReconnectScheduled").unwrap()
    );
    assert_eq!(cont.first_snapshots, 1);
    assert_eq!(cont.blocked_opportunities, 2);
    assert_eq!(cont.shadow_classifications.get("Matched"), Some(&1));
    assert_eq!(cont.overlap_windows, 1);

    // Latency percentiles present with sample counts.
    assert!(lat.inter_arrival.sample_count >= 1);
    assert!(lat.parse.sample_count >= 1);
    assert_eq!(lat.ping_rtt.sample_count, 1);
    assert_eq!(lat.ping_rtt.p50_ns, 2_000);
    assert_eq!(lat.queue_block.sample_count, 1);
    assert_eq!(lat.queue_block.max_ns, 100_000);
    assert!(lat.source_age_clock_valid.sample_count >= 1);
    // Metric slots exist even when empty.
    assert_eq!(lat.ingress.sample_count, 0);
    assert_eq!(lat.actor.sample_count, 0);
    assert_eq!(lat.derived.sample_count, 0);

    // Rendered reports contain required headings / metrics.
    let root = workspace_root();
    let cfg = load_reporting_config(root.join("config/reporting.toml")).unwrap();
    let cal = load_nyse_calendar(root.join("config/calendars/nyse_2026.json")).unwrap();
    let out = tempfile::tempdir().unwrap();
    let input = DailyReportInput {
        report_date_shanghai: "2026-07-13".into(),
        opportunities: vec![],
        venue_health: vec![],
        simulation: SimulationSummary {
            complete_samples: 0,
            incomplete_samples: 0,
            fill_rate: "0".into(),
            partial_fills: 0,
            single_leg_exposure_events: 0,
            total_pnl_bps: "0".into(),
            total_cost_observation_bps: "0".into(),
            total_sim_realized_pnl_usd: "0".into(),
            cost_model_version: "taker_taker_l2_v1".into(),
            calibration_status: "NotStarted".into(),
            evaluation_status: "NotStarted".into(),
            notes: "".into(),
        },
        run_manifest: RunManifest {
            run_id: "audit_test".into(),
            report_date_shanghai: "2026-07-13".into(),
            report_timezone: "Asia/Shanghai".into(),
            session_timezone: "America/New_York".into(),
            nyse_calendar_version: cal.file.calendar_version.clone(),
            nyse_calendar_content_hash: cal.computed_content_hash.clone(),
            nyse_calendar_source_url: cal.source_url().to_string(),
            config_version: "test".into(),
            code_version: "test".into(),
            started_at_utc: "".into(),
            ended_at_utc: "".into(),
            conclusion: String::new(),
            notes: "".into(),
            transport_audit_present: true,
        },
        cross_boundary_chains: vec![],
        stats: vec![],
        health_incidents: Default::default(),
        m1_inputs: m1_insufficient(),
        m1_thresholds: M1GateThresholds::production(),
        reporting_config: cfg,
        simulation_ledger: vec![],
        latency_report: lat,
        continuity_report: cont,
        v8_require_transport_audit: true,
        transport_audit_present: true,
    };
    let result = write_daily_report(out.path(), input).unwrap();
    let latency_md = fs::read_to_string(result.report_dir.join("latency_report.md")).unwrap();
    for metric in [
        "inter_arrival",
        "source_age_clock_valid",
        "parse",
        "ingress",
        "actor",
        "derived",
        "ping_rtt",
        "queue_block",
        "p50_ns",
        "p95_ns",
        "p99_ns",
        "max_ns",
        "sample_count",
    ] {
        assert!(latency_md.contains(metric), "missing {metric}");
    }
    let cont_md = fs::read_to_string(result.report_dir.join("continuity_report.md")).unwrap();
    for key in [
        "acks",
        "first_snapshots",
        "updates",
        "gaps",
        "duplicates",
        "reconnects",
        "rebuilds",
        "overlap_windows",
        "stale_intervals",
        "blocked_opportunities",
        "Shadow classifications",
    ] {
        assert!(cont_md.contains(key), "missing {key}");
    }
}

#[test]
fn instrumentless_multiplex_ack_counts_first_snapshot_per_feed_and_generation() {
    let tmp = tempfile::tempdir().unwrap();
    let run_dir = tmp.path();
    let store = open_or_create_audit(run_dir).unwrap();

    let observations = [
        ("SubscribeAck", 1, None, 1_000, None),
        (
            "DataFrameReceived",
            1,
            Some("NVDA"),
            2_000,
            Some("parsed_canonical_book"),
        ),
        (
            "DataFrameReceived",
            1,
            Some("TSLA"),
            3_000,
            Some("parsed_canonical_book"),
        ),
        (
            "DataFrameReceived",
            1,
            Some("NVDA"),
            4_000,
            Some("parsed_canonical_book"),
        ),
        ("SubscribeAck", 2, None, 5_000, None),
        (
            "DataFrameReceived",
            2,
            Some("NVDA"),
            6_000,
            Some("parsed_canonical_book"),
        ),
    ];
    for (kind, generation, instrument, receive_mono, detail) in observations {
        let mut row = fixture_observation(
            "lighter_xyz",
            "lighter-primary",
            "Primary",
            generation,
            kind,
            Some(receive_mono),
            None,
            None,
            None,
            detail,
            None,
            None,
        );
        row.instrument = instrument.map(str::to_string);
        store.insert_observation(&row).unwrap();
    }

    let (_, continuity) = load_transport_evidence(run_dir, 0).unwrap();
    assert_eq!(continuity.acks, 2);
    assert_eq!(continuity.updates, 4);
    assert_eq!(
        continuity.first_snapshots, 3,
        "NVDA and TSLA count once in generation 1; NVDA counts again in generation 2"
    );
}

#[test]
fn exact_clock_samples_are_authoritative_for_mixed_source_age_quality() {
    let tmp = tempfile::tempdir().unwrap();
    let run_dir = tmp.path();
    let store = open_or_create_audit(run_dir).unwrap();

    store
        .insert_observation(&fixture_observation(
            "lighter_xyz",
            "lighter-primary",
            "Primary",
            1,
            "DataFrameReceived",
            Some(1_000),
            Some(1_100),
            Some(100),
            Some(1_000),
            Some("parsed_canonical_book"),
            None,
            None,
        ))
        .unwrap();

    for (sample_kind, quality, source_age_ns) in [
        (
            "exchange_offset:hyperliquid_xyz:NVDA:Primary:1",
            "Valid",
            Some(100),
        ),
        (
            "exchange_offset:lighter_xyz:NVDA:Primary:1",
            "Invalid",
            Some(900),
        ),
        (
            "exchange_offset:grvt_xyz:NVDA:Primary:1",
            "UnknownUncertainty",
            None,
        ),
    ] {
        store
            .insert_clock_sample(&ClockSampleRow {
                sample_kind: sample_kind.into(),
                quality: quality.into(),
                offset_ns: None,
                source_age_ns,
                detail: None,
                semantic_ingest_seq: None,
                recorded_wall_utc_ns: 0,
                recorded_mono_ns: 0,
            })
            .unwrap();
    }

    let (latency, _) = load_transport_evidence(run_dir, 0).unwrap();
    assert_eq!(latency.source_age_clock_valid.sample_count, 1);
    assert_eq!(latency.source_age_clock_valid.p50_ns, 100);
    assert_eq!(latency.source_age_clock_valid.max_ns, 100);
}

#[test]
fn raw_and_parsed_data_frames_do_not_double_count_latency_samples() {
    let tmp = tempfile::tempdir().unwrap();
    let run_dir = tmp.path();
    let store = open_or_create_audit(run_dir).unwrap();

    for receive_mono in [1_000, 2_000] {
        store
            .insert_observation(&fixture_observation(
                "lighter_xyz",
                "lighter-primary",
                "Primary",
                1,
                "DataFrameReceived",
                Some(receive_mono),
                None,
                None,
                None,
                Some("ws_preparse"),
                None,
                None,
            ))
            .unwrap();
        store
            .insert_observation(&fixture_observation(
                "lighter_xyz",
                "lighter-primary",
                "Primary",
                1,
                "DataFrameReceived",
                Some(receive_mono),
                Some(receive_mono + 100),
                Some(receive_mono as i128 - 50),
                Some(receive_mono as i128),
                Some("parsed_canonical_book"),
                None,
                None,
            ))
            .unwrap();
    }

    for (generation, source_age_ns) in [(1, 50), (2, 70)] {
        store
            .insert_clock_sample(&ClockSampleRow {
                sample_kind: format!("exchange_offset:lighter_xyz:NVDA:Primary:{generation}"),
                quality: "Valid".into(),
                offset_ns: Some(source_age_ns),
                source_age_ns: Some(source_age_ns),
                detail: None,
                semantic_ingest_seq: None,
                recorded_wall_utc_ns: 0,
                recorded_mono_ns: 0,
            })
            .unwrap();
    }

    let (latency, continuity) = load_transport_evidence(run_dir, 0).unwrap();
    assert_eq!(latency.observation_count, 4);
    assert_eq!(latency.inter_arrival.sample_count, 1);
    assert_eq!(latency.inter_arrival.p50_ns, 1_000);
    assert_eq!(latency.inter_arrival.max_ns, 1_000);
    assert_eq!(latency.parse.sample_count, 2);
    assert_eq!(latency.parse.p50_ns, 100);
    assert_eq!(latency.source_age_clock_valid.sample_count, 2);
    assert_eq!(continuity.updates, 2);
}

#[test]
fn parsed_inter_arrival_is_isolated_by_instrument_and_generation() {
    let tmp = tempfile::tempdir().unwrap();
    let run_dir = tmp.path();
    let store = open_or_create_audit(run_dir).unwrap();

    for (instrument, generation, receive_mono) in [
        ("NVDA", 1, 100),
        ("TSLA", 1, 150),
        ("NVDA", 1, 200),
        ("NVDA", 2, 1_000),
    ] {
        let mut row = fixture_observation(
            "lighter_xyz",
            "lighter-primary",
            "Primary",
            generation,
            "DataFrameReceived",
            Some(receive_mono),
            Some(receive_mono + 10),
            None,
            None,
            Some("parsed_canonical_book"),
            None,
            None,
        );
        row.instrument = Some(instrument.to_string());
        store.insert_observation(&row).unwrap();
    }

    let (latency, _) = load_transport_evidence(run_dir, 0).unwrap();
    assert_eq!(latency.inter_arrival.sample_count, 1);
    assert_eq!(latency.inter_arrival.p50_ns, 100);
    assert_eq!(latency.inter_arrival.p99_ns, 100);
}

#[test]
fn missing_transport_audit_db_is_data_insufficient() {
    let root = workspace_root();
    let cfg = load_reporting_config(root.join("config/reporting.toml")).unwrap();
    let cal = load_nyse_calendar(root.join("config/calendars/nyse_2026.json")).unwrap();
    let tmp = tempfile::tempdir().unwrap();
    // Empty run dir — no transport_audit.db
    assert!(!transport_audit_exists(tmp.path()));
    let (lat, cont) = load_transport_evidence(tmp.path(), 0).unwrap();
    assert!(!lat.transport_audit_present);
    assert!(!cont.transport_audit_present);

    let out = tempfile::tempdir().unwrap();
    let input = DailyReportInput {
        report_date_shanghai: "2026-07-13".into(),
        opportunities: vec![],
        venue_health: vec![],
        simulation: SimulationSummary {
            complete_samples: 0,
            incomplete_samples: 0,
            fill_rate: "0".into(),
            partial_fills: 0,
            single_leg_exposure_events: 0,
            total_pnl_bps: "0".into(),
            total_cost_observation_bps: "0".into(),
            total_sim_realized_pnl_usd: "0".into(),
            cost_model_version: "taker_taker_l2_v1".into(),
            calibration_status: "NotStarted".into(),
            evaluation_status: "NotStarted".into(),
            notes: "".into(),
        },
        run_manifest: RunManifest {
            run_id: "no_audit".into(),
            report_date_shanghai: "2026-07-13".into(),
            report_timezone: "Asia/Shanghai".into(),
            session_timezone: "America/New_York".into(),
            nyse_calendar_version: cal.file.calendar_version.clone(),
            nyse_calendar_content_hash: cal.computed_content_hash.clone(),
            nyse_calendar_source_url: cal.source_url().to_string(),
            config_version: "test".into(),
            code_version: "test".into(),
            started_at_utc: "".into(),
            ended_at_utc: "".into(),
            conclusion: String::new(),
            notes: "".into(),
            transport_audit_present: false,
        },
        cross_boundary_chains: vec![],
        stats: vec![],
        health_incidents: Default::default(),
        m1_inputs: m1_insufficient(),
        m1_thresholds: M1GateThresholds::production(),
        reporting_config: cfg,
        simulation_ledger: vec![],
        latency_report: lat,
        continuity_report: cont,
        v8_require_transport_audit: true,
        transport_audit_present: false,
    };
    let result = write_daily_report(out.path(), input).unwrap();
    assert_eq!(result.conclusion, ReportConclusion::DataInsufficient);
    for name in OUTPUT_FILES {
        assert!(
            result.report_dir.join(name).is_file(),
            "missing output {name}"
        );
    }
    let latency_md = fs::read_to_string(result.report_dir.join("latency_report.md")).unwrap();
    assert!(latency_md.contains("transport_audit_present: false"));
}

#[test]
fn m0_smoke_projection_includes_ledger_and_missing_audit_flag() {
    let (_fixture_temp, smoke) = isolated_m0_smoke();
    let proj = project_run(&smoke, "2026-07-13").unwrap();
    assert!(!proj.transport_audit_present);
    assert_eq!(
        proj.simulation_ledger.len() as u64,
        proj.counts.simulation_events
    );
    // Ledger sum equals report field exactly.
    let sum = sum_sim_realized_pnl_usd(&proj.simulation_ledger);
    assert_eq!(
        sum,
        Decimal::from_str(&proj.simulation.total_sim_realized_pnl_usd).unwrap()
    );
    // The checked-in smoke DB is schema v2. It remains decodable, but its missing
    // risk-notional denominator must fail closed instead of fabricating cash from
    // the target bucket.
    assert!(proj.simulation_ledger.iter().all(|row| {
        row.status == "Incomplete"
            && row.incomplete_reason.as_deref() == Some("LegacyMissingRiskNotionalUsd")
            && row.sim_realized_pnl_usd.is_none()
    }));
    assert_eq!(proj.simulation.total_pnl_bps, "0");
    assert_eq!(proj.simulation.total_cost_observation_bps, "0");
    assert_eq!(proj.simulation.total_sim_realized_pnl_usd, "0");
    // Opportunity fields present.
    assert!(!proj.opportunities.is_empty());
    for o in &proj.opportunities {
        assert!(!o.full_cost_bps.is_empty() || o.full_cost_bps == "0");
        assert!(!o.executable_net_bps.is_empty());
        assert!(!o.feed_trust.is_empty());
    }
}
