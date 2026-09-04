use std::path::Path;
use std::process::{Command, Output};

use app_replay::{
    append_generic_record, build_acceptance_report, AcceptanceReportOptions, ReplayOptions,
};
use core_domain::{BookSideLevel, IngestSeq, VenueId};
use market_data::{
    encode_semantic_decision, evidence_hash, ClockQuality, EventSourceMeta, SemanticTrustDecision,
    SemanticTrustDecisionKind, RAW_ENVELOPE_SCHEMA, SEMANTIC_TRUST_SCHEMA, SEMANTIC_TRUST_STREAM,
};
use rust_decimal_macros::dec;
use storage::{
    deterministic_rollup_hash, DeterministicRollupHashInput, ObservationRow, RawEventLog,
    RollupRow, TransportAuditStore,
};
use venue_api::{BookTransportMeta, BookWireMsg, SequenceCursor, SnapshotMsg, VenueInstrumentId};

use venue_api::ConnectionRole;

const ASSIGNED_WALL_NS: i128 = 1_784_552_400_000_000_000;
const ASSIGNED_MONO_NS: u128 = 10_000_000_000;

fn decision(
    kind: SemanticTrustDecisionKind,
    venue: &str,
    instrument: &str,
    role: ConnectionRole,
    generation: u64,
    peer_generation: Option<u64>,
    clock_quality: Option<ClockQuality>,
) -> SemanticTrustDecision {
    SemanticTrustDecision {
        kind,
        venue: venue.into(),
        instrument: instrument.into(),
        role,
        generation,
        peer_generation,
        clock_quality,
        evidence_hash: evidence_hash(
            format!("{kind:?}:{venue}:{instrument}:{role:?}:{generation}").as_bytes(),
        ),
    }
}

fn append_decision(log: &mut RawEventLog, item: &SemanticTrustDecision) {
    append_generic_record(
        log,
        SEMANTIC_TRUST_SCHEMA,
        ASSIGNED_WALL_NS,
        ASSIGNED_MONO_NS,
        &EventSourceMeta {
            venue: item.venue.clone(),
            instrument: item.instrument.clone(),
            stream: SEMANTIC_TRUST_STREAM.into(),
            adapter_schema_version: SEMANTIC_TRUST_SCHEMA,
            generation: Some(item.generation),
            raw_blake3: Some(item.evidence_hash),
            ..Default::default()
        },
        &encode_semantic_decision(item),
    )
    .unwrap();
}

fn snapshot(venue: &str, symbol: &str) -> BookWireMsg {
    let (bid, ask) = match venue {
        "hyperliquid_xyz" => (dec!(210), dec!(210.2)),
        "lighter_standard" => (dec!(208), dec!(208.2)),
        "grvt" => (dec!(209), dec!(209.2)),
        other => panic!("unexpected core venue {other}"),
    };
    BookWireMsg::Snapshot(SnapshotMsg {
        instrument: VenueInstrumentId::new(VenueId::from_str(venue), symbol),
        ingest_seq: IngestSeq(0),
        cursor: SequenceCursor::Single { current: 7 },
        bids: vec![BookSideLevel {
            unit_price_usd: bid,
            canonical_qty: dec!(50),
        }],
        asks: vec![BookSideLevel {
            unit_price_usd: ask,
            canonical_qty: dec!(50),
        }],
        source_event_time_ns: Some(1_700_000_000_000_000_000),
        client_receive_time_ns: 1_700_000_000_000_000_100,
        schema_version: 3,
        transport: BookTransportMeta {
            generation: Some(7),
            ..Default::default()
        },
    })
}

fn append_snapshot(log: &mut RawEventLog, venue: &str, instrument: &str) {
    let wire = serde_json::to_vec(&snapshot(venue, instrument)).unwrap();
    append_generic_record(
        log,
        RAW_ENVELOPE_SCHEMA,
        ASSIGNED_WALL_NS,
        ASSIGNED_MONO_NS,
        &EventSourceMeta {
            venue: venue.into(),
            instrument: instrument.into(),
            stream: "book_snapshot".into(),
            adapter_schema_version: 3,
            generation: Some(7),
            ..Default::default()
        },
        &wire,
    )
    .unwrap();
}

fn priced_fx_payload() -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({"kind":"fx_status","priced":true,"audit":{"provider":"kraken-spot-ws-v2-ticker-bbo","endpoint":"wss://ws.kraken.com/v2","transport":"connected","system":"online","generation":1,"subscribed":["USDT/USD","USDC/USD"],"required":["USDT/USD","USDC/USD"],"ready":true,"priced":true,"reason":null,"last_error":null,"usdt_usd":{"source_time_utc_ns":1,"receive_time_utc_ns":2,"bid":"1","ask":"1.001"},"usdc_usd":{"source_time_utc_ns":1,"receive_time_utc_ns":2,"bid":"0.999","ask":"1"}}})).unwrap()
}
fn write_production_manifest(dir: &Path) {
    let body = include_str!("../../../config/calendars/nyse_2026.json");
    let calendar = reporting::parse_nyse_calendar_json(body).unwrap();
    let simulation_body = include_str!("../../../config/simulation.toml");
    let simulation_policy =
        simulation::StructuralSimulationPolicy::parse_toml(simulation_body).unwrap();
    std::fs::write(
        dir.join(app_monitor::run_manifest::NYSE_CALENDAR_SNAPSHOT_FILENAME),
        body,
    )
    .unwrap();
    std::fs::write(
        dir.join(app_monitor::run_manifest::SIMULATION_POLICY_SNAPSHOT_FILENAME),
        simulation_body,
    )
    .unwrap();

    app_monitor::run_manifest::write_run_manifest(
        dir,
        &app_monitor::run_manifest::MonitorRunManifest {
            run_id: "acceptance-test-run".into(),
            started_at_utc: "2026-07-20T00:00:00Z".into(),
            config_dir: "config".into(),
            data_dir: dir.display().to_string(),
            structural_config_hash: "11".repeat(32),
            instrument_metadata_version: "metadata-test".into(),
            fee_version: "fee-test".into(),
            execution_port: "NullExecution".into(),
            mode: "live-public".into(),
            nyse_calendar_snapshot_filename:
                app_monitor::run_manifest::NYSE_CALENDAR_SNAPSHOT_FILENAME.into(),
            nyse_calendar_version: calendar.file.calendar_version.clone(),
            nyse_calendar_content_hash: calendar.computed_content_hash.clone(),
            simulation_policy_snapshot_filename:
                app_monitor::run_manifest::SIMULATION_POLICY_SNAPSHOT_FILENAME.into(),
            simulation_policy_hash: hex::encode(simulation_policy.policy_hash()),
            planned_stop: true,
            notes: String::new(),
        },
    )
    .unwrap();
}
fn seed_raw(dir: &Path) {
    std::fs::write(
        dir.join("structural_config_hash.hex"),
        format!("{}\n", "11".repeat(32)),
    )
    .unwrap();
    write_production_manifest(dir);

    let mut log = RawEventLog::open(dir).unwrap();
    for item in [
        decision(
            SemanticTrustDecisionKind::AuditBackpressureCleared,
            "monitor",
            "",
            ConnectionRole::Primary,
            0,
            None,
            None,
        ),
        decision(
            SemanticTrustDecisionKind::ClockQualityChanged,
            "monitor",
            "",
            ConnectionRole::Primary,
            0,
            None,
            Some(ClockQuality::Valid),
        ),
        decision(
            SemanticTrustDecisionKind::DiscoverySucceeded,
            "grvt",
            "",
            ConnectionRole::Primary,
            0,
            None,
            None,
        ),
    ] {
        append_decision(&mut log, &item);
    }
    for role in [ConnectionRole::Primary, ConnectionRole::Shadow] {
        for kind in [
            SemanticTrustDecisionKind::ConnectionRestored,
            SemanticTrustDecisionKind::SubscriptionAccepted,
            SemanticTrustDecisionKind::FirstSnapshotAccepted,
            SemanticTrustDecisionKind::FeedBecameFresh,
        ] {
            append_decision(
                &mut log,
                &decision(kind, "grvt", "NVDA", role, 7, None, None),
            );
        }
    }
    append_decision(
        &mut log,
        &decision(
            SemanticTrustDecisionKind::ShadowMatched,
            "grvt",
            "NVDA",
            ConnectionRole::Shadow,
            7,
            Some(7),
            None,
        ),
    );
}

fn seed_eligible_raw(dir: &Path) {
    std::fs::write(
        dir.join("structural_config_hash.hex"),
        format!("{}\n", "11".repeat(32)),
    )
    .unwrap();
    write_production_manifest(dir);

    let mut log = RawEventLog::open(dir).unwrap();
    for item in [
        decision(
            SemanticTrustDecisionKind::AuditBackpressureCleared,
            "monitor",
            "",
            ConnectionRole::Primary,
            0,
            None,
            None,
        ),
        decision(
            SemanticTrustDecisionKind::ClockQualityChanged,
            "monitor",
            "",
            ConnectionRole::Primary,
            0,
            None,
            Some(ClockQuality::Valid),
        ),
    ] {
        append_decision(&mut log, &item);
    }
    for venue in app_monitor::CORE_VENUE_CODES {
        append_decision(
            &mut log,
            &decision(
                SemanticTrustDecisionKind::DiscoverySucceeded,
                venue,
                "",
                ConnectionRole::Primary,
                0,
                None,
                None,
            ),
        );
        for instrument in app_monitor::M0_TICKERS {
            for role in [ConnectionRole::Primary, ConnectionRole::Shadow] {
                for kind in [
                    SemanticTrustDecisionKind::ConnectionRestored,
                    SemanticTrustDecisionKind::SubscriptionAccepted,
                    SemanticTrustDecisionKind::FirstSnapshotAccepted,
                    SemanticTrustDecisionKind::FeedBecameFresh,
                ] {
                    append_decision(
                        &mut log,
                        &decision(kind, venue, instrument, role, 7, None, None),
                    );
                }
            }
            append_decision(
                &mut log,
                &decision(
                    SemanticTrustDecisionKind::ShadowMatched,
                    venue,
                    instrument,
                    ConnectionRole::Shadow,
                    7,
                    Some(7),
                    None,
                ),
            );
        }
    }

    append_generic_record(
        &mut log,
        RAW_ENVELOPE_SCHEMA,
        ASSIGNED_WALL_NS,
        ASSIGNED_MONO_NS,
        &EventSourceMeta {
            venue: "coinbase".into(),
            instrument: "USD".into(),
            stream: "fx".into(),
            ..Default::default()
        },
        &priced_fx_payload(),
    )
    .unwrap();

    for venue in app_monitor::CORE_VENUE_CODES {
        for instrument in app_monitor::M0_TICKERS {
            append_snapshot(&mut log, venue, instrument);
        }
    }
}

fn seed_audit(path: &Path) {
    let store = TransportAuditStore::open(path).unwrap();
    let mut row = RollupRow {
        venue_code: "grvt".into(),
        instrument: Some("NVDA".into()),
        role: Some("Primary".into()),
        window_start_mono_ns: 100,
        window_end_mono_ns: 200,
        observation_count: 4,
        data_frame_count: 3,
        gap_count: 0,
        queue_blocked_count: 0,
        p50_socket_to_parse_ns: Some(10),
        p99_socket_to_parse_ns: Some(20),
        p50_inter_arrival_ns: Some(30),
        p99_inter_arrival_ns: Some(40),
        rollup_hash: [0; 32],
        recorded_wall_utc_ns: 1,
        recorded_mono_ns: 200,
    };
    row.rollup_hash = deterministic_rollup_hash(&DeterministicRollupHashInput {
        venue_code: &row.venue_code,
        instrument: row.instrument.as_deref(),
        role: row.role.as_deref(),
        window_start_mono_ns: row.window_start_mono_ns,
        window_end_mono_ns: row.window_end_mono_ns,
        observation_count: row.observation_count,
        data_frame_count: row.data_frame_count,
        gap_count: row.gap_count,
        queue_blocked_count: row.queue_blocked_count,
        p50_socket_to_parse_ns: row.p50_socket_to_parse_ns,
        p99_socket_to_parse_ns: row.p99_socket_to_parse_ns,
        p50_inter_arrival_ns: row.p50_inter_arrival_ns,
        p99_inter_arrival_ns: row.p99_inter_arrival_ns,
    });
    store.insert_rollup(&row).unwrap();
}

fn append_queue_blocked(path: &Path) {
    TransportAuditStore::open(path)
        .unwrap()
        .insert_observation(&ObservationRow {
            venue_code: "grvt".into(),
            instrument: Some("NVDA".into()),
            connection_id: "grvt:NVDA:Primary:7".into(),
            role: "Primary".into(),
            generation: 7,
            kind: "QueueBlocked".into(),
            source_event_time_ns: None,
            cursor_text: None,
            receive_wall_utc_ns: None,
            receive_monotonic_ns: None,
            parse_done_monotonic_ns: None,
            raw_len: None,
            raw_blake3: None,
            detail_code: Some("acceptance-test".into()),
            semantic_ingest_seq: None,
            enqueue_mono_ns: None,
            dequeue_mono_ns: None,
            recorded_wall_utc_ns: 1,
            recorded_mono_ns: 1,
        })
        .unwrap();
}

fn run_acceptance_cli(data: &Path, audit: &Path, output: &Path) -> Output {
    Command::new(env!("CARGO_BIN_EXE_perps-replay"))
        .arg("--data")
        .arg(data)
        .arg("--no-derived")
        .arg("--acceptance-json")
        .arg(output)
        .arg("--audit-db")
        .arg(audit)
        .output()
        .unwrap()
}

fn run_acceptance_cli_with_expected(
    data: &Path,
    audit: &Path,
    output: &Path,
    expected: &str,
) -> Output {
    Command::new(env!("CARGO_BIN_EXE_perps-replay"))
        .arg("--data")
        .arg(data)
        .arg("--no-derived")
        .arg("--acceptance-json")
        .arg(output)
        .arg("--audit-db")
        .arg(audit)
        .arg("--expect-hash")
        .arg(expected)
        .output()
        .unwrap()
}

fn read_acceptance_json(path: &Path) -> serde_json::Value {
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

fn seed_incomplete_terminal(data: &Path, audit: &Path) {
    seed_raw(data);
    seed_audit(audit);
}

fn seed_torn_tail(data: &Path, audit: &Path) {
    seed_eligible_raw(data);
    seed_audit(audit);
    use std::io::Write;
    std::fs::OpenOptions::new()
        .append(true)
        .open(storage::paths::active_segment_path(data))
        .unwrap()
        .write_all(b"torn-tail")
        .unwrap();
}

fn seed_invalid_audit_hash(data: &Path, audit: &Path) {
    seed_eligible_raw(data);
    seed_audit(audit);
    rusqlite::Connection::open(audit)
        .unwrap()
        .execute("UPDATE audit_rollups SET rollup_hash = X'01'", [])
        .unwrap();
}

fn seed_queue_blocked(data: &Path, audit: &Path) {
    seed_eligible_raw(data);
    seed_audit(audit);
    append_queue_blocked(audit);
}

#[test]
fn acceptance_cli_exits_zero_for_eligible_report_and_replaces_existing_output() {
    let tmp = tempfile::tempdir().unwrap();
    seed_eligible_raw(tmp.path());
    let audit = tmp.path().join("transport_audit.db");
    seed_audit(&audit);
    let output = tmp.path().join("acceptance.json");
    std::fs::write(&output, b"stale evidence").unwrap();

    let result = run_acceptance_cli(tmp.path(), &audit, &output);

    assert!(
        result.status.success(),
        "eligible CLI failed: {}",
        String::from_utf8_lossy(&result.stderr)
    );
    let report = read_acceptance_json(&output);
    assert_eq!(report["schema_version"], "perps_replay_acceptance_v1");
    let top_level_fields = report
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(
        top_level_fields,
        std::collections::BTreeSet::from([
            "audit",
            "raw",
            "replay",
            "schema_version",
            "terminal_trust",
        ])
    );
    assert_eq!(report["terminal_trust"]["required_ready"], 36);
    assert_eq!(report["terminal_trust"]["required_total"], 36);
}

#[test]
fn acceptance_cli_replaces_stale_json_before_expect_hash_mismatch_exit() {
    let tmp = tempfile::tempdir().unwrap();
    seed_eligible_raw(tmp.path());
    let audit = tmp.path().join("transport_audit.db");
    seed_audit(&audit);
    let output = tmp.path().join("acceptance.json");
    std::fs::write(&output, b"stale evidence").unwrap();

    let result = run_acceptance_cli_with_expected(tmp.path(), &audit, &output, &"00".repeat(32));

    assert!(
        !result.status.success(),
        "wrong hash unexpectedly exited zero"
    );
    let report = read_acceptance_json(&output);
    assert_eq!(report["schema_version"], "perps_replay_acceptance_v1");
    assert_eq!(report["raw"]["last_valid_seq"], 186);
    assert!(
        String::from_utf8_lossy(&result.stderr).contains("semantic hash mismatch"),
        "hash failure missing from stderr: {}",
        String::from_utf8_lossy(&result.stderr)
    );
}

#[test]
fn acceptance_cli_writes_readable_evidence_before_nonzero_for_ineligible_reports() {
    type SeedCase = fn(&Path, &Path);
    let cases: [(&str, SeedCase); 4] = [
        ("incomplete-terminal", seed_incomplete_terminal),
        ("torn-tail", seed_torn_tail),
        ("invalid-audit-hash", seed_invalid_audit_hash),
        ("queue-blocked", seed_queue_blocked),
    ];

    for (name, seed) in cases {
        let tmp = tempfile::tempdir().unwrap();
        let audit = tmp.path().join("transport_audit.db");
        seed(tmp.path(), &audit);
        let output = tmp.path().join(format!("{name}.json"));

        let result = run_acceptance_cli(tmp.path(), &audit, &output);

        assert!(
            !result.status.success(),
            "{name} unexpectedly exited zero: {}",
            String::from_utf8_lossy(&result.stdout)
        );
        let report = read_acceptance_json(&output);
        assert_eq!(report["schema_version"], "perps_replay_acceptance_v1");
        assert!(
            String::from_utf8_lossy(&result.stderr).contains("acceptance ineligible"),
            "{name} did not explain the eligibility failure: {}",
            String::from_utf8_lossy(&result.stderr)
        );
    }
}
#[test]
fn acceptance_report_replays_raw_and_validates_terminal_trust_and_rollups() {
    let tmp = tempfile::tempdir().unwrap();
    seed_raw(tmp.path());
    let audit = tmp.path().join("transport_audit.db");
    seed_audit(&audit);

    let report = build_acceptance_report(
        tmp.path(),
        &AcceptanceReportOptions {
            replay: ReplayOptions {
                write_derived: false,
                derived_path: None,
                write_semantic_hex: false,
            },
            audit_db: audit,
        },
    )
    .unwrap();

    assert_eq!(report.schema_version, "perps_replay_acceptance_v1");
    assert_eq!(report.raw.last_valid_seq, 12);
    assert_eq!(report.raw.records_replayed, 12);
    assert!(report.raw.sequence_contiguous);
    assert!(report.raw.checksums_valid);
    assert_eq!(report.raw.trailing_bytes, 0);
    assert_eq!(report.replay.stage_batch_counts.get(&10), Some(&12));
    assert_eq!(report.replay.stage_batch_counts.get(&70), Some(&12));
    assert_eq!(report.terminal_trust.required_ready, 2);
    assert_eq!(report.terminal_trust.required_total, 36);
    assert_eq!(report.terminal_trust.venues[2].venue, "grvt");
    let grvt = report
        .terminal_trust
        .venues
        .iter()
        .find(|item| item.venue == "grvt")
        .unwrap();
    assert!(grvt.discovery_succeeded);
    let pair = report
        .terminal_trust
        .shadow_pairs
        .iter()
        .find(|item| item.venue == "grvt" && item.instrument == "NVDA")
        .unwrap();
    assert!(pair.matched);
    assert!(pair.generation_safe);
    assert_eq!(pair.primary_generation, Some(7));
    assert_eq!(report.audit.rollups_total, 1);
    assert_eq!(report.audit.rollup_hash_mismatch, 0);
    assert_eq!(report.audit.rollup_hash_zero, 0);
    assert_eq!(report.audit.rollup_hash_invalid_length, 0);
}

#[test]
fn acceptance_report_exposes_corrupt_raw_tail_instead_of_certifying_it() {
    let tmp = tempfile::tempdir().unwrap();
    seed_raw(tmp.path());
    let audit = tmp.path().join("transport_audit.db");
    seed_audit(&audit);
    let segment = storage::paths::active_segment_path(tmp.path());
    use std::io::Write;
    std::fs::OpenOptions::new()
        .append(true)
        .open(segment)
        .unwrap()
        .write_all(b"torn-tail")
        .unwrap();

    let report = build_acceptance_report(
        tmp.path(),
        &AcceptanceReportOptions {
            replay: ReplayOptions {
                write_derived: false,
                derived_path: None,
                write_semantic_hex: false,
            },
            audit_db: audit,
        },
    )
    .unwrap();
    assert!(!report.raw.checksums_valid);
    assert_eq!(report.raw.trailing_bytes, 9);
}

#[test]
fn acceptance_report_counts_invalid_length_rollup_hash_without_normalizing_it() {
    let tmp = tempfile::tempdir().unwrap();
    seed_raw(tmp.path());
    let audit = tmp.path().join("transport_audit.db");
    seed_audit(&audit);
    rusqlite::Connection::open(&audit)
        .unwrap()
        .execute("UPDATE audit_rollups SET rollup_hash = X'01'", [])
        .unwrap();

    let report = build_acceptance_report(
        tmp.path(),
        &AcceptanceReportOptions {
            replay: ReplayOptions {
                write_derived: false,
                derived_path: None,
                write_semantic_hex: false,
            },
            audit_db: audit,
        },
    )
    .unwrap();
    assert_eq!(report.audit.rollups_total, 1);
    assert_eq!(report.audit.rollup_hash_invalid_length, 1);
    assert_eq!(report.audit.rollup_hash_mismatch, 0);
}
fn assert_failure_evidence(
    output: &Path,
    data: &Path,
    audit: &Path,
    phase: &str,
    error_fragment: &str,
) -> serde_json::Value {
    let evidence = read_acceptance_json(output);
    assert_eq!(evidence["schema_version"], "perps_replay_failure_v1");
    assert_eq!(evidence["status"], "failed");
    assert_eq!(evidence["phase"], phase);
    assert_eq!(evidence["data_path"], data.display().to_string());
    assert_eq!(evidence["audit_db_path"], audit.display().to_string());
    assert_eq!(evidence["public_read_only"], true);
    assert!(evidence["manifest_provenance"].is_object());
    assert!(
        evidence["error"]
            .as_str()
            .is_some_and(|error| error.contains(error_fragment)),
        "missing error fragment {error_fragment:?}: {evidence:#}"
    );
    for success_only in ["raw", "replay", "terminal_trust", "audit"] {
        assert!(
            evidence.get(success_only).is_none(),
            "failure evidence fabricated {success_only}: {evidence:#}"
        );
    }
    evidence
}

#[test]
fn hard_errors_replace_stale_output_with_failure_evidence() {
    {
        let root = tempfile::tempdir().unwrap();
        let data = root.path().join("missing-manifest");
        std::fs::create_dir_all(&data).unwrap();
        let audit = root.path().join("audit.db");
        let output = root.path().join("missing-manifest.json");
        std::fs::write(&output, b"stale/non-json").unwrap();
        let result = run_acceptance_cli(&data, &audit, &output);
        assert!(!result.status.success());
        let evidence =
            assert_failure_evidence(&output, &data, &audit, "manifest", "run_manifest.json");
        assert_eq!(
            evidence["manifest_provenance"]["run_local_path"],
            data.join("run_manifest.json").display().to_string()
        );
    }

    {
        let root = tempfile::tempdir().unwrap();
        let data = root.path().join("malformed-manifest");
        std::fs::create_dir_all(&data).unwrap();
        std::fs::write(data.join("run_manifest.json"), b"{not-json").unwrap();
        let audit = root.path().join("audit.db");
        let output = root.path().join("malformed-manifest.json");
        std::fs::write(&output, b"stale/non-json").unwrap();
        let result = run_acceptance_cli(&data, &audit, &output);
        assert!(!result.status.success());
        assert_failure_evidence(&output, &data, &audit, "manifest", "parse");
    }

    {
        let root = tempfile::tempdir().unwrap();
        let data = root.path().join("empty-raw");
        std::fs::create_dir_all(&data).unwrap();
        std::fs::write(
            data.join("structural_config_hash.hex"),
            format!("{}\n", "11".repeat(32)),
        )
        .unwrap();
        write_production_manifest(&data);
        let audit = root.path().join("audit.db");
        let output = root.path().join("empty-raw.json");
        std::fs::write(&output, b"stale/non-json").unwrap();
        let result = run_acceptance_cli(&data, &audit, &output);
        assert!(!result.status.success());
        assert_failure_evidence(&output, &data, &audit, "replay", "raw");
    }

    {
        let root = tempfile::tempdir().unwrap();
        let data = root.path().join("missing-audit");
        std::fs::create_dir_all(&data).unwrap();
        seed_eligible_raw(&data);
        let audit = root.path().join("missing-audit.db");
        let output = root.path().join("missing-audit.json");
        std::fs::write(&output, b"stale/non-json").unwrap();
        let result = run_acceptance_cli(&data, &audit, &output);
        assert!(!result.status.success());
        assert_failure_evidence(&output, &data, &audit, "audit", "does not exist");
    }
}

#[test]
fn failure_evidence_write_error_preserves_original_build_error() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("missing-manifest");
    std::fs::create_dir_all(&data).unwrap();
    let audit = root.path().join("audit.db");
    let blocked_parent = root.path().join("not-a-directory");
    std::fs::write(&blocked_parent, b"file").unwrap();
    let output = blocked_parent.join("failure.json");
    let result = run_acceptance_cli(&data, &audit, &output);
    assert!(!result.status.success());
    let stderr = String::from_utf8_lossy(&result.stderr);
    assert!(
        stderr.contains("run_manifest.json"),
        "original replay failure lost: {stderr}"
    );
    assert!(
        stderr.contains("write failure evidence"),
        "secondary evidence failure missing: {stderr}"
    );
}

fn run_acceptance_cli_with_override(
    data: &Path,
    audit: &Path,
    output: &Path,
    manifest_override: &Path,
) -> Output {
    Command::new(env!("CARGO_BIN_EXE_perps-replay"))
        .arg("--data")
        .arg(data)
        .arg("--no-derived")
        .arg("--acceptance-json")
        .arg(output)
        .arg("--audit-db")
        .arg(audit)
        .arg("--manifest-override")
        .arg(manifest_override)
        .output()
        .unwrap()
}

fn prepare_override_case(root: &Path) -> (std::path::PathBuf, std::path::PathBuf, Vec<u8>) {
    let data = root.join("data");
    std::fs::create_dir_all(&data).unwrap();
    seed_eligible_raw(&data);
    let audit = root.join("audit.db");
    seed_audit(&audit);
    let manifest_bytes = std::fs::read(data.join("run_manifest.json")).unwrap();
    (data, audit, manifest_bytes)
}

#[test]
fn manifest_override_recovers_only_missing_or_malformed_local_manifest() {
    for malformed in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let (data, audit, manifest_bytes) = prepare_override_case(root.path());
        let local = data.join("run_manifest.json");
        if malformed {
            std::fs::write(&local, b"{broken").unwrap();
        } else {
            std::fs::remove_file(&local).unwrap();
        }
        let manifest_override = root.path().join("operator-manifest.json");
        std::fs::write(&manifest_override, &manifest_bytes).unwrap();
        let output = root.path().join("recovered.json");

        let result = run_acceptance_cli_with_override(&data, &audit, &output, &manifest_override);

        assert!(
            result.status.success(),
            "override recovery failed: {}",
            String::from_utf8_lossy(&result.stderr)
        );
        let recovered = read_acceptance_json(&output);
        assert_eq!(
            recovered["schema_version"],
            "perps_replay_recovered_acceptance_v1"
        );
        assert!(recovered.get("raw").is_none());
        assert_eq!(
            recovered["acceptance"]["schema_version"],
            "perps_replay_acceptance_v1"
        );
        assert!(recovered["acceptance"]["raw"]["records_replayed"]
            .as_u64()
            .is_some_and(|count| count > 0));
        assert_eq!(
            recovered["recovery"]["override_path"],
            manifest_override.display().to_string()
        );
        assert_eq!(
            recovered["recovery"]["override_blake3"],
            blake3::hash(&manifest_bytes).to_hex().to_string()
        );
        assert_eq!(recovered["recovery"]["run_id"], "acceptance-test-run");
        assert_eq!(recovered["recovery"]["fee_version"], "fee-test");
        assert_eq!(
            recovered["recovery"]["structural_config_hash"],
            "11".repeat(32)
        );
        assert!(recovered["recovery"]["run_local_failure"]
            .as_str()
            .is_some_and(|failure| !failure.is_empty()));
    }
}

#[test]
fn manifest_override_rejects_valid_local_manifest_and_persists_failure() {
    let root = tempfile::tempdir().unwrap();
    let (data, audit, manifest_bytes) = prepare_override_case(root.path());
    let manifest_override = root.path().join("operator-manifest.json");
    std::fs::write(&manifest_override, manifest_bytes).unwrap();
    let output = root.path().join("rejected.json");
    std::fs::write(&output, b"stale/non-json").unwrap();

    let result = run_acceptance_cli_with_override(&data, &audit, &output, &manifest_override);

    assert!(!result.status.success());
    let evidence = assert_failure_evidence(&output, &data, &audit, "manifest", "valid");
    assert_eq!(
        evidence["manifest_provenance"]["override_path"],
        manifest_override.display().to_string()
    );
}

#[test]
fn manifest_override_invalid_identity_persists_exact_provenance() {
    let root = tempfile::tempdir().unwrap();
    let (data, audit, manifest_bytes) = prepare_override_case(root.path());
    std::fs::remove_file(data.join("run_manifest.json")).unwrap();
    let mut invalid: serde_json::Value = serde_json::from_slice(&manifest_bytes).unwrap();
    invalid["run_id"] = serde_json::Value::String(String::new());
    let invalid_bytes = serde_json::to_vec_pretty(&invalid).unwrap();
    let manifest_override = root.path().join("invalid-operator-manifest.json");
    std::fs::write(&manifest_override, &invalid_bytes).unwrap();
    let output = root.path().join("invalid-override.json");

    let result = run_acceptance_cli_with_override(&data, &audit, &output, &manifest_override);

    assert!(!result.status.success());
    let evidence = assert_failure_evidence(&output, &data, &audit, "manifest", "run_id required");
    assert_eq!(
        evidence["manifest_provenance"]["override_path"],
        manifest_override.display().to_string()
    );
    assert_eq!(
        evidence["manifest_provenance"]["override_blake3"],
        blake3::hash(&invalid_bytes).to_hex().to_string()
    );
    assert!(evidence["manifest_provenance"]["run_local_failure"]
        .as_str()
        .is_some_and(|failure| failure.contains("missing")));
    assert!(evidence["manifest_provenance"]["run_id"].is_null());
    assert!(evidence["manifest_provenance"]["fee_version"].is_null());
    assert!(evidence["manifest_provenance"]["structural_config_hash"].is_null());
}

#[test]
fn manifest_override_audit_failure_persists_recovered_identity_provenance() {
    let root = tempfile::tempdir().unwrap();
    let (data, audit, manifest_bytes) = prepare_override_case(root.path());
    std::fs::remove_file(data.join("run_manifest.json")).unwrap();
    std::fs::remove_file(&audit).unwrap();
    let manifest_override = root.path().join("operator-manifest.json");
    std::fs::write(&manifest_override, manifest_bytes).unwrap();
    let output = root.path().join("missing-audit.json");

    let result = run_acceptance_cli_with_override(&data, &audit, &output, &manifest_override);

    assert!(!result.status.success());
    let evidence = assert_failure_evidence(&output, &data, &audit, "audit", "does not exist");
    assert_eq!(
        evidence["manifest_provenance"]["run_id"],
        "acceptance-test-run"
    );
    assert_eq!(evidence["manifest_provenance"]["fee_version"], "fee-test");
    assert_eq!(
        evidence["manifest_provenance"]["structural_config_hash"],
        "11".repeat(32)
    );
}
