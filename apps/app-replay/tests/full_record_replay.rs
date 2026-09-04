//! Phase 6: full-record deterministic replay — multi-event, empty policy, mutations.

use std::fs;
use std::path::Path;

use app_replay::{
    append_activation_record, append_bare_record, append_generic_record, check_expect_hash,
    load_structural_config_hash, replay_data_dir, replay_fixture_data_dir, ReplayOptions,
    FIXTURE_ROOT_WIRE, REPLAY_DERIVED_NAME,
};
use core_domain::IngestSeq;
use market_data::EventSourceMeta;
use storage::RawEventLog;

fn opts_mem() -> ReplayOptions {
    ReplayOptions {
        write_derived: true,
        derived_path: None,
        write_semantic_hex: true,
    }
}

fn replay_fixture(data: &Path, opts: &ReplayOptions) -> anyhow::Result<app_replay::ReplayReport> {
    replay_fixture_data_dir(data, opts, "fixture-run", "fixture-fee")
}
fn write_manifest(dir: &Path, run_id: &str, fee_version: &str, structural: &str) {
    let body = include_str!("../../../config/calendars/nyse_2026.json");
    let calendar = reporting::parse_nyse_calendar_json(body).unwrap();
    let simulation_body = include_str!("../../../config/simulation.toml");
    let simulation_policy =
        simulation::StructuralSimulationPolicy::parse_toml(simulation_body).unwrap();
    fs::write(
        dir.join(app_monitor::run_manifest::NYSE_CALENDAR_SNAPSHOT_FILENAME),
        body,
    )
    .unwrap();
    fs::write(
        dir.join(app_monitor::run_manifest::SIMULATION_POLICY_SNAPSHOT_FILENAME),
        simulation_body,
    )
    .unwrap();

    app_monitor::run_manifest::write_run_manifest(
        dir,
        &app_monitor::run_manifest::MonitorRunManifest {
            run_id: run_id.into(),
            started_at_utc: "2026-07-20T00:00:00Z".into(),
            config_dir: "config".into(),
            data_dir: dir.display().to_string(),
            structural_config_hash: structural.into(),
            instrument_metadata_version: "metadata-test".into(),
            fee_version: fee_version.into(),
            execution_port: "NullExecution".into(),
            mode: "fixture".into(),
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
fn write_cfg(dir: &Path, cfg_hex: &str) {
    fs::write(
        dir.join("structural_config_hash.hex"),
        format!("{cfg_hex}\n"),
    )
    .unwrap();
}

fn multi_event_source(
    venue: &str,
    instrument: &str,
    stream: &str,
    cursor: &str,
) -> EventSourceMeta {
    EventSourceMeta {
        venue: venue.into(),
        instrument: instrument.into(),
        stream: stream.into(),
        source_event_time_ns: Some(1_700_000_000_000_000_000),
        venue_cursor: cursor.into(),
        adapter_schema_version: 1,
        ..Default::default()
    }
}

/// Build a multi-venue / timer / FX / health / book / fixture-root raw log.
fn seed_multi_event(dir: &Path) -> usize {
    write_cfg(
        dir,
        "00000000000000000000000000000000000000000000000000000000000000aa",
    );
    let mut log = RawEventLog::open(dir).unwrap();
    let mut n = 0usize;

    // 1. Timer
    append_generic_record(
        &mut log,
        2,
        100,
        1000,
        &multi_event_source("", "", "timer", ""),
        b"tick_1",
    )
    .unwrap();
    n += 1;

    // 2. FX
    append_generic_record(
        &mut log,
        2,
        200,
        2000,
        &multi_event_source("coinbase", "USD", "fx", "fx-1"),
        br#"{"pair":"USDT-USD","mid":1.0}"#,
    )
    .unwrap();
    n += 1;

    // 3. Core venue health
    for (i, venue) in ["hyperliquid_xyz", "lighter_standard", "grvt"]
        .iter()
        .enumerate()
    {
        append_generic_record(
            &mut log,
            2,
            300 + i as i128,
            3000 + i as u128,
            &multi_event_source(venue, "", "health", "h1"),
            b"connected",
        )
        .unwrap();
        n += 1;
    }

    // 6. Book updates (three venues)
    for (i, venue) in ["hyperliquid_xyz", "lighter_standard", "grvt"]
        .iter()
        .enumerate()
    {
        append_generic_record(
            &mut log,
            2,
            400 + i as i128,
            4000 + i as u128,
            &multi_event_source(venue, "equity:US:NVDA", "book_l2", &format!("{}", i + 1)),
            br#"{"bids":[[100,1]],"asks":[[101,1]]}"#,
        )
        .unwrap();
        n += 1;
    }

    // 9. Activation
    append_activation_record(
        &mut log,
        2,
        500,
        5000,
        b"req-activation-1",
        b"activation_payload_v1",
    )
    .unwrap();
    n += 1;

    // 10. Fixture root (full opportunity pipeline, matching monitor fixture path)
    append_generic_record(
        &mut log,
        2,
        600,
        6000,
        &EventSourceMeta::default(),
        FIXTURE_ROOT_WIRE,
    )
    .unwrap();
    n += 1;

    assert_eq!(log.last_valid_seq(), IngestSeq(n as u64));
    n
}

#[test]
fn empty_raw_log_refuses_synthetic_opportunity_root() {
    let tmp = tempfile::tempdir().unwrap();
    write_cfg(
        tmp.path(),
        "0000000000000000000000000000000000000000000000000000000000000001",
    );
    // Open writer to create empty segment, then drop (no appends).
    {
        let _log = RawEventLog::open(tmp.path()).unwrap();
    }

    let err = replay_fixture(tmp.path(), &opts_mem()).unwrap_err();
    let msg = format!("{err:#}");
    assert!(
        msg.contains("empty raw log") && msg.contains("refusing synthetic"),
        "unexpected error: {msg}"
    );
    // Must not create a success-path semantic hash pretending market data.
    assert!(!tmp.path().join("semantic_hash.hex").exists());
}

#[test]
fn multi_event_replay_is_deterministic_and_writes_independent_derived() {
    let tmp = tempfile::tempdir().unwrap();
    let n = seed_multi_event(tmp.path());
    assert!(n >= 10);

    // Poison original derived.db — replay must not open it for write.
    fs::write(tmp.path().join("derived.db"), b"not-a-real-sqlite").unwrap();

    let r1 = replay_fixture(tmp.path(), &opts_mem()).unwrap();
    assert_eq!(r1.records_replayed, n);
    assert_eq!(r1.raw_last_valid_seq, n as u64);
    assert!(r1.batches >= n * 7); // each root → 7 stages
    let replay_db = tmp.path().join(REPLAY_DERIVED_NAME);
    assert!(
        replay_db.is_file(),
        "expected independent derived.replay.db"
    );
    // Original poison file untouched.
    assert_eq!(
        fs::read(tmp.path().join("derived.db")).unwrap(),
        b"not-a-real-sqlite"
    );

    let hex1 = hex::encode(r1.semantic_hash);
    check_expect_hash(&r1.semantic_hash, &hex1).unwrap();

    // Second pass: identical hash.
    let r2 = replay_fixture(tmp.path(), &opts_mem()).unwrap();
    assert_eq!(hex::encode(r2.semantic_hash), hex1);
    assert_eq!(r2.records_replayed, n);
}

#[test]
fn fixture_root_envelope_matches_synthetic_monitor_path() {
    // Mirror monitor --fixture: one generic envelope with wire=fixture_root_v1.
    let tmp = tempfile::tempdir().unwrap();
    let cfg = [0x11u8; 32];
    write_cfg(tmp.path(), &hex::encode(cfg));
    {
        let mut log = RawEventLog::open(tmp.path()).unwrap();
        append_generic_record(
            &mut log,
            2,
            42,
            99,
            &EventSourceMeta::default(),
            FIXTURE_ROOT_WIRE,
        )
        .unwrap();
    }

    let report = replay_fixture(tmp.path(), &opts_mem()).unwrap();
    assert_eq!(report.records_replayed, 1);
    assert_eq!(report.structural_config_hash, cfg);

    // Same root construction as monitor synthetic path.
    let raw = storage::RawEventLog::open_reader(tmp.path()).unwrap();
    let rec = raw.scan_from(IngestSeq(1)).next().unwrap().unwrap();
    let input = app_replay::root_from_raw_record_with_fixture_root(&rec, cfg, true).unwrap();
    assert_eq!(input.root_ingest_seq, 1);
    assert!(!input.scopes.is_empty(), "fixture root must have scopes");
    assert_eq!(input.venues.len(), 4);
}

#[test]
fn mutation_remove_record_changes_hash() {
    let base = tempfile::tempdir().unwrap();
    seed_multi_event(base.path());
    let h_base = hex::encode(
        replay_fixture(base.path(), &opts_mem())
            .unwrap()
            .semantic_hash,
    );

    // Rebuild without the last fixture root.
    let removed = tempfile::tempdir().unwrap();
    write_cfg(
        removed.path(),
        "00000000000000000000000000000000000000000000000000000000000000aa",
    );
    {
        let mut log = RawEventLog::open(removed.path()).unwrap();
        append_generic_record(
            &mut log,
            2,
            100,
            1000,
            &multi_event_source("", "", "timer", ""),
            b"tick_1",
        )
        .unwrap();
        append_generic_record(
            &mut log,
            2,
            200,
            2000,
            &multi_event_source("coinbase", "USD", "fx", "fx-1"),
            br#"{"pair":"USDT-USD","mid":1.0}"#,
        )
        .unwrap();
        // fewer records than multi_event
    }
    let h_removed = hex::encode(
        replay_fixture(removed.path(), &opts_mem())
            .unwrap()
            .semantic_hash,
    );
    assert_ne!(
        h_base, h_removed,
        "removing records must change semantic hash"
    );
}

#[test]
fn mutation_add_record_changes_hash() {
    let base = tempfile::tempdir().unwrap();
    seed_multi_event(base.path());
    let h_base = hex::encode(
        replay_fixture(base.path(), &opts_mem())
            .unwrap()
            .semantic_hash,
    );

    // Clone multi-event then append one extra timer.
    let added = tempfile::tempdir().unwrap();
    seed_multi_event(added.path());
    {
        let mut log = RawEventLog::open(added.path()).unwrap();
        append_generic_record(
            &mut log,
            2,
            900,
            9000,
            &multi_event_source("", "", "timer", ""),
            b"tick_extra",
        )
        .unwrap();
    }
    let h_added = hex::encode(
        replay_fixture(added.path(), &opts_mem())
            .unwrap()
            .semantic_hash,
    );
    assert_ne!(h_base, h_added, "adding a record must change semantic hash");
}

#[test]
fn mutation_reorder_records_changes_hash() {
    let a = tempfile::tempdir().unwrap();
    write_cfg(
        a.path(),
        "00000000000000000000000000000000000000000000000000000000000000bb",
    );
    {
        let mut log = RawEventLog::open(a.path()).unwrap();
        append_generic_record(
            &mut log,
            2,
            1,
            1,
            &multi_event_source("hyperliquid_xyz", "", "health", "1"),
            b"A",
        )
        .unwrap();
        append_generic_record(
            &mut log,
            2,
            2,
            2,
            &multi_event_source("grvt", "", "health", "1"),
            b"B",
        )
        .unwrap();
    }
    let h_ab = hex::encode(replay_fixture(a.path(), &opts_mem()).unwrap().semantic_hash);

    let b = tempfile::tempdir().unwrap();
    write_cfg(
        b.path(),
        "00000000000000000000000000000000000000000000000000000000000000bb",
    );
    {
        let mut log = RawEventLog::open(b.path()).unwrap();
        append_generic_record(
            &mut log,
            2,
            1,
            1,
            &multi_event_source("grvt", "", "health", "1"),
            b"B",
        )
        .unwrap();
        append_generic_record(
            &mut log,
            2,
            2,
            2,
            &multi_event_source("hyperliquid_xyz", "", "health", "1"),
            b"A",
        )
        .unwrap();
    }
    let h_ba = hex::encode(replay_fixture(b.path(), &opts_mem()).unwrap().semantic_hash);
    assert_ne!(h_ab, h_ba, "reordering records must change semantic hash");
}

#[test]
fn mutation_payload_bytes_changes_hash() {
    let a = tempfile::tempdir().unwrap();
    write_cfg(
        a.path(),
        "00000000000000000000000000000000000000000000000000000000000000cc",
    );
    {
        let mut log = RawEventLog::open(a.path()).unwrap();
        append_generic_record(
            &mut log,
            2,
            1,
            1,
            &multi_event_source("hyperliquid_xyz", "equity:US:NVDA", "book_l2", "1"),
            b"payload_v1",
        )
        .unwrap();
    }
    let h1 = hex::encode(replay_fixture(a.path(), &opts_mem()).unwrap().semantic_hash);

    let b = tempfile::tempdir().unwrap();
    write_cfg(
        b.path(),
        "00000000000000000000000000000000000000000000000000000000000000cc",
    );
    {
        let mut log = RawEventLog::open(b.path()).unwrap();
        append_generic_record(
            &mut log,
            2,
            1,
            1,
            &multi_event_source("hyperliquid_xyz", "equity:US:NVDA", "book_l2", "1"),
            b"payload_v2_mutated",
        )
        .unwrap();
    }
    let h2 = hex::encode(replay_fixture(b.path(), &opts_mem()).unwrap().semantic_hash);
    assert_ne!(h1, h2, "payload mutation must change semantic hash");
}

#[test]
fn schema_mismatch_fails_closed() {
    let tmp = tempfile::tempdir().unwrap();
    write_cfg(
        tmp.path(),
        "00000000000000000000000000000000000000000000000000000000000000dd",
    );
    {
        let mut log = RawEventLog::open(tmp.path()).unwrap();
        // Unsupported high schema_version.
        append_bare_record(&mut log, 99, FIXTURE_ROOT_WIRE).unwrap();
    }
    let err = replay_fixture(tmp.path(), &opts_mem()).unwrap_err();
    let msg = format!("{err:#}");
    assert!(
        msg.contains("schema mismatch")
            && msg.contains("ingest_seq=1")
            && msg.contains("schema_version=99"),
        "expected schema mismatch with ingest_seq + schema_version, got: {msg}"
    );
}

#[test]
fn corrupt_generic_envelope_fails_closed() {
    let tmp = tempfile::tempdir().unwrap();
    write_cfg(
        tmp.path(),
        "00000000000000000000000000000000000000000000000000000000000000ee",
    );
    {
        let mut log = RawEventLog::open(tmp.path()).unwrap();
        // Kind=generic but truncated body.
        log.append_fsync(&[0x01, 0x00, 0x00], 2).unwrap();
    }
    let err = replay_fixture(tmp.path(), &opts_mem()).unwrap_err();
    let msg = format!("{err:#}");
    assert!(
        msg.contains("decode generic")
            || msg.contains("schema mismatch")
            || msg.contains("Truncat"),
        "expected decode failure, got: {msg}"
    );
}

#[test]
fn wall_clock_noise_does_not_affect_semantic_hash() {
    // Same wire/source, different wall/mono → identical semantic hash.
    let a = tempfile::tempdir().unwrap();
    write_cfg(
        a.path(),
        "00000000000000000000000000000000000000000000000000000000000000ff",
    );
    {
        let mut log = RawEventLog::open(a.path()).unwrap();
        append_generic_record(
            &mut log,
            2,
            1_000_000,
            2_000_000,
            &multi_event_source("grvt", "equity:US:TSLA", "book_l2", "7"),
            b"same_wire",
        )
        .unwrap();
    }
    let h1 = hex::encode(replay_fixture(a.path(), &opts_mem()).unwrap().semantic_hash);

    let b = tempfile::tempdir().unwrap();
    write_cfg(
        b.path(),
        "00000000000000000000000000000000000000000000000000000000000000ff",
    );
    {
        let mut log = RawEventLog::open(b.path()).unwrap();
        append_generic_record(
            &mut log,
            2,
            9_999_999,
            8_888_888,
            &multi_event_source("grvt", "equity:US:TSLA", "book_l2", "7"),
            b"same_wire",
        )
        .unwrap();
    }
    let h2 = hex::encode(replay_fixture(b.path(), &opts_mem()).unwrap().semantic_hash);
    assert_eq!(h1, h2, "wall/mono must not pollute semantic hash");
}

#[test]
fn load_structural_config_hash_from_hex_file() {
    let tmp = tempfile::tempdir().unwrap();
    let hex_s = "aabbccdd00112233445566778899aabbccddeeff00112233445566778899aabb";
    write_cfg(tmp.path(), hex_s);
    let h = load_structural_config_hash(tmp.path()).unwrap();
    assert_eq!(hex::encode(h), hex_s);
}

/// Optional seed for committed multi-event fixture under fixtures/synthetic/multi_event.
/// Run: `$env:SEED_MULTI_EVENT=1; cargo test -p app-replay seed_multi_event_fixture -- --ignored --nocapture`
#[test]
#[ignore]
fn seed_multi_event_fixture() {
    if std::env::var("SEED_MULTI_EVENT").ok().as_deref() != Some("1") {
        eprintln!("skip: set SEED_MULTI_EVENT=1 to write fixtures/synthetic/multi_event");
        return;
    }
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/synthetic/multi_event");
    if root.exists() {
        fs::remove_dir_all(&root).unwrap();
    }
    fs::create_dir_all(&root).unwrap();
    let n = seed_multi_event(&root);
    // Align committed fixture hashes with acceptance_m0 structural / evaluation pins.
    write_cfg(
        &root,
        "a0e01b239ab0215a1e5c997394c24c12caa62ed83c9e8ff35624546dfa337987",
    );
    fs::write(
        root.join("evaluation_config_hash.hex"),
        "d6fa59d0d0d3e9701a8a634fa17303dafce58b79d057bbea0ad45f177b8be2a9\n",
    )
    .unwrap();
    let report = replay_fixture(&root, &opts_mem()).unwrap();
    // Drop independent replay db from the committed tree; keep hashes + raw.
    let _ = fs::remove_file(root.join(REPLAY_DERIVED_NAME));
    let _ = fs::remove_file(root.join("derived.db"));
    fs::write(
        root.join("README.md"),
        format!(
            "# Multi-event synthetic raw fixture (Phase 6 / V8 Task 8)\n\n\
             Timer + FX + 3 venue health + 3 books + activation + fixture_root.\n\
             Replay uses one StatefulDerivedEngine via DerivedWorker.\n\n\
             records={n}\n\
             semantic_hash={}\n\n\
             ```powershell\n\
             cargo run -p app-replay -- --data fixtures/synthetic/multi_event --expect-hash {}\n\
             ```\n",
            hex::encode(report.semantic_hash),
            hex::encode(report.semantic_hash),
        ),
    )
    .unwrap();
    eprintln!(
        "seeded {} records → semantic_hash={}",
        n,
        hex::encode(report.semantic_hash)
    );
}

#[test]
fn production_replay_requires_complete_manifest_identity() {
    let tmp = tempfile::tempdir().unwrap();
    write_cfg(tmp.path(), &"11".repeat(32));
    let mut raw = RawEventLog::open(tmp.path()).unwrap();
    append_bare_record(&mut raw, 1, FIXTURE_ROOT_WIRE).unwrap();
    drop(raw);
    let error = replay_data_dir(tmp.path(), &opts_mem()).unwrap_err();
    assert!(error.to_string().contains("run_manifest"));
}

#[test]
fn production_replay_rejects_empty_identity_and_invalid_manifest_hash() {
    for (run_id, fee_version, structural) in [
        ("", "fee-v1", "11".repeat(32)),
        ("production-run", "", "11".repeat(32)),
        ("production-run", "fee-v1", "not-a-hash".into()),
    ] {
        let tmp = tempfile::tempdir().unwrap();
        write_manifest(tmp.path(), run_id, fee_version, &structural);
        let mut raw = RawEventLog::open(tmp.path()).unwrap();
        append_bare_record(&mut raw, 1, FIXTURE_ROOT_WIRE).unwrap();
        drop(raw);
        assert!(replay_data_dir(tmp.path(), &opts_mem()).is_err());
    }
}
#[test]
fn production_replay_rejects_manifest_hash_file_conflict() {
    let tmp = tempfile::tempdir().unwrap();
    write_cfg(tmp.path(), &"11".repeat(32));
    write_manifest(tmp.path(), "production-run", "fee-v1", &"22".repeat(32));
    let mut raw = RawEventLog::open(tmp.path()).unwrap();
    append_bare_record(&mut raw, 1, FIXTURE_ROOT_WIRE).unwrap();
    drop(raw);
    let error = replay_data_dir(tmp.path(), &opts_mem()).unwrap_err();
    assert!(error.to_string().contains("structural_config_hash"));
    assert!(error.to_string().contains("mismatch"));
}
