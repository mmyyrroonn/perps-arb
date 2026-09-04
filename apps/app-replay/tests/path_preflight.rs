use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use app_replay::{
    build_acceptance_report, build_acceptance_report_phased, build_recovered_acceptance_report,
    preflight_replay_paths, replay_data_dir, replay_fixture_data_dir, AcceptanceReportOptions,
    ReplayOptions, ReplayPathPreflight,
};

const PROTECTED: &[(&str, &[u8])] = &[
    ("raw/segment_000000.raw", b"raw-evidence"),
    ("derived.db", b"live-derived"),
    ("derived.db-wal", b"live-derived-wal"),
    ("derived.db-shm", b"live-derived-shm"),
    ("derived.db-journal", b"live-derived-journal"),
    ("run_manifest.json", b"manifest-evidence"),
    ("structural_config_hash.hex", b"structural-evidence"),
    ("evaluation_config_hash.hex", b"evaluation-evidence"),
    ("nyse_calendar.snapshot.json", b"calendar-evidence"),
    ("simulation.snapshot.toml", b"simulation-evidence"),
    ("transport_audit.db", b"audit-evidence"),
    ("transport_audit.db-wal", b"audit-wal-evidence"),
    ("transport_audit.db-shm", b"audit-shm-evidence"),
    ("transport_audit.db-journal", b"audit-journal-evidence"),
    ("override.json", b"override-evidence"),
];

fn seed(root: &Path) {
    for (relative, bytes) in PROTECTED {
        let path = root.join(relative);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, bytes).unwrap();
    }
}

fn snapshot(root: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    let mut files = PROTECTED
        .iter()
        .map(|(relative, _)| {
            let path = root.join(relative);
            (path.clone(), fs::read(path).unwrap())
        })
        .collect::<Vec<_>>();
    files.sort_by(|left, right| left.0.cmp(&right.0));
    files
}

fn assert_unchanged(root: &Path, before: &[(PathBuf, Vec<u8>)]) {
    assert_eq!(snapshot(root), before);
    assert!(!root.join("derived.replay.db").exists());
    assert!(!root.join(".replay_ephemeral.db").exists());
    assert!(!root.join("semantic_hash.hex").exists());
    assert!(!root.join("acceptance.json").exists());
    assert!(!root.join("safe").exists());
    assert!(!root.join("raw/SNAPSHOT_LOCK").exists());
    assert!(!root.join("raw/WRITE_LOCK").exists());
    let temporary_files = fs::read_dir(root)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .filter(|name| name.to_string_lossy().ends_with(".tmp"))
        .collect::<Vec<_>>();
    assert!(
        temporary_files.is_empty(),
        "unexpected temp files: {temporary_files:?}"
    );
}

fn opts(derived_path: PathBuf) -> ReplayOptions {
    ReplayOptions {
        write_derived: true,
        derived_path: Some(derived_path),
        write_semantic_hex: true,
    }
}

#[test]
fn exact_protected_inputs_and_sidecars_are_rejected_without_mutation() {
    let tmp = tempfile::tempdir().unwrap();
    seed(tmp.path());
    let before = snapshot(tmp.path());
    let audit = tmp.path().join("transport_audit.db");
    let manifest_override = tmp.path().join("override.json");

    for relative in [
        "raw/segment_000000.raw",
        "derived.db",
        "derived.db-wal",
        "derived.db-shm",
        "derived.db-journal",
        "run_manifest.json",
        "structural_config_hash.hex",
        "evaluation_config_hash.hex",
        "nyse_calendar.snapshot.json",
        "simulation.snapshot.toml",
        "transport_audit.db",
        "transport_audit.db-wal",
        "transport_audit.db-shm",
        "transport_audit.db-journal",
        "override.json",
    ] {
        let error = preflight_replay_paths(
            tmp.path(),
            &opts(tmp.path().join(relative)),
            ReplayPathPreflight {
                audit_db: Some(&audit),
                manifest_override: Some(&manifest_override),
                acceptance_json: None,
            },
        )
        .unwrap_err();
        assert!(
            format!("{error:#}").contains("replay output path preflight"),
            "unexpected error for {relative}: {error:#}"
        );
        assert_unchanged(tmp.path(), &before);
    }
}

#[test]
fn lexical_raw_descendants_and_reserved_outputs_are_rejected() {
    let tmp = tempfile::tempdir().unwrap();
    seed(tmp.path());
    let before = snapshot(tmp.path());

    let cases = [
        (tmp.path().join("raw/../raw/new.db"), None),
        (tmp.path().join("semantic_hash.hex"), None),
        (tmp.path().join(".replay_ephemeral.db"), None),
        (
            tmp.path().join("safe/replay.db"),
            Some(tmp.path().join("safe/../safe/replay.db-wal")),
        ),
        (
            tmp.path().join("safe/replay.db"),
            Some(tmp.path().join("raw/new/acceptance.json")),
        ),
        (
            tmp.path().join("safe/replay.db"),
            Some(tmp.path().join("semantic_hash.hex")),
        ),
        (
            tmp.path().join("safe/replay.db"),
            Some(tmp.path().join(".replay_ephemeral.db")),
        ),
        (tmp.path().to_path_buf(), None),
        (
            tmp.path().join("safe/replay.db"),
            Some(tmp.path().join("run_manifest.json/child.json")),
        ),
    ];

    for (derived, acceptance) in cases {
        let error = preflight_replay_paths(
            tmp.path(),
            &opts(derived),
            ReplayPathPreflight {
                audit_db: None,
                manifest_override: None,
                acceptance_json: acceptance.as_deref(),
            },
        )
        .unwrap_err();
        assert!(format!("{error:#}").contains("replay output path preflight"));
        assert_unchanged(tmp.path(), &before);
    }
}

#[test]
fn no_derived_acceptance_cannot_claim_the_ephemeral_database() {
    let tmp = tempfile::tempdir().unwrap();
    seed(tmp.path());
    let before = snapshot(tmp.path());
    let options = ReplayOptions {
        write_derived: false,
        derived_path: None,
        write_semantic_hex: false,
    };
    let acceptance = tmp.path().join(".replay_ephemeral.db");

    let error = preflight_replay_paths(
        tmp.path(),
        &options,
        ReplayPathPreflight {
            acceptance_json: Some(&acceptance),
            ..ReplayPathPreflight::default()
        },
    )
    .unwrap_err();

    assert!(format!("{error:#}").contains("replay output path preflight"));
    assert_unchanged(tmp.path(), &before);
}

#[test]
fn every_public_builder_preflights_before_reader_or_manifest_io() {
    let tmp = tempfile::tempdir().unwrap();
    seed(tmp.path());
    let before = snapshot(tmp.path());
    let raw = tmp.path().join("raw/segment_000000.raw");
    let malicious = opts(raw);
    let audit = tmp.path().join("transport_audit.db");
    let acceptance_options = AcceptanceReportOptions {
        replay: malicious.clone(),
        audit_db: audit,
    };

    let replay_error = replay_data_dir(tmp.path(), &malicious).unwrap_err();
    assert!(format!("{replay_error:#}").contains("replay output path preflight"));
    let fixture_error = replay_fixture_data_dir(tmp.path(), &malicious, "run", "fee").unwrap_err();
    assert!(format!("{fixture_error:#}").contains("replay output path preflight"));
    let acceptance_error = build_acceptance_report(tmp.path(), &acceptance_options).unwrap_err();
    assert!(format!("{acceptance_error:#}").contains("replay output path preflight"));
    let phased_error = build_acceptance_report_phased(tmp.path(), &acceptance_options).unwrap_err();
    assert_eq!(phased_error.phase, "preflight");
    let recovered_error = build_recovered_acceptance_report(
        tmp.path(),
        &acceptance_options,
        &tmp.path().join("override.json"),
    )
    .unwrap_err();
    assert_eq!(recovered_error.phase, "preflight");
    assert_unchanged(tmp.path(), &before);
}

#[test]
fn missing_manifest_location_is_reserved_before_cli_failure_evidence() {
    let tmp = tempfile::tempdir().unwrap();
    fs::create_dir_all(tmp.path().join("raw")).unwrap();
    fs::write(tmp.path().join("raw/segment_000000.raw"), b"raw-evidence").unwrap();
    let missing_manifest = tmp.path().join("run_manifest.json");

    let result = run_cli(
        tmp.path(),
        &[
            "--no-derived",
            "--acceptance-json",
            missing_manifest.to_str().unwrap(),
        ],
    );

    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("replay output path preflight"));
    assert!(!missing_manifest.exists());
    assert!(!tmp.path().join("raw/SNAPSHOT_LOCK").exists());
    assert!(!tmp.path().join(".replay_ephemeral.db").exists());
    assert!(!tmp.path().join("semantic_hash.hex").exists());
}

#[cfg(windows)]
#[test]
fn cli_trailing_dot_acceptance_alias_fails_before_creating_missing_manifest() {
    let tmp = tempfile::tempdir().unwrap();
    fs::create_dir_all(tmp.path().join("raw")).unwrap();
    fs::write(tmp.path().join("raw/segment_000000.raw"), b"raw-evidence").unwrap();
    let plain_manifest = tmp.path().join("run_manifest.json");
    let dotted_manifest = tmp.path().join("run_manifest.json.");
    assert!(!plain_manifest.exists());
    assert!(!dotted_manifest.exists());

    let result = run_cli(
        tmp.path(),
        &[
            "--no-derived",
            "--acceptance-json",
            dotted_manifest.to_str().unwrap(),
        ],
    );

    assert!(!result.status.success());
    assert!(!plain_manifest.exists());
    assert!(!dotted_manifest.exists());
    assert!(!tmp.path().join("raw/SNAPSHOT_LOCK").exists());
    assert!(!tmp.path().join(".replay_ephemeral.db").exists());
    assert!(!tmp.path().join("semantic_hash.hex").exists());
    assert!(String::from_utf8_lossy(&result.stderr).contains("replay output path preflight"));
}

#[cfg(windows)]
#[test]
fn windows_ads_default_stream_alias_is_rejected_before_any_replay_io() {
    let tmp = tempfile::tempdir().unwrap();
    fs::create_dir_all(tmp.path().join("raw")).unwrap();
    fs::write(tmp.path().join("raw/segment_000000.raw"), b"raw-evidence").unwrap();
    let derived = tmp.path().join("derived.db");
    let mut ads_name = derived.as_os_str().to_os_string();
    ads_name.push("::$DATA");
    let ads = PathBuf::from(ads_name);
    let options = ReplayOptions {
        write_derived: true,
        derived_path: Some(ads),
        write_semantic_hex: false,
    };

    let error =
        preflight_replay_paths(tmp.path(), &options, ReplayPathPreflight::default()).unwrap_err();

    assert!(format!("{error:#}").contains("replay output path preflight"));
    assert!(format!("{error:#}").contains("alternate data stream"));
    assert!(!derived.exists());
    assert!(!tmp.path().join("raw/SNAPSHOT_LOCK").exists());
    assert!(!tmp.path().join(".replay_ephemeral.db").exists());
}

#[cfg(windows)]
#[test]
fn windows_verbatim_sqlite_trailing_dot_is_rejected_before_plain_db_creation() {
    let tmp = tempfile::tempdir().unwrap();
    fs::create_dir_all(tmp.path().join("raw")).unwrap();
    fs::write(tmp.path().join("raw/segment_000000.raw"), b"raw-evidence").unwrap();
    let derived = tmp.path().join("derived.db");
    let verbatim_dotted = PathBuf::from(format!(r"\\?\{}.", derived.display()));
    let options = ReplayOptions {
        write_derived: true,
        derived_path: Some(verbatim_dotted.clone()),
        write_semantic_hex: false,
    };

    let error =
        preflight_replay_paths(tmp.path(), &options, ReplayPathPreflight::default()).unwrap_err();

    assert!(format!("{error:#}").contains("ambiguous trailing dot/space"));
    assert!(!derived.exists());
    assert!(!verbatim_dotted.exists());
    assert!(!tmp.path().join("raw/SNAPSHOT_LOCK").exists());
    assert!(!tmp.path().join(".replay_ephemeral.db").exists());
}

#[cfg(windows)]
#[test]
fn windows_ambiguous_components_are_rejected_for_every_external_path_role() {
    fn ads(path: &Path) -> PathBuf {
        let mut name = path.as_os_str().to_os_string();
        name.push("::$DATA");
        PathBuf::from(name)
    }

    fn assert_reason(error: anyhow::Error, expected: &str) {
        let message = format!("{error:#}");
        assert!(
            message.contains(expected),
            "expected {expected:?} in {message:?}"
        );
    }

    let tmp = tempfile::tempdir().unwrap();
    seed(tmp.path());
    let before = snapshot(tmp.path());
    let safe_options = opts(tmp.path().join("safe/replay.db"));

    assert_reason(
        preflight_replay_paths(
            tmp.path(),
            &opts(tmp.path().join("outside/replay.db ")),
            ReplayPathPreflight::default(),
        )
        .unwrap_err(),
        "ambiguous trailing dot/space",
    );

    let dotted_audit = tmp.path().join("outside/audit.db.");
    assert_reason(
        preflight_replay_paths(
            tmp.path(),
            &safe_options,
            ReplayPathPreflight {
                audit_db: Some(&dotted_audit),
                ..ReplayPathPreflight::default()
            },
        )
        .unwrap_err(),
        "ambiguous trailing dot/space",
    );

    let spaced_override = tmp.path().join("outside/override.json ");
    assert_reason(
        preflight_replay_paths(
            tmp.path(),
            &safe_options,
            ReplayPathPreflight {
                manifest_override: Some(&spaced_override),
                ..ReplayPathPreflight::default()
            },
        )
        .unwrap_err(),
        "ambiguous trailing dot/space",
    );

    let dotted_acceptance = tmp.path().join("outside/acceptance.json.");
    assert_reason(
        preflight_replay_paths(
            tmp.path(),
            &safe_options,
            ReplayPathPreflight {
                acceptance_json: Some(&dotted_acceptance),
                ..ReplayPathPreflight::default()
            },
        )
        .unwrap_err(),
        "ambiguous trailing dot/space",
    );

    let audit_ads = ads(&tmp.path().join("transport_audit.db"));
    assert_reason(
        preflight_replay_paths(
            tmp.path(),
            &safe_options,
            ReplayPathPreflight {
                audit_db: Some(&audit_ads),
                ..ReplayPathPreflight::default()
            },
        )
        .unwrap_err(),
        "alternate data stream",
    );

    let override_ads = ads(&tmp.path().join("override.json"));
    assert_reason(
        preflight_replay_paths(
            tmp.path(),
            &safe_options,
            ReplayPathPreflight {
                manifest_override: Some(&override_ads),
                ..ReplayPathPreflight::default()
            },
        )
        .unwrap_err(),
        "alternate data stream",
    );

    let acceptance_ads = ads(&tmp.path().join("run_manifest.json"));
    assert_reason(
        preflight_replay_paths(
            tmp.path(),
            &safe_options,
            ReplayPathPreflight {
                acceptance_json: Some(&acceptance_ads),
                ..ReplayPathPreflight::default()
            },
        )
        .unwrap_err(),
        "alternate data stream",
    );

    let verbatim_ads = PathBuf::from(format!(
        r"\\?\{}::$DATA",
        tmp.path().join("derived.db").display()
    ));
    assert_reason(
        preflight_replay_paths(
            tmp.path(),
            &opts(verbatim_ads),
            ReplayPathPreflight::default(),
        )
        .unwrap_err(),
        "alternate data stream",
    );

    assert_unchanged(tmp.path(), &before);
}
#[cfg(windows)]
#[test]
fn windows_case_variant_of_raw_subtree_is_rejected() {
    let tmp = tempfile::tempdir().unwrap();
    seed(tmp.path());
    let before = snapshot(tmp.path());

    let error = preflight_replay_paths(
        tmp.path(),
        &opts(tmp.path().join("RAW/case-variant.db")),
        ReplayPathPreflight::default(),
    )
    .unwrap_err();

    assert!(format!("{error:#}").contains("replay output path preflight"));
    assert_unchanged(tmp.path(), &before);
}

#[test]
fn output_sqlite_sidecar_cannot_alias_an_input_main_file() {
    let tmp = tempfile::tempdir().unwrap();
    seed(tmp.path());
    let before = snapshot(tmp.path());
    let audit = tmp.path().join("outside/replay.db-wal");
    fs::create_dir_all(audit.parent().unwrap()).unwrap();
    fs::write(&audit, b"explicit-audit").unwrap();

    let error = preflight_replay_paths(
        tmp.path(),
        &opts(tmp.path().join("outside/replay.db")),
        ReplayPathPreflight {
            audit_db: Some(&audit),
            manifest_override: None,
            acceptance_json: None,
        },
    )
    .unwrap_err();
    assert!(format!("{error:#}").contains("replay output path preflight"));
    assert_eq!(fs::read(&audit).unwrap(), b"explicit-audit");
    assert_unchanged(tmp.path(), &before);
}

#[test]
fn existing_hard_link_to_raw_evidence_is_rejected() {
    let tmp = tempfile::tempdir().unwrap();
    seed(tmp.path());
    let before = snapshot(tmp.path());
    let linked = tmp.path().join("outside-linked.raw");
    fs::hard_link(tmp.path().join("raw/segment_000000.raw"), &linked).unwrap();

    let error = preflight_replay_paths(
        tmp.path(),
        &opts(linked.clone()),
        ReplayPathPreflight::default(),
    )
    .unwrap_err();
    assert!(format!("{error:#}").contains("replay output path preflight"));
    assert_eq!(fs::read(linked).unwrap(), b"raw-evidence");
    assert_unchanged(tmp.path(), &before);
}

#[cfg(unix)]
#[test]
fn symlinked_raw_descendant_is_rejected_by_canonical_identity() {
    use std::os::unix::fs::symlink;

    let tmp = tempfile::tempdir().unwrap();
    seed(tmp.path());
    let before = snapshot(tmp.path());
    let alias = tmp.path().join("raw-alias");
    symlink(tmp.path().join("raw"), &alias).unwrap();

    let error = preflight_replay_paths(
        tmp.path(),
        &opts(alias.join("new.db")),
        ReplayPathPreflight::default(),
    )
    .unwrap_err();
    assert!(format!("{error:#}").contains("replay output path preflight"));
    assert_unchanged(tmp.path(), &before);
}

#[cfg(unix)]
#[test]
fn physical_symlink_parent_semantics_win_over_lexical_dot_dot() {
    use std::os::unix::fs::symlink;

    let tmp = tempfile::tempdir().unwrap();
    seed(tmp.path());
    let before = snapshot(tmp.path());
    let raw_child = tmp.path().join("raw/child");
    fs::create_dir(&raw_child).unwrap();
    let alias = tmp.path().join("child-alias");
    symlink(&raw_child, &alias).unwrap();

    let error = preflight_replay_paths(
        tmp.path(),
        &opts(alias.join("../physical-raw-output.db")),
        ReplayPathPreflight::default(),
    )
    .unwrap_err();

    assert!(format!("{error:#}").contains("replay output path preflight"));
    assert_unchanged(tmp.path(), &before);
}

fn sqlite_file_uri(path: &Path) -> PathBuf {
    PathBuf::from(format!(
        "file:{}?mode=rwc",
        path.display().to_string().replace('\\', "/")
    ))
}

#[test]
fn sqlite_file_uri_output_is_rejected_before_protected_db_creation() {
    let tmp = tempfile::tempdir().unwrap();
    fs::create_dir_all(tmp.path().join("raw")).unwrap();
    fs::write(tmp.path().join("raw/segment_000000.raw"), b"raw-evidence").unwrap();
    let derived = tmp.path().join("derived.db");
    let options = ReplayOptions {
        write_derived: true,
        derived_path: Some(sqlite_file_uri(&derived)),
        write_semantic_hex: false,
    };

    let error =
        preflight_replay_paths(tmp.path(), &options, ReplayPathPreflight::default()).unwrap_err();

    let public_error =
        replay_fixture_data_dir(tmp.path(), &options, "fixture-run", "fixture-fee").unwrap_err();

    assert!(format!("{error:#}").contains("SQLite file: URI"));
    assert!(format!("{public_error:#}").contains("SQLite file: URI"));
    assert!(!derived.exists());
    assert!(!tmp.path().join("raw/SNAPSHOT_LOCK").exists());
    assert!(!tmp.path().join(".replay_ephemeral.db").exists());
}

#[test]
fn sqlite_file_uri_input_is_rejected_before_replay_outputs() {
    let tmp = tempfile::tempdir().unwrap();
    fs::create_dir_all(tmp.path().join("raw")).unwrap();
    fs::write(tmp.path().join("raw/segment_000000.raw"), b"raw-evidence").unwrap();
    let audit = tmp.path().join("transport_audit.db");
    let audit_uri = sqlite_file_uri(&audit);
    let options = ReplayOptions {
        write_derived: true,
        derived_path: Some(tmp.path().join("safe/replay.db")),
        write_semantic_hex: false,
    };

    let error = preflight_replay_paths(
        tmp.path(),
        &options,
        ReplayPathPreflight {
            audit_db: Some(&audit_uri),
            ..ReplayPathPreflight::default()
        },
    )
    .unwrap_err();

    assert!(format!("{error:#}").contains("SQLite file: URI"));
    assert!(!audit.exists());
    assert!(!tmp.path().join("safe").exists());
    assert!(!tmp.path().join("raw/SNAPSHOT_LOCK").exists());
}

fn run_cli(root: &Path, args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_perps-replay"))
        .arg("--data")
        .arg(root)
        .args(args)
        .output()
        .unwrap()
}

#[test]
fn cli_derived_alias_fails_before_touching_raw_or_creating_outputs() {
    let tmp = tempfile::tempdir().unwrap();
    seed(tmp.path());
    let before = snapshot(tmp.path());
    let raw = tmp.path().join("raw/segment_000000.raw");

    let result = run_cli(tmp.path(), &["--derived", raw.to_str().unwrap()]);

    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("replay output path preflight"));
    assert_unchanged(tmp.path(), &before);
}

#[test]
fn cli_acceptance_alias_fails_without_overwriting_failure_evidence_target() {
    let tmp = tempfile::tempdir().unwrap();
    seed(tmp.path());
    let before = snapshot(tmp.path());
    let manifest = tmp.path().join("run_manifest.json");

    let result = run_cli(
        tmp.path(),
        &["--acceptance-json", manifest.to_str().unwrap()],
    );

    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("replay output path preflight"));
    assert_unchanged(tmp.path(), &before);
}
