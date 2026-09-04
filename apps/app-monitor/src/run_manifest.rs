//! Run manifest written at monitor start (config hash + storage paths).

use serde::{Deserialize, Serialize};
use std::fs;
use std::io::{self, Write};
use std::path::Path;

/// Exact run-local filename containing the validated NYSE calendar bytes.
pub const NYSE_CALENDAR_SNAPSHOT_FILENAME: &str = "nyse_calendar.snapshot.json";

/// Exact run-local filename containing the validated simulation policy bytes.
pub const SIMULATION_POLICY_SNAPSHOT_FILENAME: &str = "simulation.snapshot.toml";

/// Minimal run manifest persisted under the data directory.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MonitorRunManifest {
    pub run_id: String,
    pub started_at_utc: String,
    pub config_dir: String,
    pub data_dir: String,
    /// blake3 hex of structural config (instrument metadata + fee version).
    pub structural_config_hash: String,
    pub instrument_metadata_version: String,
    pub fee_version: String,
    pub execution_port: String,
    pub mode: String,
    #[serde(default)]
    pub nyse_calendar_snapshot_filename: String,
    #[serde(default)]
    pub nyse_calendar_version: String,
    #[serde(default)]
    pub nyse_calendar_content_hash: String,
    #[serde(default)]
    pub simulation_policy_snapshot_filename: String,
    #[serde(default)]
    pub simulation_policy_hash: String,
    #[serde(default)]
    pub planned_stop: bool,
    #[serde(default)]
    pub notes: String,
}

/// Write `run_manifest.json` under `data_dir`.
pub fn write_run_manifest(data_dir: &Path, manifest: &MonitorRunManifest) -> io::Result<()> {
    write_run_manifest_with_hook(data_dir, manifest, |_| Ok(()))
}

fn write_run_manifest_with_hook<F>(
    data_dir: &Path,
    manifest: &MonitorRunManifest,
    before_persist: F,
) -> io::Result<()>
where
    F: FnOnce(&Path) -> io::Result<()>,
{
    fs::create_dir_all(data_dir)
        .map_err(|error| io_error_with_path(error, "create manifest directory", data_dir))?;

    let target = data_dir.join("run_manifest.json");
    let body = serde_json::to_vec_pretty(manifest).map_err(|error| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("serialize run manifest {}: {error}", target.display()),
        )
    })?;
    let mut temporary = tempfile::Builder::new()
        .prefix(".run_manifest.json.")
        .suffix(".tmp")
        .tempfile_in(data_dir)
        .map_err(|error| io_error_with_path(error, "create manifest temporary file", data_dir))?;

    temporary.write_all(&body).map_err(|error| {
        io_error_with_path(error, "write manifest temporary file", temporary.path())
    })?;
    temporary.flush().map_err(|error| {
        io_error_with_path(error, "flush manifest temporary file", temporary.path())
    })?;
    temporary.as_file().sync_all().map_err(|error| {
        io_error_with_path(error, "sync manifest temporary file", temporary.path())
    })?;

    if let Err(injected_error) = before_persist(temporary.path()) {
        let temporary_path = temporary.path().to_path_buf();
        return match temporary.keep() {
            Ok(_) => Err(injected_error),
            Err(persist_error) => Err(io::Error::new(
                injected_error.kind(),
                format!(
                    "{injected_error}; failed to preserve complete manifest candidate {}: {}",
                    temporary_path.display(),
                    persist_error.error
                ),
            )),
        };
    }

    let installed = temporary.persist(&target).map_err(|persist_error| {
        io_error_with_path(
            persist_error.error,
            "atomically replace run manifest",
            &target,
        )
    })?;
    installed
        .sync_all()
        .map_err(|error| io_error_with_path(error, "sync installed run manifest", &target))?;
    sync_parent_directory(data_dir)?;
    Ok(())
}

#[cfg(test)]
fn write_run_manifest_with_pre_persist_crash(
    data_dir: &Path,
    manifest: &MonitorRunManifest,
) -> io::Result<()> {
    write_run_manifest_with_hook(data_dir, manifest, |_| {
        Err(io::Error::new(
            io::ErrorKind::Interrupted,
            "injected pre-persist crash",
        ))
    })
}

fn io_error_with_path(error: io::Error, action: &str, path: &Path) -> io::Error {
    io::Error::new(
        error.kind(),
        format!("{action} {}: {error}", path.display()),
    )
}

#[cfg(unix)]
fn sync_parent_directory(data_dir: &Path) -> io::Result<()> {
    fs::File::open(data_dir)
        .and_then(|directory| directory.sync_all())
        .map_err(|error| io_error_with_path(error, "sync manifest directory", data_dir))
}

#[cfg(not(unix))]
fn sync_parent_directory(_data_dir: &Path) -> io::Result<()> {
    Ok(())
}

/// Load `run_manifest.json` if present.
pub fn load_run_manifest(data_dir: &Path) -> std::io::Result<Option<MonitorRunManifest>> {
    let path = data_dir.join("run_manifest.json");
    if !path.exists() {
        return Ok(None);
    }
    let raw = fs::read_to_string(path)?;
    let m = serde_json::from_str(&raw)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    Ok(Some(m))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn manifest(run_id: &str, notes: &str) -> MonitorRunManifest {
        MonitorRunManifest {
            run_id: run_id.into(),
            started_at_utc: "2026-07-27T00:00:00Z".into(),
            config_dir: "config".into(),
            data_dir: "data/run".into(),
            structural_config_hash: "11".repeat(32),
            instrument_metadata_version: "metadata-v1".into(),
            fee_version: "fees-v1".into(),
            execution_port: "NullExecution".into(),
            mode: "live-public".into(),
            nyse_calendar_snapshot_filename: NYSE_CALENDAR_SNAPSHOT_FILENAME.into(),
            nyse_calendar_version: "nyse-test".into(),
            nyse_calendar_content_hash: "22".repeat(32),
            simulation_policy_snapshot_filename: SIMULATION_POLICY_SNAPSHOT_FILENAME.into(),
            simulation_policy_hash: "33".repeat(32),
            planned_stop: false,
            notes: notes.into(),
        }
    }

    fn temporary_candidates(data_dir: &Path) -> Vec<std::path::PathBuf> {
        let mut candidates = std::fs::read_dir(data_dir)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| {
                path.file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| {
                        name.contains("run_manifest.json") && name.ends_with(".tmp")
                    })
            })
            .collect::<Vec<_>>();
        candidates.sort();
        candidates
    }

    fn parse_manifest(path: &Path) -> MonitorRunManifest {
        serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
    }

    #[test]
    fn interrupted_initial_write_leaves_complete_temp_without_target() {
        let data = tempfile::tempdir().unwrap();
        let expected = manifest("run-initial", "candidate");

        let error = write_run_manifest_with_pre_persist_crash(data.path(), &expected).unwrap_err();

        assert!(error.to_string().contains("injected pre-persist crash"));
        assert!(!data.path().join("run_manifest.json").exists());
        let candidates = temporary_candidates(data.path());
        assert_eq!(candidates.len(), 1);
        assert_eq!(parse_manifest(&candidates[0]).run_id, "run-initial");
    }

    #[test]
    fn interrupted_update_preserves_old_target_and_complete_new_temp() {
        let data = tempfile::tempdir().unwrap();
        write_run_manifest(data.path(), &manifest("run-old", "old")).unwrap();

        let error =
            write_run_manifest_with_pre_persist_crash(data.path(), &manifest("run-new", "new"))
                .unwrap_err();

        assert!(error.to_string().contains("injected pre-persist crash"));
        let installed = load_run_manifest(data.path()).unwrap().unwrap();
        assert_eq!(installed.run_id, "run-old");
        assert_eq!(installed.notes, "old");
        let candidates = temporary_candidates(data.path());
        assert_eq!(candidates.len(), 1);
        let candidate = parse_manifest(&candidates[0]);
        assert_eq!(candidate.run_id, "run-new");
        assert_eq!(candidate.notes, "new");
    }

    #[test]
    fn successful_update_replaces_existing_manifest_without_temp_residue() {
        let data = tempfile::tempdir().unwrap();
        write_run_manifest(data.path(), &manifest("run-old", "old")).unwrap();

        write_run_manifest(data.path(), &manifest("run-new", "new")).unwrap();

        let installed = load_run_manifest(data.path()).unwrap().unwrap();
        assert_eq!(installed.run_id, "run-new");
        assert_eq!(installed.notes, "new");
        assert!(temporary_candidates(data.path()).is_empty());
    }

    #[test]
    fn legacy_manifest_defaults_pinned_calendar_identity_to_absent() {
        let manifest: MonitorRunManifest = serde_json::from_value(serde_json::json!({
            "run_id": "legacy-run",
            "started_at_utc": "2026-07-27T00:00:00Z",
            "config_dir": "config",
            "data_dir": "data/legacy-run",
            "structural_config_hash": "00".repeat(32),
            "instrument_metadata_version": "metadata-v1",
            "fee_version": "fees-v1",
            "execution_port": "NullExecution",
            "mode": "fixture"
        }))
        .unwrap();

        assert!(manifest.nyse_calendar_snapshot_filename.is_empty());
        assert!(manifest.nyse_calendar_version.is_empty());
        assert!(manifest.nyse_calendar_content_hash.is_empty());
        assert!(manifest.simulation_policy_snapshot_filename.is_empty());
        assert!(manifest.simulation_policy_hash.is_empty());
    }
}
