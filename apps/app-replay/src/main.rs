//! perps-replay — rebuild derived state from **all** raw records and emit
//! canonical semantic hash.
//!
//! ```text
//! perps-replay --data data/run-<id> [--expect-hash <hex>] [--no-derived]
//! ```
//!
//! Semantic hash excludes event_id and process times; strict StateId retains the recorded
//! run_id and folds each record's domain_order + payload hashes via `pipeline_domain_order_hash`.
//! Empty raw logs fail closed (no synthetic opportunity success path).

use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use app_replay::{
    acceptance_ineligibility_reasons, build_acceptance_report_phased,
    build_recovered_acceptance_report, check_expect_hash, decode_hash32, preflight_replay_paths,
    replay_data_dir, AcceptanceReport, AcceptanceReportOptions, RecoveredAcceptanceReport,
    ReplayOptions, ReplayPathPreflight,
};
use clap::Parser;
use serde::Serialize;

/// Replay a run directory and verify the canonical semantic hash.
#[derive(Debug, Parser)]
#[command(
    name = "perps-replay",
    about = "Full-record replay of raw log → derived stages + semantic hash (no live trading)"
)]
struct Cli {
    /// Run data directory produced by perps-monitor.
    #[arg(long)]
    data: PathBuf,

    /// Expected semantic hash (hex). Exit non-zero on mismatch.
    #[arg(long)]
    expect_hash: Option<String>,

    /// Skip writing independent `derived.replay.db` (memory-only rebuild).
    #[arg(long, default_value_t = false)]
    no_derived: bool,

    /// Override path for independent replay derived DB.
    #[arg(long)]
    derived: Option<PathBuf>,

    /// Write versioned machine-readable acceptance evidence to this path.
    #[arg(long, value_name = "PATH")]
    acceptance_json: Option<PathBuf>,

    /// Read-only transport audit DB used by `--acceptance-json`.
    #[arg(long, value_name = "PATH")]
    audit_db: Option<PathBuf>,

    /// Complete operator-selected manifest for explicit disaster recovery.
    #[arg(long, value_name = "PATH", requires = "acceptance_json")]
    manifest_override: Option<PathBuf>,
}

#[derive(Debug, Serialize)]
struct ManifestFailureProvenance {
    run_local_path: String,
    run_local_failure: Option<String>,
    override_path: Option<String>,
    override_blake3: Option<String>,
    run_id: Option<String>,
    fee_version: Option<String>,
    structural_config_hash: Option<String>,
}

#[derive(Debug, Serialize)]
struct ReplayFailureEvidence {
    schema_version: &'static str,
    status: &'static str,
    phase: &'static str,
    data_path: String,
    audit_db_path: String,
    manifest_provenance: ManifestFailureProvenance,
    error: String,
    public_read_only: bool,
}

enum AcceptanceArtifact {
    Standard(AcceptanceReport),
    Recovered(RecoveredAcceptanceReport),
}

impl AcceptanceArtifact {
    fn acceptance(&self) -> &AcceptanceReport {
        match self {
            Self::Standard(acceptance) => acceptance,
            Self::Recovered(recovered) => &recovered.acceptance,
        }
    }
}

fn write_json_atomically(output: &Path, bytes: &[u8]) -> Result<()> {
    let parent = output
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent)
        .with_context(|| format!("create acceptance JSON parent {}", parent.display()))?;

    let output_name = output
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("acceptance.json");
    let prefix = format!(".{output_name}.");
    let mut temporary = tempfile::Builder::new()
        .prefix(&prefix)
        .suffix(".tmp")
        .tempfile_in(parent)
        .with_context(|| format!("create acceptance JSON temp in {}", parent.display()))?;
    temporary
        .write_all(bytes)
        .with_context(|| format!("write acceptance JSON temp for {}", output.display()))?;
    temporary
        .flush()
        .with_context(|| format!("flush acceptance JSON temp for {}", output.display()))?;
    temporary
        .as_file()
        .sync_all()
        .with_context(|| format!("sync acceptance JSON temp for {}", output.display()))?;

    let persisted = temporary
        .persist(output)
        .map_err(|error| error.error)
        .with_context(|| format!("atomically replace acceptance JSON {}", output.display()))?;
    persisted
        .sync_all()
        .with_context(|| format!("sync acceptance JSON {}", output.display()))?;
    Ok(())
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let opts = ReplayOptions {
        write_derived: !cli.no_derived || cli.derived.is_some(),
        derived_path: cli.derived,
        write_semantic_hex: true,
    };
    let audit_db = cli
        .audit_db
        .clone()
        .unwrap_or_else(|| storage::paths::transport_audit_db(&cli.data));
    preflight_replay_paths(
        &cli.data,
        &opts,
        ReplayPathPreflight {
            audit_db: Some(&audit_db),
            manifest_override: cli.manifest_override.as_deref(),
            acceptance_json: cli.acceptance_json.as_deref(),
        },
    )?;

    if let Some(output) = cli.acceptance_json.as_ref() {
        let acceptance_options = AcceptanceReportOptions {
            replay: opts,
            audit_db: audit_db.clone(),
        };
        let artifact_result = match cli.manifest_override.as_deref() {
            Some(manifest_override) => {
                build_recovered_acceptance_report(&cli.data, &acceptance_options, manifest_override)
                    .map(AcceptanceArtifact::Recovered)
            }
            None => build_acceptance_report_phased(&cli.data, &acceptance_options)
                .map(AcceptanceArtifact::Standard),
        };
        let artifact = match artifact_result {
            Ok(artifact) => artifact,
            Err(failure) => {
                let error_text = format!("{:#}", failure.error);
                let run_local_failure = failure
                    .run_local_failure
                    .clone()
                    .or_else(|| (failure.phase == "manifest").then(|| error_text.clone()));
                let evidence = ReplayFailureEvidence {
                    schema_version: "perps_replay_failure_v1",
                    status: "failed",
                    phase: failure.phase,
                    data_path: cli.data.display().to_string(),
                    audit_db_path: audit_db.display().to_string(),
                    manifest_provenance: ManifestFailureProvenance {
                        run_local_path: cli.data.join("run_manifest.json").display().to_string(),
                        run_local_failure,
                        override_path: failure
                            .override_path
                            .as_ref()
                            .map(|path| path.display().to_string()),
                        override_blake3: failure.override_blake3.clone(),
                        run_id: failure
                            .recovered_identity
                            .as_ref()
                            .map(|identity| identity.run_id.clone()),
                        fee_version: failure
                            .recovered_identity
                            .as_ref()
                            .map(|identity| identity.fee_version.clone()),
                        structural_config_hash: failure
                            .recovered_identity
                            .as_ref()
                            .map(|identity| identity.structural_config_hash.clone()),
                    },
                    error: error_text.clone(),
                    public_read_only: true,
                };
                let evidence_write = serde_json::to_vec_pretty(&evidence)
                    .context("serialize failure evidence")
                    .and_then(|bytes| write_json_atomically(output, &bytes));
                if let Err(evidence_error) = evidence_write {
                    bail!(
                        "{error_text}; write failure evidence {}: {evidence_error:#}",
                        output.display()
                    );
                }
                return Err(failure.error);
            }
        };
        let bytes = match &artifact {
            AcceptanceArtifact::Standard(acceptance) => serde_json::to_vec_pretty(acceptance),
            AcceptanceArtifact::Recovered(recovered) => serde_json::to_vec_pretty(recovered),
        }
        .context("serialize acceptance JSON")?;
        write_json_atomically(output, &bytes)?;
        let acceptance = artifact.acceptance();

        let expected_hash_check = match cli.expect_hash.as_deref() {
            Some(expected) => {
                check_expect_hash(&decode_hash32(&acceptance.replay.semantic_hash)?, expected)
            }
            None => Ok(()),
        };
        let failures = acceptance_ineligibility_reasons(acceptance);
        println!(
            "structural_config_hash={}",
            acceptance.replay.structural_config_hash
        );
        println!("raw_last_valid_seq={}", acceptance.raw.last_valid_seq);
        println!("records_replayed={}", acceptance.raw.records_replayed);
        println!("stage_batches={}", acceptance.replay.batches);
        println!("semantic_hash={}", acceptance.replay.semantic_hash);
        println!("acceptance_json={}", output.display());
        if let Err(hash_error) = expected_hash_check {
            if failures.is_empty() {
                return Err(hash_error);
            }
            bail!(
                "{hash_error:#}; acceptance ineligible: {}",
                failures.join("; ")
            );
        }
        if !failures.is_empty() {
            bail!("acceptance ineligible: {}", failures.join("; "));
        }
        return Ok(());
    }

    let report = replay_data_dir(&cli.data, &opts)?;

    let cfg_hex = hex::encode(report.structural_config_hash);
    let semantic_hex = hex::encode(report.semantic_hash);
    println!("structural_config_hash={cfg_hex}");
    println!("raw_last_valid_seq={}", report.raw_last_valid_seq);
    println!("records_replayed={}", report.records_replayed);
    println!("stage_batches={}", report.batches);
    if let Some(p) = &report.derived_path {
        println!("derived_replay path={}", p.display());
    }
    println!("semantic_hash={semantic_hex}");

    if let Some(expected) = cli.expect_hash.as_deref() {
        check_expect_hash(&report.semantic_hash, expected)?;
        println!("expect-hash ok");
    }

    Ok(())
}
