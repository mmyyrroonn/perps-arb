//! perps-replay library: full-record deterministic rebuild from raw logs.
//!
//! Scans **every** valid PRA1 record in ingest order, feeds wire payloads through
//! the same [`app_monitor::derived_worker::DerivedWorker`] + one
//! [`StatefulDerivedEngine`] as live, and emits a canonical semantic hash
//! (no wall-clock / process noise; strict StateId retains the recorded run_id).
//!
//! Empty raw logs refuse the synthetic opportunity success path (V7).
//! No synthetic prices or empty fallback scopes for market records.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use app_monitor::derived_worker::DerivedWorker;
use app_monitor::fixture::{synthetic_root_input, validate_runtime_simulation_policy};
use app_monitor::run_manifest::{
    load_run_manifest, MonitorRunManifest, NYSE_CALENDAR_SNAPSHOT_FILENAME,
    SIMULATION_POLICY_SNAPSHOT_FILENAME,
};
use app_monitor::{CORE_VENUE_CODES, M0_TICKERS};
use core_domain::hash::{domain_hash, stable_payload_hash};
use core_domain::ids::CanonicalInstrumentId;
use core_domain::IngestSeq;
use market_data::{
    decode_activation, decode_generic, AssignedMeta, AuditHealth, ClockQuality,
    DurableActivationEnvelope, DurableGenericEnvelope, EventSourceMeta, FeedKey,
    RequiredFeedTrustRegistry, KIND_ACTIVATION, KIND_GENERIC, RAW_ENVELOPE_SCHEMA,
};
use opportunity_engine::{
    pipeline_domain_order_hash, BookStateFact, DerivedEventSequencer, FinalizedStageBatch,
    RootPipelineInput, VenueHealthFact,
};
use rusqlite::{Connection, OpenFlags};
use serde::Serialize;
use simulation::StructuralSimulationPolicy;
use storage::{
    deterministic_rollup_hash, DeterministicRollupHashInput, RawEventLog, RawEventLogReader,
    RawRecord,
};
use venue_api::ConnectionRole;

/// Wire payload used by monitor `--fixture` (and legacy bare frames).
pub const FIXTURE_ROOT_WIRE: &[u8] = b"fixture_root_v1";

/// Highest PRA1 / envelope schema_version this replay understands.
pub const MAX_SUPPORTED_RAW_SCHEMA: u16 = RAW_ENVELOPE_SCHEMA;

/// Default independent derived DB written by replay (does not touch `derived.db`).
pub const REPLAY_DERIVED_NAME: &str = "derived.replay.db";

/// Outcome of a successful full-record replay.
#[derive(Clone, Debug)]
pub struct ReplayReport {
    pub structural_config_hash: [u8; 32],
    pub evaluation_config_hash: [u8; 32],
    pub semantic_hash: [u8; 32],
    pub raw_last_valid_seq: u64,
    pub records_replayed: usize,
    pub batches: usize,
    pub stage_batch_counts: BTreeMap<u16, u64>,
    pub stage_event_counts: BTreeMap<u16, u64>,
    pub raw_integrity: RawIntegrityReport,
    pub terminal_trust: TerminalTrustReport,
    pub derived_path: Option<PathBuf>,
    /// Lifecycle opportunity IDs seen (hex), in first-seen order (for equality tests).
    pub lifecycle_opportunity_ids: Vec<String>,
}

/// Options controlling replay I/O.
#[derive(Clone, Debug)]
pub struct ReplayOptions {
    /// When true (default), write batches to `derived.replay.db` under data dir.
    pub write_derived: bool,
    /// Override derived path; when set, implies write_derived.
    pub derived_path: Option<PathBuf>,
    /// When true, also write `semantic_hash.hex` under the data dir.
    pub write_semantic_hex: bool,
}

/// Additional paths known by an acceptance or CLI caller.
///
/// These paths are inputs/outputs of the same replay operation and must be
/// included in the zero-write alias preflight.
#[derive(Clone, Copy, Debug, Default)]
pub struct ReplayPathPreflight<'a> {
    pub audit_db: Option<&'a Path>,
    pub manifest_override: Option<&'a Path>,
    pub acceptance_json: Option<&'a Path>,
}

#[derive(Clone, Debug)]
struct PathIdentity {
    canonical: PathBuf,
    comparison: PathBuf,
    lexical_comparison: PathBuf,
    exists: bool,
}

#[derive(Clone, Debug)]
struct ProtectedPath {
    label: String,
    identity: PathIdentity,
    allowed_output: Option<OutputKind>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OutputKind {
    Derived,
    Ephemeral,
    Semantic,
    Acceptance,
}

#[derive(Clone, Debug)]
struct OutputPath {
    label: String,
    kind: OutputKind,
    identity: PathIdentity,
}

impl Default for ReplayOptions {
    fn default() -> Self {
        Self {
            write_derived: true,
            derived_path: None,
            write_semantic_hex: true,
        }
    }
}

const SQLITE_SIDECAR_SUFFIXES: [&str; 3] = ["-wal", "-shm", "-journal"];

/// Prove that replay outputs cannot overwrite or mutate input evidence.
///
/// This function is intentionally read-only. Callers must run it before
/// opening [`RawEventLogReader`] (whose snapshot protocol touches a lock file),
/// creating an output parent, deleting a previous replay database, or writing
/// failure evidence.
pub fn preflight_replay_paths(
    data: &Path,
    opts: &ReplayOptions,
    additional: ReplayPathPreflight<'_>,
) -> Result<()> {
    preflight_replay_paths_inner(data, opts, additional).context("replay output path preflight")
}

fn preflight_replay_paths_inner(
    data: &Path,
    opts: &ReplayOptions,
    additional: ReplayPathPreflight<'_>,
) -> Result<()> {
    let raw_path = storage::paths::raw_dir(data);
    let raw_identity = path_identity(&raw_path)
        .with_context(|| format!("resolve raw subtree {}", raw_path.display()))?;
    let run_identity =
        path_identity(data).with_context(|| format!("resolve run directory {}", data.display()))?;

    let mut protected = Vec::new();
    add_protected_tree(&mut protected, "raw evidence", &raw_path)?;
    add_sqlite_protected_family(
        &mut protected,
        "live derived database",
        &data.join("derived.db"),
    )?;
    for (label, name) in [
        ("run manifest", "run_manifest.json"),
        ("structural config hash", "structural_config_hash.hex"),
        ("evaluation config hash", "evaluation_config_hash.hex"),
        ("NYSE calendar snapshot", NYSE_CALENDAR_SNAPSHOT_FILENAME),
        (
            "simulation policy snapshot",
            SIMULATION_POLICY_SNAPSHOT_FILENAME,
        ),
    ] {
        add_protected_path(&mut protected, label, &data.join(name), None)?;
    }

    let default_audit = storage::paths::transport_audit_db(data);
    add_sqlite_protected_family(&mut protected, "default audit database", &default_audit)?;
    if let Some(audit_db) = additional.audit_db {
        add_sqlite_protected_family(&mut protected, "selected audit database", audit_db)?;
    }
    if let Some(manifest_override) = additional.manifest_override {
        add_protected_path(&mut protected, "manifest override", manifest_override, None)?;
    }

    let semantic_path = data.join("semantic_hash.hex");
    add_protected_path(
        &mut protected,
        "reserved semantic output",
        &semantic_path,
        Some(OutputKind::Semantic),
    )?;
    let ephemeral_path = data.join(".replay_ephemeral.db");
    add_sqlite_reserved_family(
        &mut protected,
        "reserved ephemeral database",
        &ephemeral_path,
        OutputKind::Ephemeral,
    )?;

    let (sequencer_path, sequencer_kind, sequencer_label) =
        if opts.write_derived || opts.derived_path.is_some() {
            (
                opts.derived_path
                    .clone()
                    .unwrap_or_else(|| data.join(REPLAY_DERIVED_NAME)),
                OutputKind::Derived,
                "replay derived database",
            )
        } else {
            (
                ephemeral_path,
                OutputKind::Ephemeral,
                "ephemeral replay database",
            )
        };
    let mut outputs = Vec::new();
    add_sqlite_output_family(
        &mut outputs,
        sequencer_label,
        &sequencer_path,
        sequencer_kind,
    )?;
    if opts.write_semantic_hex {
        add_output_path(
            &mut outputs,
            "semantic hash",
            &semantic_path,
            OutputKind::Semantic,
        )?;
    }
    if let Some(acceptance_json) = additional.acceptance_json {
        add_output_path(
            &mut outputs,
            "acceptance JSON",
            acceptance_json,
            OutputKind::Acceptance,
        )?;
    }

    for output in &outputs {
        if identity_within(&run_identity, &output.identity)
            || same_path_identity(&output.identity, &run_identity)?
        {
            bail!(
                "{} {} is the run directory or one of its ancestors",
                output.label,
                output.identity.canonical.display()
            );
        }
        if identity_within(&output.identity, &raw_identity) {
            bail!(
                "{} {} is inside protected raw subtree {}",
                output.label,
                output.identity.canonical.display(),
                raw_identity.canonical.display()
            );
        }
        for input in &protected {
            if input.allowed_output == Some(output.kind) {
                continue;
            }
            if namespace_overlaps(&output.identity, &input.identity)
                || same_path_identity(&output.identity, &input.identity)?
            {
                bail!(
                    "{} {} overlaps protected {} {}",
                    output.label,
                    output.identity.canonical.display(),
                    input.label,
                    input.identity.canonical.display()
                );
            }
        }
    }

    for left_index in 0..outputs.len() {
        for right in &outputs[left_index + 1..] {
            let left = &outputs[left_index];
            if namespace_overlaps(&left.identity, &right.identity)
                || same_path_identity(&left.identity, &right.identity)?
            {
                bail!(
                    "{} {} overlaps {} {}",
                    left.label,
                    left.identity.canonical.display(),
                    right.label,
                    right.identity.canonical.display()
                );
            }
        }
    }
    Ok(())
}

fn add_protected_tree(protected: &mut Vec<ProtectedPath>, label: &str, root: &Path) -> Result<()> {
    add_protected_path(protected, label, root, None)?;
    match fs::symlink_metadata(root) {
        Ok(metadata) if metadata.file_type().is_symlink() => {
            bail!(
                "protected raw subtree root is a symlink: {}",
                root.display()
            )
        }
        Ok(metadata) if metadata.is_dir() => {}
        Ok(_) => bail!(
            "protected raw subtree is not a directory: {}",
            root.display()
        ),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error).with_context(|| format!("stat {}", root.display())),
    }

    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(&directory)
            .with_context(|| format!("read protected raw subtree {}", directory.display()))?
        {
            let entry = entry
                .with_context(|| format!("read entry in raw subtree {}", directory.display()))?;
            let path = entry.path();
            let file_type = entry
                .file_type()
                .with_context(|| format!("stat raw evidence {}", path.display()))?;
            if file_type.is_symlink() {
                bail!(
                    "protected raw subtree contains a symlink: {}",
                    path.display()
                );
            }
            add_protected_path(protected, label, &path, None)?;
            if file_type.is_dir() {
                pending.push(path);
            }
        }
    }
    Ok(())
}

fn add_sqlite_protected_family(
    protected: &mut Vec<ProtectedPath>,
    label: &str,
    database: &Path,
) -> Result<()> {
    reject_sqlite_uri(database)?;
    add_protected_path(protected, label, database, None)?;
    for sidecar in sqlite_sidecars(database) {
        add_protected_path(protected, label, &sidecar, None)?;
    }
    Ok(())
}

fn add_sqlite_reserved_family(
    protected: &mut Vec<ProtectedPath>,
    label: &str,
    database: &Path,
    allowed_output: OutputKind,
) -> Result<()> {
    reject_sqlite_uri(database)?;
    add_protected_path(protected, label, database, Some(allowed_output))?;
    for sidecar in sqlite_sidecars(database) {
        add_protected_path(protected, label, &sidecar, Some(allowed_output))?;
    }
    Ok(())
}

fn add_sqlite_output_family(
    outputs: &mut Vec<OutputPath>,
    label: &str,
    database: &Path,
    kind: OutputKind,
) -> Result<()> {
    reject_sqlite_uri(database)?;
    add_output_path(outputs, label, database, kind)?;
    for sidecar in sqlite_sidecars(database) {
        add_output_path(outputs, &format!("{label} sidecar"), &sidecar, kind)?;
    }
    Ok(())
}

fn sqlite_sidecars(database: &Path) -> Vec<PathBuf> {
    SQLITE_SIDECAR_SUFFIXES
        .iter()
        .map(|suffix| {
            let mut path = OsString::from(database.as_os_str());
            path.push(suffix);
            PathBuf::from(path)
        })
        .collect()
}

fn reject_sqlite_uri(database: &Path) -> Result<()> {
    let spelling = database.as_os_str().to_string_lossy();
    if spelling
        .get(..5)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("file:"))
    {
        bail!(
            "SQLite file: URI paths are not allowed at the replay evidence boundary: {}",
            database.display()
        );
    }
    Ok(())
}

fn add_protected_path(
    protected: &mut Vec<ProtectedPath>,
    label: &str,
    path: &Path,
    allowed_output: Option<OutputKind>,
) -> Result<()> {
    protected.push(ProtectedPath {
        label: label.to_string(),
        identity: path_identity(path)
            .with_context(|| format!("resolve protected {label} {}", path.display()))?,
        allowed_output,
    });
    Ok(())
}

fn add_output_path(
    outputs: &mut Vec<OutputPath>,
    label: &str,
    path: &Path,
    kind: OutputKind,
) -> Result<()> {
    outputs.push(OutputPath {
        label: label.to_string(),
        kind,
        identity: path_identity(path)
            .with_context(|| format!("resolve output {label} {}", path.display()))?,
    });
    Ok(())
}

#[cfg(windows)]
fn validate_platform_path_spelling(path: &Path) -> Result<()> {
    use std::os::windows::ffi::OsStrExt;
    use std::path::{Component, Prefix};

    fn has_ambiguous_suffix(component: &std::ffi::OsStr) -> bool {
        matches!(
            component.encode_wide().last(),
            Some(value) if value == u16::from(b'.') || value == u16::from(b' ')
        )
    }

    fn has_colon(component: &std::ffi::OsStr) -> bool {
        component
            .encode_wide()
            .any(|value| value == u16::from(b':'))
    }

    fn reject_prefix_alias(
        component: &std::ffi::OsStr,
        path: &Path,
        prefix_kind: &str,
    ) -> Result<()> {
        if has_colon(component) {
            bail!(
                "alternate data stream syntax in Windows {prefix_kind}: {}",
                path.display()
            );
        }
        if has_ambiguous_suffix(component) {
            bail!(
                "ambiguous trailing dot/space in Windows {prefix_kind}: {}",
                path.display()
            );
        }
        Ok(())
    }

    let mut components = path.components();
    if let Some(Component::Prefix(prefix)) = components.next() {
        match prefix.kind() {
            Prefix::VerbatimUNC(server, share) => {
                reject_prefix_alias(server, path, "verbatim UNC server")?;
                reject_prefix_alias(share, path, "verbatim UNC share")?;
            }
            Prefix::Verbatim(_) | Prefix::VerbatimDisk(_) => {}
            Prefix::UNC(server, share) => {
                reject_prefix_alias(server, path, "UNC server")?;
                reject_prefix_alias(share, path, "UNC share")?;
            }
            Prefix::DeviceNS(device) => {
                reject_prefix_alias(device, path, "device path")?;
            }
            Prefix::Disk(_) => {}
        }
    }

    for component in path.components() {
        if let Component::Normal(name) = component {
            // `:` selects an NTFS alternate stream even under `\\?\`; in
            // particular `file::$DATA` aliases the protected main stream.
            if has_colon(name) {
                bail!(
                    "alternate data stream syntax in Windows path component: {}",
                    path.display()
                );
            }
            // rusqlite/SQLite can still collapse a verbatim `db.` onto `db`,
            // so the full SQLite footprint requires one uniform rule here.
            if has_ambiguous_suffix(name) {
                bail!(
                    "ambiguous trailing dot/space component in Windows path: {}",
                    path.display()
                );
            }
        }
    }
    Ok(())
}

#[cfg(not(windows))]
fn validate_platform_path_spelling(_path: &Path) -> Result<()> {
    Ok(())
}

fn path_identity(path: &Path) -> Result<PathIdentity> {
    validate_platform_path_spelling(path)?;
    if path.as_os_str().is_empty() {
        bail!("empty path is not allowed");
    }
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .context("resolve current directory")?
            .join(path)
    };
    let lexical = lexical_normalize(&absolute);
    let mut existing_ancestor = absolute.clone();
    let mut missing_suffix = Vec::new();
    let canonical_ancestor = loop {
        match fs::symlink_metadata(&existing_ancestor) {
            Ok(_) => {
                break fs::canonicalize(&existing_ancestor).with_context(|| {
                    format!("canonicalize existing path {}", existing_ancestor.display())
                })?
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let component = existing_ancestor.file_name().ok_or_else(|| {
                    anyhow::anyhow!("cannot find existing ancestor for {}", lexical.display())
                })?;
                missing_suffix.push(component.to_os_string());
                if !existing_ancestor.pop() {
                    bail!("cannot find existing ancestor for {}", lexical.display());
                }
            }
            Err(error) => {
                return Err(error)
                    .with_context(|| format!("stat path {}", existing_ancestor.display()))
            }
        }
    };
    let mut canonical = canonical_ancestor;
    for component in missing_suffix.iter().rev() {
        canonical.push(component);
    }
    let canonical = lexical_normalize(&canonical);
    let exists = match fs::symlink_metadata(&absolute) {
        Ok(_) => true,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(error) => {
            return Err(error).with_context(|| format!("stat path {}", absolute.display()))
        }
    };
    Ok(PathIdentity {
        comparison: comparison_path(&canonical),
        lexical_comparison: comparison_path(&lexical),
        canonical,
        exists,
    })
}

fn lexical_normalize(path: &Path) -> PathBuf {
    use std::path::Component;

    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                normalized.pop();
            }
            Component::Prefix(_) | Component::RootDir | Component::Normal(_) => {
                normalized.push(component.as_os_str());
            }
        }
    }
    normalized
}

#[cfg(windows)]
fn comparison_path(path: &Path) -> PathBuf {
    PathBuf::from(path.to_string_lossy().replace('/', "\\").to_lowercase())
}

#[cfg(not(windows))]
fn comparison_path(path: &Path) -> PathBuf {
    path.to_path_buf()
}

fn identity_within(child: &PathIdentity, parent: &PathIdentity) -> bool {
    child.comparison.starts_with(&parent.comparison)
        || child
            .lexical_comparison
            .starts_with(&parent.lexical_comparison)
}

fn namespace_overlaps(left: &PathIdentity, right: &PathIdentity) -> bool {
    identity_within(left, right) || identity_within(right, left)
}

fn same_path_identity(left: &PathIdentity, right: &PathIdentity) -> Result<bool> {
    if left.comparison == right.comparison || left.lexical_comparison == right.lexical_comparison {
        return Ok(true);
    }
    if left.exists && right.exists {
        return same_file::is_same_file(&left.canonical, &right.canonical).with_context(|| {
            format!(
                "compare same-file identity {} and {}",
                left.canonical.display(),
                right.canonical.display()
            )
        });
    }
    Ok(false)
}

/// Versioned machine-readable acceptance evidence emitted by `perps-replay`.
pub const ACCEPTANCE_REPORT_SCHEMA_V1: &str = "perps_replay_acceptance_v1";

/// Explicit disaster-recovery wrapper; intentionally incompatible with v1-only consumers.
pub const RECOVERED_ACCEPTANCE_SCHEMA_V1: &str = "perps_replay_recovered_acceptance_v1";

#[derive(Clone, Debug)]
pub struct AcceptanceReportOptions {
    pub replay: ReplayOptions,
    pub audit_db: PathBuf,
}

#[derive(Debug)]
pub struct RecoveredIdentityProvenance {
    pub run_id: String,
    pub fee_version: String,
    pub structural_config_hash: String,
}

/// A hard acceptance-build failure classified before evidence serialization.
#[derive(Debug)]
pub struct AcceptanceBuildFailure {
    pub phase: &'static str,
    pub error: anyhow::Error,
    pub run_local_failure: Option<String>,
    pub override_path: Option<PathBuf>,
    pub override_blake3: Option<String>,
    pub recovered_identity: Option<Box<RecoveredIdentityProvenance>>,
}

impl AcceptanceBuildFailure {
    fn new(phase: &'static str, error: anyhow::Error) -> Self {
        Self {
            phase,
            error,
            run_local_failure: None,
            override_path: None,
            override_blake3: None,
            recovered_identity: None,
        }
    }

    fn with_override(
        mut self,
        run_local_failure: Option<String>,
        override_path: &Path,
        override_blake3: Option<String>,
    ) -> Self {
        self.run_local_failure = run_local_failure;
        self.override_path = Some(override_path.to_path_buf());
        self.override_blake3 = override_blake3;
        self
    }

    fn with_recovered_identity(mut self, recovery: &ManifestRecoveryReport) -> Self {
        self.recovered_identity = Some(Box::new(RecoveredIdentityProvenance {
            run_id: recovery.run_id.clone(),
            fee_version: recovery.fee_version.clone(),
            structural_config_hash: recovery.structural_config_hash.clone(),
        }));
        self
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct AcceptanceReport {
    pub schema_version: &'static str,
    pub raw: RawIntegrityReport,
    pub replay: AcceptanceReplayReport,
    pub terminal_trust: TerminalTrustReport,
    pub audit: AuditValidationReport,
}

#[derive(Clone, Debug, Serialize)]
pub struct ManifestRecoveryReport {
    pub override_path: String,
    pub override_blake3: String,
    pub run_local_failure: String,
    pub run_id: String,
    pub fee_version: String,
    pub structural_config_hash: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct RecoveredAcceptanceReport {
    pub schema_version: &'static str,
    pub recovery: ManifestRecoveryReport,
    pub acceptance: AcceptanceReport,
}

#[derive(Clone, Debug, Serialize)]
pub struct RawIntegrityReport {
    pub last_valid_seq: u64,
    pub records_replayed: usize,
    pub sequence_contiguous: bool,
    pub checksums_valid: bool,
    pub trailing_bytes: u64,
}

#[derive(Clone, Debug, Serialize)]
pub struct AcceptanceReplayReport {
    pub structural_config_hash: String,
    pub evaluation_config_hash: String,
    pub semantic_hash: String,
    pub batches: usize,
    pub stage_batch_counts: BTreeMap<u16, u64>,
    pub stage_event_counts: BTreeMap<u16, u64>,
    pub derived_path: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct TerminalTrustReport {
    pub required_ready: usize,
    pub required_total: usize,
    pub all_required_strict_usable: bool,
    pub audit_health: String,
    pub clock_quality: String,
    pub venues: Vec<VenueDiscoveryReport>,
    pub feeds: Vec<FeedTrustReport>,
    pub shadow_pairs: Vec<ShadowPairReport>,
}

#[derive(Clone, Debug, Serialize)]
pub struct VenueDiscoveryReport {
    pub venue: String,
    pub discovery_succeeded: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct FeedTrustReport {
    pub venue: String,
    pub instrument: String,
    pub role: String,
    pub generation: Option<u64>,
    pub websocket_connected: bool,
    pub subscription_ack: bool,
    pub first_snapshot: bool,
    pub continuity_healthy: bool,
    pub fresh: bool,
    pub strict_usable: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct ShadowPairReport {
    pub venue: String,
    pub instrument: String,
    pub matched: bool,
    pub primary_generation: Option<u64>,
    pub shadow_generation: Option<u64>,
    pub generation_safe: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct AuditValidationReport {
    pub db_path: String,
    pub rollups_total: u64,
    pub rollup_hash_mismatch: u64,
    pub rollup_hash_zero: u64,
    pub rollup_hash_invalid_length: u64,
    pub queue_blocked_observations: u64,
    pub queue_blocked_rollup_total: u64,
}

/// Return every fail-closed acceptance gate that is not satisfied.
///
/// The JSON report remains observational evidence. Callers decide exit status
/// from this single predicate after the evidence has been durably written.
pub fn acceptance_ineligibility_reasons(report: &AcceptanceReport) -> Vec<String> {
    const REQUIRED_STAGES: [u16; 5] = [30, 40, 50, 60, 70];
    const REQUIRED_VENUES: usize = 3;
    const REQUIRED_FEEDS: usize = 36;
    const REQUIRED_SHADOW_PAIRS: usize = 18;

    let mut failures = Vec::new();

    let replayed = u64::try_from(report.raw.records_replayed).ok();
    if !report.raw.sequence_contiguous {
        failures.push("raw.sequence_contiguous=false".into());
    }
    if !report.raw.checksums_valid {
        failures.push("raw.checksums_valid=false".into());
    }
    if report.raw.trailing_bytes != 0 {
        failures.push(format!("raw.trailing_bytes={}", report.raw.trailing_bytes));
    }
    if report.raw.last_valid_seq == 0 || replayed != Some(report.raw.last_valid_seq) {
        failures.push(format!(
            "raw.records_replayed={} last_valid_seq={}",
            report.raw.records_replayed, report.raw.last_valid_seq
        ));
    }

    for stage in REQUIRED_STAGES {
        let batches = report
            .replay
            .stage_batch_counts
            .get(&stage)
            .copied()
            .unwrap_or(0);
        let events = report
            .replay
            .stage_event_counts
            .get(&stage)
            .copied()
            .unwrap_or(0);
        if batches == 0 || events == 0 {
            failures.push(format!(
                "replay.stage={stage} batches={batches} events={events}"
            ));
        }
    }

    let expected_venues: BTreeSet<String> = CORE_VENUE_CODES
        .iter()
        .map(|venue| (*venue).to_string())
        .collect();
    if expected_venues.len() != REQUIRED_VENUES {
        failures.push(format!(
            "compiled venue universe={} expected={REQUIRED_VENUES}",
            expected_venues.len()
        ));
    }
    let mut observed_venues = BTreeSet::new();
    for venue in &report.terminal_trust.venues {
        if !observed_venues.insert(venue.venue.clone()) {
            failures.push(format!("terminal_trust duplicate venue={}", venue.venue));
        }
        if !expected_venues.contains(&venue.venue) {
            failures.push(format!("terminal_trust unexpected venue={}", venue.venue));
        }
        if !venue.discovery_succeeded {
            failures.push(format!(
                "terminal_trust discovery_succeeded=false venue={}",
                venue.venue
            ));
        }
    }
    if observed_venues != expected_venues {
        failures.push(format!(
            "terminal_trust venue matrix size={} expected={REQUIRED_VENUES}",
            observed_venues.len()
        ));
    }

    let expected_feed_keys: BTreeSet<String> = CORE_VENUE_CODES
        .iter()
        .flat_map(|venue| {
            M0_TICKERS.iter().flat_map(move |instrument| {
                ["Primary", "Shadow"]
                    .into_iter()
                    .map(move |role| format!("{venue}|{instrument}|{role}"))
            })
        })
        .collect();
    if expected_feed_keys.len() != REQUIRED_FEEDS {
        failures.push(format!(
            "compiled feed universe={} expected={REQUIRED_FEEDS}",
            expected_feed_keys.len()
        ));
    }
    let mut observed_feed_keys = BTreeSet::new();
    let mut feed_generations = BTreeMap::new();
    for feed in &report.terminal_trust.feeds {
        let key = format!("{}|{}|{}", feed.venue, feed.instrument, feed.role);
        if !observed_feed_keys.insert(key.clone()) {
            failures.push(format!("terminal_trust duplicate feed={key}"));
        }
        if !expected_feed_keys.contains(&key) {
            failures.push(format!("terminal_trust unexpected feed={key}"));
        }
        let generation = feed.generation.filter(|generation| *generation > 0);
        let lifecycle_green = feed.websocket_connected
            && feed.subscription_ack
            && feed.first_snapshot
            && feed.continuity_healthy
            && feed.fresh
            && feed.strict_usable;
        if generation.is_none() || !lifecycle_green {
            failures.push(format!(
                "terminal_trust feed not green={key} generation={:?}",
                feed.generation
            ));
        }
        if let Some(generation) = generation {
            feed_generations.insert(key, generation);
        }
    }
    if observed_feed_keys != expected_feed_keys {
        failures.push(format!(
            "terminal_trust feed matrix size={} expected={REQUIRED_FEEDS}",
            observed_feed_keys.len()
        ));
    }

    let expected_shadow_keys: BTreeSet<String> = CORE_VENUE_CODES
        .iter()
        .flat_map(|venue| {
            M0_TICKERS
                .iter()
                .map(move |instrument| format!("{venue}|{instrument}"))
        })
        .collect();
    if expected_shadow_keys.len() != REQUIRED_SHADOW_PAIRS {
        failures.push(format!(
            "compiled shadow universe={} expected={REQUIRED_SHADOW_PAIRS}",
            expected_shadow_keys.len()
        ));
    }
    let mut observed_shadow_keys = BTreeSet::new();
    for pair in &report.terminal_trust.shadow_pairs {
        let key = format!("{}|{}", pair.venue, pair.instrument);
        if !observed_shadow_keys.insert(key.clone()) {
            failures.push(format!("terminal_trust duplicate shadow={key}"));
        }
        if !expected_shadow_keys.contains(&key) {
            failures.push(format!("terminal_trust unexpected shadow={key}"));
        }
        let generations_match = match (pair.primary_generation, pair.shadow_generation) {
            (Some(primary), Some(shadow)) if primary > 0 && shadow > 0 => {
                feed_generations.get(&format!("{key}|Primary")) == Some(&primary)
                    && feed_generations.get(&format!("{key}|Shadow")) == Some(&shadow)
            }
            _ => false,
        };
        if !pair.matched || !pair.generation_safe || !generations_match {
            failures.push(format!(
                "terminal_trust shadow not green={key} matched={} generation_safe={} generations_match={generations_match}",
                pair.matched, pair.generation_safe
            ));
        }
    }
    if observed_shadow_keys != expected_shadow_keys {
        failures.push(format!(
            "terminal_trust shadow matrix size={} expected={REQUIRED_SHADOW_PAIRS}",
            observed_shadow_keys.len()
        ));
    }

    if report.terminal_trust.required_ready != REQUIRED_FEEDS
        || report.terminal_trust.required_total != REQUIRED_FEEDS
        || !report.terminal_trust.all_required_strict_usable
        || report.terminal_trust.audit_health != "Healthy"
        || report.terminal_trust.clock_quality != "Valid"
    {
        failures.push(format!(
            "terminal_trust aggregate ready={}/{} all={} audit={} clock={}",
            report.terminal_trust.required_ready,
            report.terminal_trust.required_total,
            report.terminal_trust.all_required_strict_usable,
            report.terminal_trust.audit_health,
            report.terminal_trust.clock_quality
        ));
    }

    if report.audit.rollups_total == 0
        || report.audit.rollup_hash_mismatch != 0
        || report.audit.rollup_hash_zero != 0
        || report.audit.rollup_hash_invalid_length != 0
        || report.audit.queue_blocked_observations != 0
        || report.audit.queue_blocked_rollup_total != 0
    {
        failures.push(format!(
            "audit rollups={} mismatch={} zero={} invalid_length={} queue_observations={} queue_rollups={}",
            report.audit.rollups_total,
            report.audit.rollup_hash_mismatch,
            report.audit.rollup_hash_zero,
            report.audit.rollup_hash_invalid_length,
            report.audit.queue_blocked_observations,
            report.audit.queue_blocked_rollup_total
        ));
    }

    failures
}

/// Fail closed on unsupported/zero schema with ingest_seq + schema version.
pub fn check_raw_schema(rec: &RawRecord) -> Result<()> {
    if rec.schema_version == 0 {
        bail!(
            "schema mismatch: raw ingest_seq={} has schema_version=0",
            rec.ingest_seq.0
        );
    }
    if rec.schema_version > MAX_SUPPORTED_RAW_SCHEMA {
        bail!(
            "schema mismatch: raw ingest_seq={} schema_version={} > max supported {}",
            rec.ingest_seq.0,
            rec.schema_version,
            MAX_SUPPORTED_RAW_SCHEMA
        );
    }
    Ok(())
}

/// Decode a single raw record into a pipeline root (semantic fields only).
///
/// Legacy helper used by tests and fixture_root construction. Live/replay market
/// path uses [`DerivedWorker`] as-of scopes instead.
///
/// - `fixture_root_v1` (bare or envelope wire) → full synthetic multi-venue scopes
///   matching monitor fixture reducers.
/// - Other generic/activation records → envelope-derived venue/book facts only
///   (no invented opportunity scopes).
/// - Wall/mono clocks are intentionally **not** folded into root hashes.
pub fn root_from_raw_record(
    rec: &RawRecord,
    structural_config_hash: [u8; 32],
) -> Result<RootPipelineInput> {
    root_from_raw_record_with_fixture_root(rec, structural_config_hash, false)
}

pub fn root_from_raw_record_with_fixture_root(
    rec: &RawRecord,
    structural_config_hash: [u8; 32],
    allow_fixture_root: bool,
) -> Result<RootPipelineInput> {
    check_raw_schema(rec)?;

    let seq = rec.ingest_seq.0;
    match rec.payload.first().copied() {
        Some(KIND_GENERIC) => {
            let env = decode_generic(&rec.payload).with_context(|| {
                format!("decode generic envelope at ingest_seq={seq} (schema mismatch/corrupt)")
            })?;
            root_from_generic(seq, structural_config_hash, &env, allow_fixture_root)
        }
        Some(KIND_ACTIVATION) => {
            let env = decode_activation(&rec.payload).with_context(|| {
                format!("decode activation envelope at ingest_seq={seq} (schema mismatch/corrupt)")
            })?;
            Ok(root_from_activation(seq, structural_config_hash, &env))
        }
        Some(other) if !rec.payload.is_empty() && is_likely_envelope_kind(other) => {
            bail!("schema mismatch: unknown envelope kind {other:#x} at ingest_seq={seq}");
        }
        _ => {
            // Bare / legacy payload (e.g. historical m0_smoke fixture_root_v1).
            let wire_hash = stable_payload_hash(&rec.payload);
            if allow_fixture_root && rec.payload == FIXTURE_ROOT_WIRE {
                return Ok(synthetic_root_input(seq, structural_config_hash, wire_hash));
            }
            Ok(minimal_semantic_root(
                seq,
                structural_config_hash,
                wire_hash,
                None,
                None,
            ))
        }
    }
}

fn is_likely_envelope_kind(b: u8) -> bool {
    // Reserved kind space: 0x01 generic, 0xA1 activation. Other high-bit / control
    // kinds should fail closed rather than be treated as bare wire.
    matches!(b, 0x01..=0x0F | 0xA0..=0xAF)
}

fn root_from_generic(
    seq: u64,
    structural_config_hash: [u8; 32],
    env: &DurableGenericEnvelope,
    allow_fixture_root: bool,
) -> Result<RootPipelineInput> {
    let wire_hash = stable_payload_hash(&env.wire_payload);
    if allow_fixture_root && env.wire_payload == FIXTURE_ROOT_WIRE {
        return Ok(synthetic_root_input(seq, structural_config_hash, wire_hash));
    }
    Ok(minimal_semantic_root(
        seq,
        structural_config_hash,
        wire_hash,
        Some(&env.source),
        Some(env.wire_payload.as_slice()),
    ))
}

fn root_from_activation(
    seq: u64,
    structural_config_hash: [u8; 32],
    env: &DurableActivationEnvelope,
) -> RootPipelineInput {
    // Activation: fold request_id + payload into segment hash; no invented scopes.
    let segment = domain_hash(&[b"activation_root_v1", &env.request_id, &env.payload]);
    let mut input = RootPipelineInput::new(seq);
    input.structural_config_hash = structural_config_hash;
    input.root_raw_segment_hash = segment;
    // Embed digest in stage-10 payload so request/payload mutations affect semantic hash
    // (checkpoint root_raw_segment_hash alone is not folded into pipeline_domain_order_hash).
    let tag = short_hex(&segment);
    input.venues.push(VenueHealthFact {
        venue_code: format!("activation:{tag}"),
        adapter_health: "Connected".into(),
        fx_healthy: true,
        clock_skew_ms: 0,
        storage_writable: true,
    });
    input
}

/// Non-fixture root: venue/book facts from source identity only — never invents
/// opportunity scopes from empty/missing market content.
fn minimal_semantic_root(
    seq: u64,
    structural_config_hash: [u8; 32],
    root_raw_segment_hash: [u8; 32],
    source: Option<&EventSourceMeta>,
    wire: Option<&[u8]>,
) -> RootPipelineInput {
    let mut input = RootPipelineInput::new(seq);
    input.structural_config_hash = structural_config_hash;
    // Mix stream/kind tags into segment hash so payload-equal-but-source-different
    // and pure wire mutations are both visible at the checkpoint layer.
    let segment = match source {
        Some(s) => domain_hash(&[
            b"raw_semantic_v1",
            &root_raw_segment_hash,
            s.venue.as_bytes(),
            s.instrument.as_bytes(),
            s.stream.as_bytes(),
            s.venue_cursor.as_bytes(),
            &s.adapter_schema_version.to_le_bytes(),
            wire.unwrap_or(b""),
        ]),
        None => match wire {
            Some(w) => domain_hash(&[b"raw_semantic_v1", &root_raw_segment_hash, w]),
            None => root_raw_segment_hash,
        },
    };
    input.root_raw_segment_hash = segment;

    // Always emit a wire-digest observation fact so pure payload mutations change
    // domain event hashes (pipeline_domain_order_hash only folds event payloads).
    let wire_tag = short_hex(&segment);
    let stream_label = source
        .map(|s| {
            if s.stream.is_empty() {
                "raw".to_string()
            } else {
                s.stream.clone()
            }
        })
        .unwrap_or_else(|| "raw".into());
    input.venues.push(VenueHealthFact {
        venue_code: format!("raw_obs:{wire_tag}"),
        adapter_health: stream_label,
        fx_healthy: true,
        clock_skew_ms: 0,
        storage_writable: true,
    });

    if let Some(s) = source {
        if !s.venue.is_empty() {
            let health = adapter_health_for_stream(&s.stream);
            input.venues.push(VenueHealthFact {
                venue_code: s.venue.clone(),
                adapter_health: health,
                fx_healthy: s.stream != "fx_unhealthy",
                clock_skew_ms: 0,
                storage_writable: true,
            });
        }
        if is_book_stream(&s.stream) && !s.instrument.is_empty() && !s.venue.is_empty() {
            let instrument = CanonicalInstrumentId::from_str(&s.instrument);
            let cursor = parse_cursor_u64(&s.venue_cursor).unwrap_or(1);
            input.books.push(BookStateFact {
                instrument,
                venue_code: s.venue.clone(),
                book_generation: 1,
                local_version: cursor,
                health: "Healthy".into(),
                cursor,
                has_gap: false,
                is_rebuild: s.stream.contains("rebuild"),
                bid_levels: 1,
                ask_levels: 1,
                best_bid_usd: None,
                best_ask_usd: None,
            });
        }
        // scopes intentionally empty — no synthetic opportunity inventing
    }
    input
}

fn short_hex(bytes: &[u8; 32]) -> String {
    hex::encode(&bytes[..8])
}

fn adapter_health_for_stream(stream: &str) -> String {
    match stream {
        "timer" | "heartbeat" => "Connected".into(),
        "fx" | "reference_fx" => "Connected".into(),
        "health_degraded" => "Degraded".into(),
        s if s.starts_with("book") => "Connected".into(),
        _ => "Connected".into(),
    }
}

fn is_book_stream(stream: &str) -> bool {
    stream.starts_with("book") || stream == "l2" || stream == "orderbook"
}

fn parse_cursor_u64(s: &str) -> Option<u64> {
    if s.is_empty() {
        return None;
    }
    s.parse().ok()
}

/// Load all valid raw records in ingest order (fail closed on scan errors).
pub fn load_all_records(raw: &RawEventLogReader) -> Result<Vec<RawRecord>> {
    let mut out = Vec::new();
    for item in raw.scan_from(IngestSeq(1)) {
        let rec = item.context("scan raw record")?;
        if !rec.checksum_ok {
            bail!("raw checksum failure at ingest_seq={}", rec.ingest_seq.0);
        }
        out.push(rec);
    }
    Ok(out)
}

/// Load structural config hash from run directory (hex file or manifest).
pub fn load_structural_config_hash(data: &Path) -> Result<[u8; 32]> {
    let hex_path = data.join("structural_config_hash.hex");
    if hex_path.is_file() {
        let s = std::fs::read_to_string(&hex_path)?.trim().to_string();
        return decode_hash32(&s).context("structural_config_hash.hex");
    }
    let man_path = data.join("run_manifest.json");
    if man_path.is_file() {
        let v: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&man_path)?).context("run_manifest")?;
        if let Some(h) = v.get("structural_config_hash").and_then(|x| x.as_str()) {
            return decode_hash32(h).context("run_manifest structural_config_hash");
        }
    }
    // Pure synthetic / test path: zero config hash (still deterministic).
    Ok([0u8; 32])
}

/// Load and verify the exact calendar snapshot pinned by a run manifest.
pub fn load_pinned_nyse_calendar(
    data: &Path,
    manifest: &MonitorRunManifest,
    allow_fixture_fallback: bool,
) -> Result<reporting::NyseCalendar> {
    let fields_absent = manifest.nyse_calendar_snapshot_filename.trim().is_empty()
        && manifest.nyse_calendar_version.trim().is_empty()
        && manifest.nyse_calendar_content_hash.trim().is_empty();
    if allow_fixture_fallback && fields_absent {
        return reporting::parse_nyse_calendar_json(include_str!(
            "../../../config/calendars/nyse_2026.json"
        ))
        .context("validate bundled fixture NYSE calendar");
    }
    if manifest.nyse_calendar_snapshot_filename != NYSE_CALENDAR_SNAPSHOT_FILENAME {
        bail!(
            "NYSE calendar snapshot filename mismatch in manifest: expected {}, got {:?}",
            NYSE_CALENDAR_SNAPSHOT_FILENAME,
            manifest.nyse_calendar_snapshot_filename
        );
    }
    if manifest.nyse_calendar_version.trim().is_empty()
        || manifest.nyse_calendar_content_hash.trim().is_empty()
    {
        bail!("NYSE calendar version/hash required in production manifest");
    }
    let path = data.join(NYSE_CALENDAR_SNAPSHOT_FILENAME);
    let body = std::fs::read_to_string(&path)
        .with_context(|| format!("read pinned NYSE calendar snapshot {}", path.display()))?;
    let calendar = reporting::parse_nyse_calendar_json(&body)
        .with_context(|| format!("validate pinned NYSE calendar snapshot {}", path.display()))?;
    if calendar.file.content_hash == "PLACEHOLDER" {
        bail!("production NYSE calendar snapshot content_hash must not be PLACEHOLDER");
    }
    if calendar.file.calendar_version != manifest.nyse_calendar_version {
        bail!(
            "NYSE calendar snapshot version mismatch with manifest: body={} manifest={}",
            calendar.file.calendar_version,
            manifest.nyse_calendar_version
        );
    }
    let manifest_hash = decode_hash32(&manifest.nyse_calendar_content_hash)
        .context("production manifest NYSE calendar content hash")?;
    let computed_hash = decode_hash32(&calendar.computed_content_hash)
        .context("computed NYSE calendar content hash")?;
    if manifest_hash != computed_hash {
        bail!(
            "NYSE calendar snapshot hash mismatch with manifest: body={} manifest={}",
            calendar.computed_content_hash,
            manifest.nyse_calendar_content_hash
        );
    }
    Ok(calendar)
}

/// Load the exact simulation snapshot pinned by a production run manifest.
///
/// The semantic hash is independent from the enclosing structural config hash.
/// Replay also rejects snapshots that this binary no longer supports exactly.
pub fn load_pinned_simulation_policy(
    data: &Path,
    manifest: &MonitorRunManifest,
) -> Result<StructuralSimulationPolicy> {
    if manifest.simulation_policy_snapshot_filename != SIMULATION_POLICY_SNAPSHOT_FILENAME {
        bail!(
            "simulation policy snapshot filename mismatch in manifest: expected {}, got {:?}",
            SIMULATION_POLICY_SNAPSHOT_FILENAME,
            manifest.simulation_policy_snapshot_filename
        );
    }
    if manifest.simulation_policy_hash.trim().is_empty() {
        bail!("simulation_policy_hash required in production manifest");
    }

    let path = data.join(SIMULATION_POLICY_SNAPSHOT_FILENAME);
    let body = std::fs::read(&path)
        .with_context(|| format!("read pinned simulation policy snapshot {}", path.display()))?;
    let text = std::str::from_utf8(&body).with_context(|| {
        format!(
            "simulation policy snapshot is not UTF-8: {}",
            path.display()
        )
    })?;
    let policy = StructuralSimulationPolicy::parse_toml(text)
        .map_err(anyhow::Error::msg)
        .with_context(|| {
            format!(
                "validate pinned simulation policy snapshot {}",
                path.display()
            )
        })?;
    let manifest_hash = decode_hash32(&manifest.simulation_policy_hash)
        .context("production manifest simulation_policy_hash")?;
    let computed_hash = policy.policy_hash();
    if manifest_hash != computed_hash {
        bail!(
            "simulation_policy_hash mismatch with snapshot: body={} manifest={}",
            hex::encode(computed_hash),
            manifest.simulation_policy_hash
        );
    }
    validate_runtime_simulation_policy(&policy).map_err(|error| {
        anyhow::anyhow!(
            "unsupported pinned production simulation policy (exact match required): {error}"
        )
    })?;
    Ok(policy)
}

fn load_production_state_identity(
    data: &Path,
    manifest: &MonitorRunManifest,
) -> Result<([u8; 32], String, String)> {
    if manifest.run_id.trim().is_empty() {
        bail!("run_manifest run_id required for production replay StateId");
    }
    if manifest.fee_version.trim().is_empty() {
        bail!("run_manifest fee_version required for production replay StateId");
    }
    let manifest_hash = decode_hash32(manifest.structural_config_hash.trim())
        .context("run_manifest structural_config_hash")?;
    let hash_path = data.join("structural_config_hash.hex");
    if hash_path.is_file() {
        let file_hash = decode_hash32(
            std::fs::read_to_string(&hash_path)
                .with_context(|| format!("read {}", hash_path.display()))?
                .trim(),
        )
        .context("structural_config_hash.hex")?;
        if file_hash != manifest_hash {
            bail!(
                "structural_config_hash mismatch between run_manifest.json and structural_config_hash.hex"
            );
        }
    }
    Ok((
        manifest_hash,
        manifest.run_id.clone(),
        manifest.fee_version.clone(),
    ))
}
/// Load evaluation config hash from run directory (hex file or zeros).
pub fn load_evaluation_config_hash(data: &Path) -> Result<[u8; 32]> {
    let hex_path = data.join("evaluation_config_hash.hex");
    if hex_path.is_file() {
        let s = std::fs::read_to_string(&hex_path)?.trim().to_string();
        return decode_hash32(&s).context("evaluation_config_hash.hex");
    }
    Ok([0u8; 32])
}

/// Extract only the semantic wire payload from a generic or activation envelope.
///
/// Production bare records are rejected. This helper discards [`AssignedMeta`]
/// and therefore must not drive replay; use [`assigned_wire_from_record`] when
/// durable ingress-assigned clocks are required.
pub fn wire_payload_from_record(rec: &RawRecord) -> Result<Vec<u8>> {
    assigned_wire_from_record(rec, false).map(|assigned| assigned.wire_payload)
}

/// Replay-ready semantic wire plus the original durable ingress-assigned metadata.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AssignedWireRecord {
    pub meta: AssignedMeta,
    pub wire_payload: Vec<u8>,
}

/// Recover assigned metadata and semantic wire from a durable raw record.
pub fn assigned_wire_from_record(
    rec: &RawRecord,
    allow_bare_fixture: bool,
) -> Result<AssignedWireRecord> {
    check_raw_schema(rec)?;
    let seq = rec.ingest_seq.0;
    let (wall, mono, wire) = match rec.payload.first().copied() {
        Some(KIND_GENERIC) => {
            let env = decode_generic(&rec.payload).with_context(|| {
                format!("decode generic envelope at ingest_seq={seq} (schema mismatch/corrupt)")
            })?;
            (
                env.receive_wall_time_utc_ns,
                env.receive_monotonic_ns,
                env.wire_payload,
            )
        }
        Some(KIND_ACTIVATION) => {
            let env = decode_activation(&rec.payload).with_context(|| {
                format!("decode activation envelope at ingest_seq={seq} (schema mismatch/corrupt)")
            })?;
            (
                env.receive_wall_time_utc_ns,
                env.receive_monotonic_ns,
                env.payload,
            )
        }
        Some(other) if !rec.payload.is_empty() && is_likely_envelope_kind(other) => {
            bail!("schema mismatch: unknown envelope kind {other:#x} at ingest_seq={seq}");
        }
        _ if allow_bare_fixture && rec.payload.as_slice() == FIXTURE_ROOT_WIRE => {
            (0, 0, rec.payload.clone())
        }
        _ => bail!(
            "bare raw record rejected at ingest_seq={seq}; only the explicit fixture root is allowed"
        ),
    };
    Ok(AssignedWireRecord {
        meta: AssignedMeta {
            ingest_seq: rec.ingest_seq,
            receive_wall_time_utc_ns: wall,
            receive_monotonic_ns: mono,
        },
        wire_payload: wire,
    })
}

/// Process one raw record through the shared DerivedWorker (live-equivalent).
pub fn replay_record(
    worker: &mut DerivedWorker,
    rec: &RawRecord,
    structural_config_hash: [u8; 32],
    allow_fixture_root: bool,
) -> Result<Vec<FinalizedStageBatch>> {
    let assigned = assigned_wire_from_record(rec, allow_fixture_root)?;
    let seq = rec.ingest_seq.0;

    // Explicit fixture mode: synthetic root scope construction is isolated here.
    if allow_fixture_root && assigned.wire_payload.as_slice() == FIXTURE_ROOT_WIRE {
        let wire_hash = stable_payload_hash(&assigned.wire_payload);
        let input = synthetic_root_input(seq, structural_config_hash, wire_hash);
        return worker.process_input(&input);
    }

    worker
        .on_assigned(assigned.meta, &assigned.wire_payload)
        .with_context(|| format!("replay on_assigned ingest_seq={seq}"))
}

struct ReplayIdentity {
    cfg_hash: [u8; 32],
    run_id: String,
    fee_version: String,
}

struct ProductionReplayMode {
    calendar: reporting::NyseCalendar,
    simulation_policy: StructuralSimulationPolicy,
}

enum ReplayMode {
    Production(Box<ProductionReplayMode>),
    Fixture,
}

/// Full-record replay: every valid raw record → one StatefulDerivedEngine via DerivedWorker.
///
/// # Empty log policy
/// Returns an error when the raw log has no valid records. Does **not** invent a
/// synthetic opportunity root that pretends market data existed.
///
/// # Scope policy
/// Book and trust-decision records drive as-of scopes; no synthetic prices or
/// empty fallback scopes are invented for missing books.
pub fn replay_data_dir(data: &Path, opts: &ReplayOptions) -> Result<ReplayReport> {
    preflight_replay_paths(data, opts, ReplayPathPreflight::default())?;
    let manifest = load_run_manifest(data)
        .with_context(|| format!("load run_manifest from {}", data.display()))?
        .context("run_manifest.json required for production replay")?;
    let (identity, mode) = production_replay_parts(data, &manifest)?;
    replay_data_dir_with_identity(data, opts, identity, mode)
}

fn production_replay_parts(
    data: &Path,
    manifest: &MonitorRunManifest,
) -> Result<(ReplayIdentity, ReplayMode)> {
    let calendar = load_pinned_nyse_calendar(data, manifest, false)?;
    let simulation_policy = load_pinned_simulation_policy(data, manifest)?;
    let (cfg_hash, run_id, fee_version) = load_production_state_identity(data, manifest)?;
    Ok((
        ReplayIdentity {
            cfg_hash,
            run_id,
            fee_version,
        },
        ReplayMode::Production(Box::new(ProductionReplayMode {
            calendar,
            simulation_policy,
        })),
    ))
}

/// Explicit synthetic/legacy fixture replay. This is intentionally separate from
/// production replay and is never used by the CLI or acceptance path.
pub fn replay_fixture_data_dir(
    data: &Path,
    opts: &ReplayOptions,
    run_id: &str,
    fee_version: &str,
) -> Result<ReplayReport> {
    if run_id.trim().is_empty() || fee_version.trim().is_empty() {
        bail!("explicit fixture replay requires non-empty run_id and fee_version");
    }
    preflight_replay_paths(data, opts, ReplayPathPreflight::default())?;
    let cfg_hash = load_structural_config_hash(data)?;
    replay_data_dir_with_identity(
        data,
        opts,
        ReplayIdentity {
            cfg_hash,
            run_id: run_id.to_string(),
            fee_version: fee_version.to_string(),
        },
        ReplayMode::Fixture,
    )
}

fn replay_data_dir_with_identity(
    data: &Path,
    opts: &ReplayOptions,
    identity: ReplayIdentity,
    mode: ReplayMode,
) -> Result<ReplayReport> {
    let ReplayIdentity {
        cfg_hash,
        run_id,
        fee_version,
    } = identity;
    let allow_fixture_root = matches!(&mode, ReplayMode::Fixture);
    if !data.is_dir() {
        bail!("data directory does not exist: {}", data.display());
    }

    let eval_hash = load_evaluation_config_hash(data)?;
    let raw = RawEventLog::open_reader(data).context("open RawEventLog reader")?;
    let last = raw.last_valid_seq();
    let records = load_all_records(&raw)?;
    let raw_integrity = raw_integrity_report(data, &records, last.0)?;

    if records.is_empty() || last.0 == 0 {
        bail!(
            "empty raw log: refusing synthetic opportunity root (V7 policy); \
             data={} last_valid_seq={}",
            data.display(),
            last.0
        );
    }

    // Independent derived path — never open original derived.db for write.
    let (derived_path, ephemeral) = if opts.write_derived || opts.derived_path.is_some() {
        let path = opts
            .derived_path
            .clone()
            .unwrap_or_else(|| data.join(REPLAY_DERIVED_NAME));
        if path.exists() {
            std::fs::remove_file(&path)
                .with_context(|| format!("remove prior replay derived {}", path.display()))?;
        }
        (path, false)
    } else {
        // Memory-ish rebuild still needs a sequencer store; use ephemeral path.
        let path = data.join(".replay_ephemeral.db");
        if path.exists() {
            let _ = std::fs::remove_file(&path);
        }
        (path, true)
    };

    let sequencer = DerivedEventSequencer::open(&derived_path)
        .context("open DerivedEventSequencer (replay)")?;
    let mut worker = match mode {
        ReplayMode::Production(production) => {
            let ProductionReplayMode {
                calendar,
                simulation_policy,
            } = *production;
            DerivedWorker::new_with_calendar(
                sequencer,
                run_id,
                fee_version,
                cfg_hash,
                eval_hash,
                calendar,
                simulation_policy,
            )
        }
        ReplayMode::Fixture => {
            DerivedWorker::new_fixture(sequencer, run_id, fee_version, cfg_hash, eval_hash)
        }
    };

    let mut all_batches: Vec<FinalizedStageBatch> = Vec::new();
    let mut roots = 0usize;
    for rec in &records {
        let batches = replay_record(&mut worker, rec, cfg_hash, allow_fixture_root)?;
        all_batches.extend(batches);
        roots += 1;
    }

    let lifecycle_opportunity_ids = collect_lifecycle_ids(&all_batches);
    let semantic = pipeline_domain_order_hash(&all_batches);
    let mut stage_batch_counts = BTreeMap::new();
    let mut stage_event_counts = BTreeMap::new();
    for batch in &all_batches {
        *stage_batch_counts.entry(batch.stage_code).or_insert(0) += 1;
        *stage_event_counts.entry(batch.stage_code).or_insert(0) += batch.events.len() as u64;
    }
    let terminal_trust = terminal_trust_report(worker.trust_registry());
    if opts.write_semantic_hex {
        std::fs::write(
            data.join("semantic_hash.hex"),
            format!("{}\n", hex::encode(semantic)),
        )
        .context("write semantic_hash.hex")?;
    }

    let report_path = if ephemeral {
        let _ = std::fs::remove_file(&derived_path);
        None
    } else {
        Some(derived_path)
    };

    Ok(ReplayReport {
        structural_config_hash: cfg_hash,
        evaluation_config_hash: eval_hash,
        semantic_hash: semantic,
        raw_last_valid_seq: last.0,
        records_replayed: roots,
        batches: all_batches.len(),
        stage_batch_counts,
        stage_event_counts,
        raw_integrity,
        terminal_trust,
        derived_path: report_path,
        lifecycle_opportunity_ids,
    })
}

/// Replay raw data and validate the exact terminal trust and audit evidence.
pub fn build_acceptance_report(
    data: &Path,
    opts: &AcceptanceReportOptions,
) -> Result<AcceptanceReport> {
    preflight_replay_paths(
        data,
        &opts.replay,
        ReplayPathPreflight {
            audit_db: Some(&opts.audit_db),
            ..ReplayPathPreflight::default()
        },
    )?;
    let replay = replay_data_dir(data, &opts.replay)?;
    let audit = validate_audit_db(&opts.audit_db)?;
    Ok(acceptance_report_from(replay, audit))
}

/// Build acceptance while retaining the failing phase for durable CLI evidence.
pub fn build_acceptance_report_phased(
    data: &Path,
    opts: &AcceptanceReportOptions,
) -> std::result::Result<AcceptanceReport, AcceptanceBuildFailure> {
    preflight_replay_paths(
        data,
        &opts.replay,
        ReplayPathPreflight {
            audit_db: Some(&opts.audit_db),
            ..ReplayPathPreflight::default()
        },
    )
    .map_err(|error| AcceptanceBuildFailure::new("preflight", error))?;
    let manifest = load_run_manifest(data)
        .with_context(|| {
            format!(
                "parse run-local manifest {}",
                data.join("run_manifest.json").display()
            )
        })
        .and_then(|manifest| manifest.context("run_manifest.json required for production replay"))
        .map_err(|error| AcceptanceBuildFailure::new("manifest", error))?;
    let (identity, mode) = production_replay_parts(data, &manifest)
        .map_err(|error| AcceptanceBuildFailure::new("manifest", error))?;
    let replay = replay_data_dir_with_identity(data, &opts.replay, identity, mode)
        .map_err(|error| AcceptanceBuildFailure::new("replay", error))?;
    let audit = validate_audit_db(&opts.audit_db)
        .map_err(|error| AcceptanceBuildFailure::new("audit", error))?;
    Ok(acceptance_report_from(replay, audit))
}

/// Build an explicitly recovered acceptance wrapper from a complete operator manifest.
pub fn build_recovered_acceptance_report(
    data: &Path,
    opts: &AcceptanceReportOptions,
    manifest_override: &Path,
) -> std::result::Result<RecoveredAcceptanceReport, AcceptanceBuildFailure> {
    preflight_replay_paths(
        data,
        &opts.replay,
        ReplayPathPreflight {
            audit_db: Some(&opts.audit_db),
            manifest_override: Some(manifest_override),
            acceptance_json: None,
        },
    )
    .map_err(|error| AcceptanceBuildFailure::new("preflight", error))?;
    let local_path = data.join("run_manifest.json");
    let run_local_failure = match std::fs::read(&local_path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            format!("run-local manifest missing: {}", local_path.display())
        }
        Err(error) => {
            return Err(AcceptanceBuildFailure::new(
                "manifest",
                anyhow::Error::new(error)
                    .context(format!("read run-local manifest {}", local_path.display())),
            )
            .with_override(None, manifest_override, None));
        }
        Ok(bytes) => match serde_json::from_slice::<MonitorRunManifest>(&bytes) {
            Ok(_) => {
                return Err(AcceptanceBuildFailure::new(
                    "manifest",
                    anyhow::anyhow!(
                        "valid run-local manifest {} refuses --manifest-override",
                        local_path.display()
                    ),
                )
                .with_override(None, manifest_override, None));
            }
            Err(error) => {
                format!("parse run-local manifest {}: {error}", local_path.display())
            }
        },
    };

    let override_bytes = std::fs::read(manifest_override).map_err(|error| {
        AcceptanceBuildFailure::new(
            "manifest",
            anyhow::Error::new(error).context(format!(
                "read manifest override {}",
                manifest_override.display()
            )),
        )
        .with_override(Some(run_local_failure.clone()), manifest_override, None)
    })?;
    let override_blake3 = blake3::hash(&override_bytes).to_hex().to_string();
    let manifest =
        serde_json::from_slice::<MonitorRunManifest>(&override_bytes).map_err(|error| {
            AcceptanceBuildFailure::new(
                "manifest",
                anyhow::Error::new(error).context(format!(
                    "parse complete manifest override {}",
                    manifest_override.display()
                )),
            )
            .with_override(
                Some(run_local_failure.clone()),
                manifest_override,
                Some(override_blake3.clone()),
            )
        })?;
    let (identity, mode) = production_replay_parts(data, &manifest).map_err(|error| {
        AcceptanceBuildFailure::new("manifest", error).with_override(
            Some(run_local_failure.clone()),
            manifest_override,
            Some(override_blake3.clone()),
        )
    })?;
    let recovery = ManifestRecoveryReport {
        override_path: manifest_override.display().to_string(),
        override_blake3: override_blake3.clone(),
        run_local_failure: run_local_failure.clone(),
        run_id: identity.run_id.clone(),
        fee_version: identity.fee_version.clone(),
        structural_config_hash: hex::encode(identity.cfg_hash),
    };
    let replay =
        replay_data_dir_with_identity(data, &opts.replay, identity, mode).map_err(|error| {
            AcceptanceBuildFailure::new("replay", error)
                .with_override(
                    Some(run_local_failure.clone()),
                    manifest_override,
                    Some(override_blake3.clone()),
                )
                .with_recovered_identity(&recovery)
        })?;
    let audit = validate_audit_db(&opts.audit_db).map_err(|error| {
        AcceptanceBuildFailure::new("audit", error)
            .with_override(
                Some(run_local_failure),
                manifest_override,
                Some(override_blake3),
            )
            .with_recovered_identity(&recovery)
    })?;
    Ok(RecoveredAcceptanceReport {
        schema_version: RECOVERED_ACCEPTANCE_SCHEMA_V1,
        recovery,
        acceptance: acceptance_report_from(replay, audit),
    })
}

fn acceptance_report_from(replay: ReplayReport, audit: AuditValidationReport) -> AcceptanceReport {
    AcceptanceReport {
        schema_version: ACCEPTANCE_REPORT_SCHEMA_V1,
        raw: replay.raw_integrity.clone(),
        replay: AcceptanceReplayReport {
            structural_config_hash: hex::encode(replay.structural_config_hash),
            evaluation_config_hash: hex::encode(replay.evaluation_config_hash),
            semantic_hash: hex::encode(replay.semantic_hash),
            batches: replay.batches,
            stage_batch_counts: replay.stage_batch_counts.clone(),
            stage_event_counts: replay.stage_event_counts.clone(),
            derived_path: replay
                .derived_path
                .as_ref()
                .map(|path| path.display().to_string()),
        },
        terminal_trust: replay.terminal_trust,
        audit,
    }
}

fn raw_integrity_report(
    data: &Path,
    records: &[RawRecord],
    last_valid_seq: u64,
) -> Result<RawIntegrityReport> {
    const FRAME_OVERHEAD_BYTES: u64 = 4 + 2 + 8 + 4 + 32;
    let segment = storage::paths::active_segment_path(data);
    let segment_len = std::fs::metadata(&segment)
        .with_context(|| format!("stat raw segment {}", segment.display()))?
        .len();
    let complete_frame_bytes = records.iter().try_fold(0_u64, |total, record| {
        let payload_len = u64::try_from(record.payload.len()).context("raw payload length")?;
        total
            .checked_add(FRAME_OVERHEAD_BYTES)
            .and_then(|value| value.checked_add(payload_len))
            .context("raw frame byte count overflow")
    })?;
    let sequence_contiguous = records
        .iter()
        .enumerate()
        .all(|(index, record)| record.ingest_seq.0 == index as u64 + 1);
    let trailing_bytes = segment_len.saturating_sub(complete_frame_bytes);
    Ok(RawIntegrityReport {
        last_valid_seq,
        records_replayed: records.len(),
        sequence_contiguous,
        checksums_valid: records.iter().all(|record| record.checksum_ok) && trailing_bytes == 0,
        trailing_bytes,
    })
}

fn terminal_trust_report(registry: &RequiredFeedTrustRegistry) -> TerminalTrustReport {
    let venues = CORE_VENUE_CODES
        .iter()
        .map(|venue| VenueDiscoveryReport {
            venue: (*venue).into(),
            discovery_succeeded: registry.venue_discovered(venue).unwrap_or(false),
        })
        .collect();
    let mut feeds = Vec::with_capacity(CORE_VENUE_CODES.len() * M0_TICKERS.len() * 2);
    let mut shadow_pairs = Vec::with_capacity(CORE_VENUE_CODES.len() * M0_TICKERS.len());
    for venue in CORE_VENUE_CODES {
        for instrument in M0_TICKERS {
            for role in [ConnectionRole::Primary, ConnectionRole::Shadow] {
                let key = FeedKey::new(venue, instrument, role);
                let state = registry.feed_lifecycle(&key);
                feeds.push(FeedTrustReport {
                    venue: venue.into(),
                    instrument: instrument.into(),
                    role: role_label(role).into(),
                    generation: state.map(|item| item.generation),
                    websocket_connected: state
                        .map(|item| item.trust.websocket_connected)
                        .unwrap_or(false),
                    subscription_ack: state
                        .map(|item| item.trust.subscription_ack)
                        .unwrap_or(false),
                    first_snapshot: state.map(|item| item.trust.first_snapshot).unwrap_or(false),
                    continuity_healthy: state
                        .map(|item| item.trust.continuity_healthy)
                        .unwrap_or(false),
                    fresh: state.map(|item| item.trust.fresh).unwrap_or(false),
                    strict_usable: registry.feed_strict_usable(&key),
                });
            }
            let shadow = registry.shadow_snapshot(venue, instrument);
            shadow_pairs.push(ShadowPairReport {
                venue: venue.into(),
                instrument: instrument.into(),
                matched: shadow.as_ref().map(|item| item.matched).unwrap_or(false),
                primary_generation: shadow.as_ref().and_then(|item| item.primary_generation),
                shadow_generation: shadow.as_ref().and_then(|item| item.shadow_generation),
                generation_safe: shadow
                    .as_ref()
                    .map(|item| item.generation_safe)
                    .unwrap_or(false),
            });
        }
    }
    let (required_ready, required_total) = registry.required_ready_count();
    TerminalTrustReport {
        required_ready,
        required_total,
        all_required_strict_usable: registry.all_required_strict_usable(),
        audit_health: audit_health_label(registry.audit_health()).into(),
        clock_quality: clock_quality_label(registry.clock_quality()).into(),
        venues,
        feeds,
        shadow_pairs,
    }
}

fn role_label(role: ConnectionRole) -> &'static str {
    match role {
        ConnectionRole::Primary => "Primary",
        ConnectionRole::Shadow => "Shadow",
    }
}

fn audit_health_label(health: AuditHealth) -> &'static str {
    match health {
        AuditHealth::Initializing => "Initializing",
        AuditHealth::Healthy => "Healthy",
        AuditHealth::Degraded => "Degraded",
        AuditHealth::Invalid => "Invalid",
    }
}

fn clock_quality_label(quality: ClockQuality) -> &'static str {
    match quality {
        ClockQuality::Valid => "Valid",
        ClockQuality::UnknownUncertainty => "UnknownUncertainty",
        ClockQuality::Invalid => "Invalid",
    }
}

fn validate_audit_db(path: &Path) -> Result<AuditValidationReport> {
    if !path.is_file() {
        bail!(
            "transport audit database does not exist: {}",
            path.display()
        );
    }
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .with_context(|| format!("open transport audit read-only {}", path.display()))?;
    let mut stmt = conn.prepare(
        "SELECT venue_code, instrument, role, window_start_mono_ns, window_end_mono_ns, \
         observation_count, data_frame_count, gap_count, queue_blocked_count, \
         p50_socket_to_parse_ns, p99_socket_to_parse_ns, p50_inter_arrival_ns, \
         p99_inter_arrival_ns, rollup_hash FROM audit_rollups ORDER BY id ASC",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, Option<String>>(1)?,
            row.get::<_, Option<String>>(2)?,
            row.get::<_, String>(3)?,
            row.get::<_, String>(4)?,
            row.get::<_, i64>(5)?,
            row.get::<_, i64>(6)?,
            row.get::<_, i64>(7)?,
            row.get::<_, i64>(8)?,
            row.get::<_, Option<i64>>(9)?,
            row.get::<_, Option<i64>>(10)?,
            row.get::<_, Option<i64>>(11)?,
            row.get::<_, Option<i64>>(12)?,
            row.get::<_, Vec<u8>>(13)?,
        ))
    })?;
    let mut rollups_total = 0_u64;
    let mut rollup_hash_mismatch = 0_u64;
    let mut rollup_hash_zero = 0_u64;
    let mut rollup_hash_invalid_length = 0_u64;
    let mut queue_blocked_rollup_total = 0_u64;
    for row in rows {
        let (
            venue,
            instrument,
            role,
            window_start,
            window_end,
            observation_count,
            data_frame_count,
            gap_count,
            queue_blocked_count,
            p50_socket,
            p99_socket,
            p50_inter,
            p99_inter,
            stored_hash,
        ) = row?;
        rollups_total += 1;
        let observation_count = nonnegative_u64(observation_count, "observation_count")?;
        let data_frame_count = nonnegative_u64(data_frame_count, "data_frame_count")?;
        let gap_count = nonnegative_u64(gap_count, "gap_count")?;
        let queue_blocked_count = nonnegative_u64(queue_blocked_count, "queue_blocked_count")?;
        queue_blocked_rollup_total = queue_blocked_rollup_total
            .checked_add(queue_blocked_count)
            .context("queue_blocked rollup total overflow")?;
        if stored_hash.len() != 32 {
            rollup_hash_invalid_length += 1;
            continue;
        }
        let mut stored = [0_u8; 32];
        stored.copy_from_slice(&stored_hash);
        if stored == [0_u8; 32] {
            rollup_hash_zero += 1;
        }
        let expected = deterministic_rollup_hash(&DeterministicRollupHashInput {
            venue_code: &venue,
            instrument: instrument.as_deref(),
            role: role.as_deref(),
            window_start_mono_ns: window_start
                .parse()
                .context("invalid audit window_start_mono_ns")?,
            window_end_mono_ns: window_end
                .parse()
                .context("invalid audit window_end_mono_ns")?,
            observation_count,
            data_frame_count,
            gap_count,
            queue_blocked_count,
            p50_socket_to_parse_ns: optional_nonnegative_u64(p50_socket, "p50_socket")?,
            p99_socket_to_parse_ns: optional_nonnegative_u64(p99_socket, "p99_socket")?,
            p50_inter_arrival_ns: optional_nonnegative_u64(p50_inter, "p50_inter")?,
            p99_inter_arrival_ns: optional_nonnegative_u64(p99_inter, "p99_inter")?,
        });
        if stored != expected {
            rollup_hash_mismatch += 1;
        }
    }
    drop(stmt);
    let queue_blocked_observations = conn.query_row(
        "SELECT COUNT(*) FROM transport_observations WHERE kind = 'QueueBlocked'",
        [],
        |row| row.get::<_, i64>(0),
    )?;
    Ok(AuditValidationReport {
        db_path: path.display().to_string(),
        rollups_total,
        rollup_hash_mismatch,
        rollup_hash_zero,
        rollup_hash_invalid_length,
        queue_blocked_observations: nonnegative_u64(
            queue_blocked_observations,
            "queue_blocked_observations",
        )?,
        queue_blocked_rollup_total,
    })
}

fn nonnegative_u64(value: i64, field: &str) -> Result<u64> {
    u64::try_from(value).with_context(|| format!("negative {field}: {value}"))
}

fn optional_nonnegative_u64(value: Option<i64>, field: &str) -> Result<Option<u64>> {
    value.map(|item| nonnegative_u64(item, field)).transpose()
}

fn collect_lifecycle_ids(batches: &[FinalizedStageBatch]) -> Vec<String> {
    use core_domain::events::StageCode;
    use opportunity_engine::{decode_stage_payload, OpportunityPayload};
    let mut ids = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for b in batches {
        if b.stage_code != StageCode::Opportunity.as_u16() {
            continue;
        }
        for e in &b.events {
            if let Ok(p) = decode_stage_payload::<OpportunityPayload>(&e.payload) {
                if let Some(id) = p.opportunity_id_hex {
                    if seen.insert(id.clone()) {
                        ids.push(id);
                    }
                }
            }
        }
    }
    ids
}

/// Compare semantic hash to expected hex (case-insensitive).
pub fn check_expect_hash(got: &[u8; 32], expected_hex: &str) -> Result<()> {
    let exp = expected_hex.trim().to_lowercase();
    let got_hex = hex::encode(got).to_lowercase();
    if exp != got_hex {
        bail!("semantic hash mismatch: expected={exp} got={got_hex}");
    }
    Ok(())
}

pub fn decode_hash32(hex_str: &str) -> Result<[u8; 32]> {
    let bytes = hex::decode(hex_str.trim()).context("hex decode")?;
    if bytes.len() != 32 {
        bail!("expected 32-byte hash, got {} bytes", bytes.len());
    }
    let mut out = [0u8; 32];
    out.copy_from_slice(&bytes);
    Ok(out)
}

/// Test / fixture helper: append a durable generic envelope frame (v3 encode).
pub fn append_generic_record(
    log: &mut storage::RawEventLog,
    schema_version: u16,
    wall_ns: i128,
    mono_ns: u128,
    source: &EventSourceMeta,
    wire: &[u8],
) -> Result<IngestSeq> {
    let env = if schema_version <= 2 {
        market_data::encode_generic_v2(wall_ns, mono_ns, source, wire)
    } else {
        market_data::encode_generic(wall_ns, mono_ns, source, wire)
    };
    let schema = schema_version.max(1);
    log.append_fsync(&env, schema)
        .context("append generic raw frame")
}

/// Test / fixture helper: append a durable activation envelope frame.
pub fn append_activation_record(
    log: &mut storage::RawEventLog,
    schema_version: u16,
    wall_ns: i128,
    mono_ns: u128,
    request_id: &[u8],
    payload: &[u8],
) -> Result<IngestSeq> {
    let env = market_data::encode_activation(wall_ns, mono_ns, request_id, payload);
    let schema = schema_version.max(1);
    log.append_fsync(&env, schema)
        .context("append activation raw frame")
}

/// Test helper: append bare payload (legacy fixture style).
pub fn append_bare_record(
    log: &mut storage::RawEventLog,
    schema_version: u16,
    payload: &[u8],
) -> Result<IngestSeq> {
    log.append_fsync(payload, schema_version.max(1))
        .context("append bare raw frame")
}

/// Test helper: append a Section-4 semantic trust decision as a durable generic frame.
pub fn append_trust_decision_record(
    log: &mut storage::RawEventLog,
    schema_version: u16,
    wall_ns: i128,
    mono_ns: u128,
    decision: &market_data::SemanticTrustDecision,
) -> Result<IngestSeq> {
    use market_data::{encode_semantic_decision, SEMANTIC_TRUST_SCHEMA, SEMANTIC_TRUST_STREAM};
    use venue_api::ConnectionRole;
    let wire = encode_semantic_decision(decision);
    let role = match decision.role {
        ConnectionRole::Primary => "Primary",
        ConnectionRole::Shadow => "Shadow",
    };
    let source = EventSourceMeta {
        venue: decision.venue.clone(),
        instrument: decision.instrument.clone(),
        stream: SEMANTIC_TRUST_STREAM.into(),
        source_event_time_ns: None,
        venue_cursor: format!("{role}:{}", decision.generation),
        adapter_schema_version: SEMANTIC_TRUST_SCHEMA,
        generation: Some(decision.generation),
        raw_blake3: Some(decision.evidence_hash),
        ..Default::default()
    };
    append_generic_record(log, schema_version, wall_ns, mono_ns, &source, &wire)
}
