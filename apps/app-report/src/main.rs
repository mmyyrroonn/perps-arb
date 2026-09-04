//! perps-report — daily Asia/Shanghai report from real run data.
//!
//! ```text
//! perps-report --data data/ --date 2026-07-13 --tz Asia/Shanghai
//! ```

use std::path::PathBuf;

use anyhow::{bail, Context, Result};
use clap::Parser;
use opportunity_engine::M1GateThresholds;
use reporting::{
    discover_run_dir, load_nyse_calendar, load_reporting_config, parse_report_date, project_run,
    write_daily_report, DailyReportInput, RunManifest, DEFAULT_NYSE_CALENDAR_REL,
    DEFAULT_REPORTING_TOML_REL,
};

/// Emit Chinese daily Markdown/CSV/JSON for a Shanghai report date.
#[derive(Debug, Parser)]
#[command(
    name = "perps-report",
    about = "Generate Asia/Shanghai daily report artifacts from derived/raw (no live trading)"
)]
struct Cli {
    /// Data root (run dir with derived.db/raw, or parent of run dirs).
    #[arg(long, default_value = "data")]
    data: PathBuf,

    /// Report date (YYYY-MM-DD, Asia/Shanghai calendar date).
    #[arg(long)]
    date: String,

    /// Report timezone (must be Asia/Shanghai for M0).
    #[arg(long, default_value = "Asia/Shanghai")]
    tz: String,

    /// Workspace/config root for reporting.toml + NYSE calendar.
    #[arg(long, default_value = ".")]
    config_root: PathBuf,

    /// Output root for reports/YYYY-MM-DD (defaults to ./reports).
    #[arg(long)]
    output: Option<PathBuf>,

    /// When set, do not require transport_audit.db for V8 DataInsufficient (legacy only).
    #[arg(long, default_value_t = false)]
    allow_missing_transport_audit: bool,
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    run(cli)
}

fn run(cli: Cli) -> Result<()> {
    if cli.tz != "Asia/Shanghai" {
        bail!(
            "M0 report timezone must be Asia/Shanghai (got {}); session TZ is America/New_York",
            cli.tz
        );
    }
    let report_date = parse_report_date(&cli.date)
        .map_err(|e| anyhow::anyhow!("invalid --date {}: {e}", cli.date))?;
    let date_str = report_date.format("%Y-%m-%d").to_string();

    let reporting_toml = cli.config_root.join(DEFAULT_REPORTING_TOML_REL);
    let calendar_path = cli.config_root.join(DEFAULT_NYSE_CALENDAR_REL);

    let cfg = load_reporting_config(&reporting_toml)
        .with_context(|| format!("load {}", reporting_toml.display()))?;
    let cal = load_nyse_calendar(&calendar_path)
        .with_context(|| format!("load {}", calendar_path.display()))?;

    if cfg.report_timezone != "Asia/Shanghai" {
        bail!(
            "reporting.toml report_timezone must be Asia/Shanghai, got {}",
            cfg.report_timezone
        );
    }

    let output_root = cli
        .output
        .clone()
        .unwrap_or_else(|| PathBuf::from("reports"));

    let run_dir = discover_run_dir(&cli.data)
        .with_context(|| format!("discover run under {}", cli.data.display()))?;
    let projection = project_run(&run_dir, &date_str)
        .with_context(|| format!("project run {}", run_dir.display()))?;

    let input = DailyReportInput {
        report_date_shanghai: date_str.clone(),
        opportunities: projection.opportunities.clone(),
        venue_health: projection.venue_health.clone(),
        simulation: projection.simulation.clone(),
        run_manifest: RunManifest {
            run_id: projection.run_id.clone(),
            report_date_shanghai: date_str.clone(),
            report_timezone: cfg.report_timezone.clone(),
            session_timezone: cfg.session_timezone.clone(),
            nyse_calendar_version: cal.file.calendar_version.clone(),
            nyse_calendar_content_hash: cal.computed_content_hash.clone(),
            nyse_calendar_source_url: cal.source_url().to_string(),
            config_version: projection.config_version.clone(),
            code_version: env!("CARGO_PKG_VERSION").into(),
            started_at_utc: projection.started_at_utc.clone(),
            ended_at_utc: projection.ended_at_utc.clone(),
            conclusion: String::new(),
            notes: format!(
                "perps-report projected; structural={}; has_data={}; transport_audit={}",
                projection.structural_config_hash,
                projection.has_data,
                projection.transport_audit_present
            ),
            transport_audit_present: projection.transport_audit_present,
        },
        cross_boundary_chains: projection.cross_boundary_chains.clone(),
        stats: vec![],
        health_incidents: Default::default(),
        m1_inputs: projection.m1_inputs.clone(),
        m1_thresholds: M1GateThresholds::production(),
        reporting_config: cfg,
        simulation_ledger: projection.simulation_ledger.clone(),
        latency_report: projection.latency_report.clone(),
        continuity_report: projection.continuity_report.clone(),
        v8_require_transport_audit: !cli.allow_missing_transport_audit,
        transport_audit_present: projection.transport_audit_present,
    };

    let result = write_daily_report(&output_root, input).context("write_daily_report")?;
    println!(
        "perps-report ok date={date_str} tz={} conclusion={:?} dir={}",
        cli.tz,
        result.conclusion,
        result.report_dir.display()
    );
    println!(
        "  projected run={} raw_records={} derived_events={} derived_batches={} opportunities={} complete_sim={} incomplete_sim={} venue_rows={} has_data={} transport_audit={} ledger_rows={}",
        run_dir.display(),
        projection.counts.raw_records,
        projection.counts.derived_events,
        projection.counts.derived_batches,
        projection.counts.opportunity_events,
        projection.counts.complete_samples,
        projection.counts.incomplete_samples,
        projection.venue_health.len(),
        projection.has_data,
        projection.transport_audit_present,
        projection.simulation_ledger.len()
    );
    for f in &result.files {
        println!("  wrote {}", f.display());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use opportunity_engine::ReportConclusion;
    use reporting::{
        load_nyse_calendar, load_reporting_config, project_run, write_daily_report,
        DailyReportInput, RunManifest, DEFAULT_NYSE_CALENDAR_REL, DEFAULT_REPORTING_TOML_REL,
    };
    use std::fs;
    use std::path::{Path, PathBuf};
    use tempfile::tempdir;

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

    fn isolated_m0_smoke(root: &Path) -> (tempfile::TempDir, PathBuf) {
        let temp = tempfile::tempdir().unwrap();
        let smoke = temp.path().join("m0_smoke");
        copy_dir_bytes(&root.join("fixtures/synthetic/m0_smoke"), &smoke);
        (temp, smoke)
    }

    #[test]
    fn missing_transport_audit_forces_data_insufficient() {
        let root = workspace_root();
        let (_fixture_temp, smoke) = isolated_m0_smoke(&root);
        assert!(smoke.is_dir());
        // m0_smoke has no transport_audit.db
        assert!(!smoke.join("transport_audit.db").is_file());

        let cfg = load_reporting_config(root.join(DEFAULT_REPORTING_TOML_REL)).unwrap();
        let cal = load_nyse_calendar(root.join(DEFAULT_NYSE_CALENDAR_REL)).unwrap();
        let proj = project_run(&smoke, "2026-07-13").unwrap();
        assert!(!proj.transport_audit_present);

        let tmp = tempdir().unwrap();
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
                notes: "app-report v8 test".into(),
                transport_audit_present: false,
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
            v8_require_transport_audit: true,
            transport_audit_present: false,
        };
        let result = write_daily_report(tmp.path(), input).unwrap();
        assert_eq!(result.conclusion, ReportConclusion::DataInsufficient);
        assert!(result.report_dir.join("simulation_ledger.csv").is_file());
        assert!(result.report_dir.join("latency_report.md").is_file());
        assert!(result.report_dir.join("continuity_report.md").is_file());
    }
}
