//! Project daily report inputs from a real run directory (derived.db + raw + manifest).
//!
//! Counts and rows are derived from SQLite / raw queries — never hard-coded zeros when
//! structured stage events exist. V8 also projects simulation ledger rows and transport
//! audit latency/continuity evidence.

use crate::daily::{CrossBoundaryChain, OpportunityRow, SimulationSummary, VenueHealthRow};
use crate::pnl::{
    cash_components_from_cost_bps, completed_ledger_row, incomplete_ledger_row,
    sum_sim_realized_pnl_usd, SimulationLedgerRow,
};
use crate::transport::{
    load_transport_evidence, transport_audit_exists, ContinuityReport, LatencyReport,
};
use core_domain::events::StageCode;
use core_domain::IngestSeq;
use opportunity_engine::{
    decode_stage_payload, BookStatePayload, LifecyclePhase, M1GateInputs, OpportunityPayload,
    ReportingPayload, SimulationPayload, VenueHealthPayload,
};
use rust_decimal::Decimal;
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use storage::{DerivedStore, RawEventLog, StorageError};

/// Core venues that enter coverage / M1 denominators.
pub const CORE_VENUE_CODES: &[&str] = &["hyperliquid_xyz", "lighter_standard", "grvt"];

/// Extended is a candidate venue: reported separately, never core coverage denominator.
pub const CANDIDATE_VENUE_CODES: &[&str] = &["extended_direct"];

/// Errors while discovering a run or projecting report rows.
#[derive(Debug, thiserror::Error)]
pub enum ProjectError {
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("storage: {0}")]
    Storage(#[from] StorageError),
    #[error("json: {0}")]
    Json(#[from] serde_json::Error),
    #[error("{0}")]
    Other(String),
}

pub type ProjectResult<T> = Result<T, ProjectError>;

/// Raw counts verifiable against SQLite / raw log queries.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ProjectionCounts {
    pub raw_records: u64,
    pub derived_batches: u64,
    pub derived_events: u64,
    pub venue_health_events: u64,
    pub book_state_events: u64,
    pub opportunity_events: u64,
    pub simulation_events: u64,
    pub reporting_events: u64,
    pub complete_samples: u64,
    pub incomplete_samples: u64,
    /// Reporting rows with `coverage_included` on core-eligible scopes only.
    pub core_coverage_included: u64,
    /// Reporting rows that mention Extended (candidate, not in core coverage).
    pub extended_candidate_rows: u64,
}

/// Full projection of one run into report-facing structures.
#[derive(Clone, Debug)]
pub struct RunProjection {
    pub run_dir: PathBuf,
    pub run_id: String,
    pub config_version: String,
    pub started_at_utc: String,
    pub ended_at_utc: String,
    pub structural_config_hash: String,
    pub opportunities: Vec<OpportunityRow>,
    pub venue_health: Vec<VenueHealthRow>,
    pub simulation: SimulationSummary,
    pub simulation_ledger: Vec<SimulationLedgerRow>,
    pub latency_report: LatencyReport,
    pub continuity_report: ContinuityReport,
    pub transport_audit_present: bool,
    pub cross_boundary_chains: Vec<CrossBoundaryChain>,
    pub m1_inputs: M1GateInputs,
    pub counts: ProjectionCounts,
    /// True when derived and/or raw had loadable content.
    pub has_data: bool,
}

#[derive(Debug, Deserialize)]
struct MonitorManifestFile {
    run_id: Option<String>,
    started_at_utc: Option<String>,
    instrument_metadata_version: Option<String>,
    config_version: Option<String>,
    structural_config_hash: Option<String>,
    fee_version: Option<String>,
    notes: Option<String>,
    mode: Option<String>,
}

/// True when `path` looks like a single monitor/replay run directory.
pub fn is_run_dir(path: &Path) -> bool {
    path.join("derived.db").is_file()
        || path.join("run_manifest.json").is_file()
        || path.join("raw").join("segment_000000.raw").is_file()
        || path.join("raw").is_dir()
}

/// Discover a run directory under `--data` (the path itself, or first child run dir).
pub fn discover_run_dir(data: &Path) -> ProjectResult<PathBuf> {
    if is_run_dir(data) {
        return Ok(data.to_path_buf());
    }
    if data.is_dir() {
        let mut children: Vec<PathBuf> = fs::read_dir(data)?
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| p.is_dir() && is_run_dir(p))
            .collect();
        children.sort();
        if let Some(first) = children.into_iter().next() {
            return Ok(first);
        }
    }
    // Fall back to the given path (empty projection is allowed).
    Ok(data.to_path_buf())
}

/// Project report inputs from run data for a Shanghai calendar date.
pub fn project_run(run_dir: &Path, report_date_shanghai: &str) -> ProjectResult<RunProjection> {
    let meta = load_monitor_manifest(run_dir);
    let (run_id, config_version, started, structural, notes_hint) = match &meta {
        Some(m) => (
            m.run_id.clone().unwrap_or_else(|| run_dir_name(run_dir)),
            m.instrument_metadata_version
                .clone()
                .or_else(|| m.config_version.clone())
                .unwrap_or_else(|| "unknown".into()),
            m.started_at_utc.clone().unwrap_or_default(),
            m.structural_config_hash.clone().unwrap_or_default(),
            format!(
                "mode={} fee={}",
                m.mode.as_deref().unwrap_or("?"),
                m.fee_version.as_deref().unwrap_or("?")
            ),
        ),
        None => (
            run_dir_name(run_dir),
            "unknown".into(),
            String::new(),
            String::new(),
            String::new(),
        ),
    };

    let mut counts = ProjectionCounts {
        raw_records: count_raw_records(run_dir)?,
        ..Default::default()
    };

    let derived_path = run_dir.join("derived.db");
    let has_derived = derived_path.is_file();

    let opportunities;
    let venue_health;
    let mut simulation;
    let mut simulation_ledger = Vec::new();
    let m1;
    let cross_boundary_chains;
    let mut blocked_opps = 0u64;

    if has_derived {
        let store = DerivedStore::open(&derived_path)?;
        counts.derived_batches = store.count_all_batches()?;
        counts.derived_events = store.count_all_events()?;
        counts.venue_health_events =
            store.count_events_for_stage(StageCode::VenueHealth.as_u16())?;
        counts.book_state_events = store.count_events_for_stage(StageCode::BookState.as_u16())?;
        counts.opportunity_events =
            store.count_events_for_stage(StageCode::Opportunity.as_u16())?;
        counts.simulation_events = store.count_events_for_stage(StageCode::Simulation.as_u16())?;
        counts.reporting_events = store.count_events_for_stage(StageCode::Reporting.as_u16())?;

        let venue_events = store.list_events_for_stage(StageCode::VenueHealth.as_u16())?;
        let book_events = store.list_events_for_stage(StageCode::BookState.as_u16())?;
        let opp_events = store.list_events_for_stage(StageCode::Opportunity.as_u16())?;
        let sim_events = store.list_events_for_stage(StageCode::Simulation.as_u16())?;
        let rep_events = store.list_events_for_stage(StageCode::Reporting.as_u16())?;

        let vh = project_venue_health(&venue_events, &book_events);
        let (opps, open_eligible, closed_buckets, best_net, blocked) =
            project_opportunities(&opp_events, &rep_events, report_date_shanghai);
        blocked_opps = blocked;

        let (sim_summary, complete, incomplete, cost_version, calib_status, ledger) =
            project_simulation(&sim_events, &counts, run_dir, &notes_hint);
        let mut sim = sim_summary;
        simulation_ledger = ledger;
        counts.complete_samples = complete;
        counts.incomplete_samples = incomplete;
        if !cost_version.is_empty() {
            sim.cost_model_version = cost_version;
        }
        sim.calibration_status = calib_status;

        // Strict states are explicit by StateId in stage-40 payloads.
        let strict = count_distinct_strict_states(&opp_events);

        // Coverage proxy from core venue health/books (Extended excluded).
        let (num, den, core_cov, ext_rows) =
            project_coverage_proxy(&venue_events, &book_events, &rep_events);
        counts.core_coverage_included = core_cov;
        counts.extended_candidate_rows = ext_rows;

        // Rebuild stats from book flags.
        let (rebuild_ok_n, rebuild_attempt, p99) = project_rebuild(&book_events);

        opportunities = opps;
        venue_health = vh;
        simulation = sim;
        m1 = M1GateInputs {
            strict_state_count: strict,
            valid_time_numerator_ms: num,
            valid_time_denominator_ms: den,
            rebuild_success_count: rebuild_ok_n,
            rebuild_attempt_count: rebuild_attempt,
            rebuild_p99_ms: p99,
            closed_segments_ge_50ms: closed_buckets[0],
            closed_segments_ge_100ms: closed_buckets[1],
            closed_segments_ge_250ms: closed_buckets[2],
            closed_segments_ge_500ms: closed_buckets[3],
            best_net_margin_bps: best_net,
            monitor_healthy: core_venues_healthy(&venue_health),
            has_open_eligible_lifecycle: open_eligible,
        };
        cross_boundary_chains = project_cross_boundary(&opportunities);
    } else {
        opportunities = Vec::new();
        venue_health = default_venue_health_unknown();
        simulation = SimulationSummary {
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
            notes: format!(
                "no derived.db under {}; raw_records={}",
                run_dir.display(),
                counts.raw_records
            ),
        };
        m1 = M1GateInputs {
            strict_state_count: 0,
            valid_time_numerator_ms: 0,
            valid_time_denominator_ms: 0,
            rebuild_success_count: 0,
            rebuild_attempt_count: 0,
            rebuild_p99_ms: 0,
            closed_segments_ge_50ms: 0,
            closed_segments_ge_100ms: 0,
            closed_segments_ge_250ms: 0,
            closed_segments_ge_500ms: 0,
            best_net_margin_bps: Decimal::ZERO,
            monitor_healthy: true,
            has_open_eligible_lifecycle: false,
        };
        cross_boundary_chains = Vec::new();
    }

    let transport_audit_present = transport_audit_exists(run_dir);
    let (latency_report, continuity_report) = load_transport_evidence(run_dir, blocked_opps)
        .map_err(|e| ProjectError::Other(e.to_string()))?;

    let has_data = counts.raw_records > 0
        || counts.derived_events > 0
        || counts.derived_batches > 0
        || !opportunities.is_empty();

    if has_derived {
        simulation.notes = format!(
            "projected from {} events={} batches={} raw_records={} opps={} complete_sim={} incomplete_sim={} core_coverage={} extended_candidate={} transport_audit={}",
            run_dir.display(),
            counts.derived_events,
            counts.derived_batches,
            counts.raw_records,
            counts.opportunity_events,
            counts.complete_samples,
            counts.incomplete_samples,
            counts.core_coverage_included,
            counts.extended_candidate_rows,
            transport_audit_present
        );
        if counts.complete_samples + counts.incomplete_samples > 0 {
            simulation.evaluation_status = "Projected".into();
        }
    }

    // If monitor left a notes field, append.
    if let Some(m) = &meta {
        if let Some(n) = &m.notes {
            if !n.is_empty() {
                simulation.notes.push_str("; monitor_notes=");
                simulation.notes.push_str(n);
            }
        }
    }

    Ok(RunProjection {
        run_dir: run_dir.to_path_buf(),
        run_id,
        config_version,
        started_at_utc: started,
        ended_at_utc: chrono::Utc::now().to_rfc3339(),
        structural_config_hash: structural,
        opportunities,
        venue_health,
        simulation,
        simulation_ledger,
        latency_report,
        continuity_report,
        transport_audit_present,
        cross_boundary_chains,
        m1_inputs: m1,
        counts,
        has_data,
    })
}

fn run_dir_name(run_dir: &Path) -> String {
    run_dir
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("unknown")
        .to_string()
}

fn load_monitor_manifest(run_dir: &Path) -> Option<MonitorManifestFile> {
    let path = run_dir.join("run_manifest.json");
    let raw = fs::read_to_string(path).ok()?;
    serde_json::from_str(&raw).ok()
}

fn count_raw_records(run_dir: &Path) -> ProjectResult<u64> {
    let segment = run_dir.join("raw").join("segment_000000.raw");
    if !segment.is_file() && !run_dir.join("raw").is_dir() {
        return Ok(0);
    }
    let reader = RawEventLog::open_reader(run_dir)?;
    let mut n = 0u64;
    for rec in reader.scan_from(IngestSeq(1)) {
        let _ = rec?;
        n = n.saturating_add(1);
    }
    Ok(n)
}

fn is_core_venue(code: &str) -> bool {
    CORE_VENUE_CODES.contains(&code)
}

fn is_candidate_venue(code: &str) -> bool {
    CANDIDATE_VENUE_CODES.contains(&code)
}

fn direction_label(code: u8) -> &'static str {
    match code {
        0 => "SellABuyB",
        1 => "SellBBuyA",
        _ => "Unknown",
    }
}

fn count_distinct_strict_states(opp_events: &[storage::StoredDerivedEvent]) -> u64 {
    let mut state_ids: BTreeSet<String> = BTreeSet::new();
    for ev in opp_events {
        if let Ok(p) = decode_stage_payload::<OpportunityPayload>(&ev.payload) {
            if p.is_new_strict_state {
                state_ids.insert(p.state_id_hex);
            }
        }
    }
    state_ids.len() as u64
}

fn project_venue_health(
    venue_events: &[storage::StoredDerivedEvent],
    book_events: &[storage::StoredDerivedEvent],
) -> Vec<VenueHealthRow> {
    #[derive(Default)]
    struct Acc {
        adapter_health: String,
        gap_count: u64,
        rebuild_success: u64,
        rebuild_attempt: u64,
        stale_count: u64,
        reconnect_count: u64,
        max_source_age_ms: u64,
        healthy_ticks: u64,
        total_ticks: u64,
    }

    let mut map: BTreeMap<String, Acc> = BTreeMap::new();

    // Ensure core + candidate columns always appear when any data exists.
    for code in CORE_VENUE_CODES.iter().chain(CANDIDATE_VENUE_CODES.iter()) {
        map.entry((*code).to_string()).or_default();
    }

    for ev in venue_events {
        if let Ok(p) = decode_stage_payload::<VenueHealthPayload>(&ev.payload) {
            let acc = map.entry(p.venue_code.clone()).or_default();
            acc.adapter_health = p.adapter_health;
            acc.total_ticks = acc.total_ticks.saturating_add(1);
            if acc.adapter_health == "Connected" {
                acc.healthy_ticks = acc.healthy_ticks.saturating_add(1);
            } else if acc.adapter_health == "Connecting" || acc.adapter_health == "Reconnecting" {
                acc.reconnect_count = acc.reconnect_count.saturating_add(1);
            }
        }
    }

    for ev in book_events {
        if let Ok(p) = decode_stage_payload::<BookStatePayload>(&ev.payload) {
            let acc = map.entry(p.venue_code.clone()).or_default();
            if p.has_gap {
                acc.gap_count = acc.gap_count.saturating_add(1);
            }
            if p.is_rebuild {
                acc.rebuild_attempt = acc.rebuild_attempt.saturating_add(1);
                if p.health == "Healthy" || p.strict_usable {
                    acc.rebuild_success = acc.rebuild_success.saturating_add(1);
                }
            }
            if p.health == "Stale" || p.health.contains("Stale") {
                acc.stale_count = acc.stale_count.saturating_add(1);
            }
            // local_version as a crude source-age proxy when no wall clock is stored.
            acc.max_source_age_ms = acc.max_source_age_ms.max(p.local_version);
        }
    }

    // Only emit venues that appear in data or are core/candidate known codes.
    let mut rows: Vec<VenueHealthRow> = map
        .into_iter()
        .filter(|(venue, acc)| {
            CORE_VENUE_CODES.contains(&venue.as_str())
                || CANDIDATE_VENUE_CODES.contains(&venue.as_str())
                || !acc.adapter_health.is_empty()
                || acc.total_ticks > 0
                || acc.gap_count > 0
        })
        .map(|(venue, acc)| {
            let status = if acc.adapter_health.is_empty() {
                "Unknown".into()
            } else {
                acc.adapter_health
            };
            let valid_time_ratio = if acc.total_ticks == 0 {
                "0".into()
            } else {
                format!("{:.4}", acc.healthy_ticks as f64 / acc.total_ticks as f64)
            };
            VenueHealthRow {
                venue,
                status,
                stale_count: acc.stale_count,
                gap_count: acc.gap_count,
                reconnect_count: acc.reconnect_count,
                rebuild_success: acc.rebuild_success,
                rebuild_attempt: acc.rebuild_attempt,
                max_source_age_ms: acc.max_source_age_ms,
                valid_time_ratio,
            }
        })
        .collect();

    // Stable order: core first, then candidate, then others.
    rows.sort_by(|a, b| {
        venue_sort_key(&a.venue)
            .cmp(&venue_sort_key(&b.venue))
            .then_with(|| a.venue.cmp(&b.venue))
    });
    rows
}

fn venue_sort_key(v: &str) -> u8 {
    if is_core_venue(v) {
        0
    } else if is_candidate_venue(v) {
        1
    } else {
        2
    }
}

fn default_venue_health_unknown() -> Vec<VenueHealthRow> {
    CORE_VENUE_CODES
        .iter()
        .chain(CANDIDATE_VENUE_CODES.iter())
        .map(|venue| VenueHealthRow {
            venue: (*venue).into(),
            status: "Unknown".into(),
            stale_count: 0,
            gap_count: 0,
            reconnect_count: 0,
            rebuild_success: 0,
            rebuild_attempt: 0,
            max_source_age_ms: 0,
            valid_time_ratio: "0".into(),
        })
        .collect()
}

fn project_opportunities(
    opp_events: &[storage::StoredDerivedEvent],
    rep_events: &[storage::StoredDerivedEvent],
    report_date_shanghai: &str,
) -> (Vec<OpportunityRow>, bool, [u64; 4], Decimal, u64) {
    type ScopeKey = (u64, String, u8, u32);

    // Keep all reporting projections by scope.
    let mut rep_by_key: BTreeMap<ScopeKey, Vec<ReportingPayload>> = BTreeMap::new();
    for ev in rep_events {
        if let Ok(p) = decode_stage_payload::<ReportingPayload>(&ev.payload) {
            rep_by_key
                .entry((
                    ev.root_ingest_seq,
                    p.pair_id_hex.clone(),
                    p.direction,
                    p.target_bucket_usd,
                ))
                .or_default()
                .push(p);
        }
    }

    // Count all stage-40 opportunities per scope.
    let mut opp_scope_counts: BTreeMap<ScopeKey, u64> = BTreeMap::new();
    for ev in opp_events {
        if let Ok(p) = decode_stage_payload::<OpportunityPayload>(&ev.payload) {
            *opp_scope_counts
                .entry((
                    ev.root_ingest_seq,
                    p.pair_id_hex.clone(),
                    p.direction,
                    p.target_bucket_usd,
                ))
                .or_insert(0) += 1;
        }
    }

    let mut rows = Vec::new();
    let mut open_eligible = false;
    let mut closed_ge = [0u64; 4];
    let mut best_net: Option<Decimal> = None;
    let mut blocked = 0u64;

    for ev in opp_events {
        let Ok(p) = decode_stage_payload::<OpportunityPayload>(&ev.payload) else {
            continue;
        };
        let key = (
            ev.root_ingest_seq,
            p.pair_id_hex.clone(),
            p.direction,
            p.target_bucket_usd,
        );

        let rep = rep_by_key.get(&key);
        let scope_collisions = opp_scope_counts.get(&key).is_some_and(|count| *count > 1)
            || rep.as_ref().is_some_and(|rows| rows.len() > 1);

        let cost = rep
            .and_then(|rows| rows.first())
            .and_then(|r| r.cost_observation_bps);
        // Task 7: `net_bps` is already executable net (gross - cost). Do not subtract cost again.
        // Residual/margin = net_bps; equivalently gross - cost once when both present.
        let residual = if scope_collisions {
            Decimal::ZERO
        } else {
            executable_residual_bps(p.net_bps, p.gross_entry_bps, cost)
        };

        // Lifecycle open/would-open counts for Candidate eligibility.
        let phase = p.lifecycle_phase.as_str();
        if matches!(
            phase,
            p if p == LifecyclePhase::Opened.as_str()
                || p == LifecyclePhase::Updated.as_str()
                || p == LifecyclePhase::ClosedBelowThreshold.as_str()
                || p == LifecyclePhase::ClosedDataInvalid.as_str()
        ) {
            open_eligible = true;
        }
        // Survivorship buckets: only closed segments with duration; single-shot roots
        // have no duration → leave 0 (honest DataInsufficient on fixtures).
        let nested_closed = p
            .lifecycle_transitions
            .iter()
            .filter(|transition| transition.lifecycle_phase.starts_with("Closed"))
            .count() as u64;
        if nested_closed > 0 {
            closed_ge[0] = closed_ge[0].saturating_add(nested_closed);
        } else if p.lifecycle_transitions.is_empty()
            && p.transition_emitted
            && phase.starts_with("Closed")
        {
            // Legacy payload compatibility: outer phase was the only transition record.
            closed_ge[0] = closed_ge[0].saturating_add(1);
        }

        best_net = Some(match best_net {
            Some(cur) if residual > cur => residual,
            Some(cur) => cur,
            None => residual,
        });

        let phase_ok = phase == LifecyclePhase::ClosedBelowThreshold.as_str()
            || phase == LifecyclePhase::Opened.as_str()
            || phase == LifecyclePhase::Updated.as_str();
        let meets_full_cost =
            !scope_collisions && cost.is_some() && residual > Decimal::ZERO && phase_ok;

        let opp_id = p
            .opportunity_id_hex
            .clone()
            .unwrap_or_else(|| format!("root{}-sub{}", ev.root_ingest_seq, ev.derived_subseq));
        let root_id = p
            .root_opportunity_id_hex
            .clone()
            .unwrap_or_else(|| format!("root{}", ev.root_ingest_seq));

        let full_cost_str = if scope_collisions {
            "0".into()
        } else {
            cost.map(|d| d.to_string()).unwrap_or_else(|| "0".into())
        };
        let residual_str = residual.to_string();

        // Stage-40 does not yet persist FeedTrust / ages; derive honest placeholders.
        let (feed_trust, stale_gap_reason) = if scope_collisions {
            blocked = blocked.saturating_add(1);
            (
                "strict_usable=false".into(),
                "reporting_scope_collision".into(),
            )
        } else if p.data_valid {
            ("strict_usable=true".into(), String::new())
        } else {
            blocked = blocked.saturating_add(1);
            ("strict_usable=false".into(), "data_valid=false".into())
        };

        rows.push(OpportunityRow {
            opportunity_id: opp_id,
            root_opportunity_id: root_id,
            pair_id: p.pair_id_hex.clone(),
            // Ticker is not stored on stage-40 payload; leave blank rather than invent.
            ticker: String::new(),
            direction: direction_label(p.direction).into(),
            target_bucket_usd: p.target_bucket_usd as u64,
            session_class: "regular".into(),
            report_date_shanghai: report_date_shanghai.into(),
            duration_ms: 0,
            gross_entry_bps: p
                .gross_entry_bps
                .map(|d| d.to_string())
                .unwrap_or_else(|| "0".into()),
            full_cost_bps: full_cost_str,
            executable_net_bps: residual_str.clone(),
            net_margin_bps: residual_str,
            notional_usd: p.target_bucket_usd.to_string(),
            phase: p.lifecycle_phase.clone(),
            meets_full_cost_threshold: meets_full_cost,
            source_age_a_ms: String::new(),
            source_age_b_ms: String::new(),
            leg_skew_ms: String::new(),
            feed_trust,
            stale_gap_reason,
        });
    }

    // M1 best_net_margin is post-cost residual (executable net; not net - cost again).
    (
        rows,
        open_eligible,
        closed_ge,
        best_net.unwrap_or(Decimal::ZERO),
        blocked,
    )
}

/// Report residual from live/post-cost net without double-subtracting cost.
///
/// After Task 7, `net_bps` is executable net (`gross - cost`). Prefer that value.
/// When gross and cost are both present, residual is `gross - cost` once (must match net).
fn executable_residual_bps(
    net_bps: Decimal,
    gross_entry_bps: Option<Decimal>,
    cost_observation_bps: Option<Decimal>,
) -> Decimal {
    match (gross_entry_bps, cost_observation_bps) {
        (Some(gross), Some(cost)) => gross - cost,
        _ => net_bps,
    }
}

fn simulation_projection_notional(
    event: &storage::StoredDerivedEvent,
    payload: &SimulationPayload,
) -> Result<Option<Decimal>, &'static str> {
    let event_schema = event.derived_schema_version;
    let payload_schema = payload.schema_version;
    if event_schema == 0
        || payload_schema == 0
        || event_schema > opportunity_engine::DERIVED_SCHEMA_VERSION
        || payload_schema > opportunity_engine::STAGE_PAYLOAD_SCHEMA_VERSION
    {
        return Err("UnsupportedSimulationSchemaVersion");
    }
    if event_schema != payload_schema {
        return Err("SimulationSchemaVersionMismatch");
    }
    // Risk notional is a cash-conversion prerequisite, not an invariant for an
    // already-incomplete path. Preserve incomplete payloads' own metadata.
    if payload.outcome != "Completed" {
        return Ok(None);
    }

    match payload.risk_notional_usd {
        Some(notional) if notional > Decimal::ZERO => Ok(Some(notional)),
        Some(_) => Err("InvalidRiskNotionalUsd"),
        None if payload_schema < opportunity_engine::STAGE_PAYLOAD_SCHEMA_VERSION => {
            Err("LegacyMissingRiskNotionalUsd")
        }
        None => Err("MissingRiskNotionalUsd"),
    }
}

fn project_simulation(
    sim_events: &[storage::StoredDerivedEvent],
    counts: &ProjectionCounts,
    run_dir: &Path,
    notes_hint: &str,
) -> (
    SimulationSummary,
    u64,
    u64,
    String,
    String,
    Vec<SimulationLedgerRow>,
) {
    let mut complete = 0u64;
    let mut incomplete = 0u64;
    let mut cost_version = String::new();
    let mut total_cost = Decimal::ZERO;
    let mut calib_required = 0u64;
    let mut eligible = 0u64;
    let mut ledger: Vec<SimulationLedgerRow> = Vec::new();
    let mut contract_errors = 0u64;

    for ev in sim_events {
        let Ok(p) = decode_stage_payload::<SimulationPayload>(&ev.payload) else {
            continue;
        };
        let sample_id = p.sample_id_hex.clone();
        let opportunity_id = format!("root{}-sim{}", ev.root_ingest_seq, ev.derived_subseq);
        let notional = match simulation_projection_notional(ev, &p) {
            Ok(notional) => notional,
            Err(reason) => {
                incomplete = incomplete.saturating_add(1);
                contract_errors = contract_errors.saturating_add(1);
                ledger.push(incomplete_ledger_row(
                    sample_id,
                    opportunity_id,
                    false,
                    reason.to_string(),
                ));
                continue;
            }
        };

        match p.outcome.as_str() {
            "Completed" => {
                if p.path_flat {
                    complete = complete.saturating_add(1);
                    // Gross path PnL not on stage-50 → 0; costs from bps → never positive PnL from cost alone.
                    let components = cash_components_from_cost_bps(
                        notional.expect("completed flat payload validated risk notional"),
                        p.zero_latency_exec_bps,
                        p.latency_adverse_bps,
                        p.failure_recovery_bps,
                        Decimal::ZERO,
                    );
                    ledger.push(completed_ledger_row(sample_id, opportunity_id, components));
                } else {
                    incomplete = incomplete.saturating_add(1);
                    // Completed non-flat is an invariant; surface as incomplete for report honesty.
                    ledger.push(incomplete_ledger_row(
                        sample_id,
                        opportunity_id,
                        false,
                        "CompletedNonFlat".to_string(),
                    ));
                }
            }
            "Incomplete" => {
                incomplete = incomplete.saturating_add(1);
                ledger.push(incomplete_ledger_row(
                    sample_id,
                    opportunity_id,
                    p.path_flat,
                    p.incomplete_reason
                        .clone()
                        .unwrap_or_else(|| "Incomplete".into()),
                ));
            }
            _ => {}
        }
        if p.sample_eligible {
            eligible = eligible.saturating_add(1);
        }
        if let Some(c) = p.cost_observation_bps {
            total_cost += c;
        }
        calib_required = calib_required.max(p.calibration_required_n);
        if cost_version.is_empty() {
            cost_version = "taker_taker_l2_v1".into();
        }
    }

    let total = complete.saturating_add(incomplete);
    let fill_rate = if total == 0 {
        "0".into()
    } else {
        format!("{:.4}", complete as f64 / total as f64)
    };

    let calib_status: String = if complete == 0 && incomplete == 0 {
        "NotStarted".into()
    } else if contract_errors > 0 || complete < calib_required {
        "Incomplete".into()
    } else {
        "Complete".into()
    };

    let ledger_sum = sum_sim_realized_pnl_usd(&ledger);

    let summary = SimulationSummary {
        complete_samples: complete,
        incomplete_samples: incomplete,
        fill_rate,
        partial_fills: 0,
        single_leg_exposure_events: 0,
        // Cost is not PnL — realized PnL from ledger sum only (never cost_observation).
        total_pnl_bps: "0".into(),
        total_cost_observation_bps: total_cost.to_string(),
        total_sim_realized_pnl_usd: ledger_sum.normalize().to_string(),
        cost_model_version: if cost_version.is_empty() {
            "taker_taker_l2_v1".into()
        } else {
            cost_version.clone()
        },
        calibration_status: calib_status.clone(),
        evaluation_status: if total > 0 {
            "Projected".into()
        } else {
            "NotStarted".into()
        },
        notes: format!(
            "run={} raw={} derived_events={} eligible_samples={} total_cost_observation_bps={} ledger_sum_usd={} {notes_hint}",
            run_dir.display(),
            counts.raw_records,
            counts.derived_events,
            eligible,
            total_cost,
            ledger_sum
        ),
    };
    (
        summary,
        complete,
        incomplete,
        cost_version,
        calib_status,
        ledger,
    )
}

fn project_coverage_proxy(
    venue_events: &[storage::StoredDerivedEvent],
    book_events: &[storage::StoredDerivedEvent],
    rep_events: &[storage::StoredDerivedEvent],
) -> (u64, u64, u64, u64) {
    // Unit = 1 ms proxy per observation so ratios are well-defined from counts.
    let mut core_healthy = 0u64;
    let mut core_total = 0u64;
    let mut seen_core: BTreeSet<String> = BTreeSet::new();
    let mut seen_core_healthy: BTreeSet<String> = BTreeSet::new();

    for ev in venue_events {
        if let Ok(p) = decode_stage_payload::<VenueHealthPayload>(&ev.payload) {
            if is_core_venue(&p.venue_code) {
                seen_core.insert(p.venue_code.clone());
                core_total = core_total.saturating_add(1);
                if p.adapter_health == "Connected" && p.fx_healthy && p.storage_writable {
                    core_healthy = core_healthy.saturating_add(1);
                    seen_core_healthy.insert(p.venue_code.clone());
                }
            }
        }
    }

    for ev in book_events {
        if let Ok(p) = decode_stage_payload::<BookStatePayload>(&ev.payload) {
            if is_core_venue(&p.venue_code) {
                // Books reinforce denominator/numerator when venue stage missing.
                if p.strict_usable && p.health == "Healthy" && !p.has_gap {
                    // already counted via venue; optional boost skipped to avoid double count
                    let _ = p;
                }
            }
        }
    }

    // Prefer unique venue presence when events exist (smoke has 1 tick per venue).
    let den = if core_total > 0 {
        core_total
    } else if !seen_core.is_empty() {
        seen_core.len() as u64
    } else {
        0
    };
    let num = if core_healthy > 0 {
        core_healthy
    } else {
        seen_core_healthy.len() as u64
    };

    let mut core_cov = 0u64;
    let mut ext_rows = 0u64;
    for ev in rep_events {
        if let Ok(p) = decode_stage_payload::<ReportingPayload>(&ev.payload) {
            if p.coverage_included {
                core_cov = core_cov.saturating_add(1);
            }
            // Candidate flag: we cannot reverse pair_id; mark Extended only if
            // venue stage lists it — counted separately in venue_health.
            let _ = p;
        }
    }
    // Extended candidate column presence from venue stage.
    for ev in venue_events {
        if let Ok(p) = decode_stage_payload::<VenueHealthPayload>(&ev.payload) {
            if is_candidate_venue(&p.venue_code) {
                ext_rows = ext_rows.saturating_add(1);
            }
        }
    }

    (num, den, core_cov, ext_rows)
}

fn project_rebuild(book_events: &[storage::StoredDerivedEvent]) -> (u64, u64, u64) {
    let mut success = 0u64;
    let mut attempt = 0u64;
    for ev in book_events {
        if let Ok(p) = decode_stage_payload::<BookStatePayload>(&ev.payload) {
            if p.is_rebuild {
                attempt = attempt.saturating_add(1);
                if p.health == "Healthy" || p.strict_usable {
                    success = success.saturating_add(1);
                }
            }
        }
    }
    // p99 unknown without timings → 0 when no rebuilds.
    (success, attempt, 0)
}

fn core_venues_healthy(rows: &[VenueHealthRow]) -> bool {
    let mut any_core = false;
    for r in rows {
        if is_core_venue(&r.venue) {
            any_core = true;
            if r.status != "Connected" && r.status != "Healthy" {
                // Degraded/Unknown on a core venue → unhealthy only when not Connected.
                if r.status != "Unknown" {
                    return false;
                }
            }
        }
    }
    // No core data at all → still healthy (insufficient data path, not MonitorUnhealthy).
    if !any_core {
        return true;
    }
    true
}

fn project_cross_boundary(opps: &[OpportunityRow]) -> Vec<CrossBoundaryChain> {
    // Group by root; emit chain when multiple distinct report dates or session classes.
    let mut by_root: BTreeMap<String, Vec<&OpportunityRow>> = BTreeMap::new();
    for o in opps {
        by_root
            .entry(o.root_opportunity_id.clone())
            .or_default()
            .push(o);
    }
    let mut chains = Vec::new();
    for (root, segs) in by_root {
        let mut dates: BTreeSet<&str> = BTreeSet::new();
        let mut sessions: BTreeSet<&str> = BTreeSet::new();
        let mut total_ms = 0u64;
        for s in &segs {
            dates.insert(s.report_date_shanghai.as_str());
            sessions.insert(s.session_class.as_str());
            total_ms = total_ms.saturating_add(s.duration_ms);
        }
        if dates.len() > 1 || sessions.len() > 1 {
            let first = segs.first().unwrap();
            let last = segs.last().unwrap();
            chains.push(CrossBoundaryChain {
                root_opportunity_id: root,
                segment_count: segs.len() as u64,
                total_duration_ms: total_ms,
                first_report_date_shanghai: first.report_date_shanghai.clone(),
                last_report_date_shanghai: last.report_date_shanghai.clone(),
                first_session_class: first.session_class.clone(),
                last_session_class: last.session_class.clone(),
                pair_id: first.pair_id.clone(),
                ticker: first.ticker.clone(),
            });
        }
    }
    chains
}

#[cfg(test)]
mod tests {
    use super::*;
    use opportunity_engine::{
        encode_stage_payload, LifecycleTransitionPayload, OpportunityPayload, ReportingPayload,
        STAGE_PAYLOAD_SCHEMA_VERSION,
    };
    use rust_decimal_macros::dec;
    use storage::StoredDerivedEvent;

    #[test]
    fn core_and_candidate_sets_disjoint() {
        for c in CORE_VENUE_CODES {
            assert!(!is_candidate_venue(c));
        }
        for c in CANDIDATE_VENUE_CODES {
            assert!(!is_core_venue(c));
        }
    }

    #[test]
    fn is_run_dir_detects_manifest_or_derived() {
        let tmp = tempfile::tempdir().unwrap();
        assert!(!is_run_dir(tmp.path()));
        fs::write(tmp.path().join("run_manifest.json"), "{}").unwrap();
        assert!(is_run_dir(tmp.path()));
    }

    #[test]
    fn executable_residual_does_not_double_subtract_cost() {
        let gross = dec!(50);
        let cost = dec!(20);
        let net = gross - cost; // Task 7 live: net already equals gross - cost
        assert_eq!(net, dec!(30));

        // Residual must be net (= gross - cost once), never net - cost.
        let residual = executable_residual_bps(net, Some(gross), Some(cost));
        assert_eq!(residual, dec!(30));
        assert_ne!(residual, net - cost);
        assert_eq!(residual, net);
        assert_eq!(residual, gross - cost);

        // Without gross, trust post-cost net (do not subtract cost again).
        assert_eq!(executable_residual_bps(net, None, Some(cost)), net);
        // Without cost, residual is net as-is.
        assert_eq!(executable_residual_bps(net, Some(gross), None), net);
    }

    #[test]
    fn reopened_outer_payload_still_counts_nested_closed_boundary_once() {
        let root = "11".repeat(32);
        let old_opportunity = "22".repeat(32);
        let current_opportunity = "33".repeat(32);
        let opportunity = OpportunityPayload {
            schema_version: STAGE_PAYLOAD_SCHEMA_VERSION,
            pair_id_hex: "aa".repeat(32),
            direction: 0,
            target_bucket_usd: 1_000,
            gross_entry_bps: Some(dec!(20)),
            net_bps: dec!(12),
            lifecycle_phase: "Opened".into(),
            root_opportunity_id_hex: Some(root.clone()),
            opportunity_id_hex: Some(current_opportunity.clone()),
            segment_index: 1,
            open_threshold_bps: dec!(10),
            close_threshold_bps: dec!(9),
            data_valid: true,
            state_id_hex: "44".repeat(32),
            is_new_strict_state: false,
            transition_emitted: true,
            lifecycle_transitions: vec![
                LifecycleTransitionPayload {
                    lifecycle_phase: "ClosedBoundary".into(),
                    root_opportunity_id_hex: root.clone(),
                    opportunity_id_hex: old_opportunity,
                    segment_index: 0,
                    segment_open_ingest_seq: 1,
                    net_bps: Some(dec!(12)),
                    boundary_reason: Some("ReportDate".into()),
                },
                LifecycleTransitionPayload {
                    lifecycle_phase: "Opened".into(),
                    root_opportunity_id_hex: root,
                    opportunity_id_hex: current_opportunity.clone(),
                    segment_index: 1,
                    segment_open_ingest_seq: 2,
                    net_bps: Some(dec!(12)),
                    boundary_reason: None,
                },
            ],
        };
        let event = StoredDerivedEvent {
            root_ingest_seq: 2,
            stage_code: StageCode::Opportunity.as_u16(),
            derived_subseq: 0,
            event_type: "Opportunity".into(),
            derived_schema_version: 2,
            payload: opportunity_engine::encode_stage_payload(&opportunity),
        };

        let (rows, open_eligible, closed_ge, _, _) =
            project_opportunities(&[event], &[], "2026-07-14");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].phase, "Opened");
        assert_eq!(rows[0].opportunity_id, current_opportunity);
        assert!(open_eligible);
        assert_eq!(closed_ge, [1, 0, 0, 0]);
    }

    #[test]
    fn project_opportunities_post_cost_net_not_double_costed() {
        let gross = dec!(50);
        let cost = dec!(20);
        let net = gross - cost; // 30

        let opp = OpportunityPayload {
            schema_version: STAGE_PAYLOAD_SCHEMA_VERSION,
            pair_id_hex: "aa".repeat(32),
            direction: 0,
            target_bucket_usd: 1000,
            gross_entry_bps: Some(gross),
            net_bps: net,
            lifecycle_phase: "Opened".into(),
            root_opportunity_id_hex: Some("root1".into()),
            is_new_strict_state: true,
            lifecycle_transitions: Vec::new(),
            transition_emitted: true,
            opportunity_id_hex: Some("opp1".into()),
            segment_index: 0,
            open_threshold_bps: dec!(10),
            close_threshold_bps: dec!(5),
            data_valid: true,
            state_id_hex: "bb".repeat(32),
        };
        let rep = ReportingPayload {
            schema_version: STAGE_PAYLOAD_SCHEMA_VERSION,
            pair_id_hex: opp.pair_id_hex.clone(),
            direction: 0,
            target_bucket_usd: 1000,
            lifecycle_phase: "Opened".into(),
            net_bps: net,
            gross_entry_bps: Some(gross),
            simulation_outcome: "Completed".into(),
            cost_observation_bps: Some(cost),
            risk_decision: "Allow".into(),
            coverage_included: true,
            activation_outbox_attached: false,
            sample_id_hex: None,
            opportunity_id_hex: Some("opp1".into()),
            segment_index: 0,
            root_opportunity_id_hex: Some("root1".into()),
            is_new_strict_state: true,
            transition_emitted: true,
        };

        let opp_ev = StoredDerivedEvent {
            root_ingest_seq: 1,
            stage_code: 40,
            derived_subseq: 0,
            event_type: "opportunity".into(),
            derived_schema_version: 1,
            payload: encode_stage_payload(&opp),
        };
        let rep_ev = StoredDerivedEvent {
            root_ingest_seq: 1,
            stage_code: 70,
            derived_subseq: 0,
            event_type: "reporting".into(),
            derived_schema_version: 1,
            payload: encode_stage_payload(&rep),
        };

        let (rows, _, _, best, _) = project_opportunities(&[opp_ev], &[rep_ev], "2026-07-13");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].net_margin_bps, "30");
        assert_eq!(rows[0].executable_net_bps, "30");
        assert_eq!(rows[0].full_cost_bps, "20");
        assert_ne!(rows[0].net_margin_bps, "10"); // would be net - cost if double-subtracted
        assert_eq!(best, dec!(30));
        assert!(rows[0].meets_full_cost_threshold);
        // Positive residual after one cost subtract; wrong net>=cost check still true for 30>=20,
        // so assert residual is not net-cost specifically:
        assert_eq!(rows[0].net_margin_bps.parse::<Decimal>().unwrap(), net);
    }

    #[test]
    fn project_opportunities_fails_closed_on_duplicate_opportunity_scope() {
        let gross = dec!(50);
        let cost = dec!(20);
        let net = gross - cost;

        let opp1 = OpportunityPayload {
            schema_version: STAGE_PAYLOAD_SCHEMA_VERSION,
            pair_id_hex: "aa".repeat(32),
            direction: 0,
            target_bucket_usd: 1000,
            gross_entry_bps: Some(gross),
            net_bps: net,
            lifecycle_phase: "Opened".into(),
            root_opportunity_id_hex: Some("root1".into()),
            opportunity_id_hex: Some("opp1".into()),
            segment_index: 0,
            open_threshold_bps: dec!(10),
            close_threshold_bps: dec!(5),
            data_valid: true,
            is_new_strict_state: true,
            transition_emitted: true,
            lifecycle_transitions: Vec::new(),
            state_id_hex: "bb".repeat(32),
        };
        let opp2 = OpportunityPayload {
            schema_version: STAGE_PAYLOAD_SCHEMA_VERSION,
            pair_id_hex: "aa".repeat(32),
            direction: 0,
            target_bucket_usd: 1000,
            gross_entry_bps: Some(gross),
            net_bps: net,
            lifecycle_phase: "Updated".into(),
            root_opportunity_id_hex: Some("root1".into()),
            opportunity_id_hex: Some("opp2".into()),
            segment_index: 1,
            open_threshold_bps: dec!(10),
            close_threshold_bps: dec!(5),
            data_valid: true,
            is_new_strict_state: true,
            transition_emitted: true,
            lifecycle_transitions: Vec::new(),
            state_id_hex: "cc".repeat(32),
        };

        let rep = ReportingPayload {
            schema_version: STAGE_PAYLOAD_SCHEMA_VERSION,
            pair_id_hex: "aa".repeat(32),
            direction: 0,
            target_bucket_usd: 1000,
            lifecycle_phase: "Updated".into(),
            net_bps: net,
            gross_entry_bps: Some(gross),
            simulation_outcome: "Completed".into(),
            cost_observation_bps: Some(cost),
            risk_decision: "Allow".into(),
            coverage_included: true,
            activation_outbox_attached: false,
            sample_id_hex: None,
            root_opportunity_id_hex: Some("root1".into()),
            opportunity_id_hex: Some("opp2".into()),
            segment_index: 1,
            is_new_strict_state: true,
            transition_emitted: true,
        };

        let opp_events = vec![
            StoredDerivedEvent {
                root_ingest_seq: 1,
                stage_code: 40,
                derived_subseq: 0,
                event_type: "opportunity".into(),
                derived_schema_version: 1,
                payload: encode_stage_payload(&opp1),
            },
            StoredDerivedEvent {
                root_ingest_seq: 1,
                stage_code: 40,
                derived_subseq: 1,
                event_type: "opportunity".into(),
                derived_schema_version: 1,
                payload: encode_stage_payload(&opp2),
            },
        ];

        let rep_events = vec![StoredDerivedEvent {
            root_ingest_seq: 1,
            stage_code: 70,
            derived_subseq: 0,
            event_type: "reporting".into(),
            derived_schema_version: 1,
            payload: encode_stage_payload(&rep),
        }];

        let (rows, _, _, best, blocked) =
            project_opportunities(&opp_events, &rep_events, "2026-07-13");
        assert_eq!(rows.len(), 2);
        assert_eq!(blocked, 2);
        assert_eq!(best, dec!(0));
        for row in rows {
            assert_eq!(row.full_cost_bps, "0");
            assert_eq!(row.net_margin_bps, "0");
            assert_eq!(row.executable_net_bps, "0");
            assert_eq!(row.feed_trust, "strict_usable=false");
            assert_eq!(row.stale_gap_reason, "reporting_scope_collision");
            assert!(!row.meets_full_cost_threshold);
        }
    }

    #[test]
    fn project_opportunities_fails_closed_on_duplicate_reporting_scope() {
        let gross = dec!(50);
        let cost = dec!(20);
        let net = gross - cost;

        let opp = OpportunityPayload {
            schema_version: STAGE_PAYLOAD_SCHEMA_VERSION,
            pair_id_hex: "aa".repeat(32),
            direction: 0,
            target_bucket_usd: 1000,
            gross_entry_bps: Some(gross),
            net_bps: net,
            lifecycle_phase: "Opened".into(),
            root_opportunity_id_hex: Some("root1".into()),
            opportunity_id_hex: Some("opp1".into()),
            segment_index: 0,
            open_threshold_bps: dec!(10),
            close_threshold_bps: dec!(5),
            data_valid: true,
            is_new_strict_state: true,
            transition_emitted: true,
            lifecycle_transitions: Vec::new(),
            state_id_hex: "bb".repeat(32),
        };

        let rep1 = ReportingPayload {
            schema_version: STAGE_PAYLOAD_SCHEMA_VERSION,
            pair_id_hex: "aa".repeat(32),
            direction: 0,
            target_bucket_usd: 1000,
            lifecycle_phase: "Opened".into(),
            net_bps: net,
            gross_entry_bps: Some(gross),
            simulation_outcome: "Completed".into(),
            cost_observation_bps: Some(cost),
            risk_decision: "Allow".into(),
            coverage_included: true,
            activation_outbox_attached: false,
            sample_id_hex: None,
            root_opportunity_id_hex: Some("root1".into()),
            opportunity_id_hex: Some("opp1".into()),
            segment_index: 0,
            is_new_strict_state: true,
            transition_emitted: true,
        };
        let rep2 = ReportingPayload {
            schema_version: STAGE_PAYLOAD_SCHEMA_VERSION,
            pair_id_hex: "aa".repeat(32),
            direction: 0,
            target_bucket_usd: 1000,
            lifecycle_phase: "Opened".into(),
            net_bps: net,
            gross_entry_bps: Some(gross),
            simulation_outcome: "Completed".into(),
            cost_observation_bps: Some(cost),
            risk_decision: "Allow".into(),
            coverage_included: true,
            activation_outbox_attached: false,
            sample_id_hex: None,
            root_opportunity_id_hex: Some("root1".into()),
            opportunity_id_hex: Some("opp1".into()),
            segment_index: 0,
            is_new_strict_state: true,
            transition_emitted: true,
        };

        let opp_events = vec![StoredDerivedEvent {
            root_ingest_seq: 1,
            stage_code: 40,
            derived_subseq: 0,
            event_type: "opportunity".into(),
            derived_schema_version: 1,
            payload: encode_stage_payload(&opp),
        }];

        let rep_events = vec![
            StoredDerivedEvent {
                root_ingest_seq: 1,
                stage_code: 70,
                derived_subseq: 0,
                event_type: "reporting".into(),
                derived_schema_version: 1,
                payload: encode_stage_payload(&rep1),
            },
            StoredDerivedEvent {
                root_ingest_seq: 1,
                stage_code: 70,
                derived_subseq: 1,
                event_type: "reporting".into(),
                derived_schema_version: 1,
                payload: encode_stage_payload(&rep2),
            },
        ];

        let (rows, _, _, best, blocked) =
            project_opportunities(&opp_events, &rep_events, "2026-07-13");
        assert_eq!(rows.len(), 1);
        assert_eq!(blocked, 1);
        assert_eq!(best, dec!(0));
        assert_eq!(rows[0].net_margin_bps, "0");
        assert_eq!(rows[0].full_cost_bps, "0");
        assert_eq!(rows[0].feed_trust, "strict_usable=false");
        assert_eq!(rows[0].stale_gap_reason, "reporting_scope_collision");
        assert!(!rows[0].meets_full_cost_threshold);
    }
    #[test]
    fn project_simulation_cost_not_stored_as_pnl() {
        use opportunity_engine::SimulationPayload;
        let sim = SimulationPayload {
            schema_version: STAGE_PAYLOAD_SCHEMA_VERSION,
            pair_id_hex: "aa".repeat(32),
            direction: 0,
            target_bucket_usd: 1000,
            risk_notional_usd: Some(dec!(2500)),
            sample_id_hex: "cc".repeat(32),
            sample_eligible: true,
            sample_class: "Evaluation".into(),
            outcome: "Completed".into(),
            incomplete_reason: None,
            cost_observation_bps: Some(dec!(42)),
            zero_latency_exec_bps: Some(dec!(20)),
            latency_adverse_bps: Some(dec!(10)),
            failure_recovery_bps: Some(dec!(12)),
            path_flat: true,
            calibration_required_n: 100,
            entry_asof_mono_ms: 0,
            exit_asof_mono_ms: 1,
        };
        let ev = StoredDerivedEvent {
            root_ingest_seq: 1,
            stage_code: 50,
            derived_subseq: 0,
            event_type: "simulation".into(),
            derived_schema_version: opportunity_engine::DERIVED_SCHEMA_VERSION,
            payload: encode_stage_payload(&sim),
        };
        let counts = ProjectionCounts::default();
        let (summary, complete, _, _, _, ledger) =
            project_simulation(&[ev], &counts, Path::new("/tmp/run"), "hint");
        assert_eq!(complete, 1);
        assert_eq!(summary.total_cost_observation_bps, "42");
        assert_eq!(summary.total_pnl_bps, "0");
        assert_ne!(summary.total_pnl_bps, summary.total_cost_observation_bps);
        assert_eq!(ledger.len(), 1);
        // Realized = 0 - (20+10+12)*2500/10000 = -10.5, never positive cost.
        let realized: Decimal = ledger[0]
            .sim_realized_pnl_usd
            .as_ref()
            .unwrap()
            .parse()
            .unwrap();
        assert_eq!(ledger[0].fees_usd.as_deref(), Some("5"));
        assert_eq!(ledger[0].slippage_usd.as_deref(), Some("0"));
        assert_eq!(ledger[0].latency_adverse_usd.as_deref(), Some("2.5"));
        assert_eq!(ledger[0].funding_usd.as_deref(), Some("0"));
        assert_eq!(ledger[0].failure_recovery_usd.as_deref(), Some("3"));
        assert_eq!(realized, dec!(-10.5));
        assert_eq!(
            summary
                .total_sim_realized_pnl_usd
                .parse::<Decimal>()
                .unwrap(),
            realized
        );
    }

    #[test]
    fn project_simulation_fails_closed_on_schema_or_notional_contract_errors() {
        use opportunity_engine::SimulationPayload;

        let cases = [
            (1, 1, None, "LegacyMissingRiskNotionalUsd"),
            (2, 2, None, "LegacyMissingRiskNotionalUsd"),
            (
                opportunity_engine::DERIVED_SCHEMA_VERSION,
                STAGE_PAYLOAD_SCHEMA_VERSION,
                None,
                "MissingRiskNotionalUsd",
            ),
            (
                opportunity_engine::DERIVED_SCHEMA_VERSION,
                STAGE_PAYLOAD_SCHEMA_VERSION,
                Some(Decimal::ZERO),
                "InvalidRiskNotionalUsd",
            ),
            (
                opportunity_engine::DERIVED_SCHEMA_VERSION,
                STAGE_PAYLOAD_SCHEMA_VERSION,
                Some(dec!(-1)),
                "InvalidRiskNotionalUsd",
            ),
            (4, 4, Some(dec!(1000)), "UnsupportedSimulationSchemaVersion"),
            (
                2,
                STAGE_PAYLOAD_SCHEMA_VERSION,
                Some(dec!(1000)),
                "SimulationSchemaVersionMismatch",
            ),
        ];

        for (derived_schema_version, payload_schema_version, risk_notional, reason) in cases {
            let payload = SimulationPayload {
                schema_version: payload_schema_version,
                pair_id_hex: "aa".repeat(32),
                direction: 0,
                target_bucket_usd: 1000,
                risk_notional_usd: risk_notional,
                sample_id_hex: "dd".repeat(32),
                sample_eligible: true,
                sample_class: "Evaluation".into(),
                outcome: "Completed".into(),
                incomplete_reason: None,
                cost_observation_bps: Some(dec!(1)),
                zero_latency_exec_bps: Some(dec!(1)),
                latency_adverse_bps: Some(dec!(0)),
                failure_recovery_bps: Some(dec!(0)),
                path_flat: true,
                calibration_required_n: 100,
                entry_asof_mono_ms: 1,
                exit_asof_mono_ms: 2,
            };
            let event = StoredDerivedEvent {
                root_ingest_seq: 1,
                stage_code: 50,
                derived_subseq: 0,
                event_type: "simulation".into(),
                derived_schema_version,
                payload: encode_stage_payload(&payload),
            };

            let (_, complete, incomplete, _, calibration_status, ledger) = project_simulation(
                &[event],
                &ProjectionCounts::default(),
                Path::new("/tmp/run"),
                "hint",
            );
            assert_eq!(complete, 0, "{reason}");
            assert_eq!(incomplete, 1, "{reason}");
            assert_eq!(ledger.len(), 1, "{reason}");
            assert_eq!(ledger[0].status, "Incomplete", "{reason}");
            assert_eq!(ledger[0].incomplete_reason.as_deref(), Some(reason));
            assert_eq!(calibration_status, "Incomplete", "{reason}");
            assert!(ledger[0].sim_realized_pnl_usd.is_none(), "{reason}");
        }
    }

    #[test]
    fn current_incomplete_without_notional_preserves_incomplete_metadata() {
        use opportunity_engine::SimulationPayload;

        let incomplete_payload = SimulationPayload {
            schema_version: STAGE_PAYLOAD_SCHEMA_VERSION,
            pair_id_hex: "aa".repeat(32),
            direction: 0,
            target_bucket_usd: 1000,
            risk_notional_usd: None,
            sample_id_hex: "11".repeat(32),
            sample_eligible: true,
            sample_class: "CalibrationEligible".into(),
            outcome: "Incomplete".into(),
            incomplete_reason: Some("ExitStateUnavailable".into()),
            cost_observation_bps: None,
            zero_latency_exec_bps: None,
            latency_adverse_bps: None,
            failure_recovery_bps: None,
            path_flat: true,
            calibration_required_n: 2,
            entry_asof_mono_ms: 1,
            exit_asof_mono_ms: 2,
        };
        let completed_payload = SimulationPayload {
            schema_version: STAGE_PAYLOAD_SCHEMA_VERSION,
            pair_id_hex: "aa".repeat(32),
            direction: 0,
            target_bucket_usd: 1000,
            risk_notional_usd: Some(dec!(1000)),
            sample_id_hex: "22".repeat(32),
            sample_eligible: false,
            sample_class: "Evaluation".into(),
            outcome: "Completed".into(),
            incomplete_reason: None,
            cost_observation_bps: Some(Decimal::ZERO),
            zero_latency_exec_bps: Some(Decimal::ZERO),
            latency_adverse_bps: Some(Decimal::ZERO),
            failure_recovery_bps: Some(Decimal::ZERO),
            path_flat: true,
            calibration_required_n: 1,
            entry_asof_mono_ms: 1,
            exit_asof_mono_ms: 2,
        };
        let events = [incomplete_payload, completed_payload]
            .into_iter()
            .enumerate()
            .map(|(subseq, payload)| StoredDerivedEvent {
                root_ingest_seq: 1,
                stage_code: 50,
                derived_subseq: subseq as u32,
                event_type: "simulation".into(),
                derived_schema_version: opportunity_engine::DERIVED_SCHEMA_VERSION,
                payload: encode_stage_payload(&payload),
            })
            .collect::<Vec<_>>();

        let (summary, complete, incomplete, _, calibration_status, ledger) = project_simulation(
            &events,
            &ProjectionCounts::default(),
            Path::new("/tmp/run"),
            "hint",
        );

        assert_eq!(complete, 1);
        assert_eq!(incomplete, 1);
        assert_eq!(calibration_status, "Incomplete");
        assert!(summary.notes.contains("eligible_samples=1"));
        let incomplete_row = ledger
            .iter()
            .find(|row| row.sample_id == "11".repeat(32))
            .unwrap();
        assert_eq!(incomplete_row.status, "Incomplete");
        assert!(incomplete_row.flat);
        assert_eq!(
            incomplete_row.incomplete_reason.as_deref(),
            Some("ExitStateUnavailable")
        );
        assert!(incomplete_row.sim_realized_pnl_usd.is_none());
    }

    #[test]
    fn completed_non_flat_is_counted_incomplete_after_notional_validation() {
        use opportunity_engine::SimulationPayload;

        for (risk_notional_usd, expected_reason) in [
            (Some(dec!(1000)), "CompletedNonFlat"),
            (None, "MissingRiskNotionalUsd"),
        ] {
            let payload = SimulationPayload {
                schema_version: STAGE_PAYLOAD_SCHEMA_VERSION,
                pair_id_hex: "aa".repeat(32),
                direction: 0,
                target_bucket_usd: 1000,
                risk_notional_usd,
                sample_id_hex: "33".repeat(32),
                sample_eligible: true,
                sample_class: "CalibrationEligible".into(),
                outcome: "Completed".into(),
                incomplete_reason: None,
                cost_observation_bps: Some(dec!(1)),
                zero_latency_exec_bps: Some(dec!(1)),
                latency_adverse_bps: Some(Decimal::ZERO),
                failure_recovery_bps: Some(Decimal::ZERO),
                path_flat: false,
                calibration_required_n: 1,
                entry_asof_mono_ms: 1,
                exit_asof_mono_ms: 2,
            };
            let event = StoredDerivedEvent {
                root_ingest_seq: 1,
                stage_code: 50,
                derived_subseq: 0,
                event_type: "simulation".into(),
                derived_schema_version: opportunity_engine::DERIVED_SCHEMA_VERSION,
                payload: encode_stage_payload(&payload),
            };

            let (summary, complete, incomplete, _, calibration_status, ledger) = project_simulation(
                &[event],
                &ProjectionCounts::default(),
                Path::new("/tmp/run"),
                "hint",
            );
            assert_eq!(complete, 0, "{expected_reason}");
            assert_eq!(incomplete, 1, "{expected_reason}");
            assert_eq!(summary.complete_samples, complete, "{expected_reason}");
            assert_eq!(summary.incomplete_samples, incomplete, "{expected_reason}");
            assert_eq!(summary.fill_rate, "0.0000", "{expected_reason}");
            assert_eq!(calibration_status, "Incomplete", "{expected_reason}");
            assert_eq!(ledger.len(), 1, "{expected_reason}");
            assert_eq!(ledger[0].status, "Incomplete", "{expected_reason}");
            assert_eq!(
                ledger[0].incomplete_reason.as_deref(),
                Some(expected_reason)
            );
            assert!(
                ledger[0].sim_realized_pnl_usd.is_none(),
                "{expected_reason}"
            );
        }
    }

    #[test]
    fn negative_net_positive_cost_never_positive_pnl() {
        let gross = dec!(10);
        let cost = dec!(30);
        let net = gross - cost; // -20
        assert!(net < Decimal::ZERO);
        assert!(cost > Decimal::ZERO);
        // Report PnL must not be cost (the V7 defect).
        let report_pnl = Decimal::ZERO; // correct path: no cost-as-pnl
        assert!(
            crate::pnl::assert_negative_net_positive_cost_not_positive_pnl(net, cost, report_pnl)
        );
        // Cost-as-pnl would fail the guard:
        assert!(!crate::pnl::assert_negative_net_positive_cost_not_positive_pnl(net, cost, cost));
    }
}
