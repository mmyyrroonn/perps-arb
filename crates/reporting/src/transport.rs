//! Latency and continuity evidence reports from `transport_audit.db` (V8 Task 9).
//!
//! Diagnostic only: counts and percentiles must match direct SQL / observation
//! scans exactly. Missing audit DB is reported as absent so V8 reports conclude
//! `DataInsufficient`.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::Path;
use storage::{
    paths, ObservationRow, ShadowMatchRow, StoredClockSample, StoredObservation, StoredShadowMatch,
    TransportAuditStore,
};

/// Sample count + p50/p95/p99/max for one latency metric (nanoseconds).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LatencyStats {
    pub sample_count: u64,
    pub p50_ns: u64,
    pub p95_ns: u64,
    pub p99_ns: u64,
    pub max_ns: u64,
}

/// Full latency report content (rendered to `latency_report.md`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LatencyReport {
    pub transport_audit_present: bool,
    pub observation_count: u64,
    pub inter_arrival: LatencyStats,
    /// Source age (receive_wall − source_event_time) only when clock quality is Valid.
    pub source_age_clock_valid: LatencyStats,
    pub parse: LatencyStats,
    pub ingress: LatencyStats,
    pub actor: LatencyStats,
    pub derived: LatencyStats,
    pub ping_rtt: LatencyStats,
    pub queue_block: LatencyStats,
    pub notes: String,
}

/// Continuity counters for `continuity_report.md`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContinuityReport {
    pub transport_audit_present: bool,
    pub acks: u64,
    pub first_snapshots: u64,
    pub updates: u64,
    pub gaps: u64,
    pub duplicates: u64,
    pub reconnects: u64,
    pub rebuilds: u64,
    /// Counts by shadow `match_kind`.
    pub shadow_classifications: BTreeMap<String, u64>,
    /// Windows where both primary and shadow had non-empty cursors/hashes.
    pub overlap_windows: u64,
    pub stale_intervals: u64,
    pub blocked_opportunities: u64,
    pub notes: String,
}

/// Errors loading transport evidence.
#[derive(Debug, thiserror::Error)]
pub enum TransportReportError {
    #[error("storage: {0}")]
    Storage(#[from] storage::StorageError),
    #[error("{0}")]
    Other(String),
}

pub type TransportReportResult<T> = Result<T, TransportReportError>;

/// True when `transport_audit.db` exists under the run directory.
pub fn transport_audit_exists(run_dir: &Path) -> bool {
    paths::transport_audit_db(run_dir).is_file()
}

/// Load latency + continuity evidence from a run directory.
///
/// When the audit DB is missing, returns empty reports with
/// `transport_audit_present = false` (no error — V8 conclusion handling is
/// done by the daily writer).
pub fn load_transport_evidence(
    run_dir: &Path,
    blocked_opportunities: u64,
) -> TransportReportResult<(LatencyReport, ContinuityReport)> {
    let path = paths::transport_audit_db(run_dir);
    if !path.is_file() {
        let lat = LatencyReport {
            transport_audit_present: false,
            notes: format!("missing {}", path.display()),
            ..Default::default()
        };
        let cont = ContinuityReport {
            transport_audit_present: false,
            blocked_opportunities,
            notes: format!("missing {}", path.display()),
            ..Default::default()
        };
        return Ok((lat, cont));
    }

    let store = TransportAuditStore::open(&path)?;
    let observations = store.list_observations()?;
    let shadows = store.list_shadow_matches()?;
    let clocks = store.list_clock_samples()?;

    let latency = project_latency(&observations, &clocks);
    let continuity = project_continuity(&observations, &shadows, &clocks, blocked_opportunities);
    Ok((latency, continuity))
}

fn project_latency(
    observations: &[StoredObservation],
    clocks: &[StoredClockSample],
) -> LatencyReport {
    let mut inter_arrival_samples: Vec<u64> = Vec::new();
    let mut parse_samples: Vec<u64> = Vec::new();
    let mut queue_block_samples: Vec<u64> = Vec::new();
    let mut ping_rtt_samples: Vec<u64> = Vec::new();
    let mut source_age_samples: Vec<u64> = Vec::new();

    // Per exact parsed feed: last DataFrame receive mono for inter-arrival.
    let mut last_data_mono: BTreeMap<(String, String, String, String, u64), u128> = BTreeMap::new();
    // Outstanding ApplicationPingSent mono by (connection_id, generation).
    let mut pending_ping: BTreeMap<(String, u64), u128> = BTreeMap::new();

    for sto in observations {
        let o = &sto.row;
        match o.kind.as_str() {
            "DataFrameReceived" if o.detail_code.as_deref() == Some("parsed_canonical_book") => {
                if let Some(recv) = o.receive_monotonic_ns {
                    let key = (
                        o.venue_code.clone(),
                        o.instrument.clone().unwrap_or_default(),
                        o.connection_id.clone(),
                        o.role.clone(),
                        o.generation,
                    );
                    if let Some(prev) = last_data_mono.get(&key) {
                        if recv >= *prev {
                            inter_arrival_samples.push((recv - *prev) as u64);
                        }
                    }
                    last_data_mono.insert(key, recv);

                    if let Some(parse) = o.parse_done_monotonic_ns {
                        if parse >= recv {
                            parse_samples.push((parse - recv) as u64);
                        }
                    }
                }
            }
            "ApplicationPingSent" => {
                if let Some(mono) = o.receive_monotonic_ns.or(Some(o.recorded_mono_ns)) {
                    pending_ping.insert((o.connection_id.clone(), o.generation), mono);
                }
            }
            "ApplicationPongReceived" => {
                if let Some(pong) = o.receive_monotonic_ns.or(Some(o.recorded_mono_ns)) {
                    let key = (o.connection_id.clone(), o.generation);
                    if let Some(ping) = pending_ping.remove(&key) {
                        if pong >= ping {
                            ping_rtt_samples.push((pong - ping) as u64);
                        }
                    }
                }
            }
            "QueueBlocked" => {
                if let (Some(enq), Some(deq)) = (o.enqueue_mono_ns, o.dequeue_mono_ns) {
                    if deq >= enq {
                        queue_block_samples.push((deq - enq) as u64);
                    }
                }
            }
            _ => {}
        }
    }

    // Exact exchange-offset ClockSample rows are the authoritative source-age
    // evidence. Validity is evaluated per row, never leaked globally across feeds.
    for c in clocks {
        if c.row.sample_kind.starts_with("exchange_offset:") && c.row.quality == "Valid" {
            if let Some(age) = c.row.source_age_ns {
                if age >= 0 {
                    source_age_samples.push(age as u64);
                }
            }
        }
    }

    LatencyReport {
        transport_audit_present: true,
        observation_count: observations.len() as u64,
        inter_arrival: latency_stats(&inter_arrival_samples),
        source_age_clock_valid: latency_stats(&source_age_samples),
        parse: latency_stats(&parse_samples),
        // Ingress / actor / derived stages are not yet stamped on audit rows.
        ingress: LatencyStats::default(),
        actor: LatencyStats::default(),
        derived: LatencyStats::default(),
        ping_rtt: latency_stats(&ping_rtt_samples),
        queue_block: latency_stats(&queue_block_samples),
        notes: format!(
            "observations={} clock_valid_samples={}",
            observations.len(),
            clocks
                .iter()
                .filter(|c| {
                    c.row.sample_kind.starts_with("exchange_offset:") && c.row.quality == "Valid"
                })
                .count()
        ),
    }
}

fn project_continuity(
    observations: &[StoredObservation],
    shadows: &[StoredShadowMatch],
    clocks: &[StoredClockSample],
    blocked_opportunities: u64,
) -> ContinuityReport {
    let mut acks = 0u64;
    let mut first_snapshots = 0u64;
    let mut updates = 0u64;
    let mut gaps = 0u64;
    let mut duplicates = 0u64;
    let mut reconnects = 0u64;
    let mut rebuilds = 0u64;
    let mut stale_intervals = 0u64;

    // Subscribe acknowledgements are connection-scoped because multiplexed venue
    // sessions emit instrumentless acks. First snapshots remain exact-feed scoped.
    let mut ack_seen: BTreeMap<(String, String, String, u64), bool> = BTreeMap::new();
    let mut first_snap_seen: BTreeMap<(String, String, String, u64), bool> = BTreeMap::new();

    for sto in observations {
        let o = &sto.row;
        let connection_key = (
            o.venue_code.clone(),
            o.connection_id.clone(),
            o.role.clone(),
            o.generation,
        );
        let feed_key = (
            o.venue_code.clone(),
            o.instrument.clone().unwrap_or_default(),
            o.role.clone(),
            o.generation,
        );
        match o.kind.as_str() {
            "SubscribeAck" => {
                acks = acks.saturating_add(1);
                ack_seen.insert(connection_key, true);
            }
            "DataFrameReceived" if o.detail_code.as_deref() == Some("parsed_canonical_book") => {
                updates = updates.saturating_add(1);
                let acked = ack_seen.get(&connection_key).copied().unwrap_or(false);
                let already = first_snap_seen.get(&feed_key).copied().unwrap_or(false);
                let detail_first = o
                    .detail_code
                    .as_deref()
                    .is_some_and(|d| d.contains("FirstSnapshot") || d.contains("snapshot"));
                if !already && (acked || detail_first) {
                    first_snapshots = first_snapshots.saturating_add(1);
                    first_snap_seen.insert(feed_key, true);
                }
            }
            "SequenceGap" => gaps = gaps.saturating_add(1),
            "Duplicate" => duplicates = duplicates.saturating_add(1),
            "ReconnectScheduled" => reconnects = reconnects.saturating_add(1),
            "Disconnected" => {
                // Disconnected followed by reconnect path; count as reconnect intent too.
            }
            _ => {}
        }
        if let Some(d) = o.detail_code.as_deref() {
            if d.contains("Rebuild") || d.contains("rebuild") {
                rebuilds = rebuilds.saturating_add(1);
            }
            if d.contains("Stale") || d.contains("stale") {
                stale_intervals = stale_intervals.saturating_add(1);
            }
        }
    }

    let mut shadow_classifications: BTreeMap<String, u64> = BTreeMap::new();
    let mut overlap_windows = 0u64;
    for s in shadows {
        *shadow_classifications
            .entry(s.row.match_kind.clone())
            .or_default() += 1;
        if shadow_has_overlap(&s.row) {
            overlap_windows = overlap_windows.saturating_add(1);
        }
    }

    // Clock sample detail for stale.
    for c in clocks {
        if c.row
            .detail
            .as_deref()
            .is_some_and(|d| d.contains("Stale") || d.contains("stale"))
        {
            stale_intervals = stale_intervals.saturating_add(1);
        }
        if c.row.sample_kind.contains("stale") || c.row.sample_kind.contains("Stale") {
            stale_intervals = stale_intervals.saturating_add(1);
        }
    }

    ContinuityReport {
        transport_audit_present: true,
        acks,
        first_snapshots,
        updates,
        gaps,
        duplicates,
        reconnects,
        rebuilds,
        shadow_classifications,
        overlap_windows,
        stale_intervals,
        blocked_opportunities,
        notes: format!(
            "observations={} shadow_matches={} clock_samples={}",
            observations.len(),
            shadows.len(),
            clocks.len()
        ),
    }
}

fn shadow_has_overlap(row: &ShadowMatchRow) -> bool {
    let both_hash = row.primary_hash.is_some() && row.shadow_hash.is_some();
    let both_cursor = row.primary_cursor.is_some() && row.shadow_cursor.is_some();
    both_hash || both_cursor || row.match_kind == "Matched"
}

/// Nearest-rank percentiles (p50/p95/p99) + max; empty → zeros.
pub fn latency_stats(samples: &[u64]) -> LatencyStats {
    if samples.is_empty() {
        return LatencyStats::default();
    }
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    let n = sorted.len();
    LatencyStats {
        sample_count: n as u64,
        p50_ns: percentile_nearest_rank(&sorted, 50),
        p95_ns: percentile_nearest_rank(&sorted, 95),
        p99_ns: percentile_nearest_rank(&sorted, 99),
        max_ns: sorted[n - 1],
    }
}

fn percentile_nearest_rank(sorted: &[u64], pct: u64) -> u64 {
    let n = sorted.len();
    if n == 0 {
        return 0;
    }
    // Nearest-rank: ceil(pct/100 * n), 1-indexed.
    let rank = (pct as usize * n).div_ceil(100);
    let idx = rank.saturating_sub(1).min(n - 1);
    sorted[idx]
}

/// Render `latency_report.md`.
pub fn render_latency_report_md(r: &LatencyReport) -> String {
    let mut md = String::new();
    md.push_str("# Latency Report\n\n");
    md.push_str(&format!(
        "- transport_audit_present: {}\n",
        r.transport_audit_present
    ));
    md.push_str(&format!("- observation_count: {}\n", r.observation_count));
    md.push_str(&format!("- notes: {}\n\n", r.notes));
    md.push_str("| metric | sample_count | p50_ns | p95_ns | p99_ns | max_ns |\n");
    md.push_str("|---|---:|---:|---:|---:|---:|\n");
    for (name, s) in [
        ("inter_arrival", &r.inter_arrival),
        ("source_age_clock_valid", &r.source_age_clock_valid),
        ("parse", &r.parse),
        ("ingress", &r.ingress),
        ("actor", &r.actor),
        ("derived", &r.derived),
        ("ping_rtt", &r.ping_rtt),
        ("queue_block", &r.queue_block),
    ] {
        md.push_str(&format!(
            "| {} | {} | {} | {} | {} | {} |\n",
            name, s.sample_count, s.p50_ns, s.p95_ns, s.p99_ns, s.max_ns
        ));
    }
    md.push('\n');
    md
}

/// Render `continuity_report.md`.
pub fn render_continuity_report_md(r: &ContinuityReport) -> String {
    let mut md = String::new();
    md.push_str("# Continuity Report\n\n");
    md.push_str(&format!(
        "- transport_audit_present: {}\n",
        r.transport_audit_present
    ));
    md.push_str(&format!("- acks: {}\n", r.acks));
    md.push_str(&format!("- first_snapshots: {}\n", r.first_snapshots));
    md.push_str(&format!("- updates: {}\n", r.updates));
    md.push_str(&format!("- gaps: {}\n", r.gaps));
    md.push_str(&format!("- duplicates: {}\n", r.duplicates));
    md.push_str(&format!("- reconnects: {}\n", r.reconnects));
    md.push_str(&format!("- rebuilds: {}\n", r.rebuilds));
    md.push_str(&format!("- overlap_windows: {}\n", r.overlap_windows));
    md.push_str(&format!("- stale_intervals: {}\n", r.stale_intervals));
    md.push_str(&format!(
        "- blocked_opportunities: {}\n",
        r.blocked_opportunities
    ));
    md.push_str("\n## Shadow classifications\n\n");
    if r.shadow_classifications.is_empty() {
        md.push_str("(none)\n");
    } else {
        for (k, v) in &r.shadow_classifications {
            md.push_str(&format!("- {k}: {v}\n"));
        }
    }
    md.push_str(&format!("\nnotes: {}\n", r.notes));
    md
}

/// Count observations of a given kind via independent SQL (equality checks).
pub fn sql_count_kind(run_dir: &Path, kind: &str) -> TransportReportResult<u64> {
    let path = paths::transport_audit_db(run_dir);
    if !path.is_file() {
        return Ok(0);
    }
    let conn =
        rusqlite::Connection::open(path).map_err(|e| TransportReportError::Other(e.to_string()))?;
    let n: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM transport_observations WHERE kind = ?1",
            [kind],
            |r| r.get(0),
        )
        .map_err(|e| TransportReportError::Other(e.to_string()))?;
    Ok(n as u64)
}

/// Count all transport observations via SQL.
pub fn sql_count_observations(run_dir: &Path) -> TransportReportResult<u64> {
    let path = paths::transport_audit_db(run_dir);
    if !path.is_file() {
        return Ok(0);
    }
    let conn =
        rusqlite::Connection::open(path).map_err(|e| TransportReportError::Other(e.to_string()))?;
    let n: i64 = conn
        .query_row("SELECT COUNT(*) FROM transport_observations", [], |r| {
            r.get(0)
        })
        .map_err(|e| TransportReportError::Other(e.to_string()))?;
    Ok(n as u64)
}

/// Helper for tests: insert a minimal observation batch into a new audit DB.
pub fn open_or_create_audit(run_dir: &Path) -> TransportReportResult<TransportAuditStore> {
    let path = paths::transport_audit_db(run_dir);
    Ok(TransportAuditStore::open(&path)?)
}

/// Build a minimal observation row for fixtures.
#[allow(clippy::too_many_arguments)]
pub fn fixture_observation(
    venue: &str,
    connection_id: &str,
    role: &str,
    generation: u64,
    kind: &str,
    receive_mono: Option<u128>,
    parse_done: Option<u128>,
    source_event_time_ns: Option<i128>,
    receive_wall: Option<i128>,
    detail: Option<&str>,
    enqueue: Option<u128>,
    dequeue: Option<u128>,
) -> ObservationRow {
    ObservationRow {
        venue_code: venue.into(),
        instrument: Some("NVDA".into()),
        connection_id: connection_id.into(),
        role: role.into(),
        generation,
        kind: kind.into(),
        source_event_time_ns,
        cursor_text: None,
        receive_wall_utc_ns: receive_wall,
        receive_monotonic_ns: receive_mono,
        parse_done_monotonic_ns: parse_done,
        raw_len: None,
        raw_blake3: None,
        detail_code: detail.map(|s| s.into()),
        semantic_ingest_seq: None,
        enqueue_mono_ns: enqueue,
        dequeue_mono_ns: dequeue,
        recorded_wall_utc_ns: receive_wall.unwrap_or(0),
        recorded_mono_ns: receive_mono.unwrap_or(0),
    }
}
