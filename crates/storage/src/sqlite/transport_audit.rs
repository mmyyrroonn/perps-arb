//! Single-owner SQLite writer for `transport_audit.db`.
//!
//! Diagnostic evidence only: full control/data observations, shadow matches,
//! clock samples, and deterministic rollups. Semantic trust decisions live in
//! the raw event log via `IngressCoordinator`; rows here may reference the
//! effective semantic `ingest_seq` when one exists.

use std::path::{Path, PathBuf};
use std::sync::Mutex;

use rusqlite::{params, Connection};

use crate::error::{StorageError, StorageResult};

/// Embedded migration for the dedicated transport audit database.
pub const MIGRATION_002: &str = include_str!("../../migrations/002_transport_audit.sql");

/// One transport observation row for insert / read-back.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObservationRow {
    pub venue_code: String,
    pub instrument: Option<String>,
    pub connection_id: String,
    pub role: String,
    pub generation: u64,
    pub kind: String,
    pub source_event_time_ns: Option<i128>,
    pub cursor_text: Option<String>,
    pub receive_wall_utc_ns: Option<i128>,
    pub receive_monotonic_ns: Option<u128>,
    pub parse_done_monotonic_ns: Option<u128>,
    pub raw_len: Option<u64>,
    pub raw_blake3: Option<[u8; 32]>,
    pub detail_code: Option<String>,
    pub semantic_ingest_seq: Option<u64>,
    pub enqueue_mono_ns: Option<u128>,
    pub dequeue_mono_ns: Option<u128>,
    pub recorded_wall_utc_ns: i128,
    pub recorded_mono_ns: u128,
}

/// Stored observation including auto-assigned primary key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredObservation {
    pub id: i64,
    pub row: ObservationRow,
}

/// Shadow primary/shadow match row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShadowMatchRow {
    pub venue_code: String,
    pub instrument: String,
    pub primary_generation: u64,
    pub shadow_generation: u64,
    pub match_kind: String,
    pub primary_hash: Option<[u8; 32]>,
    pub shadow_hash: Option<[u8; 32]>,
    pub primary_cursor: Option<String>,
    pub shadow_cursor: Option<String>,
    pub window_start_mono_ns: Option<u128>,
    pub window_end_mono_ns: Option<u128>,
    pub semantic_ingest_seq: Option<u64>,
    pub recorded_wall_utc_ns: i128,
    pub recorded_mono_ns: u128,
}

/// Stored shadow match with id.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredShadowMatch {
    pub id: i64,
    pub row: ShadowMatchRow,
}

/// Clock quality sample row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClockSampleRow {
    pub sample_kind: String,
    pub quality: String,
    pub offset_ns: Option<i64>,
    pub source_age_ns: Option<i64>,
    pub detail: Option<String>,
    pub semantic_ingest_seq: Option<u64>,
    pub recorded_wall_utc_ns: i128,
    pub recorded_mono_ns: u128,
}

/// Stored clock sample with id.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredClockSample {
    pub id: i64,
    pub row: ClockSampleRow,
}

/// Deterministic latency / continuity rollup row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RollupRow {
    pub venue_code: String,
    pub instrument: Option<String>,
    pub role: Option<String>,
    pub window_start_mono_ns: u128,
    pub window_end_mono_ns: u128,
    pub observation_count: u64,
    pub data_frame_count: u64,
    pub gap_count: u64,
    pub queue_blocked_count: u64,
    pub p50_socket_to_parse_ns: Option<u64>,
    pub p99_socket_to_parse_ns: Option<u64>,
    pub p50_inter_arrival_ns: Option<u64>,
    pub p99_inter_arrival_ns: Option<u64>,
    pub rollup_hash: [u8; 32],
    pub recorded_wall_utc_ns: i128,
    pub recorded_mono_ns: u128,
}

/// Stored rollup with id.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredRollup {
    pub id: i64,
    pub row: RollupRow,
}

/// Multi-row atomic write batch (single SQLite transaction).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AuditBatch {
    pub observations: Vec<ObservationRow>,
    pub shadow_matches: Vec<ShadowMatchRow>,
    pub clock_samples: Vec<ClockSampleRow>,
    pub rollups: Vec<RollupRow>,
}

/// Single-writer audit store for `transport_audit.db`.
pub struct TransportAuditStore {
    path: PathBuf,
    conn: Mutex<Connection>,
}

impl TransportAuditStore {
    /// Open or create the audit DB at `path`, applying migration 002 when empty.
    pub fn open(path: &Path) -> StorageResult<Self> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent).map_err(|e| StorageError::io(parent, e))?;
            }
        }
        let conn = Connection::open(path)?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        apply_migration_if_needed(&conn)?;
        Ok(Self {
            path: path.to_path_buf(),
            conn: Mutex::new(conn),
        })
    }

    /// Path to the SQLite file.
    pub fn path(&self) -> &Path {
        &self.path
    }

    fn lock(&self) -> StorageResult<std::sync::MutexGuard<'_, Connection>> {
        self.conn
            .lock()
            .map_err(|_| StorageError::Path("transport audit mutex poisoned".into()))
    }

    /// Insert one observation; returns row id.
    pub fn insert_observation(&self, row: &ObservationRow) -> StorageResult<i64> {
        let conn = self.lock()?;
        insert_observation(&conn, row)
    }

    /// Insert one shadow match; returns row id.
    pub fn insert_shadow_match(&self, row: &ShadowMatchRow) -> StorageResult<i64> {
        let conn = self.lock()?;
        insert_shadow_match(&conn, row)
    }

    /// Insert one clock sample; returns row id.
    pub fn insert_clock_sample(&self, row: &ClockSampleRow) -> StorageResult<i64> {
        let conn = self.lock()?;
        insert_clock_sample(&conn, row)
    }

    /// Insert one rollup; returns row id.
    pub fn insert_rollup(&self, row: &RollupRow) -> StorageResult<i64> {
        let conn = self.lock()?;
        insert_rollup(&conn, row)
    }

    /// Atomically persist a multi-kind batch in one transaction.
    ///
    /// On any error the transaction is rolled back; no partial rows remain.
    pub fn commit_batch(&self, batch: &AuditBatch) -> StorageResult<()> {
        let conn = self.lock()?;
        let tx = conn.unchecked_transaction()?;
        for row in &batch.observations {
            insert_observation(&tx, row)?;
        }
        for row in &batch.shadow_matches {
            insert_shadow_match(&tx, row)?;
        }
        for row in &batch.clock_samples {
            insert_clock_sample(&tx, row)?;
        }
        for row in &batch.rollups {
            insert_rollup(&tx, row)?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Crash simulation: write a batch then drop the TX without commit.
    pub fn write_batch_uncommitted_drop(&self, batch: &AuditBatch) -> StorageResult<()> {
        let conn = self.lock()?;
        let tx = conn.unchecked_transaction()?;
        for row in &batch.observations {
            insert_observation(&tx, row)?;
        }
        for row in &batch.shadow_matches {
            insert_shadow_match(&tx, row)?;
        }
        for row in &batch.clock_samples {
            insert_clock_sample(&tx, row)?;
        }
        for row in &batch.rollups {
            insert_rollup(&tx, row)?;
        }
        // Explicit drop without commit — nothing durable.
        drop(tx);
        Ok(())
    }

    /// List all observations in id order.
    pub fn list_observations(&self) -> StorageResult<Vec<StoredObservation>> {
        let conn = self.lock()?;
        let mut stmt = conn.prepare(
            r#"
            SELECT id, venue_code, instrument, connection_id, role, generation, kind,
                   source_event_time_ns, cursor_text, receive_wall_utc_ns, receive_monotonic_ns,
                   parse_done_monotonic_ns, raw_len, raw_blake3, detail_code, semantic_ingest_seq,
                   enqueue_mono_ns, dequeue_mono_ns, recorded_wall_utc_ns, recorded_mono_ns
            FROM transport_observations
            ORDER BY id ASC
            "#,
        )?;
        let rows = stmt.query_map([], |r| {
            Ok(StoredObservation {
                id: r.get(0)?,
                row: ObservationRow {
                    venue_code: r.get(1)?,
                    instrument: r.get(2)?,
                    connection_id: r.get(3)?,
                    role: r.get(4)?,
                    generation: r.get::<_, i64>(5)? as u64,
                    kind: r.get(6)?,
                    source_event_time_ns: opt_i128_from_i64(r.get(7)?),
                    cursor_text: r.get(8)?,
                    receive_wall_utc_ns: opt_i128_from_i64(r.get(9)?),
                    receive_monotonic_ns: opt_u128_from_text(r.get(10)?),
                    parse_done_monotonic_ns: opt_u128_from_text(r.get(11)?),
                    raw_len: r.get::<_, Option<i64>>(12)?.map(|v| v as u64),
                    raw_blake3: opt_hash(r.get(13)?),
                    detail_code: r.get(14)?,
                    semantic_ingest_seq: r.get::<_, Option<i64>>(15)?.map(|v| v as u64),
                    enqueue_mono_ns: opt_u128_from_text(r.get(16)?),
                    dequeue_mono_ns: opt_u128_from_text(r.get(17)?),
                    recorded_wall_utc_ns: r.get::<_, i64>(18)? as i128,
                    recorded_mono_ns: parse_u128_text(&r.get::<_, String>(19)?),
                },
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    /// List all shadow matches in id order.
    pub fn list_shadow_matches(&self) -> StorageResult<Vec<StoredShadowMatch>> {
        let conn = self.lock()?;
        let mut stmt = conn.prepare(
            r#"
            SELECT id, venue_code, instrument, primary_generation, shadow_generation, match_kind,
                   primary_hash, shadow_hash, primary_cursor, shadow_cursor,
                   window_start_mono_ns, window_end_mono_ns, semantic_ingest_seq,
                   recorded_wall_utc_ns, recorded_mono_ns
            FROM shadow_matches
            ORDER BY id ASC
            "#,
        )?;
        let rows = stmt.query_map([], |r| {
            Ok(StoredShadowMatch {
                id: r.get(0)?,
                row: ShadowMatchRow {
                    venue_code: r.get(1)?,
                    instrument: r.get(2)?,
                    primary_generation: r.get::<_, i64>(3)? as u64,
                    shadow_generation: r.get::<_, i64>(4)? as u64,
                    match_kind: r.get(5)?,
                    primary_hash: opt_hash(r.get(6)?),
                    shadow_hash: opt_hash(r.get(7)?),
                    primary_cursor: r.get(8)?,
                    shadow_cursor: r.get(9)?,
                    window_start_mono_ns: opt_u128_from_text(r.get(10)?),
                    window_end_mono_ns: opt_u128_from_text(r.get(11)?),
                    semantic_ingest_seq: r.get::<_, Option<i64>>(12)?.map(|v| v as u64),
                    recorded_wall_utc_ns: r.get::<_, i64>(13)? as i128,
                    recorded_mono_ns: parse_u128_text(&r.get::<_, String>(14)?),
                },
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    /// List all clock samples in id order.
    pub fn list_clock_samples(&self) -> StorageResult<Vec<StoredClockSample>> {
        let conn = self.lock()?;
        let mut stmt = conn.prepare(
            r#"
            SELECT id, sample_kind, quality, offset_ns, source_age_ns, detail,
                   semantic_ingest_seq, recorded_wall_utc_ns, recorded_mono_ns
            FROM clock_samples
            ORDER BY id ASC
            "#,
        )?;
        let rows = stmt.query_map([], |r| {
            Ok(StoredClockSample {
                id: r.get(0)?,
                row: ClockSampleRow {
                    sample_kind: r.get(1)?,
                    quality: r.get(2)?,
                    offset_ns: r.get(3)?,
                    source_age_ns: r.get(4)?,
                    detail: r.get(5)?,
                    semantic_ingest_seq: r.get::<_, Option<i64>>(6)?.map(|v| v as u64),
                    recorded_wall_utc_ns: r.get::<_, i64>(7)? as i128,
                    recorded_mono_ns: parse_u128_text(&r.get::<_, String>(8)?),
                },
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    /// List all rollups in id order.
    pub fn list_rollups(&self) -> StorageResult<Vec<StoredRollup>> {
        let conn = self.lock()?;
        let mut stmt = conn.prepare(
            r#"
            SELECT id, venue_code, instrument, role, window_start_mono_ns, window_end_mono_ns,
                   observation_count, data_frame_count, gap_count, queue_blocked_count,
                   p50_socket_to_parse_ns, p99_socket_to_parse_ns,
                   p50_inter_arrival_ns, p99_inter_arrival_ns, rollup_hash,
                   recorded_wall_utc_ns, recorded_mono_ns
            FROM audit_rollups
            ORDER BY id ASC
            "#,
        )?;
        let rows = stmt.query_map([], |r| {
            Ok(StoredRollup {
                id: r.get(0)?,
                row: RollupRow {
                    venue_code: r.get(1)?,
                    instrument: r.get(2)?,
                    role: r.get(3)?,
                    window_start_mono_ns: parse_u128_text(&r.get::<_, String>(4)?),
                    window_end_mono_ns: parse_u128_text(&r.get::<_, String>(5)?),
                    observation_count: r.get::<_, i64>(6)? as u64,
                    data_frame_count: r.get::<_, i64>(7)? as u64,
                    gap_count: r.get::<_, i64>(8)? as u64,
                    queue_blocked_count: r.get::<_, i64>(9)? as u64,
                    p50_socket_to_parse_ns: r.get::<_, Option<i64>>(10)?.map(|v| v as u64),
                    p99_socket_to_parse_ns: r.get::<_, Option<i64>>(11)?.map(|v| v as u64),
                    p50_inter_arrival_ns: r.get::<_, Option<i64>>(12)?.map(|v| v as u64),
                    p99_inter_arrival_ns: r.get::<_, Option<i64>>(13)?.map(|v| v as u64),
                    rollup_hash: hash32(r.get(14)?),
                    recorded_wall_utc_ns: r.get::<_, i64>(15)? as i128,
                    recorded_mono_ns: parse_u128_text(&r.get::<_, String>(16)?),
                },
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    /// Count observations (for atomicity checks).
    pub fn count_observations(&self) -> StorageResult<u64> {
        let conn = self.lock()?;
        let n: i64 = conn.query_row("SELECT COUNT(*) FROM transport_observations", [], |r| {
            r.get(0)
        })?;
        Ok(n as u64)
    }

    /// Count shadow matches.
    pub fn count_shadow_matches(&self) -> StorageResult<u64> {
        let conn = self.lock()?;
        let n: i64 = conn.query_row("SELECT COUNT(*) FROM shadow_matches", [], |r| r.get(0))?;
        Ok(n as u64)
    }

    /// Count clock samples.
    pub fn count_clock_samples(&self) -> StorageResult<u64> {
        let conn = self.lock()?;
        let n: i64 = conn.query_row("SELECT COUNT(*) FROM clock_samples", [], |r| r.get(0))?;
        Ok(n as u64)
    }

    /// Count rollups.
    pub fn count_rollups(&self) -> StorageResult<u64> {
        let conn = self.lock()?;
        let n: i64 = conn.query_row("SELECT COUNT(*) FROM audit_rollups", [], |r| r.get(0))?;
        Ok(n as u64)
    }

    /// True when all audit tables exist.
    pub fn tables_ready(&self) -> StorageResult<bool> {
        let conn = self.lock()?;
        tables_ready(&conn)
    }
}

fn apply_migration_if_needed(conn: &Connection) -> StorageResult<()> {
    let exists: i64 = conn.query_row(
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'transport_observations'",
        [],
        |row| row.get(0),
    )?;
    if exists == 0 {
        conn.execute_batch(MIGRATION_002)?;
    }
    Ok(())
}

fn tables_ready(conn: &Connection) -> StorageResult<bool> {
    let required = [
        "transport_observations",
        "shadow_matches",
        "clock_samples",
        "audit_rollups",
    ];
    for name in required {
        let n: i64 = conn.query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?1",
            [name],
            |row| row.get(0),
        )?;
        if n == 0 {
            return Ok(false);
        }
    }
    Ok(true)
}

fn insert_observation(conn: &Connection, row: &ObservationRow) -> StorageResult<i64> {
    conn.execute(
        r#"
        INSERT INTO transport_observations (
            venue_code, instrument, connection_id, role, generation, kind,
            source_event_time_ns, cursor_text, receive_wall_utc_ns, receive_monotonic_ns,
            parse_done_monotonic_ns, raw_len, raw_blake3, detail_code, semantic_ingest_seq,
            enqueue_mono_ns, dequeue_mono_ns, recorded_wall_utc_ns, recorded_mono_ns
        ) VALUES (
            ?1, ?2, ?3, ?4, ?5, ?6,
            ?7, ?8, ?9, ?10,
            ?11, ?12, ?13, ?14, ?15,
            ?16, ?17, ?18, ?19
        )
        "#,
        params![
            row.venue_code,
            row.instrument,
            row.connection_id,
            row.role,
            row.generation as i64,
            row.kind,
            row.source_event_time_ns.map(|v| v as i64),
            row.cursor_text,
            row.receive_wall_utc_ns.map(|v| v as i64),
            row.receive_monotonic_ns.map(u128_to_text),
            row.parse_done_monotonic_ns.map(u128_to_text),
            row.raw_len.map(|v| v as i64),
            row.raw_blake3.as_ref().map(|h| h.as_slice()),
            row.detail_code,
            row.semantic_ingest_seq.map(|v| v as i64),
            row.enqueue_mono_ns.map(u128_to_text),
            row.dequeue_mono_ns.map(u128_to_text),
            row.recorded_wall_utc_ns as i64,
            u128_to_text(row.recorded_mono_ns),
        ],
    )?;
    Ok(conn.last_insert_rowid())
}

fn insert_shadow_match(conn: &Connection, row: &ShadowMatchRow) -> StorageResult<i64> {
    conn.execute(
        r#"
        INSERT INTO shadow_matches (
            venue_code, instrument, primary_generation, shadow_generation, match_kind,
            primary_hash, shadow_hash, primary_cursor, shadow_cursor,
            window_start_mono_ns, window_end_mono_ns, semantic_ingest_seq,
            recorded_wall_utc_ns, recorded_mono_ns
        ) VALUES (
            ?1, ?2, ?3, ?4, ?5,
            ?6, ?7, ?8, ?9,
            ?10, ?11, ?12,
            ?13, ?14
        )
        "#,
        params![
            row.venue_code,
            row.instrument,
            row.primary_generation as i64,
            row.shadow_generation as i64,
            row.match_kind,
            row.primary_hash.as_ref().map(|h| h.as_slice()),
            row.shadow_hash.as_ref().map(|h| h.as_slice()),
            row.primary_cursor,
            row.shadow_cursor,
            row.window_start_mono_ns.map(u128_to_text),
            row.window_end_mono_ns.map(u128_to_text),
            row.semantic_ingest_seq.map(|v| v as i64),
            row.recorded_wall_utc_ns as i64,
            u128_to_text(row.recorded_mono_ns),
        ],
    )?;
    Ok(conn.last_insert_rowid())
}

fn insert_clock_sample(conn: &Connection, row: &ClockSampleRow) -> StorageResult<i64> {
    conn.execute(
        r#"
        INSERT INTO clock_samples (
            sample_kind, quality, offset_ns, source_age_ns, detail,
            semantic_ingest_seq, recorded_wall_utc_ns, recorded_mono_ns
        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
        "#,
        params![
            row.sample_kind,
            row.quality,
            row.offset_ns,
            row.source_age_ns,
            row.detail,
            row.semantic_ingest_seq.map(|v| v as i64),
            row.recorded_wall_utc_ns as i64,
            u128_to_text(row.recorded_mono_ns),
        ],
    )?;
    Ok(conn.last_insert_rowid())
}

fn insert_rollup(conn: &Connection, row: &RollupRow) -> StorageResult<i64> {
    conn.execute(
        r#"
        INSERT INTO audit_rollups (
            venue_code, instrument, role, window_start_mono_ns, window_end_mono_ns,
            observation_count, data_frame_count, gap_count, queue_blocked_count,
            p50_socket_to_parse_ns, p99_socket_to_parse_ns,
            p50_inter_arrival_ns, p99_inter_arrival_ns, rollup_hash,
            recorded_wall_utc_ns, recorded_mono_ns
        ) VALUES (
            ?1, ?2, ?3, ?4, ?5,
            ?6, ?7, ?8, ?9,
            ?10, ?11,
            ?12, ?13, ?14,
            ?15, ?16
        )
        "#,
        params![
            row.venue_code,
            row.instrument,
            row.role,
            u128_to_text(row.window_start_mono_ns),
            u128_to_text(row.window_end_mono_ns),
            row.observation_count as i64,
            row.data_frame_count as i64,
            row.gap_count as i64,
            row.queue_blocked_count as i64,
            row.p50_socket_to_parse_ns.map(|v| v as i64),
            row.p99_socket_to_parse_ns.map(|v| v as i64),
            row.p50_inter_arrival_ns.map(|v| v as i64),
            row.p99_inter_arrival_ns.map(|v| v as i64),
            row.rollup_hash.as_slice(),
            row.recorded_wall_utc_ns as i64,
            u128_to_text(row.recorded_mono_ns),
        ],
    )?;
    Ok(conn.last_insert_rowid())
}

fn u128_to_text(v: u128) -> String {
    v.to_string()
}

fn parse_u128_text(s: &str) -> u128 {
    s.parse().unwrap_or(0)
}

fn opt_u128_from_text(v: Option<String>) -> Option<u128> {
    v.map(|s| parse_u128_text(&s))
}

fn opt_i128_from_i64(v: Option<i64>) -> Option<i128> {
    v.map(|x| x as i128)
}

fn opt_hash(v: Option<Vec<u8>>) -> Option<[u8; 32]> {
    v.and_then(|b| {
        if b.len() == 32 {
            let mut h = [0u8; 32];
            h.copy_from_slice(&b);
            Some(h)
        } else {
            None
        }
    })
}

fn hash32(v: Vec<u8>) -> [u8; 32] {
    let mut h = [0u8; 32];
    if v.len() >= 32 {
        h.copy_from_slice(&v[..32]);
    } else {
        h[..v.len()].copy_from_slice(&v);
    }
    h
}

/// Stable identity + percentile fields for a deterministic rollup hash.
#[derive(Clone, Debug)]
pub struct DeterministicRollupHashInput<'a> {
    pub venue_code: &'a str,
    pub instrument: Option<&'a str>,
    pub role: Option<&'a str>,
    pub window_start_mono_ns: u128,
    pub window_end_mono_ns: u128,
    pub observation_count: u64,
    pub data_frame_count: u64,
    pub gap_count: u64,
    pub queue_blocked_count: u64,
    pub p50_socket_to_parse_ns: Option<u64>,
    pub p99_socket_to_parse_ns: Option<u64>,
    pub p50_inter_arrival_ns: Option<u64>,
    pub p99_inter_arrival_ns: Option<u64>,
}

/// Full inputs for building a deterministic rollup (sample vectors may be unsorted).
#[derive(Clone, Debug)]
pub struct DeterministicRollupInput {
    pub venue_code: String,
    pub instrument: Option<String>,
    pub role: Option<String>,
    pub window_start_mono_ns: u128,
    pub window_end_mono_ns: u128,
    pub observation_count: u64,
    pub data_frame_count: u64,
    pub gap_count: u64,
    pub queue_blocked_count: u64,
    pub socket_to_parse_ns: Vec<u64>,
    pub inter_arrival_ns: Vec<u64>,
    pub recorded_wall_utc_ns: i128,
    pub recorded_mono_ns: u128,
}

/// Compute a deterministic rollup hash from stable field bytes (same inputs → same hash).
pub fn deterministic_rollup_hash(input: &DeterministicRollupHashInput<'_>) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"audit_rollup_v1");
    hasher.update(input.venue_code.as_bytes());
    hasher.update(&[0]);
    hasher.update(input.instrument.unwrap_or("").as_bytes());
    hasher.update(&[0]);
    hasher.update(input.role.unwrap_or("").as_bytes());
    hasher.update(&[0]);
    hasher.update(&input.window_start_mono_ns.to_le_bytes());
    hasher.update(&input.window_end_mono_ns.to_le_bytes());
    hasher.update(&input.observation_count.to_le_bytes());
    hasher.update(&input.data_frame_count.to_le_bytes());
    hasher.update(&input.gap_count.to_le_bytes());
    hasher.update(&input.queue_blocked_count.to_le_bytes());
    hasher.update(
        &input
            .p50_socket_to_parse_ns
            .unwrap_or(u64::MAX)
            .to_le_bytes(),
    );
    hasher.update(
        &input
            .p99_socket_to_parse_ns
            .unwrap_or(u64::MAX)
            .to_le_bytes(),
    );
    hasher.update(&input.p50_inter_arrival_ns.unwrap_or(u64::MAX).to_le_bytes());
    hasher.update(&input.p99_inter_arrival_ns.unwrap_or(u64::MAX).to_le_bytes());
    *hasher.finalize().as_bytes()
}

/// Build a deterministic rollup from socket→parse and inter-arrival samples.
///
/// Percentiles use nearest-rank on a **sorted** copy (stable across runs).
pub fn compute_deterministic_rollup(mut input: DeterministicRollupInput) -> RollupRow {
    input.socket_to_parse_ns.sort_unstable();
    input.inter_arrival_ns.sort_unstable();
    let p50_s = percentile_nearest(&input.socket_to_parse_ns, 50);
    let p99_s = percentile_nearest(&input.socket_to_parse_ns, 99);
    let p50_i = percentile_nearest(&input.inter_arrival_ns, 50);
    let p99_i = percentile_nearest(&input.inter_arrival_ns, 99);
    let rollup_hash = deterministic_rollup_hash(&DeterministicRollupHashInput {
        venue_code: &input.venue_code,
        instrument: input.instrument.as_deref(),
        role: input.role.as_deref(),
        window_start_mono_ns: input.window_start_mono_ns,
        window_end_mono_ns: input.window_end_mono_ns,
        observation_count: input.observation_count,
        data_frame_count: input.data_frame_count,
        gap_count: input.gap_count,
        queue_blocked_count: input.queue_blocked_count,
        p50_socket_to_parse_ns: p50_s,
        p99_socket_to_parse_ns: p99_s,
        p50_inter_arrival_ns: p50_i,
        p99_inter_arrival_ns: p99_i,
    });
    RollupRow {
        venue_code: input.venue_code,
        instrument: input.instrument,
        role: input.role,
        window_start_mono_ns: input.window_start_mono_ns,
        window_end_mono_ns: input.window_end_mono_ns,
        observation_count: input.observation_count,
        data_frame_count: input.data_frame_count,
        gap_count: input.gap_count,
        queue_blocked_count: input.queue_blocked_count,
        p50_socket_to_parse_ns: p50_s,
        p99_socket_to_parse_ns: p99_s,
        p50_inter_arrival_ns: p50_i,
        p99_inter_arrival_ns: p99_i,
        rollup_hash,
        recorded_wall_utc_ns: input.recorded_wall_utc_ns,
        recorded_mono_ns: input.recorded_mono_ns,
    }
}

fn percentile_nearest(sorted: &[u64], pct: u8) -> Option<u64> {
    if sorted.is_empty() {
        return None;
    }
    let pct = pct.min(100) as usize;
    // nearest-rank: index = ceil(pct/100 * n) - 1
    let n = sorted.len();
    let rank = (pct * n).div_ceil(100).saturating_sub(1).min(n - 1);
    Some(sorted[rank])
}
