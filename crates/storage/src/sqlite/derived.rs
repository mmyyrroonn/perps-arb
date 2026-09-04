//! Derived batch store: events + manifest + checkpoint (+ optional outbox) in one TX.

use std::path::{Path, PathBuf};
use std::sync::Mutex;

use rusqlite::{params, Connection, OptionalExtension};

use crate::error::{StorageError, StorageResult};
use crate::sqlite::outbox::{self, ActivationOutboxInsert};
use crate::sqlite::schema;

/// Result of `DerivedStore::commit_batch`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommitResult {
    /// Batch was newly written (events + manifest + checkpoint [+ outbox]).
    Applied,
    /// Identical batch already present; no writes.
    IdempotentNoOp,
    /// Existing batch differs in count/hash/complete/schema; no patch applied.
    DeterminismViolation,
}

/// Result of committing one complete 10..70 root pipeline.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PipelineCommitOutcome {
    /// Per-stage results in fixed stage order.
    Committed(Vec<CommitResult>),
    /// The entire root was rejected and no writes were committed.
    DeterminismViolation { stage_code: u16 },
}

const PIPELINE_STAGE_ORDER: [u16; 7] = [10, 20, 30, 40, 50, 60, 70];

/// One derived event row for a stage batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DerivedEventRow {
    pub derived_subseq: u32,
    pub event_type: String,
    pub stable_payload_hash: [u8; 32],
    pub derived_schema_version: u32,
    pub payload: Vec<u8>,
}

/// Stored derived event with root/stage coordinates (read path for reports).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredDerivedEvent {
    pub root_ingest_seq: u64,
    pub stage_code: u16,
    pub derived_subseq: u32,
    pub event_type: String,
    pub derived_schema_version: u32,
    pub payload: Vec<u8>,
}

/// Checkpoint fields advanced with a successful batch commit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CheckpointUpdate {
    pub processor_id: String,
    pub last_committed_domain_order_root: u64,
    pub last_committed_stage: u16,
    pub last_committed_subseq: u32,
    pub root_raw_segment_hash: [u8; 32],
    pub structural_config_hash: [u8; 32],
    pub derived_schema_version: u32,
}

/// Full stage batch commit request (built in memory before TX).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DerivedBatchCommit {
    pub root_ingest_seq: u64,
    pub stage_code: u16,
    pub events: Vec<DerivedEventRow>,
    pub ordered_batch_hash: [u8; 32],
    pub checkpoint: CheckpointUpdate,
    pub activation_outbox: Option<ActivationOutboxInsert>,
}

/// Read-back of a `derived_batches` manifest row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchManifest {
    pub root_ingest_seq: u64,
    pub stage_code: u16,
    pub event_count: u32,
    pub first_subseq: Option<u32>,
    pub last_subseq: Option<u32>,
    pub ordered_batch_hash: [u8; 32],
    pub stage_complete: bool,
    pub derived_schema_version: u32,
}

/// SQLite-backed derived state store (WAL).
pub struct DerivedStore {
    path: PathBuf,
    conn: Mutex<Connection>,
}

impl DerivedStore {
    /// Open or create derived DB at `path`, applying `001_init.sql` when empty.
    pub fn open(path: &Path) -> StorageResult<Self> {
        let conn = schema::open_connection(path)?;
        Ok(Self {
            path: path.to_path_buf(),
            conn: Mutex::new(conn),
        })
    }

    /// Path to the SQLite file.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Atomically commit events + batch manifest + checkpoint + optional outbox.
    ///
    /// Replay rules:
    /// 1. Batch is already fully built in memory (caller responsibility).
    /// 2. If PK missing → insert all in one TX.
    /// 3. If present → compare `event_count`, `ordered_batch_hash`, `stage_complete`,
    ///    schema; match → `IdempotentNoOp`; mismatch → `DeterminismViolation` (no patch).
    pub fn commit_batch(&self, batch: DerivedBatchCommit) -> StorageResult<CommitResult> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| StorageError::Path("derived store mutex poisoned".into()))?;

        let schema_version = batch_schema_version(&batch);
        let event_count = batch.events.len() as u32;

        // Replay check before any write.
        if let Some(existing) = load_manifest(&conn, batch.root_ingest_seq, batch.stage_code)? {
            let same = existing.event_count == event_count
                && existing.ordered_batch_hash == batch.ordered_batch_hash
                && existing.stage_complete
                && existing.derived_schema_version == schema_version;
            if same {
                return Ok(CommitResult::IdempotentNoOp);
            }
            return Ok(CommitResult::DeterminismViolation);
        }

        let tx = conn.unchecked_transaction()?;

        for ev in &batch.events {
            tx.execute(
                r#"
                INSERT INTO derived_events (
                    root_ingest_seq, stage_code, derived_subseq,
                    event_type, stable_payload_hash, derived_schema_version, payload
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                "#,
                params![
                    batch.root_ingest_seq as i64,
                    batch.stage_code as i64,
                    ev.derived_subseq as i64,
                    ev.event_type,
                    ev.stable_payload_hash.as_slice(),
                    ev.derived_schema_version as i64,
                    ev.payload,
                ],
            )?;
        }

        let (first_subseq, last_subseq): (Option<i64>, Option<i64>) = if batch.events.is_empty() {
            (None, None)
        } else {
            let first = batch.events.iter().map(|e| e.derived_subseq).min().unwrap() as i64;
            let last = batch.events.iter().map(|e| e.derived_subseq).max().unwrap() as i64;
            (Some(first), Some(last))
        };

        tx.execute(
            r#"
            INSERT INTO derived_batches (
                root_ingest_seq, stage_code, event_count,
                first_subseq, last_subseq, ordered_batch_hash,
                stage_complete, derived_schema_version
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, 1, ?7)
            "#,
            params![
                batch.root_ingest_seq as i64,
                batch.stage_code as i64,
                event_count as i64,
                first_subseq,
                last_subseq,
                batch.ordered_batch_hash.as_slice(),
                schema_version as i64,
            ],
        )?;

        tx.execute(
            r#"
            INSERT INTO derived_checkpoint (
                processor_id,
                last_committed_domain_order_root,
                last_committed_stage,
                last_committed_subseq,
                root_raw_segment_hash,
                structural_config_hash,
                derived_schema_version
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
            ON CONFLICT(processor_id) DO UPDATE SET
                last_committed_domain_order_root = excluded.last_committed_domain_order_root,
                last_committed_stage = excluded.last_committed_stage,
                last_committed_subseq = excluded.last_committed_subseq,
                root_raw_segment_hash = excluded.root_raw_segment_hash,
                structural_config_hash = excluded.structural_config_hash,
                derived_schema_version = excluded.derived_schema_version
            "#,
            params![
                batch.checkpoint.processor_id,
                batch.checkpoint.last_committed_domain_order_root as i64,
                batch.checkpoint.last_committed_stage as i64,
                batch.checkpoint.last_committed_subseq as i64,
                batch.checkpoint.root_raw_segment_hash.as_slice(),
                batch.checkpoint.structural_config_hash.as_slice(),
                batch.checkpoint.derived_schema_version as i64,
            ],
        )?;

        if let Some(ref outbox) = batch.activation_outbox {
            outbox::insert_pending(&tx, outbox)?;
        }

        tx.commit()?;
        Ok(CommitResult::Applied)
    }

    /// Atomically commit all seven fixed stages for one root in one SQLite TX.
    ///
    /// Every manifest is preflighted before the first write. A mismatching
    /// existing stage or malformed root pipeline rejects the whole root.
    /// A root must be entirely new or fully identical; mixed existing/missing
    /// stages are rejected. The final Reporting checkpoint is advanced once.
    pub fn commit_pipeline(
        &self,
        batches: &[DerivedBatchCommit],
    ) -> StorageResult<PipelineCommitOutcome> {
        if let Err(stage_code) = validate_pipeline(batches) {
            return Ok(PipelineCommitOutcome::DeterminismViolation { stage_code });
        }

        let conn = self
            .conn
            .lock()
            .map_err(|_| StorageError::Path("derived store mutex poisoned".into()))?;
        let tx = conn.unchecked_transaction()?;
        let mut results = Vec::with_capacity(batches.len());

        // Full-root replay preflight before any insert.
        for batch in batches {
            let result = match load_manifest(&tx, batch.root_ingest_seq, batch.stage_code)? {
                Some(existing) if manifest_matches(&existing, batch) => {
                    CommitResult::IdempotentNoOp
                }
                Some(_) => {
                    return Ok(PipelineCommitOutcome::DeterminismViolation {
                        stage_code: batch.stage_code,
                    });
                }
                None => CommitResult::Applied,
            };
            results.push(result);
        }

        let has_applied = results.contains(&CommitResult::Applied);
        if has_applied && results.contains(&CommitResult::IdempotentNoOp) {
            let stage_code = batches
                .iter()
                .zip(&results)
                .find(|(_, result)| **result == CommitResult::IdempotentNoOp)
                .map(|(batch, _)| batch.stage_code)
                .unwrap_or(0);
            return Ok(PipelineCommitOutcome::DeterminismViolation { stage_code });
        }

        // An activation id is idempotent only when its immutable payload is exact.
        // Delivery state is intentionally excluded because Pending -> Delivered is mutable.
        for (batch, result) in batches.iter().zip(&results) {
            if let Some(ref requested) = batch.activation_outbox {
                match outbox::get_outbox(&tx, &requested.activation_request_id)? {
                    Some(existing) => {
                        let same = existing.activation_request_id
                            == requested.activation_request_id
                            && existing.cost_model_payload == requested.cost_model_payload
                            && existing.cost_model_payload_hash
                                == requested.cost_model_payload_hash
                            && existing.created_utc_ns == requested.created_utc_ns;
                        if !same {
                            return Ok(PipelineCommitOutcome::DeterminismViolation {
                                stage_code: batch.stage_code,
                            });
                        }
                    }
                    None if *result == CommitResult::IdempotentNoOp => {
                        return Ok(PipelineCommitOutcome::DeterminismViolation {
                            stage_code: batch.stage_code,
                        });
                    }
                    None => {}
                }
            }
        }

        if results
            .iter()
            .all(|result| *result == CommitResult::IdempotentNoOp)
        {
            return Ok(PipelineCommitOutcome::Committed(results));
        }

        for (batch, result) in batches.iter().zip(&results) {
            if *result == CommitResult::Applied {
                insert_events_and_manifest(&tx, batch)?;
                if let Some(ref row) = batch.activation_outbox {
                    outbox::insert_pending(&tx, row)?;
                }
            }
        }
        upsert_checkpoint(&tx, &batches[6].checkpoint)?;

        tx.commit()?;
        Ok(PipelineCommitOutcome::Committed(results))
    }

    /// Crash simulation for a complete root pipeline: write one root TX and
    /// intentionally drop it before commit.
    pub fn write_pipeline_uncommitted_drop(
        &self,
        batches: &[DerivedBatchCommit],
    ) -> StorageResult<()> {
        if let Err(stage_code) = validate_pipeline(batches) {
            return Err(StorageError::Path(format!(
                "invalid derived pipeline at stage {stage_code}"
            )));
        }
        let conn = self
            .conn
            .lock()
            .map_err(|_| StorageError::Path("derived store mutex poisoned".into()))?;
        let tx = conn.unchecked_transaction()?;

        for batch in batches {
            insert_events_and_manifest(&tx, batch)?;
            if let Some(ref row) = batch.activation_outbox {
                outbox::insert_pending(&tx, row)?;
            }
        }
        upsert_checkpoint(&tx, &batches[6].checkpoint)?;
        drop(tx);
        Ok(())
    }

    /// Crash simulation: perform the same writes as `commit_batch` but drop the
    /// transaction without commit so nothing is durable.
    pub fn write_batch_uncommitted_drop(&self, batch: &DerivedBatchCommit) -> StorageResult<()> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| StorageError::Path("derived store mutex poisoned".into()))?;

        let schema_version = batch_schema_version(batch);
        let event_count = batch.events.len() as u32;
        let tx = conn.unchecked_transaction()?;

        for ev in &batch.events {
            tx.execute(
                r#"
                INSERT INTO derived_events (
                    root_ingest_seq, stage_code, derived_subseq,
                    event_type, stable_payload_hash, derived_schema_version, payload
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                "#,
                params![
                    batch.root_ingest_seq as i64,
                    batch.stage_code as i64,
                    ev.derived_subseq as i64,
                    ev.event_type,
                    ev.stable_payload_hash.as_slice(),
                    ev.derived_schema_version as i64,
                    ev.payload,
                ],
            )?;
        }

        let (first_subseq, last_subseq): (Option<i64>, Option<i64>) = if batch.events.is_empty() {
            (None, None)
        } else {
            let first = batch.events.iter().map(|e| e.derived_subseq).min().unwrap() as i64;
            let last = batch.events.iter().map(|e| e.derived_subseq).max().unwrap() as i64;
            (Some(first), Some(last))
        };

        tx.execute(
            r#"
            INSERT INTO derived_batches (
                root_ingest_seq, stage_code, event_count,
                first_subseq, last_subseq, ordered_batch_hash,
                stage_complete, derived_schema_version
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, 1, ?7)
            "#,
            params![
                batch.root_ingest_seq as i64,
                batch.stage_code as i64,
                event_count as i64,
                first_subseq,
                last_subseq,
                batch.ordered_batch_hash.as_slice(),
                schema_version as i64,
            ],
        )?;

        tx.execute(
            r#"
            INSERT INTO derived_checkpoint (
                processor_id,
                last_committed_domain_order_root,
                last_committed_stage,
                last_committed_subseq,
                root_raw_segment_hash,
                structural_config_hash,
                derived_schema_version
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
            "#,
            params![
                batch.checkpoint.processor_id,
                batch.checkpoint.last_committed_domain_order_root as i64,
                batch.checkpoint.last_committed_stage as i64,
                batch.checkpoint.last_committed_subseq as i64,
                batch.checkpoint.root_raw_segment_hash.as_slice(),
                batch.checkpoint.structural_config_hash.as_slice(),
                batch.checkpoint.derived_schema_version as i64,
            ],
        )?;

        if let Some(ref outbox) = batch.activation_outbox {
            outbox::insert_pending(&tx, outbox)?;
        }

        // Intentionally no commit — Drop rolls back.
        drop(tx);
        Ok(())
    }

    /// Load batch manifest if present.
    pub fn get_batch_manifest(
        &self,
        root_ingest_seq: u64,
        stage_code: u16,
    ) -> StorageResult<Option<BatchManifest>> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| StorageError::Path("derived store mutex poisoned".into()))?;
        load_manifest(&conn, root_ingest_seq, stage_code)
    }

    /// Count events for a stage batch.
    pub fn count_events(&self, root_ingest_seq: u64, stage_code: u16) -> StorageResult<u64> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| StorageError::Path("derived store mutex poisoned".into()))?;
        let n: i64 = conn.query_row(
            "SELECT COUNT(*) FROM derived_events WHERE root_ingest_seq = ?1 AND stage_code = ?2",
            params![root_ingest_seq as i64, stage_code as i64],
            |r| r.get(0),
        )?;
        Ok(n as u64)
    }

    /// Total derived event rows across all roots/stages.
    pub fn count_all_events(&self) -> StorageResult<u64> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| StorageError::Path("derived store mutex poisoned".into()))?;
        let n: i64 = conn.query_row("SELECT COUNT(*) FROM derived_events", [], |r| r.get(0))?;
        Ok(n as u64)
    }

    /// Total batch manifest rows.
    pub fn count_all_batches(&self) -> StorageResult<u64> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| StorageError::Path("derived store mutex poisoned".into()))?;
        let n: i64 = conn.query_row("SELECT COUNT(*) FROM derived_batches", [], |r| r.get(0))?;
        Ok(n as u64)
    }

    /// Count events for a stage code across all roots.
    pub fn count_events_for_stage(&self, stage_code: u16) -> StorageResult<u64> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| StorageError::Path("derived store mutex poisoned".into()))?;
        let n: i64 = conn.query_row(
            "SELECT COUNT(*) FROM derived_events WHERE stage_code = ?1",
            params![stage_code as i64],
            |r| r.get(0),
        )?;
        Ok(n as u64)
    }

    /// List all events for a stage, ordered by root then subseq.
    pub fn list_events_for_stage(&self, stage_code: u16) -> StorageResult<Vec<StoredDerivedEvent>> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| StorageError::Path("derived store mutex poisoned".into()))?;
        let mut stmt = conn.prepare(
            r#"
            SELECT root_ingest_seq, stage_code, derived_subseq, event_type,
                   derived_schema_version, payload
            FROM derived_events
            WHERE stage_code = ?1
            ORDER BY root_ingest_seq ASC, derived_subseq ASC
            "#,
        )?;
        let rows = stmt.query_map(params![stage_code as i64], |r| {
            Ok(StoredDerivedEvent {
                root_ingest_seq: r.get::<_, i64>(0)? as u64,
                stage_code: r.get::<_, i64>(1)? as u16,
                derived_subseq: r.get::<_, i64>(2)? as u32,
                event_type: r.get(3)?,
                derived_schema_version: r.get::<_, i64>(4)? as u32,
                payload: r.get(5)?,
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    /// Load checkpoint for `processor_id`.
    pub fn get_checkpoint(&self, processor_id: &str) -> StorageResult<Option<CheckpointUpdate>> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| StorageError::Path("derived store mutex poisoned".into()))?;
        let row = conn
            .query_row(
                r#"
                SELECT processor_id, last_committed_domain_order_root, last_committed_stage,
                       last_committed_subseq, root_raw_segment_hash, structural_config_hash,
                       derived_schema_version
                FROM derived_checkpoint WHERE processor_id = ?1
                "#,
                [processor_id],
                |r| {
                    Ok(CheckpointUpdate {
                        processor_id: r.get(0)?,
                        last_committed_domain_order_root: r.get::<_, i64>(1)? as u64,
                        last_committed_stage: r.get::<_, i64>(2)? as u16,
                        last_committed_subseq: r.get::<_, i64>(3)? as u32,
                        root_raw_segment_hash: blob32(r.get(4)?),
                        structural_config_hash: blob32(r.get(5)?),
                        derived_schema_version: r.get::<_, i64>(6)? as u32,
                    })
                },
            )
            .optional()?;
        Ok(row)
    }

    /// Lookup activation outbox by request id.
    pub fn get_outbox(
        &self,
        request_id: &[u8],
    ) -> StorageResult<Option<outbox::ActivationOutboxRow>> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| StorageError::Path("derived store mutex poisoned".into()))?;
        outbox::get_outbox(&conn, request_id)
    }

    /// Access underlying connection (ingress idempotency / dispatcher).
    pub fn with_conn<F, T>(&self, f: F) -> StorageResult<T>
    where
        F: FnOnce(&Connection) -> StorageResult<T>,
    {
        let conn = self
            .conn
            .lock()
            .map_err(|_| StorageError::Path("derived store mutex poisoned".into()))?;
        f(&conn)
    }
}

fn validate_pipeline(batches: &[DerivedBatchCommit]) -> Result<(), u16> {
    if batches.len() != PIPELINE_STAGE_ORDER.len() {
        return Err(PIPELINE_STAGE_ORDER
            .get(batches.len())
            .copied()
            .unwrap_or(0));
    }

    let root = batches[0].root_ingest_seq;
    let checkpoint = &batches[0].checkpoint;
    let schema_version = checkpoint.derived_schema_version;
    for (batch, expected_stage) in batches.iter().zip(PIPELINE_STAGE_ORDER) {
        if batch.stage_code != expected_stage
            || batch.root_ingest_seq != root
            || batch.checkpoint.processor_id != checkpoint.processor_id
            || batch.checkpoint.last_committed_domain_order_root != root
            || batch.checkpoint.last_committed_stage != batch.stage_code
            || batch.checkpoint.root_raw_segment_hash != checkpoint.root_raw_segment_hash
            || batch.checkpoint.structural_config_hash != checkpoint.structural_config_hash
            || batch.checkpoint.derived_schema_version != schema_version
            || batch
                .events
                .iter()
                .any(|event| event.derived_schema_version != schema_version)
            || batch
                .events
                .iter()
                .enumerate()
                .any(|(index, event)| event.derived_subseq != index as u32)
            || batch.checkpoint.last_committed_subseq
                != batch
                    .events
                    .last()
                    .map(|event| event.derived_subseq)
                    .unwrap_or(0)
            || (batch.stage_code != 70 && batch.activation_outbox.is_some())
        {
            return Err(batch.stage_code);
        }
    }
    Ok(())
}

fn manifest_matches(existing: &BatchManifest, batch: &DerivedBatchCommit) -> bool {
    existing.event_count == batch.events.len() as u32
        && existing.ordered_batch_hash == batch.ordered_batch_hash
        && existing.stage_complete
        && existing.derived_schema_version == batch_schema_version(batch)
}

fn insert_events_and_manifest(conn: &Connection, batch: &DerivedBatchCommit) -> StorageResult<()> {
    {
        let mut statement = conn.prepare_cached(
            r#"
            INSERT INTO derived_events (
                root_ingest_seq, stage_code, derived_subseq,
                event_type, stable_payload_hash, derived_schema_version, payload
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
            "#,
        )?;
        for event in &batch.events {
            statement.execute(params![
                batch.root_ingest_seq as i64,
                batch.stage_code as i64,
                event.derived_subseq as i64,
                event.event_type,
                event.stable_payload_hash.as_slice(),
                event.derived_schema_version as i64,
                event.payload,
            ])?;
        }
    }

    let (first_subseq, last_subseq): (Option<i64>, Option<i64>) = if batch.events.is_empty() {
        (None, None)
    } else {
        (
            batch
                .events
                .iter()
                .map(|event| event.derived_subseq)
                .min()
                .map(i64::from),
            batch
                .events
                .iter()
                .map(|event| event.derived_subseq)
                .max()
                .map(i64::from),
        )
    };
    conn.prepare_cached(
        r#"
        INSERT INTO derived_batches (
            root_ingest_seq, stage_code, event_count,
            first_subseq, last_subseq, ordered_batch_hash,
            stage_complete, derived_schema_version
        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, 1, ?7)
        "#,
    )?
    .execute(params![
        batch.root_ingest_seq as i64,
        batch.stage_code as i64,
        batch.events.len() as i64,
        first_subseq,
        last_subseq,
        batch.ordered_batch_hash.as_slice(),
        batch_schema_version(batch) as i64,
    ])?;
    Ok(())
}

fn upsert_checkpoint(conn: &Connection, checkpoint: &CheckpointUpdate) -> StorageResult<()> {
    conn.prepare_cached(
        r#"
        INSERT INTO derived_checkpoint (
            processor_id,
            last_committed_domain_order_root,
            last_committed_stage,
            last_committed_subseq,
            root_raw_segment_hash,
            structural_config_hash,
            derived_schema_version
        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
        ON CONFLICT(processor_id) DO UPDATE SET
            last_committed_domain_order_root = excluded.last_committed_domain_order_root,
            last_committed_stage = excluded.last_committed_stage,
            last_committed_subseq = excluded.last_committed_subseq,
            root_raw_segment_hash = excluded.root_raw_segment_hash,
            structural_config_hash = excluded.structural_config_hash,
            derived_schema_version = excluded.derived_schema_version
        "#,
    )?
    .execute(params![
        checkpoint.processor_id,
        checkpoint.last_committed_domain_order_root as i64,
        checkpoint.last_committed_stage as i64,
        checkpoint.last_committed_subseq as i64,
        checkpoint.root_raw_segment_hash.as_slice(),
        checkpoint.structural_config_hash.as_slice(),
        checkpoint.derived_schema_version as i64,
    ])?;
    Ok(())
}

fn batch_schema_version(batch: &DerivedBatchCommit) -> u32 {
    if let Some(ev) = batch.events.first() {
        ev.derived_schema_version
    } else {
        batch.checkpoint.derived_schema_version
    }
}

fn blob32(v: Vec<u8>) -> [u8; 32] {
    let mut out = [0u8; 32];
    if v.len() == 32 {
        out.copy_from_slice(&v);
    }
    out
}

fn load_manifest(
    conn: &Connection,
    root_ingest_seq: u64,
    stage_code: u16,
) -> StorageResult<Option<BatchManifest>> {
    let mut statement = conn.prepare_cached(
        r#"
        SELECT root_ingest_seq, stage_code, event_count, first_subseq, last_subseq,
               ordered_batch_hash, stage_complete, derived_schema_version
        FROM derived_batches
        WHERE root_ingest_seq = ?1 AND stage_code = ?2
        "#,
    )?;
    let row = statement
        .query_row(params![root_ingest_seq as i64, stage_code as i64], |r| {
            Ok(BatchManifest {
                root_ingest_seq: r.get::<_, i64>(0)? as u64,
                stage_code: r.get::<_, i64>(1)? as u16,
                event_count: r.get::<_, i64>(2)? as u32,
                first_subseq: r.get::<_, Option<i64>>(3)?.map(|v| v as u32),
                last_subseq: r.get::<_, Option<i64>>(4)?.map(|v| v as u32),
                ordered_batch_hash: blob32(r.get(5)?),
                stage_complete: r.get::<_, i64>(6)? == 1,
                derived_schema_version: r.get::<_, i64>(7)? as u32,
            })
        })
        .optional()?;
    Ok(row)
}
