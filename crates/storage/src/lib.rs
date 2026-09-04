//! Append-only raw event storage and SQLite derived state.
//!
//! - `RawEventLog`: framed ingress input log with fsync recovery.
//! - `DerivedStore`: atomic stage batch + manifest + checkpoint + optional outbox.
//! - `TransportAuditStore`: diagnostic transport audit (`transport_audit.db`).

pub mod error;
pub mod paths;
pub mod raw_log;
pub mod sqlite;

pub use core_domain::IngestSeq;
pub use error::{StorageError, StorageResult};
pub use raw_log::{RawEventLog, RawEventLogReader, RawRecord};
pub use sqlite::{
    compute_deterministic_rollup, deterministic_rollup_hash, ActivationOutboxInsert,
    ActivationOutboxRow, AuditBatch, BatchManifest, CheckpointUpdate, ClockSampleRow, CommitResult,
    DerivedBatchCommit, DerivedEventRow, DerivedStore, DeterministicRollupHashInput,
    DeterministicRollupInput, IngressIdempotencyRow, ObservationRow, OutboxState,
    PipelineCommitOutcome, RollupRow, ShadowMatchRow, StoredClockSample, StoredDerivedEvent,
    StoredObservation, StoredRollup, StoredShadowMatch, TransportAuditStore, MIGRATION_002,
};
