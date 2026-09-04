//! SQLite WAL derived state: events, batch manifest, checkpoint, outbox, idempotency, transport audit.

pub mod derived;
pub mod idempotency;
pub mod outbox;
pub mod schema;
pub mod transport_audit;

pub use derived::{
    BatchManifest, CheckpointUpdate, CommitResult, DerivedBatchCommit, DerivedEventRow,
    DerivedStore, PipelineCommitOutcome, StoredDerivedEvent,
};
pub use idempotency::IngressIdempotencyRow;
pub use outbox::{ActivationOutboxInsert, ActivationOutboxRow, OutboxState};
pub use transport_audit::{
    compute_deterministic_rollup, deterministic_rollup_hash, AuditBatch, ClockSampleRow,
    DeterministicRollupHashInput, DeterministicRollupInput, ObservationRow, RollupRow,
    ShadowMatchRow, StoredClockSample, StoredObservation, StoredRollup, StoredShadowMatch,
    TransportAuditStore, MIGRATION_002,
};
