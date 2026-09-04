//! Market-data runtime: ingress, clocks, timer, as-of join, supervised book actor, feed trust.

pub mod actor;
pub mod asof;
pub mod book;
pub mod clock;
pub mod envelope;
pub mod ingress;
pub mod outbox_dispatcher;
pub mod shadow;
pub mod state_machine;
pub mod timer;
pub mod transport_audit;

pub use actor::{
    spawn_book_actor, spawn_book_actor_with_fn, ActorSendError, BookActorCommand, BookActorConfig,
    BookActorHandle, BookActorView, RebuildReason, SyncBookActor,
};
pub use book::LocalBook;
pub use envelope::{
    decode_activation, decode_generic, encode_activation, encode_generic, encode_generic_v2,
    encode_generic_v3, validate_stage_mono_order, DurableActivationEnvelope,
    DurableGenericEnvelope, EnvelopeError, EventSourceMeta, KIND_ACTIVATION, KIND_GENERIC,
    RAW_ENVELOPE_SCHEMA, RAW_ENVELOPE_SCHEMA_V2,
};
pub use ingress::{
    ActivationCrashPoint, ActivationRawInput, AssignedMeta, IngressCoordinator, IngressError,
    IngressResult, RawInput,
};
pub use outbox_dispatcher::{DispatcherError, DispatcherResult, OutboxDispatcher};
pub use shadow::{
    canonical_book_hash, classify_time_aligned_hashes, MatchKind, MatchOutcome, ShadowMatcher,
    ShadowObservation, MATCH_WINDOW_NS,
};
pub use state_machine::BookStateMachine;
pub use storage::DeterministicRollupInput;
pub use transport_audit::{
    build_freshness_rollup, clock_quality_name, decode_semantic_decision, encode_semantic_decision,
    evidence_hash, observation_to_row, AuditAccumulatorConfig, AuditChannelMessage, AuditConsumer,
    AuditDrainOutcome, AuditEnqueueError, AuditHealth, AuditHealthWatch, AuditProducer,
    AuditRecoveryToken, AuditWindowAccumulator, ClockQuality, FeedKey, FeedTrust,
    FeedTrustController, RequiredFeedState, RequiredFeedTrustRegistry, SemanticTrustDecision,
    SemanticTrustDecisionKind, ShadowTrustSnapshot, SEMANTIC_TRUST_SCHEMA, SEMANTIC_TRUST_STREAM,
};
