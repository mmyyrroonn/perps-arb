//! Feed trust, audit health, and bounded non-lossy transport audit producer.
//!
//! Semantic trust decisions that affect opportunity eligibility MUST go through
//! the single [`crate::ingress::IngressCoordinator`] (fsync-before-publish) and
//! only then mutate [`FeedTrust`]. Diagnostic observations go to
//! `transport_audit.db` via a bounded channel owned by one SQLite writer.
//!
//! ## Fail-closed audit congestion
//!
//! When the bounded audit queue is full, producers update a separate
//! [`AuditHealth`] atomic/watch **immediately** and do **not** enqueue into the
//! same full queue to report `QueueBlocked`. The writer later persists a
//! `QueueBlocked` observation once capacity returns.

use std::collections::HashMap;
use std::hash::Hash;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use core_domain::stable_payload_hash;
use serde::{Deserialize, Serialize};
use storage::{
    compute_deterministic_rollup, ClockSampleRow, DeterministicRollupInput, ObservationRow,
    RollupRow, ShadowMatchRow, TransportAuditStore,
};
use venue_api::{ConnectionRole, TransportEventKind, TransportObservation};

use crate::envelope::EventSourceMeta;
use crate::ingress::{AssignedMeta, IngressCoordinator, IngressError, RawInput};

/// Schema version for semantic trust decision wire payloads.
pub const SEMANTIC_TRUST_SCHEMA: u16 = 1;

/// Stream name used on semantic trust raw events.
pub const SEMANTIC_TRUST_STREAM: &str = "semantic_trust";

/// Wall / source clock quality for readiness.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ClockQuality {
    Valid,
    UnknownUncertainty,
    Invalid,
}

/// Health of the durable audit pipeline (independent of market continuity).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum AuditHealth {
    Initializing,
    Healthy,
    Degraded,
    Invalid,
}

impl AuditHealth {
    fn as_u8(self) -> u8 {
        match self {
            Self::Initializing => 0,
            Self::Healthy => 1,
            Self::Degraded => 2,
            Self::Invalid => 3,
        }
    }

    fn from_u8(v: u8) -> Self {
        match v {
            0 => Self::Initializing,
            1 => Self::Healthy,
            2 => Self::Degraded,
            _ => Self::Invalid,
        }
    }
}

/// Per-feed readiness contract (Section 5).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FeedTrust {
    pub discovery_ok: bool,
    pub websocket_connected: bool,
    pub subscription_ack: bool,
    pub first_snapshot: bool,
    pub continuity_healthy: bool,
    pub fresh: bool,
    pub shadow_healthy: bool,
    pub audit_health: AuditHealth,
    pub clock_quality: ClockQuality,
}

impl FeedTrust {
    /// Cold start: not usable until discovery → connect → ack → snapshot complete.
    pub fn initial() -> Self {
        Self {
            discovery_ok: false,
            websocket_connected: false,
            subscription_ack: false,
            first_snapshot: false,
            continuity_healthy: true,
            fresh: false,
            shadow_healthy: true,
            audit_health: AuditHealth::Initializing,
            clock_quality: ClockQuality::UnknownUncertainty,
        }
    }

    /// Strict readiness for opportunity eligibility.
    pub fn strict_usable(&self) -> bool {
        self.discovery_ok
            && self.websocket_connected
            && self.subscription_ack
            && self.first_snapshot
            && self.continuity_healthy
            && self.fresh
            && self.shadow_healthy
            && self.audit_health == AuditHealth::Healthy
            && self.clock_quality != ClockQuality::Invalid
    }
}

/// Semantic trust decisions that must be durable before applying FeedTrust changes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SemanticTrustDecisionKind {
    DiscoverySucceeded,
    DiscoveryFailed,
    SubscriptionAccepted,
    FirstSnapshotAccepted,
    ContinuityBroken,
    RebuildStarted,
    RebuildCompleted,
    FeedBecameStale,
    FeedBecameFresh,
    ShadowMatched,
    ShadowConflict,
    ShadowUnavailable,
    AuditBackpressureStarted,
    AuditBackpressureCleared,
    ClockQualityChanged,
    ConnectionLost,
    ConnectionRestored,
}

impl SemanticTrustDecisionKind {
    /// Stable wire tag for the versioned semantic raw event.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::DiscoverySucceeded => "DiscoverySucceeded",
            Self::DiscoveryFailed => "DiscoveryFailed",
            Self::SubscriptionAccepted => "SubscriptionAccepted",
            Self::FirstSnapshotAccepted => "FirstSnapshotAccepted",
            Self::ContinuityBroken => "ContinuityBroken",
            Self::RebuildStarted => "RebuildStarted",
            Self::RebuildCompleted => "RebuildCompleted",
            Self::FeedBecameStale => "FeedBecameStale",
            Self::FeedBecameFresh => "FeedBecameFresh",
            Self::ShadowMatched => "ShadowMatched",
            Self::ShadowConflict => "ShadowConflict",
            Self::ShadowUnavailable => "ShadowUnavailable",
            Self::AuditBackpressureStarted => "AuditBackpressureStarted",
            Self::AuditBackpressureCleared => "AuditBackpressureCleared",
            Self::ClockQualityChanged => "ClockQualityChanged",
            Self::ConnectionLost => "ConnectionLost",
            Self::ConnectionRestored => "ConnectionRestored",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "DiscoverySucceeded" => Self::DiscoverySucceeded,
            "DiscoveryFailed" => Self::DiscoveryFailed,
            "SubscriptionAccepted" => Self::SubscriptionAccepted,
            "FirstSnapshotAccepted" => Self::FirstSnapshotAccepted,
            "ContinuityBroken" => Self::ContinuityBroken,
            "RebuildStarted" => Self::RebuildStarted,
            "RebuildCompleted" => Self::RebuildCompleted,
            "FeedBecameStale" => Self::FeedBecameStale,
            "FeedBecameFresh" => Self::FeedBecameFresh,
            "ShadowMatched" => Self::ShadowMatched,
            "ShadowConflict" => Self::ShadowConflict,
            "ShadowUnavailable" => Self::ShadowUnavailable,
            "AuditBackpressureStarted" => Self::AuditBackpressureStarted,
            "AuditBackpressureCleared" => Self::AuditBackpressureCleared,
            "ClockQualityChanged" => Self::ClockQualityChanged,
            "ConnectionLost" => Self::ConnectionLost,
            "ConnectionRestored" => Self::ConnectionRestored,
            _ => return None,
        })
    }
}

/// Payload for a semantic trust decision prior to ingress assignment.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SemanticTrustDecision {
    pub kind: SemanticTrustDecisionKind,
    pub venue: String,
    pub instrument: String,
    pub role: ConnectionRole,
    pub generation: u64,
    /// Counterpart generation for paired shadow evidence.
    ///
    /// Shadow decisions use `generation` for Primary and this field for Shadow.
    pub peer_generation: Option<u64>,
    /// Optional clock quality carried with [`SemanticTrustDecisionKind::ClockQualityChanged`].
    pub clock_quality: Option<ClockQuality>,
    /// Stable evidence hash (BLAKE3 of supporting observation bytes or explicit evidence).
    pub evidence_hash: [u8; 32],
}

/// Message on the bounded audit channel (diagnostic path).
///
/// All primary audit writes (observations, shadow matches, clock samples,
/// rollups) travel on this single bounded non-lossy channel so the SQLite
/// owner is the only writer. Producers must not open the store for the live path.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AuditChannelMessage {
    Observation(ObservationRow),
    ShadowMatch(ShadowMatchRow),
    ClockSample(ClockSampleRow),
    Rollup(RollupRow),
    /// Deferred QueueBlocked persistence after capacity returns (optional on-channel form).
    QueueBlocked {
        venue_code: String,
        instrument: Option<String>,
        connection_id: String,
        role: String,
        generation: u64,
        enqueue_mono_ns: u128,
        blocked_since_mono_ns: u128,
        recorded_wall_utc_ns: i128,
        recorded_mono_ns: u128,
    },
}

/// Error from non-blocking audit enqueue.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuditEnqueueError {
    /// Channel at capacity; health already marked Degraded (nothing enqueued).
    QueueBlocked,
    /// Receiver dropped (writer stopped).
    Disconnected,
}

const AUDIT_HEALTH_BITS: u32 = 2;
const AUDIT_HEALTH_MASK: u64 = (1 << AUDIT_HEALTH_BITS) - 1;

fn pack_audit_health(revision: u64, health: AuditHealth) -> u64 {
    (revision << AUDIT_HEALTH_BITS) | u64::from(health.as_u8())
}

fn unpack_audit_health(snapshot: u64) -> AuditHealth {
    AuditHealth::from_u8((snapshot & AUDIT_HEALTH_MASK) as u8)
}

/// Opaque authorization to clear one exact degraded audit-health revision.
#[derive(Debug)]
pub struct AuditRecoveryToken {
    snapshot: u64,
}

/// Result of one durable audit drain opportunity.
#[derive(Debug)]
pub struct AuditDrainOutcome {
    pub persisted: usize,
    pub recovery: Option<AuditRecoveryToken>,
}

/// Shared revisioned audit health updated without touching a full queue.
#[derive(Clone, Debug)]
pub struct AuditHealthWatch {
    /// Packed `(revision, state)`. A token may only clear the exact packed value.
    atomic: Arc<AtomicU64>,
}

impl AuditHealthWatch {
    pub fn new(initial: AuditHealth) -> Self {
        Self {
            atomic: Arc::new(AtomicU64::new(pack_audit_health(0, initial))),
        }
    }

    pub fn get(&self) -> AuditHealth {
        unpack_audit_health(self.atomic.load(Ordering::SeqCst))
    }

    /// Irreversibly invalidate this audit pipeline.
    pub fn invalidate(&self) {
        self.transition(AuditHealth::Invalid);
    }

    fn transition(&self, health: AuditHealth) {
        self.transition_inner(health, |_| {});
    }

    #[cfg(test)]
    fn transition_with_before_cas<F>(&self, health: AuditHealth, before_cas: F)
    where
        F: FnMut(u64),
    {
        self.transition_inner(health, before_cas);
    }

    fn transition_inner<F>(&self, health: AuditHealth, mut before_cas: F)
    where
        F: FnMut(u64),
    {
        let mut current = self.atomic.load(Ordering::SeqCst);
        loop {
            if unpack_audit_health(current) == AuditHealth::Invalid {
                return;
            }
            let revision = current >> AUDIT_HEALTH_BITS;
            if revision >= (u64::MAX >> AUDIT_HEALTH_BITS) {
                before_cas(current);
                let invalid = pack_audit_health(revision, AuditHealth::Invalid);
                match self.atomic.compare_exchange(
                    current,
                    invalid,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                ) {
                    Ok(_) => return,
                    Err(observed) => current = observed,
                }
                continue;
            }
            let next_revision = revision + 1;
            let next = pack_audit_health(next_revision, health);
            match self
                .atomic
                .compare_exchange(current, next, Ordering::SeqCst, Ordering::SeqCst)
            {
                Ok(_) => return,
                Err(observed) => current = observed,
            }
        }
    }

    fn degraded_snapshot(&self) -> Option<u64> {
        let snapshot = self.atomic.load(Ordering::SeqCst);
        (unpack_audit_health(snapshot) == AuditHealth::Degraded).then_some(snapshot)
    }

    fn snapshot_is_current(&self, snapshot: u64) -> bool {
        self.atomic.load(Ordering::SeqCst) == snapshot
    }

    fn claim_recovery(&self, token: AuditRecoveryToken) -> bool {
        if unpack_audit_health(token.snapshot) != AuditHealth::Degraded {
            return false;
        }
        let revision = token.snapshot >> AUDIT_HEALTH_BITS;
        self.atomic
            .compare_exchange(
                token.snapshot,
                pack_audit_health(revision, AuditHealth::Healthy),
                Ordering::SeqCst,
                Ordering::SeqCst,
            )
            .is_ok()
    }
}

/// Deferred QueueBlocked evidence (never stuffed into a full audit queue).
#[derive(Clone, Debug, PartialEq, Eq)]
struct PendingQueueBlock {
    venue_code: String,
    instrument: Option<String>,
    connection_id: String,
    role: String,
    generation: u64,
    /// Monotonic time when the producer first observed the full queue.
    enqueue_mono_ns: u128,
    blocked_since_mono_ns: u128,
}

/// Bounded non-lossy audit producer (fail-closed on congestion).
pub struct AuditProducer {
    tx: std::sync::mpsc::SyncSender<AuditChannelMessage>,
    health: AuditHealthWatch,
    /// Pending QueueBlocked metadata shared with the writer (not enqueued when full).
    pending_block: Arc<Mutex<Option<PendingQueueBlock>>>,
}

impl AuditProducer {
    /// Create a bounded producer/consumer pair with capacity `bound`.
    pub fn bounded(bound: usize) -> (Self, AuditConsumer) {
        let (tx, rx) = std::sync::mpsc::sync_channel(bound.max(1));
        let health = AuditHealthWatch::new(AuditHealth::Healthy);
        let pending_block = Arc::new(Mutex::new(None));
        let producer = Self {
            tx,
            health: health.clone(),
            pending_block: Arc::clone(&pending_block),
        };
        let consumer = AuditConsumer {
            rx,
            health: health.clone(),
            pending_block,
        };
        (producer, consumer)
    }

    pub fn health(&self) -> AuditHealth {
        self.health.get()
    }

    pub fn health_watch(&self) -> AuditHealthWatch {
        self.health.clone()
    }

    /// Non-blocking enqueue. On full queue: mark Degraded immediately, do not enqueue.
    pub fn try_enqueue(&self, msg: AuditChannelMessage) -> Result<(), AuditEnqueueError> {
        match self.tx.try_send(msg) {
            Ok(()) => Ok(()),
            Err(std::sync::mpsc::TrySendError::Full(msg)) => {
                self.record_block_without_enqueue(&msg);
                Err(AuditEnqueueError::QueueBlocked)
            }
            Err(std::sync::mpsc::TrySendError::Disconnected(_)) => {
                self.health.invalidate();
                Err(AuditEnqueueError::Disconnected)
            }
        }
    }

    /// Enqueue a generated row while retaining exact originating feed identity
    /// in the deferred QueueBlocked side channel when capacity is exhausted.
    pub fn try_enqueue_for_feed(
        &self,
        msg: AuditChannelMessage,
        obs: &TransportObservation,
        enqueue_mono_ns: u128,
    ) -> Result<(), AuditEnqueueError> {
        match self.tx.try_send(msg) {
            Ok(()) => Ok(()),
            Err(std::sync::mpsc::TrySendError::Full(_)) => {
                let mut pending = self.pending_block.lock().expect("pending_block");
                if pending.is_none() {
                    *pending = Some(PendingQueueBlock {
                        venue_code: obs.venue_code.clone(),
                        instrument: obs.instrument.clone(),
                        connection_id: obs.connection_id.clone(),
                        role: role_name(obs.role).into(),
                        generation: obs.generation,
                        enqueue_mono_ns,
                        blocked_since_mono_ns: enqueue_mono_ns,
                    });
                }
                // Publish the new degraded revision only after evidence is retained.
                self.health.transition(AuditHealth::Degraded);
                Err(AuditEnqueueError::QueueBlocked)
            }
            Err(std::sync::mpsc::TrySendError::Disconnected(_)) => {
                self.health.invalidate();
                Err(AuditEnqueueError::Disconnected)
            }
        }
    }

    /// Enqueue a transport observation converted to a storage row.
    pub fn try_enqueue_observation(
        &self,
        obs: &TransportObservation,
        recorded_wall_utc_ns: i128,
        recorded_mono_ns: u128,
        semantic_ingest_seq: Option<u64>,
        enqueue_mono_ns: Option<u128>,
        dequeue_mono_ns: Option<u128>,
    ) -> Result<(), AuditEnqueueError> {
        let row = observation_to_row(
            obs,
            recorded_wall_utc_ns,
            recorded_mono_ns,
            semantic_ingest_seq,
            enqueue_mono_ns,
            dequeue_mono_ns,
        );
        self.try_enqueue(AuditChannelMessage::Observation(row))
    }

    /// Enqueue a shadow match row for the SQLite owner to persist.
    pub fn try_enqueue_shadow_match(&self, row: ShadowMatchRow) -> Result<(), AuditEnqueueError> {
        self.try_enqueue(AuditChannelMessage::ShadowMatch(row))
    }

    /// Enqueue a clock sample row for the SQLite owner to persist.
    pub fn try_enqueue_clock_sample(&self, row: ClockSampleRow) -> Result<(), AuditEnqueueError> {
        self.try_enqueue(AuditChannelMessage::ClockSample(row))
    }

    /// Enqueue a rollup row for the SQLite owner to persist.
    pub fn try_enqueue_rollup(&self, row: RollupRow) -> Result<(), AuditEnqueueError> {
        self.try_enqueue(AuditChannelMessage::Rollup(row))
    }

    fn record_block_without_enqueue(&self, msg: &AuditChannelMessage) {
        let (venue, instrument, conn, role, gen, mono) = match msg {
            AuditChannelMessage::Observation(r) => (
                r.venue_code.clone(),
                r.instrument.clone(),
                r.connection_id.clone(),
                r.role.clone(),
                r.generation,
                r.recorded_mono_ns,
            ),
            AuditChannelMessage::ShadowMatch(r) => (
                r.venue_code.clone(),
                Some(r.instrument.clone()),
                format!("shadow:{}", r.instrument),
                "Primary".into(),
                r.primary_generation,
                r.recorded_mono_ns,
            ),
            AuditChannelMessage::ClockSample(r) => (
                "clock".into(),
                None,
                r.sample_kind.clone(),
                "Primary".into(),
                0,
                r.recorded_mono_ns,
            ),
            AuditChannelMessage::Rollup(r) => (
                r.venue_code.clone(),
                r.instrument.clone(),
                r.instrument.clone().unwrap_or_else(|| "rollup".into()),
                r.role.clone().unwrap_or_else(|| "Primary".into()),
                0,
                r.recorded_mono_ns,
            ),
            AuditChannelMessage::QueueBlocked {
                venue_code,
                instrument,
                connection_id,
                role,
                generation,
                recorded_mono_ns,
                ..
            } => (
                venue_code.clone(),
                instrument.clone(),
                connection_id.clone(),
                role.clone(),
                *generation,
                *recorded_mono_ns,
            ),
        };
        let mut pending = self.pending_block.lock().expect("pending_block");
        if pending.is_none() {
            *pending = Some(PendingQueueBlock {
                venue_code: venue,
                instrument,
                connection_id: conn,
                role,
                generation: gen,
                enqueue_mono_ns: mono,
                blocked_since_mono_ns: mono,
            });
        }
        // Publish the new degraded revision only after evidence is retained.
        self.health.transition(AuditHealth::Degraded);
    }
}

/// Consumer side of the bounded audit channel (owned by the SQLite writer task).
pub struct AuditConsumer {
    rx: std::sync::mpsc::Receiver<AuditChannelMessage>,
    health: AuditHealthWatch,
    pending_block: Arc<Mutex<Option<PendingQueueBlock>>>,
}

impl AuditConsumer {
    pub fn health(&self) -> AuditHealth {
        self.health.get()
    }

    pub fn health_watch(&self) -> AuditHealthWatch {
        self.health.clone()
    }

    /// Blocking receive.
    pub fn recv(&self) -> Result<AuditChannelMessage, std::sync::mpsc::RecvError> {
        self.rx.recv()
    }

    /// Non-blocking receive.
    /// Blocking receive with timeout (drain-loop pacing without sleep polling).
    pub fn recv_timeout(
        &self,
        timeout: std::time::Duration,
    ) -> Result<AuditChannelMessage, std::sync::mpsc::RecvTimeoutError> {
        self.rx.recv_timeout(timeout)
    }

    pub fn try_recv(&self) -> Result<AuditChannelMessage, std::sync::mpsc::TryRecvError> {
        self.rx.try_recv()
    }

    /// Persist deferred QueueBlocked after capacity has returned (writer-side).
    ///
    /// Does not enqueue into the audit channel — writes directly to SQLite with
    /// enqueue (block-start) and dequeue (`recorded_mono_ns`) mono timestamps.
    ///
    /// Callers **must** pass real wall/mono clocks at drain time; zero placeholders
    /// are not accepted as a convenience default.
    pub fn persist_pending_queue_blocked(
        &self,
        store: &TransportAuditStore,
        wall_utc_ns: i128,
        mono_ns: u128,
    ) -> Result<bool, storage::StorageError> {
        let block = {
            let g = self.pending_block.lock().expect("pending_block");
            g.clone()
        };
        let Some(block) = block else {
            return Ok(false);
        };
        let row = ObservationRow {
            venue_code: block.venue_code.clone(),
            instrument: block.instrument.clone(),
            connection_id: block.connection_id.clone(),
            role: block.role.clone(),
            generation: block.generation,
            kind: transport_kind_str(TransportEventKind::QueueBlocked).into(),
            source_event_time_ns: None,
            cursor_text: None,
            receive_wall_utc_ns: None,
            receive_monotonic_ns: None,
            parse_done_monotonic_ns: None,
            raw_len: None,
            raw_blake3: None,
            detail_code: Some(format!(
                "blocked_since_mono={}",
                block.blocked_since_mono_ns
            )),
            semantic_ingest_seq: None,
            enqueue_mono_ns: Some(block.enqueue_mono_ns),
            dequeue_mono_ns: Some(mono_ns),
            recorded_wall_utc_ns: wall_utc_ns,
            recorded_mono_ns: mono_ns,
        };
        store.insert_observation(&row)?;
        let mut pending = self.pending_block.lock().expect("pending_block");
        if pending.as_ref() == Some(&block) {
            *pending = None;
        }
        Ok(true)
    }

    /// Drain available messages into `store` (writer-side persistence).
    ///
    /// After draining (capacity returned), also persists any deferred QueueBlocked
    /// using the provided wall/mono clocks (must be real drain-time stamps).
    pub fn drain_into_store(
        &self,
        store: &TransportAuditStore,
        wall_utc_ns: i128,
        mono_ns: u128,
    ) -> Result<usize, storage::StorageError> {
        self.drain_into_store_with_recovery(store, wall_utc_ns, mono_ns)
            .map(|outcome| outcome.persisted)
    }

    /// Drain all currently available rows and return a revision-bound recovery
    /// token only after durable deferred evidence and connected `Empty`.
    pub fn drain_into_store_with_recovery(
        &self,
        store: &TransportAuditStore,
        wall_utc_ns: i128,
        mono_ns: u128,
    ) -> Result<AuditDrainOutcome, storage::StorageError> {
        let mut n = 0;
        loop {
            match self.rx.try_recv() {
                Ok(message) => {
                    Self::persist_message(store, message)?;
                    n += 1;
                }
                Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                    if self.persist_pending_queue_blocked(store, wall_utc_ns, mono_ns)? {
                        n += 1;
                    }
                    return Ok(AuditDrainOutcome {
                        persisted: n,
                        recovery: None,
                    });
                }
                Err(std::sync::mpsc::TryRecvError::Empty) => {
                    if self.persist_pending_queue_blocked(store, wall_utc_ns, mono_ns)? {
                        n += 1;
                    }
                    let Some(snapshot) = self.health.degraded_snapshot() else {
                        return Ok(AuditDrainOutcome {
                            persisted: n,
                            recovery: None,
                        });
                    };
                    if self.pending_block.lock().expect("pending_block").is_some() {
                        continue;
                    }
                    match self.rx.try_recv() {
                        Ok(message) => {
                            Self::persist_message(store, message)?;
                            n += 1;
                        }
                        Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                            return Ok(AuditDrainOutcome {
                                persisted: n,
                                recovery: None,
                            });
                        }
                        Err(std::sync::mpsc::TryRecvError::Empty) => {
                            let recovery = self
                                .health
                                .snapshot_is_current(snapshot)
                                .then_some(AuditRecoveryToken { snapshot });
                            return Ok(AuditDrainOutcome {
                                persisted: n,
                                recovery,
                            });
                        }
                    }
                }
            }
        }
    }

    /// Atomically clear only the exact degraded revision represented by `token`.
    pub fn claim_recovery(&self, token: AuditRecoveryToken) -> bool {
        self.health.claim_recovery(token)
    }

    /// Persist one channel message with its canonical row mapping.
    ///
    /// Shared by [`Self::drain_into_store`] and callers that receive single
    /// messages via [`Self::recv_timeout`], so the QueueBlocked → observation
    /// mapping exists exactly once.
    pub fn persist_message(
        store: &TransportAuditStore,
        message: AuditChannelMessage,
    ) -> Result<(), storage::StorageError> {
        match message {
            AuditChannelMessage::Observation(row) => store.insert_observation(&row).map(|_| ()),
            AuditChannelMessage::ShadowMatch(row) => store.insert_shadow_match(&row).map(|_| ()),
            AuditChannelMessage::ClockSample(row) => store.insert_clock_sample(&row).map(|_| ()),
            AuditChannelMessage::Rollup(row) => store.insert_rollup(&row).map(|_| ()),
            AuditChannelMessage::QueueBlocked {
                venue_code,
                instrument,
                connection_id,
                role,
                generation,
                enqueue_mono_ns,
                blocked_since_mono_ns,
                recorded_wall_utc_ns,
                recorded_mono_ns,
            } => {
                // On-channel QueueBlocked form when capacity existed at enqueue.
                let row = ObservationRow {
                    venue_code,
                    instrument,
                    connection_id,
                    role,
                    generation,
                    kind: transport_kind_str(TransportEventKind::QueueBlocked).into(),
                    source_event_time_ns: None,
                    cursor_text: None,
                    receive_wall_utc_ns: None,
                    receive_monotonic_ns: None,
                    parse_done_monotonic_ns: None,
                    raw_len: None,
                    raw_blake3: None,
                    detail_code: Some(format!("blocked_since_mono={blocked_since_mono_ns}")),
                    semantic_ingest_seq: None,
                    enqueue_mono_ns: Some(enqueue_mono_ns),
                    dequeue_mono_ns: Some(recorded_mono_ns),
                    recorded_wall_utc_ns,
                    recorded_mono_ns,
                };
                store.insert_observation(&row).map(|_| ())
            }
        }
    }
}

/// Apply semantic decisions only after durable ingress assignment.
pub struct FeedTrustController {
    trust: FeedTrust,
    /// When true, discovery is treated as ok (set out-of-band for REST discovery).
    discovery_ok: bool,
}

impl FeedTrustController {
    pub fn new() -> Self {
        Self {
            trust: FeedTrust::initial(),
            discovery_ok: false,
        }
    }

    pub fn trust(&self) -> &FeedTrust {
        &self.trust
    }

    /// Mark discovery success (not a Section-4 semantic event; REST path).
    pub fn set_discovery_ok(&mut self, ok: bool) {
        self.discovery_ok = ok;
        self.trust.discovery_ok = ok;
    }

    /// Encode + ingest semantic decision, then apply FeedTrust mutation.
    ///
    /// Live applies only after the decision is durable and assigned.
    pub async fn apply_semantic(
        &mut self,
        ingress: &IngressCoordinator,
        decision: SemanticTrustDecision,
    ) -> Result<AssignedMeta, IngressError> {
        let wire = encode_semantic_decision(&decision);
        let source = EventSourceMeta {
            venue: decision.venue.clone(),
            instrument: decision.instrument.clone(),
            stream: SEMANTIC_TRUST_STREAM.into(),
            source_event_time_ns: None,
            venue_cursor: format!("{}:{}", decision.role_str(), decision.generation),
            adapter_schema_version: SEMANTIC_TRUST_SCHEMA,
            socket_receive: None,
            parse_done_monotonic_ns: None,
            generation: Some(decision.generation),
            raw_blake3: Some(decision.evidence_hash),
        };
        let meta = ingress
            .ingest(RawInput {
                schema_version: SEMANTIC_TRUST_SCHEMA,
                payload: wire,
                source,
            })
            .await?;
        // Durable + assigned → apply local state.
        self.apply_for_replay(&decision);
        Ok(meta)
    }

    /// Apply a decision that was **already** made durable (replay / post-ingress only).
    ///
    /// **Not** for the live path: live callers must use [`Self::apply_semantic`],
    /// which fsyncs via ingress before mutating FeedTrust.
    ///
    /// Public for replay engines that re-apply decisions already present in the
    /// raw log (same mutation order as live post-fsync apply).
    pub fn apply_durable(&mut self, decision: &SemanticTrustDecision) {
        self.apply_for_replay(decision);
    }

    /// Crate-internal apply after durable assignment (live + tests).
    pub(crate) fn apply_for_replay(&mut self, decision: &SemanticTrustDecision) {
        match decision.kind {
            SemanticTrustDecisionKind::DiscoverySucceeded => {
                self.discovery_ok = true;
            }
            SemanticTrustDecisionKind::DiscoveryFailed => {
                self.discovery_ok = false;
            }
            SemanticTrustDecisionKind::ConnectionRestored => {
                self.trust.websocket_connected = true;
            }
            SemanticTrustDecisionKind::ConnectionLost => {
                self.trust.websocket_connected = false;
                self.trust.subscription_ack = false;
                self.trust.first_snapshot = false;
                self.trust.fresh = false;
            }
            SemanticTrustDecisionKind::SubscriptionAccepted => {
                self.trust.subscription_ack = true;
            }
            SemanticTrustDecisionKind::FirstSnapshotAccepted => {
                self.trust.first_snapshot = true;
                self.trust.continuity_healthy = true;
            }
            SemanticTrustDecisionKind::ContinuityBroken => {
                self.trust.continuity_healthy = false;
                self.trust.fresh = false;
            }
            SemanticTrustDecisionKind::RebuildStarted => {
                self.trust.continuity_healthy = false;
                self.trust.first_snapshot = false;
                self.trust.fresh = false;
            }
            SemanticTrustDecisionKind::RebuildCompleted => {
                self.trust.continuity_healthy = true;
                self.trust.first_snapshot = true;
            }
            SemanticTrustDecisionKind::FeedBecameStale => {
                self.trust.fresh = false;
            }
            SemanticTrustDecisionKind::FeedBecameFresh => {
                self.trust.fresh = true;
            }
            SemanticTrustDecisionKind::ShadowMatched => {
                self.trust.shadow_healthy = true;
            }
            SemanticTrustDecisionKind::ShadowConflict
            | SemanticTrustDecisionKind::ShadowUnavailable => {
                self.trust.shadow_healthy = false;
            }
            SemanticTrustDecisionKind::AuditBackpressureStarted => {
                self.trust.audit_health = AuditHealth::Degraded;
            }
            SemanticTrustDecisionKind::AuditBackpressureCleared => {
                self.trust.audit_health = AuditHealth::Healthy;
            }
            SemanticTrustDecisionKind::ClockQualityChanged => {
                if let Some(q) = decision.clock_quality {
                    self.trust.clock_quality = q;
                }
            }
        }
        // Keep discovery flag authoritative.
        self.trust.discovery_ok = self.discovery_ok;
    }
}

impl Default for FeedTrustController {
    fn default() -> Self {
        Self::new()
    }
}

impl SemanticTrustDecision {
    fn role_str(&self) -> &'static str {
        match self.role {
            ConnectionRole::Primary => "Primary",
            ConnectionRole::Shadow => "Shadow",
        }
    }
}

/// Encode a versioned semantic trust decision wire payload.
///
/// Layout (v1):
/// `schema_u16_le | kind_len_u16_le | kind_utf8 | venue_len | venue | instrument_len | instrument
///  | role_u8 | generation_u64_le | clock_flag | [clock_u8] | evidence_hash[32]
///  | peer_generation_flag | [peer_generation_u64_le]`
pub fn encode_semantic_decision(d: &SemanticTrustDecision) -> Vec<u8> {
    let kind = d.kind.as_str().as_bytes();
    let mut out = Vec::with_capacity(
        2 + 2 + kind.len() + 2 + d.venue.len() + 2 + d.instrument.len() + 1 + 8 + 1 + 1 + 32 + 9,
    );
    out.extend_from_slice(&SEMANTIC_TRUST_SCHEMA.to_le_bytes());
    out.extend_from_slice(&(kind.len() as u16).to_le_bytes());
    out.extend_from_slice(kind);
    out.extend_from_slice(&(d.venue.len() as u16).to_le_bytes());
    out.extend_from_slice(d.venue.as_bytes());
    out.extend_from_slice(&(d.instrument.len() as u16).to_le_bytes());
    out.extend_from_slice(d.instrument.as_bytes());
    out.push(match d.role {
        ConnectionRole::Primary => 0,
        ConnectionRole::Shadow => 1,
    });
    out.extend_from_slice(&d.generation.to_le_bytes());
    match d.clock_quality {
        Some(q) => {
            out.push(1);
            out.push(match q {
                ClockQuality::Valid => 0,
                ClockQuality::UnknownUncertainty => 1,
                ClockQuality::Invalid => 2,
            });
        }
        None => out.push(0),
    }
    out.extend_from_slice(&d.evidence_hash);
    match d.peer_generation {
        Some(generation) => {
            out.push(1);
            out.extend_from_slice(&generation.to_le_bytes());
        }
        None => out.push(0),
    }
    out
}

/// Decode a versioned semantic trust decision wire payload.
pub fn decode_semantic_decision(
    bytes: &[u8],
) -> Result<SemanticTrustDecision, SemanticDecodeError> {
    let mut i = 0;
    let schema = read_u16(bytes, &mut i)?;
    if schema != SEMANTIC_TRUST_SCHEMA {
        return Err(SemanticDecodeError::UnsupportedSchema(schema));
    }
    let kind = read_str(bytes, &mut i)?;
    let kind =
        SemanticTrustDecisionKind::parse(&kind).ok_or(SemanticDecodeError::UnknownKind(kind))?;
    let venue = read_str(bytes, &mut i)?;
    let instrument = read_str(bytes, &mut i)?;
    let role = match read_u8(bytes, &mut i)? {
        0 => ConnectionRole::Primary,
        1 => ConnectionRole::Shadow,
        o => return Err(SemanticDecodeError::InvalidRole(o)),
    };
    let generation = read_u64(bytes, &mut i)?;
    let clock_quality = match read_u8(bytes, &mut i)? {
        0 => None,
        1 => {
            let q = match read_u8(bytes, &mut i)? {
                0 => ClockQuality::Valid,
                1 => ClockQuality::UnknownUncertainty,
                2 => ClockQuality::Invalid,
                o => return Err(SemanticDecodeError::InvalidClock(o)),
            };
            Some(q)
        }
        o => return Err(SemanticDecodeError::InvalidClockFlag(o)),
    };
    if bytes.len() < i + 32 {
        return Err(SemanticDecodeError::Truncated);
    }
    let mut evidence_hash = [0u8; 32];
    evidence_hash.copy_from_slice(&bytes[i..i + 32]);
    i += 32;
    let peer_generation = if i == bytes.len() {
        // Exact legacy v1 payload: the optional suffix did not exist yet.
        None
    } else {
        match read_u8(bytes, &mut i)? {
            0 => None,
            1 => Some(read_u64(bytes, &mut i)?),
            flag => return Err(SemanticDecodeError::InvalidPeerGenerationFlag(flag)),
        }
    };
    if i != bytes.len() {
        return Err(SemanticDecodeError::TrailingBytes(bytes.len() - i));
    }
    Ok(SemanticTrustDecision {
        kind,
        venue,
        instrument,
        role,
        generation,
        peer_generation,
        clock_quality,
        evidence_hash,
    })
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SemanticDecodeError {
    #[error("truncated semantic trust payload")]
    Truncated,
    #[error("unsupported semantic trust schema {0}")]
    UnsupportedSchema(u16),
    #[error("unknown semantic kind {0}")]
    UnknownKind(String),
    #[error("invalid role byte {0}")]
    InvalidRole(u8),
    #[error("invalid clock quality {0}")]
    InvalidClock(u8),
    #[error("invalid clock flag {0}")]
    InvalidClockFlag(u8),
    #[error("invalid peer generation flag {0}")]
    InvalidPeerGenerationFlag(u8),
    #[error("semantic trust payload has {0} trailing bytes")]
    TrailingBytes(usize),
}
fn read_u8(b: &[u8], i: &mut usize) -> Result<u8, SemanticDecodeError> {
    if *i >= b.len() {
        return Err(SemanticDecodeError::Truncated);
    }
    let v = b[*i];
    *i += 1;
    Ok(v)
}

fn read_u16(b: &[u8], i: &mut usize) -> Result<u16, SemanticDecodeError> {
    if *i + 2 > b.len() {
        return Err(SemanticDecodeError::Truncated);
    }
    let v = u16::from_le_bytes([b[*i], b[*i + 1]]);
    *i += 2;
    Ok(v)
}

fn read_u64(b: &[u8], i: &mut usize) -> Result<u64, SemanticDecodeError> {
    if *i + 8 > b.len() {
        return Err(SemanticDecodeError::Truncated);
    }
    let mut a = [0u8; 8];
    a.copy_from_slice(&b[*i..*i + 8]);
    *i += 8;
    Ok(u64::from_le_bytes(a))
}

fn read_str(b: &[u8], i: &mut usize) -> Result<String, SemanticDecodeError> {
    let len = read_u16(b, i)? as usize;
    if *i + len > b.len() {
        return Err(SemanticDecodeError::Truncated);
    }
    let s = std::str::from_utf8(&b[*i..*i + len])
        .map_err(|_| SemanticDecodeError::Truncated)?
        .to_string();
    *i += len;
    Ok(s)
}

/// Convert a transport observation to a storage row.
pub fn observation_to_row(
    obs: &TransportObservation,
    recorded_wall_utc_ns: i128,
    recorded_mono_ns: u128,
    semantic_ingest_seq: Option<u64>,
    enqueue_mono_ns: Option<u128>,
    dequeue_mono_ns: Option<u128>,
) -> ObservationRow {
    ObservationRow {
        venue_code: obs.venue_code.clone(),
        instrument: obs.instrument.clone(),
        connection_id: obs.connection_id.clone(),
        role: match obs.role {
            ConnectionRole::Primary => "Primary".into(),
            ConnectionRole::Shadow => "Shadow".into(),
        },
        generation: obs.generation,
        kind: transport_kind_str(obs.kind).into(),
        source_event_time_ns: obs.source_event_time_ns,
        cursor_text: obs.cursor.map(|c| format!("{c:?}")),
        receive_wall_utc_ns: obs.receive.map(|r| r.wall_utc_ns),
        receive_monotonic_ns: obs.receive.map(|r| r.monotonic_ns),
        parse_done_monotonic_ns: obs.parse_done_monotonic_ns,
        raw_len: obs.raw_len,
        raw_blake3: obs.raw_blake3,
        detail_code: obs.detail_code.clone(),
        semantic_ingest_seq,
        enqueue_mono_ns,
        dequeue_mono_ns,
        recorded_wall_utc_ns,
        recorded_mono_ns,
    }
}

fn transport_kind_str(k: TransportEventKind) -> &'static str {
    match k {
        TransportEventKind::ConnectStarted => "ConnectStarted",
        TransportEventKind::Connected => "Connected",
        TransportEventKind::SubscribeSent => "SubscribeSent",
        TransportEventKind::SubscribeAck => "SubscribeAck",
        TransportEventKind::DataFrameReceived => "DataFrameReceived",
        TransportEventKind::ApplicationPingSent => "ApplicationPingSent",
        TransportEventKind::ApplicationPongReceived => "ApplicationPongReceived",
        TransportEventKind::ProtocolPingReceived => "ProtocolPingReceived",
        TransportEventKind::ProtocolPongReceived => "ProtocolPongReceived",
        TransportEventKind::ProtocolPongSent => "ProtocolPongSent",
        TransportEventKind::SequenceGap => "SequenceGap",
        TransportEventKind::Duplicate => "Duplicate",
        TransportEventKind::ReconnectScheduled => "ReconnectScheduled",
        TransportEventKind::Disconnected => "Disconnected",
        TransportEventKind::ParseRejected => "ParseRejected",
        TransportEventKind::QueueBlocked => "QueueBlocked",
    }
}

/// Evidence hash helper for semantic decisions (BLAKE3 of stable bytes).
pub fn evidence_hash(bytes: &[u8]) -> [u8; 32] {
    stable_payload_hash(bytes)
}

/// Re-export deterministic rollup builder for latency/freshness windows.
pub use storage::compute_deterministic_rollup as build_latency_rollup;

/// Build a rollup row from observation samples (socket→parse and inter-arrival).
pub fn build_freshness_rollup(input: DeterministicRollupInput) -> RollupRow {
    compute_deterministic_rollup(input)
}

const AUDIT_WINDOW_NS: u128 = 1_000_000_000;
const MAX_PENDING_QUEUE_BLOCK_WINDOWS: usize = 256;

/// Bounds used when classifying exchange source-time evidence.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AuditAccumulatorConfig {
    pub max_exchange_offset_ns: i128,
}

impl Default for AuditAccumulatorConfig {
    fn default() -> Self {
        Self {
            max_exchange_offset_ns: 1_000_000_000,
        }
    }
}

#[derive(Clone, Debug, Default)]
struct AuditWindowState {
    generation: u64,
    window_start_mono_ns: u128,
    last_recorded_mono_ns: u128,
    observation_count: u64,
    data_frame_count: u64,
    gap_count: u64,
    queue_blocked_count: u64,
    socket_to_parse_ns: Vec<u64>,
    inter_arrival_ns: Vec<u64>,
    previous_receive_mono_ns: Option<u128>,
}

impl AuditWindowState {
    fn new(generation: u64, window_start_mono_ns: u128) -> Self {
        Self {
            generation,
            window_start_mono_ns,
            ..Self::default()
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct PendingQueueBlockKey {
    feed: FeedKey,
    generation: u64,
    window_start_mono_ns: u128,
}

#[derive(Clone, Copy, Debug, Default)]
struct PendingQueueBlockWindow {
    count: u64,
    last_recorded_mono_ns: u128,
}

/// Deterministic, storage-agnostic accumulator for exact canonical feeds.
///
/// The caller is responsible for passing only normalized observations and for
/// enqueueing every returned message through [`AuditProducer`].
pub struct AuditWindowAccumulator {
    config: AuditAccumulatorConfig,
    windows: HashMap<FeedKey, AuditWindowState>,
    pending_queue_blocked: HashMap<PendingQueueBlockKey, PendingQueueBlockWindow>,
}

impl Default for AuditWindowAccumulator {
    fn default() -> Self {
        Self::new(AuditAccumulatorConfig::default())
    }
}

impl AuditWindowAccumulator {
    pub fn new(config: AuditAccumulatorConfig) -> Self {
        Self {
            config,
            windows: HashMap::new(),
            pending_queue_blocked: HashMap::new(),
        }
    }
    fn latest_generation(&self, feed: &FeedKey) -> Option<u64> {
        self.pending_queue_blocked
            .keys()
            .filter(|key| &key.feed == feed)
            .map(|key| key.generation)
            .chain(self.windows.get(feed).map(|state| state.generation))
            .max()
    }

    /// Record exact queue-backpressure evidence without enqueueing into the full channel.
    ///
    /// Evidence is bounded and merged into the matching deterministic feed window on
    /// a later boundary or planned flush. `false` means the bounded side state is full.
    pub fn record_queue_blocked(
        &mut self,
        obs: &TransportObservation,
        recorded_mono_ns: u128,
    ) -> bool {
        let Some(instrument) = obs.instrument.as_deref().filter(|value| !value.is_empty()) else {
            return true;
        };
        let feed = FeedKey::new(&obs.venue_code, instrument, obs.role);
        if self
            .latest_generation(&feed)
            .is_some_and(|generation| obs.generation < generation)
        {
            return true;
        }
        let key = PendingQueueBlockKey {
            feed,
            generation: obs.generation,
            window_start_mono_ns: recorded_mono_ns / AUDIT_WINDOW_NS * AUDIT_WINDOW_NS,
        };
        if !self.pending_queue_blocked.contains_key(&key)
            && self.pending_queue_blocked.len() >= MAX_PENDING_QUEUE_BLOCK_WINDOWS
        {
            return false;
        }
        let pending = self.pending_queue_blocked.entry(key).or_default();
        pending.count = pending.count.saturating_add(1);
        pending.last_recorded_mono_ns = pending.last_recorded_mono_ns.max(recorded_mono_ns);
        true
    }

    /// Observe one normalized row and return generated clock/rollup messages.
    pub fn observe(
        &mut self,
        obs: &TransportObservation,
        recorded_wall_utc_ns: i128,
        recorded_mono_ns: u128,
    ) -> Vec<AuditChannelMessage> {
        let Some(instrument) = obs.instrument.as_deref().filter(|value| !value.is_empty()) else {
            return Vec::new();
        };
        let key = FeedKey::new(&obs.venue_code, instrument, obs.role);
        if self
            .latest_generation(&key)
            .is_some_and(|generation| obs.generation < generation)
        {
            return Vec::new();
        }
        let window_start = recorded_mono_ns / AUDIT_WINDOW_NS * AUDIT_WINDOW_NS;
        let mut generated = Vec::new();

        let replace = self.windows.get(&key).is_some_and(|state| {
            state.generation != obs.generation || state.window_start_mono_ns != window_start
        });
        let previous_receive = if replace {
            let mut state = self.windows.remove(&key).expect("window checked");
            Self::merge_pending_queue_blocked(&mut self.pending_queue_blocked, &key, &mut state);
            let same_generation = state.generation == obs.generation;
            let preserve = same_generation
                .then_some(state.previous_receive_mono_ns)
                .flatten();
            generated.push(AuditChannelMessage::Rollup(Self::rollup(
                &key,
                state,
                recorded_wall_utc_ns,
                same_generation,
            )));
            preserve
        } else {
            None
        };

        let (windows, pending_queue_blocked) = (&mut self.windows, &mut self.pending_queue_blocked);
        let state = windows
            .entry(key.clone())
            .or_insert_with(|| AuditWindowState::new(obs.generation, window_start));
        Self::merge_pending_queue_blocked(pending_queue_blocked, &key, state);
        if state.previous_receive_mono_ns.is_none() {
            state.previous_receive_mono_ns = previous_receive;
        }
        state.last_recorded_mono_ns = state.last_recorded_mono_ns.max(recorded_mono_ns);
        state.observation_count = state.observation_count.saturating_add(1);
        match obs.kind {
            TransportEventKind::DataFrameReceived => {
                state.data_frame_count = state.data_frame_count.saturating_add(1);
                let mut latency_overflow = false;
                if let Some(receive) = obs.receive {
                    if let Some(previous) = state.previous_receive_mono_ns {
                        if receive.monotonic_ns >= previous {
                            match u64::try_from(receive.monotonic_ns - previous) {
                                Ok(sample) => state.inter_arrival_ns.push(sample),
                                Err(_) => latency_overflow = true,
                            }
                        }
                    }
                    state.previous_receive_mono_ns = Some(receive.monotonic_ns);
                    if let Some(parse_done) = obs.parse_done_monotonic_ns {
                        if parse_done >= receive.monotonic_ns {
                            match u64::try_from(parse_done - receive.monotonic_ns) {
                                Ok(sample) => state.socket_to_parse_ns.push(sample),
                                Err(_) => latency_overflow = true,
                            }
                        }
                    }
                }
                generated.push(AuditChannelMessage::ClockSample(self.clock_sample(
                    obs,
                    recorded_wall_utc_ns,
                    recorded_mono_ns,
                    latency_overflow.then_some("latency_overflow"),
                )));
            }
            TransportEventKind::SequenceGap => {
                state.gap_count = state.gap_count.saturating_add(1);
            }
            TransportEventKind::QueueBlocked => {
                state.queue_blocked_count = state.queue_blocked_count.saturating_add(1);
            }
            _ => {}
        }
        generated
    }

    fn merge_pending_queue_blocked(
        pending: &mut HashMap<PendingQueueBlockKey, PendingQueueBlockWindow>,
        key: &FeedKey,
        state: &mut AuditWindowState,
    ) {
        let pending_key = PendingQueueBlockKey {
            feed: key.clone(),
            generation: state.generation,
            window_start_mono_ns: state.window_start_mono_ns,
        };
        let Some(blocked) = pending.remove(&pending_key) else {
            return;
        };
        state.observation_count = state.observation_count.saturating_add(blocked.count);
        state.queue_blocked_count = state.queue_blocked_count.saturating_add(blocked.count);
        state.last_recorded_mono_ns = state
            .last_recorded_mono_ns
            .max(blocked.last_recorded_mono_ns);
    }

    /// Flush every non-empty partial window in stable exact-key order.
    pub fn flush(
        &mut self,
        recorded_wall_utc_ns: i128,
        recorded_mono_ns: u128,
    ) -> Vec<AuditChannelMessage> {
        let mut rows: Vec<_> = self.windows.drain().collect();
        for (key, state) in &mut rows {
            Self::merge_pending_queue_blocked(&mut self.pending_queue_blocked, key, state);
        }
        rows.extend(
            self.pending_queue_blocked
                .drain()
                .map(|(pending_key, blocked)| {
                    let mut state = AuditWindowState::new(
                        pending_key.generation,
                        pending_key.window_start_mono_ns,
                    );
                    state.observation_count = blocked.count;
                    state.queue_blocked_count = blocked.count;
                    state.last_recorded_mono_ns = blocked.last_recorded_mono_ns;
                    (pending_key.feed, state)
                }),
        );
        rows.sort_by(|(a_key, a_state), (b_key, b_state)| {
            a_key
                .venue
                .cmp(&b_key.venue)
                .then_with(|| a_key.instrument.cmp(&b_key.instrument))
                .then_with(|| role_name(a_key.role).cmp(role_name(b_key.role)))
                .then_with(|| {
                    a_state
                        .window_start_mono_ns
                        .cmp(&b_state.window_start_mono_ns)
                })
                .then_with(|| a_state.generation.cmp(&b_state.generation))
        });
        rows.into_iter()
            .filter(|(_, state)| state.observation_count > 0)
            .map(|(key, mut state)| {
                state.last_recorded_mono_ns = state.last_recorded_mono_ns.min(recorded_mono_ns);
                AuditChannelMessage::Rollup(Self::rollup(&key, state, recorded_wall_utc_ns, false))
            })
            .collect()
    }

    fn rollup(
        key: &FeedKey,
        state: AuditWindowState,
        recorded_wall_utc_ns: i128,
        completed: bool,
    ) -> RollupRow {
        let window_end_mono_ns = if completed {
            state.window_start_mono_ns.saturating_add(AUDIT_WINDOW_NS)
        } else {
            state.last_recorded_mono_ns.max(state.window_start_mono_ns)
        };
        build_freshness_rollup(DeterministicRollupInput {
            venue_code: key.venue.clone(),
            instrument: Some(key.instrument.clone()),
            role: Some(role_name(key.role).into()),
            window_start_mono_ns: state.window_start_mono_ns,
            window_end_mono_ns,
            observation_count: state.observation_count,
            data_frame_count: state.data_frame_count,
            gap_count: state.gap_count,
            queue_blocked_count: state.queue_blocked_count,
            socket_to_parse_ns: state.socket_to_parse_ns,
            inter_arrival_ns: state.inter_arrival_ns,
            recorded_wall_utc_ns,
            recorded_mono_ns: state.last_recorded_mono_ns,
        })
    }

    fn clock_sample(
        &self,
        obs: &TransportObservation,
        recorded_wall_utc_ns: i128,
        recorded_mono_ns: u128,
        forced_invalid_reason: Option<&'static str>,
    ) -> ClockSampleRow {
        let instrument = obs.instrument.as_deref().unwrap_or_default();
        let identity = format!(
            "{}:{}:{}:{}",
            obs.venue_code,
            instrument,
            role_name(obs.role),
            obs.generation
        );
        let mono_invalid = matches!(
            (obs.receive, obs.parse_done_monotonic_ns),
            (Some(receive), Some(parse_done)) if receive.monotonic_ns > parse_done
        );
        let delta = obs
            .receive
            .zip(obs.source_event_time_ns)
            .map(|(receive, source)| receive.wall_utc_ns.saturating_sub(source));
        let offset = delta.and_then(|value| i64::try_from(value).ok());
        let (quality, offset_ns, source_age_ns, reason) = if mono_invalid {
            (ClockQuality::Invalid, offset, offset, "mono_order")
        } else if let Some(reason) = forced_invalid_reason {
            (ClockQuality::Invalid, offset, offset, reason)
        } else if obs.receive.is_none() || obs.source_event_time_ns.is_none() {
            (
                ClockQuality::UnknownUncertainty,
                None,
                None,
                "missing_source_or_receive",
            )
        } else if offset.is_none()
            || delta.is_some_and(|value| {
                value.unsigned_abs() > self.config.max_exchange_offset_ns.unsigned_abs()
            })
        {
            (ClockQuality::Invalid, offset, offset, "offset_out_of_bound")
        } else {
            (ClockQuality::Valid, offset, offset, "within_bound")
        };
        ClockSampleRow {
            sample_kind: format!("exchange_offset:{identity}"),
            quality: clock_quality_name(quality).into(),
            offset_ns,
            source_age_ns,
            detail: Some(format!("feed={identity};reason={reason}")),
            semantic_ingest_seq: None,
            recorded_wall_utc_ns,
            recorded_mono_ns,
        }
    }
}

fn role_name(role: ConnectionRole) -> &'static str {
    match role {
        ConnectionRole::Primary => "Primary",
        ConnectionRole::Shadow => "Shadow",
    }
}

pub fn clock_quality_name(quality: ClockQuality) -> &'static str {
    match quality {
        ClockQuality::Valid => "Valid",
        ClockQuality::UnknownUncertainty => "UnknownUncertainty",
        ClockQuality::Invalid => "Invalid",
    }
}

/// Exact identity of one required public-data feed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FeedKey {
    pub venue: String,
    pub instrument: String,
    pub role: ConnectionRole,
}

impl FeedKey {
    pub fn new(venue: &str, instrument: &str, role: ConnectionRole) -> Self {
        Self {
            venue: venue.into(),
            instrument: instrument.into(),
            role,
        }
    }
}

impl std::hash::Hash for FeedKey {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.venue.hash(state);
        self.instrument.hash(state);
        match self.role {
            ConnectionRole::Primary => 0u8,
            ConnectionRole::Shadow => 1u8,
        }
        .hash(state);
    }
}

/// Per-feed lifecycle and current connection generation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RequiredFeedState {
    pub trust: FeedTrust,
    pub generation: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ShadowTrustState {
    matched: bool,
    primary_generation: Option<u64>,
    shadow_generation: Option<u64>,
}

/// Read-only terminal shadow evidence for one exact venue/instrument pair.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShadowTrustSnapshot {
    pub matched: bool,
    pub primary_generation: Option<u64>,
    pub shadow_generation: Option<u64>,
    pub generation_safe: bool,
}

/// Fail-closed registry over an explicit required feed universe.
///
/// Feed lifecycle and generation are per exact key. Discovery is per venue,
/// shadow is per venue+instrument, and audit/clock are registry-global gates.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RequiredFeedTrustRegistry {
    feeds: HashMap<FeedKey, RequiredFeedState>,
    venue_discovery: HashMap<String, bool>,
    shadow: HashMap<(String, String), ShadowTrustState>,
    audit_health: AuditHealth,
    clock_quality: ClockQuality,
}

impl RequiredFeedTrustRegistry {
    pub fn new(venues: &[&str], instruments: &[&str], roles: &[ConnectionRole]) -> Self {
        let mut feeds = HashMap::new();
        let mut venue_discovery = HashMap::new();
        let mut shadow = HashMap::new();
        for venue in venues {
            venue_discovery.insert((*venue).to_string(), false);
            for instrument in instruments {
                shadow.insert(
                    ((*venue).to_string(), (*instrument).to_string()),
                    ShadowTrustState {
                        matched: false,
                        primary_generation: None,
                        shadow_generation: None,
                    },
                );
                for role in roles {
                    let mut trust = FeedTrust::initial();
                    // These gates have dedicated single-owner state below.
                    trust.shadow_healthy = false;
                    feeds.insert(
                        FeedKey::new(venue, instrument, *role),
                        RequiredFeedState {
                            trust,
                            generation: 0,
                        },
                    );
                }
            }
        }
        Self {
            feeds,
            venue_discovery,
            shadow,
            audit_health: AuditHealth::Initializing,
            clock_quality: ClockQuality::UnknownUncertainty,
        }
    }

    /// Lifecycle-only state for one exact feed.
    ///
    /// This omits discovery, paired-shadow, audit, and clock gates. Composite
    /// readiness is available only through the registry readiness methods.
    pub fn feed_lifecycle(&self, key: &FeedKey) -> Option<&RequiredFeedState> {
        self.feeds.get(key)
    }

    pub fn shadow_healthy(&self, venue: &str, instrument: &str) -> bool {
        let pair_key = (venue.to_string(), instrument.to_string());
        let Some(shadow) = self.shadow.get(&pair_key) else {
            return false;
        };
        let primary_key = FeedKey::new(venue, instrument, ConnectionRole::Primary);
        let shadow_key = FeedKey::new(venue, instrument, ConnectionRole::Shadow);
        let (Some(primary), Some(shadow_feed)) =
            (self.feeds.get(&primary_key), self.feeds.get(&shadow_key))
        else {
            return false;
        };
        shadow.matched
            && shadow.primary_generation == Some(primary.generation)
            && shadow.shadow_generation == Some(shadow_feed.generation)
    }

    /// Terminal discovery result for one required venue.
    pub fn venue_discovered(&self, venue: &str) -> Option<bool> {
        self.venue_discovery.get(venue).copied()
    }

    /// Terminal paired-shadow state including the exact generations it proves.
    pub fn shadow_snapshot(&self, venue: &str, instrument: &str) -> Option<ShadowTrustSnapshot> {
        let state = self
            .shadow
            .get(&(venue.to_string(), instrument.to_string()))?;
        Some(ShadowTrustSnapshot {
            matched: state.matched,
            primary_generation: state.primary_generation,
            shadow_generation: state.shadow_generation,
            generation_safe: self.shadow_healthy(venue, instrument),
        })
    }

    pub fn audit_health(&self) -> AuditHealth {
        self.audit_health
    }

    pub fn clock_quality(&self) -> ClockQuality {
        self.clock_quality
    }

    pub fn apply_durable(&mut self, decision: &SemanticTrustDecision) {
        match decision.kind {
            SemanticTrustDecisionKind::DiscoverySucceeded
            | SemanticTrustDecisionKind::DiscoveryFailed => {
                if let Some(discovered) = self.venue_discovery.get_mut(&decision.venue) {
                    *discovered = decision.kind == SemanticTrustDecisionKind::DiscoverySucceeded;
                }
            }
            SemanticTrustDecisionKind::ShadowMatched
            | SemanticTrustDecisionKind::ShadowConflict
            | SemanticTrustDecisionKind::ShadowUnavailable => {
                let key = (decision.venue.clone(), decision.instrument.clone());
                let Some(state) = self.shadow.get_mut(&key) else {
                    return;
                };
                let primary_generation = decision.generation;
                if state
                    .primary_generation
                    .is_some_and(|current| primary_generation < current)
                {
                    return;
                }
                let Some(shadow_generation) = decision.peer_generation else {
                    // Legacy shadow payloads cannot prove the paired generation.
                    state.matched = false;
                    state.primary_generation = Some(primary_generation);
                    state.shadow_generation = None;
                    return;
                };
                if state
                    .shadow_generation
                    .is_some_and(|current| shadow_generation < current)
                {
                    return;
                }
                state.primary_generation = Some(primary_generation);
                state.shadow_generation = Some(shadow_generation);
                state.matched = decision.kind == SemanticTrustDecisionKind::ShadowMatched;
            }
            SemanticTrustDecisionKind::AuditBackpressureStarted => {
                self.audit_health = AuditHealth::Degraded;
            }
            SemanticTrustDecisionKind::AuditBackpressureCleared => {
                self.audit_health = AuditHealth::Healthy;
            }
            SemanticTrustDecisionKind::ClockQualityChanged => {
                if let Some(quality) = decision.clock_quality {
                    self.clock_quality = quality;
                }
            }
            _ => self.apply_lifecycle(decision),
        }
    }

    pub fn leg_strict_usable(&self, venue: &str, instrument: &str) -> bool {
        let keys = [
            FeedKey::new(venue, instrument, ConnectionRole::Primary),
            FeedKey::new(venue, instrument, ConnectionRole::Shadow),
        ];
        keys.iter().all(|key| self.feed_strict_usable(key))
    }

    pub fn leg_fresh(&self, venue: &str, instrument: &str) -> bool {
        [ConnectionRole::Primary, ConnectionRole::Shadow]
            .iter()
            .all(|role| {
                self.feed_lifecycle(&FeedKey::new(venue, instrument, *role))
                    .map(|state| state.trust.fresh)
                    .unwrap_or(false)
            })
    }

    pub fn all_required_strict_usable(&self) -> bool {
        !self.feeds.is_empty() && self.feeds.keys().all(|key| self.feed_strict_usable(key))
    }

    pub fn required_ready_count(&self) -> (usize, usize) {
        (
            self.feeds
                .keys()
                .filter(|key| self.feed_strict_usable(key))
                .count(),
            self.feeds.len(),
        )
    }

    /// Composite terminal readiness for one exact required feed.
    pub fn feed_strict_usable(&self, key: &FeedKey) -> bool {
        let Some(state) = self.feeds.get(key) else {
            return false;
        };
        let discovered = self
            .venue_discovery
            .get(&key.venue)
            .copied()
            .unwrap_or(false);
        let shadow_healthy = self.shadow_healthy(&key.venue, &key.instrument);
        discovered
            && lifecycle_strict_usable(&state.trust)
            && shadow_healthy
            && self.audit_health == AuditHealth::Healthy
            && self.clock_quality != ClockQuality::Invalid
    }

    fn apply_lifecycle(&mut self, decision: &SemanticTrustDecision) {
        let keys: Vec<FeedKey> = if decision.instrument.is_empty() {
            self.feeds
                .keys()
                .filter(|key| key.venue == decision.venue && key.role == decision.role)
                .cloned()
                .collect()
        } else {
            vec![FeedKey::new(
                &decision.venue,
                &decision.instrument,
                decision.role,
            )]
        };
        for key in keys {
            let Some(state) = self.feeds.get_mut(&key) else {
                continue;
            };
            if decision.generation < state.generation {
                continue;
            }
            if decision.generation > state.generation {
                reset_lifecycle(&mut state.trust);
                state.generation = decision.generation;
            }
            apply_lifecycle_kind(&mut state.trust, decision.kind);
        }
    }
}

fn lifecycle_strict_usable(trust: &FeedTrust) -> bool {
    trust.websocket_connected
        && trust.subscription_ack
        && trust.first_snapshot
        && trust.continuity_healthy
        && trust.fresh
}

fn reset_lifecycle(trust: &mut FeedTrust) {
    trust.websocket_connected = false;
    trust.subscription_ack = false;
    trust.first_snapshot = false;
    trust.continuity_healthy = true;
    trust.fresh = false;
}

fn apply_lifecycle_kind(trust: &mut FeedTrust, kind: SemanticTrustDecisionKind) {
    match kind {
        SemanticTrustDecisionKind::ConnectionRestored => {
            trust.websocket_connected = true;
        }
        SemanticTrustDecisionKind::ConnectionLost => {
            trust.websocket_connected = false;
            trust.subscription_ack = false;
            trust.first_snapshot = false;
            trust.fresh = false;
        }
        SemanticTrustDecisionKind::SubscriptionAccepted => {
            trust.subscription_ack = true;
        }
        SemanticTrustDecisionKind::FirstSnapshotAccepted => {
            trust.first_snapshot = true;
            trust.continuity_healthy = true;
        }
        SemanticTrustDecisionKind::ContinuityBroken => {
            trust.continuity_healthy = false;
            trust.fresh = false;
        }
        SemanticTrustDecisionKind::RebuildStarted => {
            trust.continuity_healthy = false;
            trust.first_snapshot = false;
            trust.fresh = false;
        }
        SemanticTrustDecisionKind::RebuildCompleted => {
            trust.continuity_healthy = true;
            trust.first_snapshot = true;
        }
        SemanticTrustDecisionKind::FeedBecameStale => {
            trust.fresh = false;
        }
        SemanticTrustDecisionKind::FeedBecameFresh => {
            trust.fresh = true;
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn apply_for_replay_is_crate_internal_only() {
        // Live path uses apply_semantic (ingress first). apply_for_replay is for
        // replay of already-durable decisions and is not re-exported publicly.
        let mut ctrl = FeedTrustController::new();
        ctrl.set_discovery_ok(true);
        ctrl.apply_for_replay(&SemanticTrustDecision {
            kind: SemanticTrustDecisionKind::ConnectionRestored,
            venue: "hyperliquid_xyz".into(),
            instrument: "xyz:NVDA".into(),
            role: ConnectionRole::Primary,
            generation: 1,
            peer_generation: None,
            clock_quality: None,
            evidence_hash: evidence_hash(b"test"),
        });
        assert!(ctrl.trust().websocket_connected);
        // Without durable seq, live eligibility still incomplete — no seq assigned.
        assert!(!ctrl.trust().strict_usable());
    }

    #[test]
    fn max_revision_recovery_race_always_finishes_invalid() {
        let watch = AuditHealthWatch::new(AuditHealth::Healthy);
        let max_revision = u64::MAX >> AUDIT_HEALTH_BITS;
        let degraded = pack_audit_health(max_revision, AuditHealth::Degraded);
        watch.atomic.store(degraded, Ordering::SeqCst);
        let token = AuditRecoveryToken { snapshot: degraded };
        let entered = Arc::new(std::sync::Barrier::new(2));
        let resume = Arc::new(std::sync::Barrier::new(2));
        let worker_watch = watch.clone();
        let worker_entered = Arc::clone(&entered);
        let worker_resume = Arc::clone(&resume);
        let worker = std::thread::spawn(move || {
            let mut paused = false;
            worker_watch.transition_with_before_cas(AuditHealth::Degraded, |_| {
                if !paused {
                    paused = true;
                    worker_entered.wait();
                    worker_resume.wait();
                }
            });
        });

        entered.wait();
        assert!(watch.claim_recovery(token));
        assert_eq!(watch.get(), AuditHealth::Healthy);
        resume.wait();
        worker.join().unwrap();
        assert_eq!(
            watch.get(),
            AuditHealth::Invalid,
            "overflow invalidation must retry after losing its first CAS"
        );
    }
}
