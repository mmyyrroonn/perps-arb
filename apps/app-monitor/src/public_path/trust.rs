//! Section-4 semantic trust emission state and fail-closed plumbing.
//! Extracted verbatim from the former monolithic public_path.rs (T7).

use super::*;

// ---------------------------------------------------------------------------
// Section-4 semantic trust emission (live path → ingress fsync → derived)
// ---------------------------------------------------------------------------

pub(super) type TrustFeedKey = (String, String, u8, u64); // venue, instrument, role tag, generation
type TrustLaneKey = (String, u8); // venue, role tag

/// Dedup state so transport/shadow events become edge-triggered Section-4 decisions.
#[derive(Default)]
pub(crate) struct TrustEmitState {
    latest_generation: HashMap<TrustLaneKey, u64>,
    connected: HashMap<TrustFeedKey, bool>,
    acked: HashSet<TrustFeedKey>,
    first_snap: HashSet<TrustFeedKey>,
    rebuild_pending: HashSet<TrustFeedKey>,
    /// Per-instrument durable shadow outcome plus exact Primary/Shadow generations.
    /// Only non-empty instrument keys; startup seeds must never land here.
    shadow_ok: HashMap<(String, String), (bool, u64, u64)>,
    audit_backpressure: bool,
    audit_cleared_once: bool,
}

pub(super) fn role_tag(role: ConnectionRole) -> u8 {
    match role {
        ConnectionRole::Primary => 0,
        ConnectionRole::Shadow => 1,
    }
}

pub(super) fn decision_of(
    kind: SemanticTrustDecisionKind,
    venue: &str,
    instrument: &str,
    role: ConnectionRole,
    generation: u64,
    clock: Option<market_data::ClockQuality>,
    evidence: &[u8],
) -> SemanticTrustDecision {
    SemanticTrustDecision {
        kind,
        venue: venue.into(),
        instrument: instrument.into(),
        role,
        generation,
        peer_generation: None,
        clock_quality: clock,
        evidence_hash: evidence_hash(evidence),
    }
}
impl TrustEmitState {
    fn feed_key(obs: &TransportObservation) -> TrustFeedKey {
        (
            obs.venue_code.clone(),
            obs.instrument.clone().unwrap_or_default(),
            role_tag(obs.role),
            obs.generation,
        )
    }

    fn lane_key(obs: &TransportObservation) -> TrustLaneKey {
        (obs.venue_code.clone(), role_tag(obs.role))
    }

    fn is_generation_scoped(kind: TransportEventKind) -> bool {
        matches!(
            kind,
            TransportEventKind::ConnectStarted
                | TransportEventKind::ReconnectScheduled
                | TransportEventKind::Connected
                | TransportEventKind::Disconnected
                | TransportEventKind::SubscribeAck
                | TransportEventKind::DataFrameReceived
                | TransportEventKind::SequenceGap
                | TransportEventKind::ParseRejected
        )
    }

    fn admit_generation(&mut self, obs: &TransportObservation) -> bool {
        if !Self::is_generation_scoped(obs.kind) {
            return true;
        }
        let lane = Self::lane_key(obs);
        match self.latest_generation.get(&lane).copied() {
            Some(latest) if obs.generation < latest => return false,
            Some(latest) if obs.generation == latest => return true,
            _ => {}
        }
        self.latest_generation.insert(lane.clone(), obs.generation);
        self.connected
            .retain(|key, _| key.0 != lane.0 || key.2 != lane.1 || key.3 == obs.generation);
        self.acked
            .retain(|key| key.0 != lane.0 || key.2 != lane.1 || key.3 == obs.generation);
        self.first_snap
            .retain(|key| key.0 != lane.0 || key.2 != lane.1 || key.3 == obs.generation);
        self.rebuild_pending
            .retain(|key| key.0 != lane.0 || key.2 != lane.1 || key.3 == obs.generation);
        true
    }

    fn clear_generation_edges(&mut self, obs: &TransportObservation) {
        let lane = Self::lane_key(obs);
        self.connected
            .retain(|key, _| key.0 != lane.0 || key.2 != lane.1 || key.3 != obs.generation);
        self.acked
            .retain(|key| key.0 != lane.0 || key.2 != lane.1 || key.3 != obs.generation);
        self.first_snap
            .retain(|key| key.0 != lane.0 || key.2 != lane.1 || key.3 != obs.generation);
        self.rebuild_pending
            .retain(|key| key.0 != lane.0 || key.2 != lane.1 || key.3 != obs.generation);
    }

    /// Map a transport observation to zero or more Section-4 decisions (edge-triggered).
    pub(super) fn map_observation(
        &mut self,
        obs: &TransportObservation,
    ) -> Vec<SemanticTrustDecision> {
        let key = Self::feed_key(obs);
        let instr = obs.instrument.as_deref().unwrap_or("");
        if !self.admit_generation(obs) {
            return Vec::new();
        }
        let mut out = Vec::new();
        match obs.kind {
            TransportEventKind::Connected => {
                let prev = self.connected.insert(key, true);
                if prev != Some(true) {
                    out.push(decision_of(
                        SemanticTrustDecisionKind::ConnectionRestored,
                        &obs.venue_code,
                        instr,
                        obs.role,
                        obs.generation,
                        None,
                        format!("Connected:{}:{}", obs.connection_id, obs.generation).as_bytes(),
                    ));
                }
            }
            TransportEventKind::Disconnected => {
                // Session-level disconnects re-arm every instrument in the exact
                // venue/role/generation lane without disturbing other lanes.
                let prev = if obs.instrument.is_none() {
                    let was_disconnected = self.connected.get(&key) == Some(&false);
                    self.clear_generation_edges(obs);
                    self.connected.insert(key, false);
                    was_disconnected.then_some(false)
                } else {
                    self.acked.remove(&key);
                    self.first_snap.remove(&key);
                    self.rebuild_pending.remove(&key);
                    self.connected.insert(key, false)
                };
                // Preserve the observed role; registry fanout is venue+role scoped.
                if prev != Some(false) {
                    out.push(decision_of(
                        SemanticTrustDecisionKind::ConnectionLost,
                        &obs.venue_code,
                        instr,
                        obs.role,
                        obs.generation,
                        None,
                        format!("Disconnected:{}:{}", obs.connection_id, obs.generation).as_bytes(),
                    ));
                }
            }
            TransportEventKind::SubscribeAck => {
                if self.acked.insert(key) {
                    out.push(decision_of(
                        SemanticTrustDecisionKind::SubscriptionAccepted,
                        &obs.venue_code,
                        instr,
                        obs.role,
                        obs.generation,
                        None,
                        format!("SubscribeAck:{}:{}", obs.connection_id, obs.generation).as_bytes(),
                    ));
                }
            }
            TransportEventKind::DataFrameReceived => {
                // First data frame after connect/ack ⇒ first snapshot + fresh.
                // Steady state (already snapped, no rebuild pending) does two
                // borrowed lookups and no key clones.
                if !self.first_snap.contains(&key) {
                    self.first_snap.insert(key);
                    out.push(decision_of(
                        SemanticTrustDecisionKind::FirstSnapshotAccepted,
                        &obs.venue_code,
                        instr,
                        obs.role,
                        obs.generation,
                        None,
                        format!("FirstSnap:{}:{}", obs.connection_id, obs.generation).as_bytes(),
                    ));
                } else if self.rebuild_pending.remove(&key) {
                    out.push(decision_of(
                        SemanticTrustDecisionKind::RebuildCompleted,
                        &obs.venue_code,
                        instr,
                        obs.role,
                        obs.generation,
                        None,
                        format!("RebuildDone:{}:{}", obs.connection_id, obs.generation).as_bytes(),
                    ));
                }
            }
            TransportEventKind::SequenceGap | TransportEventKind::ParseRejected => {
                let reason = match obs.kind {
                    TransportEventKind::SequenceGap => "Gap",
                    TransportEventKind::ParseRejected => "ParseRejected",
                    _ => unreachable!("match arm limits transport kind"),
                };
                out.push(decision_of(
                    SemanticTrustDecisionKind::ContinuityBroken,
                    &obs.venue_code,
                    instr,
                    obs.role,
                    obs.generation,
                    None,
                    format!("{reason}:{}:{}", obs.connection_id, obs.generation).as_bytes(),
                ));
                out.push(decision_of(
                    SemanticTrustDecisionKind::RebuildStarted,
                    &obs.venue_code,
                    instr,
                    obs.role,
                    obs.generation,
                    None,
                    format!("Rebuild:{reason}:{}:{}", obs.connection_id, obs.generation).as_bytes(),
                ));
                self.first_snap.remove(&key);
                self.rebuild_pending.insert(key);
            }
            TransportEventKind::QueueBlocked if !self.audit_backpressure => {
                self.audit_backpressure = true;
                out.push(decision_of(
                    SemanticTrustDecisionKind::AuditBackpressureStarted,
                    &obs.venue_code,
                    instr,
                    obs.role,
                    obs.generation,
                    None,
                    b"QueueBlocked",
                ));
            }
            _ => {}
        }
        out
    }

    pub(super) fn map_shadow(&mut self, o: &MatchOutcome) -> Option<SemanticTrustDecision> {
        let ok = match o.match_kind {
            MatchKind::Matched => true,
            MatchKind::HashConflict => false,
            MatchKind::PrimaryOnly | MatchKind::ShadowOnly | MatchKind::NotComparable => {
                return None
            }
        };
        if o.instrument.is_empty() {
            return None;
        }
        let outcome = (ok, o.primary_generation, o.shadow_generation);
        let key = (o.venue_code.clone(), o.instrument.clone());
        if self.shadow_ok.get(&key) == Some(&outcome) {
            return None;
        }
        self.shadow_ok.insert(key, outcome);
        let emit_kind = if ok {
            SemanticTrustDecisionKind::ShadowMatched
        } else {
            SemanticTrustDecisionKind::ShadowConflict
        };
        let mut decision = decision_of(
            emit_kind,
            &o.venue_code,
            &o.instrument,
            ConnectionRole::Shadow,
            o.primary_generation,
            None,
            format!(
                "shadow:{}:{}:{}:{}",
                o.match_kind.as_str(),
                o.instrument,
                o.primary_generation,
                o.shadow_generation
            )
            .as_bytes(),
        );
        decision.peer_generation = Some(o.shadow_generation);
        Some(decision)
    }

    pub(super) fn mark_audit_blocked(&mut self) -> Option<SemanticTrustDecision> {
        if self.audit_backpressure {
            return None;
        }
        self.audit_backpressure = true;
        Some(decision_of(
            SemanticTrustDecisionKind::AuditBackpressureStarted,
            "monitor",
            "",
            ConnectionRole::Primary,
            0,
            None,
            b"AuditEnqueueQueueBlocked",
        ))
    }

    pub(super) fn audit_backpressure_active(&self) -> bool {
        self.audit_backpressure
    }

    /// Emit once when durable audit writer is healthy (Initializing → Healthy).
    pub(super) fn mark_audit_healthy(&mut self) -> Option<SemanticTrustDecision> {
        if self.audit_cleared_once && !self.audit_backpressure {
            return None;
        }
        self.audit_cleared_once = true;
        self.audit_backpressure = false;
        Some(decision_of(
            SemanticTrustDecisionKind::AuditBackpressureCleared,
            "monitor",
            "",
            ConnectionRole::Primary,
            0,
            None,
            b"AuditWriterHealthy",
        ))
    }

    #[cfg(test)]
    pub(super) fn edge_state_sizes(&self) -> (usize, usize, usize, usize, usize) {
        (
            self.latest_generation.len(),
            self.connected.len(),
            self.acked.len(),
            self.first_snap.len(),
            self.rebuild_pending.len(),
        )
    }
}

/// Acquire the shared trust edge state with one fail-closed poison policy.
/// Decision-producing callers must return without emitting on `Err`; the
/// shutdown barrier alone may recover the poisoned guard to close emission.
pub(super) fn lock_trust_state<'a>(
    state: &'a Arc<Mutex<TrustEmitState>>,
    fatal: &PublicFatalState,
    context: &str,
) -> std::sync::LockResult<std::sync::MutexGuard<'a, TrustEmitState>> {
    match state.lock() {
        Ok(guard) => Ok(guard),
        Err(poisoned) => {
            fatal.fail(format!(
                "semantic trust state lock poisoned while {context}"
            ));
            Err(poisoned)
        }
    }
}

/// Shared fail-closed state for unrecoverable semantic-trust delivery faults.
#[derive(Debug, Default)]
pub struct PublicFatalState {
    failed: AtomicBool,
    diagnostic: Mutex<Option<String>>,
}

impl PublicFatalState {
    pub(crate) fn fail(&self, diagnostic: impl Into<String>) {
        self.failed.store(true, AtomicOrdering::SeqCst);
        if let Ok(mut slot) = self.diagnostic.lock() {
            if slot.is_none() {
                *slot = Some(diagnostic.into());
            }
        }
    }
    pub fn is_failed(&self) -> bool {
        self.failed.load(AtomicOrdering::SeqCst)
    }
    pub fn diagnostic(&self) -> Option<String> {
        self.diagnostic.lock().ok().and_then(|slot| slot.clone())
    }
}

/// FIFO request shared by all trust producers. Freshness alone requires ack.
pub(crate) struct SemanticTrustRequest {
    pub(super) decision: SemanticTrustDecision,
    pub(super) ack: Option<oneshot::Sender<Result<AssignedMeta, market_data::IngressError>>>,
}
pub(super) type SemanticTrustSender = mpsc::UnboundedSender<SemanticTrustRequest>;
