//! Freshness supervision (durable-ack edge-triggered fresh/stale).
//! Extracted verbatim from the former monolithic public_path.rs (T7).

use super::*;

#[derive(Clone, Debug)]
pub(super) struct PendingFreshnessTransition {
    decision: SemanticTrustDecision,
}

#[derive(Clone, Debug)]
pub(super) struct FreshnessFeedState {
    generation: u64,
    committed_fresh: bool,
    pending: Option<PendingFreshnessTransition>,
    recovery_requested: bool,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct ConnectionLaneState {
    generation: u64,
    connected: bool,
    last_qualifying_inbound_at: Option<tokio::time::Instant>,
}

/// Owns freshness edges. Committed state changes only after durable ack.
///
/// Lanes are keyed by venue string with the role as an array index so the
/// per-frame hot path looks up with `&str` (no per-observation key clones).
#[derive(Debug)]
pub struct FreshnessSupervisor {
    config: FreshnessConfig,
    feeds: HashMap<FeedKey, FreshnessFeedState>,
    lanes: HashMap<String, [Option<ConnectionLaneState>; 2]>,
}

impl FreshnessSupervisor {
    pub fn new(config: FreshnessConfig) -> Self {
        Self {
            config,
            feeds: HashMap::new(),
            lanes: HashMap::new(),
        }
    }

    fn exact_core_observation(obs: &TransportObservation) -> bool {
        CORE_VENUE_CODES.contains(&obs.venue_code.as_str())
            && obs
                .instrument
                .as_deref()
                .map(|i| M0_TICKERS.contains(&i))
                .unwrap_or(true)
    }

    fn lane(&self, venue: &str, role: ConnectionRole) -> Option<&ConnectionLaneState> {
        self.lanes
            .get(venue)
            .and_then(|roles| roles[usize::from(role_tag(role))].as_ref())
    }

    fn lane_slot(&mut self, venue: &str, role: ConnectionRole) -> &mut Option<ConnectionLaneState> {
        let roles = if self.lanes.contains_key(venue) {
            self.lanes.get_mut(venue).expect("checked above")
        } else {
            self.lanes.entry(venue.to_string()).or_default()
        };
        &mut roles[usize::from(role_tag(role))]
    }

    fn lane_is_active(&self, obs: &TransportObservation) -> bool {
        self.lane(&obs.venue_code, obs.role)
            .is_some_and(|lane| lane.connected && lane.generation == obs.generation)
    }

    fn qualifying_inbound(obs: &TransportObservation) -> bool {
        match obs.kind {
            TransportEventKind::DataFrameReceived => obs.instrument.is_some(),
            TransportEventKind::SubscribeAck
            | TransportEventKind::ApplicationPongReceived
            | TransportEventKind::ProtocolPingReceived
            | TransportEventKind::ProtocolPongReceived => true,
            _ => false,
        }
    }

    fn record_lane_activity(&mut self, obs: &TransportObservation, now: tokio::time::Instant) {
        if Self::qualifying_inbound(obs) && self.lane_is_active(obs) {
            if let Some(lane) = self.lane_slot(&obs.venue_code, obs.role).as_mut() {
                lane.last_qualifying_inbound_at = Some(now);
            }
        }
    }

    fn connect_lane(&mut self, obs: &TransportObservation) {
        let previous = self.lane(&obs.venue_code, obs.role).copied();
        if previous.is_some_and(|lane| obs.generation < lane.generation) {
            return;
        }
        if previous.is_none_or(|lane| obs.generation > lane.generation) {
            self.feeds
                .retain(|feed, _| feed.venue != obs.venue_code || feed.role != obs.role);
        }
        *self.lane_slot(&obs.venue_code, obs.role) = Some(ConnectionLaneState {
            generation: obs.generation,
            connected: true,
            last_qualifying_inbound_at: None,
        });
    }

    fn tombstone_lane(&mut self, obs: &TransportObservation) {
        if self
            .lane(&obs.venue_code, obs.role)
            .is_some_and(|lane| obs.generation < lane.generation)
        {
            return;
        }
        *self.lane_slot(&obs.venue_code, obs.role) = Some(ConnectionLaneState {
            generation: obs.generation,
            connected: false,
            last_qualifying_inbound_at: None,
        });
        self.feeds
            .retain(|feed, _| feed.venue != obs.venue_code || feed.role != obs.role);
    }

    fn cancel_feed(&mut self, obs: &TransportObservation) {
        if let Some(instrument) = obs.instrument.as_deref() {
            let key = FeedKey::new(&obs.venue_code, instrument, obs.role);
            if self
                .feeds
                .get(&key)
                .is_some_and(|s| s.generation == obs.generation)
            {
                self.feeds.remove(&key);
            }
        } else {
            self.feeds.retain(|key, state| {
                key.venue != obs.venue_code
                    || key.role != obs.role
                    || state.generation != obs.generation
            });
        }
    }

    fn fresh_decision(
        venue: &str,
        instrument: &str,
        role: ConnectionRole,
        generation: u64,
        connection: &str,
    ) -> SemanticTrustDecision {
        decision_of(
            SemanticTrustDecisionKind::FeedBecameFresh,
            venue,
            instrument,
            role,
            generation,
            None,
            format!("FreshnessFresh:{connection}:{instrument}:{generation}").as_bytes(),
        )
    }

    pub fn observe_usable_frame_at(
        &mut self,
        venue: &str,
        instrument: &str,
        role: ConnectionRole,
        generation: u64,
        connection: &str,
        now: tokio::time::Instant,
    ) -> Vec<SemanticTrustDecision> {
        self.observe_at(
            &TransportObservation {
                venue_code: venue.into(),
                instrument: Some(instrument.into()),
                connection_id: connection.into(),
                role,
                generation,
                kind: TransportEventKind::DataFrameReceived,
                source_event_time_ns: None,
                cursor: None,
                receive: None,
                parse_done_monotonic_ns: None,
                raw_len: None,
                raw_blake3: None,
                detail_code: Some("parsed_canonical_book".into()),
            },
            now,
        )
    }

    pub fn observe_at(
        &mut self,
        obs: &TransportObservation,
        now: tokio::time::Instant,
    ) -> Vec<SemanticTrustDecision> {
        if !Self::exact_core_observation(obs) {
            return Vec::new();
        }
        match obs.kind {
            TransportEventKind::Connected => {
                self.connect_lane(obs);
                Vec::new()
            }
            TransportEventKind::Disconnected
            | TransportEventKind::ConnectStarted
            | TransportEventKind::ReconnectScheduled => {
                self.tombstone_lane(obs);
                Vec::new()
            }
            TransportEventKind::SequenceGap
            | TransportEventKind::ParseRejected
            | TransportEventKind::QueueBlocked => {
                if self.lane_is_active(obs) {
                    self.cancel_feed(obs);
                }
                Vec::new()
            }
            TransportEventKind::DataFrameReceived => {
                if !self.lane_is_active(obs) {
                    return Vec::new();
                }
                self.record_lane_activity(obs, now);
                let Some(instrument) = obs.instrument.as_deref() else {
                    return Vec::new();
                };
                let key = FeedKey::new(&obs.venue_code, instrument, obs.role);
                let state = self.feeds.entry(key).or_insert(FreshnessFeedState {
                    generation: obs.generation,
                    committed_fresh: false,
                    pending: None,
                    recovery_requested: false,
                });
                if state.generation != obs.generation {
                    *state = FreshnessFeedState {
                        generation: obs.generation,
                        committed_fresh: false,
                        pending: None,
                        recovery_requested: false,
                    };
                }
                if let Some(pending) = state.pending.as_ref() {
                    if pending.decision.kind == SemanticTrustDecisionKind::FeedBecameStale {
                        state.recovery_requested = true;
                    }
                    return Vec::new();
                }
                if state.committed_fresh {
                    return Vec::new();
                }
                let decision = Self::fresh_decision(
                    &obs.venue_code,
                    instrument,
                    obs.role,
                    obs.generation,
                    &obs.connection_id,
                );
                state.pending = Some(PendingFreshnessTransition {
                    decision: decision.clone(),
                });
                vec![decision]
            }
            TransportEventKind::SubscribeAck
            | TransportEventKind::ApplicationPongReceived
            | TransportEventKind::ProtocolPingReceived
            | TransportEventKind::ProtocolPongReceived => {
                self.record_lane_activity(obs, now);
                Vec::new()
            }
            _ => Vec::new(),
        }
    }

    pub fn collect_stale_at(&mut self, now: tokio::time::Instant) -> Vec<SemanticTrustDecision> {
        let mut due: Vec<FeedKey> = self
            .feeds
            .iter()
            .filter(|(key, state)| {
                state.committed_fresh
                    && state.pending.is_none()
                    && self.lane(&key.venue, key.role).is_some_and(|lane| {
                        lane.connected
                            && lane.generation == state.generation
                            && lane.last_qualifying_inbound_at.is_some_and(|last| {
                                last + self.config.inbound_activity_timeout() <= now
                            })
                    })
            })
            .map(|(key, _)| key.clone())
            .collect();
        due.sort_by(|a, b| {
            a.venue
                .cmp(&b.venue)
                .then_with(|| a.instrument.cmp(&b.instrument))
                .then_with(|| role_tag(a.role).cmp(&role_tag(b.role)))
        });
        let mut out = Vec::with_capacity(due.len());
        for key in due {
            let Some(state) = self.feeds.get_mut(&key) else {
                continue;
            };
            let decision = decision_of(
                SemanticTrustDecisionKind::FeedBecameStale,
                &key.venue,
                &key.instrument,
                key.role,
                state.generation,
                None,
                format!(
                    "FreshnessStale:{}:{}:{}",
                    key.venue, key.instrument, state.generation
                )
                .as_bytes(),
            );
            state.recovery_requested = false;
            state.pending = Some(PendingFreshnessTransition {
                decision: decision.clone(),
            });
            out.push(decision);
        }
        out
    }

    pub fn acknowledge_durable(
        &mut self,
        decision: &SemanticTrustDecision,
    ) -> Vec<SemanticTrustDecision> {
        let key = FeedKey::new(&decision.venue, &decision.instrument, decision.role);
        let lane_active = self
            .lane(&decision.venue, decision.role)
            .is_some_and(|lane| lane.connected && lane.generation == decision.generation);
        let Some(state) = self.feeds.get_mut(&key) else {
            return Vec::new();
        };
        let Some(pending) = state.pending.as_ref() else {
            return Vec::new();
        };
        if pending.decision != *decision {
            return Vec::new();
        }
        state.pending.take().expect("pending checked");
        if !lane_active || state.generation != decision.generation {
            return Vec::new();
        }
        match decision.kind {
            SemanticTrustDecisionKind::FeedBecameFresh => {
                state.committed_fresh = true;
                Vec::new()
            }
            SemanticTrustDecisionKind::FeedBecameStale => {
                state.committed_fresh = false;
                if state.recovery_requested {
                    state.recovery_requested = false;
                    let recovery = Self::fresh_decision(
                        &decision.venue,
                        &decision.instrument,
                        decision.role,
                        decision.generation,
                        "usable_after_stale_pending",
                    );
                    state.pending = Some(PendingFreshnessTransition {
                        decision: recovery.clone(),
                    });
                    vec![recovery]
                } else {
                    Vec::new()
                }
            }
            _ => Vec::new(),
        }
    }

    pub fn pending_diagnostic(&self) -> Option<String> {
        self.feeds.values().find_map(|state| {
            state.pending.as_ref().map(|p| {
                format!(
                    "{}:{}:{}:{}",
                    p.decision.kind.as_str(),
                    p.decision.venue,
                    p.decision.instrument,
                    p.decision.generation
                )
            })
        })
    }
}
