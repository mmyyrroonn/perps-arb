//! Venue WS lane continuity tracking for the paper path.
//! Extracted verbatim from the former monolithic paper_mvp.rs (T18).

use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WsContinuityStatus {
    Usable,
    ShadowTrustUnusable,
    PrimaryLaneUnhealthy,
    ShadowLaneUnhealthy,
    PrimaryGenerationMismatch,
    ShadowGenerationMismatch,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct WsLaneState {
    generation: u64,
    connected: bool,
    last_qualifying_inbound_at: Option<MonotonicNs>,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct ConfirmedWsBook {
    primary_generation: u64,
    shadow_generation: u64,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct WsLaneDiagnostic {
    pub(super) activity_age_ms: Option<u64>,
    pub(super) generation: Option<u64>,
    pub(super) live: bool,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct WsContinuityDiagnostic {
    pub(super) primary: WsLaneDiagnostic,
    pub(super) shadow: WsLaneDiagnostic,
    pub(super) status: WsContinuityStatus,
}

/// Tracks only received WebSocket evidence. Outbound pings and pongs are not
/// liveness evidence, and any lifecycle or parsing failure revokes the lane.
pub struct WsContinuityTracker {
    inbound_activity_timeout: MonotonicNs,
    lanes: HashMap<(Venue, PaperBookRole), WsLaneState>,
    confirmed_books: HashMap<paper_mvp::BookKey, ConfirmedWsBook>,
}

impl WsContinuityTracker {
    pub fn new(inbound_activity_timeout: MonotonicNs) -> Self {
        Self {
            inbound_activity_timeout,
            lanes: HashMap::new(),
            confirmed_books: HashMap::new(),
        }
    }

    pub fn observe(&mut self, observation: &TransportObservation, at: MonotonicNs) {
        let Some(venue) = venue_from_code(&observation.venue_code) else {
            return;
        };
        let role = paper_role(observation.role);
        let key = (venue, role);
        match observation.kind {
            TransportEventKind::Connected => {
                if self
                    .lanes
                    .get(&key)
                    .is_some_and(|lane| lane.generation > observation.generation)
                {
                    return;
                }
                if self
                    .lanes
                    .get(&key)
                    .is_some_and(|lane| lane.generation != observation.generation)
                {
                    self.confirmed_books
                        .retain(|book_key, _| book_key.venue != venue);
                }
                self.lanes.insert(
                    key,
                    WsLaneState {
                        generation: observation.generation,
                        connected: true,
                        last_qualifying_inbound_at: None,
                    },
                );
            }
            TransportEventKind::ConnectStarted
            | TransportEventKind::ReconnectScheduled
            | TransportEventKind::Disconnected
            | TransportEventKind::SequenceGap
            | TransportEventKind::ParseRejected
            | TransportEventKind::QueueBlocked => {
                if self
                    .lanes
                    .get(&key)
                    .is_some_and(|lane| lane.generation > observation.generation)
                {
                    return;
                }
                self.confirmed_books
                    .retain(|book_key, _| book_key.venue != venue);
                self.lanes.insert(
                    key,
                    WsLaneState {
                        generation: observation.generation,
                        connected: false,
                        last_qualifying_inbound_at: None,
                    },
                );
            }
            _ if qualifying_inbound(observation) => {
                if let Some(lane) = self.lanes.get_mut(&key) {
                    if lane.connected && lane.generation == observation.generation {
                        lane.last_qualifying_inbound_at = Some(at);
                    }
                }
            }
            _ => {}
        }
    }

    pub fn confirm_book(
        &mut self,
        key: paper_mvp::BookKey,
        primary_generation: u64,
        shadow_generation: u64,
    ) {
        self.confirmed_books.insert(
            key,
            ConfirmedWsBook {
                primary_generation,
                shadow_generation,
            },
        );
    }

    pub fn revoke_book(&mut self, key: paper_mvp::BookKey) {
        self.confirmed_books.remove(&key);
    }

    pub fn status_at(
        &self,
        key: paper_mvp::BookKey,
        primary_book_generation: u64,
        at: MonotonicNs,
    ) -> WsContinuityStatus {
        let primary = self.lanes.get(&(key.venue, PaperBookRole::Primary));
        if !self.lane_is_live(primary, at) {
            return WsContinuityStatus::PrimaryLaneUnhealthy;
        }
        let shadow = self.lanes.get(&(key.venue, PaperBookRole::Shadow));
        if !self.lane_is_live(shadow, at) {
            return WsContinuityStatus::ShadowLaneUnhealthy;
        }
        let Some(confirmed) = self.confirmed_books.get(&key).copied() else {
            return WsContinuityStatus::ShadowTrustUnusable;
        };
        if primary_book_generation != confirmed.primary_generation
            || primary.is_some_and(|lane| lane.generation != confirmed.primary_generation)
        {
            return WsContinuityStatus::PrimaryGenerationMismatch;
        }
        if shadow.is_some_and(|lane| lane.generation != confirmed.shadow_generation) {
            return WsContinuityStatus::ShadowGenerationMismatch;
        }
        WsContinuityStatus::Usable
    }

    pub(super) fn diagnostic_at(
        &self,
        key: paper_mvp::BookKey,
        primary_book_generation: u64,
        at: MonotonicNs,
    ) -> WsContinuityDiagnostic {
        WsContinuityDiagnostic {
            primary: self.lane_diagnostic(key.venue, PaperBookRole::Primary, at),
            shadow: self.lane_diagnostic(key.venue, PaperBookRole::Shadow, at),
            status: self.status_at(key, primary_book_generation, at),
        }
    }

    fn lane_diagnostic(
        &self,
        venue: Venue,
        role: PaperBookRole,
        at: MonotonicNs,
    ) -> WsLaneDiagnostic {
        let lane = self.lanes.get(&(venue, role));
        WsLaneDiagnostic {
            activity_age_ms: lane
                .and_then(|lane| lane.last_qualifying_inbound_at)
                .and_then(|last| monotonic_age_ms(at, Some(last))),
            generation: lane.map(|lane| lane.generation),
            live: self.lane_is_live(lane, at),
        }
    }

    fn lane_is_live(&self, lane: Option<&WsLaneState>, at: MonotonicNs) -> bool {
        lane.is_some_and(|lane| {
            lane.connected
                && lane.last_qualifying_inbound_at.is_some_and(|last| {
                    at.saturating_elapsed_since(last) < self.inbound_activity_timeout
                })
        })
    }
}

pub(super) fn venue_from_code(code: &str) -> Option<Venue> {
    match code {
        adapter_hyperliquid::VENUE_CODE => Some(Venue::HyperliquidXyz),
        adapter_lighter::VENUE_CODE => Some(Venue::LighterStandard),
        adapter_grvt::VENUE_CODE => Some(Venue::Grvt),
        _ => None,
    }
}

pub(super) const fn paper_role(role: ConnectionRole) -> PaperBookRole {
    match role {
        ConnectionRole::Primary => PaperBookRole::Primary,
        ConnectionRole::Shadow => PaperBookRole::Shadow,
    }
}

pub(super) fn qualifying_inbound(observation: &TransportObservation) -> bool {
    matches!(
        observation.kind,
        TransportEventKind::SubscribeAck
            | TransportEventKind::ApplicationPongReceived
            | TransportEventKind::ProtocolPingReceived
            | TransportEventKind::ProtocolPongReceived
    ) || (observation.kind == TransportEventKind::DataFrameReceived
        && observation.instrument.is_some())
}
