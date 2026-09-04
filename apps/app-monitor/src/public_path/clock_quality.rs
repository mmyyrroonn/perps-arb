//! Aggregate clock-quality supervision over required core feeds.
//! Extracted verbatim from the former monolithic public_path.rs (T7).

use super::*;

#[derive(Clone, Copy, Debug)]
pub(super) struct ClockFeedState {
    generation: u64,
    quality: market_data::ClockQuality,
}

#[derive(Clone, Debug)]
pub(super) struct PendingClockQualityTransition {
    decision: SemanticTrustDecision,
    quality: market_data::ClockQuality,
}

/// Aggregates exact required-feed clock evidence without last-wins recovery.
#[derive(Debug)]
pub struct ClockQualitySupervisor {
    feeds: HashMap<FeedKey, ClockFeedState>,
    committed: market_data::ClockQuality,
    pending: Option<PendingClockQualityTransition>,
}

impl ClockQualitySupervisor {
    pub fn required_core() -> Self {
        let mut feeds = HashMap::new();
        for venue in CORE_VENUE_CODES {
            for ticker in M0_TICKERS {
                for role in [ConnectionRole::Primary, ConnectionRole::Shadow] {
                    feeds.insert(
                        FeedKey::new(venue, ticker, role),
                        ClockFeedState {
                            generation: 0,
                            quality: market_data::ClockQuality::UnknownUncertainty,
                        },
                    );
                }
            }
        }
        Self {
            feeds,
            committed: market_data::ClockQuality::UnknownUncertainty,
            pending: None,
        }
    }

    pub fn committed_quality(&self) -> market_data::ClockQuality {
        self.committed
    }

    pub fn desired_quality(&self) -> market_data::ClockQuality {
        if self
            .feeds
            .values()
            .any(|state| state.quality == market_data::ClockQuality::Invalid)
        {
            market_data::ClockQuality::Invalid
        } else if self
            .feeds
            .values()
            .any(|state| state.quality == market_data::ClockQuality::UnknownUncertainty)
        {
            market_data::ClockQuality::UnknownUncertainty
        } else {
            market_data::ClockQuality::Valid
        }
    }

    pub fn observe_quality(
        &mut self,
        key: &FeedKey,
        generation: u64,
        quality: market_data::ClockQuality,
        evidence: &[u8],
    ) -> Option<SemanticTrustDecision> {
        let state = self.feeds.get_mut(key)?;
        if generation < state.generation {
            return None;
        }
        if generation > state.generation {
            state.generation = generation;
            state.quality = market_data::ClockQuality::UnknownUncertainty;
        }
        state.quality = quality;
        self.maybe_transition(evidence)
    }

    pub fn observe_lifecycle(
        &mut self,
        obs: &TransportObservation,
    ) -> Option<SemanticTrustDecision> {
        if !CORE_VENUE_CODES.contains(&obs.venue_code.as_str()) {
            return None;
        }
        let reset = matches!(
            obs.kind,
            TransportEventKind::Disconnected
                | TransportEventKind::ConnectStarted
                | TransportEventKind::ReconnectScheduled
        );
        let generation_advanced = self.feeds.iter().any(|(key, state)| {
            key.venue == obs.venue_code && key.role == obs.role && obs.generation > state.generation
        });
        if !reset && !generation_advanced {
            return None;
        }
        for (key, state) in &mut self.feeds {
            if key.venue != obs.venue_code || key.role != obs.role {
                continue;
            }
            if obs.generation < state.generation {
                continue;
            }
            state.generation = obs.generation;
            state.quality = market_data::ClockQuality::UnknownUncertainty;
        }
        self.maybe_transition(
            format!(
                "clock_lifecycle:{}:{:?}:{}:{}",
                obs.venue_code, obs.role, obs.generation, obs.connection_id
            )
            .as_bytes(),
        )
    }

    fn maybe_transition(&mut self, evidence: &[u8]) -> Option<SemanticTrustDecision> {
        if self.pending.is_some() {
            return None;
        }
        let desired = self.desired_quality();
        if desired == self.committed {
            return None;
        }
        let decision = decision_of(
            SemanticTrustDecisionKind::ClockQualityChanged,
            "monitor",
            "",
            ConnectionRole::Primary,
            0,
            Some(desired),
            [
                b"clock_aggregate:".as_slice(),
                market_data::clock_quality_name(desired).as_bytes(),
                b":".as_slice(),
                evidence,
            ]
            .concat()
            .as_slice(),
        );
        self.pending = Some(PendingClockQualityTransition {
            decision: decision.clone(),
            quality: desired,
        });
        Some(decision)
    }

    pub fn acknowledge_durable(
        &mut self,
        decision: &SemanticTrustDecision,
    ) -> Option<SemanticTrustDecision> {
        let pending = self.pending.as_ref()?;
        if pending.decision != *decision {
            return None;
        }
        let quality = pending.quality;
        self.pending.take();
        self.committed = quality;
        self.maybe_transition(b"clock_aggregate_changed_while_pending")
    }

    pub fn pending_diagnostic(&self) -> Option<String> {
        self.pending.as_ref().map(|pending| {
            format!(
                "ClockQualityChanged:{}",
                market_data::clock_quality_name(pending.quality)
            )
        })
    }
}
