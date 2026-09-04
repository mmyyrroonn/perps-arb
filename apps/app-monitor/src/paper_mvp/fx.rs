//! Kraken FX dedup + FX WS-continuity tracking for the paper path.
//! Extracted verbatim from the former monolithic paper_mvp.rs (T18).

use super::*;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct FxDedupKey {
    generation: u64,
    source_time_utc_ns: Option<i128>,
    receive_time_utc_ns: i128,
    bid: Decimal,
    ask: Decimal,
}

#[derive(Default)]
pub struct FxDeduplicator {
    latest: BTreeMap<FxPair, FxDedupKey>,
}

impl FxDeduplicator {
    pub fn should_ingest(
        &mut self,
        pair: FxPair,
        generation: u64,
        mark: &reference_fx::KrakenFxAuditMark,
    ) -> bool {
        let key = FxDedupKey {
            generation,
            source_time_utc_ns: mark.source_time_utc_ns,
            receive_time_utc_ns: mark.receive_time_utc_ns,
            bid: mark.bid,
            ask: mark.ask,
        };
        if self.latest.get(&pair) == Some(&key) {
            return false;
        }
        self.latest.insert(pair, key);

        true
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FxWsContinuityStatus {
    Usable,
    TransportUnhealthy,
    InboundActivityTimedOut,
    BboMissingForGeneration,
    GenerationMismatch,
}

#[derive(Clone, Debug)]
pub(super) struct FxWsContinuityState {
    generation: u64,
    transport_ready: bool,
    last_inbound_receive_time_utc_ns: Option<i128>,
    last_inbound_activity_at: Option<MonotonicNs>,
    validated_bbo_pairs: BTreeSet<FxPair>,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct FxWsContinuityDiagnostic {
    pub(super) generation: Option<u64>,
    pub(super) inbound_activity_age_ms: Option<u64>,
    pub(super) transport_ready: bool,
    pub(super) bbo_available_for_generation: bool,
    pub(super) status: FxWsContinuityStatus,
}

/// Tracks Kraken's connection generation and parsed inbound WS activity. BBO
/// timestamps remain price evidence; heartbeats only prove the transport is live.
pub struct FxWsContinuityTracker {
    inbound_activity_timeout: MonotonicNs,
    current: Option<FxWsContinuityState>,
}

impl FxWsContinuityTracker {
    pub fn new(inbound_activity_timeout: MonotonicNs) -> Self {
        Self {
            inbound_activity_timeout,
            current: None,
        }
    }

    pub fn observe_snapshot<I>(
        &mut self,
        generation: u64,
        transport_ready: bool,
        last_inbound_receive_time_utc_ns: Option<i128>,
        validated_bbo_pairs: I,
        at: MonotonicNs,
    ) where
        I: IntoIterator<Item = FxPair>,
    {
        if self
            .current
            .as_ref()
            .is_none_or(|state| state.generation != generation)
        {
            self.current = Some(FxWsContinuityState {
                generation,
                transport_ready,
                last_inbound_receive_time_utc_ns: None,
                last_inbound_activity_at: None,
                validated_bbo_pairs: BTreeSet::new(),
            });
        }
        let state = self.current.as_mut().expect("state initialized above");
        state.transport_ready = transport_ready;
        if !transport_ready {
            state.validated_bbo_pairs.clear();
            return;
        }
        if let Some(receive_time) = last_inbound_receive_time_utc_ns {
            if state
                .last_inbound_receive_time_utc_ns
                .is_none_or(|previous| receive_time > previous)
            {
                state.last_inbound_receive_time_utc_ns = Some(receive_time);
                state.last_inbound_activity_at = Some(at);
            }
        }
        state.validated_bbo_pairs.extend(validated_bbo_pairs);
    }

    pub fn current_generation(&self) -> Option<u64> {
        self.current.as_ref().map(|state| state.generation)
    }

    pub fn status_at(
        &self,
        pair: FxPair,
        expected_generation: u64,
        at: MonotonicNs,
    ) -> FxWsContinuityStatus {
        let Some(state) = self.current.as_ref() else {
            return FxWsContinuityStatus::TransportUnhealthy;
        };
        if state.generation != expected_generation {
            return FxWsContinuityStatus::GenerationMismatch;
        }
        if !state.transport_ready {
            return FxWsContinuityStatus::TransportUnhealthy;
        }
        if !state.validated_bbo_pairs.contains(&pair) {
            return FxWsContinuityStatus::BboMissingForGeneration;
        }
        if state
            .last_inbound_activity_at
            .is_none_or(|last| at.saturating_elapsed_since(last) >= self.inbound_activity_timeout)
        {
            return FxWsContinuityStatus::InboundActivityTimedOut;
        }
        FxWsContinuityStatus::Usable
    }

    pub(super) fn diagnostic_at(
        &self,
        pair: FxPair,
        expected_generation: u64,
        at: MonotonicNs,
    ) -> FxWsContinuityDiagnostic {
        let state = self.current.as_ref();
        FxWsContinuityDiagnostic {
            generation: state.map(|value| value.generation),
            inbound_activity_age_ms: state
                .and_then(|value| value.last_inbound_activity_at)
                .and_then(|last| monotonic_age_ms(at, Some(last))),
            transport_ready: state.is_some_and(|value| value.transport_ready),
            bbo_available_for_generation: state
                .is_some_and(|value| value.validated_bbo_pairs.contains(&pair)),
            status: self.status_at(pair, expected_generation, at),
        }
    }
}
