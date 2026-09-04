//! Primary/shadow correspondence tracking and replica books.
//! Extracted verbatim from the former monolithic paper_mvp.rs (T18).

use super::*;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct CurrentPrimary {
    canonical_identity: Vec<u8>,
    source_event_time_ns: Option<i128>,
    source_cursor: venue_api::SequenceCursor,
}

#[derive(Clone, Debug)]
pub(super) struct PendingPrimary {
    event: PaperBookEvent,
    confirmed: bool,
}

pub(super) const MAX_PENDING_PRIMARY_EVENTS: usize = 8_192;

/// Tracks primary/shadow correspondence without allowing an old shadow event to
/// make a newer primary book trusted.
#[derive(Default)]
pub struct ShadowTrustTracker {
    primary: HashMap<paper_mvp::BookKey, VecDeque<PendingPrimary>>,
    current: HashMap<paper_mvp::BookKey, CurrentPrimary>,
    primary_books: HashMap<paper_mvp::BookKey, paper_mvp::BookState>,
    shadow_books: HashMap<paper_mvp::BookKey, paper_mvp::BookState>,
    next_admitted_cursor: HashMap<paper_mvp::BookKey, u64>,
    awaiting_snapshot: HashSet<paper_mvp::BookKey>,
    pending_rebuild: HashSet<paper_mvp::BookKey>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShadowTrustOutcome {
    CurrentPrimaryConfirmed,
    CurrentPrimaryConflicted,
    OtherPrimaryConfirmed,
    OtherPrimaryConflicted,
    Ignored,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct ShadowTrustOutcomeHealth {
    pub venue: String,
    pub ticker: String,
    pub current_primary_confirmed: u64,
    pub current_primary_conflicted: u64,
    pub other_primary_confirmed: u64,
    pub other_primary_conflicted: u64,
    pub ignored: u64,
}

impl ShadowTrustOutcomeHealth {
    pub(super) fn for_key(key: paper_mvp::BookKey) -> Self {
        Self {
            venue: format!("{:?}", key.venue),
            ticker: format!("{:?}", key.ticker),
            ..Self::default()
        }
    }

    pub(super) fn record(&mut self, outcome: ShadowTrustOutcome) {
        match outcome {
            ShadowTrustOutcome::CurrentPrimaryConfirmed => self.current_primary_confirmed += 1,
            ShadowTrustOutcome::CurrentPrimaryConflicted => self.current_primary_conflicted += 1,
            ShadowTrustOutcome::OtherPrimaryConfirmed => self.other_primary_confirmed += 1,
            ShadowTrustOutcome::OtherPrimaryConflicted => self.other_primary_conflicted += 1,
            ShadowTrustOutcome::Ignored => self.ignored += 1,
        }
    }
}

impl ShadowTrustTracker {
    /// Returns true when the event replaced the current admitted primary.
    pub fn admit_primary(&mut self, event: &PaperBookEvent) -> bool {
        if self
            .current
            .get(&event.key)
            .is_some_and(|current| current.canonical_identity == event.canonical_identity)
        {
            return false;
        }
        if self.awaiting_snapshot.contains(&event.key) {
            if !event.snapshot {
                return false;
            }
            self.awaiting_snapshot.remove(&event.key);
        }
        if self
            .primary
            .get(&event.key)
            .is_some_and(|queue| queue.len() >= MAX_PENDING_PRIMARY_EVENTS)
        {
            self.primary.remove(&event.key);
            self.current.remove(&event.key);
            self.primary_books.remove(&event.key);
            self.shadow_books.remove(&event.key);
            self.next_admitted_cursor.remove(&event.key);
            self.awaiting_snapshot.insert(event.key);
            self.pending_rebuild.insert(event.key);
            return false;
        }
        let cursor = {
            let next = self.next_admitted_cursor.entry(event.key).or_default();
            *next = next.saturating_add(1);
            *next
        };
        let mut admitted = event.clone();
        admitted.cursor = cursor;
        apply_replica_book(&mut self.primary_books, &admitted);
        let queue = self.primary.entry(event.key).or_default();
        queue.push_back(PendingPrimary {
            event: admitted,
            confirmed: false,
        });
        self.current.insert(
            event.key,
            CurrentPrimary {
                canonical_identity: event.canonical_identity.clone(),
                source_event_time_ns: event.source_event_time_ns,
                source_cursor: event.source_cursor,
            },
        );
        true
    }

    pub fn observe_shadow(&mut self, shadow: &PaperBookEvent) -> ShadowTrustOutcome {
        apply_replica_book(&mut self.shadow_books, shadow);
        let Some(shadow_time) = shadow.source_event_time_ns else {
            return ShadowTrustOutcome::Ignored;
        };
        let Some(current) = self.current.get(&shadow.key) else {
            return ShadowTrustOutcome::Ignored;
        };
        let Some(queue) = self.primary.get_mut(&shadow.key) else {
            return ShadowTrustOutcome::Ignored;
        };
        let source_cursor_comparable = !shadow.source_cursor.is_full_snapshot_no_sequence();
        let source_cursor_match_exists = source_cursor_comparable
            && queue
                .iter()
                .any(|candidate| candidate.event.source_cursor == shadow.source_cursor);
        let candidate_is_aligned = |candidate: &PendingPrimary| {
            if source_cursor_match_exists {
                candidate.event.source_cursor == shadow.source_cursor
            } else {
                candidate.event.source_event_time_ns == Some(shadow_time)
            }
        };
        let current_is_aligned = if source_cursor_match_exists {
            current.source_cursor == shadow.source_cursor
        } else {
            current.source_event_time_ns == Some(shadow_time)
        };
        let matching_candidate = queue.iter().position(|candidate| {
            candidate_is_aligned(candidate)
                && candidate.event.canonical_identity == shadow.canonical_identity
        });
        if let Some(index) = matching_candidate {
            queue[index].confirmed = true;
            if current_is_aligned && current.canonical_identity == shadow.canonical_identity {
                ShadowTrustOutcome::CurrentPrimaryConfirmed
            } else {
                ShadowTrustOutcome::OtherPrimaryConfirmed
            }
        } else if source_cursor_match_exists {
            if current_is_aligned {
                ShadowTrustOutcome::CurrentPrimaryConflicted
            } else {
                ShadowTrustOutcome::OtherPrimaryConflicted
            }
        } else if !source_cursor_comparable {
            if current_is_aligned {
                ShadowTrustOutcome::CurrentPrimaryConflicted
            } else if queue.iter().any(candidate_is_aligned) {
                ShadowTrustOutcome::OtherPrimaryConflicted
            } else {
                ShadowTrustOutcome::Ignored
            }
        } else {
            ShadowTrustOutcome::Ignored
        }
    }

    pub fn take_confirmed_primary(&mut self, key: paper_mvp::BookKey) -> Vec<PaperBookEvent> {
        let Some(queue) = self.primary.get_mut(&key) else {
            return Vec::new();
        };
        let mut confirmed = Vec::new();
        while queue.front().is_some_and(|candidate| candidate.confirmed) {
            let candidate = queue.pop_front().expect("front was checked");
            confirmed.push(candidate.event);
        }
        if let Some(recovery_index) = queue
            .iter()
            .position(|candidate| candidate.confirmed && candidate.event.snapshot)
        {
            let recovery = queue
                .drain(..=recovery_index)
                .next_back()
                .expect("recovery index was selected from the queue");
            confirmed.push(recovery.event);
        }
        confirmed
    }

    pub fn take_full_book_consensus_snapshot(
        &mut self,
        key: paper_mvp::BookKey,
        outcome: ShadowTrustOutcome,
    ) -> Option<PaperBookEvent> {
        if outcome != ShadowTrustOutcome::CurrentPrimaryConfirmed {
            return None;
        }
        let primary = self.primary_books.get(&key)?;
        let shadow = self.shadow_books.get(&key)?;
        if primary.health() != paper_mvp::Health::Healthy
            || shadow.health() != paper_mvp::Health::Healthy
            || primary.bids() != shadow.bids()
            || primary.asks() != shadow.asks()
        {
            return None;
        }
        let queue = self.primary.get_mut(&key)?;
        if queue.front().is_some_and(|candidate| candidate.confirmed) {
            return None;
        }
        let mut consensus = queue.back()?.event.clone();
        if !queue.back()?.confirmed {
            return None;
        }
        consensus.snapshot = true;
        consensus.bids = primary.bids().to_vec();
        consensus.asks = primary.asks().to_vec();
        queue.clear();
        Some(consensus)
    }
    pub fn take_pending_rebuild(&mut self, key: paper_mvp::BookKey) -> bool {
        self.pending_rebuild.remove(&key)
    }

    pub fn reset(&mut self, key: paper_mvp::BookKey) {
        self.primary.remove(&key);
        self.current.remove(&key);
        self.primary_books.remove(&key);
        self.shadow_books.remove(&key);
        self.next_admitted_cursor.remove(&key);
        self.awaiting_snapshot.remove(&key);
        self.pending_rebuild.remove(&key);
    }
}
pub(super) fn apply_replica_book(
    books: &mut HashMap<paper_mvp::BookKey, paper_mvp::BookState>,
    event: &PaperBookEvent,
) {
    let state = books
        .entry(event.key)
        .or_insert_with(|| paper_mvp::BookState::new(event.key));
    let update = if event.snapshot {
        BookUpdate::snapshot(
            event.generation,
            event.cursor,
            event.bids.clone(),
            event.asks.clone(),
        )
    } else {
        BookUpdate::delta(
            event.generation,
            event.cursor,
            event.bids.clone(),
            event.asks.clone(),
        )
    };
    let _ = if event.snapshot {
        state.apply_snapshot(update, MonotonicNs(event.cursor))
    } else {
        state.apply_delta(update, MonotonicNs(event.cursor))
    };
}
