//! Official sequence cursor modes and continuity checks.
//!
//! Adapters pick one semantic and implement `SequenceContinuity`; the book actor
//! never forces every venue into a single `u64` sequence.

use serde::{Deserialize, Serialize};

/// Official sequence / recovery cursor for a book message.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SequenceCursor {
    /// Atomic full book; no traditional sequence (e.g. Hyperliquid l2Book).
    FullSnapshotNoSequence,
    /// Single monotonic sequence number.
    Single { current: u64 },
    /// Inclusive sequence range covering this message.
    Range { first: u64, last: u64 },
    /// Previous + current style (nonce chain).
    PreviousCurrent { previous: u64, current: u64 },
}

impl SequenceCursor {
    /// True when this cursor is the FullSnapshotNoSequence mode.
    pub fn is_full_snapshot_no_sequence(self) -> bool {
        matches!(self, SequenceCursor::FullSnapshotNoSequence)
    }

    /// Primary sequence tip used for "drop ≤ snapshot" filtering when applicable.
    pub fn tip(self) -> Option<u64> {
        match self {
            SequenceCursor::FullSnapshotNoSequence => None,
            SequenceCursor::Single { current } => Some(current),
            SequenceCursor::Range { last, .. } => Some(last),
            SequenceCursor::PreviousCurrent { current, .. } => Some(current),
        }
    }
}

/// Continuity verdict between two successive cursors of the same mode.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Continuity {
    /// Safe to apply `next` after `prev`.
    Continuous,
    /// Gap / unrecoverable reorder — must rebuild.
    Gap,
    /// Older or equal tip; drop without applying.
    StaleOrDuplicate,
    /// Modes do not match or continuity does not apply (e.g. full-snapshot path).
    Inapplicable,
}

/// Venue-chosen sequence mode advertised via `MarketDataAdapter::sequence_mode`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SequenceMode {
    FullSnapshotNoSequence,
    Single,
    Range,
    PreviousCurrent,
}

impl SequenceMode {
    pub fn matches_cursor(self, cursor: &SequenceCursor) -> bool {
        matches!(
            (self, cursor),
            (
                SequenceMode::FullSnapshotNoSequence,
                SequenceCursor::FullSnapshotNoSequence
            ) | (SequenceMode::Single, SequenceCursor::Single { .. })
                | (SequenceMode::Range, SequenceCursor::Range { .. })
                | (
                    SequenceMode::PreviousCurrent,
                    SequenceCursor::PreviousCurrent { .. }
                )
        )
    }
}

/// Adapter-owned continuity policy.
pub trait SequenceContinuity: Send + Sync {
    fn is_continuous(prev: &SequenceCursor, next: &SequenceCursor) -> Continuity;
}

/// Default continuity for `Single { current }` venues.
#[derive(Clone, Copy, Debug, Default)]
pub struct SingleSequenceContinuity;

impl SequenceContinuity for SingleSequenceContinuity {
    fn is_continuous(prev: &SequenceCursor, next: &SequenceCursor) -> Continuity {
        match (prev, next) {
            (SequenceCursor::Single { current: p }, SequenceCursor::Single { current: n }) => {
                if *n == p.saturating_add(1) {
                    Continuity::Continuous
                } else if *n <= *p {
                    Continuity::StaleOrDuplicate
                } else {
                    Continuity::Gap
                }
            }
            _ => Continuity::Inapplicable,
        }
    }
}

/// Default continuity for `Range { first, last }` venues.
#[derive(Clone, Copy, Debug, Default)]
pub struct RangeSequenceContinuity;

impl SequenceContinuity for RangeSequenceContinuity {
    fn is_continuous(prev: &SequenceCursor, next: &SequenceCursor) -> Continuity {
        match (prev, next) {
            (
                SequenceCursor::Range {
                    last: prev_last, ..
                },
                SequenceCursor::Range {
                    first: next_first,
                    last: next_last,
                },
            ) => {
                if next_first > next_last {
                    return Continuity::Gap;
                }
                if *next_first == prev_last.saturating_add(1) {
                    Continuity::Continuous
                } else if *next_last <= *prev_last {
                    Continuity::StaleOrDuplicate
                } else {
                    Continuity::Gap
                }
            }
            _ => Continuity::Inapplicable,
        }
    }
}

/// Default continuity for `PreviousCurrent` venues.
#[derive(Clone, Copy, Debug, Default)]
pub struct PreviousCurrentContinuity;

impl SequenceContinuity for PreviousCurrentContinuity {
    fn is_continuous(prev: &SequenceCursor, next: &SequenceCursor) -> Continuity {
        match (prev, next) {
            (
                SequenceCursor::PreviousCurrent {
                    current: prev_current,
                    ..
                },
                SequenceCursor::PreviousCurrent {
                    previous: next_previous,
                    current: next_current,
                },
            ) => {
                if next_previous == prev_current && next_current > prev_current {
                    Continuity::Continuous
                } else if next_current <= prev_current {
                    Continuity::StaleOrDuplicate
                } else {
                    Continuity::Gap
                }
            }
            _ => Continuity::Inapplicable,
        }
    }
}

/// Full-snapshot venues never chain deltas; each message is atomic replacement.
#[derive(Clone, Copy, Debug, Default)]
pub struct FullSnapshotContinuity;

impl SequenceContinuity for FullSnapshotContinuity {
    fn is_continuous(prev: &SequenceCursor, next: &SequenceCursor) -> Continuity {
        match (prev, next) {
            (SequenceCursor::FullSnapshotNoSequence, SequenceCursor::FullSnapshotNoSequence) => {
                Continuity::Continuous
            }
            _ => Continuity::Inapplicable,
        }
    }
}

/// Whether `delta` should be dropped when replaying after `snapshot` (drop ≤ snapshot tip).
pub fn delta_not_after_snapshot(snapshot: &SequenceCursor, delta: &SequenceCursor) -> bool {
    match (snapshot.tip(), delta.tip()) {
        (Some(snap), Some(d)) => d <= snap,
        // FullSnapshotNoSequence has no tip; deltas are not part of that path.
        (None, _) | (_, None) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn single_gap_and_continuous() {
        let a = SequenceCursor::Single { current: 10 };
        let b = SequenceCursor::Single { current: 11 };
        let c = SequenceCursor::Single { current: 13 };
        assert_eq!(
            SingleSequenceContinuity::is_continuous(&a, &b),
            Continuity::Continuous
        );
        assert_eq!(
            SingleSequenceContinuity::is_continuous(&a, &c),
            Continuity::Gap
        );
        assert_eq!(
            SingleSequenceContinuity::is_continuous(&b, &a),
            Continuity::StaleOrDuplicate
        );
    }

    #[test]
    fn range_requires_first_eq_prev_last_plus_one() {
        let a = SequenceCursor::Range { first: 1, last: 10 };
        let b = SequenceCursor::Range {
            first: 11,
            last: 15,
        };
        let gap = SequenceCursor::Range {
            first: 12,
            last: 15,
        };
        assert_eq!(
            RangeSequenceContinuity::is_continuous(&a, &b),
            Continuity::Continuous
        );
        assert_eq!(
            RangeSequenceContinuity::is_continuous(&a, &gap),
            Continuity::Gap
        );
    }

    #[test]
    fn previous_current_chain() {
        let a = SequenceCursor::PreviousCurrent {
            previous: 9,
            current: 10,
        };
        let b = SequenceCursor::PreviousCurrent {
            previous: 10,
            current: 11,
        };
        let gap = SequenceCursor::PreviousCurrent {
            previous: 9,
            current: 12,
        };
        assert_eq!(
            PreviousCurrentContinuity::is_continuous(&a, &b),
            Continuity::Continuous
        );
        assert_eq!(
            PreviousCurrentContinuity::is_continuous(&a, &gap),
            Continuity::Gap
        );
    }

    #[test]
    fn drop_not_after_snapshot() {
        let snap = SequenceCursor::Single { current: 100 };
        assert!(delta_not_after_snapshot(
            &snap,
            &SequenceCursor::Single { current: 100 }
        ));
        assert!(delta_not_after_snapshot(
            &snap,
            &SequenceCursor::Single { current: 50 }
        ));
        assert!(!delta_not_after_snapshot(
            &snap,
            &SequenceCursor::Single { current: 101 }
        ));
    }
}
