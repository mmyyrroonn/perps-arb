//! GRVT sequence policy: Single monotonic sequence.
//!
//! Official continuity (WS `v1.book.s` / book delta feeds):
//! - Snapshot payloads have `sequence_number = 0`.
//! - Delta payloads have `sequence_number ≥ 1`.
//! - Sequence numbers must increase by exactly `1` within a connection.
//! - Decrease or jump > 1 → reconnect/rebuild.
//! - Duplicates → ignore (StaleOrDuplicate).
//!
//! Maps to `SequenceCursor::Single { current }`.

use venue_api::{
    Continuity, SequenceContinuity, SequenceCursor, SequenceMode, SingleSequenceContinuity,
};

pub use adapter_core::{accept_generation, BookGenerationEpoch};

/// GRVT always advertises this mode.
pub const GRVT_SEQUENCE_MODE: SequenceMode = SequenceMode::Single;

/// Snapshot sequence tip (official: all snapshots are 0).
pub const SNAPSHOT_SEQ: u64 = 0;

/// Thin wrapper so call sites can name the GRVT policy explicitly.
#[derive(Clone, Copy, Debug, Default)]
pub struct GrvtSequencePolicy;

impl SequenceContinuity for GrvtSequencePolicy {
    fn is_continuous(prev: &SequenceCursor, next: &SequenceCursor) -> Continuity {
        // Live `/ws/full` `v1.book.d` emits an initial snapshot with
        // `sequence_number = "0"`, then the first delta continues the *gateway*
        // sequence (e.g. 2921823 with prev=2921822), not +1 from 0.
        // After that tip is set, enforce strict +1 Single continuity.
        match (prev, next) {
            (
                SequenceCursor::Single {
                    current: SNAPSHOT_SEQ,
                },
                SequenceCursor::Single { current: n },
            ) if *n >= 1 => Continuity::Continuous,
            _ => SingleSequenceContinuity::is_continuous(prev, next),
        }
    }
}

/// Build a Single cursor from a wire sequence number.
pub fn cursor_from_seq(seq: u64) -> SequenceCursor {
    SequenceCursor::Single { current: seq }
}

/// REST snapshot cursor (seq = 0).
pub const REST_SNAPSHOT_CURSOR: SequenceCursor = SequenceCursor::Single {
    current: SNAPSHOT_SEQ,
};

/// Validate wire `prev_sequence_number` against the last tip (V8 fail-closed chain).
///
/// - Absent `prev_sequence` → no extra constraint (`Continuous`).
/// - Present + no tip yet → accept (first frame after connect/clear).
/// - Present + tip is snapshot (`0`) → accept any prev (gateway bridge after snapshot).
/// - Present + tip + match → `Continuous`.
/// - Present + tip + mismatch → `Gap` (rebuild).
pub fn validate_prev_sequence(
    last_tip: Option<&SequenceCursor>,
    prev_sequence: Option<u64>,
) -> Continuity {
    let Some(prev_wire) = prev_sequence else {
        return Continuity::Continuous;
    };
    match last_tip {
        Some(SequenceCursor::Single {
            current: SNAPSHOT_SEQ,
        }) => Continuity::Continuous,
        Some(SequenceCursor::Single { current }) if *current == prev_wire => Continuity::Continuous,
        Some(_) => Continuity::Gap,
        None => Continuity::Continuous,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn continuous_delta_chain_from_snapshot() {
        let snap = cursor_from_seq(0);
        let d1 = cursor_from_seq(1);
        let d2 = cursor_from_seq(2);
        assert_eq!(
            GrvtSequencePolicy::is_continuous(&snap, &d1),
            Continuity::Continuous
        );
        assert_eq!(
            GrvtSequencePolicy::is_continuous(&d1, &d2),
            Continuity::Continuous
        );
        // Live gateway: first delta after snapshot may jump to a large seq.
        let live_first = cursor_from_seq(2_921_823);
        assert_eq!(
            GrvtSequencePolicy::is_continuous(&snap, &live_first),
            Continuity::Continuous
        );
        assert_eq!(
            validate_prev_sequence(Some(&snap), Some(2_921_822)),
            Continuity::Continuous
        );
    }

    #[test]
    fn gap_when_seq_jumps() {
        let a = cursor_from_seq(1);
        let gap = cursor_from_seq(3);
        assert_eq!(GrvtSequencePolicy::is_continuous(&a, &gap), Continuity::Gap);
    }

    #[test]
    fn stale_or_duplicate_on_reorder() {
        let a = cursor_from_seq(10);
        let older = cursor_from_seq(9);
        let dup = cursor_from_seq(10);
        assert_eq!(
            GrvtSequencePolicy::is_continuous(&a, &older),
            Continuity::StaleOrDuplicate
        );
        assert_eq!(
            GrvtSequencePolicy::is_continuous(&a, &dup),
            Continuity::StaleOrDuplicate
        );
    }

    #[test]
    fn reconnect_epoch_discards_stale() {
        let active = BookGenerationEpoch(1);
        assert!(!accept_generation(active, BookGenerationEpoch(0)));
        assert!(accept_generation(active, BookGenerationEpoch(1)));
    }

    #[test]
    fn prev_sequence_matches_tip() {
        let tip = cursor_from_seq(5);
        assert_eq!(
            validate_prev_sequence(Some(&tip), Some(5)),
            Continuity::Continuous
        );
        assert_eq!(validate_prev_sequence(Some(&tip), Some(4)), Continuity::Gap);
        assert_eq!(
            validate_prev_sequence(None, Some(0)),
            Continuity::Continuous
        );
        assert_eq!(
            validate_prev_sequence(Some(&tip), None),
            Continuity::Continuous
        );
    }
}
