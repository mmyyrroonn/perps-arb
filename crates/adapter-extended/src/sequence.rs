//! Extended sequence policy: Single monotonic sequence (snapshot + delta).
//!
//! Official continuity (WS orderbooks stream):
//! - `seq = 1` is the first snapshot after subscribe.
//! - Subsequent messages (deltas and periodic snapshots) increase `seq` by 1.
//! - Out-of-order / gap → reconnect/rebuild.
//!
//! Maps to `SequenceCursor::Single { current }`.
//! REST snapshots carry no wire seq → bootstrap cursor `Single { 0 }`.

use venue_api::{
    Continuity, SequenceContinuity, SequenceCursor, SequenceMode, SingleSequenceContinuity,
};

pub use adapter_core::{accept_generation, BookGenerationEpoch};

/// Extended always advertises this mode (`snapshot_delta` in venue config).
pub const EXTENDED_SEQUENCE_MODE: SequenceMode = SequenceMode::Single;

/// First WS snapshot after subscribe (official).
pub const FIRST_WS_SNAPSHOT_SEQ: u64 = 1;

/// Thin wrapper so call sites can name the Extended policy explicitly.
#[derive(Clone, Copy, Debug, Default)]
pub struct ExtendedSequencePolicy;

impl SequenceContinuity for ExtendedSequencePolicy {
    fn is_continuous(prev: &SequenceCursor, next: &SequenceCursor) -> Continuity {
        SingleSequenceContinuity::is_continuous(prev, next)
    }
}

/// Build a Single cursor from a wire sequence number.
pub fn cursor_from_seq(seq: u64) -> SequenceCursor {
    SequenceCursor::Single { current: seq }
}

/// REST snapshot cursor (no wire seq) — tip 0 so the next WS seq=1 is Continuous.
pub const REST_BOOTSTRAP_CURSOR: SequenceCursor = SequenceCursor::Single { current: 0 };

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn continuous_from_rest_bootstrap_to_ws_snap() {
        let rest = REST_BOOTSTRAP_CURSOR;
        let ws1 = cursor_from_seq(FIRST_WS_SNAPSHOT_SEQ);
        assert_eq!(
            ExtendedSequencePolicy::is_continuous(&rest, &ws1),
            Continuity::Continuous
        );
    }

    #[test]
    fn continuous_delta_chain() {
        let a = cursor_from_seq(1);
        let b = cursor_from_seq(2);
        assert_eq!(
            ExtendedSequencePolicy::is_continuous(&a, &b),
            Continuity::Continuous
        );
    }

    #[test]
    fn gap_when_seq_jumps() {
        let a = cursor_from_seq(1);
        let gap = cursor_from_seq(3);
        assert_eq!(
            ExtendedSequencePolicy::is_continuous(&a, &gap),
            Continuity::Gap
        );
    }

    #[test]
    fn stale_or_duplicate_on_reorder() {
        let a = cursor_from_seq(10);
        let older = cursor_from_seq(9);
        let dup = cursor_from_seq(10);
        assert_eq!(
            ExtendedSequencePolicy::is_continuous(&a, &older),
            Continuity::StaleOrDuplicate
        );
        assert_eq!(
            ExtendedSequencePolicy::is_continuous(&a, &dup),
            Continuity::StaleOrDuplicate
        );
    }

    #[test]
    fn reconnect_epoch_discards_stale() {
        let active = BookGenerationEpoch(1);
        assert!(!accept_generation(active, BookGenerationEpoch(0)));
        assert!(accept_generation(active, BookGenerationEpoch(1)));
    }
}
