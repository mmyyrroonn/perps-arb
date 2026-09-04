//! Hyperliquid sequence policy: FullSnapshotNoSequence.
//!
//! Each l2Book message is an atomic full book. There is no traditional sequence
//! tip and no delta chain. Continuity between successive full snapshots is always
//! Continuous when both cursors are FullSnapshotNoSequence.

use venue_api::{
    Continuity, FullSnapshotContinuity, SequenceContinuity, SequenceCursor, SequenceMode,
};

pub use adapter_core::{accept_generation, BookGenerationEpoch};

/// HL always advertises this mode.
pub const HL_SEQUENCE_MODE: SequenceMode = SequenceMode::FullSnapshotNoSequence;

/// Cursor stamped on every HL snapshot message.
pub const HL_CURSOR: SequenceCursor = SequenceCursor::FullSnapshotNoSequence;

/// Thin wrapper so call sites can name the HL policy explicitly.
#[derive(Clone, Copy, Debug, Default)]
pub struct HyperliquidSequencePolicy;

impl SequenceContinuity for HyperliquidSequencePolicy {
    fn is_continuous(prev: &SequenceCursor, next: &SequenceCursor) -> Continuity {
        FullSnapshotContinuity::is_continuous(prev, next)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn full_snapshot_continuity() {
        assert_eq!(
            HyperliquidSequencePolicy::is_continuous(&HL_CURSOR, &HL_CURSOR),
            Continuity::Continuous
        );
        assert_eq!(
            HyperliquidSequencePolicy::is_continuous(
                &HL_CURSOR,
                &SequenceCursor::Single { current: 1 }
            ),
            Continuity::Inapplicable
        );
    }

    #[test]
    fn reconnect_epoch_discards_stale() {
        let active = BookGenerationEpoch(1);
        assert!(!accept_generation(active, BookGenerationEpoch(0)));
        assert!(accept_generation(active, BookGenerationEpoch(1)));
    }
}
