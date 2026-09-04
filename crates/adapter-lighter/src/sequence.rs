//! Lighter sequence policy: PreviousCurrent (begin_nonce → nonce).
//!
//! Official continuity (WS order_book):
//! > check that `begin_nonce` on the current update matches the `nonce`
//! > (i.e. last_nonce) of the previous update.
//!
//! Maps to `SequenceCursor::PreviousCurrent { previous: begin_nonce, current: nonce }`.
//! Gap / reorder → Continuity::Gap / StaleOrDuplicate → book actor rebuild.

use venue_api::{
    Continuity, PreviousCurrentContinuity, SequenceContinuity, SequenceCursor, SequenceMode,
};

pub use adapter_core::{accept_generation, BookGenerationEpoch};

/// Lighter always advertises this mode.
pub const LIGHTER_SEQUENCE_MODE: SequenceMode = SequenceMode::PreviousCurrent;

/// Thin wrapper so call sites can name the Lighter policy explicitly.
#[derive(Clone, Copy, Debug, Default)]
pub struct LighterSequencePolicy;

impl SequenceContinuity for LighterSequencePolicy {
    fn is_continuous(prev: &SequenceCursor, next: &SequenceCursor) -> Continuity {
        PreviousCurrentContinuity::is_continuous(prev, next)
    }
}

/// Build a PreviousCurrent cursor from wire nonces.
pub fn cursor_from_nonces(begin_nonce: u64, nonce: u64) -> SequenceCursor {
    SequenceCursor::PreviousCurrent {
        previous: begin_nonce,
        current: nonce,
    }
}

/// Synthetic bootstrap cursor for REST snapshots that carry no nonce fields.
/// Tip is 0; the next WS full snapshot after rebuild replaces the chain.
pub const REST_BOOTSTRAP_CURSOR: SequenceCursor = SequenceCursor::PreviousCurrent {
    previous: 0,
    current: 0,
};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn continuous_nonce_chain() {
        let a = cursor_from_nonces(9, 10);
        let b = cursor_from_nonces(10, 11);
        assert_eq!(
            LighterSequencePolicy::is_continuous(&a, &b),
            Continuity::Continuous
        );
    }

    #[test]
    fn gap_when_begin_nonce_skips() {
        let a = cursor_from_nonces(9, 10);
        let gap = cursor_from_nonces(9, 12); // begin != prev.current
        assert_eq!(
            LighterSequencePolicy::is_continuous(&a, &gap),
            Continuity::Gap
        );
    }

    #[test]
    fn stale_or_duplicate_on_reorder() {
        let a = cursor_from_nonces(10, 20);
        let older = cursor_from_nonces(5, 15);
        assert_eq!(
            LighterSequencePolicy::is_continuous(&a, &older),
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
