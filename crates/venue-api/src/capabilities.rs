//! Venue capability advertisement (timestamp / sequence / recovery).

use serde::{Deserialize, Serialize};

use crate::sequence::SequenceMode;

/// Declared capabilities for a venue adapter (M0 market-data subset).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VenueCapabilities {
    pub venue_code: String,
    pub sequence_mode: SequenceMode,
    /// Official messages carry a verifiable source event time.
    pub has_source_event_time: bool,
    /// Adapter supports snapshot fetch for rebuild.
    pub supports_snapshot_fetch: bool,
    /// Adapter streams incremental deltas (false for FullSnapshotNoSequence).
    pub supports_deltas: bool,
    /// Default no-message stale threshold in milliseconds.
    pub no_message_stale_ms: u32,
    /// Max allowed source age for strict health (milliseconds).
    pub max_source_age_ms: u32,
    /// Max buffered deltas before overflow → Invalid.
    pub max_buffer_msgs: u32,
}

impl VenueCapabilities {
    pub fn sequenced_single(venue_code: impl Into<String>) -> Self {
        Self {
            venue_code: venue_code.into(),
            sequence_mode: SequenceMode::Single,
            has_source_event_time: true,
            supports_snapshot_fetch: true,
            supports_deltas: true,
            no_message_stale_ms: 250,
            max_source_age_ms: 250,
            max_buffer_msgs: 10_000,
        }
    }

    pub fn hyperliquid_full_snapshot() -> Self {
        Self {
            venue_code: "hyperliquid".into(),
            sequence_mode: SequenceMode::FullSnapshotNoSequence,
            has_source_event_time: true,
            supports_snapshot_fetch: true,
            supports_deltas: false,
            no_message_stale_ms: 250,
            max_source_age_ms: 250,
            max_buffer_msgs: 0,
        }
    }
}
