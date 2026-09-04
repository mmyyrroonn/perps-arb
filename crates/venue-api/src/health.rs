//! Book and venue-adapter health states.

use serde::{Deserialize, Serialize};

/// Local order-book recovery / health state machine (v3).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum BookHealth {
    Initializing,
    Buffering,
    Snapshotting,
    ReplayingBuffered,
    Healthy,
    Stale,
    Invalid,
    Rebuilding,
    Down,
}

impl BookHealth {
    /// True when the book may be used for strict as-of opportunity generation.
    pub fn is_strict_usable(self) -> bool {
        matches!(self, BookHealth::Healthy)
    }

    /// True when a rebuild / snapshot flow is in progress.
    pub fn is_recovering(self) -> bool {
        matches!(
            self,
            BookHealth::Initializing
                | BookHealth::Buffering
                | BookHealth::Snapshotting
                | BookHealth::ReplayingBuffered
                | BookHealth::Invalid
                | BookHealth::Rebuilding
        )
    }
}

/// Coarse adapter / venue connectivity health.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum VenueAdapterHealth {
    #[default]
    Unknown,
    Connecting,
    Connected,
    Degraded,
    Disconnected,
    Failed,
}
