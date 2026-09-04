//! Book health state transitions (v3 recovery rules).

use venue_api::BookHealth;

/// Legal book-health transitions for the supervised actor.
#[derive(Clone, Copy, Debug)]
pub struct BookStateMachine {
    health: BookHealth,
}

impl Default for BookStateMachine {
    fn default() -> Self {
        Self::new()
    }
}

impl BookStateMachine {
    pub fn new() -> Self {
        Self {
            health: BookHealth::Initializing,
        }
    }

    pub fn health(&self) -> BookHealth {
        self.health
    }

    pub fn force(&mut self, next: BookHealth) {
        self.health = next;
    }

    /// Start buffering deltas while a snapshot is requested.
    pub fn enter_buffering(&mut self) {
        self.health = BookHealth::Buffering;
    }

    pub fn enter_snapshotting(&mut self) {
        self.health = BookHealth::Snapshotting;
    }

    pub fn enter_replaying(&mut self) {
        self.health = BookHealth::ReplayingBuffered;
    }

    pub fn enter_healthy(&mut self) {
        self.health = BookHealth::Healthy;
    }

    pub fn enter_stale(&mut self) {
        self.health = BookHealth::Stale;
    }

    pub fn enter_invalid(&mut self) {
        self.health = BookHealth::Invalid;
    }

    pub fn enter_rebuilding(&mut self) {
        self.health = BookHealth::Rebuilding;
    }

    pub fn enter_down(&mut self) {
        self.health = BookHealth::Down;
    }

    /// Invalid then Rebuilding is the only path after gap/overflow/schema fail.
    pub fn begin_rebuild(&mut self) {
        self.health = BookHealth::Invalid;
        self.health = BookHealth::Rebuilding;
    }
}
