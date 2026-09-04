//! Core domain types for the perps-arb monitor (M0).
//!
//! Provides deterministic IDs, money buckets, direction/session enums,
//! domain hashing, and shared envelopes. No live trading code.

pub mod book;
pub mod error;
pub mod events;
pub mod hash;
pub mod ids;
pub mod money;
pub mod sizing;
pub mod time;

use serde::{Deserialize, Serialize};

/// Arbitrage direction between the two venues of a `PairId`.
///
/// Venue A / B are the lexicographic min / max of the pair's venue ids
/// after `PairId` normalization (not construction argument order).
///
/// Fixed sort order: `SellABuyB` < `SellBBuyA`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum Direction {
    SellABuyB = 0,
    SellBBuyA = 1,
}

impl Direction {
    /// Stable sort / hash key (`SellABuyB` = 0, `SellBBuyA` = 1).
    pub const fn sort_key(self) -> u8 {
        self as u8
    }
}

/// US equity session class for report windows and cohort keys.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum SessionClass {
    PreMarket = 0,
    Regular = 1,
    AfterHours = 2,
    Overnight = 3,
}

impl SessionClass {
    pub const fn as_u8(self) -> u8 {
        self as u8
    }
}

// Convenient re-exports for common call sites.
pub use book::{BookGeneration, BookSideLevel, LocalBookVersion};
pub use error::{DomainError, DomainResult};
pub use hash::{domain_hash, stable_payload_hash};
pub use ids::{
    CanonicalInstrumentId, DataCohortId, DataCohortParts, DomainOrder, EvaluationCohortId,
    EvaluationCohortParts, IngestSeq, OpportunityId, OpportunityParts, PairId, RootOpportunityId,
    RootOpportunityParts, StateId, StateIdParts, VenueId,
};
pub use money::TargetBucketUsd;
