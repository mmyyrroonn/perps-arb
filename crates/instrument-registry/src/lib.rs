//! Versioned instrument registry: canonical instruments, venue listings,
//! pair allowlist, fee baselines, and metadata hash for DataCohort.
//!
//! Mapping rules (fail closed):
//! - Exact ticker only; GOOG ≠ GOOGL forever.
//! - Unsupported when either venue is missing a listed mapping or pair
//!   is not allowlisted — such combos do **not** enter coverage denominator.
//! - `instrument_metadata_version` is a blake3 hex of the validated payload.

mod load;
mod validate;
mod version;

pub use load::{
    load_registry_from_dir, CanonicalInstrument, FeeSchedule, FeeTable, InstrumentRegistry,
    PairAllow, VenueConfig, VenueListing,
};
pub use validate::{validate_registry, RegistryError, RegistryResult};
pub use version::{compute_instrument_metadata_version, compute_venue_structural_version};

/// Whether a pair×ticker is eligible for strict state / coverage math.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ListingStatus {
    Supported,
    Unsupported,
}

/// Why a pair×ticker is Unsupported.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UnsupportedReason {
    MissingListing { venue: String },
    ListingNotActive { venue: String },
    NotInAllowlist,
    UnknownTicker,
}

/// Result of resolving an allowlisted pair against registry listings.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PairListingStatus {
    Supported {
        venue_a: String,
        venue_b: String,
        ticker: String,
    },
    Unsupported {
        venue_a: String,
        venue_b: String,
        ticker: String,
        reason: UnsupportedReason,
    },
}

impl PairListingStatus {
    /// Coverage / state-count denominator includes only Supported combos.
    pub fn counts_in_coverage_denominator(&self) -> bool {
        matches!(self, Self::Supported { .. })
    }

    pub fn listing_status(&self) -> ListingStatus {
        match self {
            Self::Supported { .. } => ListingStatus::Supported,
            Self::Unsupported { .. } => ListingStatus::Unsupported,
        }
    }
}
