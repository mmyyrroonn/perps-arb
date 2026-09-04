//! Deterministic domain identifiers.
//!
//! All multi-field IDs are blake3 `domain_hash` digests with length-prefixed parts.
//! Venue order in `PairId` is normalized (min, max) so construction is order-independent.

use crate::hash::domain_hash;
use crate::money::TargetBucketUsd;
use crate::Direction;
use serde::{Deserialize, Serialize};

// Re-export for `use core_domain::ids::*` call sites (brief integration tests).
pub use crate::SessionClass;

// ---------------------------------------------------------------------------
// Primitive identity types
// ---------------------------------------------------------------------------

/// Venue identifier (blake3 domain hash of the canonical venue code).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct VenueId([u8; 32]);

impl VenueId {
    pub fn from_static(s: &'static str) -> Self {
        Self::from_str(s)
    }

    /// Hash a venue code into a stable VenueId (infallible; not std FromStr).
    #[allow(clippy::should_implement_trait)]
    pub fn from_str(s: &str) -> Self {
        Self(domain_hash(&[b"venue_id", s.as_bytes()]))
    }

    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    pub fn to_bytes(self) -> [u8; 32] {
        self.0
    }
}

/// Canonical instrument id, e.g. `equity:US:NVDA`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct CanonicalInstrumentId([u8; 32]);

impl CanonicalInstrumentId {
    pub fn from_static(s: &'static str) -> Self {
        Self::from_str(s)
    }

    /// Hash a canonical instrument key (infallible; not std FromStr).
    #[allow(clippy::should_implement_trait)]
    pub fn from_str(s: &str) -> Self {
        Self(domain_hash(&[b"canonical_instrument_id", s.as_bytes()]))
    }

    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    pub fn to_bytes(self) -> [u8; 32] {
        self.0
    }
}

/// Unordered venue pair for a single instrument.
///
/// `PairId::new(inst, a, b) == PairId::new(inst, b, a)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct PairId(pub [u8; 32]);

impl PairId {
    pub fn new(inst: CanonicalInstrumentId, a: VenueId, b: VenueId) -> Self {
        let (min_v, max_v) = if a.as_bytes() <= b.as_bytes() {
            (a, b)
        } else {
            (b, a)
        };
        Self(domain_hash(&[
            b"pair_id",
            inst.as_bytes().as_slice(),
            min_v.as_bytes().as_slice(),
            max_v.as_bytes().as_slice(),
        ]))
    }

    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    pub fn to_bytes(self) -> [u8; 32] {
        self.0
    }
}

// ---------------------------------------------------------------------------
// Sequencing
// ---------------------------------------------------------------------------

/// Global raw-input sequence number assigned by the ingress coordinator.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct IngestSeq(pub u64);

impl IngestSeq {
    pub const ZERO: Self = Self(0);

    pub fn as_u64(self) -> u64 {
        self.0
    }
}

/// Deterministic derived-event order: `(root_ingest_seq, stage_code, derived_subseq)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct DomainOrder {
    pub root_ingest_seq: u64,
    pub stage_code: u16,
    pub derived_subseq: u32,
}

impl DomainOrder {
    pub fn new(root_ingest_seq: IngestSeq, stage_code: u16, derived_subseq: u32) -> Self {
        Self {
            root_ingest_seq: root_ingest_seq.0,
            stage_code,
            derived_subseq,
        }
    }
}

// ---------------------------------------------------------------------------
// StateId
// ---------------------------------------------------------------------------

/// Inputs for a strict synchronized market state (v3/v5).
#[derive(Clone, Debug)]
pub struct StateIdParts<'a> {
    pub run_id: &'a str,
    pub instrument: CanonicalInstrumentId,
    pub pair_id: PairId,
    pub book_generation_a: u64,
    pub local_version_a: u64,
    pub book_generation_b: u64,
    pub local_version_b: u64,
    pub fx_version_set: &'a str,
    pub fee_version: &'a str,
    pub config_version: &'a str,
}

/// Strict synchronized market state identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct StateId(pub [u8; 32]);

impl StateId {
    pub fn compute(p: &StateIdParts<'_>) -> Self {
        Self(domain_hash(&[
            b"state_id",
            p.run_id.as_bytes(),
            p.instrument.as_bytes().as_slice(),
            p.pair_id.as_bytes().as_slice(),
            &p.book_generation_a.to_le_bytes(),
            &p.local_version_a.to_le_bytes(),
            &p.book_generation_b.to_le_bytes(),
            &p.local_version_b.to_le_bytes(),
            p.fx_version_set.as_bytes(),
            p.fee_version.as_bytes(),
            p.config_version.as_bytes(),
        ]))
    }

    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

// ---------------------------------------------------------------------------
// RootOpportunityId / OpportunityId
// ---------------------------------------------------------------------------

/// Inputs for a root opportunity chain (v4).
#[derive(Clone, Debug)]
pub struct RootOpportunityParts<'a> {
    pub pair_id: PairId,
    pub direction: Direction,
    pub target_bucket_usd: TargetBucketUsd,
    pub original_open_state_id: StateId,
    pub structural_config_version: &'a str,
}

/// Cross-boundary opportunity chain id (segment index is not included).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct RootOpportunityId(pub [u8; 32]);

impl RootOpportunityId {
    pub fn compute(p: &RootOpportunityParts<'_>) -> Self {
        Self(domain_hash(&[
            b"root_opportunity_id",
            p.pair_id.as_bytes().as_slice(),
            &[p.direction.sort_key()],
            &p.target_bucket_usd.as_u32().to_le_bytes(),
            p.original_open_state_id.as_bytes().as_slice(),
            p.structural_config_version.as_bytes(),
        ]))
    }

    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

/// Inputs for a segment-level opportunity id (v4).
#[derive(Clone, Debug)]
pub struct OpportunityParts<'a> {
    pub root_opportunity_id: RootOpportunityId,
    pub segment_index: u32,
    pub segment_open_ingest_seq: u64,
    pub report_date_shanghai: &'a str,
    pub session_class: SessionClass,
    pub cost_model_version: &'a str,
}

/// Segment opportunity id (unique across report date / session / cost model boundaries).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct OpportunityId(pub [u8; 32]);

impl OpportunityId {
    pub fn compute(p: &OpportunityParts<'_>) -> Self {
        Self(domain_hash(&[
            b"opportunity_id",
            p.root_opportunity_id.as_bytes().as_slice(),
            &p.segment_index.to_le_bytes(),
            &p.segment_open_ingest_seq.to_le_bytes(),
            p.report_date_shanghai.as_bytes(),
            &[p.session_class as u8],
            p.cost_model_version.as_bytes(),
        ]))
    }

    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

// ---------------------------------------------------------------------------
// DataCohortId (v5: includes direction)
// ---------------------------------------------------------------------------

/// Inputs for data cohort identity. **Must include direction** (v5).
#[derive(Clone, Debug)]
pub struct DataCohortParts<'a> {
    pub code_version: &'a str,
    pub structural_config_version: &'a str,
    pub instrument_metadata_version: &'a str,
    pub fx_provider_version: &'a str,
    pub fee_version: &'a str,
    pub adapter_schema_versions: &'a str,
    pub pair_id: PairId,
    pub direction: Direction,
    pub target_bucket_usd: TargetBucketUsd,
    pub session_class: SessionClass,
}

/// Calibration / observation cohort id (direction-aware since v5).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct DataCohortId(pub [u8; 32]);

impl DataCohortId {
    pub fn compute(p: &DataCohortParts<'_>) -> Self {
        Self(domain_hash(&[
            b"data_cohort_id",
            p.code_version.as_bytes(),
            p.structural_config_version.as_bytes(),
            p.instrument_metadata_version.as_bytes(),
            p.fx_provider_version.as_bytes(),
            p.fee_version.as_bytes(),
            p.adapter_schema_versions.as_bytes(),
            p.pair_id.as_bytes().as_slice(),
            &[p.direction.sort_key()],
            &p.target_bucket_usd.as_u32().to_le_bytes(),
            &[p.session_class as u8],
        ]))
    }

    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

// ---------------------------------------------------------------------------
// EvaluationCohortId (v5)
// ---------------------------------------------------------------------------

/// Inputs for evaluation cohort (v5: data + cost model + evaluation policy).
#[derive(Clone, Debug)]
pub struct EvaluationCohortParts<'a> {
    pub data_cohort_id: DataCohortId,
    pub cost_model_version: &'a str,
    pub evaluation_policy_version: &'a str,
}

/// Independent evaluation window cohort id.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct EvaluationCohortId(pub [u8; 32]);

impl EvaluationCohortId {
    pub fn compute(p: &EvaluationCohortParts<'_>) -> Self {
        Self(domain_hash(&[
            b"evaluation_cohort_id",
            p.data_cohort_id.as_bytes().as_slice(),
            p.cost_model_version.as_bytes(),
            p.evaluation_policy_version.as_bytes(),
        ]))
    }

    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}
