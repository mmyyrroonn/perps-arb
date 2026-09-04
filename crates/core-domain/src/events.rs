//! Derived-event envelope placeholders shared across stages.

use crate::hash::stable_payload_hash;
use crate::ids::{DomainOrder, IngestSeq};
use serde::{Deserialize, Serialize};

/// Fixed processing stages for derived events (v4 domain order).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(u16)]
pub enum StageCode {
    VenueHealth = 10,
    BookState = 20,
    Normalization = 30,
    Opportunity = 40,
    Simulation = 50,
    Risk = 60,
    Reporting = 70,
}

impl StageCode {
    pub const fn as_u16(self) -> u16 {
        self as u16
    }
}

/// Minimal envelope for a sequenced derived event.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DerivedEventEnvelope {
    pub domain_order: DomainOrder,
    pub event_type_code: u16,
    pub stable_payload_hash: [u8; 32],
    pub schema_version: u16,
}

impl DerivedEventEnvelope {
    pub fn new(
        domain_order: DomainOrder,
        event_type_code: u16,
        payload: &[u8],
        schema_version: u16,
    ) -> Self {
        Self {
            domain_order,
            event_type_code,
            stable_payload_hash: stable_payload_hash(payload),
            schema_version,
        }
    }
}

/// Root raw input sequence that owns a full derived stage pipeline.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct RootIngest {
    pub ingest_seq: IngestSeq,
}
