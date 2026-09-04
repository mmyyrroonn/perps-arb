//! Public-mode construction graph and runtime wiring (V7 Phase 3).
//!
//! Default `live-public` path constructs:
//! - three core venue adapters (Hyperliquid, Lighter, GRVT)
//! - Reference FX (Kraken Spot WebSocket v2 ticker BBO)
//! - BookActors per resolved instrument
//! - sole IngressCoordinator bridges (unassigned wire → fsync → assigned seq → actors)
//! - timer / health / FX durable samples
//! - NullExecution only
//!
//! Extended is a **candidate** venue: kept in registry/config but not started as core.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use core_domain::IngestSeq;
use instrument_registry::InstrumentRegistry;
use market_data::{
    canonical_book_hash, encode_semantic_decision, evidence_hash, spawn_book_actor, AssignedMeta,
    AuditAccumulatorConfig, AuditChannelMessage, AuditEnqueueError, AuditProducer,
    AuditWindowAccumulator, BookActorConfig, BookActorHandle, EventSourceMeta, FeedKey,
    IngressCoordinator, MatchKind, MatchOutcome, RawInput, SemanticTrustDecision,
    SemanticTrustDecisionKind, ShadowMatcher, ShadowObservation, RAW_ENVELOPE_SCHEMA,
    SEMANTIC_TRUST_SCHEMA, SEMANTIC_TRUST_STREAM,
};
use reference_fx::{ReferenceFxAdapter, ReferenceFxConfig};
use storage::{paths, ShadowMatchRow, TransportAuditStore};
use tokio::sync::{mpsc, oneshot};
use tracing::{info, warn};
use venue_api::{
    BookWireMsg, ConnectionRole, MarketDataAdapter, MultiplexBookRequest, SequenceCursor,
    SequenceMode, TransportEventKind, TransportObservation, VenueInstrumentId, VenueInstrumentMeta,
};

use crate::instrument_identity::CanonicalInstrumentAliases;
use crate::live_fx::LiveKrakenFx;

/// M0 forced core venues (PROMPT / V7).
pub const CORE_VENUE_CODES: [&str; 3] = ["hyperliquid_xyz", "lighter_standard", "grvt"];

/// Candidate venue — adapter/config/discovery retained; not a core pair leg.
pub const CANDIDATE_VENUE_CODES: [&str; 1] = ["extended_direct"];

/// M0 core pairs (order-normalized at PairId construction).
pub const CORE_PAIRS: [(&str, &str); 3] = [
    ("hyperliquid_xyz", "lighter_standard"),
    ("hyperliquid_xyz", "grvt"),
    ("grvt", "lighter_standard"),
];

/// M0 ticker set used for public subscriptions.
pub const M0_TICKERS: [&str; 6] = ["NVDA", "TSLA", "CRCL", "HOOD", "MU", "SNDK"];

type ContinuityFn =
    Arc<dyn Fn(&SequenceCursor, &SequenceCursor) -> venue_api::Continuity + Send + Sync>;

// ---------------------------------------------------------------------------
// Module layout (T7 split of the former 6.4k-line monolith; pure moves).
// Submodules inherit this import block via `use super::*;`, and the glob
// re-exports below keep every public item at its original
// `app_monitor::public_path::X` path.
// ---------------------------------------------------------------------------

mod clock_quality;
mod config;
mod dispatch;
mod freshness;
mod observation;
mod runtime;
mod shadow_hub;
mod shutdown;
mod startup;
mod trust;
mod wire;

pub use self::clock_quality::*;
pub use self::config::*;
use self::dispatch::*;
pub use self::freshness::*;
use self::observation::*;
pub use self::runtime::*;
pub use self::shadow_hub::*;
pub use self::shutdown::*;
pub use self::startup::*;
pub use self::trust::*;
pub use self::wire::*;

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
fn test_live_fx(fatal: Arc<PublicFatalState>) -> LiveKrakenFx {
    test_live_fx_with_shutdown_flag(fatal, None)
}

#[cfg(test)]
fn test_live_fx_with_shutdown_flag(
    fatal: Arc<PublicFatalState>,
    shutdown_observed: Option<Arc<AtomicBool>>,
) -> LiveKrakenFx {
    let sink: Arc<dyn Fn(String) + Send + Sync> = Arc::new(move |diagnostic| {
        fatal.fail(diagnostic);
    });
    LiveKrakenFx::spawn_cooperative_test(
        reference_fx::KrakenLiveConfig::default(),
        sink,
        shutdown_observed,
    )
    .expect("spawn test Kraken FX")
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod freshness_review_tests;

#[cfg(test)]
mod audit_clock_tests;
