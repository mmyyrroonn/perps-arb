//! `MarketDataAdapter` trait and shared message types.

use async_trait::async_trait;
use core_domain::{BookSideLevel, IngestSeq, VenueId};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::mpsc;

use crate::capabilities::VenueCapabilities;
use crate::health::VenueAdapterHealth;
use crate::sequence::{SequenceCursor, SequenceMode};
use crate::telemetry::BookTransportMeta;

/// Opaque venue-native instrument identifier.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct VenueInstrumentId {
    pub venue_id: VenueId,
    pub native_symbol: String,
}

impl VenueInstrumentId {
    pub fn new(venue_id: VenueId, native_symbol: impl Into<String>) -> Self {
        Self {
            venue_id,
            native_symbol: native_symbol.into(),
        }
    }
}

/// Minimal instrument metadata returned by discovery.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VenueInstrumentMeta {
    pub id: VenueInstrumentId,
    pub base: String,
    pub quote: String,
    pub contract_multiplier: Decimal,
    pub tick_size: Decimal,
    pub lot_size: Decimal,
}

/// Clock alignment hint from the venue or adapter.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ClockHint {
    /// Server wall time in UTC nanoseconds.
    ServerWallUtcNs(i128),
    /// Offset estimate: local_wall - server_wall (ns).
    EstimatedOffsetNs(i128),
    Unknown,
}

/// Snapshot applied by the book actor (never written by network tasks directly).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotMsg {
    pub instrument: VenueInstrumentId,
    pub ingest_seq: IngestSeq,
    pub cursor: SequenceCursor,
    pub bids: Vec<BookSideLevel>,
    pub asks: Vec<BookSideLevel>,
    pub source_event_time_ns: Option<i128>,
    pub client_receive_time_ns: i128,
    pub schema_version: u16,
    /// Socket-path evidence (stamp-before-parse). Default empty until adapters wire Task 4.
    #[serde(default)]
    pub transport: BookTransportMeta,
}

/// Incremental book update (sequenced venues).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeltaMsg {
    pub instrument: VenueInstrumentId,
    pub ingest_seq: IngestSeq,
    pub cursor: SequenceCursor,
    /// Absolute level sets for the touched prices (qty 0 = delete).
    pub bids: Vec<BookSideLevel>,
    pub asks: Vec<BookSideLevel>,
    pub source_event_time_ns: Option<i128>,
    pub client_receive_time_ns: i128,
    pub schema_version: u16,
    /// Socket-path evidence (stamp-before-parse). Default empty until adapters wire Task 4.
    #[serde(default)]
    pub transport: BookTransportMeta,
}

/// Market status frame from the venue.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MarketStatusMsg {
    pub instrument: Option<VenueInstrumentId>,
    pub ingest_seq: IngestSeq,
    pub trading: bool,
    pub reason: Option<String>,
    pub client_receive_time_ns: i128,
    /// Socket-path evidence (stamp-before-parse). Default empty until adapters wire Task 4.
    #[serde(default)]
    pub transport: BookTransportMeta,
}

/// Messages the adapter may push into a book actor mailbox.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum BookWireMsg {
    Snapshot(SnapshotMsg),
    Delta(DeltaMsg),
}

/// Exact reason an all-or-none adapter fanout could not publish a book frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FanoutUnavailable {
    ZeroSubscribers,
    Full,
    Closed,
}

impl FanoutUnavailable {
    pub const fn audit_detail(self) -> &'static str {
        match self {
            Self::ZeroSubscribers => "fanout_zero_subscribers",
            Self::Full => "fanout_full",
            Self::Closed => "fanout_closed",
        }
    }
}

/// Result of applying a parsed book frame to adapter state and fanout.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BookAction {
    Publish,
    Drop,
    SequenceGap,
    FanoutUnavailable(FanoutUnavailable),
}

pub type BookMsgTx = mpsc::Sender<BookWireMsg>;
pub type BookMsgRx = mpsc::Receiver<BookWireMsg>;
pub type StatusTx = mpsc::Sender<MarketStatusMsg>;
pub type StatusRx = mpsc::Receiver<MarketStatusMsg>;

/// Adapter-layer errors (fail closed toward the actor).
#[derive(Debug, Error)]
pub enum AdapterError {
    #[error("transport: {0}")]
    Transport(String),

    #[error("protocol/schema: {0}")]
    Schema(String),

    #[error("unsupported: {0}")]
    Unsupported(&'static str),

    #[error("not found: {0}")]
    NotFound(String),

    #[error("timeout: {0}")]
    Timeout(String),

    #[error("internal: {0}")]
    Internal(String),
}

pub type AdapterResult<T> = Result<T, AdapterError>;

use crate::telemetry::ConnectionRole;
use std::collections::HashMap;

/// Multiplexed multi-instrument book subscription request.
///
/// Production opens **exactly two** sessions per core venue: one
/// [`ConnectionRole::Primary`] (feeds production books) and one
/// [`ConnectionRole::Shadow`] (comparison/audit only).
#[derive(Clone, Debug)]
pub struct MultiplexBookRequest {
    pub role: ConnectionRole,
    /// All instruments on this single WS session.
    pub instruments: Vec<VenueInstrumentId>,
}

/// Typed handle for one multiplexed Primary or Shadow session.
#[derive(Clone, Debug)]
pub struct MultiplexSessionHandle {
    pub role: ConnectionRole,
    pub connection_id: String,
    pub generation: u64,
    /// Number of instruments subscribed on the session at open.
    pub instrument_count: usize,
}

/// Public market-data port every venue must implement.
#[async_trait]
pub trait MarketDataAdapter: Send + Sync {
    async fn discover_instruments(&self) -> AdapterResult<Vec<VenueInstrumentMeta>>;

    async fn fetch_snapshot(&self, id: &VenueInstrumentId) -> AdapterResult<SnapshotMsg>;

    /// Per-instrument subscribe. Implementations multiplex onto a shared Primary
    /// session when continuous WS is enabled (V8: one socket per venue role).
    async fn subscribe_book(&self, id: &VenueInstrumentId, tx: BookMsgTx) -> AdapterResult<()>;

    /// Open one multiplexed session covering many instruments for a given role.
    ///
    /// Production calls this **exactly twice** per venue: Primary and Shadow.
    /// Default: unsupported — concrete adapters override.
    async fn subscribe_books_multiplex(
        &self,
        request: MultiplexBookRequest,
        channels: HashMap<String, BookMsgTx>,
    ) -> AdapterResult<MultiplexSessionHandle> {
        let _ = (request, channels);
        Err(AdapterError::Unsupported(
            "subscribe_books_multiplex not implemented for this adapter",
        ))
    }

    async fn subscribe_market_status(&self, tx: StatusTx) -> AdapterResult<()>;

    async fn server_time_or_clock_hint(&self) -> AdapterResult<ClockHint>;

    fn health(&self) -> VenueAdapterHealth;

    async fn reconnect_and_rebuild(&self, id: &VenueInstrumentId) -> AdapterResult<()>;

    fn capabilities(&self) -> VenueCapabilities;

    fn sequence_mode(&self) -> SequenceMode;
}
