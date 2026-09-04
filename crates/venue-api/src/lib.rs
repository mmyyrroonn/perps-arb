//! Venue market-data API: adapters, sequence cursors, capabilities, health, telemetry.
//!
//! Concrete venue crates implement `MarketDataAdapter` + `SequenceContinuity`
//! and advertise `VenueCapabilities`. Book mutation lives in `market-data`.

pub mod adapter;
pub mod capabilities;
pub mod health;
pub mod sequence;
pub mod telemetry;

pub use adapter::{
    AdapterError, AdapterResult, BookAction, BookMsgRx, BookMsgTx, BookWireMsg, ClockHint,
    DeltaMsg, FanoutUnavailable, MarketDataAdapter, MarketStatusMsg, MultiplexBookRequest,
    MultiplexSessionHandle, SnapshotMsg, StatusRx, StatusTx, VenueInstrumentId,
    VenueInstrumentMeta,
};
pub use capabilities::VenueCapabilities;
pub use health::{BookHealth, VenueAdapterHealth};
pub use sequence::{
    delta_not_after_snapshot, Continuity, FullSnapshotContinuity, PreviousCurrentContinuity,
    RangeSequenceContinuity, SequenceContinuity, SequenceCursor, SequenceMode,
    SingleSequenceContinuity,
};
pub use telemetry::{
    validate_transport_mono_order, BookTransportMeta, ConnectionRole, SocketReceiveStamp,
    TransportEventKind, TransportObservation, TransportOrderError,
};
