//! Shared transport telemetry and socket-receipt types (V8).
//!
//! ## Socket stamp contract
//!
//! [`SocketReceiveStamp`] must be captured **immediately after** a socket
//! `read.next()` (or equivalent) yields a frame, and **before** any JSON/binary
//! parse, schema decode, or enqueue onto adapter/application queues.
//!
//! In-process stage ordering uses **monotonic** times only:
//! `socket_receive.monotonic_ns <= parse_done_monotonic_ns <= ingress_publish_mono`.
//! Wall-clock UTC must never order in-process stages (NTP skew is possible).

use serde::{Deserialize, Serialize};

use crate::SequenceCursor;

/// Primary production feed vs independent shadow comparison feed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConnectionRole {
    Primary,
    Shadow,
}

/// Kind of transport-layer observation for durable audit (Task 3).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TransportEventKind {
    ConnectStarted,
    Connected,
    SubscribeSent,
    SubscribeAck,
    DataFrameReceived,
    ApplicationPingSent,
    ApplicationPongReceived,
    ProtocolPingReceived,
    ProtocolPongReceived,
    ProtocolPongSent,
    SequenceGap,
    Duplicate,
    ReconnectScheduled,
    Disconnected,
    ParseRejected,
    QueueBlocked,
}

/// Dual-clock stamp taken at socket frame receipt (pre-parse).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SocketReceiveStamp {
    /// Wall UTC nanoseconds at socket receipt (diagnostic / skew only).
    pub wall_utc_ns: i128,
    /// Run-relative monotonic nanoseconds at socket receipt (ordering authority).
    pub monotonic_ns: u128,
}

impl SocketReceiveStamp {
    /// Capture a socket-receive stamp.
    ///
    /// **Contract:** call immediately after `read.next()` yields, before JSON
    /// parse, decode, or adapter queue enqueue.
    pub fn capture(wall_utc_ns: i128, monotonic_ns: u128) -> Self {
        Self {
            wall_utc_ns,
            monotonic_ns,
        }
    }
}

/// One transport observation (control or data path) for audit/telemetry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransportObservation {
    pub venue_code: String,
    pub instrument: Option<String>,
    pub connection_id: String,
    pub role: ConnectionRole,
    pub generation: u64,
    pub kind: TransportEventKind,
    pub source_event_time_ns: Option<i128>,
    pub cursor: Option<SequenceCursor>,
    pub receive: Option<SocketReceiveStamp>,
    pub parse_done_monotonic_ns: Option<u128>,
    pub raw_len: Option<u64>,
    pub raw_blake3: Option<[u8; 32]>,
    pub detail_code: Option<String>,
}

/// Optional socket-path evidence attached to book/status messages.
///
/// Populated by adapters when the stamp-at-read path is wired (Task 4).
/// Absent (`None` / default) on legacy or synthetic messages.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BookTransportMeta {
    /// Stamp taken immediately after socket `read.next()`, before parse/queues.
    pub socket_receive: Option<SocketReceiveStamp>,
    /// Monotonic ns when parse/decode completed (after stamp, before ingress).
    pub parse_done_monotonic_ns: Option<u128>,
    /// Connection generation active when the frame was received.
    pub generation: Option<u64>,
    /// BLAKE3 of the raw wire frame bytes (pre-parse).
    pub raw_blake3: Option<[u8; 32]>,
}

/// Validate in-process monotonic stage order.
///
/// Present stages must satisfy:
/// `socket_receive_mono <= parse_done_mono <= ingress_publish_mono`.
/// Missing intermediate stages are skipped (only present pairs are checked).
/// Wall time is intentionally ignored.
pub fn validate_transport_mono_order(
    socket_receive_mono: Option<u128>,
    parse_done_mono: Option<u128>,
    ingress_publish_mono: u128,
) -> Result<(), TransportOrderError> {
    if let (Some(s), Some(p)) = (socket_receive_mono, parse_done_mono) {
        if s > p {
            return Err(TransportOrderError {
                socket_receive_mono,
                parse_done_mono,
                ingress_publish_mono,
            });
        }
    }
    if let Some(s) = socket_receive_mono {
        if s > ingress_publish_mono {
            return Err(TransportOrderError {
                socket_receive_mono,
                parse_done_mono,
                ingress_publish_mono,
            });
        }
    }
    if let Some(p) = parse_done_mono {
        if p > ingress_publish_mono {
            return Err(TransportOrderError {
                socket_receive_mono,
                parse_done_mono,
                ingress_publish_mono,
            });
        }
    }
    Ok(())
}

/// Monotonic stage-order violation (fail closed).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TransportOrderError {
    pub socket_receive_mono: Option<u128>,
    pub parse_done_mono: Option<u128>,
    pub ingress_publish_mono: u128,
}

impl std::fmt::Display for TransportOrderError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "transport mono order violated: socket={:?} parse={:?} ingress={}",
            self.socket_receive_mono, self.parse_done_mono, self.ingress_publish_mono
        )
    }
}

impl std::error::Error for TransportOrderError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn socket_stamp_capture_is_exact() {
        let s = SocketReceiveStamp::capture(1_700_000_000_000_000_000, 42);
        assert_eq!(s.wall_utc_ns, 1_700_000_000_000_000_000);
        assert_eq!(s.monotonic_ns, 42);
    }

    #[test]
    fn mono_order_accepts_nondecreasing_chain() {
        assert!(validate_transport_mono_order(Some(10), Some(20), 30).is_ok());
        assert!(validate_transport_mono_order(Some(10), Some(10), 10).is_ok());
        assert!(validate_transport_mono_order(None, Some(5), 9).is_ok());
        assert!(validate_transport_mono_order(Some(5), None, 9).is_ok());
        assert!(validate_transport_mono_order(None, None, 1).is_ok());
    }

    #[test]
    fn mono_order_rejects_inversions() {
        assert!(validate_transport_mono_order(Some(30), Some(20), 40).is_err());
        assert!(validate_transport_mono_order(Some(50), Some(60), 40).is_err());
        assert!(validate_transport_mono_order(None, Some(50), 40).is_err());
    }

    #[test]
    fn transport_observation_roundtrips_fields() {
        let obs = TransportObservation {
            venue_code: "hyperliquid_xyz".into(),
            instrument: Some("xyz:NVDA".into()),
            connection_id: "conn-1".into(),
            role: ConnectionRole::Primary,
            generation: 3,
            kind: TransportEventKind::DataFrameReceived,
            source_event_time_ns: Some(99),
            cursor: Some(SequenceCursor::FullSnapshotNoSequence),
            receive: Some(SocketReceiveStamp::capture(11, 22)),
            parse_done_monotonic_ns: Some(33),
            raw_len: Some(4),
            raw_blake3: Some([7u8; 32]),
            detail_code: None,
        };
        assert_eq!(obs.generation, 3);
        assert_eq!(obs.receive.unwrap().monotonic_ns, 22);
        assert_eq!(obs.kind, TransportEventKind::DataFrameReceived);
    }
}
