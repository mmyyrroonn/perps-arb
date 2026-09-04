//! Versioned durable raw envelope (V8 envelope v3 + v2 compatibility).
//!
//! After fsync, every generic frame must recover:
//! event kind, source identity, ingress-assigned UTC wall + run monotonic,
//! source event time, venue cursor/generation, adapter schema, optional
//! socket-path transport evidence, and wire payload.
//!
//! ## Schema
//!
//! - **v2** (`RAW_ENVELOPE_SCHEMA_V2 = 2`): ingress wall/mono + source + wire.
//!   New transport evidence fields decode as `None` (never fabricated).
//! - **v3** (`RAW_ENVELOPE_SCHEMA = 3`): v2 fields + optional socket stamp,
//!   parse-done mono, generation, raw BLAKE3, then wire bytes.
//!
//! ## Stage clocks
//!
//! In-process ordering uses monotonic times only:
//! `socket_receive_mono <= parse_done_mono <= ingress_publish_mono`.
//! Wall time must not order in-process stages.

use venue_api::{validate_transport_mono_order, SocketReceiveStamp, TransportOrderError};

/// Kind byte for generic frames in the raw log payload envelope.
pub const KIND_GENERIC: u8 = 0x01;
/// Kind byte for activation frames.
pub const KIND_ACTIVATION: u8 = 0xA1;

/// Historical V7 envelope schema (ingress times + source meta, no socket evidence).
pub const RAW_ENVELOPE_SCHEMA_V2: u16 = 2;
/// Current market-data raw payload envelope schema (v3 transport evidence).
pub const RAW_ENVELOPE_SCHEMA: u16 = 3;

/// Magic marker after the v2 header identifying a v3 evidence section.
const V3_EVIDENCE_MAGIC: &[u8; 4] = b"EV3\0";

/// Source identity and adapter metadata carried with an unassigned external event.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EventSourceMeta {
    pub venue: String,
    pub instrument: String,
    pub stream: String,
    pub source_event_time_ns: Option<i128>,
    /// Opaque venue cursor / generation token (UTF-8 for M0).
    pub venue_cursor: String,
    pub adapter_schema_version: u16,
    /// Socket receipt stamp (pre-parse). `None` for v2 / unstamped inputs.
    pub socket_receive: Option<SocketReceiveStamp>,
    /// Monotonic ns when parse completed. `None` for v2 / unstamped inputs.
    pub parse_done_monotonic_ns: Option<u128>,
    /// Connection generation at receive. `None` for v2 / unstamped inputs.
    pub generation: Option<u64>,
    /// BLAKE3 of raw wire frame. `None` for v2 / unstamped inputs.
    pub raw_blake3: Option<[u8; 32]>,
}

/// Fully durable generic envelope (assigned times + wire + optional transport evidence).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DurableGenericEnvelope {
    /// Ingress-assigned publish wall time (UTC ns). Not socket receive.
    pub receive_wall_time_utc_ns: i128,
    /// Ingress-assigned publish monotonic ns. Not socket receive.
    pub receive_monotonic_ns: u128,
    pub source: EventSourceMeta,
    pub wire_payload: Vec<u8>,
}

/// Activation envelope body (request_id + payload); times stored in outer assigned fields.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DurableActivationEnvelope {
    pub receive_wall_time_utc_ns: i128,
    pub receive_monotonic_ns: u128,
    pub request_id: Vec<u8>,
    pub payload: Vec<u8>,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum EnvelopeError {
    #[error("empty envelope")]
    Empty,
    #[error("unknown kind {0:#x}")]
    UnknownKind(u8),
    #[error("truncated envelope: {0}")]
    Truncated(&'static str),
    #[error("invalid length field: {0}")]
    InvalidLength(&'static str),
    #[error("transport mono order violated")]
    TransportMonoOrder,
}

impl From<TransportOrderError> for EnvelopeError {
    fn from(_: TransportOrderError) -> Self {
        EnvelopeError::TransportMonoOrder
    }
}

pub type EnvelopeResult<T> = Result<T, EnvelopeError>;

/// Validate socket ≤ parse ≤ ingress publish on monotonic clocks only.
pub fn validate_stage_mono_order(
    source: &EventSourceMeta,
    ingress_publish_mono: u128,
) -> EnvelopeResult<()> {
    let socket_mono = source.socket_receive.map(|s| s.monotonic_ns);
    validate_transport_mono_order(
        socket_mono,
        source.parse_done_monotonic_ns,
        ingress_publish_mono,
    )
    .map_err(EnvelopeError::from)
}

/// Encode a generic durable envelope v3 (kind + assigned clocks + source + evidence + wire).
///
/// When transport evidence fields on `source` are `None`, flags are written as absent
/// (still v3 framing so schema 3 is self-describing).
///
/// Fails closed if present monotonic stage times are out of order.
pub fn encode_generic(
    wall_ns: i128,
    mono_ns: u128,
    source: &EventSourceMeta,
    wire: &[u8],
) -> Vec<u8> {
    encode_generic_v3(wall_ns, mono_ns, source, wire)
        .expect("encode_generic: transport mono order must be valid")
}

/// Fallible v3 encode (validates mono stage order).
pub fn encode_generic_v3(
    wall_ns: i128,
    mono_ns: u128,
    source: &EventSourceMeta,
    wire: &[u8],
) -> EnvelopeResult<Vec<u8>> {
    validate_stage_mono_order(source, mono_ns)?;
    let mut out = Vec::with_capacity(
        1 + 16
            + 16
            + 1
            + 16
            + 2
            + source.venue.len()
            + 2
            + source.instrument.len()
            + 2
            + source.stream.len()
            + 2
            + source.venue_cursor.len()
            + 2
            + 4
            + 1
            + 32
            + 1
            + 16
            + 1
            + 8
            + 1
            + 32
            + wire.len(),
    );
    push_v2_header(&mut out, wall_ns, mono_ns, source);
    out.extend_from_slice(V3_EVIDENCE_MAGIC);
    match source.socket_receive {
        Some(s) => {
            out.push(1);
            out.extend_from_slice(&s.wall_utc_ns.to_le_bytes());
            out.extend_from_slice(&s.monotonic_ns.to_le_bytes());
        }
        None => out.push(0),
    }
    match source.parse_done_monotonic_ns {
        Some(t) => {
            out.push(1);
            out.extend_from_slice(&t.to_le_bytes());
        }
        None => out.push(0),
    }
    match source.generation {
        Some(g) => {
            out.push(1);
            out.extend_from_slice(&g.to_le_bytes());
        }
        None => out.push(0),
    }
    match source.raw_blake3 {
        Some(h) => {
            out.push(1);
            out.extend_from_slice(&h);
        }
        None => out.push(0),
    }
    out.extend_from_slice(wire);
    Ok(out)
}

/// Encode a pure v2 envelope (no transport evidence section). Used for compatibility tests.
pub fn encode_generic_v2(
    wall_ns: i128,
    mono_ns: u128,
    source: &EventSourceMeta,
    wire: &[u8],
) -> Vec<u8> {
    let mut out = Vec::with_capacity(
        1 + 16
            + 16
            + 1
            + 16
            + 2
            + source.venue.len()
            + 2
            + source.instrument.len()
            + 2
            + source.stream.len()
            + 2
            + source.venue_cursor.len()
            + 2
            + wire.len(),
    );
    push_v2_header(&mut out, wall_ns, mono_ns, source);
    out.extend_from_slice(wire);
    out
}

fn push_v2_header(out: &mut Vec<u8>, wall_ns: i128, mono_ns: u128, source: &EventSourceMeta) {
    out.push(KIND_GENERIC);
    out.extend_from_slice(&wall_ns.to_le_bytes());
    out.extend_from_slice(&mono_ns.to_le_bytes());
    match source.source_event_time_ns {
        Some(t) => {
            out.push(1);
            out.extend_from_slice(&t.to_le_bytes());
        }
        None => {
            out.push(0);
        }
    }
    push_str_u16(out, &source.venue);
    push_str_u16(out, &source.instrument);
    push_str_u16(out, &source.stream);
    push_str_u16(out, &source.venue_cursor);
    out.extend_from_slice(&source.adapter_schema_version.to_le_bytes());
}

/// Decode a generic durable envelope (auto-detects v3 magic; else v2).
///
/// v2 frames return `None` for all new optional transport evidence fields
/// (socket stamp, parse_done, generation, raw_blake3) — never fabricated times.
pub fn decode_generic(envelope: &[u8]) -> EnvelopeResult<DurableGenericEnvelope> {
    if envelope.is_empty() {
        return Err(EnvelopeError::Empty);
    }
    if envelope[0] != KIND_GENERIC {
        return Err(EnvelopeError::UnknownKind(envelope[0]));
    }
    let mut i = 1usize;
    let wall = read_i128(envelope, &mut i)?;
    let mono = read_u128(envelope, &mut i)?;
    if i >= envelope.len() {
        return Err(EnvelopeError::Truncated("source_time flag"));
    }
    let has_src = envelope[i];
    i += 1;
    let source_event_time_ns = if has_src == 1 {
        Some(read_i128(envelope, &mut i)?)
    } else if has_src == 0 {
        None
    } else {
        return Err(EnvelopeError::InvalidLength("source_time flag"));
    };
    let venue = read_str_u16(envelope, &mut i)?;
    let instrument = read_str_u16(envelope, &mut i)?;
    let stream = read_str_u16(envelope, &mut i)?;
    let venue_cursor = read_str_u16(envelope, &mut i)?;
    if i + 2 > envelope.len() {
        return Err(EnvelopeError::Truncated("adapter_schema"));
    }
    let adapter_schema_version = u16::from_le_bytes([envelope[i], envelope[i + 1]]);
    i += 2;

    let (socket_receive, parse_done_monotonic_ns, generation, raw_blake3, wire_payload) =
        if envelope[i..].starts_with(V3_EVIDENCE_MAGIC) {
            i += V3_EVIDENCE_MAGIC.len();
            let socket_receive = read_optional_socket(envelope, &mut i)?;
            let parse_done_monotonic_ns = read_optional_u128(envelope, &mut i)?;
            let generation = read_optional_u64(envelope, &mut i)?;
            let raw_blake3 = read_optional_hash(envelope, &mut i)?;
            let wire_payload = envelope[i..].to_vec();
            (
                socket_receive,
                parse_done_monotonic_ns,
                generation,
                raw_blake3,
                wire_payload,
            )
        } else {
            // v2: remainder is wire; transport evidence is absent (not fabricated).
            (None, None, None, None, envelope[i..].to_vec())
        };

    Ok(DurableGenericEnvelope {
        receive_wall_time_utc_ns: wall,
        receive_monotonic_ns: mono,
        source: EventSourceMeta {
            venue,
            instrument,
            stream,
            source_event_time_ns,
            venue_cursor,
            adapter_schema_version,
            socket_receive,
            parse_done_monotonic_ns,
            generation,
            raw_blake3,
        },
        wire_payload,
    })
}

/// Encode activation frame with assigned clocks for restart recovery.
pub fn encode_activation(
    wall_ns: i128,
    mono_ns: u128,
    request_id: &[u8],
    payload: &[u8],
) -> Vec<u8> {
    let mut out = Vec::with_capacity(1 + 16 + 16 + 4 + request_id.len() + payload.len());
    out.push(KIND_ACTIVATION);
    out.extend_from_slice(&wall_ns.to_le_bytes());
    out.extend_from_slice(&mono_ns.to_le_bytes());
    out.extend_from_slice(&(request_id.len() as u32).to_le_bytes());
    out.extend_from_slice(request_id);
    out.extend_from_slice(payload);
    out
}

/// Decode activation envelope (V7 with clocks). Falls back to legacy V1 layout.
pub fn decode_activation(envelope: &[u8]) -> EnvelopeResult<DurableActivationEnvelope> {
    if envelope.is_empty() {
        return Err(EnvelopeError::Empty);
    }
    if envelope[0] != KIND_ACTIVATION {
        return Err(EnvelopeError::UnknownKind(envelope[0]));
    }
    // V7: kind | wall(16) | mono(16) | id_len(4) | id | payload
    // Legacy V1: kind | id_len(4) | id | payload  (id_len is small; wall as i128 would look huge)
    if envelope.len() >= 1 + 16 + 16 + 4 {
        if let Ok(v7) = decode_activation_v7(envelope) {
            return Ok(v7);
        }
    }
    decode_activation_legacy(envelope)
}

fn decode_activation_v7(envelope: &[u8]) -> EnvelopeResult<DurableActivationEnvelope> {
    let mut i = 1usize;
    let wall = read_i128(envelope, &mut i)?;
    let mono = read_u128(envelope, &mut i)?;
    if i + 4 > envelope.len() {
        return Err(EnvelopeError::Truncated("activation id_len"));
    }
    let id_len = u32::from_le_bytes(envelope[i..i + 4].try_into().unwrap()) as usize;
    i += 4;
    if id_len > 1_048_576 {
        return Err(EnvelopeError::InvalidLength("activation request_id"));
    }
    if i + id_len > envelope.len() {
        return Err(EnvelopeError::Truncated("activation request_id"));
    }
    let request_id = envelope[i..i + id_len].to_vec();
    i += id_len;
    let payload = envelope[i..].to_vec();
    Ok(DurableActivationEnvelope {
        receive_wall_time_utc_ns: wall,
        receive_monotonic_ns: mono,
        request_id,
        payload,
    })
}

fn decode_activation_legacy(envelope: &[u8]) -> EnvelopeResult<DurableActivationEnvelope> {
    if envelope.len() < 5 {
        return Err(EnvelopeError::Truncated("legacy activation header"));
    }
    let id_len = u32::from_le_bytes(envelope[1..5].try_into().unwrap()) as usize;
    if id_len > 1_048_576 {
        return Err(EnvelopeError::InvalidLength("legacy request_id"));
    }
    if envelope.len() < 5 + id_len {
        return Err(EnvelopeError::Truncated("legacy request_id"));
    }
    let request_id = envelope[5..5 + id_len].to_vec();
    let payload = envelope[5 + id_len..].to_vec();
    Ok(DurableActivationEnvelope {
        receive_wall_time_utc_ns: 0,
        receive_monotonic_ns: 0,
        request_id,
        payload,
    })
}

fn push_str_u16(out: &mut Vec<u8>, s: &str) {
    let b = s.as_bytes();
    out.extend_from_slice(&(b.len() as u16).to_le_bytes());
    out.extend_from_slice(b);
}

fn read_str_u16(buf: &[u8], i: &mut usize) -> EnvelopeResult<String> {
    if *i + 2 > buf.len() {
        return Err(EnvelopeError::Truncated("str len"));
    }
    let len = u16::from_le_bytes([buf[*i], buf[*i + 1]]) as usize;
    *i += 2;
    if *i + len > buf.len() {
        return Err(EnvelopeError::Truncated("str body"));
    }
    let s = std::str::from_utf8(&buf[*i..*i + len])
        .map_err(|_| EnvelopeError::InvalidLength("utf8"))?
        .to_string();
    *i += len;
    Ok(s)
}

fn read_i128(buf: &[u8], i: &mut usize) -> EnvelopeResult<i128> {
    if *i + 16 > buf.len() {
        return Err(EnvelopeError::Truncated("i128"));
    }
    let mut arr = [0u8; 16];
    arr.copy_from_slice(&buf[*i..*i + 16]);
    *i += 16;
    Ok(i128::from_le_bytes(arr))
}

fn read_u128(buf: &[u8], i: &mut usize) -> EnvelopeResult<u128> {
    if *i + 16 > buf.len() {
        return Err(EnvelopeError::Truncated("u128"));
    }
    let mut arr = [0u8; 16];
    arr.copy_from_slice(&buf[*i..*i + 16]);
    *i += 16;
    Ok(u128::from_le_bytes(arr))
}

fn read_u64(buf: &[u8], i: &mut usize) -> EnvelopeResult<u64> {
    if *i + 8 > buf.len() {
        return Err(EnvelopeError::Truncated("u64"));
    }
    let mut arr = [0u8; 8];
    arr.copy_from_slice(&buf[*i..*i + 8]);
    *i += 8;
    Ok(u64::from_le_bytes(arr))
}

fn read_optional_socket(buf: &[u8], i: &mut usize) -> EnvelopeResult<Option<SocketReceiveStamp>> {
    if *i >= buf.len() {
        return Err(EnvelopeError::Truncated("socket flag"));
    }
    let flag = buf[*i];
    *i += 1;
    match flag {
        0 => Ok(None),
        1 => {
            let wall = read_i128(buf, i)?;
            let mono = read_u128(buf, i)?;
            Ok(Some(SocketReceiveStamp::capture(wall, mono)))
        }
        _ => Err(EnvelopeError::InvalidLength("socket flag")),
    }
}

fn read_optional_u128(buf: &[u8], i: &mut usize) -> EnvelopeResult<Option<u128>> {
    if *i >= buf.len() {
        return Err(EnvelopeError::Truncated("optional u128 flag"));
    }
    let flag = buf[*i];
    *i += 1;
    match flag {
        0 => Ok(None),
        1 => Ok(Some(read_u128(buf, i)?)),
        _ => Err(EnvelopeError::InvalidLength("optional u128 flag")),
    }
}

fn read_optional_u64(buf: &[u8], i: &mut usize) -> EnvelopeResult<Option<u64>> {
    if *i >= buf.len() {
        return Err(EnvelopeError::Truncated("optional u64 flag"));
    }
    let flag = buf[*i];
    *i += 1;
    match flag {
        0 => Ok(None),
        1 => Ok(Some(read_u64(buf, i)?)),
        _ => Err(EnvelopeError::InvalidLength("optional u64 flag")),
    }
}

fn read_optional_hash(buf: &[u8], i: &mut usize) -> EnvelopeResult<Option<[u8; 32]>> {
    if *i >= buf.len() {
        return Err(EnvelopeError::Truncated("hash flag"));
    }
    let flag = buf[*i];
    *i += 1;
    match flag {
        0 => Ok(None),
        1 => {
            if *i + 32 > buf.len() {
                return Err(EnvelopeError::Truncated("raw_blake3"));
            }
            let mut h = [0u8; 32];
            h.copy_from_slice(&buf[*i..*i + 32]);
            *i += 32;
            Ok(Some(h))
        }
        _ => Err(EnvelopeError::InvalidLength("hash flag")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generic_roundtrip_with_source_and_times() {
        let source = EventSourceMeta {
            venue: "hyperliquid_xyz".into(),
            instrument: "xyz:NVDA".into(),
            stream: "l2Book".into(),
            source_event_time_ns: Some(1_700_000_000_000_000_000),
            venue_cursor: "gen=3".into(),
            adapter_schema_version: 1,
            ..Default::default()
        };
        let wire = br#"{"coin":"NVDA"}"#;
        let enc = encode_generic(99, 42, &source, wire);
        let dec = decode_generic(&enc).unwrap();
        assert_eq!(dec.receive_wall_time_utc_ns, 99);
        assert_eq!(dec.receive_monotonic_ns, 42);
        assert_eq!(dec.source, source);
        assert_eq!(dec.wire_payload, wire);
        // v3 with absent evidence still yields None, not zeros.
        assert!(dec.source.socket_receive.is_none());
        assert!(dec.source.parse_done_monotonic_ns.is_none());
        assert!(dec.source.generation.is_none());
        assert!(dec.source.raw_blake3.is_none());
    }

    #[test]
    fn activation_roundtrip_v7() {
        let enc = encode_activation(11, 22, b"req-1", b"body");
        let dec = decode_activation(&enc).unwrap();
        assert_eq!(dec.receive_wall_time_utc_ns, 11);
        assert_eq!(dec.receive_monotonic_ns, 22);
        assert_eq!(dec.request_id, b"req-1");
        assert_eq!(dec.payload, b"body");
    }

    #[test]
    fn v2_bytes_decode_without_fabricating_evidence() {
        let source = EventSourceMeta {
            venue: "grvt".into(),
            instrument: "NVDA".into(),
            stream: "book".into(),
            source_event_time_ns: Some(5),
            venue_cursor: "seq=1".into(),
            adapter_schema_version: 1,
            // Even if caller sets these, v2 encoder ignores evidence fields.
            socket_receive: Some(SocketReceiveStamp::capture(1, 2)),
            parse_done_monotonic_ns: Some(3),
            generation: Some(4),
            raw_blake3: Some([9u8; 32]),
        };
        let wire = b"wire-v2";
        let enc = encode_generic_v2(10, 20, &source, wire);
        let dec = decode_generic(&enc).unwrap();
        assert_eq!(dec.wire_payload, wire);
        assert!(dec.source.socket_receive.is_none());
        assert!(dec.source.parse_done_monotonic_ns.is_none());
        assert!(dec.source.generation.is_none());
        assert!(dec.source.raw_blake3.is_none());
        assert_eq!(dec.source.source_event_time_ns, Some(5));
    }
}
