//! Envelope v3 transport evidence + v2 compatibility (V8 Task 2).
//!
//! Covers:
//! - exact round-trip of socket wall/mono, parse_done, ingress assignment,
//!   source time, cursor, generation, raw hash, wire bytes
//! - v2 decode returns `None` for new optional evidence (not fabricated)
//! - mono order: socket ≤ parse ≤ ingress; wall never orders in-process stages
//! - stamp contract: SocketReceiveStamp is the pre-parse capture API

use core_domain::VenueId;
use core_domain::{stable_payload_hash, IngestSeq};
use market_data::{
    clock::{FixedClocks, MonotonicClock, WallClock},
    decode_generic, encode_generic, encode_generic_v2, encode_generic_v3,
    validate_stage_mono_order, EventSourceMeta, IngressCoordinator, RawInput, RAW_ENVELOPE_SCHEMA,
    RAW_ENVELOPE_SCHEMA_V2,
};
use std::sync::Arc;
use storage::RawEventLog;
use venue_api::sequence::SequenceCursor;
use venue_api::{
    validate_transport_mono_order, BookTransportMeta, SnapshotMsg, SocketReceiveStamp,
    VenueInstrumentId,
};

#[test]
fn socket_stamp_capture_is_pre_parse_contract() {
    // Capture API is the sole constructor used at read.next() yield sites.
    // Contract is encoded in SocketReceiveStamp::capture docs and this test name.
    let stamp = SocketReceiveStamp::capture(1_111, 2_222);
    assert_eq!(stamp.wall_utc_ns, 1_111);
    assert_eq!(stamp.monotonic_ns, 2_222);
    // Book messages carry the stamp without implying parse has run.
    let meta = BookTransportMeta {
        socket_receive: Some(stamp),
        parse_done_monotonic_ns: None,
        generation: Some(1),
        raw_blake3: None,
    };
    assert!(meta.parse_done_monotonic_ns.is_none());
    assert!(meta.socket_receive.is_some());
}

#[test]
fn exact_roundtrip_socket_parse_ingress_source_cursor_generation_hash_wire() {
    let wire = br#"{"channel":"l2Book","coin":"NVDA"}"#;
    let raw_hash = stable_payload_hash(wire);
    let socket = SocketReceiveStamp::capture(
        1_700_000_000_000_000_100, // wall (diagnostic)
        100,                       // mono stage 1
    );
    let parse_done_mono = 200u128;
    let ingress_wall = 1_700_000_000_000_000_300_i128;
    let ingress_mono = 300u128;
    let source = EventSourceMeta {
        venue: "hyperliquid_xyz".into(),
        instrument: "xyz:NVDA".into(),
        stream: "l2Book".into(),
        source_event_time_ns: Some(1_699_999_999_000_000_000),
        venue_cursor: "full_snapshot".into(),
        adapter_schema_version: 1,
        socket_receive: Some(socket),
        parse_done_monotonic_ns: Some(parse_done_mono),
        generation: Some(7),
        raw_blake3: Some(raw_hash),
    };

    let enc = encode_generic_v3(ingress_wall, ingress_mono, &source, wire).unwrap();
    let dec = decode_generic(&enc).unwrap();

    // Ingress assignment
    assert_eq!(dec.receive_wall_time_utc_ns, ingress_wall);
    assert_eq!(dec.receive_monotonic_ns, ingress_mono);

    // Socket wall/mono
    let got_socket = dec.source.socket_receive.expect("socket stamp");
    assert_eq!(got_socket.wall_utc_ns, socket.wall_utc_ns);
    assert_eq!(got_socket.monotonic_ns, socket.monotonic_ns);

    // Parse completion
    assert_eq!(dec.source.parse_done_monotonic_ns, Some(parse_done_mono));

    // Source time, cursor, generation, raw hash, wire
    assert_eq!(
        dec.source.source_event_time_ns,
        Some(1_699_999_999_000_000_000)
    );
    assert_eq!(dec.source.venue_cursor, "full_snapshot");
    assert_eq!(dec.source.generation, Some(7));
    assert_eq!(dec.source.raw_blake3, Some(raw_hash));
    assert_eq!(dec.wire_payload, wire);
    assert_eq!(dec.source.venue, "hyperliquid_xyz");
    assert_eq!(dec.source.instrument, "xyz:NVDA");
    assert_eq!(dec.source.stream, "l2Book");
    assert_eq!(dec.source.adapter_schema_version, 1);

    // Mono order holds on recovered values
    assert!(got_socket.monotonic_ns <= parse_done_mono && parse_done_mono <= ingress_mono);
}

#[test]
fn v2_decode_returns_none_for_optional_evidence_not_fabricated() {
    let source = EventSourceMeta {
        venue: "grvt".into(),
        instrument: "NVDA_USDT_Perp".into(),
        stream: "v1.book.d".into(),
        source_event_time_ns: Some(42),
        venue_cursor: "seq=9".into(),
        adapter_schema_version: 3,
        // Intentionally populated on the in-memory source; v2 encoder must not
        // persist them, and decoder must not invent zeros.
        socket_receive: Some(SocketReceiveStamp::capture(99, 88)),
        parse_done_monotonic_ns: Some(77),
        generation: Some(66),
        raw_blake3: Some([1u8; 32]),
    };
    let wire = br#"{"legacy":true}"#;
    let enc = encode_generic_v2(1_000, 2_000, &source, wire);
    assert_eq!(RAW_ENVELOPE_SCHEMA_V2, 2);

    let dec = decode_generic(&enc).unwrap();
    assert_eq!(dec.receive_wall_time_utc_ns, 1_000);
    assert_eq!(dec.receive_monotonic_ns, 2_000);
    assert_eq!(dec.source.source_event_time_ns, Some(42));
    assert_eq!(dec.source.venue_cursor, "seq=9");
    assert_eq!(dec.wire_payload, wire);

    // Critical: optional evidence is None, not Some(0) / fabricated.
    assert_eq!(dec.source.socket_receive, None);
    assert_eq!(dec.source.parse_done_monotonic_ns, None);
    assert_eq!(dec.source.generation, None);
    assert_eq!(dec.source.raw_blake3, None);
}

#[test]
fn mono_orders_in_process_stages_wall_does_not() {
    // Valid mono chain.
    assert!(validate_transport_mono_order(Some(10), Some(20), 30).is_ok());
    assert!(validate_stage_mono_order(
        &EventSourceMeta {
            socket_receive: Some(SocketReceiveStamp::capture(9_999_999, 10)),
            parse_done_monotonic_ns: Some(20),
            ..Default::default()
        },
        30
    )
    .is_ok());

    // Inverted mono is rejected.
    assert!(validate_transport_mono_order(Some(50), Some(20), 30).is_err());
    assert!(encode_generic_v3(
        1,
        30,
        &EventSourceMeta {
            socket_receive: Some(SocketReceiveStamp::capture(1, 50)),
            parse_done_monotonic_ns: Some(20),
            ..Default::default()
        },
        b"x"
    )
    .is_err());

    // Wall inversion must NOT fail: socket wall >> ingress wall (NTP skew) while mono is ordered.
    let skew_source = EventSourceMeta {
        socket_receive: Some(SocketReceiveStamp::capture(
            9_000_000_000_000, // far in the "future" vs ingress wall
            100,
        )),
        parse_done_monotonic_ns: Some(200),
        generation: Some(1),
        raw_blake3: Some([2u8; 32]),
        ..Default::default()
    };
    let ingress_wall = 1_i128; // earlier wall than socket
    let ingress_mono = 300u128;
    let enc = encode_generic_v3(ingress_wall, ingress_mono, &skew_source, b"ok").unwrap();
    let dec = decode_generic(&enc).unwrap();
    assert_eq!(dec.receive_wall_time_utc_ns, ingress_wall);
    assert!(dec.source.socket_receive.unwrap().wall_utc_ns > dec.receive_wall_time_utc_ns);
    assert!(dec.source.socket_receive.unwrap().monotonic_ns < dec.receive_monotonic_ns);
}

#[tokio::test]
async fn ingress_assigns_publish_times_and_persists_transport_evidence() {
    let wire = br#"{"b":[1],"a":[2]}"#;
    let raw_hash = stable_payload_hash(wire);
    let clocks = Arc::new(FixedClocks::new(5_555, 9_000));
    let wall = clocks.clone() as Arc<dyn WallClock>;
    let mono = clocks.clone() as Arc<dyn MonotonicClock>;
    let dir = tempfile::tempdir().unwrap();
    let coord = IngressCoordinator::open_with_clocks(dir.path(), wall, mono).unwrap();

    let source = EventSourceMeta {
        venue: "lighter_standard".into(),
        instrument: "NVDA".into(),
        stream: "order_book".into(),
        source_event_time_ns: Some(4_444),
        venue_cursor: "nonce:10:11".into(),
        adapter_schema_version: 2,
        socket_receive: Some(SocketReceiveStamp::capture(5_000, 8_000)),
        parse_done_monotonic_ns: Some(8_500),
        generation: Some(3),
        raw_blake3: Some(raw_hash),
    };
    let mut input = RawInput::new(RAW_ENVELOPE_SCHEMA, wire.to_vec());
    input.source = source.clone();

    let meta = coord.ingest(input).await.unwrap();
    assert_eq!(meta.ingest_seq, IngestSeq(1));
    assert_eq!(meta.receive_wall_time_utc_ns, 5_555);
    assert_eq!(meta.receive_monotonic_ns, 9_000);
    // Mono order: socket <= parse <= ingress (values from source stamps + assignment).
    let socket_m = source.socket_receive.map(|s| s.monotonic_ns).unwrap_or(0);
    let parse_m = source.parse_done_monotonic_ns.unwrap_or(0);
    let ingress_m = meta.receive_monotonic_ns;
    assert!(socket_m <= parse_m && parse_m <= ingress_m);

    drop(coord);
    let reader = RawEventLog::open_reader(dir.path()).unwrap();
    let rec = reader.scan_from(IngestSeq(1)).next().unwrap().unwrap();
    assert!(rec.schema_version >= RAW_ENVELOPE_SCHEMA);
    let env = decode_generic(&rec.payload).unwrap();

    assert_eq!(env.receive_wall_time_utc_ns, 5_555);
    assert_eq!(env.receive_monotonic_ns, 9_000);
    assert_eq!(env.source.socket_receive, source.socket_receive);
    assert_eq!(env.source.parse_done_monotonic_ns, Some(8_500));
    assert_eq!(env.source.generation, Some(3));
    assert_eq!(env.source.raw_blake3, Some(raw_hash));
    assert_eq!(env.source.source_event_time_ns, Some(4_444));
    assert_eq!(env.source.venue_cursor, "nonce:10:11");
    assert_eq!(env.wire_payload, wire);
}

#[tokio::test]
async fn ingress_rejects_inverted_transport_mono() {
    let clocks = Arc::new(FixedClocks::new(1, 100));
    let dir = tempfile::tempdir().unwrap();
    let coord = IngressCoordinator::open_with_clocks(
        dir.path(),
        clocks.clone() as Arc<dyn WallClock>,
        clocks.clone() as Arc<dyn MonotonicClock>,
    )
    .unwrap();

    let mut input = RawInput::new(0, b"{}");
    input.source = EventSourceMeta {
        socket_receive: Some(SocketReceiveStamp::capture(1, 500)), // after ingress mono 100
        parse_done_monotonic_ns: Some(50),
        ..Default::default()
    };
    let err = coord.ingest(input).await.unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("transport") || msg.contains("mono") || msg.contains("order"),
        "unexpected error: {msg}"
    );
}

#[test]
fn snapshot_msg_carries_book_transport_meta() {
    let stamp = SocketReceiveStamp::capture(10, 20);
    let msg = SnapshotMsg {
        instrument: VenueInstrumentId::new(VenueId::from_static("hyperliquid_xyz"), "xyz:NVDA"),
        ingest_seq: IngestSeq::ZERO,
        cursor: SequenceCursor::FullSnapshotNoSequence,
        bids: vec![],
        asks: vec![],
        source_event_time_ns: Some(1),
        client_receive_time_ns: 10,
        schema_version: 1,
        transport: BookTransportMeta {
            socket_receive: Some(stamp),
            parse_done_monotonic_ns: Some(25),
            generation: Some(2),
            raw_blake3: Some(stable_payload_hash(b"raw")),
        },
    };
    assert_eq!(msg.transport.socket_receive.unwrap().monotonic_ns, 20);
    assert_eq!(msg.transport.parse_done_monotonic_ns, Some(25));
    assert_eq!(msg.transport.generation, Some(2));
}

#[test]
fn encode_generic_default_is_v3_schema_constant() {
    assert_eq!(RAW_ENVELOPE_SCHEMA, 3);
    let enc = encode_generic(1, 2, &EventSourceMeta::default(), b"x");
    let dec = decode_generic(&enc).unwrap();
    assert_eq!(dec.wire_payload, b"x");
    assert!(dec.source.socket_receive.is_none());
}
