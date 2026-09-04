//! Ingress coordinator + as-of join harness (Task 6).

use core_domain::IngestSeq;
use market_data::{
    asof::AsOfKeyedStore,
    ingress::{ActivationRawInput, IngressCoordinator, IngressError, RawInput},
};

#[test]
fn as_of_join_cannot_see_future_seq() {
    // book@1 and book@3 present; decision@2 must only see ≤2 (book@1).
    let mut store = AsOfKeyedStore::new();
    store.insert("book", IngestSeq(1), "v1");
    store.insert("book", IngestSeq(3), "v3");

    assert_eq!(store.get_as_of(&"book", IngestSeq(2)), Some(&"v1"));
    assert_eq!(store.get_as_of(&"book", IngestSeq(1)), Some(&"v1"));
    assert_eq!(store.get_as_of(&"book", IngestSeq(3)), Some(&"v3"));
    assert_eq!(store.get_as_of(&"book", IngestSeq(0)), None);

    // Never leaks a future version when decision is between versions.
    let seen = store.get_as_of(&"book", IngestSeq(2)).copied();
    assert_ne!(seen, Some("v3"));
}

#[test]
fn retention_keeps_newest_versions_per_key_without_touching_quiet_keys() {
    let mut store = AsOfKeyedStore::new();
    store.insert("hot", IngestSeq(1), "v1");
    store.insert("hot", IngestSeq(2), "v2");
    store.insert("hot", IngestSeq(3), "v3");
    store.insert("hot", IngestSeq(4), "v4");
    store.insert("quiet", IngestSeq(1), "quiet-v1");

    store.retain_latest_per_key(2);

    assert_eq!(store.retained_version_count(&"hot"), 2);
    assert_eq!(store.get_as_of(&"hot", IngestSeq(2)), None);
    assert_eq!(store.get_as_of(&"hot", IngestSeq(3)), Some(&"v3"));
    assert_eq!(store.get_as_of(&"hot", IngestSeq(4)), Some(&"v4"));
    assert_eq!(store.get_as_of(&"hot", IngestSeq(99)), Some(&"v4"));
    assert_eq!(store.retained_version_count(&"quiet"), 1);
    assert_eq!(store.get_as_of(&"quiet", IngestSeq(99)), Some(&"quiet-v1"));
}

#[test]
#[should_panic(expected = "as-of retention must keep at least one version per key")]
fn zero_retention_fails_fast() {
    let mut store: AsOfKeyedStore<&str, &str> = AsOfKeyedStore::new();
    store.retain_latest_per_key(0);
}

#[tokio::test]
async fn activation_duplicate_request_id_returns_same_seq() {
    let dir = tempfile::tempdir().unwrap();
    let coord = IngressCoordinator::open(dir.path()).unwrap();

    let req = ActivationRawInput {
        request_id: b"act-req-1".to_vec(),
        schema_version: 1,
        payload: b"cost-model-v1".to_vec(),
    };

    let meta1 = coord.ingest_activation(req.clone()).await.unwrap();
    let meta2 = coord.ingest_activation(req.clone()).await.unwrap();

    assert_eq!(meta1.ingest_seq, meta2.ingest_seq);
    assert_eq!(meta1.ingest_seq, IngestSeq(1));
    // Idempotent path must not append a second raw frame.
    assert_eq!(coord.last_valid_seq(), IngestSeq(1));
}

#[tokio::test]
async fn activation_same_id_different_payload_is_determinism_violation() {
    let dir = tempfile::tempdir().unwrap();
    let coord = IngressCoordinator::open(dir.path()).unwrap();

    let req1 = ActivationRawInput {
        request_id: b"act-req-2".to_vec(),
        schema_version: 1,
        payload: b"payload-a".to_vec(),
    };
    let meta = coord.ingest_activation(req1).await.unwrap();
    assert_eq!(meta.ingest_seq, IngestSeq(1));

    let req2 = ActivationRawInput {
        request_id: b"act-req-2".to_vec(),
        schema_version: 1,
        payload: b"payload-b-different".to_vec(),
    };
    let err = coord.ingest_activation(req2).await.unwrap_err();
    assert!(
        matches!(err, IngressError::DeterminismViolation),
        "expected DeterminismViolation, got {err:?}"
    );
    // Must not append on violation.
    assert_eq!(coord.last_valid_seq(), IngestSeq(1));
}

#[tokio::test]
async fn ingest_assigns_seq_and_fsyncs_before_publish() {
    let dir = tempfile::tempdir().unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let coord = IngressCoordinator::open(dir.path())
        .unwrap()
        .with_subscriber(move |meta, payload| {
            let _ = tx.send((meta.ingest_seq, payload.to_vec()));
        });

    let meta = coord
        .ingest(RawInput::new(2, b"book-tick".to_vec()))
        .await
        .unwrap();

    assert_eq!(meta.ingest_seq, IngestSeq(1));
    assert!(meta.receive_wall_time_utc_ns > 0);
    let _ = meta.receive_monotonic_ns; // run-relative monotonic present

    // Subscriber sees the event only after durable append (seq matches log).
    let (pub_seq, pub_payload) = rx.try_recv().expect("published after fsync");
    assert_eq!(pub_seq, IngestSeq(1));
    assert_eq!(pub_payload, b"book-tick");
    assert_eq!(coord.last_valid_seq(), IngestSeq(1));
}

#[tokio::test]
async fn durable_envelope_roundtrips_assigned_times_and_source() {
    use market_data::{decode_generic, EventSourceMeta};
    use storage::RawEventLog;

    let dir = tempfile::tempdir().unwrap();
    let clocks = std::sync::Arc::new(market_data::clock::FixedClocks::new(1_111, 2_222));
    let wall = clocks.clone() as std::sync::Arc<dyn market_data::clock::WallClock>;
    let mono = clocks.clone() as std::sync::Arc<dyn market_data::clock::MonotonicClock>;
    let coord = IngressCoordinator::open_with_clocks(dir.path(), wall, mono).unwrap();

    let source = EventSourceMeta {
        venue: "grvt".into(),
        instrument: "NVDA_USDT_Perp".into(),
        stream: "v1.book.d".into(),
        source_event_time_ns: Some(9_999),
        venue_cursor: "seq=7".into(),
        adapter_schema_version: 3,
        ..Default::default()
    };
    let mut input = RawInput::new(2, br#"{"b":1}"#.to_vec());
    input.source = source.clone();
    let meta = coord.ingest(input).await.unwrap();
    assert_eq!(meta.receive_wall_time_utc_ns, 1_111);
    assert_eq!(meta.receive_monotonic_ns, 2_222);

    // Drop coordinator to release writer lock, then scan via reader.
    drop(coord);
    let reader = RawEventLog::open_reader(dir.path()).unwrap();
    let rec = reader.scan_from(IngestSeq(1)).next().unwrap().unwrap();
    let env = decode_generic(&rec.payload).unwrap();
    assert_eq!(env.receive_wall_time_utc_ns, 1_111);
    assert_eq!(env.receive_monotonic_ns, 2_222);
    assert_eq!(env.source, source);
    assert_eq!(env.wire_payload, br#"{"b":1}"#);
}
