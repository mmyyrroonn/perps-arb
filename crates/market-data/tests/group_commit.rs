//! Group-commit ingress semantics (review task T12): ordering, durability,
//! per-request validation, and publish-once guarantees under concurrency.

use std::sync::{Arc, Mutex};

use core_domain::IngestSeq;
use market_data::{AssignedMeta, EventSourceMeta, IngressCoordinator, RawInput};
use storage::RawEventLog;
use venue_api::SocketReceiveStamp;

fn input(tag: u8) -> RawInput {
    RawInput {
        schema_version: 3,
        payload: vec![tag; 32],
        source: EventSourceMeta {
            venue: "test".into(),
            instrument: "NVDA".into(),
            stream: "book_snapshot".into(),
            venue_cursor: format!("s:{tag}"),
            adapter_schema_version: 1,
            ..Default::default()
        },
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_ingests_are_ordered_durable_and_published_once() {
    let dir = tempfile::tempdir().unwrap();
    let observed: Arc<Mutex<Vec<(u64, u8)>>> = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&observed);
    let ingress = Arc::new(
        IngressCoordinator::open(dir.path())
            .unwrap()
            .with_subscriber(move |meta: AssignedMeta, payload: &[u8]| {
                sink.lock().unwrap().push((meta.ingest_seq.0, payload[0]));
            }),
    );

    const EVENTS: u64 = 64;
    let mut joins = Vec::new();
    for tag in 0..EVENTS {
        let ingress = Arc::clone(&ingress);
        joins.push(tokio::spawn(async move {
            ingress.ingest(input(tag as u8)).await.expect("ingest")
        }));
    }
    let mut seqs = Vec::new();
    for join in joins {
        seqs.push(join.await.unwrap().ingest_seq.0);
    }

    // Every caller got a unique, contiguous sequence.
    seqs.sort_unstable();
    assert_eq!(seqs, (1..=EVENTS).collect::<Vec<_>>());
    assert_eq!(ingress.last_valid_seq(), IngestSeq(EVENTS));

    // Subscribers observed each event exactly once, in sequence order.
    let published = observed.lock().unwrap().clone();
    assert_eq!(published.len(), EVENTS as usize);
    assert!(
        published.windows(2).all(|pair| pair[0].0 < pair[1].0),
        "publish order must follow assigned sequence order"
    );

    // Durable on disk: a fresh reader recovers every frame.
    drop(ingress);
    let reader = RawEventLog::open_reader(dir.path()).unwrap();
    assert_eq!(reader.last_valid_seq(), IngestSeq(EVENTS));
    let records: Vec<_> = reader
        .scan_from(IngestSeq(1))
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(records.len(), EVENTS as usize);
    assert!(records.iter().all(|record| record.checksum_ok));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invalid_stage_order_fails_that_request_without_poisoning_the_batch() {
    let dir = tempfile::tempdir().unwrap();
    let ingress = Arc::new(IngressCoordinator::open(dir.path()).unwrap());

    let mut bad = input(9);
    // Socket receive claims a monotonic time far beyond the ingress publish
    // clock: stage order socket <= parse <= publish must fail closed.
    bad.source.socket_receive = Some(SocketReceiveStamp {
        wall_utc_ns: 0,
        monotonic_ns: u128::MAX,
    });

    let good_a = ingress.ingest(input(1));
    let bad_req = ingress.ingest(bad);
    let good_b = ingress.ingest(input(2));
    let (a, bad_result, b) = tokio::join!(good_a, bad_req, good_b);

    a.expect("valid request commits");
    b.expect("valid request commits");
    bad_result.expect_err("inverted stage mono order must fail closed");

    // Only the two valid events reached the log.
    assert_eq!(ingress.last_valid_seq(), IngestSeq(2));
}
