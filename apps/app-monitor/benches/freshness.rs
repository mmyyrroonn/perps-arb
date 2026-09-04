//! Steady-state freshness supervision cost per data frame (review task T14).

use app_monitor::public_path::{FreshnessConfig, FreshnessSupervisor};
use criterion::{criterion_group, criterion_main, Criterion};
use venue_api::{ConnectionRole, SocketReceiveStamp, TransportEventKind, TransportObservation};

fn observation(kind: TransportEventKind) -> TransportObservation {
    TransportObservation {
        venue_code: "hyperliquid_xyz".into(),
        instrument: Some("NVDA".into()),
        connection_id: "conn-1".into(),
        role: ConnectionRole::Primary,
        generation: 1,
        kind,
        source_event_time_ns: None,
        cursor: None,
        receive: Some(SocketReceiveStamp {
            wall_utc_ns: 0,
            monotonic_ns: 0,
        }),
        parse_done_monotonic_ns: None,
        raw_len: Some(512),
        raw_blake3: None,
        detail_code: Some("parsed_canonical_book".into()),
    }
}

/// Hot path: lane active, feed already fresh — every subsequent data frame
/// only records lane activity and returns no decisions.
fn bench_observe_data_frame(c: &mut Criterion) {
    let mut supervisor = FreshnessSupervisor::new(FreshnessConfig::default());
    let mut connect = observation(TransportEventKind::Connected);
    connect.instrument = None;
    let now = tokio::time::Instant::now();
    supervisor.observe_at(&connect, now);
    // First frame arms the pending-fresh edge; ack it so the steady state is
    // committed_fresh (the production common case).
    let frame = observation(TransportEventKind::DataFrameReceived);
    for decision in supervisor.observe_at(&frame, now) {
        supervisor.acknowledge_durable(&decision);
    }
    c.bench_function("freshness/observe_steady_data_frame", |b| {
        b.iter(|| std::hint::black_box(supervisor.observe_at(&frame, now)));
    });
}

fn config() -> Criterion {
    Criterion::default()
        .sample_size(30)
        .measurement_time(std::time::Duration::from_secs(2))
        .warm_up_time(std::time::Duration::from_millis(500))
}

criterion_group! {
    name = benches;
    config = config();
    targets = bench_observe_data_frame
}
criterion_main!(benches);
