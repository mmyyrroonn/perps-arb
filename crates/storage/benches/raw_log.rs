//! Raw-log append/fsync benchmarks (review tasks T11/T12).
//!
//! fsync dominates: this measures the per-event durable append cost that
//! bounds legacy-monitor ingest throughput.

use criterion::{criterion_group, criterion_main, Criterion};
use storage::RawEventLog;

fn bench_append_fsync(c: &mut Criterion) {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut log = RawEventLog::open(dir.path()).expect("open raw log");
    let payload = vec![0xAB_u8; 512];
    c.bench_function("raw_log/append_fsync_512B", |b| {
        b.iter(|| log.append_fsync(&payload, 3).expect("append"));
    });
}

fn bench_append_batch_fsync(c: &mut Criterion) {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut log = RawEventLog::open(dir.path()).expect("open raw log");
    let payload = vec![0xAB_u8; 512];
    let frames: Vec<(u16, &[u8])> = (0..16).map(|_| (3_u16, payload.as_slice())).collect();
    // Per-event cost is time / 16: the group-commit amortization T12 buys.
    c.bench_function("raw_log/append_batch_fsync_16x512B", |b| {
        b.iter(|| log.append_batch_fsync(&frames).expect("batch append"));
    });
}

fn config() -> Criterion {
    // fsync-bound: keep sampling short so the suite stays runnable.
    Criterion::default()
        .sample_size(20)
        .measurement_time(std::time::Duration::from_secs(3))
        .warm_up_time(std::time::Duration::from_millis(300))
}

criterion_group! {
    name = benches;
    config = config();
    targets = bench_append_fsync, bench_append_batch_fsync
}
criterion_main!(benches);
