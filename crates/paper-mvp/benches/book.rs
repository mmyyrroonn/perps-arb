//! Hot-path benchmarks for the paper L2 book (review task T11).
//!
//! Run with `cargo bench -p paper-mvp --bench book`. Baselines:
//! `--save-baseline pre` before an optimization, `--baseline pre` after.

use criterion::{criterion_group, criterion_main, BatchSize, Criterion};
use paper_mvp::{
    ns, AsOfBooks, AuthoritativeEvent, AuthoritativeEventSequencer, BookKey, BookState, BookUpdate,
    Level, Ticker, Venue,
};
use rust_decimal::Decimal;

const DEPTH: i64 = 200;

fn key() -> BookKey {
    BookKey::new(Venue::HyperliquidXyz, Ticker::Nvda)
}

fn side(base: i64, step: i64, depth: i64) -> Vec<Level> {
    (0..depth)
        .map(|i| {
            Level::new(
                Decimal::new(base + step * i, 2),
                Decimal::new(100 + (i % 7), 1),
            )
        })
        .collect()
}

fn healthy_book(depth: i64) -> BookState {
    let mut book = BookState::new(key());
    book.apply_snapshot(
        BookUpdate::snapshot(1, 1, side(10_000, -10, depth), side(10_010, 10, depth)),
        ns(1),
    )
    .expect("seed snapshot");
    book
}

/// One delta touching five levels per side (upserts + one deletion).
fn delta(cursor: u64) -> BookUpdate {
    let wiggle = (cursor % 5) as i64;
    let bids = vec![
        Level::new(Decimal::new(9_990 - wiggle, 2), Decimal::new(15, 1)),
        Level::new(Decimal::new(9_980, 2), Decimal::new(25, 1)),
        Level::new(Decimal::new(9_970, 2), Decimal::ZERO),
        Level::new(Decimal::new(9_960, 2), Decimal::new(35, 1)),
        Level::new(Decimal::new(9_950, 2), Decimal::new(45, 1)),
    ];
    let asks = vec![
        Level::new(Decimal::new(10_020 + wiggle, 2), Decimal::new(15, 1)),
        Level::new(Decimal::new(10_030, 2), Decimal::new(25, 1)),
        Level::new(Decimal::new(10_040, 2), Decimal::ZERO),
        Level::new(Decimal::new(10_050, 2), Decimal::new(35, 1)),
        Level::new(Decimal::new(10_060, 2), Decimal::new(45, 1)),
    ];
    BookUpdate::delta(1, cursor, bids, asks)
}

fn bench_apply_delta(c: &mut Criterion) {
    c.bench_function("book/apply_delta_200_levels", |b| {
        b.iter_batched(
            || (healthy_book(DEPTH), 2_u64),
            |(mut book, cursor)| {
                book.apply_delta(delta(cursor), ns(cursor))
                    .expect("continuous delta");
                book
            },
            BatchSize::SmallInput,
        );
    });
}

fn bench_apply_bid_only_delta(c: &mut Criterion) {
    c.bench_function("book/apply_bid_only_delta_200_levels", |b| {
        b.iter_batched(
            || healthy_book(DEPTH),
            |mut book| {
                let update = BookUpdate::delta(
                    1,
                    2,
                    vec![Level::new(Decimal::new(9_990, 2), Decimal::new(15, 1))],
                    Vec::new(),
                );
                book.apply_delta(update, ns(2)).expect("continuous delta");
                book
            },
            BatchSize::SmallInput,
        );
    });
}

fn bench_as_of_lookup(c: &mut Criterion) {
    let mut views = AsOfBooks::new(ns(u64::MAX));
    let mut book = healthy_book(20);
    for cursor in 2..2_000_u64 {
        book.apply_delta(delta(cursor), ns(cursor)).expect("delta");
        views.record_state(book.clone()).expect("record");
    }
    c.bench_function("book/as_of_at_or_before_2k_views", |b| {
        b.iter(|| {
            let hit = views
                .at_or_before(&key(), ns(1_500))
                .expect("view retained");
            std::hint::black_box(hit.version())
        });
    });
    c.bench_function("book/as_of_strict_before_2k_views", |b| {
        b.iter(|| {
            let hit = views.strict_before(&key(), ns(1_500)).expect("view");
            std::hint::black_box(hit.version())
        });
    });
}

fn bench_record_state(c: &mut Criterion) {
    let book = healthy_book(DEPTH);
    c.bench_function("book/record_state_200_levels", |b| {
        b.iter_batched(
            || (AsOfBooks::new(ns(u64::MAX)), book.clone()),
            |(mut views, book)| {
                views.record_state(book).expect("record");
                views
            },
            BatchSize::SmallInput,
        );
    });
}

fn sequencer_with_retained_history(retained: u64) -> AuthoritativeEventSequencer {
    let mut sequencer = AuthoritativeEventSequencer::with_book_retention(ns(u64::MAX));
    sequencer.push(AuthoritativeEvent::book_update_ingress(
        ns(1),
        key(),
        BookUpdate::snapshot(
            1,
            1,
            vec![Level::new(Decimal::new(10_000, 2), Decimal::ONE)],
            vec![Level::new(Decimal::new(10_010, 2), Decimal::ONE)],
        ),
    ));
    sequencer.try_drain_through(ns(1)).expect("seed snapshot");
    for cursor in 2..=retained {
        sequencer.push(AuthoritativeEvent::book_update_ingress(
            ns(cursor),
            key(),
            BookUpdate::delta(
                1,
                cursor,
                vec![Level::new(Decimal::new(10_000, 2), Decimal::from(cursor))],
                Vec::new(),
            ),
        ));
        sequencer
            .try_drain_through(ns(cursor))
            .expect("seed continuous history");
    }
    let drain_at = retained.saturating_add(1);
    sequencer.push(AuthoritativeEvent::checkpoint(ns(drain_at), "bench-drain"));
    sequencer
}

fn bench_sequencer_drain_retained_history(c: &mut Criterion) {
    for (label, retained) in [("small", 8_u64), ("large", 8_192_u64)] {
        let seeded = sequencer_with_retained_history(retained);
        c.bench_function(&format!("sequencer/drain_{label}_retained_history"), |b| {
            b.iter_batched_ref(
                || seeded.clone(),
                |sequencer| {
                    std::hint::black_box(
                        sequencer
                            .try_drain_through(ns(retained.saturating_add(1)))
                            .expect("one slice"),
                    )
                },
                BatchSize::LargeInput,
            );
        });
    }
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
    targets = bench_apply_delta, bench_apply_bid_only_delta, bench_as_of_lookup, bench_record_state, bench_sequencer_drain_retained_history
}
criterion_main!(benches);
