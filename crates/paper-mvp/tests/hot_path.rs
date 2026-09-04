use paper_mvp::{
    ns, BookIngress, BookKey, BookUpdate, CanonicalPair, Level, PaperMvpService, ScopeKey, Ticker,
    Venue,
};
use rust_decimal_macros::dec;

fn fixture_book_update(cursor: u64) -> BookUpdate {
    BookUpdate::snapshot(
        1,
        cursor,
        vec![Level::new(dec!(100), dec!(1))],
        vec![Level::new(dec!(101), dec!(1))],
    )
    .with_source_time(ns(99))
}

#[test]
fn live_service_emits_no_raw_replay_or_derived_records_for_book_updates() {
    let mut service = PaperMvpService::new();
    service
        .ingest_book(BookIngress::new(
            ns(100),
            BookKey::new(Venue::HyperliquidXyz, Ticker::Nvda),
            fixture_book_update(1),
        ))
        .unwrap();

    service.pump_through(ns(100)).unwrap();
    let health = service.health_snapshot();
    assert_eq!(health.raw_rows_written, 0);
    assert_eq!(health.derived_rows_written, 0);
    assert_eq!(health.replay_rows_written, 0);
    assert_eq!(health.evaluation_batches, 1);
}

#[test]
fn one_book_ingress_only_evaluates_the_two_connected_canonical_scopes() {
    let mut service = PaperMvpService::new();
    service
        .ingest_book(BookIngress::new(
            ns(100),
            BookKey::new(Venue::LighterStandard, Ticker::Tsla),
            fixture_book_update(1),
        ))
        .unwrap();

    service.pump_through(ns(100)).unwrap();
    assert_eq!(
        service.last_evaluated_scopes(),
        &[
            ScopeKey::new(CanonicalPair::HyperliquidXyzLighterStandard, Ticker::Tsla),
            ScopeKey::new(CanonicalPair::GrvtLighterStandard, Ticker::Tsla),
        ],
    );
}

#[test]
fn unrelated_ticker_update_cannot_replay_or_re_evaluate_the_previous_scope() {
    let mut service = PaperMvpService::new();
    service
        .ingest_book(BookIngress::new(
            ns(100),
            BookKey::new(Venue::HyperliquidXyz, Ticker::Nvda),
            fixture_book_update(1),
        ))
        .unwrap();
    service
        .ingest_book(BookIngress::new(
            ns(101),
            BookKey::new(Venue::Grvt, Ticker::Crcl),
            fixture_book_update(1),
        ))
        .unwrap();
    service.pump_through(ns(101)).unwrap();

    assert_eq!(
        service.last_evaluated_scopes(),
        &[
            ScopeKey::new(CanonicalPair::HyperliquidXyzGrvt, Ticker::Crcl),
            ScopeKey::new(CanonicalPair::GrvtLighterStandard, Ticker::Crcl),
        ],
    );
    assert_eq!(service.health_snapshot().evaluation_batches, 2);
}
