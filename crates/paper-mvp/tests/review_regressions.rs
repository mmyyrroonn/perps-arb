use paper_mvp::{
    ns, AuthoritativeEvent, AuthoritativeEventSequencer, BookApplyOutcome, BookIngress, BookKey,
    BookRebuildIngress, BookState, BookUpdate, BookVersion, CanonicalPair, FxIngress, FxPair,
    Health, Level, PaperMvpService, ScopeKey, SequencerError, StateVersion, Ticker, TimerEvent,
    Venue,
};
use rust_decimal_macros::dec;

fn key() -> BookKey {
    BookKey::new(Venue::HyperliquidXyz, Ticker::Nvda)
}

fn snapshot(generation: u64, cursor: u64, price: i64) -> BookUpdate {
    BookUpdate::snapshot(
        generation,
        cursor,
        vec![Level::new(price.into(), dec!(1))],
        vec![Level::new((price + 1).into(), dec!(1))],
    )
    .with_source_time(ns(cursor))
}

#[test]
fn gap_and_rebuild_each_create_a_unique_immutable_book_version() {
    let mut book = BookState::new(key());
    book.apply_snapshot(snapshot(1, 1, 100), ns(10)).unwrap();
    let healthy = book.version();

    assert_eq!(
        book.apply_delta(BookUpdate::delta(1, 3, vec![], vec![]), ns(11))
            .unwrap(),
        BookApplyOutcome::GapDetected(book.version())
    );
    let gap = book.version();
    assert!(gap > healthy);
    assert_eq!(book.health(), Health::Gap);

    book.begin_rebuild(2, ns(12));
    let rebuilding = book.version();
    assert!(rebuilding > gap);
    assert_eq!(book.health(), Health::Rebuilding);
}

#[test]
fn duplicate_snapshot_and_delta_are_idempotent_noops() {
    let mut book = BookState::new(key());
    let original = snapshot(1, 1, 100);
    book.apply_snapshot(original.clone(), ns(10)).unwrap();
    let snapshot_version = book.version();
    assert_eq!(
        book.apply_snapshot(original, ns(11)).unwrap(),
        BookApplyOutcome::IgnoredDuplicate(snapshot_version)
    );
    assert_eq!(book.version(), snapshot_version);

    let delta = BookUpdate::delta(1, 2, vec![Level::new(dec!(100), dec!(2))], vec![]);
    book.apply_delta(delta.clone(), ns(12)).unwrap();
    let delta_version = book.version();
    assert_eq!(
        book.apply_delta(delta, ns(13)).unwrap(),
        BookApplyOutcome::IgnoredDuplicate(delta_version)
    );
    assert_eq!(book.version(), delta_version);
    assert_eq!(book.health(), Health::Healthy);
}

#[test]
fn duplicate_book_frame_does_not_emit_a_false_evaluation_batch() {
    let mut sequencer = AuthoritativeEventSequencer::new();
    sequencer.push(AuthoritativeEvent::book_update_ingress(
        ns(10),
        key(),
        snapshot(1, 1, 100),
    ));
    sequencer.drain();
    sequencer.push(AuthoritativeEvent::book_update_ingress(
        ns(11),
        key(),
        snapshot(1, 1, 100),
    ));
    assert!(sequencer.drain().batches().is_empty());
}

#[test]
fn service_combines_same_time_admissions_into_one_batch_when_pumped() {
    let mut service = PaperMvpService::new();
    service
        .ingest_book(BookIngress::new(ns(100), key(), snapshot(1, 1, 100)))
        .unwrap();
    service
        .on_timer(TimerEvent::ReferenceTick {
            economic_time: ns(100),
            id: "ref-100".into(),
            scopes: vec![ScopeKey::new(
                CanonicalPair::HyperliquidXyzGrvt,
                Ticker::Nvda,
            )],
        })
        .unwrap();

    assert_eq!(service.health_snapshot().evaluation_batches, 0);
    service.pump_through(ns(100)).unwrap();
    assert_eq!(service.health_snapshot().evaluation_batches, 1);
}

#[test]
fn service_does_not_execute_future_timer_before_watermark() {
    let mut service = PaperMvpService::new();
    service
        .on_timer(TimerEvent::EntryDue {
            economic_time: ns(200),
            id: "entry-200".into(),
            scopes: vec![ScopeKey::new(
                CanonicalPair::HyperliquidXyzGrvt,
                Ticker::Nvda,
            )],
        })
        .unwrap();
    service.pump_through(ns(199)).unwrap();
    assert_eq!(service.health_snapshot().evaluation_batches, 0);
    service.pump_through(ns(200)).unwrap();
    assert_eq!(service.health_snapshot().evaluation_batches, 1);
}

#[test]
fn service_rebuild_ingress_recovers_a_gapped_book() {
    let mut service = PaperMvpService::new();
    service
        .ingest_book(BookIngress::new(ns(10), key(), snapshot(1, 1, 100)))
        .unwrap();
    service
        .ingest_book(BookIngress::new(
            ns(11),
            key(),
            BookUpdate::delta(1, 3, vec![], vec![]),
        ))
        .unwrap();
    service
        .begin_book_rebuild(BookRebuildIngress::new(ns(12), key(), 2))
        .unwrap();
    service
        .ingest_book(BookIngress::new(ns(13), key(), snapshot(2, 1, 101)))
        .unwrap();
    service.pump_through(ns(13)).unwrap();
    assert_eq!(
        service.book_state(&key()).unwrap().health(),
        Health::Healthy
    );
    assert_eq!(service.book_state(&key()).unwrap().generation(), Some(2));
}

#[test]
fn service_preserves_fx_source_time_for_freshness_gates() {
    let mut service = PaperMvpService::new();
    service
        .ingest_fx(FxIngress {
            economic_time: ns(100),
            source_time: ns(98),
            source_utc_ns: None,
            pair: FxPair::UsdcUsd,
            version: StateVersion(1),
        })
        .unwrap();
    service.pump_through(ns(100)).unwrap();
    assert_eq!(
        service.fx_state(FxPair::UsdcUsd).unwrap().source_time,
        Some(ns(98))
    );
}

#[test]
fn strict_predecessor_observer_only_runs_for_cutoff_and_reference() {
    let mut sequencer = AuthoritativeEventSequencer::new();
    sequencer.push(AuthoritativeEvent::funding_settlement(
        ns(10),
        "fund",
        vec![],
    ));
    sequencer.push(AuthoritativeEvent::checkpoint(ns(10), "checkpoint"));
    sequencer.push(AuthoritativeEvent::reference_tick(ns(10), "ref"));
    sequencer.push(AuthoritativeEvent::calendar_cutoff(ns(10), "cutoff"));
    let mut observed = 0;
    sequencer
        .try_drain_with(|_, _, _| {
            observed += 1;
            Ok(())
        })
        .unwrap();
    assert_eq!(observed, 2);
}

#[test]
fn observer_failure_requeues_the_whole_time_slice_without_mutating_state() {
    let mut sequencer = AuthoritativeEventSequencer::new();
    sequencer.push(AuthoritativeEvent::book_update_ingress(
        ns(10),
        key(),
        snapshot(1, 1, 100),
    ));
    sequencer.push(AuthoritativeEvent::reference_tick(ns(10), "ref"));

    let error = sequencer
        .try_drain_with(|_, _, _| Err(SequencerError::ObserverRejected("test".into())))
        .unwrap_err();
    assert_eq!(error, SequencerError::ObserverRejected("test".into()));
    assert!(sequencer.book_state(&key()).is_none());
    assert_eq!(sequencer.next_economic_time(), Some(ns(10)));

    let trace = sequencer.try_drain().unwrap();
    assert_eq!(trace.batches().len(), 1);
    assert_eq!(
        sequencer.book_state(&key()).unwrap().version(),
        BookVersion(1)
    );
}

#[test]
fn pump_watermark_is_monotonic_but_allows_empty_advancement() {
    let mut sequencer = AuthoritativeEventSequencer::new();
    assert!(sequencer
        .try_drain_through(ns(10))
        .unwrap()
        .batches()
        .is_empty());
    assert_eq!(sequencer.last_processed_time(), None);
    assert_eq!(sequencer.next_economic_time(), None);
}
