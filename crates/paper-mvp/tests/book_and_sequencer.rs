use paper_mvp::{
    absolute_delta, ns, snapshot, AsOfFx, AuthoritativeEvent, AuthoritativeEventSequencer, BookKey,
    BookState, BookUpdate, BookVersion, CanonicalPair, FxPair, Health, Level, MonotonicNs,
    OriginSequencerItemKey, PhasePriority, ScheduledActionKind, ScopeKey, SequencerError,
    StateVersion, Ticker, TrustKey, TrustState, Venue, VersionedState, MIN_BOOK_RETENTION,
};
use rust_decimal_macros::dec;

fn key() -> BookKey {
    BookKey::new(Venue::HyperliquidXyz, Ticker::Nvda)
}

#[test]
fn snapshot_then_absolute_delta_keeps_sorted_books_and_deletes_zero_levels() {
    let mut book = BookState::new(key());
    book.apply_snapshot(
        snapshot(
            vec![Level::new(dec!(101), dec!(2))],
            vec![Level::new(dec!(102), dec!(3))],
        ),
        ns(10),
    )
    .unwrap();
    book.apply_delta(
        absolute_delta(
            vec![
                Level::new(dec!(103), dec!(1)),
                Level::new(dec!(101), dec!(0)),
            ],
            vec![
                Level::new(dec!(102), dec!(0)),
                Level::new(dec!(104), dec!(4)),
            ],
        ),
        ns(11),
    )
    .unwrap();

    assert_eq!(book.bids()[0].price, dec!(103));
    assert_eq!(book.asks()[0].price, dec!(104));
    assert_eq!(book.bids().len(), 1);
}

#[test]
fn crossed_or_invalid_l2_is_rejected_without_mutating_the_last_good_book() {
    let mut book = BookState::new(key());
    book.apply_snapshot(
        BookUpdate::snapshot(
            1,
            1,
            vec![Level::new(dec!(100), dec!(1))],
            vec![Level::new(dec!(101), dec!(1))],
        ),
        ns(1),
    )
    .unwrap();
    let version = book.version();

    assert!(book
        .apply_delta(
            BookUpdate::delta(1, 2, vec![Level::new(dec!(102), dec!(1))], vec![]),
            ns(2),
        )
        .is_err());
    assert_eq!(book.version(), version);
    assert_eq!(book.bids()[0].price, dec!(100));
    assert!(book
        .apply_delta(
            BookUpdate::delta(1, 2, vec![Level::new(dec!(-1), dec!(1))], vec![]),
            ns(2),
        )
        .is_err());
    assert_eq!(book.version(), version);
}

#[test]
fn generation_gap_and_rebuild_drive_explicit_health() {
    let mut book = BookState::new(key());
    book.apply_snapshot(BookUpdate::snapshot(7, 10, vec![], vec![]), ns(10))
        .unwrap();
    assert_eq!(book.health(), Health::Healthy);

    book.apply_delta(BookUpdate::delta(7, 12, vec![], vec![]), ns(11))
        .unwrap();
    assert_eq!(book.health(), Health::Gap);

    book.begin_rebuild(8, ns(11));
    assert_eq!(book.health(), Health::Rebuilding);
    assert_eq!(book.cursor(), None);
    assert!(book.bids().is_empty());

    book.apply_snapshot(BookUpdate::snapshot(8, 1, vec![], vec![]), ns(12))
        .unwrap();
    assert_eq!(book.health(), Health::Healthy);
    assert_eq!(book.generation(), Some(8));
    assert_eq!(book.cursor(), Some(1));
}

#[test]
fn source_age_accepts_exact_boundary_only() {
    let mut book = BookState::new(key());
    book.apply_snapshot(
        BookUpdate::snapshot(1, 1, vec![], vec![]).with_source_time(ns(100)),
        ns(100),
    )
    .unwrap();
    assert!(book.is_source_fresh_at(ns(600), ns(500)));
    assert!(!book.is_source_fresh_at(ns(601), ns(500)));
    assert!(!book.is_source_fresh_at(ns(99), ns(500)));
}

#[test]
fn same_time_reference_tick_reads_only_the_immutable_predecessor_bundle() {
    let mut sequencer = AuthoritativeEventSequencer::new();
    sequencer.push(AuthoritativeEvent::book_update_ingress(
        ns(99),
        key(),
        BookUpdate::snapshot(1, 1, vec![Level::new(dec!(100), dec!(1))], vec![])
            .with_source_time(ns(98)),
    ));
    sequencer.push(AuthoritativeEvent::book_update_ingress(
        ns(100),
        key(),
        BookUpdate::delta(1, 2, vec![Level::new(dec!(101), dec!(1))], vec![])
            .with_source_time(ns(99)),
    ));
    sequencer.push(AuthoritativeEvent::reference_tick(ns(100), "tick"));

    let trace = sequencer.drain();
    let before = trace.before_time(ns(100));
    assert_eq!(before.book_version(&key()), Some(BookVersion(1)));
    assert_eq!(before.book(&key()).unwrap().bids()[0].price, dec!(100));
    assert_eq!(
        sequencer.book_state(&key()).unwrap().bids()[0].price,
        dec!(101)
    );
}

#[test]
fn late_admission_is_clamped_after_the_started_time() {
    let mut sequencer = AuthoritativeEventSequencer::new();
    sequencer.push(AuthoritativeEvent::book_ingress(ns(100), key(), 1));
    sequencer.drain();
    sequencer.push(AuthoritativeEvent::book_ingress(ns(100), key(), 2));

    assert!(sequencer.next_economic_time().unwrap() > ns(100));
}

#[test]
fn next_drain_exposes_scheduled_actions_before_same_time_evaluation() {
    let mut sequencer = AuthoritativeEventSequencer::new();
    sequencer
        .try_push(AuthoritativeEvent::entry_due(ns(100), "intent-a"))
        .unwrap();
    sequencer.push(AuthoritativeEvent::book_ingress(ns(100), key(), 1));

    let trace = sequencer.try_drain_next_through(ns(100)).unwrap().unwrap();
    assert_eq!(trace.scheduled_actions().len(), 1);
    assert_eq!(trace.scheduled_actions()[0].intent_id, "intent-a");
    assert_eq!(
        trace.scheduled_actions()[0].kind,
        ScheduledActionKind::Entry
    );
    assert_eq!(trace.ordered_keys()[0].phase(), PhasePriority::Ingress);
    assert_eq!(trace.ordered_keys()[1].phase(), PhasePriority::Entry);
    assert_eq!(
        trace.ordered_keys().last().unwrap().phase(),
        PhasePriority::Evaluation
    );
}

#[test]
fn same_time_actions_keep_recovery_exit_entry_evaluation_priority() {
    let mut sequencer = AuthoritativeEventSequencer::new();
    sequencer
        .try_push(AuthoritativeEvent::entry_due(ns(100), "entry"))
        .unwrap();
    sequencer
        .try_push(AuthoritativeEvent::exit_due(
            ns(100),
            "exit",
            Some("exit-leg"),
            Vec::new(),
        ))
        .unwrap();
    sequencer
        .try_push(AuthoritativeEvent::recovery_due(
            ns(100),
            "recovery",
            Some("recovery-leg"),
            Vec::new(),
        ))
        .unwrap();
    sequencer.push(AuthoritativeEvent::book_ingress(ns(100), key(), 1));

    let trace = sequencer.try_drain_next_through(ns(100)).unwrap().unwrap();
    let phases = trace
        .ordered_keys()
        .iter()
        .map(|key| key.phase())
        .collect::<Vec<_>>();
    assert_eq!(
        phases,
        vec![
            PhasePriority::Ingress,
            PhasePriority::Recovery,
            PhasePriority::Exit,
            PhasePriority::Entry,
            PhasePriority::Evaluation,
        ]
    );
}

#[test]
fn strict_scheduled_admission_rejects_action_at_processed_watermark() {
    let mut sequencer = AuthoritativeEventSequencer::new();
    sequencer.push(AuthoritativeEvent::book_ingress(ns(100), key(), 1));
    sequencer.drain();

    assert!(matches!(
        sequencer.try_push_strict(AuthoritativeEvent::entry_due(ns(100), "intent-a")),
        Err(SequencerError::LateAdmission { .. })
    ));
}

#[test]
fn pins_keep_a_real_book_view_beyond_minimum_retention_and_never_read_future_data() {
    let mut state = BookState::new(key());
    state
        .apply_snapshot(
            BookUpdate::snapshot(1, 1, vec![Level::new(dec!(100), dec!(1))], vec![]),
            ns(0),
        )
        .unwrap();
    let version = state.version();

    let mut books = paper_mvp::AsOfBooks::new(ns(1));
    assert_eq!(books.retention(), MIN_BOOK_RETENTION);
    books.record_state(state).unwrap();
    books.pin(key(), version);
    books.prune(MonotonicNs(MIN_BOOK_RETENTION.0 + 1));
    assert_eq!(books.as_of(&key(), ns(0)), Some(version));

    books.unpin(key(), version);
    books.prune(MonotonicNs(MIN_BOOK_RETENTION.0 + 1));
    assert_eq!(books.as_of(&key(), ns(0)), Some(version));
}

#[test]
fn as_of_books_keep_immutable_strict_and_at_or_before_views() {
    let mut first = BookState::new(key());
    first
        .apply_snapshot(
            BookUpdate::snapshot(1, 1, vec![Level::new(dec!(100), dec!(1))], vec![])
                .with_source_time(ns(9)),
            ns(10),
        )
        .unwrap();

    let mut books = paper_mvp::AsOfBooks::new(ns(1));
    books.record_state(first.clone()).unwrap();

    let mut second = first.clone();
    second
        .apply_delta(
            BookUpdate::delta(1, 2, vec![Level::new(dec!(101), dec!(1))], vec![])
                .with_source_time(ns(19)),
            ns(20),
        )
        .unwrap();
    books.record_state(second.clone()).unwrap();

    second
        .apply_delta(
            BookUpdate::delta(1, 3, vec![Level::new(dec!(102), dec!(1))], vec![]),
            ns(30),
        )
        .unwrap();

    assert_eq!(
        books.strict_before(&key(), ns(20)).unwrap().bids()[0].price,
        dec!(100)
    );
    assert_eq!(
        books.at_or_before(&key(), ns(20)).unwrap().bids()[0].price,
        dec!(101)
    );
}

#[test]
fn one_ingress_marks_only_its_two_canonical_pair_scopes() {
    let mut sequencer = AuthoritativeEventSequencer::new();
    sequencer.push(AuthoritativeEvent::book_ingress(ns(100), key(), 1));

    let trace = sequencer.drain();
    assert_eq!(trace.batches().len(), 1);
    assert_eq!(
        trace.batches()[0].scopes(),
        &[
            ScopeKey::new(CanonicalPair::HyperliquidXyzLighterStandard, Ticker::Nvda),
            ScopeKey::new(CanonicalPair::HyperliquidXyzGrvt, Ticker::Nvda),
        ],
    );
}

#[test]
fn same_time_ingress_origins_form_one_sorted_evaluation_batch() {
    let mut sequencer = AuthoritativeEventSequencer::new();
    sequencer.push(AuthoritativeEvent::book_ingress(ns(100), key(), 2));
    sequencer.push(AuthoritativeEvent::book_ingress(
        ns(100),
        BookKey::new(Venue::LighterStandard, Ticker::Nvda),
        1,
    ));

    let trace = sequencer.drain();
    assert_eq!(trace.batches().len(), 1);
    assert_eq!(
        trace.batches()[0].scopes(),
        &[
            ScopeKey::new(CanonicalPair::HyperliquidXyzLighterStandard, Ticker::Nvda),
            ScopeKey::new(CanonicalPair::HyperliquidXyzGrvt, Ticker::Nvda),
            ScopeKey::new(CanonicalPair::GrvtLighterStandard, Ticker::Nvda),
        ],
    );
    assert!(matches!(
        trace.ordered_keys()[0].class_tie_key(),
        OriginSequencerItemKey::Ingress { global_seq: 1 }
    ));
    assert!(matches!(
        trace.ordered_keys()[1].class_tie_key(),
        OriginSequencerItemKey::Ingress { global_seq: 2 }
    ));
}

#[test]
fn sequencer_uses_the_fixed_phase_and_action_order() {
    let mut sequencer = AuthoritativeEventSequencer::new();
    let scope = ScopeKey::new(CanonicalPair::HyperliquidXyzLighterStandard, Ticker::Nvda);

    sequencer.push(AuthoritativeEvent::calendar_cutoff(ns(100), "day-end"));
    sequencer.push(AuthoritativeEvent::book_ingress(ns(100), key(), 1));
    sequencer.push(AuthoritativeEvent::session_transition(
        ns(100),
        "regular",
        vec![scope],
    ));
    sequencer.push(AuthoritativeEvent::funding_settlement(
        ns(100),
        "funding",
        vec![scope],
    ));
    sequencer.push(AuthoritativeEvent::reference_tick_for_scopes(
        ns(100),
        "reference",
        vec![scope],
    ));
    sequencer.push(AuthoritativeEvent::checkpoint(ns(100), "minute"));
    sequencer.push(AuthoritativeEvent::recovery_due(
        ns(100),
        "recover",
        Some("a"),
        vec![scope],
    ));
    sequencer.push(AuthoritativeEvent::exit_due(
        ns(100),
        "exit",
        Some("a"),
        vec![scope],
    ));
    sequencer.push(AuthoritativeEvent::entry_due_for_scopes(
        ns(100),
        "entry",
        vec![scope],
    ));

    let trace = sequencer.drain();
    assert_eq!(
        trace
            .ordered_keys()
            .iter()
            .map(|key| key.phase().as_u8())
            .collect::<Vec<_>>(),
        vec![0, 1, 2, 2, 2, 2, 3, 4, 5, 6],
    );
    assert_eq!(
        trace
            .ordered_keys()
            .iter()
            .map(|key| key.action_priority().as_u8())
            .collect::<Vec<_>>(),
        vec![0, 0, 0, 1, 2, 3, 0, 1, 2, 0],
    );
}

#[test]
fn duplicate_scheduled_origin_is_rejected_before_state_mutation() {
    let mut sequencer = AuthoritativeEventSequencer::new();
    sequencer
        .try_push(AuthoritativeEvent::entry_due(ns(100), "entry"))
        .unwrap();
    assert!(sequencer
        .try_push(AuthoritativeEvent::entry_due(ns(100), "entry"))
        .is_err());
}

#[test]
fn book_pin_is_reference_counted_for_two_pending_intents() {
    let mut state = BookState::new(key());
    state
        .apply_snapshot(
            BookUpdate::snapshot(1, 1, vec![Level::new(dec!(100), dec!(1))], vec![]),
            ns(0),
        )
        .unwrap();
    let version = state.version();
    let mut books = paper_mvp::AsOfBooks::new(ns(1));
    books.record_state(state).unwrap();

    books.pin(key(), version);
    books.pin(key(), version);
    assert_eq!(books.pin_count(key(), version), 2);

    books.unpin(key(), version);
    books.prune(MonotonicNs(MIN_BOOK_RETENTION.0 + 1));
    assert_eq!(books.pin_count(key(), version), 1);
    assert_eq!(books.as_of(&key(), ns(0)), Some(version));

    books.unpin(key(), version);
    books.prune(MonotonicNs(MIN_BOOK_RETENTION.0 + 1));
    assert_eq!(books.pin_count(key(), version), 0);
    assert_eq!(books.as_of(&key(), ns(0)), Some(version));
}

#[test]
fn fx_as_of_distinguishes_strict_before_from_at_or_before() {
    let pair = FxPair::UsdtUsd;
    let mut fx = AsOfFx::new(ns(1));
    fx.record(
        pair,
        VersionedState::new(StateVersion(1), Some(ns(9)), ns(10)),
    );
    fx.record(
        pair,
        VersionedState::new(StateVersion(2), Some(ns(19)), ns(20)),
    );

    assert_eq!(
        fx.strict_before(&pair, ns(20)).unwrap().version,
        StateVersion(1)
    );
    assert_eq!(
        fx.at_or_before(&pair, ns(20)).unwrap().version,
        StateVersion(2)
    );
}

#[test]
fn fx_pin_is_reference_counted_for_two_pending_intents() {
    let pair = FxPair::UsdcUsd;
    let version = StateVersion(1);
    let mut fx = AsOfFx::new(ns(1));
    fx.record(pair, VersionedState::new(version, Some(ns(0)), ns(0)));
    fx.pin(pair, version);
    fx.pin(pair, version);

    fx.unpin(pair, version);
    fx.prune(MonotonicNs(MIN_BOOK_RETENTION.0 + 1));
    assert_eq!(fx.pin_count(pair, version), 1);
    assert_eq!(fx.at_or_before(&pair, ns(0)).unwrap().version, version);

    fx.unpin(pair, version);
    fx.prune(MonotonicNs(MIN_BOOK_RETENTION.0 + 1));
    assert!(fx.at_or_before(&pair, ns(0)).is_none());
}

#[test]
fn rebuild_rejects_a_non_matching_generation_snapshot() {
    let mut book = BookState::new(key());
    book.apply_snapshot(BookUpdate::snapshot(7, 10, vec![], vec![]), ns(10))
        .unwrap();
    book.apply_delta(BookUpdate::delta(7, 12, vec![], vec![]), ns(11))
        .unwrap();
    book.begin_rebuild(8, ns(12));

    assert!(book
        .apply_snapshot(BookUpdate::snapshot(7, 20, vec![], vec![]), ns(13))
        .is_err());
    assert_eq!(book.health(), Health::Rebuilding);
    book.apply_snapshot(BookUpdate::snapshot(8, 1, vec![], vec![]), ns(14))
        .unwrap();
    assert_eq!(book.health(), Health::Healthy);
}

#[test]
fn reference_observer_receives_strict_predecessor_bundle() {
    let mut sequencer = AuthoritativeEventSequencer::new();
    sequencer.push(AuthoritativeEvent::book_update_ingress(
        ns(99),
        key(),
        BookUpdate::snapshot(1, 1, vec![Level::new(dec!(100), dec!(1))], vec![]),
    ));
    sequencer.push(AuthoritativeEvent::book_update_ingress(
        ns(100),
        key(),
        BookUpdate::delta(1, 2, vec![Level::new(dec!(101), dec!(1))], vec![]),
    ));
    sequencer.push(AuthoritativeEvent::reference_tick(ns(100), "sample-100"));

    let mut observed = Vec::new();
    sequencer
        .try_drain_with(|_, event, before| {
            if matches!(event, AuthoritativeEvent::ReferenceTick { .. }) {
                observed.push(before.book(&key()).unwrap().bids()[0].price);
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(observed, vec![dec!(100)]);
}

#[test]
fn scheduled_origin_cannot_execute_twice_after_the_first_item_is_drained() {
    let mut sequencer = AuthoritativeEventSequencer::new();
    sequencer
        .try_push(AuthoritativeEvent::entry_due(ns(100), "entry-1"))
        .unwrap();
    sequencer.drain();
    assert!(sequencer
        .try_push(AuthoritativeEvent::entry_due(ns(200), "entry-1"))
        .is_err());
}

#[test]
fn evaluation_batch_has_a_phase_six_total_order_key() {
    let mut sequencer = AuthoritativeEventSequencer::new();
    sequencer.push(AuthoritativeEvent::book_ingress(ns(100), key(), 1));
    let trace = sequencer.drain();

    let batch = &trace.batches()[0];
    assert_eq!(batch.key().phase(), PhasePriority::Evaluation);
    assert!(matches!(
        batch.key().class_tie_key(),
        OriginSequencerItemKey::Evaluation { .. }
    ));
    assert_eq!(trace.ordered_keys().last(), Some(batch.key()));
}

#[test]
fn pair_source_skew_accepts_the_exact_boundary_only() {
    let mut left = BookState::new(key());
    left.apply_snapshot(
        BookUpdate::snapshot(1, 1, vec![], vec![]).with_source_time(ns(100)),
        ns(100),
    )
    .unwrap();
    let mut right = BookState::new(BookKey::new(Venue::Grvt, Ticker::Nvda));
    right
        .apply_snapshot(
            BookUpdate::snapshot(1, 1, vec![], vec![]).with_source_time(ns(350)),
            ns(350),
        )
        .unwrap();

    assert!(left.is_source_synchronized_with(&right, ns(250)));
    assert!(!left.is_source_synchronized_with(&right, ns(249)));
}

#[test]
fn raw_utc_controls_skew_while_conservative_time_controls_freshness() {
    let mut left = BookState::new(key());
    left.apply_snapshot(
        BookUpdate::snapshot(1, 1, vec![], vec![]).with_source_times(1_000, ns(900)),
        ns(1_000),
    )
    .unwrap();
    let mut right = BookState::new(BookKey::new(Venue::Grvt, Ticker::Nvda));
    right
        .apply_snapshot(
            BookUpdate::snapshot(1, 1, vec![], vec![]).with_source_times(1_200, ns(100)),
            ns(1_000),
        )
        .unwrap();

    assert_eq!(left.source_utc_ns(), Some(1_000));
    assert_eq!(right.source_utc_ns(), Some(1_200));
    assert!(left.is_source_synchronized_with(&right, ns(250)));
    assert!(!right.is_source_fresh_at(ns(700), ns(500)));
}

#[test]
fn revoked_trust_is_not_usable_in_later_bundle() {
    let mut sequencer = AuthoritativeEventSequencer::new();
    let trust_key = TrustKey::Book(BookKey::new(Venue::Grvt, Ticker::Nvda));
    sequencer.push(AuthoritativeEvent::trust_ingress(
        ns(10),
        trust_key,
        TrustState::usable(StateVersion(1)),
    ));
    sequencer.push(AuthoritativeEvent::trust_ingress(
        ns(20),
        trust_key,
        TrustState::unusable(StateVersion(2)),
    ));
    sequencer.push(AuthoritativeEvent::reference_tick(ns(21), "trust-check"));

    let trace = sequencer.drain();
    let before = trace.before_time(ns(21));
    assert_eq!(
        before.trust_state(trust_key),
        Some(TrustState::unusable(StateVersion(2)))
    );
    assert_eq!(before.trust_version(trust_key), None);
}
