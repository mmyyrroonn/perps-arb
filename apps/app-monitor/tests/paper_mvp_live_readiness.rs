use app_monitor::paper_mvp::{
    feed_readiness_reason, FxDeduplicator, FxWsContinuityStatus, FxWsContinuityTracker,
    PaperMvpRuntime, ShadowTrustOutcome, ShadowTrustTracker, WsContinuityStatus,
    WsContinuityTracker,
};
use app_monitor::paper_public::{PaperBookEvent, PaperBookRole};
use paper_mvp::{
    ns, BookKey, BookState, BookUpdate, FxGatingRole, FxPair, Level, ReadinessReason,
    StablecoinUsdMode, Ticker, TrustState, Venue,
};
use rust_decimal_macros::dec;
use venue_api::{ConnectionRole, SequenceCursor, TransportEventKind, TransportObservation};

fn transport(
    venue: &str,
    role: ConnectionRole,
    generation: u64,
    kind: TransportEventKind,
) -> TransportObservation {
    TransportObservation {
        venue_code: venue.into(),
        instrument: None,
        connection_id: format!("{venue}-{generation}"),
        role,
        generation,
        kind,
        source_event_time_ns: None,
        cursor: None,
        receive: None,
        parse_done_monotonic_ns: None,
        detail_code: None,
        raw_len: None,
        raw_blake3: None,
    }
}

#[test]
fn ws_continuity_requires_both_inbound_lanes_and_ignores_outbound_ping() {
    let key = BookKey::new(Venue::Grvt, Ticker::Nvda);
    let mut continuity = WsContinuityTracker::new(ns(10_000_000_000));
    for role in [ConnectionRole::Primary, ConnectionRole::Shadow] {
        continuity.observe(
            &transport("grvt", role, 7, TransportEventKind::Connected),
            ns(0),
        );
        continuity.observe(
            &transport("grvt", role, 7, TransportEventKind::SubscribeAck),
            ns(0),
        );
    }
    continuity.confirm_book(key, 7, 7);
    assert_eq!(
        continuity.status_at(key, 7, ns(9_999_999_999)),
        WsContinuityStatus::Usable
    );

    continuity.observe(
        &transport(
            "grvt",
            ConnectionRole::Primary,
            7,
            TransportEventKind::ApplicationPingSent,
        ),
        ns(9_999_999_999),
    );
    assert_eq!(
        continuity.status_at(key, 7, ns(10_000_000_000)),
        WsContinuityStatus::PrimaryLaneUnhealthy
    );
}

#[test]
fn ws_gap_and_generation_change_fail_closed_until_current_generations_are_confirmed() {
    let key = BookKey::new(Venue::Grvt, Ticker::Nvda);
    let mut continuity = WsContinuityTracker::new(ns(10_000_000_000));
    for role in [ConnectionRole::Primary, ConnectionRole::Shadow] {
        continuity.observe(
            &transport("grvt", role, 7, TransportEventKind::Connected),
            ns(0),
        );
        continuity.observe(
            &transport("grvt", role, 7, TransportEventKind::SubscribeAck),
            ns(0),
        );
    }
    continuity.confirm_book(key, 7, 7);
    assert_eq!(
        continuity.status_at(key, 7, ns(1)),
        WsContinuityStatus::Usable
    );

    continuity.observe(
        &transport(
            "grvt",
            ConnectionRole::Primary,
            7,
            TransportEventKind::SequenceGap,
        ),
        ns(1),
    );
    assert_eq!(
        continuity.status_at(key, 7, ns(1)),
        WsContinuityStatus::PrimaryLaneUnhealthy
    );

    continuity.observe(
        &transport(
            "grvt",
            ConnectionRole::Primary,
            8,
            TransportEventKind::Connected,
        ),
        ns(2),
    );
    continuity.observe(
        &transport(
            "grvt",
            ConnectionRole::Primary,
            8,
            TransportEventKind::SubscribeAck,
        ),
        ns(2),
    );
    assert_eq!(
        continuity.status_at(key, 8, ns(2)),
        WsContinuityStatus::ShadowTrustUnusable
    );
    continuity.confirm_book(key, 8, 7);
    assert_eq!(
        continuity.status_at(key, 8, ns(2)),
        WsContinuityStatus::Usable
    );
}

#[test]
fn ws_connected_generation_advance_revokes_existing_confirmation() {
    let key = BookKey::new(Venue::Grvt, Ticker::Nvda);
    let mut continuity = WsContinuityTracker::new(ns(10_000_000_000));
    for role in [ConnectionRole::Primary, ConnectionRole::Shadow] {
        continuity.observe(
            &transport("grvt", role, 7, TransportEventKind::Connected),
            ns(0),
        );
        continuity.observe(
            &transport("grvt", role, 7, TransportEventKind::SubscribeAck),
            ns(0),
        );
    }
    continuity.confirm_book(key, 7, 7);
    continuity.observe(
        &transport(
            "grvt",
            ConnectionRole::Primary,
            8,
            TransportEventKind::Connected,
        ),
        ns(1),
    );
    continuity.observe(
        &transport(
            "grvt",
            ConnectionRole::Primary,
            8,
            TransportEventKind::SubscribeAck,
        ),
        ns(1),
    );

    assert_eq!(
        continuity.status_at(key, 8, ns(1)),
        WsContinuityStatus::ShadowTrustUnusable
    );
}

#[test]
fn healthy_fresh_book_with_revoked_trust_reports_trust_unusable() {
    let key = BookKey::new(Venue::Grvt, Ticker::Nvda);
    let mut book = BookState::new(key);
    book.apply_snapshot(
        BookUpdate::snapshot(
            1,
            1,
            vec![Level::new(dec!(100), dec!(1))],
            vec![Level::new(dec!(101), dec!(1))],
        )
        .with_source_time(ns(100)),
        ns(100),
    )
    .unwrap();

    assert_eq!(
        feed_readiness_reason(
            Some(&book),
            Some(TrustState::unusable(paper_mvp::StateVersion(2))),
            WsContinuityStatus::Usable,
        ),
        Some(ReadinessReason::TrustUnusable)
    );
}

#[test]
fn healthy_book_without_source_time_is_eligible_when_ws_continuity_is_usable() {
    let key = BookKey::new(Venue::Grvt, Ticker::Nvda);
    let mut book = BookState::new(key);
    book.apply_snapshot(
        BookUpdate::snapshot(
            1,
            1,
            vec![Level::new(dec!(100), dec!(1))],
            vec![Level::new(dec!(101), dec!(1))],
        ),
        ns(100),
    )
    .unwrap();

    assert_eq!(
        feed_readiness_reason(
            Some(&book),
            Some(TrustState::usable(paper_mvp::StateVersion(2))),
            WsContinuityStatus::Usable,
        ),
        None
    );
}

#[test]
fn empty_parity_runtime_keeps_public_fx_outages_diagnostic_only() {
    let output = tempfile::tempdir().unwrap();
    let config = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
    let mut runtime = PaperMvpRuntime::start(&config, output.path()).unwrap();
    runtime.pump_through(ns(1_000_000_000)).unwrap();

    let report = runtime.acceptance_report();
    assert_eq!(report.stablecoin_usd_mode, StablecoinUsdMode::Parity);
    assert_eq!(report.fx_gating_role, FxGatingRole::DiagnosticOnly);
    assert_eq!(report.feed_blocking_reasons.len(), 18);
    assert!(report
        .feed_blocking_reasons
        .iter()
        .all(|entry| entry.reason == ReadinessReason::MissingBook));
    assert!(report.fx_blocking_reasons.is_empty());
    assert!(report
        .diagnostic_only_fx
        .iter()
        .all(|entry| entry.reason == ReadinessReason::FxUnpriced));
    assert_eq!(report.diagnostic_only_fx.len(), 2);
    assert_eq!(report.scope_blocking_reasons.len(), 18);
    assert!(report
        .scope_blocking_reasons
        .iter()
        .all(|entry| entry.reason == ReadinessReason::MissingBook));
}

#[test]
fn unchanged_fx_audit_mark_is_not_reingested() {
    let mark = reference_fx::KrakenFxAuditMark {
        source_time_utc_ns: Some(1_000),
        receive_time_utc_ns: 1_100,
        bid: dec!(1.0000),
        ask: dec!(1.0001),
    };
    let mut dedup = FxDeduplicator::default();

    assert!(dedup.should_ingest(FxPair::UsdtUsd, 1, &mark));
    assert!(!dedup.should_ingest(FxPair::UsdtUsd, 1, &mark));

    let changed_price = reference_fx::KrakenFxAuditMark {
        ask: dec!(1.0002),
        ..mark.clone()
    };
    assert!(dedup.should_ingest(FxPair::UsdtUsd, 1, &changed_price));
    assert!(dedup.should_ingest(FxPair::UsdtUsd, 2, &mark));
}

#[test]
fn fx_ws_continuity_keeps_an_old_bbo_usable_only_while_inbound_activity_continues() {
    let mut continuity = FxWsContinuityTracker::new(ns(10_000_000_000));
    continuity.observe_snapshot(
        7,
        true,
        Some(1_000),
        [FxPair::UsdtUsd, FxPair::UsdcUsd],
        ns(0),
    );
    assert_eq!(
        continuity.status_at(FxPair::UsdtUsd, 7, ns(9_999_999_999)),
        FxWsContinuityStatus::Usable
    );

    continuity.observe_snapshot(
        7,
        true,
        Some(2_000),
        [FxPair::UsdtUsd, FxPair::UsdcUsd],
        ns(9_999_999_999),
    );
    assert_eq!(
        continuity.status_at(FxPair::UsdtUsd, 7, ns(10_000_000_000)),
        FxWsContinuityStatus::Usable
    );
    assert_eq!(
        continuity.status_at(FxPair::UsdtUsd, 7, ns(20_000_000_000)),
        FxWsContinuityStatus::InboundActivityTimedOut
    );
}

#[test]
fn fx_ws_continuity_fails_closed_on_reconnect_until_that_generation_has_a_bbo() {
    let mut continuity = FxWsContinuityTracker::new(ns(10_000_000_000));
    continuity.observe_snapshot(
        7,
        true,
        Some(1_000),
        [FxPair::UsdtUsd, FxPair::UsdcUsd],
        ns(0),
    );
    continuity.observe_snapshot(8, true, Some(2_000), [], ns(1));

    assert_eq!(
        continuity.status_at(FxPair::UsdtUsd, 8, ns(1)),
        FxWsContinuityStatus::BboMissingForGeneration
    );
    continuity.observe_snapshot(8, false, Some(2_100), [], ns(2));
    assert_eq!(
        continuity.status_at(FxPair::UsdtUsd, 8, ns(2)),
        FxWsContinuityStatus::TransportUnhealthy
    );
}

#[test]
fn only_a_shadow_match_for_the_latest_primary_makes_book_trust_usable() {
    let key = BookKey::new(Venue::Grvt, Ticker::Nvda);
    let primary_one = PaperBookEvent {
        key,
        role: PaperBookRole::Primary,
        generation: 1,
        cursor: 1,
        source_cursor: SequenceCursor::Single { current: 1 },
        snapshot: true,
        bids: vec![Level::new(dec!(100), dec!(1))],
        asks: vec![Level::new(dec!(101), dec!(1))],
        source_event_time_ns: Some(1_000),
        canonical_identity: vec![1],
    };
    let primary_two = PaperBookEvent {
        cursor: 2,
        source_cursor: SequenceCursor::Single { current: 2 },
        source_event_time_ns: Some(2_000),
        canonical_identity: vec![2],
        ..primary_one.clone()
    };
    let mut shadow_one = primary_one.clone();
    shadow_one.role = PaperBookRole::Shadow;
    let mut shadow_two = primary_two.clone();
    shadow_two.role = PaperBookRole::Shadow;
    let mut mismatched_two = shadow_two.clone();
    mismatched_two.canonical_identity = vec![9];

    let mut tracker = ShadowTrustTracker::default();
    assert!(tracker.admit_primary(&primary_one));
    assert_eq!(
        tracker.observe_shadow(&shadow_one),
        ShadowTrustOutcome::CurrentPrimaryConfirmed
    );
    assert!(tracker.admit_primary(&primary_two));
    assert_eq!(
        tracker.observe_shadow(&shadow_one),
        ShadowTrustOutcome::OtherPrimaryConfirmed
    );
    assert_eq!(
        tracker.observe_shadow(&mismatched_two),
        ShadowTrustOutcome::CurrentPrimaryConflicted
    );
    assert_eq!(
        tracker.observe_shadow(&shadow_two),
        ShadowTrustOutcome::CurrentPrimaryConfirmed
    );
}

#[test]
fn older_primary_match_with_shared_source_timestamp_is_not_a_current_conflict() {
    let key = BookKey::new(Venue::LighterStandard, Ticker::Crcl);
    let primary_one = PaperBookEvent {
        key,
        role: PaperBookRole::Primary,
        generation: 1,
        cursor: 1,
        source_cursor: SequenceCursor::PreviousCurrent {
            previous: 100,
            current: 101,
        },
        snapshot: false,
        bids: vec![Level::new(dec!(100), dec!(1))],
        asks: vec![Level::new(dec!(101), dec!(1))],
        source_event_time_ns: Some(1_000),
        canonical_identity: vec![1],
    };
    let primary_two = PaperBookEvent {
        cursor: 2,
        source_cursor: SequenceCursor::PreviousCurrent {
            previous: 101,
            current: 102,
        },
        canonical_identity: vec![2],
        ..primary_one.clone()
    };
    let mut shadow_one = primary_one.clone();
    shadow_one.role = PaperBookRole::Shadow;

    let mut tracker = ShadowTrustTracker::default();
    assert!(tracker.admit_primary(&primary_one));
    assert!(tracker.admit_primary(&primary_two));
    assert_eq!(
        tracker.observe_shadow(&shadow_one),
        ShadowTrustOutcome::OtherPrimaryConfirmed,
        "a delayed shadow counterpart for an older same-timestamp delta must not revoke the newer primary"
    );
}

#[test]
fn runtime_aggregates_shadow_outcomes_by_exact_book_key() {
    let output = tempfile::tempdir().unwrap();
    let config = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
    let mut runtime = PaperMvpRuntime::start(&config, output.path()).unwrap();
    let key = BookKey::new(Venue::Grvt, Ticker::Nvda);
    runtime.record_shadow_outcome(key, ShadowTrustOutcome::CurrentPrimaryConfirmed);
    runtime.record_shadow_outcome(key, ShadowTrustOutcome::OtherPrimaryConfirmed);
    let outcomes = runtime.shadow_trust_outcomes();
    assert_eq!(outcomes.len(), 1);
    assert_eq!(outcomes[0].venue, "Grvt");
    assert_eq!(outcomes[0].ticker, "Nvda");
    assert_eq!(outcomes[0].current_primary_confirmed, 1);
    assert_eq!(outcomes[0].other_primary_confirmed, 1);
}

#[test]
fn source_cursor_is_used_before_shared_timestamp_to_classify_an_old_conflict() {
    let key = BookKey::new(Venue::LighterStandard, Ticker::Mu);
    let primary_one = PaperBookEvent {
        key,
        role: PaperBookRole::Primary,
        generation: 1,
        cursor: 1,
        source_cursor: SequenceCursor::PreviousCurrent {
            previous: 100,
            current: 101,
        },
        snapshot: false,
        bids: vec![Level::new(dec!(100), dec!(1))],
        asks: vec![Level::new(dec!(101), dec!(1))],
        source_event_time_ns: Some(1_000),
        canonical_identity: vec![1],
    };
    let primary_two = PaperBookEvent {
        cursor: 2,
        source_cursor: SequenceCursor::PreviousCurrent {
            previous: 101,
            current: 102,
        },
        canonical_identity: vec![2],
        ..primary_one.clone()
    };
    let mut shadow_one = primary_one.clone();
    shadow_one.role = PaperBookRole::Shadow;
    shadow_one.canonical_identity = vec![9];

    let mut tracker = ShadowTrustTracker::default();
    assert!(tracker.admit_primary(&primary_one));
    assert!(tracker.admit_primary(&primary_two));
    assert_eq!(
        tracker.observe_shadow(&shadow_one),
        ShadowTrustOutcome::OtherPrimaryConflicted
    );
}

#[test]
fn unmatched_source_cursor_can_still_confirm_an_exact_time_aligned_book() {
    let key = BookKey::new(Venue::LighterStandard, Ticker::Sndk);
    let primary = PaperBookEvent {
        key,
        role: PaperBookRole::Primary,
        generation: 1,
        cursor: 1,
        source_cursor: SequenceCursor::PreviousCurrent {
            previous: 100,
            current: 101,
        },
        snapshot: false,
        bids: vec![Level::new(dec!(100), dec!(1))],
        asks: vec![Level::new(dec!(101), dec!(1))],
        source_event_time_ns: Some(1_000),
        canonical_identity: vec![1],
    };
    let mut shadow = primary.clone();
    shadow.role = PaperBookRole::Shadow;
    shadow.source_cursor = SequenceCursor::PreviousCurrent {
        previous: 900,
        current: 901,
    };

    let mut tracker = ShadowTrustTracker::default();
    assert!(tracker.admit_primary(&primary));
    assert_eq!(
        tracker.observe_shadow(&shadow),
        ShadowTrustOutcome::CurrentPrimaryConfirmed
    );
}

#[test]
fn shadow_confirmations_release_primary_books_in_primary_order() {
    let key = BookKey::new(Venue::LighterStandard, Ticker::Nvda);
    let primary_one = PaperBookEvent {
        key,
        role: PaperBookRole::Primary,
        generation: 1,
        cursor: 1,
        source_cursor: SequenceCursor::PreviousCurrent {
            previous: 100,
            current: 101,
        },
        snapshot: false,
        bids: vec![Level::new(dec!(100), dec!(1))],
        asks: vec![Level::new(dec!(101), dec!(1))],
        source_event_time_ns: Some(1_000),
        canonical_identity: vec![1],
    };
    let primary_two = PaperBookEvent {
        cursor: 2,
        source_cursor: SequenceCursor::PreviousCurrent {
            previous: 101,
            current: 102,
        },
        source_event_time_ns: Some(2_000),
        canonical_identity: vec![2],
        ..primary_one.clone()
    };
    let mut shadow_one = primary_one.clone();
    shadow_one.role = PaperBookRole::Shadow;
    let mut shadow_two = primary_two.clone();
    shadow_two.role = PaperBookRole::Shadow;

    let mut tracker = ShadowTrustTracker::default();
    assert!(tracker.admit_primary(&primary_one));
    assert!(tracker.admit_primary(&primary_two));

    assert_eq!(
        tracker.observe_shadow(&shadow_two),
        ShadowTrustOutcome::CurrentPrimaryConfirmed
    );
    assert!(tracker.take_confirmed_primary(key).is_empty());

    assert_eq!(
        tracker.observe_shadow(&shadow_one),
        ShadowTrustOutcome::OtherPrimaryConfirmed
    );
    assert_eq!(
        tracker
            .take_confirmed_primary(key)
            .into_iter()
            .map(|event| event.cursor)
            .collect::<Vec<_>>(),
        vec![1, 2],
        "a later confirmed delta must wait for every earlier primary delta"
    );
}

#[test]
fn duplicate_primary_does_not_consume_a_confirmed_book_cursor() {
    let key = BookKey::new(Venue::Grvt, Ticker::Nvda);
    let primary_one = PaperBookEvent {
        key,
        role: PaperBookRole::Primary,
        generation: 1,
        cursor: 40,
        source_cursor: SequenceCursor::Single { current: 40 },
        snapshot: true,
        bids: vec![Level::new(dec!(100), dec!(1))],
        asks: vec![Level::new(dec!(101), dec!(1))],
        source_event_time_ns: Some(1_000),
        canonical_identity: vec![1],
    };
    let duplicate_one = PaperBookEvent {
        cursor: 41,
        source_cursor: SequenceCursor::Single { current: 41 },
        ..primary_one.clone()
    };
    let primary_two = PaperBookEvent {
        cursor: 42,
        source_cursor: SequenceCursor::Single { current: 42 },
        source_event_time_ns: Some(2_000),
        canonical_identity: vec![2],
        ..primary_one.clone()
    };
    let mut shadow_one = primary_one.clone();
    shadow_one.role = PaperBookRole::Shadow;
    let mut shadow_two = primary_two.clone();
    shadow_two.role = PaperBookRole::Shadow;

    let mut tracker = ShadowTrustTracker::default();
    assert!(tracker.admit_primary(&primary_one));
    assert!(!tracker.admit_primary(&duplicate_one));
    assert!(tracker.admit_primary(&primary_two));

    assert_eq!(
        tracker.observe_shadow(&shadow_one),
        ShadowTrustOutcome::OtherPrimaryConfirmed
    );
    assert_eq!(
        tracker.observe_shadow(&shadow_two),
        ShadowTrustOutcome::CurrentPrimaryConfirmed
    );
    assert_eq!(
        tracker
            .take_confirmed_primary(key)
            .into_iter()
            .map(|event| event.cursor)
            .collect::<Vec<_>>(),
        vec![1, 2],
        "deduplicated primary frames must not create a cursor gap in BookState"
    );
}

#[test]
fn confirmed_snapshot_recovers_from_an_unconfirmed_primary_delta() {
    let key = BookKey::new(Venue::LighterStandard, Ticker::Nvda);
    let initial_snapshot = PaperBookEvent {
        key,
        role: PaperBookRole::Primary,
        generation: 1,
        cursor: 1,
        source_cursor: SequenceCursor::Single { current: 1 },
        snapshot: true,
        bids: vec![Level::new(dec!(100), dec!(1))],
        asks: vec![Level::new(dec!(101), dec!(1))],
        source_event_time_ns: Some(1_000),
        canonical_identity: vec![1],
    };
    let unconfirmed_delta = PaperBookEvent {
        cursor: 2,
        source_cursor: SequenceCursor::Single { current: 2 },
        snapshot: false,
        source_event_time_ns: Some(2_000),
        canonical_identity: vec![2],
        ..initial_snapshot.clone()
    };
    let recovery_snapshot = PaperBookEvent {
        cursor: 3,
        source_cursor: SequenceCursor::Single { current: 3 },
        snapshot: true,
        source_event_time_ns: Some(3_000),
        canonical_identity: vec![3],
        ..initial_snapshot.clone()
    };
    let mut initial_shadow = initial_snapshot.clone();
    initial_shadow.role = PaperBookRole::Shadow;
    let mut recovery_shadow = recovery_snapshot.clone();
    recovery_shadow.role = PaperBookRole::Shadow;

    let mut tracker = ShadowTrustTracker::default();
    assert!(tracker.admit_primary(&initial_snapshot));
    assert_eq!(
        tracker.observe_shadow(&initial_shadow),
        ShadowTrustOutcome::CurrentPrimaryConfirmed
    );
    assert_eq!(
        tracker
            .take_confirmed_primary(key)
            .into_iter()
            .map(|event| event.cursor)
            .collect::<Vec<_>>(),
        vec![1]
    );

    assert!(tracker.admit_primary(&unconfirmed_delta));
    assert!(tracker.admit_primary(&recovery_snapshot));
    assert_eq!(
        tracker.observe_shadow(&recovery_shadow),
        ShadowTrustOutcome::CurrentPrimaryConfirmed
    );
    assert_eq!(
        tracker
            .take_confirmed_primary(key)
            .into_iter()
            .map(|event| (event.cursor, event.snapshot))
            .collect::<Vec<_>>(),
        vec![(3, true)],
        "only a confirmed snapshot may safely supersede an unconfirmed delta"
    );
}

#[test]
fn equal_primary_and_shadow_full_books_bootstrap_a_confirmed_snapshot() {
    let key = BookKey::new(Venue::Grvt, Ticker::Nvda);
    let primary_snapshot = PaperBookEvent {
        key,
        role: PaperBookRole::Primary,
        generation: 1,
        cursor: 1,
        source_cursor: SequenceCursor::Single { current: 10 },
        snapshot: true,
        bids: vec![Level::new(dec!(100), dec!(1))],
        asks: vec![Level::new(dec!(101), dec!(1))],
        source_event_time_ns: Some(1_000),
        canonical_identity: vec![1],
    };
    let shadow_snapshot = PaperBookEvent {
        role: PaperBookRole::Shadow,
        source_cursor: SequenceCursor::Single { current: 9 },
        bids: vec![Level::new(dec!(99), dec!(1))],
        source_event_time_ns: Some(900),
        canonical_identity: vec![9],
        ..primary_snapshot.clone()
    };
    let primary_delta = PaperBookEvent {
        cursor: 2,
        source_cursor: SequenceCursor::Single { current: 11 },
        snapshot: false,
        bids: vec![
            Level::new(dec!(100), dec!(0)),
            Level::new(dec!(99), dec!(1)),
        ],
        asks: vec![],
        source_event_time_ns: Some(2_000),
        canonical_identity: vec![2],
        ..primary_snapshot.clone()
    };
    let mut shadow_delta = primary_delta.clone();
    shadow_delta.role = PaperBookRole::Shadow;

    let mut tracker = ShadowTrustTracker::default();
    assert!(tracker.admit_primary(&primary_snapshot));
    assert_eq!(
        tracker.observe_shadow(&shadow_snapshot),
        ShadowTrustOutcome::Ignored
    );
    assert!(tracker.take_confirmed_primary(key).is_empty());
    assert!(
        tracker
            .take_full_book_consensus_snapshot(key, ShadowTrustOutcome::CurrentPrimaryConfirmed)
            .is_none(),
        "unequal full books must never bootstrap a snapshot"
    );

    assert!(tracker.admit_primary(&primary_delta));
    let outcome = tracker.observe_shadow(&shadow_delta);
    assert_eq!(outcome, ShadowTrustOutcome::CurrentPrimaryConfirmed);

    let consensus = tracker
        .take_full_book_consensus_snapshot(key, outcome)
        .expect("identical independently reconstructed books may establish a real snapshot");
    assert!(consensus.snapshot);
    assert_eq!(consensus.cursor, 2);
    assert_eq!(consensus.bids, vec![Level::new(dec!(99), dec!(1))]);
    assert_eq!(consensus.asks, vec![Level::new(dec!(101), dec!(1))]);
}
#[test]
fn pending_primary_overflow_waits_for_a_new_snapshot() {
    let key = BookKey::new(Venue::LighterStandard, Ticker::Nvda);
    let first = PaperBookEvent {
        key,
        role: PaperBookRole::Primary,
        generation: 1,
        cursor: 1,
        source_cursor: SequenceCursor::Single { current: 1 },
        snapshot: true,
        bids: vec![],
        asks: vec![],
        source_event_time_ns: Some(1_000),
        canonical_identity: vec![0],
    };
    let mut tracker = ShadowTrustTracker::default();
    assert!(tracker.admit_primary(&first));

    for current in 2..=8_192_u64 {
        let delta = PaperBookEvent {
            cursor: current,
            source_cursor: SequenceCursor::Single { current },
            snapshot: false,
            source_event_time_ns: Some(i128::from(current)),
            canonical_identity: current.to_be_bytes().to_vec(),
            ..first.clone()
        };
        assert!(tracker.admit_primary(&delta));
    }

    let overflow = PaperBookEvent {
        cursor: 8_193,
        source_cursor: SequenceCursor::Single { current: 8_193 },
        snapshot: false,
        source_event_time_ns: Some(8_193),
        canonical_identity: 8_193_u64.to_be_bytes().to_vec(),
        ..first.clone()
    };
    assert!(!tracker.admit_primary(&overflow));

    let blocked_delta = PaperBookEvent {
        cursor: 8_194,
        source_cursor: SequenceCursor::Single { current: 8_194 },
        source_event_time_ns: Some(8_194),
        canonical_identity: 8_194_u64.to_be_bytes().to_vec(),
        ..overflow.clone()
    };
    assert!(!tracker.admit_primary(&blocked_delta));

    let recovery_snapshot = PaperBookEvent {
        cursor: 8_195,
        source_cursor: SequenceCursor::Single { current: 8_195 },
        snapshot: true,
        source_event_time_ns: Some(8_195),
        canonical_identity: 8_195_u64.to_be_bytes().to_vec(),
        ..overflow
    };
    assert!(tracker.admit_primary(&recovery_snapshot));
}
