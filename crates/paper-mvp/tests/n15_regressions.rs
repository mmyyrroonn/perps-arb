use paper_mvp::{
    ns, AsOfBooks, AuthoritativeEvent, AuthoritativeEventSequencer, BookError, BookKey, BookState,
    BookUpdate, BookVersion, Level, PaperMvpConfig, PendingBookPin, SequencerError,
    StablecoinUsdMode, Ticker, Venue, MIN_BOOK_RETENTION,
};
use rust_decimal_macros::dec;

#[test]
fn stablecoin_mode_parses_explicit_parity_and_public_fx() {
    let source = include_str!("../../../config/paper_mvp.toml");
    let without_mode = source
        .lines()
        .filter(|line| !line.starts_with("stablecoin_usd_mode ="))
        .collect::<Vec<_>>()
        .join("\n");

    let parity =
        PaperMvpConfig::from_toml_str(&format!("stablecoin_usd_mode = \"parity\"\n{without_mode}"))
            .unwrap();
    let public_fx = PaperMvpConfig::from_toml_str(&format!(
        "stablecoin_usd_mode = \"public_fx\"\n{without_mode}"
    ))
    .unwrap();

    assert_eq!(parity.config.stablecoin_usd_mode, StablecoinUsdMode::Parity);
    assert_eq!(
        public_fx.config.stablecoin_usd_mode,
        StablecoinUsdMode::PublicFx
    );
}

#[test]
fn stablecoin_mode_omitted_historical_config_defaults_to_public_fx() {
    let source = include_str!("../../../config/paper_mvp.toml");
    let historical = source
        .lines()
        .filter(|line| !line.starts_with("stablecoin_usd_mode ="))
        .collect::<Vec<_>>()
        .join("\n");

    let effective = PaperMvpConfig::from_toml_str(&historical).unwrap();

    assert_eq!(
        effective.config.stablecoin_usd_mode,
        StablecoinUsdMode::PublicFx
    );
}

#[test]
fn stablecoin_mode_participates_in_the_effective_config_hash() {
    let source = include_str!("../../../config/paper_mvp.toml");
    let without_mode = source
        .lines()
        .filter(|line| !line.starts_with("stablecoin_usd_mode ="))
        .collect::<Vec<_>>()
        .join("\n");
    let parity =
        PaperMvpConfig::from_toml_str(&format!("stablecoin_usd_mode = \"parity\"\n{without_mode}"))
            .unwrap();
    let public_fx = PaperMvpConfig::from_toml_str(&format!(
        "stablecoin_usd_mode = \"public_fx\"\n{without_mode}"
    ))
    .unwrap();

    assert_ne!(parity.hash_hex, public_fx.hash_hex);
}

fn key() -> BookKey {
    BookKey::new(Venue::HyperliquidXyz, Ticker::Nvda)
}

fn snapshot(cursor: u64, bid: i64, ask: i64) -> BookUpdate {
    BookUpdate::snapshot(
        1,
        cursor,
        vec![Level::new(bid.into(), dec!(1))],
        vec![Level::new(ask.into(), dec!(1))],
    )
}

#[test]
fn rolling_pending_pin_advances_to_latest_pre_deadline_and_ignores_post_deadline() {
    let mut sequencer = AuthoritativeEventSequencer::new();
    sequencer.push(AuthoritativeEvent::book_update_ingress(
        ns(0),
        key(),
        snapshot(1, 100, 101),
    ));
    sequencer.try_drain_through(ns(0)).unwrap();
    sequencer.reconcile_pending_book_pins(&[PendingBookPin {
        intent_id: "entry-a".into(),
        key: key(),
        deadline: ns(1_000_000_000),
    }]);

    sequencer.push(AuthoritativeEvent::book_update_ingress(
        ns(900_000_000),
        key(),
        snapshot(2, 102, 103),
    ));
    sequencer.push(AuthoritativeEvent::book_update_ingress(
        ns(1_100_000_000),
        key(),
        snapshot(3, 104, 105),
    ));
    sequencer.push(AuthoritativeEvent::checkpoint(
        ns(MIN_BOOK_RETENTION.0 + 2_000_000_000),
        "prune-with-pin",
    ));
    sequencer.try_drain().unwrap();

    assert_eq!(
        sequencer
            .as_of_books()
            .at_or_before(&key(), ns(1_000_000_000))
            .map(|book| book.version()),
        Some(BookVersion(2)),
        "the rolling pin must advance to the newest version admitted before its deadline"
    );
    assert_eq!(
        sequencer.book_state(&key()).map(|book| book.version()),
        Some(BookVersion(3)),
        "a post-deadline update remains current but must not replace the pinned deadline view"
    );

    sequencer.reconcile_pending_book_pins(&[]);
    sequencer.push(AuthoritativeEvent::checkpoint(
        ns(2 * MIN_BOOK_RETENTION.0 + 3_000_000_000),
        "prune-after-resolution",
    ));
    sequencer.try_drain().unwrap();
    assert!(sequencer
        .as_of_books()
        .at_or_before(&key(), ns(1_000_000_000))
        .is_none());
    assert_eq!(
        sequencer
            .as_of_books()
            .at_or_before(&key(), ns(u64::MAX))
            .map(|book| book.version()),
        Some(BookVersion(3)),
        "quiet books must retain their latest view even after ordinary retention expires"
    );
}

#[test]
fn invalid_later_book_update_rolls_back_and_requeues_the_complete_time_slice() {
    let mut sequencer = AuthoritativeEventSequencer::new();
    sequencer.push(AuthoritativeEvent::book_update_ingress(
        ns(10),
        key(),
        snapshot(1, 100, 101),
    ));
    sequencer.push(AuthoritativeEvent::book_update_ingress(
        ns(10),
        key(),
        BookUpdate::delta(1, 2, vec![Level::new(dec!(102), dec!(1))], vec![]),
    ));

    assert_eq!(
        sequencer.try_drain().unwrap_err(),
        SequencerError::Book(BookError::CrossedBook)
    );
    assert!(sequencer.book_state(&key()).is_none());
    assert!(sequencer
        .as_of_books()
        .at_or_before(&key(), ns(10))
        .is_none());
    assert_eq!(sequencer.next_economic_time(), Some(ns(10)));
}

#[test]
fn same_key_multi_update_slice_retains_each_intermediate_as_of_version() {
    let mut sequencer = AuthoritativeEventSequencer::new();
    sequencer.push(AuthoritativeEvent::book_update_ingress(
        ns(10),
        key(),
        snapshot(1, 100, 101),
    ));
    sequencer.push(AuthoritativeEvent::book_update_ingress(
        ns(10),
        key(),
        snapshot(2, 102, 103),
    ));
    sequencer.try_drain().unwrap();

    assert_eq!(
        sequencer.as_of_books().retained_versions(&key()),
        vec![BookVersion(1), BookVersion(2)]
    );
}

#[test]
fn shared_deadline_pins_release_independently_and_never_fall_forward() {
    let mut sequencer = AuthoritativeEventSequencer::new();
    let pins = [
        PendingBookPin {
            intent_id: "entry-a".into(),
            key: key(),
            deadline: ns(1_000_000_000),
        },
        PendingBookPin {
            intent_id: "entry-b".into(),
            key: key(),
            deadline: ns(1_000_000_000),
        },
    ];
    sequencer.reconcile_pending_book_pins(&pins);
    sequencer.push(AuthoritativeEvent::book_update_ingress(
        ns(900_000_000),
        key(),
        snapshot(1, 100, 101),
    ));
    sequencer.push(AuthoritativeEvent::book_update_ingress(
        ns(1_100_000_000),
        key(),
        snapshot(2, 102, 103),
    ));
    sequencer.push(AuthoritativeEvent::checkpoint(
        ns(MIN_BOOK_RETENTION.0 + 2_000_000_000),
        "two-pins",
    ));
    sequencer.try_drain().unwrap();

    sequencer.reconcile_pending_book_pins(&pins[1..]);
    sequencer.push(AuthoritativeEvent::checkpoint(
        ns(MIN_BOOK_RETENTION.0 + 3_000_000_000),
        "one-pin",
    ));
    sequencer.try_drain().unwrap();
    assert_eq!(
        sequencer
            .as_of_books()
            .at_or_before(&key(), ns(1_000_000_000))
            .map(|book| book.version()),
        Some(BookVersion(1))
    );

    sequencer.reconcile_pending_book_pins(&[]);
    sequencer.push(AuthoritativeEvent::checkpoint(
        ns(2 * MIN_BOOK_RETENTION.0 + 4_000_000_000),
        "no-pins",
    ));
    sequencer.try_drain().unwrap();
    assert!(sequencer
        .as_of_books()
        .at_or_before(&key(), ns(1_000_000_000))
        .is_none());

    let mut missing = AuthoritativeEventSequencer::new();
    missing.reconcile_pending_book_pins(&[PendingBookPin {
        intent_id: "missing".into(),
        key: key(),
        deadline: ns(1_000_000_000),
    }]);
    missing.push(AuthoritativeEvent::book_update_ingress(
        ns(1_100_000_000),
        key(),
        snapshot(1, 100, 101),
    ));
    missing.push(AuthoritativeEvent::checkpoint(
        ns(MIN_BOOK_RETENTION.0 + 2_000_000_000),
        "missing-predeadline",
    ));
    missing.try_drain().unwrap();
    assert!(missing
        .as_of_books()
        .at_or_before(&key(), ns(1_000_000_000))
        .is_none());
}

#[test]
fn explicit_old_version_pin_survives_with_latest_then_releases_independently() {
    let mut first = BookState::new(key());
    first.apply_snapshot(snapshot(1, 100, 101), ns(0)).unwrap();
    let old_version = first.version();
    let mut latest = first.clone();
    latest.apply_snapshot(snapshot(2, 102, 103), ns(1)).unwrap();
    let latest_version = latest.version();

    let mut books = AsOfBooks::new(ns(1));
    books.record_state(first).unwrap();
    books.record_state(latest).unwrap();
    books.pin(key(), old_version);
    books.prune(ns(MIN_BOOK_RETENTION.0 + 2));
    assert_eq!(
        books.retained_versions(&key()),
        vec![old_version, latest_version]
    );

    books.unpin(key(), old_version);
    books.prune(ns(2 * MIN_BOOK_RETENTION.0 + 3));
    assert_eq!(
        books.retained_versions(&key()),
        vec![latest_version],
        "unpin removes only the expired old view while quiet latest remains"
    );
    assert_eq!(
        books
            .at_or_before(&key(), ns(u64::MAX))
            .map(|book| book.version()),
        Some(latest_version)
    );
}
