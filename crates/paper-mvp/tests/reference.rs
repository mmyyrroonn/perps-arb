use paper_mvp::{
    ns, CanonicalPair, HistoricalReferenceSeed, MarketSession, ReferenceBasisEstimator,
    ReferenceConfig, ReferenceMode, ReferenceSampleTick, ReferenceScope, ReferenceSeedCatalog,
    SeedSource, StopReason, Ticker,
};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

fn scope(session: MarketSession) -> ReferenceScope {
    ReferenceScope::new(
        Ticker::Nvda,
        CanonicalPair::HyperliquidXyzLighterStandard,
        session,
    )
}

fn tick(n: u64) -> ReferenceSampleTick {
    ReferenceSampleTick::anchored(ns(0), n).unwrap()
}

fn no_seed_config() -> ReferenceConfig {
    ReferenceConfig::default_for_run(ns(0), "model-v1")
}

#[test]
fn zero_mode_is_ready_on_first_tick_and_freezes_exactly_zero() {
    let mut config = no_seed_config();
    config.mode = ReferenceMode::Zero;
    let reference_scope = scope(MarketSession::Regular);
    let mut estimator = ReferenceBasisEstimator::new(config);

    let snapshot = estimator
        .on_sample_tick(reference_scope, tick(1), Some(dec!(123.45)))
        .unwrap();

    assert!(snapshot.ready);
    assert_eq!(snapshot.applied_reference_bps, Some(Decimal::ZERO));
    assert_eq!(
        estimator
            .freeze_for_entry(reference_scope)
            .unwrap()
            .reference_basis_at_entry_bps,
        Decimal::ZERO
    );
}

#[test]
fn zero_mode_invalid_sample_still_emits_ready_zero_snapshot() {
    let mut config = no_seed_config();
    config.mode = ReferenceMode::Zero;
    let reference_scope = scope(MarketSession::Regular);
    let mut estimator = ReferenceBasisEstimator::new(config);

    let snapshot = estimator
        .on_sample_tick(reference_scope, tick(1), None)
        .unwrap();

    assert!(snapshot.ready);
    assert_eq!(snapshot.valid_samples, 0);
    assert_eq!(snapshot.applied_reference_bps, Some(Decimal::ZERO));
    assert_eq!(snapshot.last_attempted_tick_id, 1);
}

#[test]
fn no_seed_becomes_trade_ready_on_exactly_the_sixtieth_valid_tick() {
    let mut estimator = ReferenceBasisEstimator::new(no_seed_config());
    for n in 1..60 {
        let snapshot = estimator
            .sample(scope(MarketSession::Regular), tick(n), dec!(4))
            .unwrap();
        assert!(!snapshot.ready);
        assert_eq!(snapshot.valid_samples, n);
    }

    let snapshot = estimator
        .sample(scope(MarketSession::Regular), tick(60), dec!(4))
        .unwrap();
    assert!(snapshot.ready);
    assert_eq!(snapshot.applied_reference_bps, Some(dec!(4)));
    assert_eq!(snapshot.bootstrap_seed_bps, Some(dec!(4)));
}

#[test]
fn invalid_tick_neither_increments_count_nor_backfills() {
    let mut estimator = ReferenceBasisEstimator::new(no_seed_config());
    assert_eq!(
        estimator
            .sample(scope(MarketSession::Regular), tick(1), dec!(1))
            .unwrap()
            .valid_samples,
        1
    );
    assert_eq!(
        estimator
            .skip_invalid(scope(MarketSession::Regular), tick(2))
            .unwrap()
            .valid_samples,
        1
    );
    let next = estimator
        .sample(scope(MarketSession::Regular), tick(3), dec!(3))
        .unwrap();
    assert_eq!(next.valid_samples, 2);
    assert_eq!(next.last_attempted_tick_id, 3);
}

#[test]
fn configured_seed_is_ready_on_first_valid_sample_and_stays_fixed_through_fifty_nine() {
    let reference_scope = scope(MarketSession::Regular);
    let mut catalog = ReferenceSeedCatalog::default();
    catalog.insert_pair_default(reference_scope.pair, reference_scope.session, dec!(2.5));
    let mut estimator = ReferenceBasisEstimator::with_seed_catalog(no_seed_config(), catalog);

    for n in 1..60 {
        let snapshot = estimator
            .sample(reference_scope, tick(n), dec!(20))
            .unwrap();
        assert!(snapshot.ready);
        assert_eq!(snapshot.applied_reference_bps, Some(dec!(2.5)));
        assert_eq!(snapshot.seed_source, Some(SeedSource::PairConfig));
    }
}

#[test]
fn historical_successful_run_seed_has_priority_over_ticker_and_pair_config() {
    let reference_scope = scope(MarketSession::Regular);
    let mut catalog = ReferenceSeedCatalog::default();
    catalog.insert_pair_default(reference_scope.pair, reference_scope.session, dec!(1));
    catalog.insert_ticker_override(reference_scope.ticker, reference_scope.session, dec!(2));
    catalog.insert_historical(HistoricalReferenceSeed {
        scope: reference_scope,
        model_version: "model-v1".to_owned(),
        age_calendar_days: 3,
        planned_stop: true,
        stop_reason: StopReason::Duration,
        valid_samples: 600,
        reference_bps: dec!(3),
    });

    let mut estimator = ReferenceBasisEstimator::with_seed_catalog(no_seed_config(), catalog);
    let snapshot = estimator
        .sample(reference_scope, tick(1), dec!(10))
        .unwrap();
    assert_eq!(snapshot.applied_reference_bps, Some(dec!(3)));
    assert_eq!(snapshot.seed_source, Some(SeedSource::SuccessfulRun));
}

#[test]
fn samples_are_isolated_by_session() {
    let mut config = no_seed_config();
    config.bootstrap_samples = 2;
    config.full_transition_samples = 3;
    let mut estimator = ReferenceBasisEstimator::new(config);

    estimator
        .sample(scope(MarketSession::PreMarket), tick(1), dec!(1))
        .unwrap();
    estimator
        .sample(scope(MarketSession::PreMarket), tick(2), dec!(3))
        .unwrap();
    let regular = estimator
        .sample(scope(MarketSession::Regular), tick(3), dec!(100))
        .unwrap();

    assert_eq!(
        estimator
            .state(&scope(MarketSession::PreMarket))
            .unwrap()
            .valid_samples,
        2
    );
    assert_eq!(regular.valid_samples, 1);
    assert!(!regular.ready);
}

#[test]
fn bootstrap_median_and_mad_are_exact_decimal_statistics() {
    let mut config = no_seed_config();
    config.bootstrap_samples = 3;
    config.full_transition_samples = 4;
    let mut estimator = ReferenceBasisEstimator::new(config);
    let reference_scope = scope(MarketSession::Regular);

    estimator.sample(reference_scope, tick(1), dec!(1)).unwrap();
    estimator.sample(reference_scope, tick(2), dec!(2)).unwrap();
    let snapshot = estimator
        .sample(reference_scope, tick(3), dec!(100))
        .unwrap();

    assert_eq!(snapshot.bootstrap_seed_bps, Some(dec!(2)));
    assert_eq!(snapshot.rolling_median_bps, Some(dec!(2)));
    assert_eq!(snapshot.rolling_mad_bps, Some(dec!(1)));
}

#[test]
fn full_transition_target_equals_rolling_median() {
    let mut config = no_seed_config();
    config.bootstrap_samples = 2;
    config.full_transition_samples = 4;
    let mut estimator = ReferenceBasisEstimator::new(config);
    let reference_scope = scope(MarketSession::Regular);

    estimator.sample(reference_scope, tick(1), dec!(0)).unwrap();
    estimator.sample(reference_scope, tick(2), dec!(0)).unwrap();
    estimator
        .sample(reference_scope, tick(3), dec!(10))
        .unwrap();
    let snapshot = estimator
        .sample(reference_scope, tick(4), dec!(10))
        .unwrap();

    assert_eq!(snapshot.rolling_median_bps, Some(dec!(5)));
    assert_eq!(snapshot.target_reference_bps, Some(dec!(5)));
}

#[test]
fn reference_move_is_clamped_to_true_elapsed_time() {
    let reference_scope = scope(MarketSession::Regular);
    let mut config = no_seed_config();
    config.bootstrap_samples = 1;
    config.full_transition_samples = 2;
    let mut catalog = ReferenceSeedCatalog::default();
    catalog.insert_pair_default(reference_scope.pair, reference_scope.session, dec!(0));
    let mut estimator = ReferenceBasisEstimator::with_seed_catalog(config, catalog);

    estimator
        .sample(reference_scope, tick(1), dec!(100))
        .unwrap();
    let snapshot = estimator
        .sample(reference_scope, tick(2), dec!(100))
        .unwrap();

    assert_eq!(snapshot.target_reference_bps, Some(dec!(100)));
    assert_eq!(
        snapshot.applied_reference_bps,
        Some(Decimal::ONE / Decimal::from(60u64))
    );
}

#[test]
fn frozen_entry_reference_does_not_move_with_later_samples() {
    let reference_scope = scope(MarketSession::Regular);
    let mut config = no_seed_config();
    config.bootstrap_samples = 1;
    config.full_transition_samples = 2;
    let mut catalog = ReferenceSeedCatalog::default();
    catalog.insert_pair_default(reference_scope.pair, reference_scope.session, dec!(2));
    let mut estimator = ReferenceBasisEstimator::with_seed_catalog(config, catalog);

    estimator
        .sample(reference_scope, tick(1), dec!(10))
        .unwrap();
    let frozen = estimator.freeze_for_entry(reference_scope).unwrap();
    estimator
        .sample(reference_scope, tick(2), dec!(100))
        .unwrap();

    assert_eq!(frozen.reference_basis_at_entry_bps, dec!(2));
    assert_ne!(
        estimator
            .state(&reference_scope)
            .unwrap()
            .applied_reference_bps,
        Some(frozen.reference_basis_at_entry_bps)
    );
}

#[test]
fn reference_ticks_are_anchored_to_run_start_and_one_second_intervals() {
    let tick = ReferenceSampleTick::anchored(ns(5_000_000_000), 3).unwrap();
    assert_eq!(tick.id, 3);
    assert_eq!(tick.economic_time, ns(8_000_000_000));
    assert!(ReferenceSampleTick::anchored(ns(0), 0).is_err());
}
