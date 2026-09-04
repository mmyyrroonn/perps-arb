use paper_mvp::{
    ns, Candidate, CanonicalPair, Capacity, CapacityQuote, CapacityStatus, Direction, EpisodeBatch,
    EpisodeObservation, EpisodeTransitionKind, EvaluationBatchId, MarketSession,
    OpportunityEpisodeEngine, OriginSequencerItemKey, ReasonCode, ScopeKey, Ticker,
};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::collections::BTreeMap;

fn candidate(direction: Direction, net: Decimal, eligible: bool) -> Candidate {
    let bucket = CapacityQuote {
        capacity: Capacity::Usd10k,
        status: if eligible {
            CapacityStatus::Available
        } else {
            CapacityStatus::UnavailableInsufficientDepth
        },
        quantity: dec!(50),
        decision_risk_notional_usd: dec!(10_000),
        normalized_mid_left_usd: Some(dec!(200)),
        normalized_mid_right_usd: Some(dec!(199)),
        entry_notional_left_usd: Some(dec!(10_000)),
        entry_notional_right_usd: Some(dec!(9_950)),
        entry_left: None,
        entry_right: None,
        executable_entry_basis_bps: Some(dec!(5)),
        gross_convergence_capture_bps: Some(dec!(6)),
        open_taker_fees_bps: Some(dec!(1)),
        reserved_close_taker_fees_bps: Some(dec!(1)),
        exit_liquidity_reserve_bps: Some(dec!(1)),
        latency_failure_reserve_bps: Some(dec!(0)),
        funding_reserve_bps: Some(dec!(0)),
        candidate_net_bps: Some(net),
    };
    Candidate {
        direction,
        buckets: BTreeMap::from([
            (Capacity::Usd1k, bucket.clone()),
            (Capacity::Usd5k, bucket.clone()),
            (Capacity::Usd10k, bucket.clone()),
            (Capacity::Usd20k, bucket),
        ]),
        market_eligible_10k: eligible && net > Decimal::ZERO,
    }
}

fn batch_id(time: u64) -> EvaluationBatchId {
    EvaluationBatchId {
        economic_time: ns(time),
        origins: vec![OriginSequencerItemKey::Ingress { global_seq: time }],
    }
}

fn observation(
    pair: CanonicalPair,
    direction: Direction,
    net: Decimal,
    eligible: bool,
) -> EpisodeObservation {
    EpisodeObservation {
        scope: ScopeKey::new(pair, Ticker::Nvda),
        session: MarketSession::Regular,
        candidate: candidate(direction, net, eligible),
        reference_basis_bps: dec!(2),
        signed_mid_basis_bps: Some(dec!(5)),
        account_available: true,
        mutex_available: true,
        survived_execution_latency: None,
    }
}

fn batch(time: u64, observations: Vec<EpisodeObservation>) -> EpisodeBatch {
    EpisodeBatch {
        batch_id: batch_id(time),
        observations,
        run_stopping: false,
    }
}

#[test]
fn two_directions_create_two_market_episodes_but_only_best_may_attempt_entry() {
    let mut engine = OpportunityEpisodeEngine::new("run-1");
    let out = engine.evaluate_batch(batch(
        100,
        vec![
            observation(
                CanonicalPair::HyperliquidXyzGrvt,
                Direction::SellLeftBuyRight,
                dec!(8),
                true,
            ),
            observation(
                CanonicalPair::HyperliquidXyzGrvt,
                Direction::BuyLeftSellRight,
                dec!(5),
                true,
            ),
        ],
    ));
    assert_eq!(out.episodes_created(), 2);
    assert_eq!(out.entry_attempts.len(), 1);
    assert_eq!(out.entry_attempts[0].direction, Direction::SellLeftBuyRight);
    assert_eq!(
        out.not_traded_reason(Direction::BuyLeftSellRight),
        Some(ReasonCode::PairDirectionConflict)
    );
}

#[test]
fn cross_pair_arbitration_is_edge_descending_and_mutex_conflicts_consume_attempt() {
    let mut engine = OpportunityEpisodeEngine::new("run-1");
    let out = engine.evaluate_batch(batch(
        100,
        vec![
            observation(
                CanonicalPair::HyperliquidXyzGrvt,
                Direction::SellLeftBuyRight,
                dec!(7),
                true,
            ),
            observation(
                CanonicalPair::HyperliquidXyzLighterStandard,
                Direction::SellLeftBuyRight,
                dec!(9),
                true,
            ),
        ],
    ));
    assert_eq!(out.entry_attempts.len(), 1);
    assert_eq!(
        out.entry_attempts[0].scope.pair,
        CanonicalPair::HyperliquidXyzLighterStandard
    );
    assert!(out
        .rejections
        .values()
        .any(|reason| *reason == ReasonCode::MutexConflict));

    let again = engine.evaluate_batch(batch(
        101,
        vec![observation(
            CanonicalPair::HyperliquidXyzGrvt,
            Direction::SellLeftBuyRight,
            dec!(10),
            true,
        )],
    ));
    assert!(again.entry_attempts.is_empty());
}

#[test]
fn episode_ends_then_requires_a_noneligible_observation_before_rearming() {
    let mut engine = OpportunityEpisodeEngine::new("run-1");
    let first = engine.evaluate_batch(batch(
        100,
        vec![observation(
            CanonicalPair::GrvtLighterStandard,
            Direction::SellLeftBuyRight,
            dec!(3),
            true,
        )],
    ));
    let first_id = first.entry_attempts[0].episode_id.clone();
    let ended = engine.evaluate_batch(batch(
        101,
        vec![observation(
            CanonicalPair::GrvtLighterStandard,
            Direction::SellLeftBuyRight,
            dec!(0),
            false,
        )],
    ));
    assert!(ended.transitions.iter().any(|transition| {
        transition.kind == EpisodeTransitionKind::Ended && transition.episode_id == first_id
    }));
    let rearmed = engine.evaluate_batch(batch(
        102,
        vec![observation(
            CanonicalPair::GrvtLighterStandard,
            Direction::SellLeftBuyRight,
            dec!(4),
            true,
        )],
    ));
    assert_eq!(rearmed.episodes_created(), 1);
    assert_ne!(rearmed.entry_attempts[0].episode_id, first_id);
}

#[test]
fn event_driven_duration_caps_each_gap_at_two_seconds() {
    let mut engine = OpportunityEpisodeEngine::new("run-1");
    engine.evaluate_batch(batch(
        1_000_000_000,
        vec![observation(
            CanonicalPair::HyperliquidXyzGrvt,
            Direction::SellLeftBuyRight,
            dec!(3),
            true,
        )],
    ));
    engine.evaluate_batch(batch(
        11_000_000_000,
        vec![observation(
            CanonicalPair::HyperliquidXyzGrvt,
            Direction::SellLeftBuyRight,
            dec!(2),
            true,
        )],
    ));
    let episode = engine.active_episodes().next().unwrap();
    assert_eq!(episode.profitable_duration_ms, 2_000);
    assert_eq!(episode.executable_duration_ms, 2_000);
}

#[test]
fn capacity_snapshots_track_start_max_and_end() {
    let mut engine = OpportunityEpisodeEngine::new("run-1");
    engine.evaluate_batch(batch(
        100,
        vec![observation(
            CanonicalPair::HyperliquidXyzGrvt,
            Direction::SellLeftBuyRight,
            dec!(3),
            true,
        )],
    ));
    engine.evaluate_batch(batch(
        101,
        vec![observation(
            CanonicalPair::HyperliquidXyzGrvt,
            Direction::SellLeftBuyRight,
            dec!(8),
            true,
        )],
    ));
    engine.evaluate_batch(batch(
        102,
        vec![observation(
            CanonicalPair::HyperliquidXyzGrvt,
            Direction::SellLeftBuyRight,
            dec!(0),
            false,
        )],
    ));
    let episode = engine.completed_episodes().next().unwrap();
    assert_eq!(episode.start_edge_bps, dec!(3));
    assert_eq!(episode.max_edge_bps, dec!(8));
    assert_eq!(episode.end_edge_bps, Some(dec!(0)));
    assert_eq!(episode.start_capacity.len(), 4);
    assert_eq!(episode.max_capacity.len(), 4);
    assert_eq!(episode.end_capacity.as_ref().unwrap().len(), 4);
}

#[test]
fn survived_latency_remains_null_until_known_and_then_is_sticky() {
    let mut engine = OpportunityEpisodeEngine::new("run-1");
    engine.evaluate_batch(batch(
        100,
        vec![observation(
            CanonicalPair::HyperliquidXyzGrvt,
            Direction::SellLeftBuyRight,
            dec!(3),
            true,
        )],
    ));
    assert_eq!(
        engine
            .active_episodes()
            .next()
            .unwrap()
            .survived_execution_latency,
        None
    );
    let mut known = observation(
        CanonicalPair::HyperliquidXyzGrvt,
        Direction::SellLeftBuyRight,
        dec!(2),
        true,
    );
    known.survived_execution_latency = Some(false);
    engine.evaluate_batch(batch(101, vec![known]));
    assert_eq!(
        engine
            .active_episodes()
            .next()
            .unwrap()
            .survived_execution_latency,
        Some(false)
    );
}
