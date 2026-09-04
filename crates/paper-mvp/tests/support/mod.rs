use paper_mvp::{
    CanonicalPair, Direction, EntryDecisionEvidence, EntryDecisionLegEvidence, FxPair,
    FxValuationEvidence, Health, IntentRecord, Level, MonotonicNs, ReferenceMode, ScopeKey, Side,
    StateVersion, Ticker, Venue,
};
use rust_decimal::Decimal;

#[allow(clippy::too_many_arguments)]
pub fn entry_decision(
    trade_id: &str,
    ticker: Ticker,
    direction: Direction,
    quantity: Decimal,
    risk_notional: Decimal,
    reference_bps: Decimal,
    committed_at_ms: i64,
    intents: &[IntentRecord; 2],
) -> EntryDecisionEvidence {
    let expected_sides = match direction {
        Direction::SellLeftBuyRight => [Side::Sell, Side::Buy],
        Direction::BuyLeftSellRight => [Side::Buy, Side::Sell],
    };
    assert_eq!(
        [intents[0].side, intents[1].side],
        expected_sides,
        "fixture direction must agree with entry intent sides"
    );
    let pair = match (intents[0].venue, intents[1].venue) {
        (Venue::HyperliquidXyz, Venue::LighterStandard) => {
            CanonicalPair::HyperliquidXyzLighterStandard
        }
        (Venue::HyperliquidXyz, Venue::Grvt) => CanonicalPair::HyperliquidXyzGrvt,
        (Venue::Grvt, Venue::LighterStandard) => CanonicalPair::GrvtLighterStandard,
        venues => panic!("unsupported ordered fixture venues: {venues:?}"),
    };
    let legs = intents.each_ref().map(|intent| {
        let (bids, asks, execution_price) = match intent.side {
            Side::Sell => (
                vec![Level::new(Decimal::from(100), quantity)],
                vec![Level::new(Decimal::from(101), quantity)],
                Decimal::from(100),
            ),
            Side::Buy => (
                vec![Level::new(Decimal::from(99), quantity)],
                vec![Level::new(Decimal::from(100), quantity)],
                Decimal::from(100),
            ),
        };
        let (quote_asset, fx_pair) = match intent.venue {
            Venue::HyperliquidXyz => ("USDC", FxPair::UsdcUsd),
            Venue::LighterStandard | Venue::Grvt => ("USDT", FxPair::UsdtUsd),
        };
        EntryDecisionLegEvidence {
            intent_id: intent.intent_id.clone(),
            venue: intent.venue,
            side: intent.side,
            quantity,
            bids,
            asks,
            book_health: Health::Healthy,
            book_generation: Some(1),
            book_version: 1,
            book_cursor: Some(1),
            book_source_time_ns: Some(intent.t0_monotonic_ns.saturating_sub(1)),
            book_source_utc_ns: Some(i128::from(intent.t0_monotonic_ns.saturating_sub(1))),
            book_admission_time_ns: Some(intent.t0_monotonic_ns.saturating_sub(1)),
            quote_asset: quote_asset.into(),
            lot_size: Decimal::ONE,
            min_quantity: Decimal::ONE,
            min_notional_usd: Decimal::ONE,
            fx_evidence: FxValuationEvidence::Public {
                pair: fx_pair,
                version: StateVersion(1),
                source_time: Some(MonotonicNs(intent.t0_monotonic_ns.saturating_sub(1))),
                source_utc_ns: Some(i128::from(intent.t0_monotonic_ns.saturating_sub(1))),
                admission_time: MonotonicNs(intent.t0_monotonic_ns.saturating_sub(1)),
                bid_usd_per_quote: Decimal::ONE,
                ask_usd_per_quote: Decimal::ONE,
                selected_rate_usd_per_quote: Decimal::ONE,
            },
            vwap_native: execution_price,
            vwap_usd: execution_price,
            notional_native: execution_price * quantity,
            notional_usd: execution_price * quantity,
            worst_price_native: execution_price,
            limit_price_native: execution_price,
        }
    });
    EntryDecisionEvidence {
        decision_id: format!("decision:{trade_id}"),
        economic_time_ns: intents[0].t0_monotonic_ns,
        wall_time_ms: committed_at_ms,
        scope: ScopeKey::new(pair, ticker),
        session: 1,
        reference_mode: ReferenceMode::Adaptive,
        applied_reference_basis_bps: reference_bps,
        target_quantity: quantity,
        decision_risk_notional_usd: risk_notional,
        gross_convergence_capture_bps: Decimal::ONE,
        open_taker_fees_bps: Decimal::ZERO,
        reserved_close_taker_fees_bps: Decimal::ZERO,
        exit_liquidity_reserve_bps: Decimal::ZERO,
        latency_failure_reserve_bps: Decimal::ZERO,
        funding_reserve_bps: Decimal::ZERO,
        candidate_net_bps: Decimal::ONE,
        account_available: true,
        mutex_available: true,
        legs,
    }
}
