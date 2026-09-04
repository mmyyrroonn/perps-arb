use paper_mvp::{
    ns, price_candidate, BookKey, BookState, BookUpdate, Capacity, CapacityStatus, Direction,
    FundingCalendarSnapshot, FxPair, FxValuationEvidence, InstrumentPricingMeta, Level,
    PaperMvpConfig, PricingInputs, PricingLegInput, ReferenceMode, Side, StablecoinUsdMode,
    StablecoinValuator, StateVersion, Ticker, Venue, VenuePricingTerms,
};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::collections::BTreeMap;

fn book(venue: Venue, bids: &[(Decimal, Decimal)], asks: &[(Decimal, Decimal)]) -> BookState {
    let mut state = BookState::new(BookKey::new(venue, Ticker::Nvda));
    state
        .apply_snapshot(
            BookUpdate::snapshot(
                1,
                1,
                bids.iter().map(|(p, q)| Level::new(*p, *q)).collect(),
                asks.iter().map(|(p, q)| Level::new(*p, *q)).collect(),
            )
            .with_source_time(ns(1)),
            ns(1),
        )
        .unwrap();
    state
}

fn terms() -> BTreeMap<Venue, VenuePricingTerms> {
    BTreeMap::from([
        (Venue::HyperliquidXyz, VenuePricingTerms::new(dec!(0.9), 50)),
        (Venue::LighterStandard, VenuePricingTerms::new(dec!(0), 300)),
        (Venue::Grvt, VenuePricingTerms::new(dec!(4.5), 50)),
    ])
}

fn public_fx(pair: FxPair, bid: Decimal, ask: Decimal, selected: Decimal) -> FxValuationEvidence {
    FxValuationEvidence::Public {
        pair,
        version: StateVersion(1),
        source_time: Some(ns(1)),
        source_utc_ns: Some(1),
        admission_time: ns(1),
        bid_usd_per_quote: bid,
        ask_usd_per_quote: ask,
        selected_rate_usd_per_quote: selected,
    }
}

fn fixture_inputs() -> PricingInputs {
    let a = PricingLegInput {
        venue: Venue::HyperliquidXyz,
        book: book(
            Venue::HyperliquidXyz,
            &[(dec!(202), dec!(100))],
            &[(dec!(203), dec!(100))],
        ),
        metadata: InstrumentPricingMeta::new(dec!(1), dec!(1), dec!(1)),
        fx: public_fx(FxPair::UsdcUsd, Decimal::ONE, Decimal::ONE, Decimal::ONE),
    };
    let b = PricingLegInput {
        venue: Venue::LighterStandard,
        book: book(
            Venue::LighterStandard,
            &[(dec!(198), dec!(100))],
            &[(dec!(199), dec!(100))],
        ),
        metadata: InstrumentPricingMeta::new(dec!(1), dec!(1), dec!(1)),
        fx: public_fx(FxPair::UsdcUsd, Decimal::ONE, Decimal::ONE, Decimal::ONE),
    };
    PricingInputs {
        left: a,
        right: b,
        reference_basis_bps: Decimal::ZERO,
        observation_time_ms: 1_000,
        max_hold_ms: 30_000,
        venue_terms: terms(),
        funding: FundingCalendarSnapshot::available(BTreeMap::new()),
        latency_failure_reserve_bps: Decimal::ZERO,
    }
}

#[test]
fn common_quantity_is_mid_based_and_never_shrinks_to_depth() {
    let quote = price_candidate(&fixture_inputs(), Direction::SellLeftBuyRight).unwrap();
    let bucket = &quote.buckets[&Capacity::Usd10k];
    assert_eq!(bucket.quantity, dec!(49));
    assert_eq!(bucket.status, CapacityStatus::Available);
}

#[test]
fn market_entry_must_clear_exit_tolerance_not_only_zero_net() {
    let mut input = fixture_inputs();
    input.left.book = book(
        Venue::HyperliquidXyz,
        &[(dec!(200.10), dec!(100))],
        &[(dec!(200.11), dec!(100))],
    );
    input.right.book = book(
        Venue::LighterStandard,
        &[(dec!(200.04), dec!(100))],
        &[(dec!(200.05), dec!(100))],
    );

    let quote = price_candidate(&input, Direction::SellLeftBuyRight).unwrap();
    let bucket = &quote.buckets[&Capacity::Usd10k];
    let net = bucket.candidate_net_bps.unwrap();
    assert!(net > Decimal::ZERO && net < dec!(0.5));
    assert!(
        !quote.market_eligible_10k,
        "a net edge below the 0.5bp exit tolerance must not create an entry"
    );
}

#[test]
fn insufficient_entry_depth_does_not_shrink_the_mid_based_quantity() {
    let mut input = fixture_inputs();
    input.left.book = book(
        Venue::HyperliquidXyz,
        &[(dec!(202), dec!(10))],
        &[(dec!(203), dec!(100))],
    );
    let quote = price_candidate(&input, Direction::SellLeftBuyRight).unwrap();
    let bucket = &quote.buckets[&Capacity::Usd10k];
    assert_eq!(bucket.quantity, dec!(49));
    assert_eq!(bucket.status, CapacityStatus::UnavailableInsufficientDepth);
}

#[test]
fn available_bucket_exposes_native_vwap_notional_and_worst_entry_level() {
    let mut input = fixture_inputs();
    input.left.book = book(
        Venue::HyperliquidXyz,
        &[(dec!(202), dec!(25)), (dec!(201), dec!(30))],
        &[(dec!(203), dec!(20)), (dec!(204), dec!(40))],
    );

    let sell = price_candidate(&input, Direction::SellLeftBuyRight).unwrap();
    let left = sell.buckets[&Capacity::Usd10k].entry_left.as_ref().unwrap();
    assert_eq!(left.worst_price_native, dec!(201));
    assert_eq!(
        left.notional_native,
        dec!(202) * dec!(25) + dec!(201) * dec!(24)
    );
    assert_eq!(left.vwap_native, left.notional_native / dec!(49));

    let buy = price_candidate(&input, Direction::BuyLeftSellRight).unwrap();
    let left = buy.buckets[&Capacity::Usd10k].entry_left.as_ref().unwrap();
    assert_eq!(left.worst_price_native, dec!(204));
    assert_eq!(
        left.notional_native,
        dec!(203) * dec!(20) + dec!(204) * dec!(29)
    );
    assert_eq!(left.vwap_native, left.notional_native / dec!(49));
}

#[test]
fn reverse_fok_failure_makes_capacity_ineligible() {
    let mut input = fixture_inputs();
    input.left.book = book(
        Venue::HyperliquidXyz,
        &[(dec!(202), dec!(100))],
        &[(dec!(203), dec!(10))],
    );
    let quote = price_candidate(&input, Direction::SellLeftBuyRight).unwrap();
    assert_eq!(
        quote.buckets[&Capacity::Usd10k].status,
        CapacityStatus::UnavailableInsufficientDepth
    );
}

#[test]
fn common_lot_rounding_must_be_expressible_on_both_venues() {
    let mut input = fixture_inputs();
    input.left.metadata.lot_size = dec!(0.1);
    input.right.metadata.lot_size = dec!(0.25);
    let quote = price_candidate(&input, Direction::SellLeftBuyRight).unwrap();
    assert_eq!(quote.buckets[&Capacity::Usd1k].quantity, dec!(4.5));
}

#[test]
fn sell_uses_fx_bid_and_buy_uses_fx_ask() {
    let mut input = fixture_inputs();
    input.left.fx = public_fx(FxPair::UsdcUsd, dec!(0.99), dec!(1.01), dec!(0.99));
    input.right.fx = public_fx(FxPair::UsdcUsd, dec!(0.98), dec!(1.02), dec!(1.02));
    let quote = price_candidate(&input, Direction::SellLeftBuyRight).unwrap();
    let bucket = &quote.buckets[&Capacity::Usd1k];
    assert_eq!(
        bucket.entry_notional_left_usd,
        Some(dec!(202) * dec!(4) * dec!(0.99))
    );
    assert_eq!(
        bucket.entry_notional_right_usd,
        Some(dec!(199) * dec!(4) * dec!(1.02))
    );
}

#[test]
fn parity_decision_pricing_uses_exact_one_without_public_fx_marks() {
    let effective =
        PaperMvpConfig::from_toml_str(include_str!("../../../config/paper_mvp.toml")).unwrap();
    assert_eq!(
        effective.config.stablecoin_usd_mode,
        StablecoinUsdMode::Parity
    );
    let valuator = StablecoinValuator::new(StablecoinUsdMode::Parity);
    let mut input = fixture_inputs();
    input.left.fx = valuator
        .evidence_at(
            Venue::HyperliquidXyz,
            Side::Sell,
            ns(10_000_000_000),
            true,
            ns(5_000_000_000),
        )
        .unwrap();
    input.right.fx = valuator
        .evidence_at(
            Venue::LighterStandard,
            Side::Buy,
            ns(10_000_000_000),
            true,
            ns(5_000_000_000),
        )
        .unwrap();

    let quote = price_candidate(&input, Direction::SellLeftBuyRight).unwrap();
    let bucket = &quote.buckets[&Capacity::Usd1k];
    assert_eq!(input.left.fx.selected_rate_usd_per_quote(), Decimal::ONE);
    assert_eq!(input.right.fx.selected_rate_usd_per_quote(), Decimal::ONE);
    assert_eq!(bucket.entry_notional_left_usd, Some(dec!(202) * dec!(4)));
    assert_eq!(bucket.entry_notional_right_usd, Some(dec!(199) * dec!(4)));
}

#[test]
fn fee_bps_use_decision_risk_notional_as_denominator() {
    let quote = price_candidate(&fixture_inputs(), Direction::SellLeftBuyRight).unwrap();
    let bucket = &quote.buckets[&Capacity::Usd10k];
    let expected_open_fee_usd = bucket.entry_notional_left_usd.unwrap() * dec!(0.9) / dec!(10000);
    assert_eq!(
        bucket.open_taker_fees_bps,
        Some(dec!(10000) * expected_open_fee_usd / bucket.decision_risk_notional_usd)
    );
}

#[test]
fn both_directions_apply_the_signed_reference_equations() {
    let sell = price_candidate(&fixture_inputs(), Direction::SellLeftBuyRight).unwrap();
    let buy = price_candidate(&fixture_inputs(), Direction::BuyLeftSellRight).unwrap();
    assert!(sell.buckets[&Capacity::Usd10k].candidate_net_bps.unwrap() > Decimal::ZERO);
    assert!(buy.buckets[&Capacity::Usd10k].candidate_net_bps.unwrap() < Decimal::ZERO);
}

#[test]
fn a_settlement_inside_the_latency_hold_exit_window_is_unavailable() {
    let mut input = fixture_inputs();
    input.funding =
        FundingCalendarSnapshot::available(BTreeMap::from([(Venue::HyperliquidXyz, vec![1_100])]));
    let quote = price_candidate(&input, Direction::SellLeftBuyRight).unwrap();
    assert_eq!(
        quote.buckets[&Capacity::Usd10k].status,
        CapacityStatus::UnavailableFundingWindow
    );
}

#[test]
fn unavailable_funding_calendar_is_not_silently_treated_as_empty() {
    let mut input = fixture_inputs();
    input.funding = FundingCalendarSnapshot::unavailable();
    let quote = price_candidate(&input, Direction::SellLeftBuyRight).unwrap();
    assert_eq!(
        quote.buckets[&Capacity::Usd10k].status,
        CapacityStatus::UnavailableFundingCalendar
    );
}

#[test]
fn missing_venue_terms_is_an_explicit_config_error() {
    let mut input = fixture_inputs();
    input.venue_terms.remove(&Venue::LighterStandard);
    assert!(price_candidate(&input, Direction::SellLeftBuyRight).is_err());
}

#[test]
fn versioned_toml_loads_exact_fee_latency_and_gate_defaults() {
    let effective =
        PaperMvpConfig::from_toml_str(include_str!("../../../config/paper_mvp.toml")).unwrap();
    assert_eq!(
        effective.venue_terms(Venue::HyperliquidXyz),
        VenuePricingTerms::new(dec!(0.9), 50)
    );
    assert_eq!(
        effective.venue_terms(Venue::Grvt),
        VenuePricingTerms::new(dec!(4.5), 50)
    );
    assert_eq!(
        effective.venue_terms(Venue::LighterStandard),
        VenuePricingTerms::new(dec!(0), 300)
    );
    assert_eq!(effective.config.gates.hyperliquid_source_age_ms, 1_500);
    assert_eq!(effective.config.gates.fast_source_age_ms, 500);
    assert_eq!(effective.config.gates.hyperliquid_pair_skew_ms, 750);
    assert_eq!(effective.config.gates.grvt_lighter_skew_ms, 250);
    assert_eq!(effective.config.gates.fx_freshness_ms, 5_000);
    assert_eq!(effective.config.reference.mode, ReferenceMode::Zero);
    assert_eq!(effective.hash_hex.len(), 64);

    let reparsed =
        PaperMvpConfig::from_toml_str(include_str!("../../../config/paper_mvp.toml")).unwrap();
    assert_eq!(effective.hash_hex, reparsed.hash_hex);
}

#[test]
fn checked_in_paper_config_reserves_five_bps_for_latency_and_recovery_tail() {
    let effective =
        PaperMvpConfig::from_toml_str(include_str!("../../../config/paper_mvp.toml")).unwrap();
    assert_eq!(effective.config.latency_failure_reserve_bps, dec!(5));
}

#[test]
fn paper_config_requires_safe_clock_limits() {
    let effective = PaperMvpConfig::from_toml_str(include_str!("../../../config/paper_mvp.toml"))
        .expect("paper config must load");
    let clock = effective.config.clock;
    assert_eq!(clock.ntp_hosts.len(), 3);
    assert_eq!(clock.min_consensus_sources, 2);
    assert_eq!(clock.refresh_interval_ms, 60_000);
    assert_eq!(clock.healthy_ttl_ms, 180_000);
    assert_eq!(clock.max_offset_disagreement_ms, 50);
    assert_eq!(clock.max_round_trip_ms, 500);
    assert_eq!(clock.max_uncertainty_ms, 100);
    assert_eq!(clock.max_anchor_drift_ms, 100);
    assert_eq!(clock.future_tolerance_ms, 10);
}

#[test]
fn paper_config_rejects_single_source_clock_consensus() {
    let source = include_str!("../../../config/paper_mvp.toml")
        .replace("min_consensus_sources = 2", "min_consensus_sources = 1");
    let error = PaperMvpConfig::from_toml_str(&source).expect_err("unsafe clock config must fail");
    assert!(error.to_string().contains("clock consensus"));
}
