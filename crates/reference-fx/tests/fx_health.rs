//! Reference FX health and conversion invariants (Task 9).
//!
//! - Mid is never used for conversion; API exposes only bid/ask accessors.
//! - Stale FX (age > 250ms) marks Unpriced (fail closed).

use reference_fx::{
    assess_snapshot, evaluate_pricing, snapshot_from_coinbase_wire, CoinbaseTickerWire,
    FixtureTick, FxError, FxMarkHealth, FxPair, FxPricingStatus, QuoteFxSnapshot,
    ReferenceFxAdapter, ReferenceFxConfig, UnpricedReason, DEFAULT_MAX_PAIR_RECEIVE_SKEW_MS,
    DEFAULT_MAX_SOURCE_AGE_MS, KRAKEN_PROVIDER_VERSION, KRAKEN_SYMBOLS, KRAKEN_WS_V2_URL,
};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::collections::HashMap;
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

type FxConfigMut = Box<dyn Fn(&mut ReferenceFxConfig)>;

fn workspace_config() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../config/reference_fx.toml")
}

fn snap(
    pair: FxPair,
    bid: Decimal,
    ask: Decimal,
    source_time_utc_ns: Option<i128>,
    receive_time_utc_ns: i128,
) -> QuoteFxSnapshot {
    QuoteFxSnapshot {
        pair,
        bid,
        ask,
        source: "fixture:test".into(),
        source_time_utc_ns,
        receive_time_utc_ns,
        provider_version: "test".into(),
    }
}

/// API only exposes bid/ask conversion accessors — never mid.
#[test]
fn mid_is_never_used_for_conversion() {
    // Intentionally asymmetric book so mid would differ from both sides.
    let bid = dec!(0.9980);
    let ask = dec!(1.0020);
    let mid_if_cheated = (bid + ask) / dec!(2); // 1.0000 — must not appear in conversions
    assert_eq!(mid_if_cheated, dec!(1.0000));

    let q = snap(FxPair::UsdtUsd, bid, ask, Some(0), 0);

    // Buy leg → ask; sell leg → bid
    assert_eq!(q.rate_for_buy_leg(), ask);
    assert_eq!(q.rate_for_sell_leg(), bid);
    assert_ne!(q.rate_for_buy_leg(), mid_if_cheated);
    assert_ne!(q.rate_for_sell_leg(), mid_if_cheated);

    let qty = dec!(10_000);
    let buy_usd = q.convert_buy_quote_to_usd(qty);
    let sell_usd = q.convert_sell_quote_to_usd(qty);
    assert_eq!(buy_usd, qty * ask);
    assert_eq!(sell_usd, qty * bid);
    assert_ne!(buy_usd, qty * mid_if_cheated);
    assert_ne!(sell_usd, qty * mid_if_cheated);
    assert!(buy_usd > sell_usd);

    // Public fields are bid/ask only for rates; `price` from Coinbase is ignored.
    let wire = CoinbaseTickerWire {
        bid: "0.9980".into(),
        ask: "1.0020".into(),
        price: Some("1.0000".into()), // last trade / mid-ish — must not drive conversion
        time: Some("2026-07-16T00:00:00.000Z".into()),
        trade_id: None,
        size: None,
        volume: None,
    };
    let from_wire =
        snapshot_from_coinbase_wire(FxPair::UsdcUsd, &wire, 1, "v", "coinbase:USDC-USD").unwrap();
    assert_eq!(from_wire.rate_for_buy_leg(), dec!(1.0020));
    assert_eq!(from_wire.rate_for_sell_leg(), dec!(0.9980));
    assert_ne!(
        from_wire.rate_for_buy_leg(),
        Decimal::from_str("1.0000").unwrap()
    );
}

/// Age > 250ms → Unpriced; age ≤ 250ms can be Priced when both pairs healthy.
#[test]
fn stale_fx_marks_unpriced() {
    let now: i128 = 1_700_000_000_000_000_000; // fixed epoch ns
    let max_age = DEFAULT_MAX_SOURCE_AGE_MS;
    assert_eq!(max_age, 250);

    // 251ms old → stale
    let stale_src = now - 251_000_000;
    let stale = snap(
        FxPair::UsdtUsd,
        dec!(0.9995),
        dec!(1.0005),
        Some(stale_src),
        now,
    );
    assert_eq!(
        assess_snapshot(&stale, now, max_age),
        FxMarkHealth::Stale { age_ms: 251 }
    );

    let healthy_usdc = snap(
        FxPair::UsdcUsd,
        dec!(0.9998),
        dec!(1.0002),
        Some(now - 10_000_000), // 10ms
        now,
    );

    let status = evaluate_pricing(
        Some(&stale),
        Some(&healthy_usdc),
        now,
        max_age,
        DEFAULT_MAX_PAIR_RECEIVE_SKEW_MS,
    );
    assert!(status.is_unpriced());
    match status {
        FxPricingStatus::Unpriced {
            reason: UnpricedReason::Stale { pair, age_ms },
        } => {
            assert_eq!(pair, FxPair::UsdtUsd);
            assert_eq!(age_ms, 251);
        }
        other => panic!("expected Unpriced::Stale, got {other:?}"),
    }

    // Boundary: exactly 250ms is still healthy
    let edge = snap(
        FxPair::UsdtUsd,
        dec!(0.9995),
        dec!(1.0005),
        Some(now - 250_000_000),
        now,
    );
    assert_eq!(assess_snapshot(&edge, now, max_age), FxMarkHealth::Healthy);

    let usdc = snap(
        FxPair::UsdcUsd,
        dec!(0.9998),
        dec!(1.0002),
        Some(now - 100_000_000),
        now,
    );
    let priced = evaluate_pricing(
        Some(&edge),
        Some(&usdc),
        now,
        max_age,
        DEFAULT_MAX_PAIR_RECEIVE_SKEW_MS,
    );
    assert!(priced.is_priced(), "≤250ms must remain Priced: {priced:?}");
}

#[test]
fn source_age_one_ns_above_limit_is_unpriced() {
    let now = 1_700_000_000_000_000_000i128;
    let one_ns_over = snap(
        FxPair::UsdtUsd,
        dec!(0.9995),
        dec!(1.0005),
        Some(now - 250_000_001),
        now,
    );
    assert_eq!(
        assess_snapshot(&one_ns_over, now, DEFAULT_MAX_SOURCE_AGE_MS),
        FxMarkHealth::Stale { age_ms: 251 }
    );
}

#[test]
fn receive_skew_one_ns_above_limit_is_unpriced() {
    let now = 1_700_000_000_000_000_000i128;
    let usdt = snap(FxPair::UsdtUsd, dec!(0.9995), dec!(1.0005), Some(now), now);
    let usdc = snap(
        FxPair::UsdcUsd,
        dec!(0.9998),
        dec!(1.0002),
        Some(now),
        now + 50_000_001,
    );
    assert_eq!(
        evaluate_pricing(
            Some(&usdt),
            Some(&usdc),
            now + 50_000_001,
            DEFAULT_MAX_SOURCE_AGE_MS,
            DEFAULT_MAX_PAIR_RECEIVE_SKEW_MS,
        ),
        FxPricingStatus::Unpriced {
            reason: UnpricedReason::PairReceiveSkew { skew_ms: 51 }
        }
    );
}

#[test]
fn missing_source_time_marks_unpriced() {
    let now = 5_000_000_000i128;
    let no_src = snap(FxPair::UsdtUsd, dec!(1), dec!(1.0001), None, now);
    assert_eq!(
        assess_snapshot(&no_src, now, DEFAULT_MAX_SOURCE_AGE_MS),
        FxMarkHealth::MissingSourceTime
    );
    let usdc = snap(FxPair::UsdcUsd, dec!(1), dec!(1.0001), Some(now), now);
    let status = evaluate_pricing(
        Some(&no_src),
        Some(&usdc),
        now,
        DEFAULT_MAX_SOURCE_AGE_MS,
        DEFAULT_MAX_PAIR_RECEIVE_SKEW_MS,
    );
    assert!(matches!(
        status,
        FxPricingStatus::Unpriced {
            reason: UnpricedReason::MissingSourceTime {
                pair: FxPair::UsdtUsd
            }
        }
    ));
}

#[test]
fn legacy_coinbase_live_constructor_is_disabled() {
    assert!(matches!(
        ReferenceFxAdapter::live(ReferenceFxConfig::default()),
        Err(FxError::Config(message)) if message.contains("disabled")
    ));
}

#[test]
fn workspace_kraken_config_cannot_enter_legacy_live_constructor() {
    let workspace =
        ReferenceFxConfig::load_from_path(workspace_config()).expect("workspace Kraken config");
    assert!(matches!(
        ReferenceFxAdapter::live(workspace),
        Err(FxError::Config(message)) if message.contains("disabled")
    ));
}

#[test]
fn legacy_default_config_remains_coinbase_compatible() {
    let legacy = ReferenceFxConfig::default();
    assert_eq!(legacy.provider_version, "coinbase-exchange-public-ticker");
    assert_eq!(legacy.primary.name, "coinbase_exchange");
    assert_eq!(
        legacy.ticker_url(FxPair::UsdtUsd).unwrap(),
        "https://api.exchange.coinbase.com/products/USDT-USD/ticker"
    );
    assert!(legacy.kraken_live.is_none());
}

#[test]
fn fixture_mode_evaluate_offline() {
    let cfg =
        ReferenceFxConfig::load_from_path(workspace_config()).expect("load reference_fx.toml");
    assert_eq!(cfg.max_source_age_ms, 250);
    assert!(!cfg.allow_unit_stablecoin_assumption);
    assert_eq!(cfg.primary.name, "kraken_spot_ws_v2");
    let live = cfg
        .kraken_live_config()
        .expect("validated Kraken live config");
    assert_eq!(live.provider, KRAKEN_PROVIDER_VERSION);
    assert_eq!(live.endpoint, KRAKEN_WS_V2_URL);
    assert_eq!(live.channel, "ticker");
    assert_eq!(live.event_trigger, "bbo");
    assert_eq!(live.symbols, KRAKEN_SYMBOLS);
    assert_eq!(live.max_source_age_ms, 250);
    assert_eq!(live.max_pair_receive_skew_ms, 50);
    assert_eq!(live.reconnect_initial_backoff_ms, 100);
    assert_eq!(live.reconnect_max_backoff_ms, 5_000);
    assert_eq!(live.read_timeout_ms, 30_000);
    let reconnect = live.reconnect_policy();
    assert_eq!(reconnect.initial_backoff, Duration::from_millis(100));
    assert_eq!(reconnect.max_backoff, Duration::from_secs(5));
    assert_eq!(reconnect.read_timeout, Duration::from_secs(30));

    let now = 9_000_000_000_000i128;
    let mut ticks = HashMap::new();
    ticks.insert(
        FxPair::UsdtUsd,
        FixtureTick {
            pair: FxPair::UsdtUsd,
            bid: dec!(0.9997),
            ask: dec!(1.0003),
            source_time_utc_ns: Some(now - 20_000_000),
            receive_time_utc_ns: now,
        },
    );
    ticks.insert(
        FxPair::UsdcUsd,
        FixtureTick {
            pair: FxPair::UsdcUsd,
            bid: dec!(0.9999),
            ask: dec!(1.0001),
            source_time_utc_ns: Some(now - 15_000_000),
            receive_time_utc_ns: now + 5_000_000, // 5ms skew — within 50ms
        },
    );

    let adapter = ReferenceFxAdapter::fixture(cfg, ticks);
    assert!(adapter.is_fixture_mode());

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let status = rt.block_on(adapter.evaluate(now));
    assert!(status.is_priced(), "fixture healthy ticks: {status:?}");

    // Stale fixture → Unpriced
    let mut stale_ticks = HashMap::new();
    stale_ticks.insert(
        FxPair::UsdtUsd,
        FixtureTick {
            pair: FxPair::UsdtUsd,
            bid: dec!(0.9997),
            ask: dec!(1.0003),
            source_time_utc_ns: Some(now - 500_000_000), // 500ms
            receive_time_utc_ns: now,
        },
    );
    stale_ticks.insert(
        FxPair::UsdcUsd,
        FixtureTick {
            pair: FxPair::UsdcUsd,
            bid: dec!(0.9999),
            ask: dec!(1.0001),
            source_time_utc_ns: Some(now - 10_000_000),
            receive_time_utc_ns: now,
        },
    );
    let stale_adapter = ReferenceFxAdapter::fixture(ReferenceFxConfig::default(), stale_ticks);
    let stale_status = rt.block_on(stale_adapter.evaluate(now));
    assert!(stale_status.is_unpriced());
}

#[test]
fn every_kraken_live_policy_field_flips_structural_hash() {
    let base = ReferenceFxConfig::load_from_path(workspace_config()).expect("workspace config");
    let base_hash = base.structural_hash();
    let cases: Vec<(&str, FxConfigMut)> = vec![
        (
            "provider",
            Box::new(|cfg| cfg.kraken_live.as_mut().unwrap().provider.push_str("-v2")),
        ),
        (
            "endpoint",
            Box::new(|cfg| cfg.kraken_live.as_mut().unwrap().endpoint.push_str("/alt")),
        ),
        (
            "channel",
            Box::new(|cfg| cfg.kraken_live.as_mut().unwrap().channel.push_str("-alt")),
        ),
        (
            "event_trigger",
            Box::new(|cfg| {
                cfg.kraken_live
                    .as_mut()
                    .unwrap()
                    .event_trigger
                    .push_str("-alt")
            }),
        ),
        (
            "symbols",
            Box::new(|cfg| cfg.kraken_live.as_mut().unwrap().symbols[0].push_str("-alt")),
        ),
        (
            "source_age",
            Box::new(|cfg| cfg.kraken_live.as_mut().unwrap().max_source_age_ms += 1),
        ),
        (
            "receive_skew",
            Box::new(|cfg| cfg.kraken_live.as_mut().unwrap().max_pair_receive_skew_ms += 1),
        ),
        (
            "reconnect_initial",
            Box::new(|cfg| {
                cfg.kraken_live
                    .as_mut()
                    .unwrap()
                    .reconnect_initial_backoff_ms += 1
            }),
        ),
        (
            "reconnect_max",
            Box::new(|cfg| cfg.kraken_live.as_mut().unwrap().reconnect_max_backoff_ms += 1),
        ),
        (
            "read_timeout",
            Box::new(|cfg| cfg.kraken_live.as_mut().unwrap().read_timeout_ms += 1),
        ),
    ];
    for (name, mutate) in cases {
        let mut cfg = base.clone();
        mutate(&mut cfg);
        assert_ne!(
            cfg.structural_hash(),
            base_hash,
            "{name} must enter FX hash"
        );
    }
}

#[test]
fn live_kraken_config_validation_is_exact_and_forbids_unit_assumption() {
    let base = ReferenceFxConfig::load_from_path(workspace_config()).expect("workspace config");
    base.kraken_live_config().expect("valid baseline");

    let cases: Vec<(&str, FxConfigMut)> = vec![
        (
            "unit assumption",
            Box::new(|cfg| cfg.allow_unit_stablecoin_assumption = true),
        ),
        (
            "provider declaration mismatch",
            Box::new(|cfg| cfg.provider_version = "other".into()),
        ),
        (
            "legacy source age mismatch",
            Box::new(|cfg| cfg.max_source_age_ms = 249),
        ),
        (
            "provider",
            Box::new(|cfg| cfg.kraken_live.as_mut().unwrap().provider = "other".into()),
        ),
        (
            "endpoint",
            Box::new(|cfg| {
                cfg.kraken_live.as_mut().unwrap().endpoint = "wss://example.invalid".into()
            }),
        ),
        (
            "channel",
            Box::new(|cfg| cfg.kraken_live.as_mut().unwrap().channel = "book".into()),
        ),
        (
            "event trigger",
            Box::new(|cfg| cfg.kraken_live.as_mut().unwrap().event_trigger = "trades".into()),
        ),
        (
            "missing pair",
            Box::new(|cfg| {
                cfg.kraken_live.as_mut().unwrap().symbols.pop();
            }),
        ),
        (
            "duplicate pair",
            Box::new(|cfg| {
                cfg.kraken_live.as_mut().unwrap().symbols =
                    vec!["USDT/USD".into(), "USDT/USD".into()]
            }),
        ),
        (
            "unknown extra pair",
            Box::new(|cfg| {
                cfg.kraken_live
                    .as_mut()
                    .unwrap()
                    .symbols
                    .push("EUR/USD".into())
            }),
        ),
        (
            "source age",
            Box::new(|cfg| cfg.kraken_live.as_mut().unwrap().max_source_age_ms = 251),
        ),
        (
            "receive skew",
            Box::new(|cfg| cfg.kraken_live.as_mut().unwrap().max_pair_receive_skew_ms = 51),
        ),
        (
            "zero reconnect",
            Box::new(|cfg| {
                cfg.kraken_live
                    .as_mut()
                    .unwrap()
                    .reconnect_initial_backoff_ms = 0
            }),
        ),
        (
            "inverted reconnect",
            Box::new(|cfg| {
                cfg.kraken_live
                    .as_mut()
                    .unwrap()
                    .reconnect_initial_backoff_ms = 6_000
            }),
        ),
        (
            "zero read timeout",
            Box::new(|cfg| cfg.kraken_live.as_mut().unwrap().read_timeout_ms = 0),
        ),
    ];
    for (name, mutate) in cases {
        let mut cfg = base.clone();
        mutate(&mut cfg);
        assert!(cfg.kraken_live_config().is_err(), "{name} must be rejected");
    }
}

#[test]
fn pair_receive_skew_marks_unpriced() {
    let now = 100_000_000_000i128;
    let a = snap(
        FxPair::UsdtUsd,
        dec!(1),
        dec!(1.0001),
        Some(now - 1_000_000),
        now,
    );
    let b = snap(
        FxPair::UsdcUsd,
        dec!(1),
        dec!(1.0001),
        Some(now - 1_000_000),
        now + 51_000_000, // 51ms skew
    );
    let status = evaluate_pricing(
        Some(&a),
        Some(&b),
        now + 51_000_000,
        DEFAULT_MAX_SOURCE_AGE_MS,
        DEFAULT_MAX_PAIR_RECEIVE_SKEW_MS,
    );
    match status {
        FxPricingStatus::Unpriced {
            reason: UnpricedReason::PairReceiveSkew { skew_ms },
        } => assert_eq!(skew_ms, 51),
        other => panic!("expected PairReceiveSkew, got {other:?}"),
    }
}
