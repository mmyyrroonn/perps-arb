use reference_fx::{
    kraken_ticker_subscribe_message, next_kraken_reconnect_backoff, parse_kraken_ws_text, FxPair,
    FxPricingStatus, KrakenFxState, KrakenLiveConfig, KrakenSystemStatus, KrakenTransportHealth,
    KrakenWsError, KrakenWsEvent, UnpricedReason, KRAKEN_PROVIDER_VERSION, KRAKEN_SYMBOLS,
    KRAKEN_WS_V2_URL,
};
use rust_decimal_macros::dec;
use serde_json::json;

const SOURCE_NS: i128 = 1_695_632_671_742_648_000;

fn ticker(symbol: &str, bid: &str, ask: &str, timestamp: &str) -> String {
    json!({
        "channel": "ticker",
        "type": "update",
        "data": [{
            "symbol": symbol,
            "bid": bid.parse::<f64>().unwrap(),
            "bid_qty": 740.0,
            "ask": ask.parse::<f64>().unwrap(),
            "ask_qty": 1361.44813783,
            "last": 1.0,
            "volume": 997038.98383185,
            "vwap": 1.0,
            "low": 0.99,
            "high": 1.01,
            "change": 0.0,
            "change_pct": 0.0,
            "timestamp": timestamp
        }]
    })
    .to_string()
}

fn subscription_ack(symbol: &str) -> String {
    json!({
        "method": "subscribe",
        "result": {
            "channel": "ticker",
            "event_trigger": "bbo",
            "snapshot": true,
            "symbol": symbol
        },
        "success": true,
        "time_in": "2023-09-25T09:04:31.742599Z",
        "time_out": "2023-09-25T09:04:31.742648Z"
    })
    .to_string()
}

fn status(system: &str) -> String {
    json!({
        "channel": "status",
        "type": "update",
        "data": [{
            "api_version": "v2",
            "connection_id": 13834774380200032777_u64,
            "system": system,
            "version": "2.0.0"
        }]
    })
    .to_string()
}

fn live_config() -> KrakenLiveConfig {
    KrakenLiveConfig {
        provider: KRAKEN_PROVIDER_VERSION.into(),
        endpoint: KRAKEN_WS_V2_URL.into(),
        channel: "ticker".into(),
        event_trigger: "bbo".into(),
        symbols: KRAKEN_SYMBOLS
            .iter()
            .map(|symbol| (*symbol).into())
            .collect(),
        max_source_age_ms: 250,
        max_pair_receive_skew_ms: 50,
        reconnect_initial_backoff_ms: 100,
        reconnect_max_backoff_ms: 5_000,
        read_timeout_ms: 30_000,
    }
}

#[test]
fn subscription_requests_bbo_for_both_direct_usd_pairs() {
    assert_eq!(
        kraken_ticker_subscribe_message(17),
        json!({
            "method": "subscribe",
            "params": {
                "channel": "ticker",
                "event_trigger": "bbo",
                "snapshot": true,
                "symbol": ["USDT/USD", "USDC/USD"]
            },
            "req_id": 17
        })
    );
}

#[test]
fn parses_documented_ticker_bid_ask_and_source_timestamp() {
    let event = parse_kraken_ws_text(
        &ticker(
            "USDT/USD",
            "0.99924",
            "0.99926",
            "2023-09-25T09:04:31.742648Z",
        ),
        SOURCE_NS + 7_000_000,
    )
    .unwrap();

    let KrakenWsEvent::Ticker(mark) = event else {
        panic!("expected ticker event, got {event:?}");
    };
    assert_eq!(mark.pair, FxPair::UsdtUsd);
    assert_eq!(mark.bid, dec!(0.99924));
    assert_eq!(mark.ask, dec!(0.99926));
    assert_eq!(mark.source_time_utc_ns, Some(SOURCE_NS));
    assert_eq!(mark.receive_time_utc_ns, SOURCE_NS + 7_000_000);
    assert_eq!(mark.source, "kraken_ws_v2:USDT/USD");
}

#[test]
fn rejects_ticker_without_valid_source_timestamp() {
    let bad = ticker("USDC/USD", "0.9999", "1.0001", "not-a-timestamp");
    let err = parse_kraken_ws_text(&bad, SOURCE_NS).unwrap_err();
    assert!(err.to_string().contains("timestamp"), "{err}");
}

#[test]
fn preserves_subscription_error_instead_of_turning_it_into_missing_snapshot() {
    let raw = json!({
        "method": "subscribe",
        "success": false,
        "error": "Currency pair not supported USDC/USD",
        "time_in": "2023-09-25T09:04:31.742599Z",
        "time_out": "2023-09-25T09:04:31.742648Z"
    })
    .to_string();
    let err = parse_kraken_ws_text(&raw, SOURCE_NS).unwrap_err();
    let rendered = err.to_string();
    assert!(rendered.contains("subscribe"), "{rendered}");
    assert!(
        rendered.contains("Currency pair not supported USDC/USD"),
        "{rendered}"
    );
}

#[test]
fn only_json_and_ticker_schema_errors_are_recoverable_frames() {
    assert!(KrakenWsError::Json("bad json".into()).is_recoverable_frame_error());
    assert!(KrakenWsError::TickerSchema("bad ticker".into()).is_recoverable_frame_error());
    assert!(!KrakenWsError::Protocol("bad control plane".into()).is_recoverable_frame_error());
    assert!(!KrakenWsError::Transport("socket closed".into()).is_recoverable_frame_error());
}

#[test]
fn missing_control_plane_fields_are_protocol_errors() {
    let frames = [
        json!({
            "channel": "status",
            "data": [{"system": "online"}]
        }),
        json!({
            "method": "subscribe",
            "success": true,
            "result": {
                "channel": "ticker",
                "event_trigger": "bbo",
                "snapshot": true
            }
        }),
        json!({"method": "pong"}),
    ];

    for frame in frames {
        let error = parse_kraken_ws_text(&frame.to_string(), SOURCE_NS).unwrap_err();
        assert!(
            matches!(error, KrakenWsError::Protocol(_)),
            "control-plane error must be session-fatal: {error}"
        );
    }
}

#[test]
fn subscribe_event_trigger_if_present_must_be_bbo_string() {
    for event_trigger in [json!(42), serde_json::Value::Null, json!("trade")] {
        let raw = json!({
            "method": "subscribe",
            "success": true,
            "result": {
                "channel": "ticker",
                "event_trigger": event_trigger,
                "snapshot": true,
                "symbol": "USDT/USD"
            }
        })
        .to_string();

        let error = parse_kraken_ws_text(&raw, SOURCE_NS).unwrap_err();
        assert!(
            matches!(error, KrakenWsError::Protocol(_)),
            "present non-bbo event_trigger must be Protocol fatal: {error}"
        );
    }
}

#[test]
fn historical_audit_without_frame_diagnostics_uses_defaults() {
    let config = live_config();
    let state = KrakenFxState::default();
    let mut value = serde_json::to_value(state.audit_snapshot(&config, SOURCE_NS)).unwrap();
    value.as_object_mut().unwrap().remove("frame_diagnostics");

    let decoded: reference_fx::KrakenFxAuditSnapshot = serde_json::from_value(value).unwrap();
    assert_eq!(decoded.frame_diagnostics.cumulative_frame_drops, 0);
    assert_eq!(decoded.frame_diagnostics.consecutive_frame_drops, 0);
    assert_eq!(
        decoded.frame_diagnostics.last_soft_drop_receive_time_utc_ns,
        None
    );
    assert_eq!(decoded.frame_diagnostics.last_frame_error, None);
}

#[test]
fn transport_health_is_distinct_from_pricing_freshness() {
    let mut state = KrakenFxState::default();
    state.connected(3);
    state
        .apply(parse_kraken_ws_text(&status("online"), SOURCE_NS).unwrap())
        .unwrap();
    assert_eq!(
        state.transport_health(),
        KrakenTransportHealth::Connected { generation: 3 }
    );
    assert!(state.pricing_status(SOURCE_NS).is_unpriced());

    state
        .apply(parse_kraken_ws_text(&subscription_ack("USDT/USD"), SOURCE_NS).unwrap())
        .unwrap();
    state
        .apply(parse_kraken_ws_text(&subscription_ack("USDC/USD"), SOURCE_NS).unwrap())
        .unwrap();
    assert!(state.transport_ready());
    assert!(state.pricing_status(SOURCE_NS).is_unpriced());
}

#[test]
fn both_fresh_direct_marks_are_priced_but_expire_after_250ms() {
    let mut state = KrakenFxState::default();
    state.connected(1);
    state
        .apply(parse_kraken_ws_text(&status("online"), SOURCE_NS).unwrap())
        .unwrap();
    for symbol in ["USDT/USD", "USDC/USD"] {
        state
            .apply(parse_kraken_ws_text(&subscription_ack(symbol), SOURCE_NS).unwrap())
            .unwrap();
    }
    state
        .apply(
            parse_kraken_ws_text(
                &ticker(
                    "USDT/USD",
                    "0.9992",
                    "0.9993",
                    "2023-09-25T09:04:31.742648Z",
                ),
                SOURCE_NS + 5_000_000,
            )
            .unwrap(),
        )
        .unwrap();
    state
        .apply(
            parse_kraken_ws_text(
                &ticker(
                    "USDC/USD",
                    "0.9998",
                    "1.0001",
                    "2023-09-25T09:04:31.742648Z",
                ),
                SOURCE_NS + 10_000_000,
            )
            .unwrap(),
        )
        .unwrap();

    let priced = state.pricing_status(SOURCE_NS + 100_000_000);
    assert!(
        matches!(priced, FxPricingStatus::Priced { .. }),
        "{priced:?}"
    );

    state
        .apply(parse_kraken_ws_text(r#"{"channel":"heartbeat"}"#, SOURCE_NS + 251_000_000).unwrap())
        .unwrap();
    let stale = state.pricing_status(SOURCE_NS + 251_000_000);
    assert!(
        stale.is_unpriced(),
        "heartbeat must not renew a quiet BBO: {stale:?}"
    );
}

#[test]
fn audit_snapshot_enforces_250_251ms_and_50_51ms_boundaries() {
    fn ready_state(usdc_receive_offset_ms: i128) -> KrakenFxState {
        let mut state = KrakenFxState::default();
        state.connected(7);
        state
            .apply(parse_kraken_ws_text(&status("online"), SOURCE_NS).unwrap())
            .unwrap();
        for symbol in ["USDT/USD", "USDC/USD"] {
            state
                .apply(parse_kraken_ws_text(&subscription_ack(symbol), SOURCE_NS).unwrap())
                .unwrap();
        }
        state
            .apply(
                parse_kraken_ws_text(
                    &ticker(
                        "USDT/USD",
                        "0.9992",
                        "0.9993",
                        "2023-09-25T09:04:31.742648Z",
                    ),
                    SOURCE_NS,
                )
                .unwrap(),
            )
            .unwrap();
        state
            .apply(
                parse_kraken_ws_text(
                    &ticker(
                        "USDC/USD",
                        "0.9998",
                        "1.0001",
                        "2023-09-25T09:04:31.742648Z",
                    ),
                    SOURCE_NS + usdc_receive_offset_ms * 1_000_000,
                )
                .unwrap(),
            )
            .unwrap();
        state
    }

    let cfg = live_config();
    let at_250 = ready_state(50).audit_snapshot(&cfg, SOURCE_NS + 250_000_000);
    assert!(at_250.ready);
    assert!(at_250.priced, "250ms age and 50ms skew are inclusive");

    let at_251 = ready_state(50).audit_snapshot(&cfg, SOURCE_NS + 251_000_000);
    assert!(at_251.ready);
    assert!(!at_251.priced, "251ms source age must fail closed");
    assert_eq!(
        at_251.reason,
        Some(UnpricedReason::Stale {
            pair: FxPair::UsdtUsd,
            age_ms: 251,
        })
    );

    let skew_51 = ready_state(51).audit_snapshot(&cfg, SOURCE_NS + 250_000_000);
    assert!(skew_51.ready);
    assert!(!skew_51.priced, "51ms receive skew must fail closed");
    assert_eq!(
        skew_51.reason,
        Some(UnpricedReason::PairReceiveSkew { skew_ms: 51 })
    );
}

#[test]
fn audit_snapshot_has_stable_transport_pricing_and_mark_schema() {
    let cfg = live_config();
    let mut state = KrakenFxState::default();
    state.connected(7);
    state
        .apply(parse_kraken_ws_text(&status("online"), SOURCE_NS).unwrap())
        .unwrap();
    for (symbol, bid, ask, offset_ms) in [
        ("USDT/USD", "0.9992", "0.9993", 5),
        ("USDC/USD", "0.9998", "1.0001", 10),
    ] {
        state
            .apply(parse_kraken_ws_text(&subscription_ack(symbol), SOURCE_NS).unwrap())
            .unwrap();
        state
            .apply(
                parse_kraken_ws_text(
                    &ticker(symbol, bid, ask, "2023-09-25T09:04:31.742648Z"),
                    SOURCE_NS + offset_ms * 1_000_000,
                )
                .unwrap(),
            )
            .unwrap();
    }

    assert_eq!(state.generation(), 7);
    assert_eq!(
        state.subscribed_pairs(),
        vec![FxPair::UsdtUsd, FxPair::UsdcUsd]
    );
    let value = serde_json::to_value(state.audit_snapshot(&cfg, SOURCE_NS + 100_000_000))
        .expect("serialize stable audit DTO");
    assert_eq!(
        value,
        json!({
            "provider": "kraken-spot-ws-v2-ticker-bbo",
            "endpoint": "wss://ws.kraken.com/v2",
            "transport": "connected",
            "system": "online",
            "generation": 7,
            "last_inbound_receive_time_utc_ns": null,
            "frame_diagnostics": {
                "cumulative_frame_drops": 0,
                "consecutive_frame_drops": 0,
                "last_soft_drop_receive_time_utc_ns": null,
                "last_frame_error": null
            },
            "subscribed": ["USDT/USD", "USDC/USD"],
            "required": ["USDT/USD", "USDC/USD"],
            "ready": true,
            "priced": true,
            "reason": null,
            "last_error": null,
            "usdt_usd": {
                "source_time_utc_ns": SOURCE_NS,
                "receive_time_utc_ns": SOURCE_NS + 5_000_000,
                "bid": "0.9992",
                "ask": "0.9993"
            },
            "usdc_usd": {
                "source_time_utc_ns": SOURCE_NS,
                "receive_time_utc_ns": SOURCE_NS + 10_000_000,
                "bid": "0.9998",
                "ask": "1.0001"
            }
        })
    );
}

#[test]
fn receive_skew_over_50ms_is_unpriced() {
    let mut state = KrakenFxState::default();
    state.connected(1);
    state
        .apply(parse_kraken_ws_text(&status("online"), SOURCE_NS).unwrap())
        .unwrap();
    for symbol in ["USDT/USD", "USDC/USD"] {
        state
            .apply(parse_kraken_ws_text(&subscription_ack(symbol), SOURCE_NS).unwrap())
            .unwrap();
    }
    state
        .apply(
            parse_kraken_ws_text(
                &ticker(
                    "USDT/USD",
                    "0.9992",
                    "0.9993",
                    "2023-09-25T09:04:31.742648Z",
                ),
                SOURCE_NS,
            )
            .unwrap(),
        )
        .unwrap();
    state
        .apply(
            parse_kraken_ws_text(
                &ticker(
                    "USDC/USD",
                    "0.9998",
                    "1.0001",
                    "2023-09-25T09:04:31.742648Z",
                ),
                SOURCE_NS + 51_000_000,
            )
            .unwrap(),
        )
        .unwrap();

    assert!(state.pricing_status(SOURCE_NS + 100_000_000).is_unpriced());
}

#[test]
fn audit_snapshot_preserves_disconnect_error_and_cleared_marks() {
    let cfg = live_config();
    let mut state = KrakenFxState::default();
    state.connected(9);
    state.disconnected("tls eof");

    let audit = state.audit_snapshot(&cfg, SOURCE_NS);
    assert_eq!(audit.transport, "disconnected");
    assert_eq!(audit.generation, 9);
    assert!(!audit.ready);
    assert!(!audit.priced);
    assert_eq!(audit.reason, Some(UnpricedReason::NoHealthySource));
    assert_eq!(audit.last_error.as_deref(), Some("tls eof"));
    assert!(audit.usdt_usd.is_none());
    assert!(audit.usdc_usd.is_none());
}

#[test]
fn disconnect_is_fail_closed_even_when_cached_marks_are_recent() {
    let mut state = KrakenFxState::default();
    state.connected(1);
    state
        .apply(parse_kraken_ws_text(&status("online"), SOURCE_NS).unwrap())
        .unwrap();
    for symbol in ["USDT/USD", "USDC/USD"] {
        state
            .apply(parse_kraken_ws_text(&subscription_ack(symbol), SOURCE_NS).unwrap())
            .unwrap();
        state
            .apply(
                parse_kraken_ws_text(
                    &ticker(symbol, "0.9998", "1.0001", "2023-09-25T09:04:31.742648Z"),
                    SOURCE_NS,
                )
                .unwrap(),
            )
            .unwrap();
    }
    assert!(state.pricing_status(SOURCE_NS + 10_000_000).is_priced());

    state.disconnected("tls eof");
    assert!(state.pricing_status(SOURCE_NS + 10_000_000).is_unpriced());
    assert_eq!(state.last_error(), Some("tls eof"));
}

#[test]
fn reconnect_backoff_is_exponential_and_bounded() {
    assert_eq!(next_kraken_reconnect_backoff(100, 5_000), 200);
    assert_eq!(next_kraken_reconnect_backoff(3_200, 5_000), 5_000);
    assert_eq!(next_kraken_reconnect_backoff(5_000, 5_000), 5_000);
}

#[test]
fn automatic_status_online_enables_transport_and_non_online_clears_marks() {
    let mut state = KrakenFxState::default();
    state.connected(1);
    assert_eq!(
        parse_kraken_ws_text(&status("online"), SOURCE_NS).unwrap(),
        KrakenWsEvent::Status(KrakenSystemStatus::Online)
    );
    state
        .apply(parse_kraken_ws_text(&status("online"), SOURCE_NS).unwrap())
        .unwrap();
    for symbol in ["USDT/USD", "USDC/USD"] {
        state
            .apply(parse_kraken_ws_text(&subscription_ack(symbol), SOURCE_NS).unwrap())
            .unwrap();
        state
            .apply(
                parse_kraken_ws_text(
                    &ticker(symbol, "0.9998", "1.0001", "2023-09-25T09:04:31.742648Z"),
                    SOURCE_NS,
                )
                .unwrap(),
            )
            .unwrap();
    }
    assert!(state.pricing_status(SOURCE_NS + 10_000_000).is_priced());

    for system in ["maintenance", "cancel_only", "post_only"] {
        state
            .apply(parse_kraken_ws_text(&status(system), SOURCE_NS).unwrap())
            .unwrap();
        assert!(!state.transport_ready(), "{system}");
        assert!(state.mark(FxPair::UsdtUsd).is_none(), "{system}");
        assert!(state.mark(FxPair::UsdcUsd).is_none(), "{system}");
        assert!(state.pricing_status(SOURCE_NS + 10_000_000).is_unpriced());
    }
}

#[test]
fn heartbeat_records_ws_activity_without_renewing_the_bbo_quote() {
    let mut state = KrakenFxState::default();
    let config = KrakenLiveConfig::default();
    state.connected(1);
    state
        .apply_at(
            parse_kraken_ws_text(&status("online"), SOURCE_NS).unwrap(),
            SOURCE_NS,
        )
        .unwrap();
    state
        .apply_at(
            parse_kraken_ws_text(&subscription_ack("USDT/USD"), SOURCE_NS).unwrap(),
            SOURCE_NS,
        )
        .unwrap();
    state
        .apply_at(
            parse_kraken_ws_text(
                &ticker(
                    "USDT/USD",
                    "0.9998",
                    "1.0001",
                    "2023-09-25T09:04:31.742648Z",
                ),
                SOURCE_NS,
            )
            .unwrap(),
            SOURCE_NS,
        )
        .unwrap();
    let before = state.audit_snapshot(&config, SOURCE_NS + 1);
    let quote_receive_time = before.usdt_usd.unwrap().receive_time_utc_ns;

    state
        .apply_at(KrakenWsEvent::Heartbeat, SOURCE_NS + 8_000_000_000)
        .unwrap();
    let after = state.audit_snapshot(&config, SOURCE_NS + 8_000_000_001);

    assert_eq!(
        after.last_inbound_receive_time_utc_ns,
        Some(SOURCE_NS + 8_000_000_000)
    );
    assert_eq!(
        after.usdt_usd.unwrap().receive_time_utc_ns,
        quote_receive_time
    );
}

#[test]
fn non_online_period_quotes_cannot_be_reused_after_online_recovery() {
    let mut state = KrakenFxState::default();
    state.connected(1);
    state
        .apply(parse_kraken_ws_text(&status("online"), SOURCE_NS).unwrap())
        .unwrap();
    for symbol in ["USDT/USD", "USDC/USD"] {
        state
            .apply(parse_kraken_ws_text(&subscription_ack(symbol), SOURCE_NS).unwrap())
            .unwrap();
        state
            .apply(
                parse_kraken_ws_text(
                    &ticker(symbol, "0.9998", "1.0001", "2023-09-25T09:04:31.742648Z"),
                    SOURCE_NS + 5_000_000,
                )
                .unwrap(),
            )
            .unwrap();
    }
    assert!(state.pricing_status(SOURCE_NS + 10_000_000).is_priced());

    state
        .apply(parse_kraken_ws_text(&status("maintenance"), SOURCE_NS).unwrap())
        .unwrap();
    for symbol in ["USDT/USD", "USDC/USD"] {
        state
            .apply(
                parse_kraken_ws_text(
                    &ticker(symbol, "0.9998", "1.0001", "2023-09-25T09:04:31.742648Z"),
                    SOURCE_NS + 11_000_000,
                )
                .unwrap(),
            )
            .unwrap();
    }
    state
        .apply(parse_kraken_ws_text(&status("online"), SOURCE_NS + 12_000_000).unwrap())
        .unwrap();

    assert!(state.mark(FxPair::UsdtUsd).is_none());
    assert!(state.mark(FxPair::UsdcUsd).is_none());
    assert!(state.pricing_status(SOURCE_NS + 20_000_000).is_unpriced());

    for symbol in ["USDT/USD", "USDC/USD"] {
        state
            .apply(
                parse_kraken_ws_text(
                    &ticker(symbol, "0.9998", "1.0001", "2023-09-25T09:04:31.742648Z"),
                    SOURCE_NS + 21_000_000,
                )
                .unwrap(),
            )
            .unwrap();
    }
    assert!(state.pricing_status(SOURCE_NS + 30_000_000).is_priced());
}

#[test]
fn future_source_timestamp_at_or_below_two_seconds_preserves_raw_evidence() {
    for (timestamp, expected_source) in [
        ("2023-09-25T09:04:31.742648001Z", SOURCE_NS + 1),
        ("2023-09-25T09:04:32.742648Z", SOURCE_NS + 1_000_000_000),
        ("2023-09-25T09:04:33.742648Z", SOURCE_NS + 2_000_000_000),
    ] {
        let event = parse_kraken_ws_text(
            &ticker("USDT/USD", "0.9998", "1.0001", timestamp),
            SOURCE_NS,
        )
        .unwrap();
        let KrakenWsEvent::Ticker(mark) = event else {
            panic!("expected ticker event");
        };
        assert_eq!(
            mark.source_time_utc_ns,
            Some(expected_source),
            "{timestamp}"
        );
        assert_eq!(mark.receive_time_utc_ns, SOURCE_NS, "{timestamp}");
    }
}

#[test]
fn future_source_timestamp_above_two_seconds_is_rejected() {
    let future = ticker(
        "USDT/USD",
        "0.9998",
        "1.0001",
        "2023-09-25T09:04:33.742648001Z",
    );
    let error = parse_kraken_ws_text(&future, SOURCE_NS).unwrap_err();
    assert!(matches!(error, KrakenWsError::TickerSchema(_)));
    assert!(error.to_string().contains("future"), "{error}");
}
