use async_trait::async_trait;
use reference_fx::{
    KrakenFxState, KrakenLiveConfig, KrakenReconnectPolicy, KrakenSleeper, KrakenTransportHealth,
    KrakenWsConnector, KrakenWsError, KrakenWsFrame, KrakenWsRunner, KrakenWsTransport,
};
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::future::pending;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{watch, Notify};

const SOURCE_NS: i128 = 1_695_632_671_742_648_000;

fn ack(symbol: &str) -> KrakenWsFrame {
    KrakenWsFrame::Text {
        raw: json!({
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
        .to_string(),
        receive_time_utc_ns: SOURCE_NS,
    }
}

fn status_online() -> KrakenWsFrame {
    KrakenWsFrame::Text {
        raw: json!({
            "channel": "status",
            "type": "update",
            "data": [{
                "api_version": "v2", "connection_id": 13834774380200032777_u64,
                "system": "online", "version": "2.0.0"
            }]
        })
        .to_string(),
        receive_time_utc_ns: SOURCE_NS,
    }
}

fn ticker(symbol: &str, receive_offset_ms: i128) -> KrakenWsFrame {
    KrakenWsFrame::Text {
        raw: json!({
            "channel": "ticker",
            "type": "update",
            "data": [{
                "symbol": symbol,
                "bid": 0.9998,
                "bid_qty": 100.0,
                "ask": 1.0001,
                "ask_qty": 100.0,
                "last": 1.0,
                "volume": 1000.0,
                "vwap": 1.0,
                "low": 0.99,
                "high": 1.01,
                "change": 0.0,
                "change_pct": 0.0,
                "timestamp": "2023-09-25T09:04:31.742648Z"
            }]
        })
        .to_string(),
        receive_time_utc_ns: SOURCE_NS + receive_offset_ms * 1_000_000,
    }
}

fn ticker_at(symbol: &str, timestamp: &str, receive_offset_ms: i128) -> KrakenWsFrame {
    KrakenWsFrame::Text {
        raw: json!({
            "channel": "ticker",
            "type": "update",
            "data": [{
                "symbol": symbol,
                "bid": 0.9998,
                "bid_qty": 100.0,
                "ask": 1.0001,
                "ask_qty": 100.0,
                "last": 1.0,
                "volume": 1000.0,
                "vwap": 1.0,
                "low": 0.99,
                "high": 1.01,
                "change": 0.0,
                "change_pct": 0.0,
                "timestamp": timestamp
            }]
        })
        .to_string(),
        receive_time_utc_ns: SOURCE_NS + receive_offset_ms * 1_000_000,
    }
}

fn malformed_ticker(receive_offset_ms: i128) -> KrakenWsFrame {
    KrakenWsFrame::Text {
        raw: json!({
            "channel": "ticker",
            "type": "update",
            "data": [{
                "symbol": "USDT/USD",
                "bid": "not-a-price",
                "ask": 1.0001,
                "timestamp": "2023-09-25T09:04:31.742648Z"
            }]
        })
        .to_string(),
        receive_time_utc_ns: SOURCE_NS + receive_offset_ms * 1_000_000,
    }
}

fn malformed_json(receive_offset_ms: i128) -> KrakenWsFrame {
    KrakenWsFrame::Text {
        raw: "{".to_owned(),
        receive_time_utc_ns: SOURCE_NS + receive_offset_ms * 1_000_000,
    }
}

fn heartbeat(receive_offset_ms: i128) -> KrakenWsFrame {
    KrakenWsFrame::Text {
        raw: json!({"channel": "heartbeat"}).to_string(),
        receive_time_utc_ns: SOURCE_NS + receive_offset_ms * 1_000_000,
    }
}

struct ScriptedTransport {
    frames: VecDeque<Result<KrakenWsFrame, KrakenWsError>>,
    sent_text: Arc<Mutex<Vec<Value>>>,
    sent_pongs: Arc<Mutex<Vec<Vec<u8>>>>,
    block_send_text: Option<Arc<Notify>>,
    block_send_pong: Option<Arc<Notify>>,
}

#[async_trait]
impl KrakenWsTransport for ScriptedTransport {
    async fn send_text(&mut self, text: String) -> Result<(), KrakenWsError> {
        let value = serde_json::from_str(&text).unwrap();
        self.sent_text.lock().unwrap().push(value);
        if let Some(entered) = &self.block_send_text {
            entered.notify_one();
            pending::<()>().await;
        }
        Ok(())
    }

    async fn send_pong(&mut self, payload: Vec<u8>) -> Result<(), KrakenWsError> {
        self.sent_pongs.lock().unwrap().push(payload);
        if let Some(entered) = &self.block_send_pong {
            entered.notify_one();
            pending::<()>().await;
        }
        Ok(())
    }

    async fn next_frame(&mut self) -> Result<KrakenWsFrame, KrakenWsError> {
        match self.frames.pop_front() {
            Some(frame) => frame,
            None => pending().await,
        }
    }
}

#[derive(Clone)]
struct ScriptedConnector {
    attempts: Arc<Mutex<VecDeque<Result<ScriptedTransport, KrakenWsError>>>>,
}

#[async_trait]
impl KrakenWsConnector for ScriptedConnector {
    async fn connect(&self, _url: &str) -> Result<Box<dyn KrakenWsTransport>, KrakenWsError> {
        self.attempts
            .lock()
            .unwrap()
            .pop_front()
            .expect("scripted connector exhausted")
            .map(|transport| Box::new(transport) as Box<dyn KrakenWsTransport>)
    }
}

#[derive(Clone)]
struct PendingConnector {
    entered: Arc<Notify>,
}

#[async_trait]
impl KrakenWsConnector for PendingConnector {
    async fn connect(&self, _url: &str) -> Result<Box<dyn KrakenWsTransport>, KrakenWsError> {
        self.entered.notify_one();
        pending::<Result<Box<dyn KrakenWsTransport>, KrakenWsError>>().await
    }
}

#[derive(Clone, Default)]
struct RecordingSleeper(Arc<Mutex<Vec<Duration>>>);

#[async_trait]
impl KrakenSleeper for RecordingSleeper {
    async fn sleep(&self, duration: Duration) {
        self.0.lock().unwrap().push(duration);
    }
}

#[derive(Clone)]
struct PendingSleeper {
    entered: Arc<Notify>,
    durations: Arc<Mutex<Vec<Duration>>>,
}

#[async_trait]
impl KrakenSleeper for PendingSleeper {
    async fn sleep(&self, duration: Duration) {
        self.durations.lock().unwrap().push(duration);
        self.entered.notify_one();
        pending::<()>().await;
    }
}

type SentText = Arc<Mutex<Vec<Value>>>;
type SentPongs = Arc<Mutex<Vec<Vec<u8>>>>;

fn transport(
    frames: Vec<Result<KrakenWsFrame, KrakenWsError>>,
) -> (ScriptedTransport, SentText, SentPongs) {
    let sent_text = Arc::new(Mutex::new(Vec::new()));
    let sent_pongs = Arc::new(Mutex::new(Vec::new()));
    (
        ScriptedTransport {
            frames: frames.into(),
            sent_text: Arc::clone(&sent_text),
            sent_pongs: Arc::clone(&sent_pongs),
            block_send_text: None,
            block_send_pong: None,
        },
        sent_text,
        sent_pongs,
    )
}

fn assert_shutdown_disconnect(state: &KrakenFxState, observed: &Arc<Mutex<Vec<KrakenFxState>>>) {
    assert!(matches!(
        state.transport_health(),
        KrakenTransportHealth::Disconnected
    ));
    assert!(state.mark(reference_fx::FxPair::UsdtUsd).is_none());
    assert!(state.mark(reference_fx::FxPair::UsdcUsd).is_none());
    assert!(
        state
            .last_error()
            .is_some_and(|error| error.contains("shutdown")),
        "{:?}",
        state.last_error()
    );
    let observed = observed.lock().unwrap();
    assert!(matches!(
        observed
            .last()
            .expect("final observation")
            .transport_health(),
        KrakenTransportHealth::Disconnected
    ));
}

#[tokio::test]
async fn session_subscribes_processes_both_marks_and_replies_to_ping() {
    let (transport, sent_text, sent_pongs) = transport(vec![
        Ok(ack("USDT/USD")),
        Ok(status_online()),
        Ok(ack("USDC/USD")),
        Ok(ticker("USDT/USD", 5)),
        Ok(KrakenWsFrame::Ping(vec![1, 2, 3])),
        Ok(ticker("USDC/USD", 10)),
        Ok(KrakenWsFrame::Closed("planned fixture close".into())),
    ]);
    let connector = ScriptedConnector {
        attempts: Arc::new(Mutex::new(VecDeque::from([Ok(transport)]))),
    };
    let sleeper = RecordingSleeper::default();
    let runner = KrakenWsRunner::new(connector, sleeper, KrakenReconnectPolicy::default());
    let snapshots = Arc::new(Mutex::new(Vec::new()));
    let captured = Arc::clone(&snapshots);
    let mut state = KrakenFxState::default();
    let (_shutdown_tx, mut shutdown) = watch::channel(false);

    runner
        .run_attempts(&mut state, 1, &mut shutdown, move |snapshot| {
            captured.lock().unwrap().push(snapshot.clone());
        })
        .await;

    assert_eq!(sent_text.lock().unwrap().len(), 1);
    assert_eq!(
        sent_text.lock().unwrap()[0]["params"]["event_trigger"],
        "bbo"
    );
    assert_eq!(&*sent_pongs.lock().unwrap(), &[vec![1, 2, 3]]);
    assert!(snapshots
        .lock()
        .unwrap()
        .iter()
        .any(|snapshot| snapshot.transport_ready()
            && snapshot.pricing_status(SOURCE_NS + 100_000_000).is_priced()));
    assert!(matches!(
        state.transport_health(),
        KrakenTransportHealth::Disconnected
    ));
}

#[tokio::test]
async fn isolated_ticker_schema_error_does_not_reconnect_or_block_pricing() {
    let (first, _, _) = transport(vec![
        Ok(status_online()),
        Ok(ack("USDT/USD")),
        Ok(ack("USDC/USD")),
        Ok(malformed_ticker(1)),
        Ok(ticker("USDT/USD", 5)),
        Ok(ticker("USDC/USD", 10)),
    ]);
    let (sentinel_second, _, _) = transport(vec![Ok(KrakenWsFrame::Closed(
        "unexpected reconnect".into(),
    ))]);
    let attempts = Arc::new(Mutex::new(VecDeque::from([Ok(first), Ok(sentinel_second)])));
    let runner = KrakenWsRunner::new(
        ScriptedConnector {
            attempts: Arc::clone(&attempts),
        },
        RecordingSleeper::default(),
        KrakenReconnectPolicy::default(),
    );
    let (shutdown_tx, mut shutdown) = watch::channel(false);
    let priced = Arc::new(Mutex::new(false));
    let captured = Arc::clone(&priced);
    let mut state = KrakenFxState::default();

    runner
        .run_attempts(&mut state, 2, &mut shutdown, move |snapshot| {
            if snapshot.pricing_status(SOURCE_NS + 100_000_000).is_priced() {
                *captured.lock().unwrap() = true;
                shutdown_tx.send(true).unwrap();
            }
        })
        .await;

    assert!(
        *priced.lock().unwrap(),
        "valid marks after one bad frame must price"
    );
    assert_eq!(
        attempts.lock().unwrap().len(),
        1,
        "must stay on first session"
    );
}

#[tokio::test]
async fn one_second_future_ticker_is_preserved_without_reconnect() {
    let (first, _, _) = transport(vec![
        Ok(status_online()),
        Ok(ack("USDT/USD")),
        Ok(ack("USDC/USD")),
        Ok(ticker_at("USDT/USD", "2023-09-25T09:04:32.742648Z", 0)),
        Ok(ticker("USDC/USD", 10)),
    ]);
    let (sentinel_second, _, _) = transport(vec![Ok(KrakenWsFrame::Closed(
        "unexpected reconnect".into(),
    ))]);
    let attempts = Arc::new(Mutex::new(VecDeque::from([Ok(first), Ok(sentinel_second)])));
    let runner = KrakenWsRunner::new(
        ScriptedConnector {
            attempts: Arc::clone(&attempts),
        },
        RecordingSleeper::default(),
        KrakenReconnectPolicy::default(),
    );
    let (shutdown_tx, mut shutdown) = watch::channel(false);
    let priced = Arc::new(Mutex::new(false));
    let captured = Arc::clone(&priced);
    let mut state = KrakenFxState::default();

    runner
        .run_attempts(&mut state, 2, &mut shutdown, move |snapshot| {
            if snapshot.pricing_status(SOURCE_NS + 100_000_000).is_priced() {
                *captured.lock().unwrap() = true;
                shutdown_tx.send(true).unwrap();
            }
        })
        .await;

    assert!(*priced.lock().unwrap(), "one-second skew must still price");
    assert_eq!(
        attempts.lock().unwrap().len(),
        1,
        "must stay on first session"
    );
}

#[tokio::test]
async fn third_consecutive_bad_data_frame_escalates_and_reconnects() {
    let (first, _, _) = transport(vec![
        Ok(malformed_json(1)),
        Ok(malformed_json(2)),
        Ok(malformed_json(3)),
    ]);
    let (second, _, _) = transport(vec![Ok(KrakenWsFrame::Closed("second session".into()))]);
    let attempts = Arc::new(Mutex::new(VecDeque::from([Ok(first), Ok(second)])));
    let runner = KrakenWsRunner::new(
        ScriptedConnector {
            attempts: Arc::clone(&attempts),
        },
        RecordingSleeper::default(),
        KrakenReconnectPolicy::default(),
    );
    let errors = Arc::new(Mutex::new(Vec::new()));
    let captured = Arc::clone(&errors);
    let mut state = KrakenFxState::default();
    let (_shutdown_tx, mut shutdown) = watch::channel(false);

    runner
        .run_attempts(&mut state, 2, &mut shutdown, move |snapshot| {
            if let Some(error) = snapshot.last_error() {
                captured.lock().unwrap().push(error.to_owned());
            }
        })
        .await;

    assert!(
        attempts.lock().unwrap().is_empty(),
        "threshold must reconnect"
    );
    let after_reconnect =
        state.audit_snapshot(&KrakenLiveConfig::default(), SOURCE_NS + 10_000_000);
    assert_eq!(
        after_reconnect.frame_diagnostics.cumulative_frame_drops, 3,
        "cumulative drops must survive reconnect"
    );
    assert_eq!(
        after_reconnect.frame_diagnostics.consecutive_frame_drops, 0,
        "a new session resets only the consecutive count"
    );
    let errors = errors.lock().unwrap();
    assert!(
        errors
            .iter()
            .any(|error| error.contains("3 consecutive") && error.contains("JSON")),
        "threshold diagnostic missing: {errors:?}"
    );
}

#[tokio::test]
async fn valid_text_event_resets_consecutive_bad_frame_threshold() {
    let (first, _, _) = transport(vec![
        Ok(status_online()),
        Ok(ack("USDT/USD")),
        Ok(ack("USDC/USD")),
        Ok(malformed_json(1)),
        Ok(heartbeat(2)),
        Ok(malformed_json(3)),
        Ok(malformed_json(4)),
        Ok(ticker("USDT/USD", 5)),
        Ok(ticker("USDC/USD", 10)),
    ]);
    let (sentinel_second, _, _) = transport(vec![Ok(KrakenWsFrame::Closed(
        "unexpected reconnect".into(),
    ))]);
    let attempts = Arc::new(Mutex::new(VecDeque::from([Ok(first), Ok(sentinel_second)])));
    let runner = KrakenWsRunner::new(
        ScriptedConnector {
            attempts: Arc::clone(&attempts),
        },
        RecordingSleeper::default(),
        KrakenReconnectPolicy::default(),
    );
    let (shutdown_tx, mut shutdown) = watch::channel(false);
    let priced = Arc::new(Mutex::new(false));
    let captured = Arc::clone(&priced);
    let mut state = KrakenFxState::default();

    runner
        .run_attempts(&mut state, 2, &mut shutdown, move |snapshot| {
            if snapshot.pricing_status(SOURCE_NS + 100_000_000).is_priced() {
                *captured.lock().unwrap() = true;
                shutdown_tx.send(true).unwrap();
            }
        })
        .await;

    assert!(
        *priced.lock().unwrap(),
        "valid heartbeat must reset the counter"
    );
    assert_eq!(
        attempts.lock().unwrap().len(),
        1,
        "must stay on first session"
    );
}

#[tokio::test]
async fn soft_drop_records_separate_activity_without_marks_or_valid_inbound_advance() {
    let (transport, _, _) = transport(vec![
        Ok(status_online()),
        Ok(ack("USDT/USD")),
        Ok(ack("USDC/USD")),
        Ok(malformed_ticker(1)),
        Ok(KrakenWsFrame::Closed("fixture complete".into())),
    ]);
    let connector = ScriptedConnector {
        attempts: Arc::new(Mutex::new(VecDeque::from([Ok(transport)]))),
    };
    let runner = KrakenWsRunner::new(
        connector,
        RecordingSleeper::default(),
        KrakenReconnectPolicy::default(),
    );
    let observed = Arc::new(Mutex::new(Vec::new()));
    let captured = Arc::clone(&observed);
    let mut state = KrakenFxState::default();
    let (_shutdown_tx, mut shutdown) = watch::channel(false);

    runner
        .run_attempts(&mut state, 1, &mut shutdown, move |snapshot| {
            captured
                .lock()
                .unwrap()
                .push(snapshot.audit_snapshot(&KrakenLiveConfig::default(), SOURCE_NS + 2_000_000));
        })
        .await;

    let observed = observed.lock().unwrap();
    let dropped = observed
        .iter()
        .find(|audit| audit.frame_diagnostics.cumulative_frame_drops == 1)
        .expect("soft-drop observation");
    assert_eq!(dropped.last_inbound_receive_time_utc_ns, Some(SOURCE_NS));
    assert_eq!(
        dropped.frame_diagnostics.last_soft_drop_receive_time_utc_ns,
        Some(SOURCE_NS + 1_000_000)
    );
    assert_eq!(dropped.frame_diagnostics.consecutive_frame_drops, 1);
    assert!(dropped
        .frame_diagnostics
        .last_frame_error
        .as_deref()
        .is_some_and(|error| error.contains("ticker schema")));
    assert!(dropped.usdt_usd.is_none());
    assert!(dropped.usdc_usd.is_none());
}

#[tokio::test]
async fn diagnostics_accumulate_while_valid_text_resets_only_consecutive_count() {
    let (transport, _, _) = transport(vec![
        Ok(malformed_json(1)),
        Ok(heartbeat(2)),
        Ok(malformed_json(3)),
        Ok(malformed_json(4)),
        Ok(ticker("USDT/USD", 5)),
        Ok(KrakenWsFrame::Closed("fixture complete".into())),
    ]);
    let connector = ScriptedConnector {
        attempts: Arc::new(Mutex::new(VecDeque::from([Ok(transport)]))),
    };
    let runner = KrakenWsRunner::new(
        connector,
        RecordingSleeper::default(),
        KrakenReconnectPolicy::default(),
    );
    let observed = Arc::new(Mutex::new(Vec::new()));
    let captured = Arc::clone(&observed);
    let mut state = KrakenFxState::default();
    let (_shutdown_tx, mut shutdown) = watch::channel(false);

    runner
        .run_attempts(&mut state, 1, &mut shutdown, move |snapshot| {
            captured
                .lock()
                .unwrap()
                .push(snapshot.audit_snapshot(&KrakenLiveConfig::default(), SOURCE_NS + 6_000_000));
        })
        .await;

    let observed = observed.lock().unwrap();
    assert!(observed.iter().any(|audit| {
        audit.frame_diagnostics.cumulative_frame_drops == 1
            && audit.frame_diagnostics.consecutive_frame_drops == 0
            && audit.last_inbound_receive_time_utc_ns == Some(SOURCE_NS + 2_000_000)
    }));
    assert!(observed.iter().any(|audit| {
        audit.frame_diagnostics.cumulative_frame_drops == 3
            && audit.frame_diagnostics.consecutive_frame_drops == 2
            && audit.last_inbound_receive_time_utc_ns == Some(SOURCE_NS + 2_000_000)
    }));
    assert!(observed.iter().any(|audit| {
        audit.frame_diagnostics.cumulative_frame_drops == 3
            && audit.frame_diagnostics.consecutive_frame_drops == 0
            && audit.last_inbound_receive_time_utc_ns == Some(SOURCE_NS + 5_000_000)
    }));
}

#[tokio::test]
async fn control_plane_protocol_errors_reconnect_immediately() {
    let cases = [
        (
            json!({
                "channel": "status",
                "data": [{"system": "online"}]
            }),
            "type string missing",
        ),
        (
            json!({
                "method": "subscribe",
                "success": true,
                "result": {
                    "channel": "ticker",
                    "event_trigger": "bbo",
                    "snapshot": true
                }
            }),
            "symbol string missing",
        ),
        (
            json!({
                "method": "subscribe",
                "success": true,
                "result": {
                    "channel": "ticker",
                    "event_trigger": 42,
                    "snapshot": true,
                    "symbol": "USDT/USD"
                }
            }),
            "event_trigger string",
        ),
        (json!({"method": "pong"}), "pong success bool missing"),
    ];

    for (invalid, expected_error) in cases {
        let invalid = KrakenWsFrame::Text {
            raw: invalid.to_string(),
            receive_time_utc_ns: SOURCE_NS,
        };
        let (first, _, _) = transport(vec![
            Ok(invalid),
            Ok(status_online()),
            Ok(ack("USDT/USD")),
            Ok(ack("USDC/USD")),
            Ok(ticker("USDT/USD", 5)),
            Ok(ticker("USDC/USD", 10)),
            Ok(KrakenWsFrame::Closed(
                "first session fixture complete".into(),
            )),
        ]);
        let (second, _, _) = transport(vec![Ok(KrakenWsFrame::Closed("second session".into()))]);
        let attempts = Arc::new(Mutex::new(VecDeque::from([Ok(first), Ok(second)])));
        let runner = KrakenWsRunner::new(
            ScriptedConnector {
                attempts: Arc::clone(&attempts),
            },
            RecordingSleeper::default(),
            KrakenReconnectPolicy::default(),
        );
        let priced = Arc::new(Mutex::new(false));
        let captured_priced = Arc::clone(&priced);
        let errors = Arc::new(Mutex::new(Vec::new()));
        let captured_errors = Arc::clone(&errors);
        let mut state = KrakenFxState::default();
        let (_shutdown_tx, mut shutdown) = watch::channel(false);

        runner
            .run_attempts(&mut state, 2, &mut shutdown, move |snapshot| {
                *captured_priced.lock().unwrap() |=
                    snapshot.pricing_status(SOURCE_NS + 100_000_000).is_priced();
                if let Some(error) = snapshot.last_error() {
                    captured_errors.lock().unwrap().push(error.to_owned());
                }
            })
            .await;

        assert!(attempts.lock().unwrap().is_empty());
        assert!(!*priced.lock().unwrap());
        assert!(
            errors
                .lock()
                .unwrap()
                .iter()
                .any(|error| error.contains(expected_error)),
            "missing immediate Protocol error {expected_error:?}"
        );
    }
}
#[tokio::test]
async fn reconnects_with_bounded_backoff_and_keeps_exact_errors() {
    let (final_transport, _, _) = transport(vec![Ok(KrakenWsFrame::Closed("server close".into()))]);
    let connector = ScriptedConnector {
        attempts: Arc::new(Mutex::new(VecDeque::from([
            Err(KrakenWsError::Transport("tls eof".into())),
            Err(KrakenWsError::Transport("HTTP 503".into())),
            Ok(final_transport),
        ]))),
    };
    let sleeper = RecordingSleeper::default();
    let delays = Arc::clone(&sleeper.0);
    let policy = KrakenReconnectPolicy {
        initial_backoff: Duration::from_millis(100),
        max_backoff: Duration::from_millis(150),
        read_timeout: Duration::from_secs(30),
    };
    let runner = KrakenWsRunner::new(connector, sleeper, policy);
    let errors = Arc::new(Mutex::new(Vec::new()));
    let captured = Arc::clone(&errors);
    let mut state = KrakenFxState::default();

    let (_shutdown_tx, mut shutdown) = watch::channel(false);
    runner
        .run_attempts(&mut state, 3, &mut shutdown, move |snapshot| {
            if let Some(error) = snapshot.last_error() {
                captured.lock().unwrap().push(error.to_string());
            }
        })
        .await;

    assert_eq!(
        &*delays.lock().unwrap(),
        &[Duration::from_millis(100), Duration::from_millis(150)]
    );
    let errors = errors.lock().unwrap();
    assert!(
        errors.iter().any(|error| error.contains("tls eof")),
        "{errors:?}"
    );
    assert!(
        errors.iter().any(|error| error.contains("HTTP 503")),
        "{errors:?}"
    );
}

#[tokio::test]
async fn cooperative_shutdown_clears_marks_and_observes_disconnected() {
    let (transport, _, _) = transport(vec![
        Ok(status_online()),
        Ok(ack("USDT/USD")),
        Ok(ack("USDC/USD")),
        Ok(ticker("USDT/USD", 5)),
        Ok(ticker("USDC/USD", 10)),
    ]);
    let connector = ScriptedConnector {
        attempts: Arc::new(Mutex::new(VecDeque::from([Ok(transport)]))),
    };
    let runner = KrakenWsRunner::new(
        connector,
        RecordingSleeper::default(),
        KrakenReconnectPolicy::default(),
    );
    let (shutdown_tx, mut shutdown) = watch::channel(false);
    let observed = Arc::new(Mutex::new(Vec::new()));
    let captured = Arc::clone(&observed);
    let mut state = KrakenFxState::default();

    runner
        .run_attempts(&mut state, usize::MAX, &mut shutdown, move |snapshot| {
            if snapshot.pricing_status(SOURCE_NS + 100_000_000).is_priced() {
                shutdown_tx.send(true).unwrap();
            }
            captured.lock().unwrap().push(snapshot.clone());
        })
        .await;

    assert!(matches!(
        state.transport_health(),
        KrakenTransportHealth::Disconnected
    ));
    assert!(state.mark(reference_fx::FxPair::UsdtUsd).is_none());
    assert!(state.mark(reference_fx::FxPair::UsdcUsd).is_none());
    assert!(state.last_error().unwrap().contains("shutdown"));
    assert!(matches!(
        observed.lock().unwrap().last().unwrap().transport_health(),
        KrakenTransportHealth::Disconnected
    ));
}

#[tokio::test]
async fn initial_backoff_is_clamped_and_generation_is_monotonic_across_runs() {
    let connector = ScriptedConnector {
        attempts: Arc::new(Mutex::new(VecDeque::from([
            Err(KrakenWsError::Transport("one".into())),
            Err(KrakenWsError::Transport("two".into())),
            Err(KrakenWsError::Transport("three".into())),
        ]))),
    };
    let sleeper = RecordingSleeper::default();
    let delays = Arc::clone(&sleeper.0);
    let runner = KrakenWsRunner::new(
        connector,
        sleeper,
        KrakenReconnectPolicy {
            initial_backoff: Duration::from_millis(200),
            max_backoff: Duration::from_millis(150),
            read_timeout: Duration::from_secs(30),
        },
    );
    let generations = Arc::new(Mutex::new(Vec::new()));
    let mut state = KrakenFxState::default();
    let captured = Arc::clone(&generations);
    let (_shutdown_tx, mut shutdown) = watch::channel(false);
    runner
        .run_attempts(&mut state, 2, &mut shutdown, move |snapshot| {
            if let KrakenTransportHealth::Connecting { generation } = snapshot.transport_health() {
                captured.lock().unwrap().push(generation);
            }
        })
        .await;
    let captured = Arc::clone(&generations);
    let (_shutdown_tx, mut shutdown) = watch::channel(false);
    runner
        .run_attempts(&mut state, 1, &mut shutdown, move |snapshot| {
            if let KrakenTransportHealth::Connecting { generation } = snapshot.transport_health() {
                captured.lock().unwrap().push(generation);
            }
        })
        .await;

    assert_eq!(&*delays.lock().unwrap(), &[Duration::from_millis(150)]);
    assert_eq!(&*generations.lock().unwrap(), &[1, 2, 3]);
}

#[tokio::test]
async fn shutdown_interrupts_pending_connect() {
    let entered = Arc::new(Notify::new());
    let runner = KrakenWsRunner::new(
        PendingConnector {
            entered: Arc::clone(&entered),
        },
        RecordingSleeper::default(),
        KrakenReconnectPolicy::default(),
    );
    let (shutdown_tx, mut shutdown) = watch::channel(false);
    let observed = Arc::new(Mutex::new(Vec::new()));
    let captured = Arc::clone(&observed);
    let mut state = KrakenFxState::default();

    tokio::time::timeout(Duration::from_secs(1), async {
        tokio::join!(
            runner.run_attempts(&mut state, 1, &mut shutdown, move |snapshot| {
                captured.lock().unwrap().push(snapshot.clone());
            }),
            async {
                entered.notified().await;
                shutdown_tx.send(true).unwrap();
            }
        );
    })
    .await
    .expect("pending connect did not respond to shutdown");

    assert_shutdown_disconnect(&state, &observed);
}

#[tokio::test]
async fn shutdown_interrupts_pending_initial_subscribe_send() {
    let entered = Arc::new(Notify::new());
    let (mut transport, sent_text, _) = transport(vec![]);
    transport.block_send_text = Some(Arc::clone(&entered));
    let connector = ScriptedConnector {
        attempts: Arc::new(Mutex::new(VecDeque::from([Ok(transport)]))),
    };
    let runner = KrakenWsRunner::new(
        connector,
        RecordingSleeper::default(),
        KrakenReconnectPolicy::default(),
    );
    let (shutdown_tx, mut shutdown) = watch::channel(false);
    let observed = Arc::new(Mutex::new(Vec::new()));
    let captured = Arc::clone(&observed);
    let mut state = KrakenFxState::default();

    tokio::time::timeout(Duration::from_secs(1), async {
        tokio::join!(
            runner.run_attempts(&mut state, 1, &mut shutdown, move |snapshot| {
                captured.lock().unwrap().push(snapshot.clone());
            }),
            async {
                entered.notified().await;
                shutdown_tx.send(true).unwrap();
            }
        );
    })
    .await
    .expect("pending subscribe send_text did not respond to shutdown");

    let sent_text = sent_text.lock().unwrap();
    assert_eq!(sent_text.len(), 1);
    assert_eq!(sent_text[0]["method"], "subscribe");
    drop(sent_text);
    assert_shutdown_disconnect(&state, &observed);
}

#[tokio::test]
async fn shutdown_interrupts_pending_send_pong_and_clears_live_marks() {
    let entered = Arc::new(Notify::new());
    let (mut transport, _, sent_pongs) = transport(vec![
        Ok(status_online()),
        Ok(ack("USDT/USD")),
        Ok(ack("USDC/USD")),
        Ok(ticker("USDT/USD", 5)),
        Ok(ticker("USDC/USD", 10)),
        Ok(KrakenWsFrame::Ping(vec![7, 8, 9])),
    ]);
    transport.block_send_pong = Some(Arc::clone(&entered));
    let connector = ScriptedConnector {
        attempts: Arc::new(Mutex::new(VecDeque::from([Ok(transport)]))),
    };
    let runner = KrakenWsRunner::new(
        connector,
        RecordingSleeper::default(),
        KrakenReconnectPolicy::default(),
    );
    let (shutdown_tx, mut shutdown) = watch::channel(false);
    let observed = Arc::new(Mutex::new(Vec::new()));
    let captured = Arc::clone(&observed);
    let mut state = KrakenFxState::default();

    tokio::time::timeout(Duration::from_secs(1), async {
        tokio::join!(
            runner.run_attempts(&mut state, 1, &mut shutdown, move |snapshot| {
                captured.lock().unwrap().push(snapshot.clone());
            }),
            async {
                entered.notified().await;
                shutdown_tx.send(true).unwrap();
            }
        );
    })
    .await
    .expect("pending send_pong did not respond to shutdown");

    assert_eq!(&*sent_pongs.lock().unwrap(), &[vec![7, 8, 9]]);
    assert!(
        observed
            .lock()
            .unwrap()
            .iter()
            .any(|snapshot| snapshot.pricing_status(SOURCE_NS + 100_000_000).is_priced()),
        "fixture must prove marks existed before shutdown"
    );
    assert_shutdown_disconnect(&state, &observed);
}

#[tokio::test]
async fn shutdown_interrupts_pending_reconnect_backoff() {
    let entered = Arc::new(Notify::new());
    let durations = Arc::new(Mutex::new(Vec::new()));
    let sleeper = PendingSleeper {
        entered: Arc::clone(&entered),
        durations: Arc::clone(&durations),
    };
    let connector = ScriptedConnector {
        attempts: Arc::new(Mutex::new(VecDeque::from([Err(KrakenWsError::Transport(
            "first connect failed".into(),
        ))]))),
    };
    let runner = KrakenWsRunner::new(
        connector,
        sleeper,
        KrakenReconnectPolicy {
            initial_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_secs(1),
            read_timeout: Duration::from_secs(30),
        },
    );
    let (shutdown_tx, mut shutdown) = watch::channel(false);
    let observed = Arc::new(Mutex::new(Vec::new()));
    let captured = Arc::clone(&observed);
    let mut state = KrakenFxState::default();

    tokio::time::timeout(Duration::from_secs(1), async {
        tokio::join!(
            runner.run_attempts(&mut state, 2, &mut shutdown, move |snapshot| {
                captured.lock().unwrap().push(snapshot.clone());
            }),
            async {
                entered.notified().await;
                shutdown_tx.send(true).unwrap();
            }
        );
    })
    .await
    .expect("pending reconnect backoff did not respond to shutdown");

    assert_eq!(&*durations.lock().unwrap(), &[Duration::from_millis(100)]);
    assert_shutdown_disconnect(&state, &observed);
}

#[tokio::test]
async fn zero_backoff_policy_never_busy_loops() {
    let connector = ScriptedConnector {
        attempts: Arc::new(Mutex::new(VecDeque::from([
            Err(KrakenWsError::Transport("one".into())),
            Err(KrakenWsError::Transport("two".into())),
            Err(KrakenWsError::Transport("three".into())),
        ]))),
    };
    let sleeper = RecordingSleeper::default();
    let delays = Arc::clone(&sleeper.0);
    let runner = KrakenWsRunner::new(
        connector,
        sleeper,
        KrakenReconnectPolicy {
            initial_backoff: Duration::ZERO,
            max_backoff: Duration::ZERO,
            read_timeout: Duration::from_secs(30),
        },
    );
    let (_shutdown_tx, mut shutdown) = watch::channel(false);
    let mut state = KrakenFxState::default();

    runner
        .run_attempts(&mut state, 3, &mut shutdown, |_| {})
        .await;

    assert_eq!(
        &*delays.lock().unwrap(),
        &[Duration::from_millis(1), Duration::from_millis(1)]
    );
}

#[tokio::test]
async fn sub_millisecond_backoff_normalizes_then_grows_to_precise_max() {
    let connector = ScriptedConnector {
        attempts: Arc::new(Mutex::new(VecDeque::from([
            Err(KrakenWsError::Transport("one".into())),
            Err(KrakenWsError::Transport("two".into())),
            Err(KrakenWsError::Transport("three".into())),
            Err(KrakenWsError::Transport("four".into())),
        ]))),
    };
    let sleeper = RecordingSleeper::default();
    let delays = Arc::clone(&sleeper.0);
    let runner = KrakenWsRunner::new(
        connector,
        sleeper,
        KrakenReconnectPolicy {
            initial_backoff: Duration::from_micros(500),
            max_backoff: Duration::from_micros(3_500),
            read_timeout: Duration::from_secs(30),
        },
    );
    let (_shutdown_tx, mut shutdown) = watch::channel(false);
    let mut state = KrakenFxState::default();

    runner
        .run_attempts(&mut state, 4, &mut shutdown, |_| {})
        .await;

    let delays = delays.lock().unwrap();
    assert_eq!(
        &*delays,
        &[
            Duration::from_millis(1),
            Duration::from_millis(2),
            Duration::from_micros(3_500),
        ]
    );
    assert!(delays
        .iter()
        .all(|delay| *delay >= Duration::from_millis(1)));
    assert!(delays
        .iter()
        .all(|delay| *delay <= Duration::from_micros(3_500)));
}
