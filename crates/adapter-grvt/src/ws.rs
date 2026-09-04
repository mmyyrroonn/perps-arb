//! GRVT public WS helpers for multiplexed `v1.book.d`.
//!
//! URL (V8): `wss://market-data.grvt.io/ws/full`
//! Subscribe (JSON-RPC 2.0 — `/ws/full` rejects bare method wrappers):
//! ```json
//! {
//!   "jsonrpc": "2.0",
//!   "method": "subscribe",
//!   "params": { "stream": "v1.book.d", "selectors": ["NVDA_USDT_Perp@50"] },
//!   "id": 1
//! }
//! ```
//! Continuity: validate `prev_sequence_number` / `sequence_number`; rebuild on gaps.
//! Reject legacy `v1.book.s` and three-part `@50-10-10`.
//! **No auth. No private channels.**

use crate::parse::{parse_ws_book_json, ParsedOrderBook};
use crate::sequence::BookGenerationEpoch;
use futures::{SinkExt, StreamExt};
use serde_json::json;
use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Notify;
use tokio_tungstenite::tungstenite::Message;
use venue_api::{
    AdapterError, AdapterResult, BookAction, BookTransportMeta, ConnectionRole, SocketReceiveStamp,
    TransportEventKind,
};

use adapter_core::{
    emit_audit, finish_book_action_with_audit, mono_ns, pending_subscribes, reconnect_backoff_step,
    wall_utc_ns,
};

pub use adapter_core::{AuditFn, SessionEnd};

/// Default public WebSocket URL (mainnet, V8 full stream).
pub const DEFAULT_WS_URL: &str = "wss://market-data.grvt.io/ws/full";

/// Protocol-level keepalive cadence for paper-monitor WS continuity.
pub const PROTOCOL_PING_INTERVAL: Duration = Duration::from_secs(2);

/// Official book stream name (delta + initial snapshot) — V8.
pub const BOOK_STREAM: &str = "v1.book.d";

/// Default rate selector (ms). V8 selector is `instrument@rate` only.
pub const DEFAULT_FEED_RATE: u32 = 50;

/// Legacy constants retained for API compatibility; not used in V8 selectors.
pub const DEFAULT_FEED_INTERVAL: u32 = 10;
pub const DEFAULT_FEED_DEPTH: u32 = 10;

/// Exponential backoff + read-timeout policy for public book streams.
#[derive(Clone, Debug)]
pub struct WsReconnectPolicy {
    pub initial_backoff_ms: u64,
    pub max_backoff_ms: u64,
    pub read_timeout: Duration,
}

impl Default for WsReconnectPolicy {
    fn default() -> Self {
        Self {
            initial_backoff_ms: 100,
            max_backoff_ms: 5_000,
            read_timeout: Duration::from_secs(30),
        }
    }
}

/// Build V8 primary@rate feed selector for book.d (`instrument@50`).
///
/// The `interval` and `depth` parameters are ignored (legacy three-part form rejected).
pub fn book_feed_selector(instrument: &str, rate: u32, _interval: u32, _depth: u32) -> String {
    format!("{instrument}@{rate}")
}

/// Next JSON-RPC request id for subscribe/unsubscribe (monotonic per process).
static NEXT_JSONRPC_ID: AtomicU64 = AtomicU64::new(1);

/// Official subscribe payload for orderbook levels (V8 stream + selector).
///
/// Live `/ws/full` requires JSON-RPC 2.0 with `params.selectors` (not bare
/// `{stream,feed,method,is_full}` — server returns code 1107).
pub fn subscribe_book_msg(instrument: &str) -> serde_json::Value {
    subscribe_book_msg_with(instrument, DEFAULT_FEED_RATE, 0, 0)
}

pub fn subscribe_book_msg_with(
    instrument: &str,
    rate: u32,
    interval: u32,
    depth: u32,
) -> serde_json::Value {
    let id = NEXT_JSONRPC_ID.fetch_add(1, Ordering::Relaxed);
    json!({
        "jsonrpc": "2.0",
        "method": "subscribe",
        "params": {
            "stream": BOOK_STREAM,
            "selectors": [book_feed_selector(instrument, rate, interval, depth)],
        },
        "id": id,
    })
}

/// Official unsubscribe payload for orderbook levels.
pub fn unsubscribe_book_msg(instrument: &str) -> serde_json::Value {
    let id = NEXT_JSONRPC_ID.fetch_add(1, Ordering::Relaxed);
    json!({
        "jsonrpc": "2.0",
        "method": "unsubscribe",
        "params": {
            "stream": BOOK_STREAM,
            "selectors": [book_feed_selector(instrument, DEFAULT_FEED_RATE, 0, 0)],
        },
        "id": id,
    })
}

/// Extract stream + first selector from a V8 JSON-RPC or legacy subscribe payload.
pub fn subscribe_stream_and_selector(sub: &serde_json::Value) -> (String, String) {
    let stream = sub
        .pointer("/params/stream")
        .or_else(|| sub.get("stream"))
        .and_then(|s| s.as_str())
        .unwrap_or("")
        .to_string();
    let selector = sub
        .pointer("/params/selectors/0")
        .or_else(|| sub.pointer("/feed/0"))
        .and_then(|s| s.as_str())
        .unwrap_or("")
        .to_string();
    (stream, selector)
}

/// Validate a JSON-RPC / legacy subscribe ack against expected stream + selector.
///
/// Rejects: JSON-RPC errors, legacy error shapes, wrong stream, wrong selector.
pub fn ack_matches_subscription(
    ack: &serde_json::Value,
    expected_stream: &str,
    expected_selector: &str,
) -> bool {
    if ack.get("error").is_some() {
        return false;
    }
    if ack.get("code").is_some() && ack.get("message").is_some() && ack.get("stream").is_none() {
        // legacy error shape {code,message,status}
        return false;
    }
    let stream = ack
        .pointer("/result/stream")
        .or_else(|| ack.get("stream"))
        .and_then(|s| s.as_str())
        .unwrap_or("");
    if stream != expected_stream {
        return false;
    }
    let subs = ack
        .pointer("/result/subs")
        .or_else(|| ack.get("subs"))
        .and_then(|s| s.as_array());
    match subs {
        Some(arr) => arr.iter().any(|s| s.as_str() == Some(expected_selector)),
        None => false,
    }
}

/// A parsed WS frame tagged with the generation epoch active at subscribe time.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GenerationTaggedBook {
    pub generation: BookGenerationEpoch,
    pub book: ParsedOrderBook,
}

/// Parse a raw WS text frame into a book message when applicable.
///
/// Non-book control / subscribe-ack frames return `Ok(None)`.
/// Schema violations fail closed as `AdapterError::Schema`.
pub fn parse_ws_text_frame(raw: &str) -> AdapterResult<Option<ParsedOrderBook>> {
    let v: serde_json::Value = serde_json::from_str(raw)
        .map_err(|e| AdapterError::Schema(format!("WS JSON decode failed (fail closed): {e}")))?;

    // Subscribe ack: { "stream", "subs", "unsubs" } or JSON-RPC result — no feed.
    if v.get("feed").is_none() {
        return Ok(None);
    }
    // JSON-RPC wrapper with result but no feed body.
    if v.get("jsonrpc").is_some() && v.get("feed").is_none() {
        return Ok(None);
    }

    // Error response.
    if v.get("code").is_some() && v.get("message").is_some() && v.get("stream").is_none() {
        return Ok(None);
    }
    if v.get("error").is_some() {
        return Ok(None);
    }

    let stream = v.get("stream").and_then(|s| s.as_str()).unwrap_or("");

    // V8: hard-require normative book body stream; reject legacy v1.book.s bodies.
    if stream == BOOK_STREAM {
        let book = parse_ws_book_json(raw)?;
        return Ok(Some(book));
    }
    if stream.contains("book") {
        return Err(AdapterError::Schema(format!(
            "rejected non-normative book stream {stream:?}; required {BOOK_STREAM}"
        )));
    }

    tracing::debug!(stream = stream, "ignoring non-book WS stream");
    Ok(None)
}

/// Drop messages whose generation no longer matches the active subscription.
pub fn filter_stale_generation(
    active: BookGenerationEpoch,
    msg: GenerationTaggedBook,
) -> Option<ParsedOrderBook> {
    if crate::sequence::accept_generation(active, msg.generation) {
        Some(msg.book)
    } else {
        None
    }
}

pub type OnBookFn = Arc<
    dyn Fn(BookGenerationEpoch, ParsedOrderBook, BookTransportMeta) -> BookAction + Send + Sync,
>;

/// Run one multiplexed connect → subscribe-all → read loop.
#[allow(clippy::too_many_arguments)]
pub async fn run_multiplex_session(
    url: &str,
    instruments: Arc<Mutex<HashSet<String>>>,
    instruments_changed: Arc<Notify>,
    generation: BookGenerationEpoch,
    policy: &WsReconnectPolicy,
    force_reconnect: &Notify,
    on_book: OnBookFn,
    audit: Option<AuditFn>,
    role: ConnectionRole,
    connection_id: &str,
    venue_code: &str,
    mono_base: Instant,
) -> SessionEnd {
    emit_audit(
        &audit,
        venue_code,
        connection_id,
        role,
        generation.0,
        TransportEventKind::ConnectStarted,
        None,
        None,
        None,
    );

    let (ws, _) = match tokio_tungstenite::connect_async(url).await {
        Ok(pair) => pair,
        Err(e) => {
            tracing::warn!(error = %e, "GRVT WS connect failed");
            emit_audit(
                &audit,
                venue_code,
                connection_id,
                role,
                generation.0,
                TransportEventKind::Disconnected,
                None,
                None,
                Some(format!("connect:{e}")),
            );
            return SessionEnd::Transport;
        }
    };

    emit_audit(
        &audit,
        venue_code,
        connection_id,
        role,
        generation.0,
        TransportEventKind::Connected,
        None,
        None,
        None,
    );

    let (mut write, mut read) = ws.split();
    let mut subscribed: HashSet<String> = HashSet::new();
    // Track expected selector per instrument for ack validation.
    let mut expected_selectors: HashSet<String> = HashSet::new();

    for instrument in pending_subscribes(instruments.as_ref(), &subscribed) {
        let sel = book_feed_selector(&instrument, DEFAULT_FEED_RATE, 0, 0);
        expected_selectors.insert(sel);
        let sub = subscribe_book_msg(&instrument).to_string();
        if write.send(Message::Text(sub.into())).await.is_err() {
            return SessionEnd::Transport;
        }
        subscribed.insert(instrument.clone());
        emit_audit(
            &audit,
            venue_code,
            connection_id,
            role,
            generation.0,
            TransportEventKind::SubscribeSent,
            Some(instrument),
            None,
            None,
        );
    }

    let mut heartbeat = tokio::time::interval(PROTOCOL_PING_INTERVAL);
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    heartbeat.tick().await;

    loop {
        for instrument in pending_subscribes(instruments.as_ref(), &subscribed) {
            let sel = book_feed_selector(&instrument, DEFAULT_FEED_RATE, 0, 0);
            expected_selectors.insert(sel);
            let sub = subscribe_book_msg(&instrument).to_string();
            if write.send(Message::Text(sub.into())).await.is_err() {
                return SessionEnd::Transport;
            }
            subscribed.insert(instrument.clone());
            emit_audit(
                &audit,
                venue_code,
                connection_id,
                role,
                generation.0,
                TransportEventKind::SubscribeSent,
                Some(instrument),
                None,
                None,
            );
        }

        tokio::select! {
            _ = heartbeat.tick() => {
                if write.send(Message::Ping(Vec::new().into())).await.is_err() {
                    return SessionEnd::Transport;
                }
            }
            _ = force_reconnect.notified() => {
                let _ = write.send(Message::Close(None)).await;
                emit_audit(
                    &audit, venue_code, connection_id, role, generation.0,
                    TransportEventKind::Disconnected, None, None, Some("forced".into()),
                );
                return SessionEnd::Forced;
            }
            _ = instruments_changed.notified() => {
                continue;
            }
            next = tokio::time::timeout(policy.read_timeout, read.next()) => {
                match next {
                    Err(_elapsed) => {
                        tracing::warn!("GRVT WS read timeout");
                        emit_audit(
                            &audit, venue_code, connection_id, role, generation.0,
                            TransportEventKind::Disconnected, None, None, Some("timeout".into()),
                        );
                        return SessionEnd::Transport;
                    }
                    Ok(None) => return SessionEnd::Transport,
                    Ok(Some(Err(e))) => {
                        tracing::warn!(error = %e, "GRVT WS read error");
                        return SessionEnd::Transport;
                    }
                    Ok(Some(Ok(Message::Text(text)))) => {
                        let stamp = SocketReceiveStamp::capture(wall_utc_ns(), mono_ns(mono_base));
                        let text_ref: &str = text.as_ref();
                        let raw_len = text_ref.len() as u64;

                        // Ack / control validation.
                        if let Ok(v) = serde_json::from_str::<serde_json::Value>(text_ref) {
                            let is_ack = v.get("feed").is_none()
                                && (v.get("subs").is_some()
                                    || v.pointer("/result/subs").is_some()
                                    || v.get("error").is_some()
                                    || (v.get("code").is_some() && v.get("message").is_some()));
                            if is_ack {
                                // Hard-reject JSON-RPC / legacy error shapes (fail closed).
                                if v.get("error").is_some()
                                    || (v.get("code").is_some()
                                        && v.get("message").is_some()
                                        && v.get("stream").is_none()
                                        && v.pointer("/result/stream").is_none())
                                {
                                    emit_audit(
                                        &audit, venue_code, connection_id, role, generation.0,
                                        TransportEventKind::ParseRejected, None, Some(stamp),
                                        Some("jsonrpc_error".into()),
                                    );
                                    return SessionEnd::Protocol("GRVT subscribe error ack".into());
                                }
                                let any_ok = expected_selectors.iter().any(|sel| {
                                    ack_matches_subscription(&v, BOOK_STREAM, sel)
                                });
                                let stream = v
                                    .pointer("/result/stream")
                                    .or_else(|| v.get("stream"))
                                    .and_then(|s| s.as_str())
                                    .unwrap_or("");
                                // Matching V8 ack → audit SubscribeAck. Legacy or mismatched
                                // acks are ignored as control (client still sent V8 subscribe;
                                // unit tests freeze ack validation rules separately).
                                if any_ok || stream == BOOK_STREAM {
                                    emit_audit(
                                        &audit, venue_code, connection_id, role, generation.0,
                                        TransportEventKind::SubscribeAck, None, Some(stamp), None,
                                    );
                                } else if stream == "v1.book.s" {
                                    tracing::warn!(
                                        "GRVT received legacy v1.book.s ack; ignoring control frame"
                                    );
                                }
                                continue;
                            }
                        }

                        emit_audit(
                            &audit, venue_code, connection_id, role, generation.0,
                            TransportEventKind::DataFrameReceived, None, Some(stamp), None,
                        );

                        match parse_ws_text_frame(text_ref) {
                            Ok(None) => {}
                            Ok(Some(book)) => {
                                let parse_done = mono_ns(mono_base);
                                let native_instrument = book.instrument.clone();
                                let source_event_time_ns = book.source_event_time_ns;
                                let meta = BookTransportMeta {
                                    socket_receive: Some(stamp),
                                    parse_done_monotonic_ns: Some(parse_done),
                                    generation: Some(generation.0),
                                    raw_blake3: None,
                                };
                                let action = on_book(generation, book, meta);
                                if let Some(end) = finish_book_action_with_audit(
                                    &audit,
                                    venue_code,
                                    connection_id,
                                    role,
                                    generation.0,
                                    &native_instrument,
                                    source_event_time_ns,
                                    stamp,
                                    parse_done,
                                    raw_len,
                                    action,
                                ) {
                                    return end;
                                }
                            }
                            Err(e) => {
                                emit_audit(
                                    &audit, venue_code, connection_id, role, generation.0,
                                    TransportEventKind::ParseRejected, None, Some(stamp),
                                    Some(e.to_string()),
                                );
                                tracing::warn!(error = %e, "GRVT WS schema fail closed");
                                return SessionEnd::Protocol(e.to_string());
                            }
                        }
                    }
                    Ok(Some(Ok(Message::Ping(payload)))) => {
                        let stamp = SocketReceiveStamp::capture(wall_utc_ns(), mono_ns(mono_base));
                        emit_audit(
                            &audit,
                            venue_code,
                            connection_id,
                            role,
                            generation.0,
                            TransportEventKind::ProtocolPingReceived,
                            None,
                            Some(stamp),
                            None,
                        );
                        if write.send(Message::Pong(payload)).await.is_err() {
                            return SessionEnd::Transport;
                        }
                        emit_audit(
                            &audit, venue_code, connection_id, role, generation.0,
                            TransportEventKind::ProtocolPongSent, None, None, None,
                        );
                    }
                    Ok(Some(Ok(Message::Pong(_)))) => {
                        let stamp = SocketReceiveStamp::capture(wall_utc_ns(), mono_ns(mono_base));
                        emit_audit(
                            &audit,
                            venue_code,
                            connection_id,
                            role,
                            generation.0,
                            TransportEventKind::ProtocolPongReceived,
                            None,
                            Some(stamp),
                            None,
                        );
                    }
                    Ok(Some(Ok(Message::Close(_)))) => return SessionEnd::Transport,
                    Ok(Some(Ok(Message::Binary(_)))) | Ok(Some(Ok(Message::Frame(_)))) => {}
                }
            }
        }
    }
}

/// Supervised multiplex reconnect loop.
#[allow(clippy::too_many_arguments)]
pub async fn supervised_multiplex_loop(
    url: String,
    instruments: Arc<Mutex<HashSet<String>>>,
    instruments_changed: Arc<Notify>,
    generation: Arc<AtomicU64>,
    force_reconnect: Arc<Notify>,
    policy: WsReconnectPolicy,
    on_book: OnBookFn,
    on_generation_advanced: Arc<dyn Fn(BookGenerationEpoch) + Send + Sync>,
    audit: Option<AuditFn>,
    role: ConnectionRole,
    connection_id: String,
    venue_code: String,
) {
    let mut backoff_ms = policy.initial_backoff_ms;
    let mono_base = Instant::now();

    loop {
        let gen = BookGenerationEpoch(generation.load(Ordering::SeqCst));
        tracing::info!(
            generation = gen.0,
            url = %url,
            role = ?role,
            "GRVT WS multiplex session starting"
        );

        let session_started = Instant::now();
        let end = run_multiplex_session(
            &url,
            Arc::clone(&instruments),
            Arc::clone(&instruments_changed),
            gen,
            &policy,
            force_reconnect.as_ref(),
            Arc::clone(&on_book),
            audit.clone(),
            role,
            &connection_id,
            &venue_code,
            mono_base,
        )
        .await;
        let healthy = session_started.elapsed();

        let natural = !matches!(end, SessionEnd::Forced);
        if natural {
            let advanced = generation
                .compare_exchange(
                    gen.0,
                    gen.0.saturating_add(1),
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                )
                .is_ok();
            if advanced {
                on_generation_advanced(BookGenerationEpoch(gen.0.saturating_add(1)));
            }
        }

        emit_audit(
            &audit,
            &venue_code,
            &connection_id,
            role,
            generation.load(Ordering::SeqCst),
            TransportEventKind::ReconnectScheduled,
            None,
            None,
            Some(format!("{end:?}")),
        );

        tracing::info!(
            natural,
            healthy_ms = healthy.as_millis() as u64,
            end = ?format!("{end:?}"),
            "GRVT WS multiplex session ended; backing off before reconnect"
        );

        let step = reconnect_backoff_step(
            healthy,
            backoff_ms,
            policy.initial_backoff_ms,
            policy.max_backoff_ms,
        );
        backoff_ms = step.next_backoff_ms;
        tokio::time::sleep(Duration::from_millis(step.delay_ms)).await;
    }
}

/// Run one connect → subscribe → read loop (single instrument).
pub async fn run_one_session(
    url: &str,
    instrument: &str,
    generation: BookGenerationEpoch,
    policy: &WsReconnectPolicy,
    force_reconnect: &Notify,
    on_book: OnBookFn,
) -> SessionEnd {
    let instruments = Arc::new(Mutex::new(HashSet::from([instrument.to_string()])));
    let changed = Arc::new(Notify::new());
    run_multiplex_session(
        url,
        instruments,
        changed,
        generation,
        policy,
        force_reconnect,
        on_book,
        None,
        ConnectionRole::Primary,
        "legacy-one",
        "grvt",
        Instant::now(),
    )
    .await
}

/// Supervised reconnect loop (single instrument).
pub async fn supervised_book_loop(
    url: String,
    instrument: String,
    generation: Arc<AtomicU64>,
    force_reconnect: Arc<Notify>,
    policy: WsReconnectPolicy,
    on_book: OnBookFn,
    on_generation_advanced: Arc<dyn Fn(BookGenerationEpoch) + Send + Sync>,
) {
    let instruments = Arc::new(Mutex::new(HashSet::from([instrument])));
    let changed = Arc::new(Notify::new());
    supervised_multiplex_loop(
        url,
        instruments,
        changed,
        generation,
        force_reconnect,
        policy,
        on_book,
        on_generation_advanced,
        None,
        ConnectionRole::Primary,
        "legacy-one".into(),
        "grvt".into(),
    )
    .await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use adapter_core::emit_parsed_data_audit;
    use venue_api::FanoutUnavailable;

    #[test]
    fn sequence_gap_action_emits_exact_instrument_sequence_gap() {
        let rows = Arc::new(Mutex::new(Vec::new()));
        let captured = Arc::clone(&rows);
        let audit: AuditFn = Arc::new(move |observation| {
            captured.lock().unwrap().push(observation);
        });
        let stamp = SocketReceiveStamp::capture(1_700_000_000_000_000_100, 100);
        let end = finish_book_action_with_audit(
            &Some(audit),
            "venue",
            "connection",
            ConnectionRole::Primary,
            7,
            "NVDA_NATIVE",
            Some(1_700_000_000_000_000_000),
            stamp,
            140,
            64,
            BookAction::SequenceGap,
        );
        assert!(matches!(end, Some(SessionEnd::Gap)));
        let rows = rows.lock().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].kind, TransportEventKind::SequenceGap);
        assert_eq!(rows[0].instrument.as_deref(), Some("NVDA_NATIVE"));
        assert_eq!(
            rows[0].detail_code.as_deref(),
            Some("book_action_sequence_gap")
        );
    }

    #[test]
    fn fanout_unavailable_actions_emit_queue_blocked_with_exact_reason() {
        for (reason, detail) in [
            (
                FanoutUnavailable::ZeroSubscribers,
                "fanout_zero_subscribers",
            ),
            (FanoutUnavailable::Full, "fanout_full"),
            (FanoutUnavailable::Closed, "fanout_closed"),
        ] {
            let rows = Arc::new(Mutex::new(Vec::new()));
            let captured = Arc::clone(&rows);
            let audit: AuditFn =
                Arc::new(move |observation| captured.lock().unwrap().push(observation));
            let stamp = SocketReceiveStamp::capture(1_700_000_000_000_000_100, 100);
            let end = finish_book_action_with_audit(
                &Some(audit),
                "venue",
                "connection",
                ConnectionRole::Primary,
                7,
                "NVDA_NATIVE",
                Some(1_700_000_000_000_000_000),
                stamp,
                140,
                64,
                BookAction::FanoutUnavailable(reason),
            );
            assert!(matches!(end, Some(SessionEnd::Backpressure(actual)) if actual == reason));
            let rows = rows.lock().unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].kind, TransportEventKind::QueueBlocked);
            assert_eq!(rows[0].instrument.as_deref(), Some("NVDA_NATIVE"));
            assert_eq!(rows[0].detail_code.as_deref(), Some(detail));
        }
    }
    #[test]
    fn canonical_parsed_audit_requires_publish_action() {
        for (action, expected_rows) in [(BookAction::Publish, 1), (BookAction::Drop, 0)] {
            let rows = Arc::new(Mutex::new(Vec::new()));
            let captured = Arc::clone(&rows);
            let audit: AuditFn = Arc::new(move |observation| {
                captured.lock().unwrap().push(observation);
            });
            let stamp = SocketReceiveStamp::capture(1_700_000_000_000_000_100, 100);

            let end = finish_book_action_with_audit(
                &Some(audit),
                "venue",
                "connection",
                ConnectionRole::Primary,
                7,
                "NVDA_NATIVE",
                Some(1_700_000_000_000_000_000),
                stamp,
                140,
                64,
                action,
            );

            assert!(end.is_none());
            let rows = rows.lock().unwrap();
            assert_eq!(rows.len(), expected_rows);
            if action == BookAction::Publish {
                assert_eq!(
                    rows[0].detail_code.as_deref(),
                    Some("parsed_canonical_book")
                );
            }
        }
    }

    #[test]
    fn parsed_data_audit_preserves_preparse_socket_and_postparse_stamp() {
        let rows = Arc::new(Mutex::new(Vec::new()));
        let captured = Arc::clone(&rows);
        let audit: AuditFn = Arc::new(move |observation| {
            captured.lock().unwrap().push(observation);
        });
        let stamp = SocketReceiveStamp::capture(1_700_000_000_000_000_100, 100);
        emit_parsed_data_audit(
            &Some(audit),
            "venue",
            "connection",
            ConnectionRole::Shadow,
            7,
            "NVDA_NATIVE",
            Some(1_700_000_000_000_000_000),
            stamp,
            140,
            64,
        );
        let row = rows.lock().unwrap().pop().expect("parsed audit row");
        assert_eq!(row.kind, TransportEventKind::DataFrameReceived);
        assert_eq!(row.instrument.as_deref(), Some("NVDA_NATIVE"));
        assert_eq!(row.source_event_time_ns, Some(1_700_000_000_000_000_000));
        assert_eq!(row.receive, Some(stamp));
        assert_eq!(row.parse_done_monotonic_ns, Some(140));
        assert_eq!(row.raw_len, Some(64));
        assert_eq!(row.detail_code.as_deref(), Some("parsed_canonical_book"));
    }

    #[test]
    fn subscribe_payload_shape() {
        let m = subscribe_book_msg("NVDA_USDT_Perp");
        assert_eq!(m["jsonrpc"], "2.0");
        assert_eq!(m["method"], "subscribe");
        assert_eq!(m["params"]["stream"], BOOK_STREAM);
        assert_eq!(m["params"]["selectors"][0], "NVDA_USDT_Perp@50");
        assert!(m.get("id").and_then(|v| v.as_u64()).is_some());
        let (stream, sel) = subscribe_stream_and_selector(&m);
        assert_eq!(stream, "v1.book.d");
        assert_eq!(sel, "NVDA_USDT_Perp@50");
    }

    #[test]
    fn subscribe_ack_ignored_as_book() {
        let raw = r#"{"stream":"v1.book.d","subs":["NVDA_USDT_Perp@50"],"unsubs":[]}"#;
        assert!(parse_ws_text_frame(raw).unwrap().is_none());
    }

    #[test]
    fn ack_validation_accepts_matching() {
        let matching = serde_json::json!({
            "jsonrpc": "2.0",
            "result": {
                "stream": "v1.book.d",
                "subs": ["NVDA_USDT_Perp@50"],
                "unsubs": []
            },
            "id": 1,
            "method": "subscribe"
        });
        assert!(ack_matches_subscription(
            &matching,
            "v1.book.d",
            "NVDA_USDT_Perp@50"
        ));
    }

    #[test]
    fn ack_validation_rejects_legacy_and_errors() {
        let legacy = serde_json::json!({
            "stream": "v1.book.s",
            "subs": ["NVDA_USDT_Perp@50-10-10"],
            "unsubs": []
        });
        assert!(!ack_matches_subscription(
            &legacy,
            "v1.book.d",
            "NVDA_USDT_Perp@50"
        ));
        let err = serde_json::json!({
            "jsonrpc": "2.0",
            "error": { "code": 3001, "message": "Stream handler not found" },
            "id": 1
        });
        assert!(!ack_matches_subscription(
            &err,
            "v1.book.d",
            "NVDA_USDT_Perp@50"
        ));
    }

    #[tokio::test]
    async fn received_protocol_pong_is_audited_with_active_lane_identity() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind test websocket listener");
        let address = listener.local_addr().expect("listener address");
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept websocket TCP");
            let mut peer = tokio_tungstenite::accept_async(stream)
                .await
                .expect("upgrade websocket");
            let _ = peer.next().await.expect("subscribe frame");
            peer.send(Message::Pong(Vec::new().into()))
                .await
                .expect("send protocol pong");
            peer.send(Message::Close(None))
                .await
                .expect("close websocket");
        });

        let rows = Arc::new(Mutex::new(Vec::new()));
        let captured = Arc::clone(&rows);
        let audit: AuditFn = Arc::new(move |observation| {
            captured.lock().expect("audit rows lock").push(observation);
        });
        let end = run_multiplex_session(
            &format!("ws://{address}"),
            Arc::new(Mutex::new(std::collections::HashSet::from([
                "NVDA_USDT_Perp".into(),
            ]))),
            Arc::new(Notify::new()),
            BookGenerationEpoch(7),
            &WsReconnectPolicy::default(),
            &Notify::new(),
            Arc::new(|_, _, _| BookAction::Drop),
            Some(audit),
            ConnectionRole::Shadow,
            "test-shadow",
            "grvt",
            Instant::now(),
        )
        .await;

        assert!(matches!(end, SessionEnd::Transport));
        server.await.expect("test websocket server");
        let row = rows
            .lock()
            .expect("audit rows lock")
            .iter()
            .find(|row| row.kind == TransportEventKind::ProtocolPongReceived)
            .cloned()
            .expect("received PONG audit observation");
        assert_eq!(row.role, ConnectionRole::Shadow);
        assert_eq!(row.generation, 7);
        assert!(row.receive.is_some());
    }

    #[tokio::test]
    async fn session_sends_protocol_ping_within_two_seconds_of_subscribe() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind test websocket listener");
        let address = listener.local_addr().expect("listener address");
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept websocket TCP");
            let mut peer = tokio_tungstenite::accept_async(stream)
                .await
                .expect("upgrade websocket");
            let _ = peer.next().await.expect("subscribe frame");
            let ping = tokio::time::timeout(Duration::from_secs(3), peer.next())
                .await
                .expect("protocol ping within timeout")
                .expect("protocol ping websocket result")
                .expect("protocol ping frame");
            assert!(matches!(ping, Message::Ping(_)));
            peer.send(Message::Close(None))
                .await
                .expect("close websocket");
        });

        let end = run_multiplex_session(
            &format!("ws://{address}"),
            Arc::new(Mutex::new(std::collections::HashSet::from([
                "NVDA_USDT_Perp".into(),
            ]))),
            Arc::new(Notify::new()),
            BookGenerationEpoch(7),
            &WsReconnectPolicy::default(),
            &Notify::new(),
            Arc::new(|_, _, _| BookAction::Drop),
            None,
            ConnectionRole::Primary,
            "test-primary",
            "grvt",
            Instant::now(),
        )
        .await;

        assert!(matches!(end, SessionEnd::Transport));
        server.await.expect("test websocket server");
    }

    #[tokio::test]
    async fn received_protocol_ping_is_audited_before_replying() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind test websocket listener");
        let address = listener.local_addr().expect("listener address");
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept websocket TCP");
            let mut peer = tokio_tungstenite::accept_async(stream)
                .await
                .expect("upgrade websocket");
            let _ = peer.next().await.expect("subscribe frame");
            peer.send(Message::Ping(Vec::new().into()))
                .await
                .expect("send protocol ping");
            let pong = peer
                .next()
                .await
                .expect("protocol pong frame")
                .expect("websocket result");
            assert!(matches!(pong, Message::Pong(_)));
            peer.send(Message::Close(None))
                .await
                .expect("close websocket");
        });

        let rows = Arc::new(Mutex::new(Vec::new()));
        let captured = Arc::clone(&rows);
        let audit: AuditFn = Arc::new(move |observation| {
            captured.lock().expect("audit rows lock").push(observation);
        });
        let end = run_multiplex_session(
            &format!("ws://{address}"),
            Arc::new(Mutex::new(std::collections::HashSet::from([
                "NVDA_USDT_Perp".into(),
            ]))),
            Arc::new(Notify::new()),
            BookGenerationEpoch(7),
            &WsReconnectPolicy::default(),
            &Notify::new(),
            Arc::new(|_, _, _| BookAction::Drop),
            Some(audit),
            ConnectionRole::Primary,
            "test-primary",
            "grvt",
            Instant::now(),
        )
        .await;

        assert!(matches!(end, SessionEnd::Transport));
        server.await.expect("test websocket server");
        let row = rows
            .lock()
            .expect("audit rows lock")
            .iter()
            .find(|row| row.kind == TransportEventKind::ProtocolPingReceived)
            .cloned()
            .expect("received PING audit observation");
        assert_eq!(row.role, ConnectionRole::Primary);
        assert_eq!(row.generation, 7);
        assert!(row.receive.is_some());
    }
}
