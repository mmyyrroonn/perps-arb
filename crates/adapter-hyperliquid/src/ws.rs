//! Hyperliquid public WS helpers for multiplexed l2Book.
//!
//! URL (ADR 0001): `wss://api.hyperliquid.xyz/ws`
//! Subscribe: `{ "method": "subscribe", "subscription": { "type": "l2Book", "coin": "..." } }`
//! Each push is a full book (`WsBook`) — FullSnapshotNoSequence.
//!
//! V8: **one multiplexed session** carries N `l2Book` subscriptions; application
//! ping `{"method":"ping"}` every 2s of outbound inactivity; quiet books are not
//! failures while heartbeat is healthy; reconnect backoff resets after 10 healthy seconds.
//! **No auth. No private channels.**

use crate::parse::{parse_ws_l2_book_json, ParsedL2Book};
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

pub use adapter_core::{
    backoff_resets_after_healthy, reconnect_backoff_after_disconnect, AuditFn, SessionEnd,
    BACKOFF_HEALTHY_RESET_SECS,
};

/// Default public WebSocket URL (mainnet).
pub const DEFAULT_WS_URL: &str = "wss://api.hyperliquid.xyz/ws";

/// Application-level ping interval (outbound inactivity).
pub const APP_PING_INTERVAL: Duration = Duration::from_secs(2);

/// Exponential backoff + read-timeout + app-ping policy for public book streams.
#[derive(Clone, Debug)]
pub struct WsReconnectPolicy {
    pub initial_backoff_ms: u64,
    pub max_backoff_ms: u64,
    pub read_timeout: Duration,
    /// Application ping cadence for outbound inactivity (default 2s).
    pub app_ping_interval: Duration,
}

impl Default for WsReconnectPolicy {
    fn default() -> Self {
        Self {
            initial_backoff_ms: 100,
            max_backoff_ms: 5_000,
            read_timeout: Duration::from_secs(30),
            app_ping_interval: APP_PING_INTERVAL,
        }
    }
}

/// Official subscribe payload for l2Book.
pub fn subscribe_l2_book_msg(coin: &str) -> serde_json::Value {
    json!({
        "method": "subscribe",
        "subscription": {
            "type": "l2Book",
            "coin": coin
        }
    })
}

/// Official unsubscribe payload for l2Book.
pub fn unsubscribe_l2_book_msg(coin: &str) -> serde_json::Value {
    json!({
        "method": "unsubscribe",
        "subscription": {
            "type": "l2Book",
            "coin": coin
        }
    })
}

/// Application-level ping payload (keeps connection alive through quiet books).
pub fn application_ping_msg() -> serde_json::Value {
    json!({ "method": "ping" })
}

/// A parsed WS frame tagged with the generation epoch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GenerationTaggedBook {
    pub generation: BookGenerationEpoch,
    pub book: ParsedL2Book,
}

/// Parse a raw WS text frame into an l2Book when channel is `l2Book`.
pub fn parse_ws_text_frame(raw: &str) -> AdapterResult<Option<ParsedL2Book>> {
    let v: serde_json::Value = serde_json::from_str(raw)
        .map_err(|e| AdapterError::Schema(format!("WS JSON decode failed (fail closed): {e}")))?;

    let channel = v.get("channel").and_then(|c| c.as_str()).unwrap_or("");

    match channel {
        "l2Book" => {
            let book = parse_ws_l2_book_json(raw)?;
            Ok(Some(book))
        }
        "subscriptionResponse" | "pong" | "" => Ok(None),
        other => {
            tracing::debug!(channel = other, "ignoring non-l2Book WS channel");
            Ok(None)
        }
    }
}

/// Drop messages whose generation no longer matches the active subscription.
pub fn filter_stale_generation(
    active: BookGenerationEpoch,
    msg: GenerationTaggedBook,
) -> Option<ParsedL2Book> {
    if crate::sequence::accept_generation(active, msg.generation) {
        Some(msg.book)
    } else {
        None
    }
}

/// Book callback with stamp-at-read transport meta.
pub type OnBookFn =
    Arc<dyn Fn(BookGenerationEpoch, ParsedL2Book, BookTransportMeta) -> BookAction + Send + Sync>;

/// Classify a control text frame for audit/ack handling.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlFrame {
    SubscriptionResponse,
    ApplicationPong,
    Other,
}

pub fn classify_control_frame(raw: &str) -> ControlFrame {
    let Ok(v) = serde_json::from_str::<serde_json::Value>(raw) else {
        return ControlFrame::Other;
    };
    match v.get("channel").and_then(|c| c.as_str()) {
        Some("subscriptionResponse") => ControlFrame::SubscriptionResponse,
        Some("pong") => ControlFrame::ApplicationPong,
        _ => {
            if v.get("method").and_then(|m| m.as_str()) == Some("pong") {
                ControlFrame::ApplicationPong
            } else {
                ControlFrame::Other
            }
        }
    }
}

/// Run one multiplexed connect → subscribe-all → read loop.
///
/// Dynamic adds: adapter inserts into `instruments` and notifies `instruments_changed`.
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
            tracing::warn!(error = %e, "HL WS connect failed");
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
    let mut last_outbound = Instant::now();
    let mut last_inbound = Instant::now();
    let mut last_ping: Option<Instant> = None;
    let mut ping_sent_at: Option<Instant> = None;
    let mut subscribed: HashSet<String> = HashSet::new();

    // Subscribe every currently registered instrument on this single session.
    for coin in pending_subscribes(instruments.as_ref(), &subscribed) {
        let sub = subscribe_l2_book_msg(&coin).to_string();
        if write.send(Message::Text(sub.into())).await.is_err() {
            return SessionEnd::Transport;
        }
        last_outbound = Instant::now();
        subscribed.insert(coin.clone());
        emit_audit(
            &audit,
            venue_code,
            connection_id,
            role,
            generation.0,
            TransportEventKind::SubscribeSent,
            Some(coin),
            None,
            None,
        );
    }

    let app_ping = policy.app_ping_interval;

    loop {
        if last_inbound.elapsed() >= policy.read_timeout {
            tracing::warn!("HL WS read timeout after no inbound frames");
            emit_audit(
                &audit,
                venue_code,
                connection_id,
                role,
                generation.0,
                TransportEventKind::Disconnected,
                None,
                None,
                Some("read_timeout".into()),
            );
            return SessionEnd::Transport;
        }
        // Catch any instruments added between wakeups.
        for coin in pending_subscribes(instruments.as_ref(), &subscribed) {
            let sub = subscribe_l2_book_msg(&coin).to_string();
            if write.send(Message::Text(sub.into())).await.is_err() {
                return SessionEnd::Transport;
            }
            last_outbound = Instant::now();
            subscribed.insert(coin.clone());
            emit_audit(
                &audit,
                venue_code,
                connection_id,
                role,
                generation.0,
                TransportEventKind::SubscribeSent,
                Some(coin),
                None,
                None,
            );
        }

        let since_out = last_outbound.elapsed();
        let until_ping = app_ping.saturating_sub(since_out);
        let until_read_timeout = policy.read_timeout.saturating_sub(last_inbound.elapsed());
        // Wake early enough to ping before a pure read-timeout would disconnect.
        let wake = until_ping.min(until_read_timeout);

        tokio::select! {
            _ = force_reconnect.notified() => {
                let _ = write.send(Message::Close(None)).await;
                emit_audit(
                    &audit, venue_code, connection_id, role, generation.0,
                    TransportEventKind::Disconnected, None, None, Some("forced".into()),
                );
                return SessionEnd::Forced;
            }
            _ = instruments_changed.notified() => {
                // Loop top will flush pending subscribes.
                continue;
            }
            next = tokio::time::timeout(wake, read.next()) => {
                match next {
                    Err(_elapsed) => {
                        if last_inbound.elapsed() >= policy.read_timeout {
                            tracing::warn!("HL WS read timeout after no inbound frames");
                            emit_audit(
                                &audit, venue_code, connection_id, role, generation.0,
                                TransportEventKind::Disconnected, None, None,
                                Some("read_timeout".into()),
                            );
                            return SessionEnd::Transport;
                        }
                        // Quiet interval: prefer application ping over treating
                        // a quiet book as failure while heartbeat can stay healthy.
                        let should_ping = last_ping
                            .map(|t| t.elapsed() >= app_ping.min(policy.read_timeout))
                            .unwrap_or(true);
                        if should_ping {
                            let ping = application_ping_msg().to_string();
                            if write.send(Message::Text(ping.into())).await.is_err() {
                                return SessionEnd::Transport;
                            }
                            last_outbound = Instant::now();
                            last_ping = Some(Instant::now());
                            ping_sent_at = Some(Instant::now());
                            emit_audit(
                                &audit, venue_code, connection_id, role, generation.0,
                                TransportEventKind::ApplicationPingSent, None, None, None,
                            );
                            continue;
                        }
                        continue;
                    }
                    Ok(None) => {
                        emit_audit(
                            &audit, venue_code, connection_id, role, generation.0,
                            TransportEventKind::Disconnected, None, None, Some("eof".into()),
                        );
                        return SessionEnd::Transport;
                    }
                    Ok(Some(Err(e))) => {
                        tracing::warn!(error = %e, "HL WS read error");
                        emit_audit(
                            &audit, venue_code, connection_id, role, generation.0,
                            TransportEventKind::Disconnected, None, None, Some(format!("read:{e}")),
                        );
                        return SessionEnd::Transport;
                    }
                    Ok(Some(Ok(Message::Text(text)))) => {
                        last_inbound = Instant::now();
                        // Stamp immediately after read.next(), before parse.
                        let stamp = SocketReceiveStamp::capture(wall_utc_ns(), mono_ns(mono_base));
                        let text_ref: &str = text.as_str();
                        let raw_len = text_ref.len() as u64;

                        match classify_control_frame(text_ref) {
                            ControlFrame::SubscriptionResponse => {
                                emit_audit(
                                    &audit, venue_code, connection_id, role, generation.0,
                                    TransportEventKind::SubscribeAck, None, Some(stamp), None,
                                );
                                continue;
                            }
                            ControlFrame::ApplicationPong => {
                                if let Some(sent) = ping_sent_at.take() {
                                    let rtt = sent.elapsed();
                                    tracing::debug!(rtt_ms = rtt.as_millis() as u64, "HL app ping RTT");
                                }
                                emit_audit(
                                    &audit, venue_code, connection_id, role, generation.0,
                                    TransportEventKind::ApplicationPongReceived, None, Some(stamp), None,
                                );
                                continue;
                            }
                            ControlFrame::Other => {}
                        }

                        emit_audit(
                            &audit, venue_code, connection_id, role, generation.0,
                            TransportEventKind::DataFrameReceived, None, Some(stamp),
                            Some(format!("len={raw_len}")),
                        );

                        match parse_ws_text_frame(text_ref) {
                            Ok(None) => {}
                            Ok(Some(book)) => {
                                let parse_done = mono_ns(mono_base);
                                let native_instrument = book.coin.clone();
                                let source_event_time_ns = Some(book.source_event_time_ns);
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
                                tracing::warn!(error = %e, "HL WS schema fail closed");
                                return SessionEnd::Protocol(e.to_string());
                            }
                        }
                    }
                    Ok(Some(Ok(Message::Ping(payload)))) => {
                        last_inbound = Instant::now();
                        let stamp = SocketReceiveStamp::capture(wall_utc_ns(), mono_ns(mono_base));
                        emit_audit(
                            &audit, venue_code, connection_id, role, generation.0,
                            TransportEventKind::ProtocolPingReceived, None, Some(stamp), None,
                        );
                        if write.send(Message::Pong(payload)).await.is_err() {
                            return SessionEnd::Transport;
                        }
                        last_outbound = Instant::now();
                        emit_audit(
                            &audit, venue_code, connection_id, role, generation.0,
                            TransportEventKind::ProtocolPongSent, None, None, None,
                        );
                    }
                    Ok(Some(Ok(Message::Pong(_)))) => {
                        last_inbound = Instant::now();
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
                    Ok(Some(Ok(Message::Close(_)))) => {
                        emit_audit(
                            &audit, venue_code, connection_id, role, generation.0,
                            TransportEventKind::Disconnected, None, None, Some("close".into()),
                        );
                        return SessionEnd::Transport;
                    }
                    Ok(Some(Ok(Message::Binary(_)))) | Ok(Some(Ok(Message::Frame(_)))) => {
                        last_inbound = Instant::now();
                    }
                }
            }
        }
    }
}

/// Supervised multiplex reconnect loop with healthy-period backoff reset.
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
        let n = instruments.lock().unwrap_or_else(|e| e.into_inner()).len();
        tracing::info!(
            generation = gen.0,
            instruments = n,
            url = %url,
            role = ?role,
            "HL WS multiplex session starting"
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
            "HL WS multiplex session ended; backing off before reconnect"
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

/// Legacy single-coin entry (delegates to multiplex with one instrument).
pub async fn run_one_session(
    url: &str,
    coin: &str,
    generation: BookGenerationEpoch,
    policy: &WsReconnectPolicy,
    force_reconnect: &Notify,
    on_book: OnBookFn,
) -> SessionEnd {
    let instruments = Arc::new(Mutex::new(HashSet::from([coin.to_string()])));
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
        "hyperliquid_xyz",
        Instant::now(),
    )
    .await
}

/// Legacy supervised loop for a single coin.
pub async fn supervised_book_loop(
    url: String,
    coin: String,
    generation: Arc<AtomicU64>,
    force_reconnect: Arc<Notify>,
    policy: WsReconnectPolicy,
    on_book: OnBookFn,
    on_generation_advanced: Arc<dyn Fn(BookGenerationEpoch) + Send + Sync>,
) {
    let instruments = Arc::new(Mutex::new(HashSet::from([coin])));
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
        "hyperliquid_xyz".into(),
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
        let m = subscribe_l2_book_msg("xyz:NVDA");
        assert_eq!(m["method"], "subscribe");
        assert_eq!(m["subscription"]["type"], "l2Book");
        assert_eq!(m["subscription"]["coin"], "xyz:NVDA");
    }

    #[test]
    fn application_ping_shape() {
        let m = application_ping_msg();
        assert_eq!(m["method"], "ping");
    }

    #[test]
    fn paper_continuity_application_ping_is_due_every_two_seconds() {
        assert_eq!(APP_PING_INTERVAL, Duration::from_secs(2));
        assert_eq!(
            WsReconnectPolicy::default().app_ping_interval,
            Duration::from_secs(2)
        );
    }

    #[test]
    fn backoff_resets_only_after_ten_healthy_seconds() {
        assert_eq!(BACKOFF_HEALTHY_RESET_SECS, 10);
        assert!(!backoff_resets_after_healthy(0));
        assert!(!backoff_resets_after_healthy(9));
        assert!(backoff_resets_after_healthy(10));
        assert!(backoff_resets_after_healthy(11));

        let base = 100u64;
        let elevated = 800u64;
        let max = 5_000u64;
        assert_eq!(
            reconnect_backoff_after_disconnect(Duration::from_secs(9), elevated, base, max),
            1_600,
            "before 10s healthy: exponential continues"
        );
        assert_eq!(
            reconnect_backoff_after_disconnect(Duration::from_secs(10), elevated, base, max),
            base,
            "at 10s healthy: reset to base"
        );
        assert_eq!(
            reconnect_backoff_after_disconnect(Duration::from_secs(30), elevated, base, max),
            base,
            "after 10s healthy: reset to base"
        );
        assert_eq!(
            reconnect_backoff_after_disconnect(Duration::from_secs(1), 3_000, base, max),
            max,
            "short healthy period still caps at max"
        );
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
            Arc::new(Mutex::new(std::collections::HashSet::from(["NVDA".into()]))),
            Arc::new(Notify::new()),
            BookGenerationEpoch(7),
            &WsReconnectPolicy::default(),
            &Notify::new(),
            Arc::new(|_, _, _| BookAction::Drop),
            Some(audit),
            ConnectionRole::Shadow,
            "test-shadow",
            "hyperliquid_xyz",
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
    async fn silent_peer_disconnects_at_last_inbound_read_timeout() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind blackhole websocket listener");
        let address = listener.local_addr().expect("blackhole listener address");
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept websocket TCP");
            let mut peer = tokio_tungstenite::accept_async(stream)
                .await
                .expect("upgrade websocket");
            let _ = peer.next().await.expect("subscription frame");
            std::future::pending::<()>().await;
        });

        let rows = Arc::new(Mutex::new(Vec::new()));
        let captured = Arc::clone(&rows);
        let audit: AuditFn = Arc::new(move |observation| {
            captured.lock().expect("audit rows lock").push(observation);
        });
        let policy = WsReconnectPolicy {
            read_timeout: Duration::from_millis(75),
            ..WsReconnectPolicy::default()
        };
        let session = tokio::time::timeout(
            Duration::from_millis(500),
            run_multiplex_session(
                &format!("ws://{address}"),
                Arc::new(Mutex::new(std::collections::HashSet::from([
                    "xyz:NVDA".into()
                ]))),
                Arc::new(Notify::new()),
                BookGenerationEpoch(7),
                &policy,
                &Notify::new(),
                Arc::new(|_, _, _| BookAction::Drop),
                Some(audit),
                ConnectionRole::Primary,
                "blackhole-primary",
                "hyperliquid_xyz",
                Instant::now(),
            ),
        )
        .await;
        server.abort();

        let end = session.expect("session must end within the hard deadline");
        assert!(matches!(end, SessionEnd::Transport));
        let rows = rows.lock().expect("audit rows lock");
        let disconnected = rows
            .iter()
            .find(|row| row.kind == TransportEventKind::Disconnected)
            .expect("read timeout disconnect audit");
        assert_eq!(disconnected.detail_code.as_deref(), Some("read_timeout"));
    }

    #[tokio::test]
    async fn inbound_deadline_is_absolute_across_ping_and_instrument_wakeups() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind off-grid websocket listener");
        let address = listener.local_addr().expect("off-grid listener address");
        let (inbound_tx, inbound_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept websocket TCP");
            let mut peer = tokio_tungstenite::accept_async(stream)
                .await
                .expect("upgrade websocket");
            let _ = peer.next().await.expect("subscription frame");
            tokio::time::sleep(Duration::from_millis(95)).await;
            peer.send(Message::Text(
                r#"{"channel":"subscriptionResponse","data":{}}"#.into(),
            ))
            .await
            .expect("send off-grid inbound frame");
            let _ = inbound_tx.send(());
            std::future::pending::<()>().await;
        });

        let rows = Arc::new(Mutex::new(Vec::new()));
        let captured = Arc::clone(&rows);
        let audit: AuditFn = Arc::new(move |observation| {
            captured.lock().expect("audit rows lock").push(observation);
        });
        let instruments_changed = Arc::new(Notify::new());
        let session_changed = Arc::clone(&instruments_changed);
        let session_url = format!("ws://{address}");
        let session = tokio::spawn(async move {
            let force_reconnect = Notify::new();
            let policy = WsReconnectPolicy {
                read_timeout: Duration::from_millis(210),
                app_ping_interval: Duration::from_millis(100),
                ..WsReconnectPolicy::default()
            };
            run_multiplex_session(
                &session_url,
                Arc::new(Mutex::new(std::collections::HashSet::from([
                    "xyz:NVDA".into()
                ]))),
                session_changed,
                BookGenerationEpoch(7),
                &policy,
                &force_reconnect,
                Arc::new(|_, _, _| BookAction::Drop),
                Some(audit),
                ConnectionRole::Primary,
                "off-grid-primary",
                "hyperliquid_xyz",
                Instant::now(),
            )
            .await
        });

        tokio::time::timeout(Duration::from_millis(500), inbound_rx)
            .await
            .expect("off-grid inbound frame deadline")
            .expect("off-grid inbound signal");
        let notifier = tokio::spawn(async move {
            for _ in 0..12 {
                tokio::time::sleep(Duration::from_millis(30)).await;
                instruments_changed.notify_waiters();
            }
        });
        let end = tokio::time::timeout(Duration::from_millis(260), session)
            .await
            .expect("absolute inbound deadline must not be reset")
            .expect("session task");
        server.abort();
        notifier.abort();

        assert!(matches!(end, SessionEnd::Transport));
        assert!(rows.lock().expect("audit rows lock").iter().any(|row| {
            row.kind == TransportEventKind::Disconnected
                && row.detail_code.as_deref() == Some("read_timeout")
        }));
    }
}
