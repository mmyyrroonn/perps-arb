//! Lighter public WS helpers for multiplexed order_book.
//!
//! URL (ADR 0001): `wss://mainnet.zklighter.elliot.ai/stream`
//! Subscribe: `{ "type": "subscribe", "channel": "order_book/{MARKET_INDEX}" }`
//! Continuity: `begin_nonce` of current == `nonce` of previous (offset is diagnostic only).
//! Continuous reader: connect → multiplex subscribe → snapshot/delta → supervisor reconnect.
//! **No auth. No private channels.**

use crate::parse::{parse_ws_order_book_json, ParsedOrderBook};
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

/// Default public WebSocket URL (mainnet).
pub const DEFAULT_WS_URL: &str = "wss://mainnet.zklighter.elliot.ai/stream";

/// Protocol-level keepalive cadence for paper-monitor WS continuity.
pub const PROTOCOL_PING_INTERVAL: Duration = Duration::from_secs(2);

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

/// Official subscribe payload for order_book.
pub fn subscribe_order_book_msg(market_id: &str) -> serde_json::Value {
    json!({
        "type": "subscribe",
        "channel": format!("order_book/{market_id}")
    })
}

/// Official unsubscribe payload for order_book.
pub fn unsubscribe_order_book_msg(market_id: &str) -> serde_json::Value {
    json!({
        "type": "unsubscribe",
        "channel": format!("order_book/{market_id}")
    })
}

/// A parsed WS frame tagged with the generation epoch active at subscribe time.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GenerationTaggedBook {
    pub generation: BookGenerationEpoch,
    pub book: ParsedOrderBook,
}

/// Parse a raw WS text frame into an order_book message when applicable.
///
/// Non-book control frames return `Ok(None)`.
/// Schema violations fail closed as `AdapterError::Schema`.
///
/// `as_snapshot` should be true for the first frame after subscribe/reconnect
/// for a given market on this session.
pub fn parse_ws_text_frame(raw: &str, as_snapshot: bool) -> AdapterResult<Option<ParsedOrderBook>> {
    let v: serde_json::Value = serde_json::from_str(raw)
        .map_err(|e| AdapterError::Schema(format!("WS JSON decode failed (fail closed): {e}")))?;

    let channel = v.get("channel").and_then(|c| c.as_str()).unwrap_or("");

    let msg_type = v.get("type").and_then(|t| t.as_str()).unwrap_or("");

    // Application-level ping → caller may reply; we still return None for book parse.
    if msg_type == "ping" || msg_type == "pong" {
        return Ok(None);
    }

    // Control / non-book frames.
    if channel.is_empty() || msg_type.starts_with("subscribed/") {
        if (channel.starts_with("order_book:") || channel.starts_with("order_book/"))
            && v.get("order_book").is_some()
        {
            let book = parse_ws_order_book_json(raw, as_snapshot)?;
            return Ok(Some(book));
        }
        return Ok(None);
    }

    if channel.starts_with("order_book:") || channel.starts_with("order_book/") {
        let book = parse_ws_order_book_json(raw, as_snapshot)?;
        return Ok(Some(book));
    }

    tracing::debug!(channel = channel, "ignoring non-order_book WS channel");
    Ok(None)
}

/// Extract market id from a WS channel field when present.
pub fn market_id_from_channel(channel: &str) -> Option<String> {
    channel
        .strip_prefix("order_book:")
        .or_else(|| channel.strip_prefix("order_book/"))
        .map(|s| s.to_string())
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
///
/// First book frame per market on a session is treated as a snapshot; subsequent
/// frames are deltas. Continuity is nonce-chain only (`begin_nonce == prev nonce`);
/// wire `offset` is diagnostic and never gates continuity.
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
            tracing::warn!(error = %e, "Lighter WS connect failed");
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
    // Markets that still expect a first snapshot on this session.
    let mut expect_snapshot: HashSet<String> = HashSet::new();

    for market_id in pending_subscribes(instruments.as_ref(), &subscribed) {
        let sub = subscribe_order_book_msg(&market_id).to_string();
        if write.send(Message::Text(sub.into())).await.is_err() {
            return SessionEnd::Transport;
        }
        expect_snapshot.insert(market_id.clone());
        subscribed.insert(market_id.clone());
        emit_audit(
            &audit,
            venue_code,
            connection_id,
            role,
            generation.0,
            TransportEventKind::SubscribeSent,
            Some(market_id),
            None,
            None,
        );
    }

    let mut heartbeat = tokio::time::interval(PROTOCOL_PING_INTERVAL);
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    heartbeat.tick().await;

    loop {
        for market_id in pending_subscribes(instruments.as_ref(), &subscribed) {
            let sub = subscribe_order_book_msg(&market_id).to_string();
            if write.send(Message::Text(sub.into())).await.is_err() {
                return SessionEnd::Transport;
            }
            expect_snapshot.insert(market_id.clone());
            subscribed.insert(market_id.clone());
            emit_audit(
                &audit,
                venue_code,
                connection_id,
                role,
                generation.0,
                TransportEventKind::SubscribeSent,
                Some(market_id),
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
                        tracing::warn!("Lighter WS read timeout");
                        return SessionEnd::Transport;
                    }
                    Ok(None) => return SessionEnd::Transport,
                    Ok(Some(Err(e))) => {
                        tracing::warn!(error = %e, "Lighter WS read error");
                        return SessionEnd::Transport;
                    }
                    Ok(Some(Ok(Message::Text(text)))) => {
                        let stamp = SocketReceiveStamp::capture(wall_utc_ns(), mono_ns(mono_base));
                        let text_ref: &str = text.as_ref();
                        let raw_len = text_ref.len() as u64;

                        // Application-level ping/pong.
                        if let Ok(v) = serde_json::from_str::<serde_json::Value>(text_ref) {
                            let msg_type = v.get("type").and_then(|t| t.as_str()).unwrap_or("");
                            if msg_type == "ping" {
                                emit_audit(
                                    &audit, venue_code, connection_id, role, generation.0,
                                    TransportEventKind::ProtocolPingReceived, None, Some(stamp), None,
                                );
                                let pong = json!({"type": "pong"}).to_string();
                                if write.send(Message::Text(pong.into())).await.is_err() {
                                    return SessionEnd::Transport;
                                }
                                emit_audit(
                                    &audit, venue_code, connection_id, role, generation.0,
                                    TransportEventKind::ProtocolPongSent, None, None, None,
                                );
                                continue;
                            }
                            if msg_type.starts_with("subscribed/") {
                                emit_audit(
                                    &audit, venue_code, connection_id, role, generation.0,
                                    TransportEventKind::SubscribeAck, None, Some(stamp), None,
                                );
                                // Fall through if body also carries order_book.
                                if v.get("order_book").is_none() {
                                    continue;
                                }
                            }
                        }

                        // Decide snapshot vs delta from per-market session state.
                        let channel = serde_json::from_str::<serde_json::Value>(text_ref)
                            .ok()
                            .and_then(|v| {
                                v.get("channel")
                                    .and_then(|c| c.as_str())
                                    .map(|s| s.to_string())
                            })
                            .unwrap_or_default();
                        let market_hint = market_id_from_channel(&channel);
                        let as_snap = market_hint
                            .as_ref()
                            .map(|m| expect_snapshot.contains(m))
                            .unwrap_or(true);

                        emit_audit(
                            &audit, venue_code, connection_id, role, generation.0,
                            TransportEventKind::DataFrameReceived,
                            market_hint.clone(), Some(stamp), None,
                        );

                        match parse_ws_text_frame(text_ref, as_snap) {
                            Ok(None) => {}
                            Ok(Some(book)) => {
                                expect_snapshot.remove(&book.market_id);
                                let parse_done = mono_ns(mono_base);
                                let native_instrument = book.market_id.clone();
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
                                tracing::warn!(error = %e, "Lighter WS schema fail closed");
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
            "Lighter WS multiplex session starting"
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
            "Lighter WS multiplex session ended; backing off before reconnect"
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

/// Run one connect → subscribe → read loop (single market).
pub async fn run_one_session(
    url: &str,
    market_id: &str,
    generation: BookGenerationEpoch,
    policy: &WsReconnectPolicy,
    force_reconnect: &Notify,
    on_book: OnBookFn,
) -> SessionEnd {
    let instruments = Arc::new(Mutex::new(HashSet::from([market_id.to_string()])));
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
        "lighter_standard",
        Instant::now(),
    )
    .await
}

/// Supervised reconnect loop (single market).
pub async fn supervised_book_loop(
    url: String,
    market_id: String,
    generation: Arc<AtomicU64>,
    force_reconnect: Arc<Notify>,
    policy: WsReconnectPolicy,
    on_book: OnBookFn,
    on_generation_advanced: Arc<dyn Fn(BookGenerationEpoch) + Send + Sync>,
) {
    let instruments = Arc::new(Mutex::new(HashSet::from([market_id])));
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
        "lighter_standard".into(),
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
        assert_eq!(rows.len(), 1, "gap must emit only SequenceGap");
        let row = &rows[0];
        assert_eq!(row.kind, TransportEventKind::SequenceGap);
        assert_eq!(row.instrument.as_deref(), Some("NVDA_NATIVE"));
        assert_eq!(row.role, ConnectionRole::Primary);
        assert_eq!(row.generation, 7);
        assert_eq!(row.receive, Some(stamp));
        assert_eq!(row.detail_code.as_deref(), Some("book_action_sequence_gap"));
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
        let m = subscribe_order_book_msg("110");
        assert_eq!(m["type"], "subscribe");
        assert_eq!(m["channel"], "order_book/110");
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
            Arc::new(Mutex::new(std::collections::HashSet::from(["110".into()]))),
            Arc::new(Notify::new()),
            BookGenerationEpoch(7),
            &WsReconnectPolicy::default(),
            &Notify::new(),
            Arc::new(|_, _, _| BookAction::Drop),
            Some(audit),
            ConnectionRole::Shadow,
            "test-shadow",
            "lighter_standard",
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
            Arc::new(Mutex::new(std::collections::HashSet::from(["110".into()]))),
            Arc::new(Notify::new()),
            BookGenerationEpoch(7),
            &WsReconnectPolicy::default(),
            &Notify::new(),
            Arc::new(|_, _, _| BookAction::Drop),
            None,
            ConnectionRole::Primary,
            "test-primary",
            "lighter_standard",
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
            Arc::new(Mutex::new(std::collections::HashSet::from(["110".into()]))),
            Arc::new(Notify::new()),
            BookGenerationEpoch(7),
            &WsReconnectPolicy::default(),
            &Notify::new(),
            Arc::new(|_, _, _| BookAction::Drop),
            Some(audit),
            ConnectionRole::Primary,
            "test-primary",
            "lighter_standard",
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

    #[tokio::test]
    async fn received_text_ping_is_audited_before_replying() {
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
            peer.send(Message::Text(r#"{"type":"ping"}"#.into()))
                .await
                .expect("send text ping");
            let pong = peer
                .next()
                .await
                .expect("text pong frame")
                .expect("websocket result");
            assert!(matches!(pong, Message::Text(text) if text == r#"{"type":"pong"}"#));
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
            Arc::new(Mutex::new(std::collections::HashSet::from(["110".into()]))),
            Arc::new(Notify::new()),
            BookGenerationEpoch(7),
            &WsReconnectPolicy::default(),
            &Notify::new(),
            Arc::new(|_, _, _| BookAction::Drop),
            Some(audit),
            ConnectionRole::Primary,
            "test-primary",
            "lighter_standard",
            Instant::now(),
        )
        .await;

        assert!(matches!(end, SessionEnd::Transport));
        server.await.expect("test websocket server");
        assert!(rows
            .lock()
            .expect("audit rows lock")
            .iter()
            .any(|row| row.kind == TransportEventKind::ProtocolPingReceived));
    }
}
