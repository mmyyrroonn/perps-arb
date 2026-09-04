//! Mock WebSocket integration tests for Hyperliquid continuous public reader.
//!
//! Flow: connect → subscribe → full snapshots → disconnect → reconnect → generation isolation.
//! No signing / private APIs. IngestSeq remains unassigned (ZERO).

use adapter_hyperliquid::{
    backoff_resets_after_healthy, reconnect_backoff_after_disconnect, BookGenerationEpoch,
    HyperliquidAdapter, WsReconnectPolicy, BACKOFF_HEALTHY_RESET_SECS, DEFAULT_WS_URL, HL_CURSOR,
};
use core_domain::{IngestSeq, VenueId};
use futures::{SinkExt, StreamExt};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::tungstenite::Message;
use venue_api::{BookWireMsg, MarketDataAdapter, VenueInstrumentId};

fn fixture_path(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join(name)
}

fn load_fixture(name: &str) -> String {
    std::fs::read_to_string(fixture_path(name))
        .unwrap_or_else(|e| panic!("read fixture {name}: {e}"))
}

fn wrap_l2_ws_envelope(inner_book_json: &str) -> String {
    // REST body is the raw book; WS wraps it as { channel, data }.
    format!(r#"{{"channel":"l2Book","data":{inner_book_json}}}"#)
}

async fn bind_mock() -> (TcpListener, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr: SocketAddr = listener.local_addr().expect("addr");
    let url = format!("ws://{addr}");
    (listener, url)
}

/// Mock HL server scripted sessions.
///
/// Session 1: wait subscribe → send snap1 → send snap2 → close
/// Session 2: wait subscribe → send snap3
async fn run_hl_mock(
    listener: TcpListener,
    snap1: String,
    snap2: String,
    snap3: String,
    sessions_done: oneshot::Sender<()>,
) {
    // Session 1
    let (stream, _) = listener.accept().await.expect("accept s1");
    let mut ws = tokio_tungstenite::accept_async(stream)
        .await
        .expect("ws handshake s1");
    // Wait for subscribe text
    loop {
        match ws.next().await {
            Some(Ok(Message::Text(t))) => {
                assert!(t.contains("subscribe") || t.contains("l2Book"), "got {t}");
                break;
            }
            Some(Ok(Message::Ping(p))) => {
                let _ = ws.send(Message::Pong(p)).await;
            }
            other => panic!("expected subscribe, got {other:?}"),
        }
    }
    ws.send(Message::Text(snap1.into())).await.expect("send s1");
    ws.send(Message::Text(snap2.into())).await.expect("send s2");
    // Force disconnect
    let _ = ws.close(None).await;
    drop(ws);

    // Session 2 (post-reconnect)
    let (stream, _) = listener.accept().await.expect("accept s2");
    let mut ws = tokio_tungstenite::accept_async(stream)
        .await
        .expect("ws handshake s2");
    loop {
        match ws.next().await {
            Some(Ok(Message::Text(t))) => {
                assert!(t.contains("subscribe") || t.contains("l2Book"), "got {t}");
                break;
            }
            Some(Ok(Message::Ping(p))) => {
                let _ = ws.send(Message::Pong(p)).await;
            }
            other => panic!("expected subscribe s2, got {other:?}"),
        }
    }
    ws.send(Message::Text(snap3.into())).await.expect("send s3");
    // Keep connection open briefly so client can read
    tokio::time::sleep(Duration::from_millis(200)).await;
    let _ = sessions_done.send(());
    // Drain until client drops
    while let Some(Ok(_)) = ws.next().await {}
}

#[tokio::test]
async fn mock_ws_snapshot_disconnect_reconnect_generation() {
    let rest_book = load_fixture("l2book_xyz_nvda.json");
    let meta = load_fixture("meta_xyz_universe.json");
    let ws_book_a = wrap_l2_ws_envelope(&rest_book);
    // Second full snapshot: use envelope fixture (different top bid 208.40)
    let ws_book_b = load_fixture("l2book_ws_envelope.json");
    // Third after reconnect: reuse envelope (same shape)
    let ws_book_c = load_fixture("l2book_ws_envelope.json");

    let (listener, url) = bind_mock().await;
    let (done_tx, done_rx) = oneshot::channel();
    tokio::spawn(run_hl_mock(
        listener,
        ws_book_a,
        ws_book_b.clone(),
        ws_book_c,
        done_tx,
    ));

    let mut books = HashMap::new();
    books.insert("xyz:NVDA".into(), rest_book);
    let adapter = HyperliquidAdapter::fixture(books, Some(meta))
        .with_fixed_receive_ns(9_000_000_000)
        .with_ws_url(url)
        .with_ws_policy(WsReconnectPolicy {
            initial_backoff_ms: 20,
            max_backoff_ms: 100,
            read_timeout: Duration::from_secs(5),
            ..Default::default()
        });

    assert!(adapter.ws_enabled());
    assert_ne!(DEFAULT_WS_URL, "", "default URL constant present");

    let id = VenueInstrumentId::new(VenueId::from_str("hyperliquid_xyz"), "xyz:NVDA");
    let (tx, mut rx) = mpsc::channel(32);
    adapter.subscribe_book(&id, tx).await.expect("subscribe");

    // Collect messages until we see at least: cold REST + 2 WS session1 + 1 WS session2
    // Generation should advance after disconnect.
    let mut snaps = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while snaps.len() < 4 && tokio::time::Instant::now() < deadline {
        match tokio::time::timeout_at(deadline, rx.recv()).await {
            Ok(Some(BookWireMsg::Snapshot(s))) => {
                assert_eq!(
                    s.ingest_seq,
                    IngestSeq::ZERO,
                    "adapters leave ingest_seq unassigned"
                );
                assert_eq!(s.cursor, HL_CURSOR);
                assert_eq!(s.instrument.native_symbol, "xyz:NVDA");
                snaps.push(s);
            }
            Ok(Some(BookWireMsg::Delta(_))) => panic!("HL must not emit deltas"),
            Ok(None) => break,
            Err(_) => break,
        }
    }

    // Wait for mock sessions to complete
    let _ = tokio::time::timeout(Duration::from_secs(5), done_rx).await;

    assert!(
        snaps.len() >= 3,
        "expected cold + WS frames, got {}",
        snaps.len()
    );

    // After disconnect, supervised loop bumps generation.
    let gen = adapter.generation_epoch();
    assert!(
        gen >= BookGenerationEpoch(1),
        "expected generation advanced after reconnect, got {gen:?}"
    );

    // Stale generation frames discarded.
    let stale = adapter.apply_tagged_book(
        BookGenerationEpoch(0),
        adapter_hyperliquid::parse_l2_book_json(&load_fixture("l2book_xyz_nvda.json")).unwrap(),
    );
    if gen.0 > 0 {
        assert!(
            stale.is_none() || gen == BookGenerationEpoch(0),
            "stale gen-0 should be discarded when active={gen:?}"
        );
        if gen > BookGenerationEpoch(0) {
            assert!(stale.is_none());
        }
    }
}

#[tokio::test]
async fn fixture_mode_has_no_ws_url() {
    let rest_book = load_fixture("l2book_xyz_nvda.json");
    let mut books = HashMap::new();
    books.insert("xyz:NVDA".into(), rest_book);
    let adapter = HyperliquidAdapter::fixture(books, None);
    assert!(!adapter.ws_enabled());
}

// ---------------------------------------------------------------------------
// V8 contract freezes (intentionally RED against V7 one-socket-per-symbol + no app ping)
// ---------------------------------------------------------------------------
// V7 defects:
//   1) one WS connection per symbol (6 core tickers → 6 of 10 allowed connections)
//   2) local 30s read timeout with no application ping before 60s server idle close
//   3) backoff never resets after a healthy period
// V8 requires: six l2Book subs on one session, six matching acks, application
// ping before idle close, backoff reset after ten healthy seconds.

const V8_CORE_COINS: [&str; 6] = [
    "xyz:NVDA", "xyz:TSLA", "xyz:CRCL", "xyz:HOOD", "xyz:MU", "xyz:SNDK",
];

/// V8: all six core tickers multiplexed on a single WS session with six matching
/// `subscriptionResponse` acks. V7 opens one connection per symbol.
#[tokio::test]
async fn v8_six_l2book_subscriptions_on_one_session_with_matching_acks() {
    let rest_book = load_fixture("l2book_xyz_nvda.json");
    let meta = load_fixture("meta_xyz_universe.json");

    let (listener, url) = bind_mock().await;
    let (done_tx, done_rx) = oneshot::channel::<Result<(), String>>();

    tokio::spawn(async move {
        // Exactly one session for multiplex.
        let (stream, _) =
            match tokio::time::timeout(Duration::from_secs(5), listener.accept()).await {
                Ok(Ok(s)) => s,
                Ok(Err(e)) => {
                    let _ = done_tx.send(Err(format!("accept error: {e}")));
                    return;
                }
                Err(_) => {
                    let _ = done_tx.send(Err("timeout waiting for multiplex session".into()));
                    return;
                }
            };
        let mut ws = match tokio_tungstenite::accept_async(stream).await {
            Ok(w) => w,
            Err(e) => {
                let _ = done_tx.send(Err(format!("handshake: {e}")));
                return;
            }
        };

        let mut coins: Vec<String> = Vec::new();

        // Phase 1: drain ≥1 subscribe before treating second accept as V7 failure
        // (avoids "after 0 subscribe(s)" race when accept races ahead of first sub read).
        let first_sub_deadline = tokio::time::Instant::now() + Duration::from_millis(800);
        while coins.is_empty() && tokio::time::Instant::now() < first_sub_deadline {
            match tokio::time::timeout_at(first_sub_deadline, ws.next()).await {
                Ok(Some(Ok(Message::Text(t)))) => {
                    let v: serde_json::Value = match serde_json::from_str(t.as_ref()) {
                        Ok(v) => v,
                        Err(e) => {
                            let _ = done_tx.send(Err(format!("bad json: {e}; {t}")));
                            return;
                        }
                    };
                    if v.get("method").and_then(|m| m.as_str()) == Some("subscribe") {
                        let coin = v
                            .pointer("/subscription/coin")
                            .and_then(|c| c.as_str())
                            .unwrap_or("")
                            .to_string();
                        let ty = v
                            .pointer("/subscription/type")
                            .and_then(|c| c.as_str())
                            .unwrap_or("");
                        if ty != "l2Book" {
                            let _ = done_tx.send(Err(format!("expected l2Book, got {ty}")));
                            return;
                        }
                        let ack = serde_json::json!({
                            "channel": "subscriptionResponse",
                            "data": {
                                "method": "subscribe",
                                "subscription": { "type": "l2Book", "coin": coin }
                            }
                        });
                        if ws
                            .send(Message::Text(ack.to_string().into()))
                            .await
                            .is_err()
                        {
                            let _ = done_tx.send(Err("failed to send ack".into()));
                            return;
                        }
                        if !coin.is_empty() {
                            coins.push(coin);
                        }
                    }
                }
                Ok(Some(Ok(Message::Ping(p)))) => {
                    let _ = ws.send(Message::Pong(p)).await;
                }
                Ok(Some(Ok(Message::Close(_)))) | Ok(None) => break,
                Ok(Some(Ok(_))) => {}
                Ok(Some(Err(e))) => {
                    let _ = done_tx.send(Err(format!("read error: {e}")));
                    return;
                }
                Err(_) => break,
            }
        }
        if coins.is_empty() {
            let _ = done_tx.send(Err(
                "V8 multiplex: no subscribe received on first session within grace window".into(),
            ));
            return;
        }

        // Phase 2: second connection must not appear (V7 opens one WS per symbol).
        let mut second_accept = Box::pin(listener.accept());
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);

        while coins.len() < 6 && tokio::time::Instant::now() < deadline {
            tokio::select! {
                biased;
                second = &mut second_accept => {
                    let _ = second;
                    let _ = done_tx.send(Err(format!(
                        "V8 requires one multiplex session; got a second connection after {} subscribe(s) (V7 opens one WS per symbol)",
                        coins.len()
                    )));
                    return;
                }
                next = ws.next() => {
                    match next {
                        Some(Ok(Message::Text(t))) => {
                            let v: serde_json::Value = match serde_json::from_str(t.as_ref()) {
                                Ok(v) => v,
                                Err(e) => {
                                    let _ = done_tx.send(Err(format!("bad json: {e}; {t}")));
                                    return;
                                }
                            };
                            if v.get("method").and_then(|m| m.as_str()) == Some("subscribe") {
                                let coin = v
                                    .pointer("/subscription/coin")
                                    .and_then(|c| c.as_str())
                                    .unwrap_or("")
                                    .to_string();
                                let ty = v
                                    .pointer("/subscription/type")
                                    .and_then(|c| c.as_str())
                                    .unwrap_or("");
                                if ty != "l2Book" {
                                    let _ = done_tx.send(Err(format!("expected l2Book, got {ty}")));
                                    return;
                                }
                                let ack = serde_json::json!({
                                    "channel": "subscriptionResponse",
                                    "data": {
                                        "method": "subscribe",
                                        "subscription": { "type": "l2Book", "coin": coin }
                                    }
                                });
                                if ws.send(Message::Text(ack.to_string().into())).await.is_err() {
                                    let _ = done_tx.send(Err("failed to send ack".into()));
                                    return;
                                }
                                if !coin.is_empty() && !coins.contains(&coin) {
                                    coins.push(coin);
                                }
                            }
                        }
                        Some(Ok(Message::Ping(p))) => {
                            let _ = ws.send(Message::Pong(p)).await;
                        }
                        Some(Ok(Message::Close(_))) | None => break,
                        Some(Ok(_)) => {}
                        Some(Err(e)) => {
                            let _ = done_tx.send(Err(format!("read error: {e}")));
                            return;
                        }
                    }
                }
            }
        }

        if coins.len() != 6 {
            let _ = done_tx.send(Err(format!(
                "V8 requires six l2Book subscriptions on one session; got {} coins={coins:?} (V7 sends one subscribe per connection)",
                coins.len()
            )));
            return;
        }
        // Require the six core tickers (order independent).
        for c in V8_CORE_COINS {
            if !coins.iter().any(|x| x == c) {
                let _ = done_tx.send(Err(format!("missing core coin {c} in {coins:?}")));
                return;
            }
        }
        let _ = done_tx.send(Ok(()));
        while let Some(Ok(_)) = ws.next().await {}
    });

    let mut books = HashMap::new();
    for c in V8_CORE_COINS {
        books.insert(c.to_string(), rest_book.clone());
    }
    let adapter = HyperliquidAdapter::fixture(books, Some(meta))
        .with_fixed_receive_ns(9_000_000_000)
        .with_ws_url(url)
        .with_ws_policy(WsReconnectPolicy {
            initial_backoff_ms: 20,
            max_backoff_ms: 100,
            read_timeout: Duration::from_secs(5),
            ..Default::default()
        });

    let mut rxs = Vec::new();
    for c in V8_CORE_COINS {
        let id = VenueInstrumentId::new(VenueId::from_str("hyperliquid_xyz"), c);
        let (tx, rx) = mpsc::channel(8);
        adapter.subscribe_book(&id, tx).await.expect("subscribe");
        rxs.push(rx);
    }
    // Keep receivers alive so adapters do not observe closed channels mid-test.
    let _keep = rxs;

    let outcome = tokio::time::timeout(Duration::from_secs(8), done_rx)
        .await
        .expect("mock finished")
        .expect("mock channel");
    assert!(
        outcome.is_ok(),
        "V8 multiplex+acks failed (expected RED on V7): {}",
        outcome.err().unwrap_or_default()
    );
}

/// V8: client must send application ping `{"method":"ping"}` before the server's
/// 60s idle close. V7 only answers transport pings and times out locally at 30s.
#[tokio::test]
async fn v8_application_ping_before_idle_close() {
    let rest_book = load_fixture("l2book_xyz_nvda.json");
    let meta = load_fixture("meta_xyz_universe.json");

    let (listener, url) = bind_mock().await;
    let (done_tx, done_rx) = oneshot::channel::<Result<(), String>>();

    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("accept");
        let mut ws = tokio_tungstenite::accept_async(stream)
            .await
            .expect("ws handshake");
        // Consume subscribe; do not send book data (quiet book).
        loop {
            match ws.next().await {
                Some(Ok(Message::Text(t))) => {
                    if t.contains("subscribe") {
                        let ack = r#"{"channel":"subscriptionResponse","data":{"method":"subscribe","subscription":{"type":"l2Book","coin":"xyz:NVDA"}}}"#;
                        let _ = ws.send(Message::Text(ack.into())).await;
                        break;
                    }
                }
                Some(Ok(Message::Ping(p))) => {
                    let _ = ws.send(Message::Pong(p)).await;
                }
                other => {
                    let _ = done_tx.send(Err(format!("expected subscribe, got {other:?}")));
                    return;
                }
            }
        }

        // Wait for application-level ping (not transport Ping).
        let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
        loop {
            if tokio::time::Instant::now() >= deadline {
                let _ = done_tx.send(Err(
                    "V8 requires application ping {\"method\":\"ping\"} before idle close; V7 sent none within wait window"
                        .into(),
                ));
                return;
            }
            match tokio::time::timeout_at(deadline, ws.next()).await {
                Ok(Some(Ok(Message::Text(t)))) => {
                    let v: serde_json::Value = serde_json::from_str(t.as_ref()).unwrap_or_default();
                    if v.get("method").and_then(|m| m.as_str()) == Some("ping") {
                        let pong = r#"{"channel":"pong"}"#;
                        let _ = ws.send(Message::Text(pong.into())).await;
                        let _ = done_tx.send(Ok(()));
                        return;
                    }
                }
                Ok(Some(Ok(Message::Ping(p)))) => {
                    // Transport ping is not the V8 application heartbeat.
                    let _ = ws.send(Message::Pong(p)).await;
                }
                Ok(Some(Ok(Message::Close(_)))) | Ok(None) => {
                    let _ = done_tx.send(Err(
                        "connection closed before application ping (V7 local idle/timeout path)"
                            .into(),
                    ));
                    return;
                }
                Ok(Some(Ok(_))) => {}
                Ok(Some(Err(e))) => {
                    let _ = done_tx.send(Err(format!("read error: {e}")));
                    return;
                }
                Err(_) => {
                    let _ = done_tx.send(Err(
                        "V8 requires application ping {\"method\":\"ping\"}; none received before deadline (V7 defect)"
                            .into(),
                    ));
                    return;
                }
            }
        }
    });

    let mut books = HashMap::new();
    books.insert("xyz:NVDA".into(), rest_book);
    // Short read timeout to surface V7 quiet-book disconnect; V8 should ping first.
    let adapter = HyperliquidAdapter::fixture(books, Some(meta))
        .with_fixed_receive_ns(9_000_000_000)
        .with_ws_url(url)
        .with_ws_policy(WsReconnectPolicy {
            initial_backoff_ms: 20,
            max_backoff_ms: 100,
            read_timeout: Duration::from_secs(3),
            ..Default::default()
        });
    let id = VenueInstrumentId::new(VenueId::from_str("hyperliquid_xyz"), "xyz:NVDA");
    let (tx, _rx) = mpsc::channel(8);
    adapter.subscribe_book(&id, tx).await.expect("subscribe");

    let outcome = tokio::time::timeout(Duration::from_secs(10), done_rx)
        .await
        .expect("mock finished")
        .expect("mock channel");
    assert!(
        outcome.is_ok(),
        "V8 application ping failed (expected RED on V7): {}",
        outcome.err().unwrap_or_default()
    );
}

/// V8 freezes backoff reset after ten healthy seconds via pure policy helpers.
/// Production `supervised_book_loop` should call these (Task 4); this test asserts
/// the contract semantics, not source-string greps.
#[test]
fn v8_backoff_reset_after_ten_healthy_seconds() {
    assert_eq!(
        BACKOFF_HEALTHY_RESET_SECS, 10,
        "V8 healthy-reset threshold is ten seconds"
    );
    assert!(
        !backoff_resets_after_healthy(9),
        "must not reset before ten healthy seconds"
    );
    assert!(
        backoff_resets_after_healthy(10),
        "must reset at exactly ten healthy seconds"
    );
    assert!(
        backoff_resets_after_healthy(30),
        "must reset after more than ten healthy seconds"
    );

    let base = 100u64;
    let elevated = 800u64;
    let max = 5_000u64;
    assert_eq!(
        reconnect_backoff_after_disconnect(Duration::from_secs(9), elevated, base, max),
        1_600,
        "short healthy period continues exponential backoff"
    );
    assert_eq!(
        reconnect_backoff_after_disconnect(Duration::from_secs(10), elevated, base, max),
        base,
        ">=10s healthy resets to base backoff"
    );
    assert_eq!(
        reconnect_backoff_after_disconnect(Duration::from_secs(11), elevated, base, max),
        base,
        "healthy beyond threshold still resets to base"
    );
}
