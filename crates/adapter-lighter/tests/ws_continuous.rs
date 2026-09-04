//! Mock WebSocket integration tests for Lighter continuous public reader.
//!
//! Flow: connect → subscribe → snapshot → delta → disconnect → reconnect → generation isolation.
//! IngestSeq remains unassigned (ZERO). No signing / private APIs.

use adapter_lighter::{BookGenerationEpoch, LighterAdapter, WsReconnectPolicy};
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

async fn bind_mock() -> (TcpListener, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr: SocketAddr = listener.local_addr().expect("addr");
    (listener, format!("ws://{addr}"))
}

async fn run_lighter_mock(
    listener: TcpListener,
    snap: String,
    delta: String,
    snap2: String,
    sessions_done: oneshot::Sender<()>,
) {
    // Session 1: snapshot → delta → close
    let (stream, _) = listener.accept().await.expect("accept s1");
    let mut ws = tokio_tungstenite::accept_async(stream)
        .await
        .expect("ws s1");
    loop {
        match ws.next().await {
            Some(Ok(Message::Text(t))) => {
                assert!(
                    t.contains("subscribe") || t.contains("order_book"),
                    "got {t}"
                );
                break;
            }
            Some(Ok(Message::Ping(p))) => {
                let _ = ws.send(Message::Pong(p)).await;
            }
            other => panic!("expected subscribe, got {other:?}"),
        }
    }
    ws.send(Message::Text(snap.into())).await.expect("snap");
    ws.send(Message::Text(delta.into())).await.expect("delta");
    let _ = ws.close(None).await;
    drop(ws);

    // Session 2: snapshot after reconnect
    let (stream, _) = listener.accept().await.expect("accept s2");
    let mut ws = tokio_tungstenite::accept_async(stream)
        .await
        .expect("ws s2");
    loop {
        match ws.next().await {
            Some(Ok(Message::Text(t))) => {
                assert!(
                    t.contains("subscribe") || t.contains("order_book"),
                    "got {t}"
                );
                break;
            }
            Some(Ok(Message::Ping(p))) => {
                let _ = ws.send(Message::Pong(p)).await;
            }
            other => panic!("expected subscribe s2, got {other:?}"),
        }
    }
    ws.send(Message::Text(snap2.into())).await.expect("snap2");
    tokio::time::sleep(Duration::from_millis(200)).await;
    let _ = sessions_done.send(());
    while let Some(Ok(_)) = ws.next().await {}
}

#[tokio::test]
async fn mock_ws_snapshot_delta_disconnect_reconnect_generation() {
    let rest_book = load_fixture("orderbook_orders_nvda.json");
    let meta = load_fixture("order_books_meta.json");
    let ws_snap = load_fixture("order_book_ws_snapshot.json");
    let ws_delta = load_fixture("order_book_ws_delta_continuous.json");
    let ws_snap2 = load_fixture("order_book_ws_snapshot.json");

    let (listener, url) = bind_mock().await;
    let (done_tx, done_rx) = oneshot::channel();
    tokio::spawn(run_lighter_mock(
        listener, ws_snap, ws_delta, ws_snap2, done_tx,
    ));

    let mut books = HashMap::new();
    books.insert("110".into(), rest_book);
    let adapter = LighterAdapter::fixture(books, Some(meta))
        .with_fixed_receive_ns(9_000_000_000)
        .with_ws_url(url)
        .with_ws_policy(WsReconnectPolicy {
            initial_backoff_ms: 20,
            max_backoff_ms: 100,
            read_timeout: Duration::from_secs(5),
        });

    assert!(adapter.ws_enabled());

    let id = VenueInstrumentId::new(VenueId::from_str("lighter_standard"), "110");
    let (tx, mut rx) = mpsc::channel(32);
    adapter.subscribe_book(&id, tx).await.expect("subscribe");

    let mut n_snap = 0usize;
    let mut n_delta = 0usize;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while (n_snap + n_delta) < 4 && tokio::time::Instant::now() < deadline {
        match tokio::time::timeout_at(deadline, rx.recv()).await {
            Ok(Some(BookWireMsg::Snapshot(s))) => {
                assert_eq!(s.ingest_seq, IngestSeq::ZERO);
                assert_eq!(s.instrument.native_symbol, "110");
                n_snap += 1;
            }
            Ok(Some(BookWireMsg::Delta(d))) => {
                assert_eq!(d.ingest_seq, IngestSeq::ZERO);
                assert_eq!(d.instrument.native_symbol, "110");
                n_delta += 1;
            }
            Ok(None) => break,
            Err(_) => break,
        }
    }

    let _ = tokio::time::timeout(Duration::from_secs(5), done_rx).await;

    assert!(n_snap >= 2, "expected REST/WS snapshots, got {n_snap}");
    assert!(
        n_delta >= 1,
        "expected at least one continuous delta, got {n_delta}"
    );

    let gen = adapter.generation_epoch();
    assert!(
        gen >= BookGenerationEpoch(1),
        "expected generation advanced after reconnect, got {gen:?}"
    );

    if gen > BookGenerationEpoch(0) {
        let stale = adapter.apply_tagged_book(
            BookGenerationEpoch(0),
            adapter_lighter::parse_ws_order_book_json(
                &load_fixture("order_book_ws_snapshot.json"),
                true,
            )
            .unwrap(),
        );
        assert!(stale.is_none(), "stale gen-0 discarded when active={gen:?}");
    }
}

#[tokio::test]
async fn fixture_mode_has_no_ws_url() {
    let rest_book = load_fixture("orderbook_orders_nvda.json");
    let mut books = HashMap::new();
    books.insert("110".into(), rest_book);
    let adapter = LighterAdapter::fixture(books, None);
    assert!(!adapter.ws_enabled());
}

// ---------------------------------------------------------------------------
// V8 contract freezes (intentionally RED against V7 one-socket-per-symbol)
// ---------------------------------------------------------------------------
// V7 defect: adapters open one WS per symbol.
// V8 requires: six order_book subscriptions on one session, and after the
// initial snapshot `begin_nonce == previous nonce` for continuous deltas.

/// Six core market indices used for multiplex contract tests.
/// (Stable test IDs; production maps tickers → market indices via registry.)
const V8_CORE_MARKET_IDS: [&str; 6] = ["110", "111", "112", "113", "114", "115"];

/// V8: six `order_book/{MARKET_INDEX}` subscriptions multiplexed on one session.
/// V7 opens one connection per market.
#[tokio::test]
async fn v8_six_order_book_subscriptions_on_one_session() {
    let rest_book = load_fixture("orderbook_orders_nvda.json");
    let meta = load_fixture("order_books_meta.json");

    let (listener, url) = bind_mock().await;
    let (done_tx, done_rx) = oneshot::channel::<Result<(), String>>();

    tokio::spawn(async move {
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

        let mut markets: Vec<String> = Vec::new();

        // Phase 1: drain ≥1 subscribe before treating second accept as V7 failure.
        let first_sub_deadline = tokio::time::Instant::now() + Duration::from_millis(800);
        while markets.is_empty() && tokio::time::Instant::now() < first_sub_deadline {
            match tokio::time::timeout_at(first_sub_deadline, ws.next()).await {
                Ok(Some(Ok(Message::Text(t)))) => {
                    let v: serde_json::Value = match serde_json::from_str(t.as_ref()) {
                        Ok(v) => v,
                        Err(e) => {
                            let _ = done_tx.send(Err(format!("bad json: {e}; {t}")));
                            return;
                        }
                    };
                    if v.get("type").and_then(|x| x.as_str()) == Some("subscribe") {
                        let ch = v.get("channel").and_then(|c| c.as_str()).unwrap_or("");
                        if let Some(mid) = ch.strip_prefix("order_book/") {
                            markets.push(mid.to_string());
                        } else {
                            let _ = done_tx
                                .send(Err(format!("expected order_book/{{id}} channel, got {ch}")));
                            return;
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
        if markets.is_empty() {
            let _ = done_tx.send(Err(
                "V8 multiplex: no subscribe received on first session within grace window".into(),
            ));
            return;
        }

        // Phase 2: second connection must not appear (V7 opens one WS per symbol).
        let mut second_accept = Box::pin(listener.accept());
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);

        while markets.len() < 6 && tokio::time::Instant::now() < deadline {
            tokio::select! {
                biased;
                second = &mut second_accept => {
                    let _ = second;
                    let _ = done_tx.send(Err(format!(
                        "V8 requires one multiplex session; got a second connection after {} subscribe(s) (V7 opens one WS per symbol)",
                        markets.len()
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
                            if v.get("type").and_then(|x| x.as_str()) == Some("subscribe") {
                                let ch = v.get("channel").and_then(|c| c.as_str()).unwrap_or("");
                                if let Some(mid) = ch.strip_prefix("order_book/") {
                                    if !markets.iter().any(|m| m == mid) {
                                        markets.push(mid.to_string());
                                    }
                                } else {
                                    let _ = done_tx.send(Err(format!(
                                        "expected order_book/{{id}} channel, got {ch}"
                                    )));
                                    return;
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

        if markets.len() != 6 {
            let _ = done_tx.send(Err(format!(
                "V8 requires six order_book subscriptions on one session; got {} markets={markets:?}",
                markets.len()
            )));
            return;
        }
        for m in V8_CORE_MARKET_IDS {
            if !markets.iter().any(|x| x == m) {
                let _ = done_tx.send(Err(format!("missing market {m} in {markets:?}")));
                return;
            }
        }
        let _ = done_tx.send(Ok(()));
        while let Some(Ok(_)) = ws.next().await {}
    });

    let mut books = HashMap::new();
    for m in V8_CORE_MARKET_IDS {
        books.insert(m.to_string(), rest_book.clone());
    }
    let adapter = LighterAdapter::fixture(books, Some(meta))
        .with_fixed_receive_ns(9_000_000_000)
        .with_ws_url(url)
        .with_ws_policy(WsReconnectPolicy {
            initial_backoff_ms: 20,
            max_backoff_ms: 100,
            read_timeout: Duration::from_secs(5),
        });

    let mut rxs = Vec::new();
    for m in V8_CORE_MARKET_IDS {
        let id = VenueInstrumentId::new(VenueId::from_str("lighter_standard"), m);
        let (tx, rx) = mpsc::channel(8);
        adapter.subscribe_book(&id, tx).await.expect("subscribe");
        rxs.push(rx);
    }
    let _keep = rxs;

    let outcome = tokio::time::timeout(Duration::from_secs(8), done_rx)
        .await
        .expect("mock finished")
        .expect("mock channel");
    assert!(
        outcome.is_ok(),
        "V8 multiplex failed (expected RED on V7): {}",
        outcome.err().unwrap_or_default()
    );
}

/// V8 continuity: after the initial snapshot, each delta must satisfy
/// `begin_nonce == previous nonce`. Session path must observe continuous book
/// updates (snapshot → delta) on one shared multiplex session — not only detect
/// a second connection. Fail closed if the client cannot process that chain.
#[tokio::test]
async fn v8_begin_nonce_equals_previous_nonce_after_initial_snapshot() {
    use venue_api::SequenceContinuity;

    let rest_book = load_fixture("orderbook_orders_nvda.json");
    let meta = load_fixture("order_books_meta.json");
    let ws_snap = load_fixture("order_book_ws_snapshot.json");
    // Continuous delta: begin_nonce 100 == snapshot nonce 100.
    let ws_delta_ok = load_fixture("order_book_ws_delta_continuous.json");
    // Gap delta: begin_nonce != previous nonce.
    let ws_delta_gap = load_fixture("order_book_ws_delta_gap.json");

    // Pure continuity contract (GREEN independent of production multiplex).
    let snap = adapter_lighter::parse_ws_order_book_json(&ws_snap, true).expect("snap");
    let delta_ok =
        adapter_lighter::parse_ws_order_book_json(&ws_delta_ok, false).expect("delta ok");
    let delta_gap =
        adapter_lighter::parse_ws_order_book_json(&ws_delta_gap, false).expect("delta gap");

    assert_eq!(
        snap.nonce,
        Some(100),
        "fixture snapshot nonce must be 100 for this contract test"
    );
    assert_eq!(
        delta_ok.begin_nonce, snap.nonce,
        "V8 continuous delta: begin_nonce must equal previous nonce ({:?})",
        snap.nonce
    );
    assert_ne!(
        delta_gap.begin_nonce, snap.nonce,
        "gap fixture must break begin_nonce chain"
    );
    let prev = snap.cursor();
    let next = delta_ok.cursor();
    assert_eq!(
        adapter_lighter::LighterSequencePolicy::is_continuous(&prev, &next),
        venue_api::Continuity::Continuous,
        "after initial snapshot, begin_nonce must equal previous nonce"
    );
    let gap_next = delta_gap.cursor();
    assert_eq!(
        adapter_lighter::LighterSequencePolicy::is_continuous(&prev, &gap_next),
        venue_api::Continuity::Gap,
        "gap when begin_nonce != previous nonce must force rebuild"
    );

    // Session-level: one multiplexed reader must apply the chain after the
    // initial snapshot. Client must observe continuous book updates (WS
    // snapshot + continuous delta), or fail closed.
    let (listener, url) = bind_mock().await;
    let (done_tx, done_rx) = oneshot::channel::<Result<(), String>>();
    let snap_for_mock = ws_snap.clone();
    let delta_for_mock = ws_delta_ok.clone();

    tokio::spawn(async move {
        let (stream, _) =
            match tokio::time::timeout(Duration::from_secs(5), listener.accept()).await {
                Ok(Ok(s)) => s,
                _ => {
                    let _ = done_tx.send(Err(
                    "V8 requires one multiplex session for nonce continuity; no session accepted"
                        .into(),
                ));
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

        let mut markets = 0usize;

        // Phase 1: require ≥1 subscribe before second-accept failure (diagnostic quality).
        let first_sub_deadline = tokio::time::Instant::now() + Duration::from_millis(800);
        while markets == 0 && tokio::time::Instant::now() < first_sub_deadline {
            match tokio::time::timeout_at(first_sub_deadline, ws.next()).await {
                Ok(Some(Ok(Message::Text(t)))) => {
                    if t.contains("subscribe") && t.contains("order_book") {
                        markets += 1;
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
        if markets == 0 {
            let _ = done_tx.send(Err(
                "V8 continuity session: no subscribe on first session within grace window".into(),
            ));
            return;
        }

        // Phase 2: collect six subs on THIS session; second connection fails closed.
        let mut second_accept = Box::pin(listener.accept());
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while markets < 6 && tokio::time::Instant::now() < deadline {
            tokio::select! {
                biased;
                second = &mut second_accept => {
                    let _ = second;
                    let _ = done_tx.send(Err(format!(
                        "V8 begin_nonce chain requires one multiplex session for continuous snap→delta; second connection after {markets} subscribe(s) (V7 per-symbol sockets block session continuity proof)"
                    )));
                    return;
                }
                next = ws.next() => {
                    match next {
                        Some(Ok(Message::Text(t))) => {
                            if t.contains("subscribe") && t.contains("order_book") {
                                markets += 1;
                            }
                        }
                        Some(Ok(Message::Ping(p))) => {
                            let _ = ws.send(Message::Pong(p)).await;
                        }
                        Some(Ok(Message::Close(_))) | None => break,
                        _ => {}
                    }
                }
            }
        }
        if markets < 6 {
            let _ = done_tx.send(Err(format!(
                "need 6 multiplex subs before snapshot/delta chain; got {markets} (cannot prove continuous nonces on shared session)"
            )));
            return;
        }

        // Publish initial snapshot then continuous delta (begin_nonce == prev nonce).
        if ws.send(Message::Text(snap_for_mock.into())).await.is_err() {
            let _ = done_tx.send(Err("failed to send snapshot".into()));
            return;
        }
        if ws.send(Message::Text(delta_for_mock.into())).await.is_err() {
            let _ = done_tx.send(Err("failed to send continuous delta".into()));
            return;
        }
        // Keep session open so client can drain continuous frames.
        tokio::time::sleep(Duration::from_millis(300)).await;
        let _ = done_tx.send(Ok(()));
        while let Some(Ok(_)) = ws.next().await {}
    });

    let mut books = HashMap::new();
    for m in V8_CORE_MARKET_IDS {
        books.insert(m.to_string(), rest_book.clone());
    }
    let adapter = LighterAdapter::fixture(books, Some(meta))
        .with_fixed_receive_ns(9_000_000_000)
        .with_ws_url(url)
        .with_ws_policy(WsReconnectPolicy {
            initial_backoff_ms: 20,
            max_backoff_ms: 100,
            read_timeout: Duration::from_secs(5),
        });

    // Primary market channel used for continuous snap→delta observation.
    let primary = V8_CORE_MARKET_IDS[0];
    let mut rxs = Vec::new();
    for m in V8_CORE_MARKET_IDS {
        let id = VenueInstrumentId::new(VenueId::from_str("lighter_standard"), m);
        let (tx, rx) = mpsc::channel(32);
        adapter.subscribe_book(&id, tx).await.expect("subscribe");
        rxs.push((m, rx));
    }

    let outcome = tokio::time::timeout(Duration::from_secs(8), done_rx)
        .await
        .expect("mock finished")
        .expect("mock channel");
    assert!(
        outcome.is_ok(),
        "V8 begin_nonce continuity on multiplex session failed (expected RED on V7): {}",
        outcome.err().unwrap_or_default()
    );

    // Session proof: client must process continuous book updates on the shared
    // path (WS snapshot + delta with begin_nonce == previous nonce). Fail closed
    // if those frames never surface after a successful multiplex mock.
    let mut primary_rx = rxs
        .into_iter()
        .find(|(m, _)| *m == primary)
        .map(|(_, rx)| rx)
        .expect("primary rx");

    let expected_snap_cursor = snap.cursor();
    let expected_delta_cursor = delta_ok.cursor();
    let mut saw_ws_snap = false;
    let mut saw_continuous_delta = false;
    let mut last_snap_cursor = None;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while tokio::time::Instant::now() < deadline && !(saw_ws_snap && saw_continuous_delta) {
        match tokio::time::timeout_at(deadline, primary_rx.recv()).await {
            Ok(Some(BookWireMsg::Snapshot(s))) => {
                last_snap_cursor = Some(s.cursor);
                // WS full snapshot fixture carries nonce chain tip 100.
                if s.cursor == expected_snap_cursor {
                    saw_ws_snap = true;
                }
            }
            Ok(Some(BookWireMsg::Delta(d))) => {
                // Continuous delta: begin_nonce must equal previous nonce (snap tip).
                if d.cursor == expected_delta_cursor
                    || adapter_lighter::LighterSequencePolicy::is_continuous(
                        &expected_snap_cursor,
                        &d.cursor,
                    ) == venue_api::Continuity::Continuous
                    || last_snap_cursor.as_ref().is_some_and(|prev| {
                        adapter_lighter::LighterSequencePolicy::is_continuous(prev, &d.cursor)
                            == venue_api::Continuity::Continuous
                    })
                {
                    saw_continuous_delta = true;
                }
            }
            Ok(None) => break,
            Err(_) => break,
        }
    }

    assert!(
        saw_ws_snap && saw_continuous_delta,
        "V8 session continuity requires observing continuous book updates (WS snapshot + delta with begin_nonce==previous) on one multiplex session; saw_ws_snap={saw_ws_snap} saw_continuous_delta={saw_continuous_delta} last_snap_cursor={last_snap_cursor:?} (fail closed if client cannot process snap→delta chain)"
    );
}
