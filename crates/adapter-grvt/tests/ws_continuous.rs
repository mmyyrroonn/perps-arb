//! Mock WebSocket integration tests for GRVT continuous public reader.
//!
//! Flow: connect → subscribe → snapshot → delta → disconnect → reconnect → generation isolation.
//! IngestSeq remains unassigned (ZERO). No signing / private APIs.

use adapter_grvt::{BookGenerationEpoch, GrvtAdapter, WsReconnectPolicy};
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

async fn run_grvt_mock(
    listener: TcpListener,
    snap: String,
    delta: String,
    snap2: String,
    sessions_done: oneshot::Sender<()>,
) {
    // Session 1
    let (stream, _) = listener.accept().await.expect("accept s1");
    let mut ws = tokio_tungstenite::accept_async(stream)
        .await
        .expect("ws s1");
    loop {
        match ws.next().await {
            Some(Ok(Message::Text(t))) => {
                assert!(t.contains("subscribe") || t.contains("v1.book"), "got {t}");
                // Optional: send subscribe ack (no feed → ignored by parser)
                let ack =
                    r#"{"stream":"v1.book.s","subs":["NVDA_USDT_Perp@50-10-10"],"unsubs":[]}"#;
                let _ = ws.send(Message::Text(ack.into())).await;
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

    // Session 2
    let (stream, _) = listener.accept().await.expect("accept s2");
    let mut ws = tokio_tungstenite::accept_async(stream)
        .await
        .expect("ws s2");
    loop {
        match ws.next().await {
            Some(Ok(Message::Text(t))) => {
                assert!(t.contains("subscribe") || t.contains("v1.book"), "got {t}");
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
    let rest_book = load_fixture("book_rest_nvda.json");
    let meta = load_fixture("instruments_meta.json");
    let ws_snap = load_fixture("book_ws_snapshot.json");
    let ws_delta = load_fixture("book_ws_delta_continuous.json");
    let ws_snap2 = load_fixture("book_ws_snapshot.json");

    let (listener, url) = bind_mock().await;
    let (done_tx, done_rx) = oneshot::channel();
    tokio::spawn(run_grvt_mock(
        listener, ws_snap, ws_delta, ws_snap2, done_tx,
    ));

    let mut books = HashMap::new();
    books.insert("NVDA_USDT_Perp".into(), rest_book);
    let adapter = GrvtAdapter::fixture(books, Some(meta))
        .with_fixed_receive_ns(9_000_000_000)
        .with_ws_url(url)
        .with_ws_policy(WsReconnectPolicy {
            initial_backoff_ms: 20,
            max_backoff_ms: 100,
            read_timeout: Duration::from_secs(5),
        });

    assert!(adapter.ws_enabled());

    let id = VenueInstrumentId::new(VenueId::from_str("grvt"), "NVDA_USDT_Perp");
    let (tx, mut rx) = mpsc::channel(32);
    adapter.subscribe_book(&id, tx).await.expect("subscribe");

    let mut n_snap = 0usize;
    let mut n_delta = 0usize;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while (n_snap + n_delta) < 4 && tokio::time::Instant::now() < deadline {
        match tokio::time::timeout_at(deadline, rx.recv()).await {
            Ok(Some(BookWireMsg::Snapshot(s))) => {
                assert_eq!(s.ingest_seq, IngestSeq::ZERO);
                assert_eq!(s.instrument.native_symbol, "NVDA_USDT_Perp");
                n_snap += 1;
            }
            Ok(Some(BookWireMsg::Delta(d))) => {
                assert_eq!(d.ingest_seq, IngestSeq::ZERO);
                assert_eq!(d.instrument.native_symbol, "NVDA_USDT_Perp");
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
            adapter_grvt::parse_ws_book_json(&load_fixture("book_ws_snapshot.json")).unwrap(),
        );
        assert!(stale.is_none(), "stale gen-0 discarded when active={gen:?}");
    }
}

#[tokio::test]
async fn fixture_mode_has_no_ws_url() {
    let rest_book = load_fixture("book_rest_nvda.json");
    let mut books = HashMap::new();
    books.insert("NVDA_USDT_Perp".into(), rest_book);
    let adapter = GrvtAdapter::fixture(books, None);
    assert!(!adapter.ws_enabled());
}

// ---------------------------------------------------------------------------
// V8 contract freezes (intentionally RED against V7 legacy GRVT behavior)
// ---------------------------------------------------------------------------
// V7 defects: legacy `/ws`, stream `v1.book.s`, three-part selector `@50-10-10`.
// V8 requires: `/ws/full`, `v1.book.d`, `NVDA_USDT_Perp@50`, matching JSON-RPC
// ack; reject legacy shapes, mismatched acks, and every JSON-RPC error.

/// V8 endpoint path must be `/ws/full` (not legacy bare `/ws`).
#[test]
fn v8_contract_endpoint_requires_ws_full() {
    let url = adapter_grvt::DEFAULT_WS_URL;
    assert!(
        url.ends_with("/ws/full"),
        "V8 GRVT endpoint must end with /ws/full; V7 still uses legacy DEFAULT_WS_URL={url}"
    );
    assert!(
        !url.ends_with("/ws") || url.ends_with("/ws/full"),
        "V8 rejects legacy bare /ws endpoint"
    );
}

/// V8 stream must be `v1.book.d` (delta + initial snapshot), not `v1.book.s`.
#[test]
fn v8_contract_stream_is_book_d() {
    assert_eq!(
        adapter_grvt::ws::BOOK_STREAM,
        "v1.book.d",
        "V8 freezes stream v1.book.d; V7 still uses {:?}",
        adapter_grvt::ws::BOOK_STREAM
    );
}

/// V8 selector is `instrument@50` (rate ms), not three-part `@50-10-10`.
#[test]
fn v8_contract_selector_is_instrument_at_rate_50() {
    let sel = adapter_grvt::ws::book_feed_selector("NVDA_USDT_Perp", 50, 10, 10);
    // Even if helper still takes three parts, the default subscribe payload must
    // freeze the normative V8 selector string.
    let sub = adapter_grvt::subscribe_book_msg("NVDA_USDT_Perp");
    let (stream, feed) = adapter_grvt::ws::subscribe_stream_and_selector(&sub);
    assert_eq!(
        feed, "NVDA_USDT_Perp@50",
        "V8 selector must be NVDA_USDT_Perp@50; got {feed} (helper three-part {sel})"
    );
    assert_eq!(stream, "v1.book.d");
    assert_eq!(sub["jsonrpc"], "2.0", "live /ws/full requires JSON-RPC 2.0");
    // Explicit legacy rejects named in the V8 plan.
    assert_ne!(
        feed, "NVDA_USDT_Perp@50-10-10",
        "reject three-part @50-10-10"
    );
    assert!(
        !feed.contains('-'),
        "V8 book.d selector has a single @rate secondary field, got {feed}"
    );
}

/// V8 rejects legacy stream/selector shapes at the protocol contract layer.
#[test]
fn v8_rejects_legacy_book_s_and_three_part_selector() {
    let legacy_stream = "v1.book.s";
    let legacy_selector = "NVDA_USDT_Perp@50-10-10";
    let legacy_book_s_at_50 = "v1.book.s@50"; // named reject form in the plan

    let sub = adapter_grvt::subscribe_book_msg("NVDA_USDT_Perp");
    let (stream, feed) = adapter_grvt::ws::subscribe_stream_and_selector(&sub);

    assert_ne!(
        stream, legacy_stream,
        "V8 must not subscribe to legacy {legacy_stream}"
    );
    assert_ne!(
        feed, legacy_selector,
        "V8 must not use legacy three-part selector {legacy_selector}"
    );
    assert!(
        !legacy_book_s_at_50.starts_with(stream.as_str()) || stream == "v1.book.d",
        "V8 rejects {legacy_book_s_at_50}"
    );
    assert_eq!(stream, "v1.book.d", "expected v1.book.d, got {stream}");
    assert_eq!(feed, "NVDA_USDT_Perp@50");
}

/// Matching JSON-RPC subscribe ack must name the same stream + selector; wrong
/// selector, legacy stream, and JSON-RPC errors must be rejected (V8).
///
/// V7 ignores acks (`parse_ws_text_frame` → Ok(None) without validation).
#[test]
fn v8_requires_matching_jsonrpc_ack_and_rejects_errors() {
    let expected_stream = "v1.book.d";
    let expected_sel = "NVDA_USDT_Perp@50";

    // Normative matching ack (full JSON-RPC or legacy-shaped result).
    let matching = serde_json::json!({
        "jsonrpc": "2.0",
        "result": {
            "stream": expected_stream,
            "subs": [expected_sel],
            "unsubs": []
        },
        "id": 1,
        "method": "subscribe"
    });
    assert!(
        ack_matches_subscription(&matching, expected_stream, expected_sel),
        "matching JSON-RPC ack must be accepted"
    );

    // Ack for another selector — must reject.
    let wrong_sel = serde_json::json!({
        "jsonrpc": "2.0",
        "result": {
            "stream": expected_stream,
            "subs": ["TSLA_USDT_Perp@50"],
            "unsubs": []
        },
        "id": 1,
        "method": "subscribe"
    });
    assert!(
        !ack_matches_subscription(&wrong_sel, expected_stream, expected_sel),
        "ack for another selector must be rejected"
    );

    // Legacy stream in ack — must reject.
    let legacy_ack = serde_json::json!({
        "stream": "v1.book.s",
        "subs": ["NVDA_USDT_Perp@50-10-10"],
        "unsubs": []
    });
    assert!(
        !ack_matches_subscription(&legacy_ack, expected_stream, expected_sel),
        "legacy v1.book.s ack must be rejected"
    );

    // Every JSON-RPC error response — must reject.
    let err = serde_json::json!({
        "jsonrpc": "2.0",
        "error": { "code": 3001, "message": "Stream handler not found" },
        "id": 1,
        "method": "subscribe"
    });
    assert!(
        !ack_matches_subscription(&err, expected_stream, expected_sel),
        "JSON-RPC error responses must be rejected"
    );
    let legacy_err = serde_json::json!({
        "code": 1002,
        "message": "Internal Server Error",
        "status": 500
    });
    assert!(
        !ack_matches_subscription(&legacy_err, expected_stream, expected_sel),
        "legacy JSON-RPC error shape must be rejected"
    );

    // Production subscribe must be V8 JSON-RPC so a matching ack is possible live.
    let sub = adapter_grvt::subscribe_book_msg("NVDA_USDT_Perp");
    let (stream, feed) = adapter_grvt::ws::subscribe_stream_and_selector(&sub);
    assert_eq!(
        stream, expected_stream,
        "subscribe stream={stream}, not {expected_stream}"
    );
    assert_eq!(
        feed, expected_sel,
        "subscribe selector={feed}, not {expected_sel}"
    );
    assert_eq!(sub["jsonrpc"], "2.0");
}

/// Protocol session: client must send V8 subscribe; mock replies with matching
/// JSON-RPC ack only for `v1.book.d` + `NVDA_USDT_Perp@50`.
#[tokio::test]
async fn v8_protocol_subscribe_book_d_with_matching_ack() {
    let rest_book = load_fixture("book_rest_nvda.json");
    let meta = load_fixture("instruments_meta.json");
    let ws_snap = load_fixture("book_ws_snapshot.json");

    let (listener, url) = bind_mock().await;
    let (done_tx, done_rx) = oneshot::channel::<Result<(), String>>();

    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("accept");
        let mut ws = tokio_tungstenite::accept_async(stream)
            .await
            .expect("ws handshake");
        let t = loop {
            match ws.next().await {
                Some(Ok(Message::Text(text))) => break text.to_string(),
                Some(Ok(Message::Ping(p))) => {
                    let _ = ws.send(Message::Pong(p)).await;
                }
                other => {
                    let _ = done_tx.send(Err(format!("expected subscribe, got {other:?}")));
                    return;
                }
            }
        };
        let v: serde_json::Value = match serde_json::from_str(&t) {
            Ok(v) => v,
            Err(e) => {
                let _ = done_tx.send(Err(format!("subscribe not JSON: {e}; raw={t}")));
                return;
            }
        };
        // Accept either modern JSON-RPC or legacy wrapper, but stream/selector must be V8.
        let stream = v
            .pointer("/params/stream")
            .or_else(|| v.get("stream"))
            .and_then(|s| s.as_str())
            .unwrap_or("");
        let selector = v
            .pointer("/params/selectors/0")
            .or_else(|| v.pointer("/feed/0"))
            .and_then(|s| s.as_str())
            .unwrap_or("");
        if stream != "v1.book.d" {
            let _ = done_tx.send(Err(format!(
                "V8 requires stream v1.book.d; client sent stream={stream:?} payload={t}"
            )));
            return;
        }
        if selector != "NVDA_USDT_Perp@50" {
            let _ = done_tx.send(Err(format!(
                "V8 requires selector NVDA_USDT_Perp@50; client sent {selector:?} payload={t}"
            )));
            return;
        }
        let ack = r#"{"jsonrpc":"2.0","result":{"stream":"v1.book.d","subs":["NVDA_USDT_Perp@50"],"unsubs":[]},"id":1,"method":"subscribe"}"#;
        let _ = ws.send(Message::Text(ack.into())).await;
        let _ = ws.send(Message::Text(ws_snap.into())).await;
        let _ = done_tx.send(Ok(()));
        while let Some(Ok(_)) = ws.next().await {}
    });

    let mut books = HashMap::new();
    books.insert("NVDA_USDT_Perp".into(), rest_book);
    let adapter = GrvtAdapter::fixture(books, Some(meta))
        .with_fixed_receive_ns(9_000_000_000)
        .with_ws_url(url)
        .with_ws_policy(WsReconnectPolicy {
            initial_backoff_ms: 20,
            max_backoff_ms: 100,
            read_timeout: Duration::from_secs(5),
        });
    let id = VenueInstrumentId::new(VenueId::from_str("grvt"), "NVDA_USDT_Perp");
    let (tx, _rx) = mpsc::channel(8);
    adapter.subscribe_book(&id, tx).await.expect("subscribe");

    let outcome = tokio::time::timeout(Duration::from_secs(5), done_rx)
        .await
        .expect("mock finished")
        .expect("mock channel");
    assert!(
        outcome.is_ok(),
        "V8 protocol subscribe/ack failed (expected RED on V7): {}",
        outcome.err().unwrap_or_default()
    );
}

/// Pure helper used by RED ack tests. Task 4 production code should share this
/// validation; until then the test freezes the acceptance rule.
fn ack_matches_subscription(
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
