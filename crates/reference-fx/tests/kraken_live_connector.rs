use reference_fx::{KrakenWsConnector, TokioKrakenConnector};
use tokio::net::TcpListener;

/// A successful WebSocket upgrade is HTTP 101, not a 2xx response. The live
/// connector must trust tokio-tungstenite's completed handshake instead of
/// rejecting the response with `StatusCode::is_success()`.
#[tokio::test]
async fn live_connector_accepts_standard_101_websocket_upgrade() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        tokio_tungstenite::accept_async(stream).await.unwrap()
    });

    let connector = TokioKrakenConnector;
    let transport = connector
        .connect(&format!("ws://{address}"))
        .await
        .expect("HTTP 101 is the successful WebSocket upgrade");
    drop(transport);
    drop(server.await.unwrap());
}
