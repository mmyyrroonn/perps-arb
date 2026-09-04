//! Supervised transport for the public Kraken Spot WebSocket v2 ticker.

use crate::{
    kraken_ping_message, kraken_ticker_subscribe_message, parse_kraken_ws_text, KrakenFxState,
    KrakenWsError, KRAKEN_WS_V2_URL,
};
use async_trait::async_trait;
use chrono::Utc;
use futures::{SinkExt, StreamExt};
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};

const MIN_RECONNECT_BACKOFF: Duration = Duration::from_millis(1);
const MAX_CONSECUTIVE_RECOVERABLE_FRAME_ERRORS: u32 = 3;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KrakenWsFrame {
    Text {
        raw: String,
        receive_time_utc_ns: i128,
    },
    Ping(Vec<u8>),
    Pong,
    Closed(String),
}

#[async_trait]
pub trait KrakenWsTransport: Send {
    async fn send_text(&mut self, text: String) -> Result<(), KrakenWsError>;
    async fn send_pong(&mut self, payload: Vec<u8>) -> Result<(), KrakenWsError>;
    async fn next_frame(&mut self) -> Result<KrakenWsFrame, KrakenWsError>;
}

#[async_trait]
pub trait KrakenWsConnector: Send + Sync {
    async fn connect(&self, url: &str) -> Result<Box<dyn KrakenWsTransport>, KrakenWsError>;
}

#[async_trait]
pub trait KrakenSleeper: Send + Sync {
    async fn sleep(&self, duration: Duration);
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KrakenReconnectPolicy {
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    pub read_timeout: Duration,
}

impl Default for KrakenReconnectPolicy {
    fn default() -> Self {
        Self {
            initial_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_secs(5),
            read_timeout: Duration::from_secs(30),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum KrakenSessionExit {
    Shutdown,
}

pub struct KrakenWsRunner<C, S> {
    connector: C,
    sleeper: S,
    policy: KrakenReconnectPolicy,
    url: String,
}

impl<C, S> KrakenWsRunner<C, S>
where
    C: KrakenWsConnector,
    S: KrakenSleeper,
{
    pub fn new(connector: C, sleeper: S, policy: KrakenReconnectPolicy) -> Self {
        Self {
            connector,
            sleeper,
            policy,
            url: KRAKEN_WS_V2_URL.into(),
        }
    }

    pub fn with_url(mut self, url: impl Into<String>) -> Self {
        self.url = url.into();
        self
    }

    /// Run a bounded number of connection attempts.
    ///
    /// Production callers may invoke this repeatedly or use `usize::MAX`; tests
    /// and preflight checks use a small bound. Every transition is observable.
    pub async fn run_attempts<F>(
        &self,
        state: &mut KrakenFxState,
        max_attempts: usize,
        shutdown: &mut watch::Receiver<bool>,
        mut observe: F,
    ) where
        F: FnMut(&KrakenFxState),
    {
        if max_attempts == 0 {
            state.disconnected("no Kraken connection attempts requested");
            observe(state);
            return;
        }

        let max_backoff = self.policy.max_backoff.max(MIN_RECONNECT_BACKOFF);
        let mut backoff = self
            .policy
            .initial_backoff
            .max(MIN_RECONNECT_BACKOFF)
            .min(max_backoff);
        for attempt in 0..max_attempts {
            let generation = state.begin_connecting();
            observe(state);

            let connect_result = tokio::select! {
                biased;
                _ = wait_for_shutdown(shutdown) => None,
                result = self.connector.connect(&self.url) => Some(result),
            };
            let Some(connect_result) = connect_result else {
                state.disconnected("shutdown requested");
                observe(state);
                return;
            };

            match connect_result {
                Ok(mut transport) => {
                    match run_kraken_session(
                        transport.as_mut(),
                        state,
                        generation,
                        &self.policy,
                        shutdown,
                        &mut observe,
                    )
                    .await
                    {
                        Ok(KrakenSessionExit::Shutdown) => {
                            state.disconnected("shutdown requested");
                            observe(state);
                            return;
                        }
                        Err(error) => {
                            state.disconnected(error.to_string());
                            observe(state);
                        }
                    }
                }
                Err(error) => {
                    state.disconnected(format!("connect failed: {error}"));
                    observe(state);
                }
            }

            if attempt + 1 < max_attempts {
                let slept = tokio::select! {
                    biased;
                    _ = wait_for_shutdown(shutdown) => false,
                    _ = self.sleeper.sleep(backoff) => true,
                };
                if !slept {
                    state.disconnected("shutdown requested");
                    observe(state);
                    return;
                }
                backoff = backoff.saturating_mul(2).min(max_backoff);
            }
        }
    }
}

async fn run_kraken_session<F>(
    transport: &mut dyn KrakenWsTransport,
    state: &mut KrakenFxState,
    generation: u64,
    policy: &KrakenReconnectPolicy,
    shutdown: &mut watch::Receiver<bool>,
    observe: &mut F,
) -> Result<KrakenSessionExit, KrakenWsError>
where
    F: FnMut(&KrakenFxState),
{
    state.connected(generation);
    observe(state);

    let subscribed = tokio::select! {
        biased;
        _ = wait_for_shutdown(shutdown) => false,
        result = transport.send_text(kraken_ticker_subscribe_message(generation).to_string()) => {
            result?;
            true
        }
    };
    if !subscribed {
        return Ok(KrakenSessionExit::Shutdown);
    }

    let mut ping_outstanding = false;
    loop {
        let next = tokio::select! {
            biased;
            _ = wait_for_shutdown(shutdown) => return Ok(KrakenSessionExit::Shutdown),
            next = tokio::time::timeout(policy.read_timeout, transport.next_frame()) => next,
        };
        let frame = match next {
            Ok(result) => result?,
            Err(_) if !ping_outstanding => {
                let sent = tokio::select! {
                    biased;
                    _ = wait_for_shutdown(shutdown) => false,
                    result = transport.send_text(kraken_ping_message(generation).to_string()) => {
                        result?;
                        true
                    }
                };
                if !sent {
                    return Ok(KrakenSessionExit::Shutdown);
                }
                ping_outstanding = true;
                continue;
            }
            Err(_) => {
                return Err(KrakenWsError::Transport(format!(
                    "read timeout after ping ({}ms)",
                    policy.read_timeout.as_millis()
                )))
            }
        };

        match frame {
            KrakenWsFrame::Text {
                raw,
                receive_time_utc_ns,
            } => {
                ping_outstanding = false;
                match parse_kraken_ws_text(&raw, receive_time_utc_ns) {
                    Ok(event) => {
                        state.apply_at(event, receive_time_utc_ns)?;
                        state.record_valid_text_event();
                        observe(state);
                    }
                    Err(error) if error.is_recoverable_frame_error() => {
                        let consecutive =
                            state.record_recoverable_frame_drop(receive_time_utc_ns, &error);
                        observe(state);
                        if consecutive >= MAX_CONSECUTIVE_RECOVERABLE_FRAME_ERRORS {
                            return Err(KrakenWsError::Transport(format!(
                                "{consecutive} consecutive recoverable Kraken data-frame errors; last error: {error}"
                            )));
                        }
                    }
                    Err(error) => return Err(error),
                }
            }
            KrakenWsFrame::Ping(payload) => {
                let sent = tokio::select! {
                    biased;
                    _ = wait_for_shutdown(shutdown) => false,
                    result = transport.send_pong(payload) => {
                        result?;
                        true
                    }
                };
                if !sent {
                    return Ok(KrakenSessionExit::Shutdown);
                }
            }
            KrakenWsFrame::Pong => ping_outstanding = false,
            KrakenWsFrame::Closed(detail) => {
                return Err(KrakenWsError::Transport(format!(
                    "connection closed: {detail}"
                )))
            }
        }
    }
}

async fn wait_for_shutdown(shutdown: &mut watch::Receiver<bool>) {
    loop {
        if *shutdown.borrow() {
            return;
        }
        if shutdown.changed().await.is_err() {
            return;
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct TokioKrakenConnector;

#[derive(Clone, Debug, Default)]
pub struct TokioKrakenSleeper;

#[async_trait]
impl KrakenSleeper for TokioKrakenSleeper {
    async fn sleep(&self, duration: Duration) {
        tokio::time::sleep(duration).await;
    }
}

type KrakenSocket = WebSocketStream<MaybeTlsStream<TcpStream>>;

struct TokioKrakenTransport {
    socket: KrakenSocket,
}

#[async_trait]
impl KrakenWsConnector for TokioKrakenConnector {
    async fn connect(&self, url: &str) -> Result<Box<dyn KrakenWsTransport>, KrakenWsError> {
        let (socket, _response) = connect_async(url)
            .await
            .map_err(|e| KrakenWsError::Transport(format!("connect {url}: {e}")))?;
        Ok(Box::new(TokioKrakenTransport { socket }))
    }
}

#[async_trait]
impl KrakenWsTransport for TokioKrakenTransport {
    async fn send_text(&mut self, text: String) -> Result<(), KrakenWsError> {
        self.socket
            .send(Message::Text(text.into()))
            .await
            .map_err(|e| KrakenWsError::Transport(format!("send text: {e}")))
    }

    async fn send_pong(&mut self, payload: Vec<u8>) -> Result<(), KrakenWsError> {
        self.socket
            .send(Message::Pong(payload.into()))
            .await
            .map_err(|e| KrakenWsError::Transport(format!("send pong: {e}")))
    }

    async fn next_frame(&mut self) -> Result<KrakenWsFrame, KrakenWsError> {
        loop {
            let message = self.socket.next().await.ok_or_else(|| {
                KrakenWsError::Transport("websocket stream ended without close frame".into())
            })?;
            let message =
                message.map_err(|e| KrakenWsError::Transport(format!("read frame: {e}")))?;
            match message {
                Message::Text(raw) => {
                    return Ok(KrakenWsFrame::Text {
                        raw: raw.to_string(),
                        receive_time_utc_ns: wall_now_utc_ns(),
                    })
                }
                Message::Ping(payload) => return Ok(KrakenWsFrame::Ping(payload.to_vec())),
                Message::Pong(_) => return Ok(KrakenWsFrame::Pong),
                Message::Close(frame) => {
                    let detail = frame
                        .map(|f| format!("{} {}", f.code, f.reason))
                        .unwrap_or_else(|| "no close detail".into());
                    return Ok(KrakenWsFrame::Closed(detail));
                }
                Message::Binary(_) => {
                    return Err(KrakenWsError::Protocol(
                        "unexpected binary frame on public ticker".into(),
                    ))
                }
                Message::Frame(_) => continue,
            }
        }
    }
}

fn wall_now_utc_ns() -> i128 {
    Utc::now()
        .timestamp_nanos_opt()
        .map(i128::from)
        .unwrap_or_else(|| i128::from(Utc::now().timestamp()) * 1_000_000_000)
}
