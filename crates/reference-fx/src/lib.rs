//! Public reference FX adapter for M0 (USDT-USD / USDC-USD).
//!
//! - Live source: Kraken Spot WebSocket v2 ticker BBO (bid/ask).
//! - Conversion: buy leg uses **ask**, sell leg uses **bid** — never mid.
//! - Health: source age ≤ 250ms and pair receive skew ≤ 50ms, else **Unpriced**.
//! - Fixture mode enables offline tests without network I/O.
//!
//! See ADR 0001 and `config/reference_fx.toml`.

mod adapter;
mod coinbase;
mod health;
mod kraken_runner;
mod kraken_ws;

pub use adapter::{FxError, FxPair, FxResult, QuoteFxSnapshot};
pub use coinbase::{
    parse_coinbase_time_ns, snapshot_from_coinbase_wire, CoinbaseTickerWire, FallbackConfig,
    FixtureTick, FxSourceMode, KrakenLiveConfig, PairConfig, PrimaryConfig, ReferenceFxAdapter,
    ReferenceFxConfig,
};
pub use health::{
    assess_snapshot, evaluate_pricing, receive_skew_ms, FxMarkHealth, FxPricingStatus,
    UnpricedReason, DEFAULT_MAX_PAIR_RECEIVE_SKEW_MS, DEFAULT_MAX_SOURCE_AGE_MS,
};
pub use kraken_runner::{
    KrakenReconnectPolicy, KrakenSleeper, KrakenWsConnector, KrakenWsFrame, KrakenWsRunner,
    KrakenWsTransport, TokioKrakenConnector, TokioKrakenSleeper,
};
pub use kraken_ws::{
    kraken_ping_message, kraken_ticker_subscribe_message, next_kraken_reconnect_backoff,
    parse_kraken_ws_text, KrakenFrameDiagnostics, KrakenFxAuditMark, KrakenFxAuditSnapshot,
    KrakenFxState, KrakenSystemStatus, KrakenTransportHealth, KrakenWsError, KrakenWsEvent,
    KRAKEN_PROVIDER_VERSION, KRAKEN_SYMBOLS, KRAKEN_WS_V2_URL,
};
