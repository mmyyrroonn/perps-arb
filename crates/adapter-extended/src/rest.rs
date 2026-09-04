//! Extended public REST client (orderbook + markets).
//!
//! Endpoints (ADR 0001):
//! - `GET https://api.starknet.extended.exchange/api/v1/info/markets/{market}/orderbook`
//! - `GET https://api.starknet.extended.exchange/api/v1/info/markets` (discovery)
//!
//! **No auth. No private endpoints.** User-Agent required by venue.

use crate::parse::{
    parse_markets_json, parse_orderbook_rest_json, ExtendedMarketsWire, ParsedOrderBook,
};
use std::collections::HashMap;
use std::time::Duration;
use venue_api::{AdapterError, AdapterResult};

const REST_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const REST_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Default public REST base (mainnet).
pub const DEFAULT_REST_BASE: &str = "https://api.starknet.extended.exchange/api/v1";

/// Offline or live source for REST payloads.
#[derive(Clone, Debug)]
pub enum RestSource {
    /// Deterministic fixtures keyed by market string + optional markets JSON.
    Fixture {
        books: HashMap<String, String>,
        markets_json: Option<String>,
    },
    /// Live public HTTP (no auth).
    Live { rest_base: String },
}

impl RestSource {
    pub fn fixture_books(books: HashMap<String, String>) -> Self {
        Self::Fixture {
            books,
            markets_json: None,
        }
    }

    pub fn live_default() -> Self {
        Self::Live {
            rest_base: DEFAULT_REST_BASE.into(),
        }
    }
}

/// Thin REST façade over fixture or public HTTP.
#[derive(Clone, Debug)]
pub struct ExtendedRestClient {
    source: RestSource,
    client: reqwest::Client,
}

impl ExtendedRestClient {
    pub fn new(source: RestSource) -> Self {
        Self {
            source,
            client: build_http_client(),
        }
    }

    #[cfg(test)]
    fn new_with_client(source: RestSource, client: reqwest::Client) -> Self {
        Self { source, client }
    }

    pub fn source(&self) -> &RestSource {
        &self.source
    }

    /// Fetch and parse an orderbook snapshot for `market` (e.g. `"NVDA_24_5-USD"`).
    pub async fn fetch_order_book(&self, market: &str) -> AdapterResult<ParsedOrderBook> {
        let raw = self.fetch_order_book_raw(market).await?;
        let book = parse_orderbook_rest_json(&raw)?;
        if book.market != market {
            return Err(AdapterError::Schema(format!(
                "book market {:?} != requested {:?}",
                book.market, market
            )));
        }
        Ok(book)
    }

    pub async fn fetch_order_book_raw(&self, market: &str) -> AdapterResult<String> {
        match &self.source {
            RestSource::Fixture { books, .. } => books
                .get(market)
                .cloned()
                .ok_or_else(|| AdapterError::NotFound(format!("fixture orderbook for {market}"))),
            RestSource::Live { rest_base } => {
                let url = orderbook_path(rest_base, market);
                get_public(&self.client, &url).await
            }
        }
    }

    pub async fn fetch_markets(&self) -> AdapterResult<ExtendedMarketsWire> {
        let raw = self.fetch_markets_raw().await?;
        parse_markets_json(&raw)
    }

    pub async fn fetch_markets_raw(&self) -> AdapterResult<String> {
        match &self.source {
            RestSource::Fixture { markets_json, .. } => markets_json
                .clone()
                .ok_or_else(|| AdapterError::NotFound("fixture markets".into())),
            RestSource::Live { rest_base } => {
                let url = format!("{rest_base}/info/markets");
                get_public(&self.client, &url).await
            }
        }
    }
}

/// Official orderbook path for a market.
pub fn orderbook_path(rest_base: &str, market: &str) -> String {
    format!("{rest_base}/info/markets/{market}/orderbook")
}

fn build_http_client() -> reqwest::Client {
    // Venue requires User-Agent on all REST/WS requests.
    reqwest::Client::builder()
        .user_agent("perps-arb-adapter-extended/0.1 (public-info-only)")
        .connect_timeout(REST_CONNECT_TIMEOUT)
        .timeout(REST_REQUEST_TIMEOUT)
        .build()
        .expect("static Extended REST client configuration must be valid")
}

fn request_error(method: &str, url: &str, error: reqwest::Error) -> AdapterError {
    let detail = format!("{method} {url}: {error}");
    if error.is_timeout() {
        AdapterError::Timeout(detail)
    } else {
        AdapterError::Transport(detail)
    }
}

async fn get_public(client: &reqwest::Client, url: &str) -> AdapterResult<String> {
    let resp = client
        .get(url)
        .send()
        .await
        .map_err(|e| request_error("GET", url, e))?;

    let status = resp.status();
    let text = resp
        .text()
        .await
        .map_err(|e| request_error("GET", url, e))?;

    if !status.is_success() {
        return Err(AdapterError::Transport(format!(
            "HTTP {status} from {url}: {}",
            text.chars().take(200).collect::<String>()
        )));
    }
    Ok(text)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn discovery_request_times_out_when_peer_accepts_then_stalls() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind stalled REST listener");
        let address = listener.local_addr().expect("stalled listener address");
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.expect("accept REST TCP");
            std::future::pending::<()>().await;
            drop(socket);
        });
        let client = reqwest::Client::builder()
            .connect_timeout(std::time::Duration::from_millis(50))
            .timeout(std::time::Duration::from_millis(100))
            .build()
            .expect("short-timeout REST client");
        let facade = ExtendedRestClient::new_with_client(
            RestSource::Live {
                rest_base: format!("http://{address}/api/v1"),
            },
            client,
        );

        let result = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            facade.fetch_markets_raw(),
        )
        .await
        .expect("hard deadline must not expire");
        server.abort();
        let error = result.expect_err("stalled discovery must time out");
        let AdapterError::Timeout(message) = error else {
            panic!("expected timeout error, got {error:?}");
        };
        assert!(message.contains("GET"), "{message}");
        assert!(message.contains("/api/v1/info/markets"), "{message}");
    }
}
