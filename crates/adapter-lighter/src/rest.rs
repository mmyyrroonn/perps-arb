//! Lighter public REST client (orderBookOrders + orderBooks).
//!
//! Endpoints (ADR 0001):
//! - `GET https://mainnet.zklighter.elliot.ai/api/v1/orderBookOrders?market_id=&limit=`
//! - `GET https://mainnet.zklighter.elliot.ai/api/v1/orderBooks`
//!
//! **No auth. No private endpoints.**

use crate::parse::{
    parse_order_book_orders_json, parse_order_books_json, LighterOrderBooksWire, ParsedOrderBook,
};
use std::collections::HashMap;
use std::time::Duration;
use venue_api::{AdapterError, AdapterResult};

const REST_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const REST_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Default public REST base (mainnet).
pub const DEFAULT_REST_BASE: &str = "https://mainnet.zklighter.elliot.ai/api/v1";

/// Default depth limit for orderBookOrders (1..=250 per docs).
pub const DEFAULT_BOOK_LIMIT: u32 = 50;

/// Offline or live source for REST payloads.
#[derive(Clone, Debug)]
pub enum RestSource {
    /// Deterministic fixtures keyed by market_id string + optional orderBooks JSON.
    Fixture {
        books: HashMap<String, String>,
        order_books_json: Option<String>,
    },
    /// Live public HTTP (no auth).
    Live { rest_base: String, book_limit: u32 },
}

impl RestSource {
    pub fn fixture_books(books: HashMap<String, String>) -> Self {
        Self::Fixture {
            books,
            order_books_json: None,
        }
    }

    pub fn live_default() -> Self {
        Self::Live {
            rest_base: DEFAULT_REST_BASE.into(),
            book_limit: DEFAULT_BOOK_LIMIT,
        }
    }
}

/// Thin REST façade over fixture or public HTTP.
#[derive(Clone, Debug)]
pub struct LighterRestClient {
    source: RestSource,
    client: reqwest::Client,
}

impl LighterRestClient {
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

    /// Fetch and parse an orderBookOrders snapshot for `market_id` (e.g. `"110"`).
    pub async fn fetch_order_book(&self, market_id: &str) -> AdapterResult<ParsedOrderBook> {
        let raw = self.fetch_order_book_raw(market_id).await?;
        parse_order_book_orders_json(market_id, &raw)
    }

    pub async fn fetch_order_book_raw(&self, market_id: &str) -> AdapterResult<String> {
        match &self.source {
            RestSource::Fixture { books, .. } => books.get(market_id).cloned().ok_or_else(|| {
                AdapterError::NotFound(format!("fixture orderBookOrders for {market_id}"))
            }),
            RestSource::Live {
                rest_base,
                book_limit,
            } => {
                let url =
                    format!("{rest_base}/orderBookOrders?market_id={market_id}&limit={book_limit}");
                get_public(&self.client, &url).await
            }
        }
    }

    pub async fn fetch_order_books(&self) -> AdapterResult<LighterOrderBooksWire> {
        let raw = self.fetch_order_books_raw().await?;
        parse_order_books_json(&raw)
    }

    pub async fn fetch_order_books_raw(&self) -> AdapterResult<String> {
        match &self.source {
            RestSource::Fixture {
                order_books_json, ..
            } => order_books_json
                .clone()
                .ok_or_else(|| AdapterError::NotFound("fixture orderBooks".into())),
            RestSource::Live { rest_base, .. } => {
                let url = format!("{rest_base}/orderBooks?filter=perp");
                get_public(&self.client, &url).await
            }
        }
    }
}

fn build_http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .user_agent("perps-arb-adapter-lighter/0.1 (public-info-only)")
        .connect_timeout(REST_CONNECT_TIMEOUT)
        .timeout(REST_REQUEST_TIMEOUT)
        .build()
        .expect("static Lighter REST client configuration must be valid")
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

/// Build the official orderBookOrders path query (public, no auth).
pub fn order_book_orders_path(market_id: &str, limit: u32) -> String {
    format!("/orderBookOrders?market_id={market_id}&limit={limit}")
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
        let facade = LighterRestClient::new_with_client(
            RestSource::Live {
                rest_base: format!("http://{address}/api/v1"),
                book_limit: DEFAULT_BOOK_LIMIT,
            },
            client,
        );

        let result = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            facade.fetch_order_books_raw(),
        )
        .await
        .expect("hard deadline must not expire");
        server.abort();
        let error = result.expect_err("stalled discovery must time out");
        let AdapterError::Timeout(message) = error else {
            panic!("expected timeout error, got {error:?}");
        };
        assert!(message.contains("GET"), "{message}");
        assert!(
            message.contains("/api/v1/orderBooks?filter=perp"),
            "{message}"
        );
    }
}
