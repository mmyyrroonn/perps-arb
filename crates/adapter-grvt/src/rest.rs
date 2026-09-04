//! GRVT public REST client (book + instruments).
//!
//! Endpoints (ADR 0001):
//! - `POST https://market-data.grvt.io/full/v1/book` body `{ instrument, depth }`
//! - `POST https://market-data.grvt.io/full/v1/all_instruments` (or `/instruments`)
//!
//! **No auth. No private endpoints.**

use crate::parse::{
    parse_book_rest_json, parse_instruments_json, GrvtInstrumentsWire, ParsedOrderBook,
};
use std::collections::HashMap;
use std::time::Duration;
use venue_api::{AdapterError, AdapterResult};

const REST_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const REST_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Default public REST base (mainnet full encoding).
pub const DEFAULT_REST_BASE: &str = "https://market-data.grvt.io/full/v1";

/// Default book depth (official max for levels endpoint is 10).
pub const DEFAULT_BOOK_DEPTH: u32 = 10;

/// Offline or live source for REST payloads.
#[derive(Clone, Debug)]
pub enum RestSource {
    /// Deterministic fixtures keyed by instrument string + optional instruments JSON.
    Fixture {
        books: HashMap<String, String>,
        instruments_json: Option<String>,
    },
    /// Live public HTTP (no auth).
    Live { rest_base: String, book_depth: u32 },
}

impl RestSource {
    pub fn fixture_books(books: HashMap<String, String>) -> Self {
        Self::Fixture {
            books,
            instruments_json: None,
        }
    }

    pub fn live_default() -> Self {
        Self::Live {
            rest_base: DEFAULT_REST_BASE.into(),
            book_depth: DEFAULT_BOOK_DEPTH,
        }
    }
}

/// Thin REST façade over fixture or public HTTP.
#[derive(Clone, Debug)]
pub struct GrvtRestClient {
    source: RestSource,
    client: reqwest::Client,
}

impl GrvtRestClient {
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

    /// Fetch and parse a book snapshot for `instrument` (e.g. `"NVDA_USDT_Perp"`).
    pub async fn fetch_order_book(&self, instrument: &str) -> AdapterResult<ParsedOrderBook> {
        let raw = self.fetch_order_book_raw(instrument).await?;
        let book = parse_book_rest_json(&raw)?;
        if book.instrument != instrument {
            return Err(AdapterError::Schema(format!(
                "book instrument {:?} != requested {:?}",
                book.instrument, instrument
            )));
        }
        Ok(book)
    }

    pub async fn fetch_order_book_raw(&self, instrument: &str) -> AdapterResult<String> {
        match &self.source {
            RestSource::Fixture { books, .. } => books
                .get(instrument)
                .cloned()
                .ok_or_else(|| AdapterError::NotFound(format!("fixture book for {instrument}"))),
            RestSource::Live {
                rest_base,
                book_depth,
            } => {
                let url = format!("{rest_base}/book");
                let body = serde_json::json!({
                    "instrument": instrument,
                    "depth": book_depth,
                });
                post_public(&self.client, &url, &body).await
            }
        }
    }

    pub async fn fetch_instruments(&self) -> AdapterResult<GrvtInstrumentsWire> {
        let raw = self.fetch_instruments_raw().await?;
        parse_instruments_json(&raw)
    }

    pub async fn fetch_instruments_raw(&self) -> AdapterResult<String> {
        match &self.source {
            RestSource::Fixture {
                instruments_json, ..
            } => instruments_json
                .clone()
                .ok_or_else(|| AdapterError::NotFound("fixture instruments".into())),
            RestSource::Live { rest_base, .. } => {
                // Prefer all_instruments for full discovery; same shape as instruments.
                let url = format!("{rest_base}/all_instruments");
                post_public(&self.client, &url, &serde_json::json!({})).await
            }
        }
    }
}

fn build_http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .user_agent("perps-arb-adapter-grvt/0.1 (public-info-only)")
        .connect_timeout(REST_CONNECT_TIMEOUT)
        .timeout(REST_REQUEST_TIMEOUT)
        .build()
        .expect("static GRVT REST client configuration must be valid")
}

fn request_error(method: &str, url: &str, error: reqwest::Error) -> AdapterError {
    let detail = format!("{method} {url}: {error}");
    if error.is_timeout() {
        AdapterError::Timeout(detail)
    } else {
        AdapterError::Transport(detail)
    }
}

async fn post_public(
    client: &reqwest::Client,
    url: &str,
    body: &serde_json::Value,
) -> AdapterResult<String> {
    let resp = client
        .post(url)
        .json(body)
        .send()
        .await
        .map_err(|e| request_error("POST", url, e))?;

    let status = resp.status();
    let text = resp
        .text()
        .await
        .map_err(|e| request_error("POST", url, e))?;

    if !status.is_success() {
        return Err(AdapterError::Transport(format!(
            "HTTP {status} from {url}: {}",
            text.chars().take(200).collect::<String>()
        )));
    }
    Ok(text)
}

/// Official book request body (public, no auth).
pub fn book_request_body(instrument: &str, depth: u32) -> serde_json::Value {
    serde_json::json!({
        "instrument": instrument,
        "depth": depth,
    })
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
        let facade = GrvtRestClient::new_with_client(
            RestSource::Live {
                rest_base: format!("http://{address}/full/v1"),
                book_depth: DEFAULT_BOOK_DEPTH,
            },
            client,
        );

        let result = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            facade.fetch_instruments_raw(),
        )
        .await
        .expect("hard deadline must not expire");
        server.abort();
        let error = result.expect_err("stalled discovery must time out");
        let AdapterError::Timeout(message) = error else {
            panic!("expected timeout error, got {error:?}");
        };
        assert!(message.contains("POST"), "{message}");
        assert!(message.contains("/full/v1/all_instruments"), "{message}");
    }
}
