//! Hyperliquid public REST info client (l2Book + meta).
//!
//! Endpoint (ADR 0001): `POST https://api.hyperliquid.xyz/info`
//! Bodies: `{ "type": "l2Book", "coin": "..." }` and `{ "type": "meta", "dex": "xyz" }`.
//! **No auth. No private endpoints.**

use crate::parse::{parse_l2_book_json, parse_meta_json, HlMetaWire, ParsedL2Book};
use serde_json::json;
use std::collections::HashMap;
use std::time::Duration;
use venue_api::{AdapterError, AdapterResult};

const REST_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const REST_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Default public info URL (mainnet).
pub const DEFAULT_INFO_URL: &str = "https://api.hyperliquid.xyz/info";

/// HIP-3 equity-perp dex name used by M0 (xyz:TICKER symbols).
pub const DEFAULT_HIP3_DEX: &str = "xyz";

/// Offline or live source for REST payloads.
#[derive(Clone, Debug)]
pub enum RestSource {
    /// Deterministic fixtures keyed by coin (l2Book body JSON) + optional meta JSON.
    Fixture {
        books: HashMap<String, String>,
        meta_json: Option<String>,
    },
    /// Live public HTTP. Only constructed when the `live-net` feature is enabled
    /// at the call site; the variant itself is always present for type stability.
    Live {
        info_url: String,
        /// `dex` query for meta (HIP-3 `xyz` for equity perps).
        dex: String,
    },
}

impl RestSource {
    pub fn fixture_books(books: HashMap<String, String>) -> Self {
        Self::Fixture {
            books,
            meta_json: None,
        }
    }

    pub fn live_default() -> Self {
        Self::Live {
            info_url: DEFAULT_INFO_URL.into(),
            dex: DEFAULT_HIP3_DEX.into(),
        }
    }
}

/// Thin REST façade over fixture or public HTTP.
#[derive(Clone, Debug)]
pub struct HlRestClient {
    source: RestSource,
    client: reqwest::Client,
}

impl HlRestClient {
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

    /// Fetch and parse an l2Book snapshot for `coin` (e.g. `xyz:NVDA`).
    pub async fn fetch_l2_book(&self, coin: &str) -> AdapterResult<ParsedL2Book> {
        let raw = self.fetch_l2_book_raw(coin).await?;
        parse_l2_book_json(&raw)
    }

    /// Raw JSON body of an l2Book response.
    pub async fn fetch_l2_book_raw(&self, coin: &str) -> AdapterResult<String> {
        match &self.source {
            RestSource::Fixture { books, .. } => books
                .get(coin)
                .cloned()
                .ok_or_else(|| AdapterError::NotFound(format!("fixture l2Book for {coin}"))),
            RestSource::Live { info_url, .. } => {
                post_info(
                    &self.client,
                    info_url,
                    json!({ "type": "l2Book", "coin": coin }),
                )
                .await
            }
        }
    }

    /// Fetch perpetuals meta for the configured dex (fixture or live).
    pub async fn fetch_meta(&self) -> AdapterResult<HlMetaWire> {
        let raw = self.fetch_meta_raw().await?;
        parse_meta_json(&raw)
    }

    pub async fn fetch_meta_raw(&self) -> AdapterResult<String> {
        match &self.source {
            RestSource::Fixture { meta_json, .. } => meta_json
                .clone()
                .ok_or_else(|| AdapterError::NotFound("fixture meta".into())),
            RestSource::Live { info_url, dex } => {
                post_info(
                    &self.client,
                    info_url,
                    json!({ "type": "meta", "dex": dex }),
                )
                .await
            }
        }
    }
}

fn build_http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .user_agent("perps-arb-adapter-hyperliquid/0.1 (public-info-only)")
        .connect_timeout(REST_CONNECT_TIMEOUT)
        .timeout(REST_REQUEST_TIMEOUT)
        .build()
        .expect("static Hyperliquid REST client configuration must be valid")
}

fn request_error(method: &str, url: &str, error: reqwest::Error) -> AdapterError {
    let detail = format!("{method} {url}: {error}");
    if error.is_timeout() {
        AdapterError::Timeout(detail)
    } else {
        AdapterError::Transport(detail)
    }
}

async fn post_info(
    client: &reqwest::Client,
    url: &str,
    body: serde_json::Value,
) -> AdapterResult<String> {
    let resp = client
        .post(url)
        .header("Content-Type", "application/json")
        .json(&body)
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

/// Build the official l2Book request body (public, no auth).
pub fn l2_book_request_body(coin: &str) -> serde_json::Value {
    json!({ "type": "l2Book", "coin": coin })
}

/// Build the official meta request body for a HIP-3 dex.
pub fn meta_request_body(dex: &str) -> serde_json::Value {
    json!({ "type": "meta", "dex": dex })
}

// ---------------------------------------------------------------------------
// REST audit sampling (V8 Task 5)
// ---------------------------------------------------------------------------

/// Official Hyperliquid REST weight for one `l2Book` info request.
pub const L2BOOK_REST_WEIGHT: u32 = 2;

/// Aggregate REST weight budget per IP per minute (Hyperliquid docs).
pub const REST_WEIGHT_LIMIT_PER_MIN: u32 = 1200;

/// Maximum weight budget reserved for REST audit sampling.
/// Leaves ≥40% of [`REST_WEIGHT_LIMIT_PER_MIN`] free (1200 × 0.6 = 720).
pub const REST_AUDIT_MAX_WEIGHT_PER_MIN: u32 = 720;

/// Aggregate sample rate across all audit tickers (one l2Book per second total).
pub const REST_AUDIT_AGGREGATE_SAMPLES_PER_SEC: u32 = 1;

/// Default M0 equity-perp coin set (six tickers).
pub const REST_AUDIT_DEFAULT_COINS: [&str; 6] = [
    "xyz:NVDA", "xyz:TSLA", "xyz:CRCL", "xyz:HOOD", "xyz:MU", "xyz:SNDK",
];

/// Round-robin REST l2Book audit scheduler for primary/shadow time-alignment checks.
///
/// Schedules six tickers at an **aggregate** one sample/second (one coin per second,
/// full rotation every six seconds). Weight cost is
/// `samples/sec × 60 × L2BOOK_REST_WEIGHT` = 120/min, well under the 720/min cap
/// and leaving ≥40% of the 1200/min headroom.
#[derive(Clone, Debug)]
pub struct RestAuditScheduler {
    coins: Vec<String>,
    next_index: usize,
    samples_per_sec: u32,
    l2book_weight: u32,
}

impl RestAuditScheduler {
    /// Build a scheduler for the default six M0 coins at 1 aggregate sample/sec.
    pub fn six_ticker_default() -> Self {
        Self::new(
            REST_AUDIT_DEFAULT_COINS
                .iter()
                .map(|s| (*s).to_string())
                .collect(),
            REST_AUDIT_AGGREGATE_SAMPLES_PER_SEC,
            L2BOOK_REST_WEIGHT,
        )
    }

    pub fn new(coins: Vec<String>, samples_per_sec: u32, l2book_weight: u32) -> Self {
        assert!(!coins.is_empty(), "REST audit requires at least one coin");
        assert!(samples_per_sec > 0, "samples_per_sec must be > 0");
        Self {
            coins,
            next_index: 0,
            samples_per_sec,
            l2book_weight,
        }
    }

    pub fn coins(&self) -> &[String] {
        &self.coins
    }

    pub fn sample_interval(&self) -> std::time::Duration {
        std::time::Duration::from_secs_f64(1.0 / f64::from(self.samples_per_sec))
    }

    /// Weight consumed per minute at the configured aggregate sample rate.
    pub fn weight_per_minute(&self) -> u32 {
        self.samples_per_sec
            .saturating_mul(60)
            .saturating_mul(self.l2book_weight)
    }

    /// Remaining weight headroom under the global 1200/min limit (absolute units).
    pub fn headroom_weight(&self) -> u32 {
        REST_WEIGHT_LIMIT_PER_MIN.saturating_sub(self.weight_per_minute())
    }

    /// Headroom as a fraction of the global limit (0.0–1.0).
    pub fn headroom_ratio(&self) -> f64 {
        f64::from(self.headroom_weight()) / f64::from(REST_WEIGHT_LIMIT_PER_MIN)
    }

    /// True when weight ≤ 720/min and headroom ≥ 40% of the 1200 budget.
    pub fn respects_rate_budget(&self) -> bool {
        self.weight_per_minute() <= REST_AUDIT_MAX_WEIGHT_PER_MIN
            && self.headroom_ratio() + f64::EPSILON >= 0.40
    }

    /// Next coin in round-robin order.
    pub fn next_coin(&mut self) -> &str {
        let i = self.next_index % self.coins.len();
        self.next_index = self.next_index.wrapping_add(1);
        &self.coins[i]
    }
}

/// REST vs WS book comparison outcome tags (aligned with market-data `MatchKind`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RestWsCompareKind {
    Matched,
    HashConflict,
    NotComparable,
}

impl RestWsCompareKind {
    /// Domain / wire tag (logs and unit tests).
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Matched => "Matched",
            Self::HashConflict => "HashConflict",
            Self::NotComparable => "NotComparable",
        }
    }

    /// SQLite `shadow_matches.match_kind` CHECK values (`002_transport_audit.sql`).
    pub const fn as_audit_str(self) -> &'static str {
        match self {
            Self::Matched => "Matched",
            Self::HashConflict => "Conflict",
            Self::NotComparable => "Unavailable",
        }
    }
}

/// Compare REST and WS books by **exact** `source_event_time_ns` alignment, then hash.
///
/// When times are missing or differ, returns [`RestWsCompareKind::NotComparable`]
/// and **never** coerces to `Matched` even if hashes are equal.
pub fn compare_rest_ws_books(
    rest_source_event_time_ns: Option<i128>,
    ws_source_event_time_ns: Option<i128>,
    rest_book_hash: [u8; 32],
    ws_book_hash: [u8; 32],
) -> RestWsCompareKind {
    match (rest_source_event_time_ns, ws_source_event_time_ns) {
        (Some(r), Some(w)) if r == w => {
            if rest_book_hash == ws_book_hash {
                RestWsCompareKind::Matched
            } else {
                RestWsCompareKind::HashConflict
            }
        }
        _ => RestWsCompareKind::NotComparable,
    }
}

#[cfg(test)]
#[allow(clippy::module_inception)]
mod rest {
    use super::*;

    #[test]
    fn six_ticker_audit_is_one_sample_per_sec_and_within_weight_budget() {
        let sched = RestAuditScheduler::six_ticker_default();
        assert_eq!(
            sched.coins(),
            ["xyz:NVDA", "xyz:TSLA", "xyz:CRCL", "xyz:HOOD", "xyz:MU", "xyz:SNDK",]
        );
        assert_eq!(sched.sample_interval(), std::time::Duration::from_secs(1));
        // 1 sample/sec × 60 × weight 2 = 120 weight/min
        assert_eq!(sched.weight_per_minute(), 120);
        assert!(sched.weight_per_minute() <= REST_AUDIT_MAX_WEIGHT_PER_MIN);
        assert!(sched.headroom_ratio() >= 0.40);
        assert!(sched.respects_rate_budget());
        // Explicit 40% of 1200 = 480 headroom minimum; we leave 1080.
        assert!(sched.headroom_weight() >= (REST_WEIGHT_LIMIT_PER_MIN * 40) / 100);
    }

    #[test]
    fn round_robin_covers_all_six_before_repeat() {
        let mut sched = RestAuditScheduler::six_ticker_default();
        let mut seen = Vec::new();
        for _ in 0..6 {
            seen.push(sched.next_coin().to_string());
        }
        assert_eq!(seen.len(), 6);
        let mut uniq = seen.clone();
        uniq.sort();
        uniq.dedup();
        assert_eq!(uniq.len(), 6);
        // Seventh continues rotation.
        assert_eq!(sched.next_coin(), seen[0]);
    }

    #[test]
    fn not_comparable_when_rest_ws_times_missing_or_differ() {
        let h = [1u8; 32];
        assert_eq!(
            compare_rest_ws_books(None, Some(1), h, h),
            RestWsCompareKind::NotComparable
        );
        assert_eq!(
            compare_rest_ws_books(Some(1), None, h, h),
            RestWsCompareKind::NotComparable
        );
        assert_eq!(
            compare_rest_ws_books(Some(1), Some(2), h, h),
            RestWsCompareKind::NotComparable
        );
    }

    #[test]
    fn not_comparable_never_coerced_to_matched() {
        let h = [9u8; 32];
        let kind = compare_rest_ws_books(None, None, h, h);
        assert_eq!(kind, RestWsCompareKind::NotComparable);
        assert_ne!(kind, RestWsCompareKind::Matched);
        assert_ne!(kind.as_str(), "Matched");

        let kind = compare_rest_ws_books(Some(10), Some(11), h, h);
        assert_eq!(kind, RestWsCompareKind::NotComparable);
        assert_ne!(kind, RestWsCompareKind::Matched);
    }

    #[test]
    fn aligned_times_compare_hashes() {
        let a = [1u8; 32];
        let b = [2u8; 32];
        assert_eq!(
            compare_rest_ws_books(Some(5), Some(5), a, a),
            RestWsCompareKind::Matched
        );
        assert_eq!(
            compare_rest_ws_books(Some(5), Some(5), a, b),
            RestWsCompareKind::HashConflict
        );
    }

    #[test]
    fn l2_book_request_body_is_public_info_shape() {
        let body = l2_book_request_body("xyz:NVDA");
        assert_eq!(body["type"], "l2Book");
        assert_eq!(body["coin"], "xyz:NVDA");
    }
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
        let facade = HlRestClient::new_with_client(
            RestSource::Live {
                info_url: format!("http://{address}/info"),
                dex: DEFAULT_HIP3_DEX.into(),
            },
            client,
        );

        let result =
            tokio::time::timeout(std::time::Duration::from_secs(1), facade.fetch_meta_raw())
                .await
                .expect("hard deadline must not expire");
        server.abort();
        let error = result.expect_err("stalled discovery must time out");
        let AdapterError::Timeout(message) = error else {
            panic!("expected timeout error, got {error:?}");
        };
        assert!(message.contains("POST"), "{message}");
        assert!(
            message.contains(&format!("http://{address}/info")),
            "{message}"
        );
    }
}
