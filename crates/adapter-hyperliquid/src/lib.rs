//! Hyperliquid (xyz / HIP-3) public L2 market-data adapter.
//!
//! - Sequence: **FullSnapshotNoSequence** — each l2Book message is an atomic full book.
//! - REST: `POST https://api.hyperliquid.xyz/info` type=`l2Book` / `meta`
//! - WS: `wss://api.hyperliquid.xyz/ws` multiplexed `l2Book` (V8 Primary + Shadow)
//! - Prices/sizes parsed as `Decimal` strings (never `f64`).
//! - No private keys, no order endpoints, no auth.

pub mod parse;
pub mod rest;
pub mod sequence;
pub mod ws;

pub use parse::{
    parse_l2_book_json, parse_meta_json, parse_ws_l2_book_json, ParsedL2Book, HL_SCHEMA_VERSION,
};
pub use rest::{
    compare_rest_ws_books, l2_book_request_body, meta_request_body, RestAuditScheduler,
    RestWsCompareKind, DEFAULT_HIP3_DEX, DEFAULT_INFO_URL, L2BOOK_REST_WEIGHT,
    REST_AUDIT_AGGREGATE_SAMPLES_PER_SEC, REST_AUDIT_DEFAULT_COINS, REST_AUDIT_MAX_WEIGHT_PER_MIN,
    REST_WEIGHT_LIMIT_PER_MIN,
};
pub use sequence::{accept_generation, BookGenerationEpoch, HyperliquidSequencePolicy, HL_CURSOR};
pub use ws::{
    application_ping_msg, backoff_resets_after_healthy, filter_stale_generation,
    parse_ws_text_frame, reconnect_backoff_after_disconnect, subscribe_l2_book_msg,
    GenerationTaggedBook, WsReconnectPolicy, APP_PING_INTERVAL, BACKOFF_HEALTHY_RESET_SECS,
    DEFAULT_WS_URL,
};

use async_trait::async_trait;
use chrono::Utc;
use core_domain::{IngestSeq, VenueId};
use rust_decimal::Decimal;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;
use venue_api::{
    AdapterError, AdapterResult, BookAction, BookMsgTx, BookTransportMeta, BookWireMsg, ClockHint,
    ConnectionRole, FanoutUnavailable, MarketDataAdapter, MultiplexBookRequest,
    MultiplexSessionHandle, SequenceContinuity, SequenceMode, SnapshotMsg, StatusTx,
    VenueAdapterHealth, VenueCapabilities, VenueInstrumentId, VenueInstrumentMeta,
};

use crate::parse::{
    parse_l2_book_json as parse_l2, ParsedL2Book as ParsedBook, HL_SCHEMA_VERSION as SCHEMA_V,
};
use crate::rest::{HlRestClient, RestSource};
use crate::sequence::{
    BookGenerationEpoch as GenEpoch, HyperliquidSequencePolicy as SeqPolicy, HL_CURSOR as CURSOR,
    HL_SEQUENCE_MODE,
};
use crate::ws::{AuditFn, OnBookFn};

/// Canonical venue code matching `config/venues/hyperliquid_xyz.toml`.
pub const VENUE_CODE: &str = "hyperliquid_xyz";

struct BookSubscription {
    generation: GenEpoch,
    tx: BookMsgTx,
}

/// One multiplexed WS role session (Primary or Shadow).
struct RoleSession {
    instruments: Arc<Mutex<HashSet<String>>>,
    instruments_changed: Arc<Notify>,
    generation: Arc<AtomicU64>,
    book_subs: Arc<Mutex<HashMap<String, Vec<BookSubscription>>>>,
    /// Role-scoped book cache (Primary shares adapter field; Shadow is isolated).
    #[allow(dead_code)]
    last_books: Arc<Mutex<HashMap<String, ParsedBook>>>,
    /// Role-scoped health so Shadow liveliness cannot mark Primary healthy.
    #[allow(dead_code)]
    health: Arc<Mutex<VenueAdapterHealth>>,
    handle: tokio::task::JoinHandle<()>,
    connection_id: String,
}

/// Hyperliquid public market-data adapter (fixture or live REST/WS source).
pub struct HyperliquidAdapter {
    rest: HlRestClient,
    venue_id: VenueId,
    health: Arc<Mutex<VenueAdapterHealth>>,
    local_event_counter: Arc<AtomicU64>,
    /// Default generation used by legacy single-path helpers / tests.
    generation: Arc<AtomicU64>,
    fixed_receive_ns: Option<i128>,
    last_books: Arc<Mutex<HashMap<String, ParsedBook>>>,
    /// Primary-role book channels (subscribe_book / default multiplex).
    book_subs: Arc<Mutex<HashMap<String, Vec<BookSubscription>>>>,
    ws_url: Option<String>,
    force_reconnect: Arc<Notify>,
    ws_policy: WsReconnectPolicy,
    /// Multiplex sessions keyed by role (Primary / Shadow).
    role_sessions: Mutex<HashMap<u8, RoleSession>>,
    /// Optional audit sink.
    audit: Mutex<Option<AuditFn>>,
}

fn role_key(role: ConnectionRole) -> u8 {
    match role {
        ConnectionRole::Primary => 0,
        ConnectionRole::Shadow => 1,
    }
}
/// Publish only when every current subscriber has synchronously reserved capacity.
/// Reservations make the fanout all-or-none. A blocked fanout ends the role
/// session so a potentially dropped snapshot is recovered under a new generation.
fn try_publish_to_all(subs: &[BookMsgTx], wire: &BookWireMsg) -> BookAction {
    if subs.is_empty() {
        return BookAction::FanoutUnavailable(FanoutUnavailable::ZeroSubscribers);
    }
    let mut permits = Vec::with_capacity(subs.len());
    for tx in subs {
        match tx.try_reserve() {
            Ok(permit) => permits.push(permit),
            Err(error) => {
                let reason = match error {
                    tokio::sync::mpsc::error::TrySendError::Full(()) => FanoutUnavailable::Full,
                    tokio::sync::mpsc::error::TrySendError::Closed(()) => FanoutUnavailable::Closed,
                };
                return BookAction::FanoutUnavailable(reason);
            }
        }
    }
    for permit in permits {
        permit.send(wire.clone());
    }
    BookAction::Publish
}
impl HyperliquidAdapter {
    /// Offline fixture mode (unit / recovery tests). No continuous WS.
    pub fn fixture(books: HashMap<String, String>, meta_json: Option<String>) -> Self {
        Self::with_source(RestSource::Fixture { books, meta_json }, None)
    }

    /// Live public REST + continuous WS (no auth). Prefer enabling only behind `live-net` at call sites.
    pub fn live() -> Self {
        Self::with_source(RestSource::live_default(), None).with_ws_url(DEFAULT_WS_URL)
    }

    pub fn live_with_url(info_url: impl Into<String>, dex: impl Into<String>) -> Self {
        Self::with_source(
            RestSource::Live {
                info_url: info_url.into(),
                dex: dex.into(),
            },
            None,
        )
        .with_ws_url(DEFAULT_WS_URL)
    }

    fn with_source(source: RestSource, fixed_receive_ns: Option<i128>) -> Self {
        Self {
            rest: HlRestClient::new(source),
            venue_id: VenueId::from_str(VENUE_CODE),
            health: Arc::new(Mutex::new(VenueAdapterHealth::Unknown)),
            local_event_counter: Arc::new(AtomicU64::new(1)),
            generation: Arc::new(AtomicU64::new(0)),
            fixed_receive_ns,
            last_books: Arc::new(Mutex::new(HashMap::new())),
            book_subs: Arc::new(Mutex::new(HashMap::new())),
            ws_url: None,
            force_reconnect: Arc::new(Notify::new()),
            ws_policy: WsReconnectPolicy::default(),
            role_sessions: Mutex::new(HashMap::new()),
            audit: Mutex::new(None),
        }
    }

    /// Enable continuous public WS against `url` (e.g. mock `ws://127.0.0.1:port`).
    pub fn with_ws_url(mut self, url: impl Into<String>) -> Self {
        self.ws_url = Some(url.into());
        self
    }

    /// Override reconnect/backoff policy (tests may use shorter timeouts).
    pub fn with_ws_policy(mut self, policy: WsReconnectPolicy) -> Self {
        self.ws_policy = policy;
        self
    }

    /// Attach a transport audit observer (connect/ack/data/error/close/reconnect).
    pub fn with_audit_sink(self, sink: AuditFn) -> Self {
        if let Ok(mut g) = self.audit.lock() {
            *g = Some(sink);
        }
        self
    }

    /// Explicitly stop every Primary/Shadow role session and wait for the abort barrier.
    pub async fn shutdown_role_sessions(&self) -> AdapterResult<()> {
        let handles: Vec<tokio::task::JoinHandle<()>> = {
            let mut sessions = self
                .role_sessions
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            sessions
                .drain()
                .map(|(_, RoleSession { handle, .. })| handle)
                .collect()
        };

        for handle in &handles {
            handle.abort();
        }
        let mut first_error = None;
        for handle in handles {
            match handle.await {
                Ok(()) => {}
                Err(error) if error.is_cancelled() => {}
                Err(error) if first_error.is_none() => {
                    first_error = Some(error.to_string());
                }
                Err(_) => {}
            }
        }
        if let Some(error) = first_error {
            Err(AdapterError::Internal(format!(
                "{VENUE_CODE} role session join failed: {error}"
            )))
        } else {
            Ok(())
        }
    }

    /// Pin client_receive_time_ns for deterministic tests.
    pub fn with_fixed_receive_ns(mut self, ns: i128) -> Self {
        self.fixed_receive_ns = Some(ns);
        self
    }

    pub fn venue_id(&self) -> VenueId {
        self.venue_id
    }

    /// Current reconnect generation epoch (Primary session if live, else default).
    pub fn generation_epoch(&self) -> GenEpoch {
        if let Ok(sessions) = self.role_sessions.lock() {
            if let Some(s) = sessions.get(&role_key(ConnectionRole::Primary)) {
                return GenEpoch(s.generation.load(Ordering::SeqCst));
            }
        }
        GenEpoch(self.generation.load(Ordering::SeqCst))
    }

    pub fn sequence_policy() -> SeqPolicy {
        SeqPolicy
    }

    pub fn ws_enabled(&self) -> bool {
        self.ws_url.is_some()
    }

    fn next_local_event_id(&self) -> u64 {
        self.local_event_counter.fetch_add(1, Ordering::SeqCst)
    }

    fn receive_ns(&self) -> i128 {
        self.fixed_receive_ns.unwrap_or_else(|| {
            Utc::now()
                .timestamp_nanos_opt()
                .map(|n| n as i128)
                .unwrap_or(0)
        })
    }

    /// Primary-role health only (adapter-level `health()` report).
    fn set_health(&self, h: VenueAdapterHealth) {
        if let Ok(mut g) = self.health.lock() {
            *g = h;
        }
    }

    fn set_role_health(health: &Mutex<VenueAdapterHealth>, h: VenueAdapterHealth) {
        if let Ok(mut g) = health.lock() {
            *g = h;
        }
    }

    fn instrument_id(&self, coin: &str) -> VenueInstrumentId {
        VenueInstrumentId::new(self.venue_id, coin)
    }

    /// Build a SnapshotMsg from a parsed book.
    pub fn to_snapshot_msg(&self, book: &ParsedBook) -> SnapshotMsg {
        self.to_snapshot_msg_with_meta(book, BookTransportMeta::default())
    }

    fn to_snapshot_msg_with_meta(
        &self,
        book: &ParsedBook,
        transport: BookTransportMeta,
    ) -> SnapshotMsg {
        let _local = self.next_local_event_id();
        SnapshotMsg {
            instrument: self.instrument_id(&book.coin),
            ingest_seq: IngestSeq::ZERO,
            cursor: CURSOR,
            bids: book.bids.clone(),
            asks: book.asks.clone(),
            source_event_time_ns: Some(book.source_event_time_ns),
            client_receive_time_ns: self.receive_ns(),
            schema_version: SCHEMA_V,
            transport,
        }
    }

    pub fn parse_snapshot_json(&self, raw: &str) -> AdapterResult<SnapshotMsg> {
        let book = parse_l2(raw)?;
        if let Ok(mut map) = self.last_books.lock() {
            map.insert(book.coin.clone(), book.clone());
        }
        Ok(self.to_snapshot_msg(&book))
    }

    pub fn apply_tagged_book(&self, generation: GenEpoch, book: ParsedBook) -> Option<SnapshotMsg> {
        let active = self.generation_epoch();
        if !sequence::accept_generation(active, generation) {
            tracing::debug!(
                active = active.0,
                msg_gen = generation.0,
                coin = %book.coin,
                "discarding stale-generation l2Book after reconnect"
            );
            return None;
        }
        if let Ok(mut map) = self.last_books.lock() {
            map.insert(book.coin.clone(), book.clone());
        }
        Some(self.to_snapshot_msg(&book))
    }

    async fn publish_to_subs(
        book_subs: &Mutex<HashMap<String, Vec<BookSubscription>>>,
        generation: &AtomicU64,
        coin: &str,
        snap: SnapshotMsg,
    ) {
        let active = GenEpoch(generation.load(Ordering::SeqCst));
        let subs: Vec<BookMsgTx> = {
            let guard = book_subs.lock().unwrap_or_else(|e| e.into_inner());
            guard
                .get(coin)
                .map(|list| {
                    list.iter()
                        .filter(|s| s.generation == active)
                        .map(|s| s.tx.clone())
                        .collect()
                })
                .unwrap_or_default()
        };
        for tx in subs {
            let _ = tx.send(BookWireMsg::Snapshot(snap.clone())).await;
        }
    }

    fn advance_subscriber_generation(
        book_subs: &Mutex<HashMap<String, Vec<BookSubscription>>>,
        epoch: GenEpoch,
    ) {
        if let Ok(mut subs) = book_subs.lock() {
            for list in subs.values_mut() {
                for s in list.iter_mut() {
                    s.generation = epoch;
                }
            }
        }
    }

    /// Ensure a multiplex WS session is running for `role`; register `coin`.
    fn ensure_role_session(&self, role: ConnectionRole, coin: &str) {
        let Some(url) = self.ws_url.clone() else {
            return;
        };
        let key = role_key(role);
        let mut sessions = self.role_sessions.lock().unwrap_or_else(|e| e.into_inner());

        if let Some(session) = sessions.get(&key) {
            let mut inst = session
                .instruments
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if inst.insert(coin.to_string()) {
                drop(inst);
                session.instruments_changed.notify_waiters();
            }
            return;
        }

        // Spawn new multiplex session for this role.
        let instruments = Arc::new(Mutex::new(HashSet::from([coin.to_string()])));
        let instruments_changed = Arc::new(Notify::new());
        let force_for_loop = if role == ConnectionRole::Primary {
            Arc::clone(&self.force_reconnect)
        } else {
            Arc::new(Notify::new())
        };
        let generation = if role == ConnectionRole::Primary {
            Arc::clone(&self.generation)
        } else {
            Arc::new(AtomicU64::new(0))
        };
        let book_subs = if role == ConnectionRole::Primary {
            Arc::clone(&self.book_subs)
        } else {
            Arc::new(Mutex::new(HashMap::new()))
        };
        // Primary reuses adapter-level maps; Shadow is fully isolated.
        let (last_books, role_health) = if role == ConnectionRole::Primary {
            (Arc::clone(&self.last_books), Arc::clone(&self.health))
        } else {
            (
                Arc::new(Mutex::new(HashMap::new())),
                Arc::new(Mutex::new(VenueAdapterHealth::Unknown)),
            )
        };
        let connection_id = format!("{VENUE_CODE}-{:?}-{}", role, key);

        let policy = self.ws_policy.clone();
        let last_books_for_book = Arc::clone(&last_books);
        let local_event_counter = Arc::clone(&self.local_event_counter);
        let health_for_book = Arc::clone(&role_health);
        let health_for_task = Arc::clone(&role_health);
        let health_for_adv = Arc::clone(&role_health);
        let book_subs_for_loop = Arc::clone(&book_subs);
        let book_subs_for_adv = Arc::clone(&book_subs);
        let generation_for_book = Arc::clone(&generation);
        let generation_for_loop = Arc::clone(&generation);
        let venue_id = self.venue_id;
        let fixed_receive_ns = self.fixed_receive_ns;
        let audit = self.audit.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let conn_id = connection_id.clone();
        let instruments_for_loop = Arc::clone(&instruments);
        let instruments_changed_for_loop = Arc::clone(&instruments_changed);

        let on_book: OnBookFn = Arc::new(move |gen, book, transport| {
            let active = GenEpoch(generation_for_book.load(Ordering::SeqCst));
            if !sequence::accept_generation(active, gen) {
                return BookAction::Drop;
            }
            if let Ok(mut map) = last_books_for_book.lock() {
                map.insert(book.coin.clone(), book.clone());
            }
            let _local = local_event_counter.fetch_add(1, Ordering::SeqCst);
            let receive_ns = fixed_receive_ns.unwrap_or_else(|| {
                Utc::now()
                    .timestamp_nanos_opt()
                    .map(|n| n as i128)
                    .unwrap_or(0)
            });
            let snap = SnapshotMsg {
                instrument: VenueInstrumentId::new(venue_id, book.coin.clone()),
                ingest_seq: IngestSeq::ZERO,
                cursor: CURSOR,
                bids: book.bids.clone(),
                asks: book.asks.clone(),
                source_event_time_ns: Some(book.source_event_time_ns),
                client_receive_time_ns: receive_ns,
                schema_version: SCHEMA_V,
                transport,
            };
            let subs: Vec<BookMsgTx> = {
                let guard = book_subs_for_loop.lock().unwrap_or_else(|e| e.into_inner());
                guard
                    .get(&book.coin)
                    .map(|list| {
                        list.iter()
                            .filter(|s| s.generation == active)
                            .map(|s| s.tx.clone())
                            .collect()
                    })
                    .unwrap_or_default()
            };
            let action = try_publish_to_all(&subs, &BookWireMsg::Snapshot(snap));
            if action != BookAction::Publish {
                Self::set_role_health(health_for_book.as_ref(), VenueAdapterHealth::Connecting);
                return action;
            }
            Self::set_role_health(health_for_book.as_ref(), VenueAdapterHealth::Connected);
            BookAction::Publish
        });

        let on_generation_advanced: Arc<dyn Fn(GenEpoch) + Send + Sync> = Arc::new(move |epoch| {
            // Only this role's subscriber generations + health advance.
            Self::advance_subscriber_generation(book_subs_for_adv.as_ref(), epoch);
            Self::set_role_health(health_for_adv.as_ref(), VenueAdapterHealth::Connecting);
        });

        let handle = tokio::spawn(async move {
            Self::set_role_health(health_for_task.as_ref(), VenueAdapterHealth::Connecting);
            ws::supervised_multiplex_loop(
                url,
                instruments_for_loop,
                instruments_changed_for_loop,
                generation_for_loop,
                force_for_loop,
                policy,
                on_book,
                on_generation_advanced,
                audit,
                role,
                conn_id,
                VENUE_CODE.into(),
            )
            .await;
        });

        sessions.insert(
            key,
            RoleSession {
                instruments,
                instruments_changed,
                generation,
                book_subs,
                last_books,
                health: role_health,
                handle,
                connection_id,
            },
        );
    }

    fn register_sub(
        book_subs: &Mutex<HashMap<String, Vec<BookSubscription>>>,
        generation: &AtomicU64,
        coin: &str,
        tx: BookMsgTx,
    ) {
        let gen = GenEpoch(generation.load(Ordering::SeqCst));
        let mut subs = book_subs.lock().unwrap_or_else(|e| e.into_inner());
        subs.entry(coin.to_string())
            .or_default()
            .push(BookSubscription {
                generation: gen,
                tx,
            });
    }

    fn lot_size_from_sz_decimals(sz_decimals: u32) -> Decimal {
        let mut lot = Decimal::ONE;
        for _ in 0..sz_decimals {
            lot /= Decimal::from(10u32);
        }
        lot
    }
}

impl Drop for HyperliquidAdapter {
    fn drop(&mut self) {
        if let Ok(mut sessions) = self.role_sessions.lock() {
            for (_, s) in sessions.drain() {
                s.handle.abort();
            }
        }
    }
}

#[async_trait]
impl MarketDataAdapter for HyperliquidAdapter {
    async fn discover_instruments(&self) -> AdapterResult<Vec<VenueInstrumentMeta>> {
        self.set_health(VenueAdapterHealth::Connecting);
        let meta = self.rest.fetch_meta().await?;
        let mut out = Vec::new();
        for entry in meta.universe {
            if entry.is_delisted() {
                continue;
            }
            let name = entry.name.clone();
            let base = name
                .rsplit_once(':')
                .map(|(_, t)| t.to_string())
                .unwrap_or_else(|| name.clone());
            let lot = Self::lot_size_from_sz_decimals(entry.sz_decimals());
            out.push(VenueInstrumentMeta {
                id: self.instrument_id(&name),
                base,
                quote: "USDC".into(),
                contract_multiplier: Decimal::ONE,
                tick_size: Decimal::new(1, 2),
                lot_size: lot,
            });
        }
        self.set_health(VenueAdapterHealth::Connected);
        Ok(out)
    }

    async fn fetch_snapshot(&self, id: &VenueInstrumentId) -> AdapterResult<SnapshotMsg> {
        if id.venue_id != self.venue_id {
            return Err(AdapterError::NotFound(format!(
                "venue mismatch: expected {VENUE_CODE}"
            )));
        }
        self.set_health(VenueAdapterHealth::Connecting);
        let book = self.rest.fetch_l2_book(&id.native_symbol).await?;
        if book.coin != id.native_symbol {
            return Err(AdapterError::Schema(format!(
                "l2Book coin {:?} != requested {:?}",
                book.coin, id.native_symbol
            )));
        }
        if let Ok(mut map) = self.last_books.lock() {
            map.insert(book.coin.clone(), book.clone());
        }
        self.set_health(VenueAdapterHealth::Connected);
        Ok(self.to_snapshot_msg(&book))
    }

    async fn subscribe_book(&self, id: &VenueInstrumentId, tx: BookMsgTx) -> AdapterResult<()> {
        if id.venue_id != self.venue_id {
            return Err(AdapterError::NotFound(format!(
                "venue mismatch: expected {VENUE_CODE}"
            )));
        }
        let gen = self.generation_epoch();
        {
            let mut subs = self.book_subs.lock().unwrap_or_else(|e| e.into_inner());
            subs.entry(id.native_symbol.clone())
                .or_default()
                .push(BookSubscription {
                    generation: gen,
                    tx: tx.clone(),
                });
        }

        // V8: all coins share one Primary multiplex session.
        self.ensure_role_session(ConnectionRole::Primary, &id.native_symbol);

        match self.fetch_snapshot(id).await {
            Ok(snap) => {
                if sequence::accept_generation(self.generation_epoch(), gen) {
                    let _ = tx.send(BookWireMsg::Snapshot(snap)).await;
                }
                Ok(())
            }
            Err(e) => {
                if self.ws_url.is_some() {
                    tracing::warn!(
                        error = %e,
                        coin = %id.native_symbol,
                        "HL cold REST snapshot failed; relying on continuous WS"
                    );
                    self.set_health(VenueAdapterHealth::Connecting);
                    Ok(())
                } else {
                    self.set_health(VenueAdapterHealth::Failed);
                    Err(e)
                }
            }
        }
    }

    async fn subscribe_books_multiplex(
        &self,
        request: MultiplexBookRequest,
        channels: HashMap<String, BookMsgTx>,
    ) -> AdapterResult<MultiplexSessionHandle> {
        if self.ws_url.is_none() {
            return Err(AdapterError::Unsupported(
                "WS not configured for multiplex subscribe",
            ));
        }
        let role = request.role;
        let key = role_key(role);

        // Register channels then ensure session with all instruments.
        {
            let _sessions = self.role_sessions.lock().unwrap_or_else(|e| e.into_inner());
        }

        for id in &request.instruments {
            if id.venue_id != self.venue_id {
                return Err(AdapterError::NotFound(format!(
                    "venue mismatch: expected {VENUE_CODE}"
                )));
            }
            let Some(tx) = channels.get(&id.native_symbol) else {
                return Err(AdapterError::Internal(format!(
                    "missing channel for {}",
                    id.native_symbol
                )));
            };
            // Ensure session exists first so we have book_subs map for Shadow.
            self.ensure_role_session(role, &id.native_symbol);
            let sessions = self.role_sessions.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(session) = sessions.get(&key) {
                Self::register_sub(
                    session.book_subs.as_ref(),
                    session.generation.as_ref(),
                    &id.native_symbol,
                    tx.clone(),
                );
            }
        }

        let sessions = self.role_sessions.lock().unwrap_or_else(|e| e.into_inner());
        let session = sessions.get(&key).ok_or_else(|| {
            AdapterError::Internal("multiplex session missing after ensure".into())
        })?;
        Ok(MultiplexSessionHandle {
            role,
            connection_id: session.connection_id.clone(),
            generation: session.generation.load(Ordering::SeqCst),
            instrument_count: request.instruments.len(),
        })
    }

    async fn subscribe_market_status(&self, _tx: StatusTx) -> AdapterResult<()> {
        Ok(())
    }

    async fn server_time_or_clock_hint(&self) -> AdapterResult<ClockHint> {
        let last = self
            .last_books
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .map(|b| b.source_event_time_ns)
            .max();
        match last {
            Some(ns) => Ok(ClockHint::ServerWallUtcNs(ns)),
            None => Ok(ClockHint::Unknown),
        }
    }

    fn health(&self) -> VenueAdapterHealth {
        *self.health.lock().unwrap_or_else(|e| e.into_inner())
    }

    async fn reconnect_and_rebuild(&self, id: &VenueInstrumentId) -> AdapterResult<()> {
        if id.venue_id != self.venue_id {
            return Err(AdapterError::NotFound(format!(
                "venue mismatch: expected {VENUE_CODE}"
            )));
        }
        let new_gen = self.generation.fetch_add(1, Ordering::SeqCst) + 1;
        let epoch = GenEpoch(new_gen);
        self.set_health(VenueAdapterHealth::Connecting);

        Self::advance_subscriber_generation(self.book_subs.as_ref(), epoch);
        self.force_reconnect.notify_waiters();

        let snap = self.fetch_snapshot(id).await?;
        Self::publish_to_subs(
            self.book_subs.as_ref(),
            self.generation.as_ref(),
            &id.native_symbol,
            snap,
        )
        .await;
        self.set_health(VenueAdapterHealth::Connected);
        Ok(())
    }

    fn capabilities(&self) -> VenueCapabilities {
        VenueCapabilities {
            venue_code: VENUE_CODE.into(),
            sequence_mode: SequenceMode::FullSnapshotNoSequence,
            has_source_event_time: true,
            supports_snapshot_fetch: true,
            supports_deltas: false,
            no_message_stale_ms: 250,
            max_source_age_ms: 250,
            max_buffer_msgs: 0,
        }
    }

    fn sequence_mode(&self) -> SequenceMode {
        HL_SEQUENCE_MODE
    }
}

const _: fn() = || {
    let _ = SeqPolicy::is_continuous;
};

/// Shared handle type for supervised tasks.
pub type SharedHlAdapter = Arc<HyperliquidAdapter>;

#[cfg(test)]
mod session_shutdown_tests {
    use super::*;

    fn fanout_wire() -> BookWireMsg {
        BookWireMsg::Snapshot(SnapshotMsg {
            instrument: VenueInstrumentId::new(VenueId::from_str(VENUE_CODE), "NVDA"),
            ingest_seq: IngestSeq::ZERO,
            cursor: venue_api::SequenceCursor::FullSnapshotNoSequence,
            bids: Vec::new(),
            asks: Vec::new(),
            source_event_time_ns: Some(1),
            client_receive_time_ns: 2,
            schema_version: 3,
            transport: venue_api::BookTransportMeta::default(),
        })
    }

    #[tokio::test]
    async fn synchronous_fanout_fails_closed_for_zero_full_and_closed_subscribers() {
        let (ready_tx, mut ready_rx) = tokio::sync::mpsc::channel(1);
        assert_eq!(
            try_publish_to_all(&[ready_tx], &fanout_wire()),
            BookAction::Publish
        );
        assert!(ready_rx.recv().await.is_some());

        assert_eq!(
            try_publish_to_all(&[], &fanout_wire()),
            BookAction::FanoutUnavailable(FanoutUnavailable::ZeroSubscribers)
        );

        let (closed_tx, closed_rx) = tokio::sync::mpsc::channel(1);
        drop(closed_rx);
        assert_eq!(
            try_publish_to_all(&[closed_tx], &fanout_wire()),
            BookAction::FanoutUnavailable(FanoutUnavailable::Closed)
        );

        let (full_tx, mut full_rx) = tokio::sync::mpsc::channel(1);
        full_tx.try_send(fanout_wire()).unwrap();
        assert_eq!(
            try_publish_to_all(&[full_tx], &fanout_wire()),
            BookAction::FanoutUnavailable(FanoutUnavailable::Full)
        );
        assert!(full_rx.recv().await.is_some());
        assert!(
            full_rx.try_recv().is_err(),
            "fanout must not detach a later send"
        );
        let (available_tx, mut available_rx) = tokio::sync::mpsc::channel(1);
        let (blocked_tx, mut blocked_rx) = tokio::sync::mpsc::channel(1);
        blocked_tx.try_send(fanout_wire()).unwrap();
        assert_eq!(
            try_publish_to_all(&[available_tx, blocked_tx], &fanout_wire()),
            BookAction::FanoutUnavailable(FanoutUnavailable::Full)
        );
        assert!(
            available_rx.try_recv().is_err(),
            "capacity reservations must prevent partial multi-subscriber delivery"
        );
        assert!(blocked_rx.recv().await.is_some());
    }
    #[tokio::test]
    async fn explicit_session_shutdown_is_callback_barrier() {
        let adapter = HyperliquidAdapter::fixture(HashMap::new(), None);
        let callbacks = Arc::new(AtomicU64::new(0));
        let barrier_reached = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let late_fatal = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let task_callbacks = Arc::clone(&callbacks);
        let task_barrier = Arc::clone(&barrier_reached);
        let task_late_fatal = Arc::clone(&late_fatal);
        let handle = tokio::spawn(async move {
            loop {
                tokio::task::yield_now().await;
                task_callbacks.fetch_add(1, Ordering::SeqCst);
                if task_barrier.load(Ordering::SeqCst) {
                    task_late_fatal.store(true, Ordering::SeqCst);
                }
            }
        });
        adapter.role_sessions.lock().unwrap().insert(
            0,
            RoleSession {
                instruments: Arc::new(Mutex::new(HashSet::new())),
                instruments_changed: Arc::new(Notify::new()),
                generation: Arc::new(AtomicU64::new(1)),
                book_subs: Arc::new(Mutex::new(HashMap::new())),
                last_books: Arc::new(Mutex::new(HashMap::new())),
                health: Arc::new(Mutex::new(VenueAdapterHealth::Connected)),
                handle,
                connection_id: "test-primary".into(),
            },
        );
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }

        adapter.shutdown_role_sessions().await.unwrap();
        let at_barrier = callbacks.load(Ordering::SeqCst);
        barrier_reached.store(true, Ordering::SeqCst);
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }

        assert_eq!(callbacks.load(Ordering::SeqCst), at_barrier);
        assert!(!late_fatal.load(Ordering::SeqCst));
        assert!(adapter.role_sessions.lock().unwrap().is_empty());
    }
}
