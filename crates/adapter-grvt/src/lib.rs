//! GRVT public L2 market-data adapter.
//!
//! - Sequence: **Single** — snapshot `seq=0`, deltas `seq≥1` must increase by 1.
//! - REST: `POST .../full/v1/book` + `all_instruments` (discovery)
//! - WS (V8): `wss://…/ws/full`, stream `v1.book.d`, selector `INSTR@50`, multiplexed
//! - `event_time` (unix ns string) → `source_event_time_ns`
//! - Prices/sizes parsed as `Decimal` strings (never `f64`).
//! - No private keys, no order endpoints, no auth.
//!
//! Optional feature `live-net` enables a public smoke test (default off).

pub mod parse;
pub mod rest;
pub mod sequence;
pub mod ws;

pub use parse::{
    parse_book_rest_json, parse_instruments_json, parse_ws_book_json, BookMsgKind, ParsedOrderBook,
    GRVT_SCHEMA_VERSION,
};
pub use rest::{book_request_body, DEFAULT_BOOK_DEPTH, DEFAULT_REST_BASE};
pub use sequence::{
    accept_generation, cursor_from_seq, validate_prev_sequence, BookGenerationEpoch,
    GrvtSequencePolicy, GRVT_SEQUENCE_MODE, REST_SNAPSHOT_CURSOR, SNAPSHOT_SEQ,
};
pub use ws::{
    ack_matches_subscription, book_feed_selector, filter_stale_generation, parse_ws_text_frame,
    subscribe_book_msg, subscribe_stream_and_selector, GenerationTaggedBook, WsReconnectPolicy,
    BOOK_STREAM, DEFAULT_WS_URL,
};

use async_trait::async_trait;
use chrono::Utc;
use core_domain::{IngestSeq, VenueId};
use rust_decimal::Decimal;
use std::collections::{HashMap, HashSet};
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;
use venue_api::{
    AdapterError, AdapterResult, BookAction, BookMsgTx, BookWireMsg, ClockHint, ConnectionRole,
    Continuity, DeltaMsg, FanoutUnavailable, MarketDataAdapter, MultiplexBookRequest,
    MultiplexSessionHandle, SequenceContinuity, SequenceCursor, SequenceMode, SnapshotMsg,
    StatusTx, VenueAdapterHealth, VenueCapabilities, VenueInstrumentId, VenueInstrumentMeta,
};

use crate::parse::{
    BookMsgKind as Kind, ParsedOrderBook as ParsedBook, GRVT_SCHEMA_VERSION as SCHEMA_V,
};
use crate::rest::{GrvtRestClient, RestSource};
use crate::sequence::{BookGenerationEpoch as GenEpoch, GrvtSequencePolicy as SeqPolicy};
use crate::ws::{AuditFn, OnBookFn};

/// Canonical venue code matching `config/venues/grvt.toml`.
pub const VENUE_CODE: &str = "grvt";

struct BookSubscription {
    generation: GenEpoch,
    tx: BookMsgTx,
}

struct RoleSession {
    instruments: Arc<Mutex<HashSet<String>>>,
    instruments_changed: Arc<Notify>,
    generation: Arc<AtomicU64>,
    book_subs: Arc<Mutex<HashMap<String, Vec<BookSubscription>>>>,
    /// Role-scoped book cache (Primary shares adapter field; Shadow is isolated).
    #[allow(dead_code)]
    last_books: Arc<Mutex<HashMap<String, ParsedBook>>>,
    /// Role-scoped continuity tips — dual sessions must not race on one map.
    #[allow(dead_code)]
    last_cursors: Arc<Mutex<HashMap<String, SequenceCursor>>>,
    /// Role-scoped health so Shadow liveliness cannot mark Primary healthy.
    #[allow(dead_code)]
    health: Arc<Mutex<VenueAdapterHealth>>,
    handle: tokio::task::JoinHandle<()>,
    connection_id: String,
}

fn role_key(role: ConnectionRole) -> u8 {
    match role {
        ConnectionRole::Primary => 0,
        ConnectionRole::Shadow => 1,
    }
}
/// Publish only when every current subscriber has synchronously reserved capacity.
/// Reservations make the fanout all-or-none. A blocked fanout ends the role
/// session so a potentially dropped delta is recovered under a new generation.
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
/// GRVT public market-data adapter (fixture or live REST/WS source).
pub struct GrvtAdapter {
    rest: GrvtRestClient,
    venue_id: VenueId,
    health: Arc<Mutex<VenueAdapterHealth>>,
    local_event_counter: Arc<AtomicU64>,
    generation: Arc<AtomicU64>,
    fixed_receive_ns: Option<i128>,
    last_books: Arc<Mutex<HashMap<String, ParsedBook>>>,
    last_cursors: Arc<Mutex<HashMap<String, SequenceCursor>>>,
    book_subs: Arc<Mutex<HashMap<String, Vec<BookSubscription>>>>,
    ws_url: Option<String>,
    force_reconnect: Arc<Notify>,
    ws_policy: WsReconnectPolicy,
    role_sessions: Mutex<HashMap<u8, RoleSession>>,
    audit: Mutex<Option<AuditFn>>,
}

impl GrvtAdapter {
    /// Offline fixture mode (unit / recovery tests). No continuous WS.
    pub fn fixture(books: HashMap<String, String>, instruments_json: Option<String>) -> Self {
        Self::with_source(
            RestSource::Fixture {
                books,
                instruments_json,
            },
            None,
        )
    }

    /// Live public REST + continuous WS (no auth).
    pub fn live() -> Self {
        Self::with_source(RestSource::live_default(), None).with_ws_url(DEFAULT_WS_URL)
    }

    pub fn live_with_base(rest_base: impl Into<String>, book_depth: u32) -> Self {
        Self::with_source(
            RestSource::Live {
                rest_base: rest_base.into(),
                book_depth,
            },
            None,
        )
        .with_ws_url(DEFAULT_WS_URL)
    }

    fn with_source(source: RestSource, fixed_receive_ns: Option<i128>) -> Self {
        Self {
            rest: GrvtRestClient::new(source),
            venue_id: VenueId::from_str(VENUE_CODE),
            health: Arc::new(Mutex::new(VenueAdapterHealth::Unknown)),
            local_event_counter: Arc::new(AtomicU64::new(1)),
            generation: Arc::new(AtomicU64::new(0)),
            fixed_receive_ns,
            last_books: Arc::new(Mutex::new(HashMap::new())),
            last_cursors: Arc::new(Mutex::new(HashMap::new())),
            book_subs: Arc::new(Mutex::new(HashMap::new())),
            ws_url: None,
            force_reconnect: Arc::new(Notify::new()),
            ws_policy: WsReconnectPolicy::default(),
            role_sessions: Mutex::new(HashMap::new()),
            audit: Mutex::new(None),
        }
    }

    pub fn with_ws_url(mut self, url: impl Into<String>) -> Self {
        self.ws_url = Some(url.into());
        self
    }

    pub fn with_ws_policy(mut self, policy: WsReconnectPolicy) -> Self {
        self.ws_policy = policy;
        self
    }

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

    /// Adapter-local counter for diagnostics; does **not** enter DomainOrder.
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

    fn instrument_id(&self, native: &str) -> VenueInstrumentId {
        VenueInstrumentId::new(self.venue_id, native)
    }

    /// Build SnapshotMsg from a parsed full book.
    ///
    /// `ingest_seq` is left unassigned (`IngestSeq::ZERO`); only IngressCoordinator
    /// assigns global sequence after RawEventLog fsync.
    pub fn to_snapshot_msg(&self, book: &ParsedBook) -> SnapshotMsg {
        let _local = self.next_local_event_id();
        SnapshotMsg {
            instrument: self.instrument_id(&book.instrument),
            ingest_seq: IngestSeq::ZERO,
            cursor: book.cursor(),
            bids: book.bids.clone(),
            asks: book.asks.clone(),
            source_event_time_ns: book.source_event_time_ns,
            client_receive_time_ns: self.receive_ns(),
            schema_version: SCHEMA_V,
            transport: Default::default(),
        }
    }

    /// Build DeltaMsg from a parsed incremental update.
    ///
    /// `ingest_seq` is left unassigned (`IngestSeq::ZERO`); only IngressCoordinator
    /// assigns global sequence after RawEventLog fsync.
    pub fn to_delta_msg(&self, book: &ParsedBook) -> DeltaMsg {
        let _local = self.next_local_event_id();
        DeltaMsg {
            instrument: self.instrument_id(&book.instrument),
            ingest_seq: IngestSeq::ZERO,
            cursor: book.cursor(),
            bids: book.bids.clone(),
            asks: book.asks.clone(),
            source_event_time_ns: book.source_event_time_ns,
            client_receive_time_ns: self.receive_ns(),
            schema_version: SCHEMA_V,
            transport: Default::default(),
        }
    }

    pub fn to_wire_msg(&self, book: &ParsedBook) -> BookWireMsg {
        match book.kind {
            Kind::Snapshot => BookWireMsg::Snapshot(self.to_snapshot_msg(book)),
            Kind::Delta => BookWireMsg::Delta(self.to_delta_msg(book)),
        }
    }

    /// Parse raw REST book JSON into SnapshotMsg (fail closed on schema).
    pub fn parse_snapshot_json(&self, raw: &str) -> AdapterResult<SnapshotMsg> {
        let book = parse::parse_book_rest_json(raw)?;
        if let Ok(mut map) = self.last_books.lock() {
            map.insert(book.instrument.clone(), book.clone());
        }
        Ok(self.to_snapshot_msg(&book))
    }

    /// Process a generation-tagged WS/fixture frame; drop if generation is stale.
    pub fn apply_tagged_book(&self, generation: GenEpoch, book: ParsedBook) -> Option<BookWireMsg> {
        let active = self.generation_epoch();
        if !sequence::accept_generation(active, generation) {
            tracing::debug!(
                active = active.0,
                msg_gen = generation.0,
                instrument = %book.instrument,
                "discarding stale-generation book after reconnect"
            );
            return None;
        }
        // Primary-path continuity (fixture/tests): prev_sequence + seq chain.
        if let Ok(mut cursors) = self.last_cursors.lock() {
            let tip = cursors.get(&book.instrument).cloned();
            match sequence::validate_prev_sequence(tip.as_ref(), book.prev_sequence) {
                Continuity::Continuous => {}
                Continuity::StaleOrDuplicate => return None,
                Continuity::Gap | Continuity::Inapplicable => {
                    tracing::warn!(
                        instrument = %book.instrument,
                        "GRVT prev_sequence mismatch on apply_tagged_book"
                    );
                    return None;
                }
            }
            if let Some(prev) = tip.as_ref() {
                match SeqPolicy::is_continuous(prev, &book.cursor()) {
                    Continuity::Continuous => {}
                    Continuity::StaleOrDuplicate => return None,
                    Continuity::Gap | Continuity::Inapplicable => return None,
                }
            }
            cursors.insert(book.instrument.clone(), book.cursor());
        }
        if let Ok(mut map) = self.last_books.lock() {
            map.insert(book.instrument.clone(), book.clone());
        }
        Some(self.to_wire_msg(&book))
    }

    /// Parse + apply a raw WS text frame under the active generation.
    pub fn apply_ws_text(
        &self,
        generation: GenEpoch,
        raw: &str,
    ) -> AdapterResult<Option<BookWireMsg>> {
        let Some(book) = ws::parse_ws_text_frame(raw)? else {
            return Ok(None);
        };
        Ok(self.apply_tagged_book(generation, book))
    }

    async fn publish_to_subs(&self, instrument: &str, msg: BookWireMsg) {
        let subs: Vec<BookMsgTx> = {
            let guard = self.book_subs.lock().unwrap_or_else(|e| e.into_inner());
            let active = self.generation_epoch();
            guard
                .get(instrument)
                .map(|list| {
                    list.iter()
                        .filter(|s| s.generation == active)
                        .map(|s| s.tx.clone())
                        .collect()
                })
                .unwrap_or_default()
        };
        for tx in subs {
            let _ = tx.send(msg.clone()).await;
        }
    }

    fn advance_all_subscriber_generation(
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

    fn advance_subscriber_generation(&self, instrument: &str, epoch: GenEpoch) {
        if let Ok(mut subs) = self.book_subs.lock() {
            if let Some(list) = subs.get_mut(instrument) {
                for s in list.iter_mut() {
                    s.generation = epoch;
                }
            }
        }
    }

    fn ensure_role_session(&self, role: ConnectionRole, instrument: &str) {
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
            if inst.insert(instrument.to_string()) {
                drop(inst);
                session.instruments_changed.notify_waiters();
            }
            return;
        }

        let instruments = Arc::new(Mutex::new(HashSet::from([instrument.to_string()])));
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
        // Primary reuses adapter-level maps (REST/fixture path); Shadow is fully isolated.
        let (last_books, last_cursors, role_health) = if role == ConnectionRole::Primary {
            (
                Arc::clone(&self.last_books),
                Arc::clone(&self.last_cursors),
                Arc::clone(&self.health),
            )
        } else {
            (
                Arc::new(Mutex::new(HashMap::new())),
                Arc::new(Mutex::new(HashMap::new())),
                Arc::new(Mutex::new(VenueAdapterHealth::Unknown)),
            )
        };
        let connection_id = format!("{VENUE_CODE}-{:?}-{}", role, key);

        let policy = self.ws_policy.clone();
        let last_books_for_book = Arc::clone(&last_books);
        let last_cursors_for_book = Arc::clone(&last_cursors);
        let last_cursors_for_adv = Arc::clone(&last_cursors);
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

            {
                let mut cursors = last_cursors_for_book
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                let tip = cursors.get(&book.instrument).cloned();
                // V8: fail closed when prev_sequence_number is present and inconsistent.
                match sequence::validate_prev_sequence(tip.as_ref(), book.prev_sequence) {
                    Continuity::Continuous => {}
                    Continuity::StaleOrDuplicate => return BookAction::Drop,
                    Continuity::Gap | Continuity::Inapplicable => {
                        tracing::warn!(
                            instrument = %book.instrument,
                            prev_sequence = ?book.prev_sequence,
                            tip = ?tip,
                            "GRVT prev_sequence_number mismatch → rebuild session"
                        );
                        return BookAction::SequenceGap;
                    }
                }
                if let Some(prev) = tip.as_ref() {
                    match SeqPolicy::is_continuous(prev, &book.cursor()) {
                        Continuity::Continuous => {}
                        Continuity::StaleOrDuplicate => return BookAction::Drop,
                        Continuity::Gap | Continuity::Inapplicable => {
                            tracing::warn!(
                                instrument = %book.instrument,
                                "GRVT sequence gap → rebuild session"
                            );
                            return BookAction::SequenceGap;
                        }
                    }
                }
                cursors.insert(book.instrument.clone(), book.cursor());
            }

            if let Ok(mut map) = last_books_for_book.lock() {
                map.insert(book.instrument.clone(), book.clone());
            }
            let _local = local_event_counter.fetch_add(1, Ordering::SeqCst);
            let receive_ns = fixed_receive_ns.unwrap_or_else(|| {
                Utc::now()
                    .timestamp_nanos_opt()
                    .map(|n| n as i128)
                    .unwrap_or(0)
            });
            let wire = match book.kind {
                Kind::Snapshot => BookWireMsg::Snapshot(SnapshotMsg {
                    instrument: VenueInstrumentId::new(venue_id, book.instrument.clone()),
                    ingest_seq: IngestSeq::ZERO,
                    cursor: book.cursor(),
                    bids: book.bids.clone(),
                    asks: book.asks.clone(),
                    source_event_time_ns: book.source_event_time_ns,
                    client_receive_time_ns: receive_ns,
                    schema_version: SCHEMA_V,
                    transport: transport.clone(),
                }),
                Kind::Delta => BookWireMsg::Delta(DeltaMsg {
                    instrument: VenueInstrumentId::new(venue_id, book.instrument.clone()),
                    ingest_seq: IngestSeq::ZERO,
                    cursor: book.cursor(),
                    bids: book.bids.clone(),
                    asks: book.asks.clone(),
                    source_event_time_ns: book.source_event_time_ns,
                    client_receive_time_ns: receive_ns,
                    schema_version: SCHEMA_V,
                    transport,
                }),
            };
            let subs: Vec<BookMsgTx> = {
                let guard = book_subs_for_loop.lock().unwrap_or_else(|e| e.into_inner());
                guard
                    .get(&book.instrument)
                    .map(|list| {
                        list.iter()
                            .filter(|s| s.generation == active)
                            .map(|s| s.tx.clone())
                            .collect()
                    })
                    .unwrap_or_default()
            };
            let action = try_publish_to_all(&subs, &wire);
            if action != BookAction::Publish {
                Self::set_role_health(health_for_book.as_ref(), VenueAdapterHealth::Connecting);
                return action;
            }
            Self::set_role_health(health_for_book.as_ref(), VenueAdapterHealth::Connected);
            BookAction::Publish
        });

        let on_generation_advanced: Arc<dyn Fn(GenEpoch) + Send + Sync> = Arc::new(move |epoch| {
            // Clear only this role's continuity map (Primary and Shadow never share tips).
            Self::advance_all_subscriber_generation(book_subs_for_adv.as_ref(), epoch);
            if let Ok(mut cursors) = last_cursors_for_adv.lock() {
                cursors.clear();
            }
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
                last_cursors,
                health: role_health,
                handle,
                connection_id,
            },
        );
    }

    fn register_sub(
        book_subs: &Mutex<HashMap<String, Vec<BookSubscription>>>,
        generation: &AtomicU64,
        instrument: &str,
        tx: BookMsgTx,
    ) {
        let gen = GenEpoch(generation.load(Ordering::SeqCst));
        let mut subs = book_subs.lock().unwrap_or_else(|e| e.into_inner());
        subs.entry(instrument.to_string())
            .or_default()
            .push(BookSubscription {
                generation: gen,
                tx,
            });
    }

    fn parse_decimal_or_one(s: Option<&str>) -> Decimal {
        s.and_then(|v| Decimal::from_str(v).ok())
            .filter(|d| *d > Decimal::ZERO)
            .unwrap_or(Decimal::ONE)
    }
}

impl Drop for GrvtAdapter {
    fn drop(&mut self) {
        if let Ok(mut sessions) = self.role_sessions.lock() {
            for (_, s) in sessions.drain() {
                s.handle.abort();
            }
        }
    }
}

#[async_trait]
impl MarketDataAdapter for GrvtAdapter {
    async fn discover_instruments(&self) -> AdapterResult<Vec<VenueInstrumentMeta>> {
        self.set_health(VenueAdapterHealth::Connecting);
        let meta = self.rest.fetch_instruments().await?;
        let mut out = Vec::new();
        for entry in meta.result {
            // Perpetuals only.
            let kind = entry.kind.as_deref().unwrap_or("");
            if !kind.is_empty() && !kind.eq_ignore_ascii_case("PERPETUAL") {
                continue;
            }
            // Prefer ORDERBOOK venue; skip RFQ-only.
            if !entry.venues.is_empty()
                && !entry
                    .venues
                    .iter()
                    .any(|v| v.eq_ignore_ascii_case("ORDERBOOK"))
            {
                continue;
            }
            let tick = Self::parse_decimal_or_one(entry.tick_size.as_deref());
            let lot = Self::parse_decimal_or_one(entry.min_size.as_deref());
            out.push(VenueInstrumentMeta {
                id: self.instrument_id(&entry.instrument),
                base: entry.base,
                quote: entry.quote,
                contract_multiplier: Decimal::ONE,
                tick_size: tick,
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
        let book = self.rest.fetch_order_book(&id.native_symbol).await?;
        if book.instrument != id.native_symbol {
            return Err(AdapterError::Schema(format!(
                "book instrument {:?} != requested {:?}",
                book.instrument, id.native_symbol
            )));
        }
        if let Ok(mut map) = self.last_books.lock() {
            map.insert(book.instrument.clone(), book.clone());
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

        self.ensure_role_session(ConnectionRole::Primary, &id.native_symbol);

        // Fixture / cold path: push REST snapshot (seq=0) immediately.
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
                        instrument = %id.native_symbol,
                        "GRVT cold REST snapshot failed; relying on continuous WS"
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
            .filter_map(|b| b.source_event_time_ns)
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
        if let Ok(mut cursors) = self.last_cursors.lock() {
            cursors.remove(&id.native_symbol);
        }

        self.advance_subscriber_generation(&id.native_symbol, epoch);
        self.force_reconnect.notify_waiters();

        let snap = self.fetch_snapshot(id).await?;
        self.publish_to_subs(&id.native_symbol, BookWireMsg::Snapshot(snap))
            .await;
        self.set_health(VenueAdapterHealth::Connected);
        Ok(())
    }

    fn capabilities(&self) -> VenueCapabilities {
        VenueCapabilities {
            venue_code: VENUE_CODE.into(),
            sequence_mode: SequenceMode::Single,
            has_source_event_time: true,
            supports_snapshot_fetch: true,
            supports_deltas: true,
            no_message_stale_ms: 250,
            max_source_age_ms: 250,
            max_buffer_msgs: 10_000,
        }
    }

    fn sequence_mode(&self) -> SequenceMode {
        GRVT_SEQUENCE_MODE
    }
}

const _: fn() = || {
    let _ = SeqPolicy::is_continuous;
};

/// Shared handle type for supervised tasks.
pub type SharedGrvtAdapter = Arc<GrvtAdapter>;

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
        let adapter = GrvtAdapter::fixture(HashMap::new(), None);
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
                last_cursors: Arc::new(Mutex::new(HashMap::new())),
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
