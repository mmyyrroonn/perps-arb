//! Extended (direct API) public L2 market-data adapter.
//!
//! - Sequence: **Single** — WS `seq=1` first SNAPSHOT; subsequent +1; gap → rebuild.
//! - REST: `GET .../info/markets/{market}/orderbook` + `info/markets` (discovery)
//! - WS: `.../stream.../v1/orderbooks/{market}` SNAPSHOT/DELTA
//! - REST has **no** source ts → `source_event_time_ns = None` (non-strict books).
//! - WS `ts` ms → `source_event_time_ns`.
//! - Prices/sizes parsed as `Decimal` strings (never `f64`).
//! - Direct route builder fee = 0 (fee path in config; not in this adapter).
//! - No private keys, no order endpoints, no auth.
//!
//! Optional feature `live-net` enables a public smoke test (default off).

pub mod parse;
pub mod rest;
pub mod sequence;
pub mod ws;

pub use parse::{
    base_from_asset_name, parse_markets_json, parse_orderbook_rest_json, parse_ws_orderbook_json,
    BookMsgKind, ParsedOrderBook, EXTENDED_SCHEMA_VERSION,
};
pub use rest::{orderbook_path, DEFAULT_REST_BASE};
pub use sequence::{
    accept_generation, cursor_from_seq, BookGenerationEpoch, ExtendedSequencePolicy,
    EXTENDED_SEQUENCE_MODE, FIRST_WS_SNAPSHOT_SEQ, REST_BOOTSTRAP_CURSOR,
};
pub use ws::{
    filter_stale_generation, orderbook_stream_url, parse_ws_text_frame, subscribe_book_msg,
    GenerationTaggedBook,
};

use async_trait::async_trait;
use chrono::Utc;
use core_domain::{IngestSeq, VenueId};
use rust_decimal::Decimal;
use std::collections::HashMap;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use venue_api::{
    AdapterError, AdapterResult, BookMsgTx, BookWireMsg, ClockHint, DeltaMsg, MarketDataAdapter,
    SequenceContinuity, SequenceMode, SnapshotMsg, StatusTx, VenueAdapterHealth, VenueCapabilities,
    VenueInstrumentId, VenueInstrumentMeta,
};

use crate::parse::{
    BookMsgKind as Kind, ParsedOrderBook as ParsedBook, EXTENDED_SCHEMA_VERSION as SCHEMA_V,
};
use crate::rest::{ExtendedRestClient, RestSource};
use crate::sequence::{BookGenerationEpoch as GenEpoch, ExtendedSequencePolicy as SeqPolicy};

/// Canonical venue code matching `config/venues/extended_direct.toml`.
pub const VENUE_CODE: &str = "extended_direct";

/// Default public WS stream base.
pub const DEFAULT_WS_URL: &str = ws::DEFAULT_WS_URL;

/// Extended public market-data adapter (fixture or live REST source).
pub struct ExtendedAdapter {
    rest: ExtendedRestClient,
    venue_id: VenueId,
    health: Mutex<VenueAdapterHealth>,
    /// Local adapter event counter only (never a global DomainOrder ingest_seq).
    local_event_counter: AtomicU64,
    /// Active book generation epoch; bumped on reconnect_and_rebuild.
    generation: AtomicU64,
    fixed_receive_ns: Option<i128>,
    /// Last parsed book per market.
    last_books: Mutex<HashMap<String, ParsedBook>>,
    book_subs: Mutex<HashMap<String, Vec<BookSubscription>>>,
}

struct BookSubscription {
    generation: GenEpoch,
    tx: BookMsgTx,
}

impl ExtendedAdapter {
    /// Offline fixture mode (unit / recovery tests).
    pub fn fixture(books: HashMap<String, String>, markets_json: Option<String>) -> Self {
        Self::with_source(
            RestSource::Fixture {
                books,
                markets_json,
            },
            None,
        )
    }

    /// Live public REST (no auth). Prefer enabling only behind `live-net` at call sites.
    pub fn live() -> Self {
        Self::with_source(RestSource::live_default(), None)
    }

    pub fn live_with_base(rest_base: impl Into<String>) -> Self {
        Self::with_source(
            RestSource::Live {
                rest_base: rest_base.into(),
            },
            None,
        )
    }

    fn with_source(source: RestSource, fixed_receive_ns: Option<i128>) -> Self {
        Self {
            rest: ExtendedRestClient::new(source),
            venue_id: VenueId::from_str(VENUE_CODE),
            health: Mutex::new(VenueAdapterHealth::Unknown),
            local_event_counter: AtomicU64::new(1),
            generation: AtomicU64::new(0),
            fixed_receive_ns,
            last_books: Mutex::new(HashMap::new()),
            book_subs: Mutex::new(HashMap::new()),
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
        GenEpoch(self.generation.load(Ordering::SeqCst))
    }

    pub fn sequence_policy() -> SeqPolicy {
        SeqPolicy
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

    fn set_health(&self, h: VenueAdapterHealth) {
        if let Ok(mut g) = self.health.lock() {
            *g = h;
        }
    }

    fn instrument_id(&self, market: &str) -> VenueInstrumentId {
        VenueInstrumentId::new(self.venue_id, market)
    }

    /// Build SnapshotMsg from a parsed full book.
    ///
    /// `ingest_seq` is left unassigned (`IngestSeq::ZERO`); only IngressCoordinator
    /// assigns global sequence after RawEventLog fsync.
    pub fn to_snapshot_msg(&self, book: &ParsedBook) -> SnapshotMsg {
        let _local = self.next_local_event_id();
        SnapshotMsg {
            instrument: self.instrument_id(&book.market),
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
            instrument: self.instrument_id(&book.market),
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
        let book = parse::parse_orderbook_rest_json(raw)?;
        if let Ok(mut map) = self.last_books.lock() {
            map.insert(book.market.clone(), book.clone());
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
                market = %book.market,
                "discarding stale-generation book after reconnect"
            );
            return None;
        }
        if let Ok(mut map) = self.last_books.lock() {
            map.insert(book.market.clone(), book.clone());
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

    async fn publish_to_subs(&self, market: &str, msg: BookWireMsg) {
        let subs: Vec<BookMsgTx> = {
            let guard = self.book_subs.lock().unwrap_or_else(|e| e.into_inner());
            let active = self.generation_epoch();
            guard
                .get(market)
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

    fn parse_decimal_or_one(s: Option<&str>) -> Decimal {
        s.and_then(|v| Decimal::from_str(v).ok())
            .filter(|d| *d > Decimal::ZERO)
            .unwrap_or(Decimal::ONE)
    }
}

#[async_trait]
impl MarketDataAdapter for ExtendedAdapter {
    async fn discover_instruments(&self) -> AdapterResult<Vec<VenueInstrumentMeta>> {
        self.set_health(VenueAdapterHealth::Connecting);
        let meta = self.rest.fetch_markets().await?;
        let mut out = Vec::new();
        for entry in meta.data {
            // Perpetuals only.
            let kind = entry.market_type.as_deref().unwrap_or("PERPETUAL");
            if !kind.eq_ignore_ascii_case("PERPETUAL") {
                continue;
            }
            // Skip RFQ-only (orderbook is indicative).
            if entry.is_rfq == Some(true) {
                continue;
            }
            // Active / ACTIVE status.
            if entry.active == Some(false) {
                continue;
            }
            if let Some(ref st) = entry.status {
                if st.eq_ignore_ascii_case("DELISTED")
                    || st.eq_ignore_ascii_case("DISABLED")
                    || st.eq_ignore_ascii_case("PRELISTED")
                {
                    continue;
                }
            }

            let cfg = entry.trading_config.as_ref();
            let tick = Self::parse_decimal_or_one(cfg.and_then(|c| c.min_price_change.as_deref()));
            let lot = Self::parse_decimal_or_one(
                cfg.and_then(|c| c.min_order_size_change.as_deref())
                    .or_else(|| cfg.and_then(|c| c.min_order_size.as_deref())),
            );
            let asset = entry.asset_name.as_deref().unwrap_or(&entry.name);
            let base = base_from_asset_name(asset);
            let quote = entry
                .collateral_asset_name
                .clone()
                .unwrap_or_else(|| "USD".into());

            out.push(VenueInstrumentMeta {
                id: self.instrument_id(&entry.name),
                base,
                quote,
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
        if book.market != id.native_symbol {
            return Err(AdapterError::Schema(format!(
                "book market {:?} != requested {:?}",
                book.market, id.native_symbol
            )));
        }
        if let Ok(mut map) = self.last_books.lock() {
            map.insert(book.market.clone(), book.clone());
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

        // Fixture / cold path: push REST snapshot immediately (non-strict if no ts).
        match self.fetch_snapshot(id).await {
            Ok(snap) => {
                if sequence::accept_generation(self.generation_epoch(), gen) {
                    let _ = tx.send(BookWireMsg::Snapshot(snap)).await;
                }
                Ok(())
            }
            Err(e) => {
                self.set_health(VenueAdapterHealth::Failed);
                Err(e)
            }
        }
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

        // Advance existing subscribe_book channels to the new generation.
        {
            let mut subs = self.book_subs.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(list) = subs.get_mut(&id.native_symbol) {
                for s in list.iter_mut() {
                    s.generation = epoch;
                }
            }
        }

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
            // WS carries ts; REST does not → per-message optional; missing → non-strict.
            has_source_event_time: true,
            supports_snapshot_fetch: true,
            supports_deltas: true,
            no_message_stale_ms: 250,
            max_source_age_ms: 250,
            max_buffer_msgs: 10_000,
        }
    }

    fn sequence_mode(&self) -> SequenceMode {
        EXTENDED_SEQUENCE_MODE
    }
}

const _: fn() = || {
    let _ = SeqPolicy::is_continuous;
};

/// Shared handle type for supervised tasks.
pub type SharedExtendedAdapter = Arc<ExtendedAdapter>;
