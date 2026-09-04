//! Primary/Shadow matching hub, shadow drains, and HL REST audit.
//! Extracted verbatim from the former monolithic public_path.rs (T7).

use super::*;

// ---------------------------------------------------------------------------
// Primary / Shadow matching hub
// ---------------------------------------------------------------------------

/// Last Primary (source_event_time_ns, book_hash) keyed venue → instrument.
/// Nested so per-frame updates and REST lookups borrow `&str` keys (the flat
/// `"venue|instrument"` form allocated a formatted String per Primary frame).
pub(super) type LastPrimaryMap = HashMap<String, HashMap<String, (Option<i128>, [u8; 32])>>;

/// Shared primary/shadow matcher + audit sink for the live public path.
#[derive(Clone)]
pub struct ShadowMatchHub {
    matcher: Arc<Mutex<ShadowMatcher>>,
    audit: Arc<AuditProducer>,
    start: Instant,
    /// Last Primary book identity/hash per venue|instrument (for REST audit align).
    last_primary: Arc<Mutex<LastPrimaryMap>>,
    /// Edge-triggered Section-4 shadow/freshness decisions → ingress task.
    trust_tx: Option<SemanticTrustSender>,
    trust_state: Arc<Mutex<TrustEmitState>>,
    freshness: Arc<Mutex<FreshnessSupervisor>>,
    dispatch_tasks: FreshnessDispatchTasks,
    fatal: Arc<PublicFatalState>,
}

impl ShadowMatchHub {
    pub(crate) fn new(
        audit: Arc<AuditProducer>,
        start: Instant,
        trust_tx: Option<SemanticTrustSender>,
        trust_state: Arc<Mutex<TrustEmitState>>,
        freshness: Arc<Mutex<FreshnessSupervisor>>,
        dispatch_tasks: FreshnessDispatchTasks,
        fatal: Arc<PublicFatalState>,
    ) -> Self {
        Self {
            matcher: Arc::new(Mutex::new(ShadowMatcher::new())),
            audit,
            start,
            last_primary: Arc::new(Mutex::new(HashMap::new())),
            trust_tx,
            trust_state,
            freshness,
            dispatch_tasks,
            fatal,
        }
    }

    pub fn mono_ns(&self) -> u128 {
        self.start.elapsed().as_nanos()
    }

    fn wall_ns() -> i128 {
        chrono::Utc::now()
            .timestamp_nanos_opt()
            .map(|n| n as i128)
            .unwrap_or(0)
    }

    /// Observe a book wire message for matching; enqueue durable shadow match rows.
    pub fn observe_wire(
        &self,
        venue_code: &str,
        canonical_ticker: &str,
        role: ConnectionRole,
        msg: &BookWireMsg,
    ) {
        let (source_event_time_ns, generation, cursor, bids, asks) = match msg {
            BookWireMsg::Snapshot(s) => (
                s.source_event_time_ns,
                s.transport.generation.unwrap_or(0),
                Some(cursor_token(&s.cursor)),
                s.bids.as_slice(),
                s.asks.as_slice(),
            ),
            BookWireMsg::Delta(d) => (
                d.source_event_time_ns,
                d.transport.generation.unwrap_or(0),
                Some(cursor_token(&d.cursor)),
                d.bids.as_slice(),
                d.asks.as_slice(),
            ),
        };
        if let Some(tx) = self.trust_tx.as_ref() {
            let decisions = match self.freshness.lock() {
                Ok(mut supervisor) => supervisor.observe_usable_frame_at(
                    venue_code,
                    canonical_ticker,
                    role,
                    generation,
                    "canonical_book_wire",
                    tokio::time::Instant::now(),
                ),
                Err(poisoned) => poisoned.into_inner().observe_usable_frame_at(
                    venue_code,
                    canonical_ticker,
                    role,
                    generation,
                    "canonical_book_wire",
                    tokio::time::Instant::now(),
                ),
            };
            for decision in decisions {
                dispatch_freshness_transition(
                    &self.dispatch_tasks,
                    Arc::clone(&self.freshness),
                    tx.clone(),
                    Arc::clone(&self.fatal),
                    decision,
                );
            }
        }
        let book_hash = canonical_book_hash(bids, asks);
        if role == ConnectionRole::Primary {
            if let Ok(mut g) = self.last_primary.lock() {
                let value = (source_event_time_ns, book_hash);
                // Steady state updates in place with borrowed keys; owned
                // Strings are only allocated the first time a venue or
                // instrument is seen.
                match g.get_mut(venue_code) {
                    Some(per_venue) => match per_venue.get_mut(canonical_ticker) {
                        Some(slot) => *slot = value,
                        None => {
                            per_venue.insert(canonical_ticker.to_string(), value);
                        }
                    },
                    None => {
                        g.entry(venue_code.to_string())
                            .or_default()
                            .insert(canonical_ticker.to_string(), value);
                    }
                }
            }
        }
        let obs = ShadowObservation {
            venue_code: venue_code.into(),
            instrument: canonical_ticker.into(),
            role,
            generation,
            source_event_time_ns,
            book_hash,
            cursor,
            mono_ns: self.mono_ns(),
        };
        let outcomes = match self.matcher.lock() {
            Ok(mut m) => m.observe(obs),
            Err(e) => e.into_inner().observe(obs),
        };
        self.emit_outcomes(outcomes);
    }

    /// Periodic expiry sweep (PrimaryOnly / ShadowOnly).
    pub fn expire_now(&self) {
        let mono = self.mono_ns();
        let outcomes = match self.matcher.lock() {
            Ok(mut m) => m.expire_before(mono),
            Err(e) => e.into_inner().expire_before(mono),
        };
        self.emit_outcomes(outcomes);
    }

    /// Last Primary (source_event_time_ns, hash) for REST alignment, if any.
    pub fn last_primary_for(
        &self,
        venue_code: &str,
        instrument: &str,
    ) -> Option<(Option<i128>, [u8; 32])> {
        self.last_primary
            .lock()
            .ok()
            .and_then(|g| g.get(venue_code)?.get(instrument).copied())
    }

    fn record_hl_rest_sample(
        &self,
        native_coin: &str,
        canonical_ticker: &str,
        book: &adapter_hyperliquid::parse::ParsedL2Book,
    ) -> adapter_hyperliquid::rest::RestWsCompareKind {
        use adapter_hyperliquid::rest::{compare_rest_ws_books, RestWsCompareKind};

        let rest_hash = canonical_book_hash(&book.bids, &book.asks);
        let rest_t = Some(book.source_event_time_ns);
        let ws_primary = self.last_primary_for(adapter_hyperliquid::VENUE_CODE, canonical_ticker);
        let (ws_t, ws_hash) = ws_primary.unwrap_or((None, [0u8; 32]));
        let kind = if ws_primary.is_some() {
            compare_rest_ws_books(rest_t, ws_t, rest_hash, ws_hash)
        } else {
            RestWsCompareKind::NotComparable
        };
        debug_assert!(
            kind != RestWsCompareKind::Matched || (rest_t == ws_t && rest_hash == ws_hash)
        );
        tracing::debug!(
            coin = %native_coin,
            canonical = %canonical_ticker,
            kind = kind.as_str(),
            rest_t = ?rest_t,
            ws_t = ?ws_t,
            "HL REST vs WS audit compare"
        );
        let wall = chrono::Utc::now()
            .timestamp_nanos_opt()
            .map(|n| n as i128)
            .unwrap_or(0);
        let mono = self.mono_ns();
        let row = ShadowMatchRow {
            venue_code: adapter_hyperliquid::VENUE_CODE.into(),
            instrument: canonical_ticker.into(),
            primary_generation: 0,
            shadow_generation: 0,
            match_kind: kind.as_audit_str().into(),
            primary_hash: Some(rest_hash),
            shadow_hash: ws_primary.map(|(_, hash)| hash),
            primary_cursor: Some("rest:l2Book".into()),
            shadow_cursor: Some("ws:primary".into()),
            window_start_mono_ns: Some(mono),
            window_end_mono_ns: Some(mono),
            semantic_ingest_seq: None,
            recorded_wall_utc_ns: wall,
            recorded_mono_ns: mono,
        };
        let _ = self.enqueue_shadow_audit(row);
        kind
    }

    pub(super) fn enqueue_shadow_audit(&self, row: ShadowMatchRow) -> bool {
        match self.audit.try_enqueue_shadow_match(row) {
            Ok(()) => true,
            Err(error) => {
                if let Some(trust_tx) = self.trust_tx.as_ref() {
                    handle_audit_enqueue_error(
                        error,
                        &self.trust_state,
                        trust_tx,
                        &self.fatal,
                        "shadow audit row",
                    );
                } else {
                    self.fatal.fail(format!(
                        "shadow audit enqueue failed without semantic trust channel: {error:?}"
                    ));
                }
                false
            }
        }
    }

    fn emit_outcomes(&self, outcomes: Vec<MatchOutcome>) {
        for outcome in outcomes {
            let decision =
                match lock_trust_state(&self.trust_state, &self.fatal, "mapping shadow evidence") {
                    Ok(mut state) => state.map_shadow(&outcome),
                    Err(_) => return,
                };
            let Some(decision) = decision else {
                continue;
            };
            let Some(tx) = self.trust_tx.as_ref() else {
                self.fatal
                    .fail("authoritative shadow outcome has no semantic trust channel");
                return;
            };
            let row = ShadowMatchRow {
                venue_code: outcome.venue_code,
                instrument: outcome.instrument,
                primary_generation: outcome.primary_generation,
                shadow_generation: outcome.shadow_generation,
                match_kind: outcome.match_kind.as_audit_str().into(),
                primary_hash: outcome.primary_hash,
                shadow_hash: outcome.shadow_hash,
                primary_cursor: outcome.primary_cursor,
                shadow_cursor: outcome.shadow_cursor,
                window_start_mono_ns: outcome.window_start_mono_ns,
                window_end_mono_ns: outcome.window_end_mono_ns,
                semantic_ingest_seq: None,
                recorded_wall_utc_ns: Self::wall_ns(),
                recorded_mono_ns: self.mono_ns(),
            };
            self.dispatch_tasks.dispatch_shadow_audit(
                self.clone(),
                tx.clone(),
                Arc::clone(&self.fatal),
                decision,
                row,
            );
        }
    }
}
/// Spawn a drain task for Shadow books (comparison/audit only — never production actors).
pub(super) fn spawn_shadow_drain(
    venue_code: String,
    native_symbol: String,
    canonical_ticker: String,
    mut rx: mpsc::Receiver<BookWireMsg>,
    shadow_hub: Option<ShadowMatchHub>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            let actual_native = match &msg {
                BookWireMsg::Snapshot(s) => s.instrument.native_symbol.as_str(),
                BookWireMsg::Delta(d) => d.instrument.native_symbol.as_str(),
            };
            if actual_native != native_symbol {
                warn!(
                    venue = %venue_code,
                    symbol = %actual_native,
                    expected = %native_symbol,
                    "misrouted shadow book alias; semantic update dropped"
                );
                continue;
            }
            // Shadow is required for readiness/comparison; do not feed BookActors.
            if let Some(hub) = shadow_hub.as_ref() {
                hub.observe_wire(&venue_code, &canonical_ticker, ConnectionRole::Shadow, &msg);
            }
            tracing::trace!(
                venue = %venue_code,
                symbol = %native_symbol,
                kind = ?match &msg {
                    BookWireMsg::Snapshot(_) => "snapshot",
                    BookWireMsg::Delta(_) => "delta",
                },
                "shadow book frame (audit/compare only)"
            );
        }
    })
}

/// Periodic PrimaryOnly/ShadowOnly expiry for the shared matcher.
pub(super) fn spawn_shadow_expiry(hub: ShadowMatchHub) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        loop {
            tick.tick().await;
            hub.expire_now();
        }
    })
}

async fn run_hl_rest_audit_sample(
    hub: &ShadowMatchHub,
    client: &adapter_hyperliquid::rest::HlRestClient,
    aliases: &Mutex<CanonicalInstrumentAliases>,
    coin: &str,
) -> Option<adapter_hyperliquid::rest::RestWsCompareKind> {
    let canonical_ticker = match aliases.lock() {
        Ok(registry) => match registry.canonical_ticker(adapter_hyperliquid::VENUE_CODE, coin) {
            Some(ticker) => ticker.to_string(),
            None => {
                warn!(
                    coin = %coin,
                    "HL REST audit skipped unknown or ambiguous native alias"
                );
                return None;
            }
        },
        Err(_) => {
            warn!(coin = %coin, "HL REST audit skipped poisoned alias registry");
            return None;
        }
    };
    match client.fetch_l2_book(coin).await {
        Ok(book) => Some(hub.record_hl_rest_sample(coin, &canonical_ticker, &book)),
        Err(error) => {
            tracing::debug!(coin = %coin, error = %error, "HL REST audit sample failed");
            None
        }
    }
}
/// Hyperliquid REST audit: six tickers, aggregate 1 l2Book sample/sec, weight ≤720/min.
pub(super) fn spawn_hl_rest_audit(
    hub: ShadowMatchHub,
    source: adapter_hyperliquid::rest::RestSource,
    aliases: Arc<Mutex<CanonicalInstrumentAliases>>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        use adapter_hyperliquid::rest::{HlRestClient, RestAuditScheduler};

        let client = HlRestClient::new(source);
        let mut sched = RestAuditScheduler::six_ticker_default();
        if !sched.respects_rate_budget() {
            warn!(
                weight_per_min = sched.weight_per_minute(),
                "HL REST audit scheduler exceeds weight budget; not starting"
            );
            return;
        }
        info!(
            coins = sched.coins().len(),
            weight_per_min = sched.weight_per_minute(),
            headroom_ratio = sched.headroom_ratio(),
            "HL REST audit scheduler started"
        );
        let mut tick = tokio::time::interval(sched.sample_interval());
        loop {
            tick.tick().await;
            let coin = sched.next_coin().to_string();
            let _ = run_hl_rest_audit_sample(&hub, &client, aliases.as_ref(), &coin).await;
        }
    })
}
#[cfg(test)]
mod tests {
    use super::*;
    use adapter_hyperliquid::rest::{HlRestClient, RestSource, RestWsCompareKind};
    use core_domain::{BookSideLevel, IngestSeq, VenueId};
    use market_data::{AuditChannelMessage, AuditConsumer};
    use rust_decimal_macros::dec;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use venue_api::{BookTransportMeta, SnapshotMsg};

    const SOURCE_EVENT_TIME_NS: i128 = 1_720_870_000_123_000_000;
    const HL_BOOK_JSON: &str =
        include_str!("../../../../crates/adapter-hyperliquid/tests/fixtures/l2book_xyz_nvda.json");

    fn hl_primary_book() -> BookWireMsg {
        BookWireMsg::Snapshot(SnapshotMsg {
            instrument: VenueInstrumentId::new(VenueId::from_str("hyperliquid_xyz"), "xyz:NVDA"),
            ingest_seq: IngestSeq::ZERO,
            cursor: SequenceCursor::Single { current: 1 },
            bids: vec![BookSideLevel {
                unit_price_usd: dec!(100),
                canonical_qty: dec!(5),
            }],
            asks: vec![BookSideLevel {
                unit_price_usd: dec!(101),
                canonical_qty: dec!(5),
            }],
            source_event_time_ns: Some(SOURCE_EVENT_TIME_NS),
            client_receive_time_ns: SOURCE_EVENT_TIME_NS,
            schema_version: 1,
            transport: BookTransportMeta {
                generation: Some(7),
                ..Default::default()
            },
        })
    }

    fn test_hub() -> (ShadowMatchHub, AuditConsumer) {
        let (producer, consumer) = AuditProducer::bounded(4);
        let hub = ShadowMatchHub::new(
            Arc::new(producer),
            Instant::now(),
            None,
            Arc::new(Mutex::new(TrustEmitState::default())),
            Arc::new(Mutex::new(FreshnessSupervisor::new(
                FreshnessConfig::default(),
            ))),
            FreshnessDispatchTasks::default(),
            Arc::new(PublicFatalState::default()),
        );
        (hub, consumer)
    }

    fn fixture_client() -> HlRestClient {
        HlRestClient::new(RestSource::Fixture {
            books: HashMap::from([("xyz:NVDA".into(), HL_BOOK_JSON.into())]),
            meta_json: None,
        })
    }

    #[tokio::test]
    async fn hl_rest_sample_uses_canonical_key_and_enqueues_conflict() {
        let (hub, consumer) = test_hub();
        hub.observe_wire(
            adapter_hyperliquid::VENUE_CODE,
            "NVDA",
            ConnectionRole::Primary,
            &hl_primary_book(),
        );
        let aliases = Mutex::new(CanonicalInstrumentAliases::default());
        aliases
            .lock()
            .expect("lock aliases")
            .register(adapter_hyperliquid::VENUE_CODE, "NVDA", "xyz:NVDA")
            .expect("register Hyperliquid alias");

        let kind = run_hl_rest_audit_sample(&hub, &fixture_client(), &aliases, "xyz:NVDA").await;
        assert_eq!(kind, Some(RestWsCompareKind::HashConflict));

        let message = consumer.try_recv().expect("REST audit row enqueued");
        let AuditChannelMessage::ShadowMatch(row) = message else {
            panic!("expected shadow match row, got {message:?}");
        };
        assert_eq!(row.venue_code, adapter_hyperliquid::VENUE_CODE);
        assert_eq!(row.instrument, "NVDA");
        assert_eq!(row.match_kind, "Conflict");
        let rest_hash = row.primary_hash.expect("REST hash");
        let ws_hash = row.shadow_hash.expect("WS primary hash");
        assert_ne!(rest_hash, ws_hash);
        assert_eq!(row.primary_cursor.as_deref(), Some("rest:l2Book"));
        assert_eq!(row.shadow_cursor.as_deref(), Some("ws:primary"));
    }

    #[tokio::test]
    async fn unknown_hl_rest_alias_skips_fetch_and_audit_row() {
        let (hub, consumer) = test_hub();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fetch probe");
        let address = listener.local_addr().expect("fetch probe address");
        let fetched = Arc::new(AtomicBool::new(false));
        let fetched_server = Arc::clone(&fetched);
        let server = tokio::spawn(async move {
            let accepted =
                tokio::time::timeout(Duration::from_millis(100), listener.accept()).await;
            let Ok(Ok((mut socket, _))) = accepted else {
                return;
            };
            fetched_server.store(true, Ordering::SeqCst);
            let mut request = [0; 1024];
            let _ = socket.read(&mut request).await;
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                HL_BOOK_JSON.len(),
                HL_BOOK_JSON
            );
            socket
                .write_all(response.as_bytes())
                .await
                .expect("write fetch probe response");
        });
        let client = HlRestClient::new(RestSource::Live {
            info_url: format!("http://{address}/info"),
            dex: adapter_hyperliquid::rest::DEFAULT_HIP3_DEX.into(),
        });
        let aliases = Mutex::new(CanonicalInstrumentAliases::default());

        let kind = run_hl_rest_audit_sample(&hub, &client, &aliases, "xyz:NVDA").await;
        assert_eq!(kind, None);
        server.await.expect("fetch probe task");
        assert!(
            !fetched.load(Ordering::SeqCst),
            "unknown alias must not fetch"
        );
        assert!(matches!(
            consumer.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        ));
    }

    #[test]
    fn poisoned_shadow_trust_lock_latches_fatal_without_decision_or_audit_row() {
        let (producer, consumer) = AuditProducer::bounded(4);
        let trust_state = Arc::new(Mutex::new(TrustEmitState::default()));
        let poison_target = Arc::clone(&trust_state);
        assert!(std::thread::spawn(move || {
            let _guard = poison_target.lock().unwrap();
            panic!("poison shadow trust lock");
        })
        .join()
        .is_err());
        let fatal = Arc::new(PublicFatalState::default());
        let (trust_tx, mut trust_rx) = mpsc::unbounded_channel();
        let hub = ShadowMatchHub::new(
            Arc::new(producer),
            Instant::now(),
            Some(trust_tx),
            trust_state,
            Arc::new(Mutex::new(FreshnessSupervisor::new(
                FreshnessConfig::default(),
            ))),
            FreshnessDispatchTasks::default(),
            Arc::clone(&fatal),
        );
        hub.emit_outcomes(vec![MatchOutcome {
            venue_code: "grvt".into(),
            instrument: "NVDA".into(),
            match_kind: MatchKind::Matched,
            primary_generation: 7,
            shadow_generation: 7,
            primary_hash: Some([1; 32]),
            shadow_hash: Some([1; 32]),
            primary_cursor: None,
            shadow_cursor: None,
            window_start_mono_ns: Some(1),
            window_end_mono_ns: Some(2),
            source_event_time_ns: Some(3),
        }]);

        assert!(fatal.is_failed());
        assert!(trust_rx.try_recv().is_err());
        assert!(consumer.try_recv().is_err());
    }
}
