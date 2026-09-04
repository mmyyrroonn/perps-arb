//! Venue subscription wiring and the PublicRuntime lifecycle.
//! Extracted verbatim from the former monolithic public_path.rs (T7).

use super::*;

/// Outcome of Primary+Shadow multiplex wiring for one venue.
#[derive(Clone, Debug)]
pub(super) struct VenueWireOutcome {
    pub(super) subscribed: usize,
    /// Shadow multiplex open succeeded (strict readiness requires this).
    pub(super) shadow_ok: bool,
    pub(super) shadow_error: Option<String>,
}

/// Spawn actors + bridges + multiplex Primary/Shadow subscriptions for one venue.
///
/// Production calls the multiplex port **exactly twice** per venue (Primary + Shadow).
/// Only Primary feeds production BookActors; Shadow is comparison/audit only and is
/// required for strict readiness.
#[allow(clippy::too_many_arguments)]
pub(super) async fn wire_venue_subscriptions<A>(
    venue_code: &str,
    adapter: &A,
    registry: &InstrumentRegistry,
    discovered: &[VenueInstrumentMeta],
    ingress: &Arc<IngressCoordinator>,
    aliases: &Arc<Mutex<CanonicalInstrumentAliases>>,
    actors: &mut ActorMap,
    bridges: &mut Vec<tokio::task::JoinHandle<()>>,
    shadow_hub: Option<ShadowMatchHub>,
    fatal: &Arc<PublicFatalState>,
) -> Result<VenueWireOutcome>
where
    A: MarketDataAdapter + ?Sized,
{
    let mode = adapter.sequence_mode();
    let mut instruments: Vec<VenueInstrumentId> = Vec::new();
    let mut primary_channels: HashMap<String, mpsc::Sender<BookWireMsg>> = HashMap::new();
    let mut shadow_channels: HashMap<String, mpsc::Sender<BookWireMsg>> = HashMap::new();
    // Register the full resolved batch before creating actors/bridges so a
    // duplicate native alias invalidates every conflicting listing.
    for ticker in M0_TICKERS {
        let Some(listing) = registry.listing(venue_code, ticker) else {
            continue;
        };
        if !listing.listed {
            continue;
        }
        let Some(native) = resolve_native_symbol(
            &listing.venue_symbol,
            ticker,
            listing.require_runtime_discover,
            discovered,
        ) else {
            continue;
        };
        let registration = match aliases.lock() {
            Ok(mut registry) => registry.register(venue_code, ticker, &native),
            Err(_) => Err(anyhow::anyhow!("instrument alias registry poisoned")),
        };
        if let Err(error) = registration {
            warn!(
                venue = venue_code,
                ticker,
                symbol = %native,
                error = %error,
                "instrument alias rejected; fail closed for every conflicting listing"
            );
        }
    }

    for ticker in M0_TICKERS {
        let Some(listing) = registry.listing(venue_code, ticker) else {
            continue;
        };
        if !listing.listed {
            continue;
        }
        let Some(native) = resolve_native_symbol(
            &listing.venue_symbol,
            ticker,
            listing.require_runtime_discover,
            discovered,
        ) else {
            warn!(
                venue = venue_code,
                ticker,
                symbol = %listing.venue_symbol,
                "instrument unresolved after discovery; fail closed for this listing"
            );
            continue;
        };
        let alias_is_unique = aliases
            .lock()
            .ok()
            .and_then(|registry| {
                registry
                    .canonical_ticker(venue_code, &native)
                    .map(|canonical| canonical == ticker)
            })
            .unwrap_or(false);
        if !alias_is_unique {
            warn!(
                venue = venue_code,
                ticker,
                symbol = %native,
                "unknown or ambiguous resolved alias; actor/bridge not created"
            );
            continue;
        }

        let id = VenueInstrumentId::new(InstrumentRegistry::venue_id(venue_code), &native);
        let schema = discovered
            .iter()
            .find(|m| m.id.native_symbol == native)
            .map(|_| 1u16)
            .unwrap_or(1);
        let cfg = book_actor_config(mode, schema);

        // Continuity policy via function matching venue mode defaults.
        let continuity: ContinuityFn = Arc::new(|prev, next| match (prev, next) {
            (SequenceCursor::FullSnapshotNoSequence, SequenceCursor::FullSnapshotNoSequence) => {
                venue_api::Continuity::Continuous
            }
            (SequenceCursor::Single { current: p }, SequenceCursor::Single { current: n }) => {
                if *n == p.saturating_add(1) {
                    venue_api::Continuity::Continuous
                } else if *n <= *p {
                    venue_api::Continuity::StaleOrDuplicate
                } else {
                    venue_api::Continuity::Gap
                }
            }
            (
                SequenceCursor::PreviousCurrent {
                    current: prev_current,
                    ..
                },
                SequenceCursor::PreviousCurrent {
                    previous: next_previous,
                    current: next_current,
                },
            ) => {
                if next_previous == prev_current && next_current > prev_current {
                    venue_api::Continuity::Continuous
                } else if next_current <= prev_current {
                    venue_api::Continuity::StaleOrDuplicate
                } else {
                    venue_api::Continuity::Gap
                }
            }
            _ => venue_api::Continuity::Inapplicable,
        });

        let handle = market_data::spawn_book_actor_with_fn(id.clone(), cfg, continuity);
        let key = actor_key(venue_code, &native);
        actors.insert(key, handle.clone());

        // Primary → production bridge → actor.
        let (primary_tx, primary_rx) = mpsc::channel::<BookWireMsg>(512);
        let bridge = spawn_book_bridge(
            venue_code.to_string(),
            native.clone(),
            ticker.to_string(),
            Arc::clone(aliases),
            primary_rx,
            Arc::clone(ingress),
            handle,
            shadow_hub.clone(),
            Arc::clone(fatal),
        );
        bridges.push(bridge);
        primary_channels.insert(native.clone(), primary_tx);

        // Shadow → drain only (no production books).
        let (shadow_tx, shadow_rx) = mpsc::channel::<BookWireMsg>(512);
        bridges.push(spawn_shadow_drain(
            venue_code.to_string(),
            native.clone(),
            ticker.to_string(),
            shadow_rx,
            shadow_hub.clone(),
        ));
        shadow_channels.insert(native.clone(), shadow_tx);

        instruments.push(id);
        info!(venue = venue_code, ticker, symbol = %native, "planned primary+shadow book");
    }

    if instruments.is_empty() {
        return Ok(VenueWireOutcome {
            subscribed: 0,
            shadow_ok: false,
            shadow_error: Some("no instruments planned".into()),
        });
    }

    let n = instruments.len();

    // Keep clones so we can fall back to per-instrument subscribe without losing production txs.
    let primary_fallback: Vec<(VenueInstrumentId, mpsc::Sender<BookWireMsg>)> = instruments
        .iter()
        .filter_map(|id| {
            primary_channels
                .get(&id.native_symbol)
                .map(|tx| (id.clone(), tx.clone()))
        })
        .collect();

    // Multiplex call 1/2: Primary production session.
    match adapter
        .subscribe_books_multiplex(
            MultiplexBookRequest {
                role: ConnectionRole::Primary,
                instruments: instruments.clone(),
            },
            primary_channels,
        )
        .await
    {
        Ok(handle) => {
            info!(
                venue = venue_code,
                role = "Primary",
                conn = %handle.connection_id,
                n = handle.instrument_count,
                "multiplex primary session open"
            );
        }
        Err(e) => {
            // Fallback: subscribe_book still joins the multiplex Primary session.
            warn!(
                venue = venue_code,
                error = %e,
                "multiplex Primary failed; falling back to subscribe_book path"
            );
            for (id, tx) in primary_fallback {
                if let Err(err) = adapter.subscribe_book(&id, tx).await {
                    warn!(
                        venue = venue_code,
                        symbol = %id.native_symbol,
                        error = %err,
                        "subscribe_book fallback failed"
                    );
                }
            }
        }
    }

    // Multiplex call 2/2: Shadow comparison/audit session (required for strict readiness).
    let (shadow_ok, shadow_error) = match adapter
        .subscribe_books_multiplex(
            MultiplexBookRequest {
                role: ConnectionRole::Shadow,
                instruments: instruments.clone(),
            },
            shadow_channels,
        )
        .await
    {
        Ok(handle) => {
            info!(
                venue = venue_code,
                role = "Shadow",
                conn = %handle.connection_id,
                n = handle.instrument_count,
                "multiplex shadow session open"
            );
            (true, None)
        }
        Err(e) => {
            // Shadow is required for strict readiness — do not mark venue Ready.
            warn!(
                venue = venue_code,
                error = %e,
                "multiplex Shadow failed; venue will not be Ready without shadow"
            );
            (false, Some(e.to_string()))
        }
    };

    Ok(VenueWireOutcome {
        subscribed: n,
        shadow_ok,
        shadow_error,
    })
}

/// Runtime handles kept alive for the public event loop.
pub struct PublicRuntime {
    pub hl: adapter_hyperliquid::HyperliquidAdapter,
    pub lighter: adapter_lighter::LighterAdapter,
    pub grvt: adapter_grvt::GrvtAdapter,
    pub fx: LiveKrakenFx,
    pub actors: ActorMap,
    pub bridges: Vec<tokio::task::JoinHandle<()>>,
    pub summary: PublicInitSummary,
    /// True when constructed without live network (fixture adapters).
    pub offline: bool,
    /// Shared audit producer (adapters/shadow hold clones). Dropped on planned-stop flush.
    pub(super) audit_producer: Option<Arc<AuditProducer>>,
    /// Exact-feed accumulator flushed after all producers stop and before audit drain shutdown.
    pub(super) audit_accumulator: Arc<Mutex<AuditWindowAccumulator>>,
    pub(super) audit_start: Instant,
    pub(super) trust_tx: SemanticTrustSender,
    pub(super) trust_state: Arc<Mutex<TrustEmitState>>,
    /// Transport-audit drain task (Task 3 producer channel).
    pub(super) audit_drain: Option<tokio::task::JoinHandle<()>>,
    /// Cooperative stop flag for the audit drain loop (drop producer + drain remaining).
    pub(super) audit_stop: Option<Arc<std::sync::atomic::AtomicBool>>,
    /// Independent semantic recovery gate closed before semantic ingress shutdown.
    pub(super) audit_recovery_enabled: Option<Arc<AtomicBool>>,
    pub(super) freshness_maintenance: Option<tokio::task::JoinHandle<()>>,
    pub(super) freshness_dispatch: FreshnessDispatchTasks,
    pub(super) semantic_ingress: Option<tokio::task::JoinHandle<()>>,
    pub(super) fatal: Arc<PublicFatalState>,
}

impl PublicRuntime {
    pub fn fatal_diagnostic(&self) -> Option<String> {
        self.fatal.diagnostic()
    }

    pub fn latch_ingress_failure(&self, source: &str, error: impl std::fmt::Display) -> String {
        let diagnostic = format!("{source} sample ingress failed: {error}");
        self.fatal.fail(diagnostic.clone());
        self.fatal.diagnostic().unwrap_or(diagnostic)
    }

    pub async fn shutdown_semantic_producers(&mut self) {
        if let Err(error) = self.fx.shutdown_and_join().await {
            self.fatal
                .fail(format!("Kraken FX planned shutdown failed: {error:#}"));
        }

        let adapter_join_timeout = Duration::from_secs(5);
        tokio::join!(
            await_adapter_session_barrier(
                "hyperliquid_xyz",
                self.hl.shutdown_role_sessions(),
                Arc::clone(&self.fatal),
                adapter_join_timeout,
            ),
            await_adapter_session_barrier(
                "lighter_standard",
                self.lighter.shutdown_role_sessions(),
                Arc::clone(&self.fatal),
                adapter_join_timeout,
            ),
            await_adapter_session_barrier(
                "grvt",
                self.grvt.shutdown_role_sessions(),
                Arc::clone(&self.fatal),
                adapter_join_timeout,
            ),
        );

        shutdown_producer_bridges(&mut self.bridges, &self.fatal).await;
        for handle in self.actors.values() {
            handle.shutdown();
        }
        if let Some(enabled) = self.audit_recovery_enabled.take() {
            disable_audit_recovery(enabled.as_ref(), &self.trust_state, &self.fatal);
        }
        shutdown_public_task_handles(
            &mut self.freshness_maintenance,
            &self.freshness_dispatch,
            &mut self.semantic_ingress,
            Arc::clone(&self.fatal),
            Duration::from_secs(5),
        )
        .await;
    }

    /// Planned-stop audit flush: signal stop, drop this runtime's producer Arc,
    /// drain remaining channel messages, then join the writer task.
    ///
    /// Adapter/bridge Arcs may briefly outlive this call (aborted tasks); the
    /// stop flag ensures the drain exits after emptying what is already queued.
    pub async fn flush_audit(&mut self) {
        if let Some(producer) = self.audit_producer.as_ref() {
            let wall = chrono::Utc::now()
                .timestamp_nanos_opt()
                .map(i128::from)
                .unwrap_or_else(|| {
                    self.fatal
                        .fail("wall clock unavailable during planned audit flush");
                    0
                });
            let mono = self.audit_start.elapsed().as_nanos();
            if let Err(error) = flush_audit_accumulator(
                producer,
                &self.audit_accumulator,
                &self.trust_state,
                &self.trust_tx,
                &self.fatal,
                wall,
                mono,
            ) {
                self.fatal.fail(format!(
                    "planned audit partial flush failed closed: {error:?}"
                ));
            }
        }
        if let Some(stop) = self.audit_stop.take() {
            stop.store(true, std::sync::atomic::Ordering::SeqCst);
        }
        // Drop our strong ref so enqueues from this owner fail closed.
        self.audit_producer.take();
        if let Some(mut handle) = self.audit_drain.take() {
            match tokio::time::timeout(Duration::from_secs(5), &mut handle).await {
                Ok(Ok(())) => {
                    info!("transport audit drain joined");
                }
                Ok(Err(error)) => {
                    self.fatal
                        .fail(format!("transport audit drain join failed: {error}"));
                    warn!(error = %error, "transport audit drain join error");
                }
                Err(_) => {
                    self.fatal
                        .fail("transport audit drain join timed out after 5s");
                    warn!("transport audit drain join timed out after 5s; waiting for final join");
                    match handle.await {
                        Ok(()) => info!("transport audit drain joined after timeout"),
                        Err(error) => {
                            self.fatal.fail(format!(
                                "transport audit drain final join failed after timeout: {error}"
                            ));
                            warn!(error = %error, "transport audit drain final join error");
                        }
                    }
                }
            }
        }
    }
}

pub(super) async fn finish_public_startup(
    mut runtime: PublicRuntime,
    startup_result: Result<()>,
) -> Result<PublicRuntime> {
    match startup_result {
        Ok(()) => Ok(runtime),
        Err(error) => {
            runtime.shutdown_semantic_producers().await;
            runtime.flush_audit().await;
            if let Some(cleanup_diagnostic) = runtime.fatal_diagnostic() {
                Err(error.context(format!(
                    "public startup cleanup also failed: {cleanup_diagnostic}"
                )))
            } else {
                Err(error)
            }
        }
    }
}
