//! Live public-path startup and offline construction.
//! Extracted verbatim from the former monolithic public_path.rs (T7).

use super::*;

/// Construct live public path: three adapters + FX + actors + bridges + subscriptions.
///
/// Per-venue init failures mark that venue Failed and fail closed related instruments;
/// other venues continue. Does **not** fall back to fixture mode.
///
/// `data_dir` receives `transport_audit.db` (durable audit writer, Section C1).
pub async fn start_live_public_path(
    config_dir: &Path,
    data_dir: &Path,
    registry: &InstrumentRegistry,
    ingress: Arc<IngressCoordinator>,
    transport_config: &TransportAuditRuntimeConfig,
) -> Result<PublicRuntime> {
    let mut summary = PublicInitSummary::default();

    // Extended candidate is never started as a core adapter.
    summary.venue_status.insert(
        "extended_direct".into(),
        VenueInitStatus::CandidateSkipped {
            reason: "Extended is candidate; not enabled as core pair / core adapter runtime".into(),
        },
    );

    let fx_config = load_live_fx_config(config_dir)?;

    // C1: open durable transport_audit.db under the run data dir.
    let audit_db_path = paths::transport_audit_db(data_dir);
    let audit_store = TransportAuditStore::open(&audit_db_path)
        .with_context(|| format!("open transport_audit.db at {}", audit_db_path.display()))?;
    info!(path = %audit_db_path.display(), "transport_audit.db opened");
    summary
        .notes
        .push(format!("transport_audit.db={}", audit_db_path.display()));

    // Bounded audit channel (producer fail-closed) + Section-4 semantic trust channel.
    let (audit_producer, audit_consumer) = AuditProducer::bounded(8192);
    let audit_producer = Arc::new(audit_producer);
    let audit_start = Instant::now();
    let fatal = Arc::new(PublicFatalState::default());
    let fatal_for_fx = Arc::clone(&fatal);
    let fx_fatal: Arc<dyn Fn(String) + Send + Sync> = Arc::new(move |diagnostic| {
        fatal_for_fx.fail(diagnostic);
    });
    let fx = LiveKrakenFx::spawn(fx_config, fx_fatal)
        .context("spawn supervised public Kraken FX runtime")?;
    let (trust_tx, trust_rx) = mpsc::unbounded_channel::<SemanticTrustRequest>();
    let trust_state = Arc::new(Mutex::new(TrustEmitState::default()));
    let instrument_aliases = Arc::new(Mutex::new(CanonicalInstrumentAliases::default()));
    let freshness_supervisor = Arc::new(Mutex::new(FreshnessSupervisor::new(
        transport_config.freshness,
    )));
    let audit_accumulator = Arc::new(Mutex::new(AuditWindowAccumulator::new(
        transport_config.accumulator,
    )));
    let clock_quality = Arc::new(Mutex::new(ClockQualitySupervisor::required_core()));
    let freshness_dispatch = FreshnessDispatchTasks::default();
    // Audit starts healthy; every required pair starts with unavailable shadow evidence.
    if !emit_initial_trust_decisions(&trust_state, &trust_tx, &fatal) {
        bail!("startup semantic trust initialization failed closed");
    }
    let shadow_hub = ShadowMatchHub::new(
        Arc::clone(&audit_producer),
        audit_start,
        Some(trust_tx.clone()),
        Arc::clone(&trust_state),
        Arc::clone(&freshness_supervisor),
        freshness_dispatch.clone(),
        Arc::clone(&fatal),
    );
    let semantic_handle =
        spawn_semantic_trust_ingress(Arc::clone(&ingress), trust_rx, Arc::clone(&fatal));
    let freshness_handle = spawn_freshness_maintenance(
        Arc::clone(&freshness_supervisor),
        trust_tx.clone(),
        freshness_dispatch.clone(),
        Arc::clone(&fatal),
    );
    let pipeline = TrustPipeline {
        producer: Arc::clone(&audit_producer),
        accumulator: Arc::clone(&audit_accumulator),
        clock_quality: Arc::clone(&clock_quality),
        trust_tx: trust_tx.clone(),
        trust_state: Arc::clone(&trust_state),
        freshness: Arc::clone(&freshness_supervisor),
        dispatch_tasks: freshness_dispatch.clone(),
        fatal: Arc::clone(&fatal),
        start: audit_start,
    };
    let make_sink = |pipeline: TrustPipeline, aliases: Arc<Mutex<CanonicalInstrumentAliases>>| {
        Arc::new(move |obs: TransportObservation| {
            let observed_venue = obs.venue_code.clone();
            let native_instrument = obs.instrument.clone();
            let obs = normalize_transport_observation(aliases.as_ref(), &obs);
            let Some(obs) = obs else {
                warn!(
                    venue = %observed_venue,
                    instrument = ?native_instrument,
                    "unknown or ambiguous transport alias; audit/trust observation dropped"
                );
                return;
            };
            record_normalized_transport_observation(&pipeline, obs);
        }) as Arc<dyn Fn(TransportObservation) + Send + Sync>
    };
    let hl = crate::venue_endpoints::live_hyperliquid(registry)
        .with_audit_sink(make_sink(pipeline.clone(), Arc::clone(&instrument_aliases)));
    let lighter = crate::venue_endpoints::live_lighter(registry)
        .with_audit_sink(make_sink(pipeline.clone(), Arc::clone(&instrument_aliases)));
    let grvt = crate::venue_endpoints::live_grvt(registry)
        .with_audit_sink(make_sink(pipeline, Arc::clone(&instrument_aliases)));

    let audit_recovery_enabled = Arc::new(AtomicBool::new(true));
    // C1: SQLite owner drain — real wall/mono clocks, drain_into_store.
    let audit_stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let audit_stop_drain = Arc::clone(&audit_stop);
    let audit_recovery_drain = Arc::clone(&audit_recovery_enabled);
    let audit_drain_start = audit_start;
    let audit_fatal = Arc::clone(&fatal);
    let audit_trust_tx = trust_tx.clone();
    let audit_trust_state = Arc::clone(&trust_state);
    let audit_drain = tokio::task::spawn_blocking(move || {
        let wall_now = || {
            chrono::Utc::now()
                .timestamp_nanos_opt()
                .map(|n| n as i128)
                .unwrap_or(0)
        };
        let mono_now = || audit_drain_start.elapsed().as_nanos();
        let mut total = 0u64;
        loop {
            match audit_writer_step(
                &audit_consumer,
                &audit_store,
                audit_stop_drain.as_ref(),
                audit_recovery_drain.as_ref(),
                &audit_trust_state,
                &audit_trust_tx,
                &audit_fatal,
                Duration::from_millis(25),
                &wall_now,
                &mono_now,
            ) {
                Ok(AuditWriterStep::Continue { persisted }) => {
                    total = total.saturating_add(persisted as u64);
                    if persisted > 0 {
                        tracing::debug!(
                            n = persisted,
                            total,
                            "audit rows persisted to transport_audit.db"
                        );
                    }
                }
                Ok(AuditWriterStep::Stop {
                    persisted,
                    disconnected,
                }) => {
                    total = total.saturating_add(persisted as u64);
                    if disconnected {
                        info!(total, "transport audit SQLite drain disconnected");
                    } else {
                        info!(total, "transport audit SQLite drain stopped");
                    }
                    break;
                }
                Err(failure) => {
                    tracing::warn!(error = %failure.error, "{}", failure.context);
                    audit_fatal.fail(format!("{}: {}", failure.context, failure.error));
                    break;
                }
            }
        }
    });
    // Venue endpoint overrides were applied above at adapter construction
    // (crate::venue_endpoints), sourced from registry venues.

    let mut actors = ActorMap::new();
    // Producer/book/shadow bridges are owned separately from freshness maintenance
    // and semantic ingress so shutdown can enforce their dependency order.
    let mut bridges = vec![spawn_shadow_expiry(shadow_hub.clone())];

    // Table-driven core-venue startup: identical discovery + wiring + status
    // policy for all three venues (formerly three near-identical blocks).
    let venue_ctx = VenueStartContext {
        registry,
        ingress: &ingress,
        aliases: &instrument_aliases,
        shadow_hub: &shadow_hub,
        trust_tx: &trust_tx,
        fatal: &fatal,
    };
    let mut venue_outs = VenueStartOuts {
        actors: &mut actors,
        bridges: &mut bridges,
        summary: &mut summary,
    };
    start_venue(
        "hyperliquid_xyz",
        &hl,
        hl.ws_enabled(),
        "hyperliquid_xyz: adapter live but 0 instruments subscribed (discovery/registry)",
        &venue_ctx,
        &mut venue_outs,
    )
    .await;
    start_venue(
        "lighter_standard",
        &lighter,
        lighter.ws_enabled(),
        "lighter_standard: adapter live but 0 instruments resolved (PLACEHOLDER fail-closed)",
        &venue_ctx,
        &mut venue_outs,
    )
    .await;
    start_venue(
        "grvt",
        &grvt,
        grvt.ws_enabled(),
        "grvt: adapter live but 0 instruments resolved (PLACEHOLDER fail-closed)",
        &venue_ctx,
        &mut venue_outs,
    )
    .await;
    venue_outs.bridges.push(spawn_hl_rest_audit(
        shadow_hub.clone(),
        crate::venue_endpoints::hyperliquid_rest_source(registry),
        Arc::clone(&instrument_aliases),
    ));

    summary.actors_spawned = actors.len();
    summary.bridges_started = bridges.len() + 2;
    let fx_startup = fx.audit_snapshot(
        chrono::Utc::now()
            .timestamp_nanos_opt()
            .map(i128::from)
            .unwrap_or(0),
    );
    summary.notes.push(fx.manifest_note());
    summary.finalize();

    // Durably record init summary (health). This is the final fallible startup
    // step after tasks may have spawned, so an error must cooperatively clean
    // the partially started runtime before it is returned to the caller.
    let health_payload = serde_json::to_vec(&serde_json::json!({
        "kind": "public_init",
        // Construction multiplex readiness only — not FeedTrust continuous-ready.
        "construction_core_ready": summary.core_venues_ready,
        "core_ready_means": "multiplex_construction_only",
        "actors": summary.actors_spawned,
        "bridges": summary.bridges_started,
        "three_venue_ok": summary.three_venue_acceptance_eligible,
        "kraken_fx": fx_startup,
        "notes": summary.notes,
    }))
    .unwrap_or_default();

    info!(
        construction_core_ready = summary.core_venues_ready,
        actors = summary.actors_spawned,
        bridges = summary.bridges_started,
        three_venue_eligible = summary.three_venue_acceptance_eligible,
        "public path started (construction readiness ≠ continuous-ready)"
    );

    let runtime = PublicRuntime {
        hl,
        lighter,
        grvt,
        fx,
        actors,
        bridges,
        summary,
        offline: false,
        audit_producer: Some(audit_producer),
        audit_accumulator,
        audit_start,
        trust_tx,
        trust_state,
        audit_drain: Some(audit_drain),
        audit_stop: Some(audit_stop),
        audit_recovery_enabled: Some(audit_recovery_enabled),
        freshness_maintenance: Some(freshness_handle),
        freshness_dispatch,
        semantic_ingress: Some(semantic_handle),
        fatal,
    };
    let health_result = ingress
        .ingest(RawInput {
            schema_version: RAW_ENVELOPE_SCHEMA,
            payload: health_payload,
            source: EventSourceMeta {
                venue: "monitor".into(),
                instrument: String::new(),
                stream: "health".into(),
                source_event_time_ns: None,
                venue_cursor: String::new(),
                adapter_schema_version: 1,
                ..Default::default()
            },
        })
        .await
        .map(|_| ())
        .context("durably record public startup health after producers spawned");
    finish_public_startup(runtime, health_result).await
}

pub(super) fn emit_initial_trust_decisions(
    trust_state: &Arc<Mutex<TrustEmitState>>,
    trust_tx: &SemanticTrustSender,
    fatal: &PublicFatalState,
) -> bool {
    let mut state = match lock_trust_state(trust_state, fatal, "seeding startup trust") {
        Ok(state) => state,
        Err(_) => return false,
    };
    if let Some(decision) = state.mark_audit_healthy() {
        if !send_non_freshness_decision(trust_tx, fatal, decision) {
            return false;
        }
    }
    for venue in CORE_VENUE_CODES {
        for ticker in M0_TICKERS {
            let decision = decision_of(
                SemanticTrustDecisionKind::ShadowUnavailable,
                venue,
                ticker,
                ConnectionRole::Shadow,
                0,
                None,
                b"startup_shadow_pending",
            );
            if !send_non_freshness_decision(trust_tx, fatal, decision) {
                return false;
            }
        }
    }
    true
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum AuditWriterStep {
    Continue {
        persisted: usize,
    },
    Stop {
        persisted: usize,
        disconnected: bool,
    },
}

#[derive(Debug)]
pub(super) struct AuditWriterFailure {
    context: &'static str,
    error: storage::StorageError,
}

impl AuditWriterFailure {
    fn new(context: &'static str, error: storage::StorageError) -> Self {
        Self { context, error }
    }
}

/// One production audit-writer iteration: durable drain, one real channel wait,
/// then either an idle-timeout recovery edge or a persistence-only stop drain.
#[allow(clippy::too_many_arguments)]
pub(super) fn audit_writer_step<WallNow, MonoNow>(
    consumer: &market_data::AuditConsumer,
    store: &TransportAuditStore,
    stop: &AtomicBool,
    recovery_enabled: &AtomicBool,
    trust_state: &Arc<Mutex<TrustEmitState>>,
    trust_tx: &SemanticTrustSender,
    fatal: &Arc<PublicFatalState>,
    idle_timeout: Duration,
    wall_now: &WallNow,
    mono_now: &MonoNow,
) -> Result<AuditWriterStep, AuditWriterFailure>
where
    WallNow: Fn() -> i128,
    MonoNow: Fn() -> u128,
{
    audit_writer_step_inner(
        consumer,
        store,
        stop,
        recovery_enabled,
        trust_state,
        trust_tx,
        fatal,
        idle_timeout,
        wall_now,
        mono_now,
        || {},
    )
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(super) fn audit_writer_step_with_before_wait<WallNow, MonoNow, BeforeWait>(
    consumer: &market_data::AuditConsumer,
    store: &TransportAuditStore,
    stop: &AtomicBool,
    recovery_enabled: &AtomicBool,
    trust_state: &Arc<Mutex<TrustEmitState>>,
    trust_tx: &SemanticTrustSender,
    fatal: &Arc<PublicFatalState>,
    idle_timeout: Duration,
    wall_now: &WallNow,
    mono_now: &MonoNow,
    before_wait: BeforeWait,
) -> Result<AuditWriterStep, AuditWriterFailure>
where
    WallNow: Fn() -> i128,
    MonoNow: Fn() -> u128,
    BeforeWait: FnOnce(),
{
    audit_writer_step_inner(
        consumer,
        store,
        stop,
        recovery_enabled,
        trust_state,
        trust_tx,
        fatal,
        idle_timeout,
        wall_now,
        mono_now,
        before_wait,
    )
}

#[allow(clippy::too_many_arguments)]
fn audit_writer_step_inner<WallNow, MonoNow, BeforeWait>(
    consumer: &market_data::AuditConsumer,
    store: &TransportAuditStore,
    stop: &AtomicBool,
    recovery_enabled: &AtomicBool,
    trust_state: &Arc<Mutex<TrustEmitState>>,
    trust_tx: &SemanticTrustSender,
    fatal: &Arc<PublicFatalState>,
    idle_timeout: Duration,
    wall_now: &WallNow,
    mono_now: &MonoNow,
    before_wait: BeforeWait,
) -> Result<AuditWriterStep, AuditWriterFailure>
where
    WallNow: Fn() -> i128,
    MonoNow: Fn() -> u128,
    BeforeWait: FnOnce(),
{
    use std::sync::mpsc::RecvTimeoutError;

    let outcome = consumer
        .drain_into_store_with_recovery(store, wall_now(), mono_now())
        .map_err(|error| AuditWriterFailure::new("transport_audit.db write failed", error))?;
    let mut persisted = outcome.persisted;
    before_wait();
    match consumer.recv_timeout(idle_timeout) {
        Ok(message) => {
            market_data::AuditConsumer::persist_message(store, message).map_err(|error| {
                AuditWriterFailure::new("transport_audit.db single-row write failed", error)
            })?;
            persisted = persisted.saturating_add(1);
            Ok(AuditWriterStep::Continue { persisted })
        }
        Err(RecvTimeoutError::Timeout) => {
            if stop.load(AtomicOrdering::SeqCst) {
                let final_count = consumer
                    .drain_into_store(store, wall_now(), mono_now())
                    .map_err(|error| {
                        AuditWriterFailure::new("transport_audit.db final drain failed", error)
                    })?;
                persisted = persisted.saturating_add(final_count);
                return Ok(AuditWriterStep::Stop {
                    persisted,
                    disconnected: false,
                });
            }
            if let Some(token) = outcome.recovery {
                emit_audit_recovery(
                    consumer,
                    token,
                    recovery_enabled,
                    trust_state,
                    trust_tx,
                    fatal,
                );
            }
            Ok(AuditWriterStep::Continue { persisted })
        }
        Err(RecvTimeoutError::Disconnected) => {
            let final_count = consumer
                .drain_into_store(store, wall_now(), mono_now())
                .map_err(|error| {
                    AuditWriterFailure::new("transport_audit.db disconnect drain failed", error)
                })?;
            persisted = persisted.saturating_add(final_count);
            Ok(AuditWriterStep::Stop {
                persisted,
                disconnected: true,
            })
        }
    }
}

/// Claim and emit one revision-bound recovery while holding the same trust
/// ordering lock used by queue-full producers.
pub(super) fn emit_audit_recovery(
    consumer: &market_data::AuditConsumer,
    token: market_data::AuditRecoveryToken,
    enabled: &AtomicBool,
    trust_state: &Arc<Mutex<TrustEmitState>>,
    trust_tx: &SemanticTrustSender,
    fatal: &Arc<PublicFatalState>,
) -> bool {
    emit_audit_recovery_inner(
        consumer,
        token,
        enabled,
        trust_state,
        trust_tx,
        fatal,
        || {},
    )
}

#[cfg(test)]
pub(super) fn emit_audit_recovery_with_after_claim<AfterClaim>(
    consumer: &market_data::AuditConsumer,
    token: market_data::AuditRecoveryToken,
    enabled: &AtomicBool,
    trust_state: &Arc<Mutex<TrustEmitState>>,
    trust_tx: &SemanticTrustSender,
    fatal: &Arc<PublicFatalState>,
    after_claim: AfterClaim,
) -> bool
where
    AfterClaim: FnOnce(),
{
    emit_audit_recovery_inner(
        consumer,
        token,
        enabled,
        trust_state,
        trust_tx,
        fatal,
        after_claim,
    )
}

fn emit_audit_recovery_inner<AfterClaim>(
    consumer: &market_data::AuditConsumer,
    token: market_data::AuditRecoveryToken,
    enabled: &AtomicBool,
    trust_state: &Arc<Mutex<TrustEmitState>>,
    trust_tx: &SemanticTrustSender,
    fatal: &Arc<PublicFatalState>,
    after_claim: AfterClaim,
) -> bool
where
    AfterClaim: FnOnce(),
{
    let mut state = match lock_trust_state(trust_state, fatal, "emitting audit recovery") {
        Ok(state) => state,
        Err(_) => return false,
    };
    if !enabled.load(AtomicOrdering::SeqCst)
        || !state.audit_backpressure_active()
        || !consumer.claim_recovery(token)
    {
        return false;
    }
    after_claim();
    if let Some(decision) = state.mark_audit_healthy() {
        send_non_freshness_decision(trust_tx, fatal, decision)
    } else {
        true
    }
}

/// Close recovery emission with a TrustEmitState barrier before semantic
/// ingress shutdown. Final audit draining remains enabled for persistence only.
pub(super) fn disable_audit_recovery(
    enabled: &AtomicBool,
    trust_state: &Arc<Mutex<TrustEmitState>>,
    fatal: &PublicFatalState,
) {
    let _state = match lock_trust_state(trust_state, fatal, "disabling audit recovery") {
        Ok(state) => state,
        Err(poisoned) => poisoned.into_inner(),
    };
    enabled.store(false, AtomicOrdering::SeqCst);
}

/// Offline construction for unit tests: fixture adapters + fixture FX, no live sockets.
///
/// Proves the construction graph includes three adapters + FX without network I/O.
pub fn construct_offline_public_components(
    config_dir: &Path,
    registry: &InstrumentRegistry,
) -> Result<OfflinePublicComponents> {
    // Offline construction always treats FX as configured (fixture loader synthesizes defaults).
    let graph = PublicConstructionGraph::from_registry(registry, true);
    graph.assert_public_invariants()?;

    let fx = load_fixture_fx(config_dir)?;
    let hl = adapter_hyperliquid::HyperliquidAdapter::fixture(HashMap::new(), None);
    let lighter = adapter_lighter::LighterAdapter::fixture(HashMap::new(), None);
    let grvt = adapter_grvt::GrvtAdapter::fixture(HashMap::new(), None);

    // Spawn one actor per core venue×ticker listing to prove actor construction.
    let mut actors = ActorMap::new();
    for venue in CORE_VENUE_CODES {
        let mode = match venue {
            "hyperliquid_xyz" => SequenceMode::FullSnapshotNoSequence,
            "lighter_standard" => SequenceMode::PreviousCurrent,
            "grvt" => SequenceMode::Single,
            _ => SequenceMode::Single,
        };
        for ticker in M0_TICKERS {
            if let Some(listing) = registry.listing(venue, ticker) {
                if !listing.listed {
                    continue;
                }
                // Offline: use registry symbol even if PLACEHOLDER (construction only).
                let native = listing.venue_symbol.clone();
                let id = VenueInstrumentId::new(InstrumentRegistry::venue_id(venue), &native);
                let handle = spawn_book_actor(
                    id,
                    book_actor_config(mode, 1),
                    venue_api::SingleSequenceContinuity,
                );
                actors.insert(actor_key(venue, &native), handle);
            }
        }
    }

    Ok(OfflinePublicComponents {
        graph,
        fx_is_fixture: fx.is_fixture_mode(),
        hl_ws_enabled: hl.ws_enabled(),
        lighter_ws_enabled: lighter.ws_enabled(),
        grvt_ws_enabled: grvt.ws_enabled(),
        core_adapter_codes: vec![
            adapter_hyperliquid::VENUE_CODE,
            adapter_lighter::VENUE_CODE,
            adapter_grvt::VENUE_CODE,
        ],
        actors_spawned: actors.len(),
        actors,
        _hl: hl,
        _lighter: lighter,
        _grvt: grvt,
        _fx: fx,
    })
}

/// Offline components held for test assertions (dropped on drop → actors shut down).
pub struct OfflinePublicComponents {
    pub graph: PublicConstructionGraph,
    pub fx_is_fixture: bool,
    pub hl_ws_enabled: bool,
    pub lighter_ws_enabled: bool,
    pub grvt_ws_enabled: bool,
    pub core_adapter_codes: Vec<&'static str>,
    pub actors_spawned: usize,
    pub actors: ActorMap,
    _hl: adapter_hyperliquid::HyperliquidAdapter,
    _lighter: adapter_lighter::LighterAdapter,
    _grvt: adapter_grvt::GrvtAdapter,
    _fx: ReferenceFxAdapter,
}

impl Drop for OfflinePublicComponents {
    fn drop(&mut self) {
        for h in self.actors.values() {
            h.shutdown();
        }
    }
}

/// Map wire outcome to venue init status (Shadow required for Ready).
fn status_from_wire(
    outcome: VenueWireOutcome,
    discovered: usize,
    ws_enabled: bool,
    empty_note: &str,
) -> (VenueInitStatus, Option<String>) {
    if outcome.subscribed == 0 && !ws_enabled {
        return (
            VenueInitStatus::Failed {
                reason: "no subscriptions".into(),
            },
            None,
        );
    }
    if !outcome.shadow_ok {
        let reason = format!(
            "shadow session required for readiness but failed: {}",
            outcome.shadow_error.unwrap_or_else(|| "unknown".into())
        );
        return (
            VenueInitStatus::Failed {
                reason: reason.clone(),
            },
            Some(reason),
        );
    }
    let note = if outcome.subscribed == 0 {
        Some(empty_note.to_string())
    } else {
        None
    };
    (
        VenueInitStatus::Ready {
            subscribed: outcome.subscribed,
            discovered,
            shadow_ok: true,
        },
        note,
    )
}

/// Shared read-only wiring context for one core-venue startup.
struct VenueStartContext<'a> {
    registry: &'a InstrumentRegistry,
    ingress: &'a Arc<IngressCoordinator>,
    aliases: &'a Arc<Mutex<CanonicalInstrumentAliases>>,
    shadow_hub: &'a ShadowMatchHub,
    trust_tx: &'a SemanticTrustSender,
    fatal: &'a Arc<PublicFatalState>,
}

/// Mutable outputs populated while starting one core venue.
struct VenueStartOuts<'a> {
    actors: &'a mut ActorMap,
    bridges: &'a mut Vec<tokio::task::JoinHandle<()>>,
    summary: &'a mut PublicInitSummary,
}

/// Discover then wire one core venue with the uniform status policy.
///
/// The zero-subscription + empty-discovery + WS-disabled corner reports the
/// distinct "no subscriptions and empty discovery" failure for every venue
/// (this guard was previously applied to Hyperliquid only).
async fn start_venue<A>(
    venue_code: &'static str,
    adapter: &A,
    ws_enabled: bool,
    empty_note: &str,
    ctx: &VenueStartContext<'_>,
    outs: &mut VenueStartOuts<'_>,
) where
    A: MarketDataAdapter + ?Sized,
{
    let discovered = match adapter.discover_instruments().await {
        Ok(m) => {
            info!(venue = venue_code, n = m.len(), "discovery ok");
            send_non_freshness_decision(
                ctx.trust_tx,
                ctx.fatal,
                decision_of(
                    SemanticTrustDecisionKind::DiscoverySucceeded,
                    venue_code,
                    "",
                    ConnectionRole::Primary,
                    0,
                    None,
                    b"discovery_succeeded",
                ),
            );
            m
        }
        Err(e) => {
            warn!(venue = venue_code, error = %e, "discovery failed");
            send_non_freshness_decision(
                ctx.trust_tx,
                ctx.fatal,
                decision_of(
                    SemanticTrustDecisionKind::DiscoveryFailed,
                    venue_code,
                    "",
                    ConnectionRole::Primary,
                    0,
                    None,
                    b"discovery_failed",
                ),
            );
            Vec::new()
        }
    };
    match wire_venue_subscriptions(
        venue_code,
        adapter,
        ctx.registry,
        &discovered,
        ctx.ingress,
        ctx.aliases,
        outs.actors,
        outs.bridges,
        Some(ctx.shadow_hub.clone()),
        ctx.fatal,
    )
    .await
    {
        Ok(outcome) if outcome.subscribed > 0 || !discovered.is_empty() || ws_enabled => {
            let (status, note) =
                status_from_wire(outcome, discovered.len(), ws_enabled, empty_note);
            outs.summary.venue_status.insert(venue_code.into(), status);
            if let Some(note) = note {
                outs.summary.notes.push(note);
            }
        }
        Ok(_) => {
            outs.summary.venue_status.insert(
                venue_code.into(),
                VenueInitStatus::Failed {
                    reason: "no subscriptions and empty discovery".into(),
                },
            );
        }
        Err(e) => {
            outs.summary.venue_status.insert(
                venue_code.into(),
                VenueInitStatus::Failed {
                    reason: e.to_string(),
                },
            );
            outs.summary
                .notes
                .push(format!("{venue_code} init failed: {e:#}"));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use instrument_registry::{CanonicalInstrument, FeeTable};
    use venue_api::{
        AdapterError, AdapterResult, BookMsgTx, ClockHint, SnapshotMsg, StatusTx,
        VenueAdapterHealth, VenueCapabilities,
    };

    #[test]
    fn status_from_wire_table_pins_fail_closed_and_ready_counts() {
        let (status, note) = status_from_wire(
            VenueWireOutcome {
                subscribed: 0,
                shadow_ok: true,
                shadow_error: None,
            },
            0,
            false,
            "empty fixture",
        );
        assert!(matches!(
            status,
            VenueInitStatus::Failed { ref reason } if reason == "no subscriptions"
        ));
        assert_eq!(note, None);

        let (status, note) = status_from_wire(
            VenueWireOutcome {
                subscribed: 2,
                shadow_ok: false,
                shadow_error: Some("shadow fixture down".into()),
            },
            3,
            true,
            "empty fixture",
        );
        let expected = "shadow session required for readiness but failed: shadow fixture down";
        assert!(matches!(
            status,
            VenueInitStatus::Failed { ref reason } if reason == expected
        ));
        assert_eq!(note.as_deref(), Some(expected));

        let (status, note) = status_from_wire(
            VenueWireOutcome {
                subscribed: 2,
                shadow_ok: true,
                shadow_error: None,
            },
            3,
            true,
            "empty fixture",
        );
        assert!(matches!(
            status,
            VenueInitStatus::Ready {
                subscribed: 2,
                discovered: 3,
                shadow_ok: true,
            }
        ));
        assert_eq!(note, None);
    }

    #[test]
    fn status_from_wire_zero_subscription_ws_note_is_preserved() {
        let (status, note) = status_from_wire(
            VenueWireOutcome {
                subscribed: 0,
                shadow_ok: true,
                shadow_error: None,
            },
            4,
            true,
            "fixture has discovery but no mapped subscriptions",
        );
        assert!(matches!(
            status,
            VenueInitStatus::Ready {
                subscribed: 0,
                discovered: 4,
                shadow_ok: true,
            }
        ));
        assert_eq!(
            note.as_deref(),
            Some("fixture has discovery but no mapped subscriptions")
        );
    }

    #[tokio::test]
    async fn start_venue_empty_discovery_ws_disabled_fails_without_handles() {
        let result = run_start_fixture(StartupFixtureAdapter::default(), false).await;
        assert!(matches!(
            result.summary.venue_status.get("startup_fixture"),
            Some(VenueInitStatus::Failed { reason })
                if reason == "no subscriptions and empty discovery"
        ));
        assert_eq!(result.actor_count, 0);
        assert_eq!(result.bridge_count, 0);
        assert!(!result.fatal.is_failed());
    }

    #[tokio::test]
    async fn start_venue_discovery_and_ws_cannot_override_missing_shadow() {
        let adapter = StartupFixtureAdapter {
            discovered: vec![VenueInstrumentMeta {
                id: VenueInstrumentId::new(
                    InstrumentRegistry::venue_id("startup_fixture"),
                    "NVDA-FIXTURE",
                ),
                base: "NVDA".into(),
                quote: "USD".into(),
                contract_multiplier: rust_decimal::Decimal::ONE,
                tick_size: rust_decimal::Decimal::new(1, 2),
                lot_size: rust_decimal::Decimal::new(1, 3),
            }],
        };
        let result = run_start_fixture(adapter, true).await;
        let expected = "shadow session required for readiness but failed: no instruments planned";
        assert!(matches!(
            result.summary.venue_status.get("startup_fixture"),
            Some(VenueInitStatus::Failed { reason }) if reason == expected
        ));
        assert!(result.summary.notes.iter().any(|note| note == expected));
        assert_eq!(result.actor_count, 0);
        assert_eq!(result.bridge_count, 0);
        assert!(!result.fatal.is_failed());
    }

    #[derive(Default)]
    struct StartupFixtureAdapter {
        discovered: Vec<VenueInstrumentMeta>,
    }

    #[async_trait]
    impl MarketDataAdapter for StartupFixtureAdapter {
        async fn discover_instruments(&self) -> AdapterResult<Vec<VenueInstrumentMeta>> {
            Ok(self.discovered.clone())
        }

        async fn fetch_snapshot(&self, _id: &VenueInstrumentId) -> AdapterResult<SnapshotMsg> {
            Err(AdapterError::Unsupported("offline startup fixture"))
        }

        async fn subscribe_book(
            &self,
            _id: &VenueInstrumentId,
            _tx: BookMsgTx,
        ) -> AdapterResult<()> {
            Err(AdapterError::Unsupported("offline startup fixture"))
        }

        async fn subscribe_market_status(&self, _tx: StatusTx) -> AdapterResult<()> {
            Err(AdapterError::Unsupported("offline startup fixture"))
        }

        async fn server_time_or_clock_hint(&self) -> AdapterResult<ClockHint> {
            Ok(ClockHint::Unknown)
        }

        fn health(&self) -> VenueAdapterHealth {
            VenueAdapterHealth::Unknown
        }

        async fn reconnect_and_rebuild(&self, _id: &VenueInstrumentId) -> AdapterResult<()> {
            Err(AdapterError::Unsupported("offline startup fixture"))
        }

        fn capabilities(&self) -> VenueCapabilities {
            VenueCapabilities::sequenced_single("startup_fixture")
        }

        fn sequence_mode(&self) -> SequenceMode {
            SequenceMode::Single
        }
    }

    struct StartupFixtureResult {
        summary: PublicInitSummary,
        actor_count: usize,
        bridge_count: usize,
        fatal: Arc<PublicFatalState>,
    }

    async fn run_start_fixture(
        adapter: StartupFixtureAdapter,
        ws_enabled: bool,
    ) -> StartupFixtureResult {
        let temp = tempfile::tempdir().expect("temporary startup storage");
        let registry = InstrumentRegistry::from_parts(
            vec![CanonicalInstrument {
                canonical_id: "equity:US:FIXTURE".into(),
                canonical_ticker: "FIXTURE".into(),
                issuer_or_underlier: "Fixture".into(),
                share_class: "common".into(),
                instrument_type: "equity_perp".into(),
            }],
            Vec::new(),
            Vec::new(),
            FeeTable {
                fee_version: "fixture-v1".into(),
                venues: Vec::new(),
            },
            Vec::new(),
        )
        .expect("fixture registry");
        let ingress = Arc::new(
            IngressCoordinator::open(&temp.path().join("raw")).expect("temporary ingress"),
        );
        let aliases = Arc::new(Mutex::new(CanonicalInstrumentAliases::default()));
        let fatal = Arc::new(PublicFatalState::default());
        let (trust_tx, _trust_rx) = mpsc::unbounded_channel::<SemanticTrustRequest>();
        let (audit, _audit_consumer) = AuditProducer::bounded(16);
        let shadow_hub = ShadowMatchHub::new(
            Arc::new(audit),
            Instant::now(),
            None,
            Arc::new(Mutex::new(TrustEmitState::default())),
            Arc::new(Mutex::new(FreshnessSupervisor::new(
                FreshnessConfig::default(),
            ))),
            FreshnessDispatchTasks::default(),
            Arc::clone(&fatal),
        );
        let ctx = VenueStartContext {
            registry: &registry,
            ingress: &ingress,
            aliases: &aliases,
            shadow_hub: &shadow_hub,
            trust_tx: &trust_tx,
            fatal: &fatal,
        };
        let mut actors = ActorMap::new();
        let mut bridges = Vec::new();
        let mut summary = PublicInitSummary::default();
        {
            let mut outs = VenueStartOuts {
                actors: &mut actors,
                bridges: &mut bridges,
                summary: &mut summary,
            };
            start_venue(
                "startup_fixture",
                &adapter,
                ws_enabled,
                "fixture empty note",
                &ctx,
                &mut outs,
            )
            .await;
        }

        let actor_count = actors.len();
        let bridge_count = bridges.len();
        for actor in actors.values() {
            actor.shutdown();
        }
        for bridge in bridges {
            bridge.abort();
            let _ = bridge.await;
        }
        StartupFixtureResult {
            summary,
            actor_count,
            bridge_count,
            fatal,
        }
    }
}
