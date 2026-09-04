use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use instrument_registry::{load_registry_from_dir, InstrumentRegistry};
use paper_mvp::{
    all_core_scopes, price_candidate, BeforeTimeBundle, BookKey, Candidate, Capacity, Direction,
    EffectiveConfig, EntryAdmission, EntryCandidate, EntryCommit, EntryDecisionEvidence,
    EntryDecisionLegEvidence, EntrySweepEvidence, EpisodeBatch, EpisodeObservation,
    FundingCalendarSnapshot, FxPair, FxValuationEvidence, InstrumentPricingMeta, IntentKind,
    IntentRecord, LedgerError, MarketSession, MonotonicNs, OpportunityEpisode,
    OpportunityEpisodeEngine, OpportunityEpisodeRecord, PaperExecutionPort, PaperMvpService,
    PricingInputs, PricingLegInput, ReferenceBasisEstimator, ReferenceConfig, ReferenceSampleTick,
    ReferenceScope, ReferenceSnapshotRecord, ScopeKey, SequencerTrace, Side, StablecoinUsdMode,
    StablecoinValuator, Ticker, TimerEvent, TrustKey, Venue, VenuePricingTerms,
};
use reporting::{classify_session, load_nyse_calendar, NyseCalendar, SessionKind};
use rust_decimal::Decimal;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;

const BPS: Decimal = Decimal::from_parts(10_000, 0, 0, false, 0);
#[derive(Clone)]
struct InstrumentRuntimeMeta {
    pricing: InstrumentPricingMeta,
    fx_pair: FxPair,
    quote_asset: String,
}

#[derive(Clone)]
struct PreparedPricing {
    inputs: PricingInputs,
    left_meta: InstrumentRuntimeMeta,
    right_meta: InstrumentRuntimeMeta,
    left_fx: FxValuationEvidence,
    right_fx: FxValuationEvidence,
}

#[derive(Clone)]
struct PricedCandidate {
    candidate: Candidate,
    pricing: PreparedPricing,
    admission: EntryAdmission,
}

pub struct EnginePulse {
    pub reference_heartbeat: bool,
    pub opportunity_heartbeat: bool,
    pub reference_ready_scopes: Vec<ScopeKey>,
}

/// Books and FX pairs that currently pass every usability gate.
#[derive(Clone, Copy)]
pub struct UsableMarkets<'a> {
    pub books: &'a BTreeSet<BookKey>,
    pub fx_pairs: &'a BTreeSet<FxPair>,
}

pub struct PaperStrategyEngine {
    run_id: String,
    run_start_utc_ns: i128,
    effective: EffectiveConfig,
    calendar: NyseCalendar,
    metadata: BTreeMap<BookKey, InstrumentRuntimeMeta>,
    venue_terms: BTreeMap<Venue, VenuePricingTerms>,
    reference: ReferenceBasisEstimator,
    episodes: OpportunityEpisodeEngine,
    valuator: StablecoinValuator,
    next_reference_tick_id: u64,
}

impl PaperStrategyEngine {
    pub fn new(
        config_dir: &Path,
        run_id: impl Into<String>,
        run_start_utc_ns: i128,
        effective: EffectiveConfig,
        valuator: StablecoinValuator,
    ) -> Result<Self> {
        let run_id = run_id.into();
        let registry = load_registry_from_dir(config_dir).with_context(|| {
            format!("load paper pricing metadata from {}", config_dir.display())
        })?;
        let metadata = load_metadata(&registry)?;
        let calendar_path = config_dir.join(nyse_calendar_rel_path(run_start_utc_ns));
        let calendar = load_nyse_calendar(&calendar_path).with_context(|| {
            format!(
                "load versioned NYSE calendar {} for the run-start year \
                 (commit config/calendars/nyse_<year>.json when a new year begins)",
                calendar_path.display()
            )
        })?;
        let reference_cfg = ReferenceConfig {
            mode: effective.config.reference.mode,
            run_start: MonotonicNs::ZERO,
            model_version: effective.config.model_version.clone(),
            bootstrap_samples: effective.config.reference.bootstrap_samples,
            full_transition_samples: effective.config.reference.full_transition_samples,
            rolling_window: MonotonicNs(effective.config.reference.rolling_window_ms * 1_000_000),
            max_move_bps_per_minute: effective.config.reference.max_move_bps_per_minute,
        };
        let venue_terms =
            BTreeMap::from(Venue::ALL.map(|venue| (venue, effective.venue_terms(venue))));
        Ok(Self {
            run_id: run_id.clone(),
            run_start_utc_ns,
            effective,
            calendar,
            metadata,
            venue_terms,
            reference: ReferenceBasisEstimator::new(reference_cfg),
            episodes: OpportunityEpisodeEngine::new(run_id),
            valuator,
            next_reference_tick_id: 1,
        })
    }

    pub fn schedule_reference_ticks(
        &mut self,
        service: &mut PaperMvpService,
        through: MonotonicNs,
    ) -> Result<Vec<ReferenceSampleTick>> {
        let mut scheduled = Vec::new();
        loop {
            let tick =
                ReferenceSampleTick::anchored(MonotonicNs::ZERO, self.next_reference_tick_id)?;
            if tick.economic_time > through {
                break;
            }
            service.on_timer(TimerEvent::ReferenceTick {
                economic_time: tick.economic_time,
                id: format!("reference:{}", tick.id),
                scopes: all_core_scopes(),
            })?;
            self.next_reference_tick_id = self.next_reference_tick_id.saturating_add(1);
            scheduled.push(tick);
        }
        Ok(scheduled)
    }

    pub fn process(
        &mut self,
        execution: &mut PaperExecutionPort,
        trace: &SequencerTrace,
        ticks: &[ReferenceSampleTick],
        usable: UsableMarkets<'_>,
        at: MonotonicNs,
    ) -> Result<EnginePulse> {
        let UsableMarkets {
            books: usable_books,
            fx_pairs: usable_fx_pairs,
        } = usable;
        for tick in ticks {
            self.process_reference_tick(
                trace.before_time(tick.economic_time),
                *tick,
                execution,
                usable_books,
                usable_fx_pairs,
            )?;
        }
        let mut opportunity_heartbeat = false;
        for batch in trace.batches() {
            let bundle = trace.before_time(batch.time);
            let session = self.session_at(batch.time);
            let mut observations = Vec::new();
            let mut priced = HashMap::new();
            let mut signed_basis_by_scope = HashMap::new();
            for scope in batch.scopes() {
                let reference_scope = ReferenceScope::new(scope.ticker, scope.pair, session);
                let Some(reference_basis) = self
                    .reference
                    .state(&reference_scope)
                    .and_then(|state| state.applied_reference_bps)
                else {
                    continue;
                };
                for direction in [Direction::SellLeftBuyRight, Direction::BuyLeftSellRight] {
                    let Some(prepared) = self.pricing_inputs(
                        bundle,
                        *scope,
                        direction,
                        reference_basis,
                        usable,
                        batch.time,
                    ) else {
                        continue;
                    };
                    let signed_basis = signed_mid_basis(&prepared.inputs);
                    if let Some(value) = signed_basis {
                        signed_basis_by_scope.insert(*scope, value);
                    }
                    let candidate = price_candidate(&prepared.inputs, direction)?;
                    let admission = if candidate.market_eligible_10k {
                        let requirements = self
                            .entry_requirements(*scope, &candidate)
                            .context("eligible 10k candidate must have entry notionals")?;
                        execution.ledger().entry_admission(
                            &self.run_id,
                            scope.ticker,
                            requirements,
                        )?
                    } else {
                        EntryAdmission {
                            account_available: true,
                            mutex_available: true,
                        }
                    };
                    priced.insert(
                        (*scope, direction),
                        PricedCandidate {
                            candidate: candidate.clone(),
                            pricing: prepared.clone(),
                            admission,
                        },
                    );
                    observations.push(EpisodeObservation {
                        scope: *scope,
                        session,
                        candidate,
                        reference_basis_bps: reference_basis,
                        signed_mid_basis_bps: signed_basis,
                        account_available: admission.account_available,
                        mutex_available: admission.mutex_available,
                        survived_execution_latency: None,
                    });
                }
            }
            for (trade_id, scope) in execution.open_trade_scopes() {
                // An unrelated batch has no quote for this trade. Preserve
                // the max-hold check without treating absence as a lost edge.
                if !batch.scopes().contains(&scope) {
                    execution.signal_exit_if_max_hold_data_invalid(&trade_id, batch.time)?;
                    continue;
                }
                let edge_is_eligible = execution
                    .trade(&trade_id)
                    .and_then(|trade| priced.get(&(scope, trade.direction)))
                    .is_some_and(|priced| priced.candidate.market_eligible_10k);
                if !edge_is_eligible {
                    execution.signal_exit_if_edge_invalid(&trade_id, batch.time)?;
                } else if let Some(basis) = signed_basis_by_scope.get(&scope).copied() {
                    execution.signal_exit(&trade_id, basis, batch.time)?;
                } else {
                    execution.signal_exit_if_max_hold_data_invalid(&trade_id, batch.time)?;
                }
            }

            let result = self.episodes.evaluate_batch(EpisodeBatch {
                batch_id: batch.id().clone(),
                observations,
                run_stopping: execution.is_stopping(),
            });
            self.persist_episode_transitions(&result.transitions, execution)?;
            for entry in result.entry_attempts {
                if let Some(priced) = priced.get(&(entry.scope, entry.direction)) {
                    self.commit_entry(entry, priced, batch.time, execution)?;
                }
            }
            opportunity_heartbeat = true;
        }
        Ok(EnginePulse {
            reference_heartbeat: !ticks.is_empty(),
            opportunity_heartbeat,
            reference_ready_scopes: self.reference_ready_scopes(at),
        })
    }

    fn process_reference_tick(
        &mut self,
        bundle: &BeforeTimeBundle,
        tick: ReferenceSampleTick,
        execution: &PaperExecutionPort,
        usable_books: &BTreeSet<BookKey>,
        usable_fx_pairs: &BTreeSet<FxPair>,
    ) -> Result<()> {
        let session = self.session_at(tick.economic_time);
        let scopes = all_core_scopes();
        let mut records = Vec::with_capacity(scopes.len());
        for scope in scopes {
            let reference_scope = ReferenceScope::new(scope.ticker, scope.pair, session);
            let basis = self.basis_from_bundle(bundle, scope, usable_books, usable_fx_pairs);
            let snapshot = self
                .reference
                .on_sample_tick(reference_scope, tick, basis)?;
            records.push(ReferenceSnapshotRecord {
                snapshot_id: format!(
                    "reference:{}:{:?}:{:?}:{}",
                    self.run_id, scope.pair, scope.ticker, tick.id
                ),
                run_id: self.run_id.clone(),
                scope_key: format!("{:?}:{:?}", scope.pair, scope.ticker),
                session: session as u8,
                tick_id: tick.id.to_string(),
                sample_count: snapshot.valid_samples,
                applied_reference_bps: snapshot.applied_reference_bps,
                payload_json: json!({
                    "ready": snapshot.ready,
                    "readiness": format!("{:?}", snapshot.readiness),
                    "seed_source": snapshot.seed_source.map(|value| format!("{value:?}")),
                    "rolling_median_bps": snapshot.rolling_median_bps,
                    "rolling_mad_bps": snapshot.rolling_mad_bps,
                    "target_reference_bps": snapshot.target_reference_bps,
                    "before_time_monotonic_ns": bundle.economic_time().0,
                })
                .to_string(),
            });
        }
        // One transaction per tick: 18 per-row autocommits (one fsync each
        // under synchronous=FULL) collapse into a single durable commit.
        execution.ledger().write_reference_snapshots(records)?;
        Ok(())
    }

    fn pricing_inputs(
        &self,
        bundle: &BeforeTimeBundle,
        scope: ScopeKey,
        direction: Direction,
        reference_basis_bps: Decimal,
        usable: UsableMarkets<'_>,
        at: MonotonicNs,
    ) -> Option<PreparedPricing> {
        let UsableMarkets {
            books: usable_books,
            fx_pairs: usable_fx_pairs,
        } = usable;
        let (left, right) = scope.pair.venues();
        let left_key = BookKey::new(left, scope.ticker);
        let right_key = BookKey::new(right, scope.ticker);
        let left_book = bundle.book(&left_key)?.clone();
        let right_book = bundle.book(&right_key)?.clone();
        if bundle.trust_version(TrustKey::Book(left_key)).is_none()
            || bundle.trust_version(TrustKey::Book(right_key)).is_none()
            || !usable_books.contains(&left_key)
            || !usable_books.contains(&right_key)
        {
            return None;
        }
        let left_meta = self.metadata.get(&left_key)?.clone();
        let right_meta = self.metadata.get(&right_key)?.clone();
        let (left_side, right_side) = match direction {
            Direction::SellLeftBuyRight => (Side::Sell, Side::Buy),
            Direction::BuyLeftSellRight => (Side::Buy, Side::Sell),
        };
        let left_fx = self.bundle_fx_evidence(bundle, left, left_side, usable_fx_pairs, at)?;
        let right_fx = self.bundle_fx_evidence(bundle, right, right_side, usable_fx_pairs, at)?;
        Some(PreparedPricing {
            inputs: PricingInputs {
                left: PricingLegInput {
                    venue: left,
                    book: left_book,
                    metadata: left_meta.pricing,
                    fx: left_fx.clone(),
                },
                right: PricingLegInput {
                    venue: right,
                    book: right_book,
                    metadata: right_meta.pricing,
                    fx: right_fx.clone(),
                },
                reference_basis_bps,
                observation_time_ms: self.wall_ms(at),
                max_hold_ms: self.effective.config.max_hold_ms,
                venue_terms: self.venue_terms.clone(),
                funding: funding_calendar(
                    self.wall_ms(at),
                    self.effective.config.max_hold_ms,
                    &self.effective,
                ),
                latency_failure_reserve_bps: self.effective.config.latency_failure_reserve_bps,
            },
            left_meta,
            right_meta,
            left_fx,
            right_fx,
        })
    }

    fn basis_from_bundle(
        &self,
        bundle: &BeforeTimeBundle,
        scope: ScopeKey,
        usable_books: &BTreeSet<BookKey>,
        usable_fx_pairs: &BTreeSet<FxPair>,
    ) -> Option<Decimal> {
        let (left, right) = scope.pair.venues();
        let left_key = BookKey::new(left, scope.ticker);
        let right_key = BookKey::new(right, scope.ticker);
        let left_book = bundle.book(&left_key)?;
        let right_book = bundle.book(&right_key)?;
        if bundle.trust_version(TrustKey::Book(left_key)).is_none()
            || bundle.trust_version(TrustKey::Book(right_key)).is_none()
            || !usable_books.contains(&left_key)
            || !usable_books.contains(&right_key)
        {
            return None;
        }
        let at = bundle.economic_time();
        let left_fx = self.bundle_fx_evidence(bundle, left, Side::Sell, usable_fx_pairs, at)?;
        let right_fx = self.bundle_fx_evidence(bundle, right, Side::Sell, usable_fx_pairs, at)?;
        let left_mid = book_mid(left_book)? * fx_mid(&left_fx);
        let right_mid = book_mid(right_book)? * fx_mid(&right_fx);
        Some(BPS * (left_mid / right_mid - Decimal::ONE))
    }

    fn bundle_fx_evidence(
        &self,
        bundle: &BeforeTimeBundle,
        venue: Venue,
        side: Side,
        usable_fx_pairs: &BTreeSet<FxPair>,
        at: MonotonicNs,
    ) -> Option<FxValuationEvidence> {
        let evidence = self
            .valuator
            .evidence_at(
                venue,
                side,
                at,
                true,
                MonotonicNs(
                    self.effective
                        .config
                        .gates
                        .fx_freshness_ms
                        .saturating_mul(1_000_000),
                ),
            )
            .ok()?;
        if self.valuator.mode() == StablecoinUsdMode::Parity {
            return Some(evidence);
        }
        let pair = evidence.pair();
        if !usable_fx_pairs.contains(&pair) {
            return None;
        }
        bundle.trust_version(TrustKey::Fx(pair))?;
        let state = bundle.fx_state(pair)?;
        (evidence.version() == Some(state.version)).then_some(evidence)
    }

    fn commit_entry(
        &self,
        entry: EntryCandidate,
        priced: &PricedCandidate,
        at: MonotonicNs,
        execution: &mut PaperExecutionPort,
    ) -> Result<()> {
        let candidate = &priced.candidate;
        let bucket = &candidate.buckets[&Capacity::Usd10k];
        let requirements = self
            .entry_requirements(entry.scope, candidate)
            .context("entry candidate must have reserve requirements")?;
        let (left, right) = entry.venues;
        let left_terms = self.venue_terms[&left];
        let right_terms = self.venue_terms[&right];
        let (left_side, right_side) = match entry.direction {
            Direction::SellLeftBuyRight => (Side::Sell, Side::Buy),
            Direction::BuyLeftSellRight => (Side::Buy, Side::Sell),
        };
        let trade_id = format!("trade:{}", entry.episode_id);
        let intent = |venue: Venue, side: Side, terms: VenuePricingTerms, suffix: &str| {
            let deadline =
                at.0.saturating_add(terms.latency_ms.saturating_mul(1_000_000));
            IntentRecord {
                intent_id: format!("{trade_id}:entry:{suffix}"),
                leg_id: format!("{trade_id}:leg:{suffix}"),
                venue,
                side,
                kind: IntentKind::Open,
                quantity: entry.quantity,
                t0_monotonic_ns: at.0,
                deadline_monotonic_ns: deadline,
                configured_latency_ms: terms.latency_ms,
            }
        };
        let intents = [
            intent(left, left_side, left_terms, "left"),
            intent(right, right_side, right_terms, "right"),
        ];
        let frozen_reference = self
            .reference
            .freeze_for_entry(ReferenceScope::new(
                entry.scope.ticker,
                entry.scope.pair,
                entry.session,
            ))?
            .reference_basis_at_entry_bps;
        let left_sweep = bucket
            .entry_left
            .as_ref()
            .context("committed entry is missing left sweep evidence")?;
        let right_sweep = bucket
            .entry_right
            .as_ref()
            .context("committed entry is missing right sweep evidence")?;
        let decision = EntryDecisionEvidence {
            decision_id: format!("decision:{trade_id}"),
            economic_time_ns: at.0,
            wall_time_ms: self.wall_ms(at),
            scope: entry.scope,
            session: entry.session as u8,
            reference_mode: self.effective.config.reference.mode,
            applied_reference_basis_bps: frozen_reference,
            target_quantity: entry.quantity,
            decision_risk_notional_usd: bucket.decision_risk_notional_usd,
            gross_convergence_capture_bps: required_decimal(
                bucket.gross_convergence_capture_bps,
                "gross convergence capture",
            )?,
            open_taker_fees_bps: required_decimal(bucket.open_taker_fees_bps, "open taker fees")?,
            reserved_close_taker_fees_bps: required_decimal(
                bucket.reserved_close_taker_fees_bps,
                "reserved close taker fees",
            )?,
            exit_liquidity_reserve_bps: required_decimal(
                bucket.exit_liquidity_reserve_bps,
                "exit liquidity reserve",
            )?,
            latency_failure_reserve_bps: required_decimal(
                bucket.latency_failure_reserve_bps,
                "latency failure reserve",
            )?,
            funding_reserve_bps: required_decimal(bucket.funding_reserve_bps, "funding reserve")?,
            candidate_net_bps: required_decimal(bucket.candidate_net_bps, "candidate net edge")?,
            account_available: priced.admission.account_available,
            mutex_available: priced.admission.mutex_available,
            legs: [
                build_decision_leg(
                    &intents[0],
                    &priced.pricing.inputs.left,
                    &priced.pricing.left_meta,
                    priced.pricing.left_fx.clone(),
                    left_sweep,
                )?,
                build_decision_leg(
                    &intents[1],
                    &priced.pricing.inputs.right,
                    &priced.pricing.right_meta,
                    priced.pricing.right_fx.clone(),
                    right_sweep,
                )?,
            ],
        };
        let commit = EntryCommit {
            run_id: self.run_id.clone(),
            episode_id: entry.episode_id,
            trade_id: trade_id.clone(),
            ticker: entry.scope.ticker,
            direction: entry.direction,
            quantity: entry.quantity,
            decision_risk_notional_usd: bucket.decision_risk_notional_usd,
            frozen_reference_bps: frozen_reference,
            committed_at_ms: self.wall_ms(at),
            left_reserve_usd: requirements[0].1,
            right_reserve_usd: requirements[1].1,
            decision,
            intents,
        };
        match execution.commit_entry(commit) {
            Ok(()) => Ok(()),
            Err(paper_mvp::ExecutionError::Ledger(LedgerError::InsufficientCapital { .. }))
            | Err(paper_mvp::ExecutionError::Ledger(LedgerError::MutexConflict { .. })) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    fn entry_requirements(
        &self,
        scope: ScopeKey,
        candidate: &Candidate,
    ) -> Option<[(Venue, Decimal); 2]> {
        let bucket = &candidate.buckets[&Capacity::Usd10k];
        let left_notional = bucket.entry_notional_left_usd?;
        let right_notional = bucket.entry_notional_right_usd?;
        let (left, right) = scope.pair.venues();
        let reserve = |notional: Decimal, terms: VenuePricingTerms| {
            notional.abs() * (Decimal::ONE + Decimal::TWO * terms.taker_fee_bps / BPS)
        };
        Some([
            (left, reserve(left_notional, self.venue_terms[&left])),
            (right, reserve(right_notional, self.venue_terms[&right])),
        ])
    }

    fn persist_episode_transitions(
        &self,
        transitions: &[paper_mvp::EpisodeTransition],
        execution: &PaperExecutionPort,
    ) -> Result<()> {
        for transition in transitions {
            let episode = self
                .episodes
                .active_episodes()
                .chain(self.episodes.completed_episodes())
                .find(|episode| episode.id == transition.episode_id)
                .context("episode transition must resolve to aggregate")?;
            execution
                .ledger()
                .upsert_opportunity_episode(episode_record(
                    &self.run_id,
                    episode,
                    self.run_start_utc_ns,
                    transition.kind,
                ))?;
        }
        Ok(())
    }

    fn reference_ready_scopes(&self, at: MonotonicNs) -> Vec<ScopeKey> {
        let session = self.session_at(at);
        all_core_scopes()
            .into_iter()
            .filter(|scope| {
                self.reference
                    .state(&ReferenceScope::new(scope.ticker, scope.pair, session))
                    .is_some_and(|state| state.applied_reference_bps.is_some())
            })
            .collect()
    }

    fn session_at(&self, at: MonotonicNs) -> MarketSession {
        let utc_ns = self.run_start_utc_ns.saturating_add(i128::from(at.0));
        let seconds = i64::try_from(utc_ns.div_euclid(1_000_000_000)).unwrap_or(i64::MAX);
        let nanos = u32::try_from(utc_ns.rem_euclid(1_000_000_000)).unwrap_or_default();
        let utc =
            DateTime::<Utc>::from_timestamp(seconds, nanos).unwrap_or(DateTime::<Utc>::UNIX_EPOCH);
        match classify_session(utc, &self.calendar) {
            SessionKind::PreMarket => MarketSession::PreMarket,
            SessionKind::Regular => MarketSession::Regular,
            SessionKind::PostMarket => MarketSession::PostMarket,
            SessionKind::OvernightClosed => MarketSession::OvernightClosed,
            SessionKind::Weekend => MarketSession::Weekend,
        }
    }

    fn wall_ms(&self, at: MonotonicNs) -> i64 {
        let wall_ns = self.run_start_utc_ns.saturating_add(i128::from(at.0));
        i64::try_from(wall_ns / 1_000_000).unwrap_or(i64::MAX)
    }
}

fn required_decimal(value: Option<Decimal>, field: &'static str) -> Result<Decimal> {
    value.with_context(|| format!("committed entry is missing {field}"))
}

fn build_decision_leg(
    intent: &IntentRecord,
    pricing: &PricingLegInput,
    metadata: &InstrumentRuntimeMeta,
    fx: FxValuationEvidence,
    sweep: &EntrySweepEvidence,
) -> Result<EntryDecisionLegEvidence> {
    anyhow::ensure!(
        intent.venue == pricing.venue,
        "intent venue {:?} does not match pricing venue {:?}",
        intent.venue,
        pricing.venue
    );
    anyhow::ensure!(
        metadata.fx_pair == fx.pair(),
        "metadata FX pair {:?} does not match decision FX pair {:?}",
        metadata.fx_pair,
        fx.pair()
    );
    anyhow::ensure!(
        metadata.pricing == pricing.metadata,
        "runtime pricing metadata changed before decision evidence was committed"
    );
    anyhow::ensure!(
        pricing.fx == fx,
        "pricing FX evidence changed before decision evidence was committed"
    );
    anyhow::ensure!(
        pricing
            .book
            .admission_time()
            .is_some_and(|time| time.0 < intent.t0_monotonic_ns),
        "decision book must be a strict predecessor of entry economic time"
    );
    anyhow::ensure!(
        fx.admission_time()
            .is_none_or(|admission| admission.0 < intent.t0_monotonic_ns),
        "public decision FX must be a strict predecessor of entry economic time"
    );
    let selected_fx_rate_usd_per_quote = fx.selected_rate_usd_per_quote();
    anyhow::ensure!(
        sweep.vwap_usd == sweep.vwap_native * selected_fx_rate_usd_per_quote,
        "decision sweep and FX evidence selected rate disagree"
    );

    Ok(EntryDecisionLegEvidence {
        intent_id: intent.intent_id.clone(),
        venue: intent.venue,
        side: intent.side,
        quantity: intent.quantity,
        bids: pricing.book.bids().to_vec(),
        asks: pricing.book.asks().to_vec(),
        book_health: pricing.book.health(),
        book_generation: pricing.book.generation(),
        book_version: pricing.book.version().0,
        book_cursor: pricing.book.cursor(),
        book_source_time_ns: pricing.book.source_time().map(|time| time.0),
        book_source_utc_ns: pricing.book.source_utc_ns(),
        book_admission_time_ns: pricing.book.admission_time().map(|time| time.0),
        quote_asset: metadata.quote_asset.clone(),
        lot_size: metadata.pricing.lot_size,
        min_quantity: metadata.pricing.min_quantity,
        min_notional_usd: metadata.pricing.min_notional_usd,
        fx_evidence: fx,
        vwap_native: sweep.vwap_native,
        vwap_usd: sweep.vwap_usd,
        notional_native: sweep.notional_native,
        notional_usd: sweep.notional_usd,
        worst_price_native: sweep.worst_price_native,
        limit_price_native: sweep.worst_price_native,
    })
}

/// Calendar file for the run-start year: `calendars/nyse_<year>.json`.
///
/// A run that crosses New Year keeps classifying with its start-year calendar
/// (same single-file model as before, now resolved instead of hardcoded).
fn nyse_calendar_rel_path(run_start_utc_ns: i128) -> String {
    use chrono::Datelike;
    let seconds = i64::try_from(run_start_utc_ns.div_euclid(1_000_000_000)).unwrap_or(i64::MAX);
    let year = DateTime::<Utc>::from_timestamp(seconds, 0)
        .unwrap_or(DateTime::<Utc>::UNIX_EPOCH)
        .year();
    format!("calendars/nyse_{year}.json")
}

fn load_metadata(
    registry: &InstrumentRegistry,
) -> Result<BTreeMap<BookKey, InstrumentRuntimeMeta>> {
    let mut result = BTreeMap::new();
    for venue in Venue::ALL {
        for ticker in Ticker::ALL {
            let listing = registry
                .listing(venue_code(venue), ticker_code(ticker))
                .with_context(|| format!("missing pricing metadata for {venue:?}/{ticker:?}"))?;
            let fx_pair = match listing.quote_asset.as_str() {
                "USDC" => FxPair::UsdcUsd,
                "USDT" => FxPair::UsdtUsd,
                value => anyhow::bail!("unsupported paper quote asset {value}"),
            };
            result.insert(
                BookKey::new(venue, ticker),
                InstrumentRuntimeMeta {
                    pricing: InstrumentPricingMeta::new(
                        listing.lot_size,
                        listing.lot_size,
                        listing.min_notional.unwrap_or(Decimal::ZERO),
                    ),
                    fx_pair,
                    quote_asset: listing.quote_asset.clone(),
                },
            );
        }
    }
    Ok(result)
}

fn funding_calendar(
    now_ms: i64,
    horizon_ms: u64,
    effective: &EffectiveConfig,
) -> FundingCalendarSnapshot {
    let end_ms = now_ms.saturating_add(i64::try_from(horizon_ms).unwrap_or(i64::MAX));
    let mut settlements = BTreeMap::new();
    for venue in Venue::ALL {
        let interval_ms =
            i64::try_from(effective.config.venue(venue).funding_interval_ms).unwrap_or(i64::MAX);
        let next = (now_ms.div_euclid(interval_ms) + 1).saturating_mul(interval_ms);
        settlements.insert(
            venue,
            (next <= end_ms).then_some(next).into_iter().collect(),
        );
    }
    FundingCalendarSnapshot::available(settlements)
}

fn book_mid(book: &paper_mvp::BookState) -> Option<Decimal> {
    Some((book.bids().first()?.price + book.asks().first()?.price) / Decimal::TWO)
}

fn signed_mid_basis(inputs: &PricingInputs) -> Option<Decimal> {
    let left = book_mid(&inputs.left.book)? * fx_mid(&inputs.left.fx);
    let right = book_mid(&inputs.right.book)? * fx_mid(&inputs.right.fx);
    Some(BPS * (left / right - Decimal::ONE))
}

fn fx_mid(evidence: &FxValuationEvidence) -> Decimal {
    evidence.public_bid_ask().map_or_else(
        || evidence.selected_rate_usd_per_quote(),
        |(bid, ask)| (bid + ask) / Decimal::TWO,
    )
}

fn wall_ms(run_start_utc_ns: i128, at: MonotonicNs) -> i64 {
    let value = run_start_utc_ns / 1_000_000 + i128::from(at.0 / 1_000_000);
    i64::try_from(value).unwrap_or(i64::MAX)
}

fn episode_record(
    run_id: &str,
    episode: &OpportunityEpisode,
    run_start_utc_ns: i128,
    transition: paper_mvp::EpisodeTransitionKind,
) -> OpportunityEpisodeRecord {
    let ended = matches!(transition, paper_mvp::EpisodeTransitionKind::Ended);
    OpportunityEpisodeRecord {
        episode_id: episode.id.clone(),
        run_id: run_id.to_owned(),
        scope_key: format!("{:?}:{:?}", episode.key.pair, episode.key.ticker),
        direction: episode.key.direction as u8,
        status: if ended { "Ended" } else { "Active" }.into(),
        started_at_ms: wall_ms(run_start_utc_ns, episode.first_seen_at),
        ended_at_ms: ended.then(|| wall_ms(run_start_utc_ns, episode.last_seen_at)),
        payload_json: json!({
            "session": format!("{:?}", episode.key.session),
            "reference_basis_at_start_bps": episode.reference_basis_at_start_bps,
            "start_edge_bps": episode.start_edge_bps,
            "max_edge_bps": episode.max_edge_bps,
            "end_edge_bps": episode.end_edge_bps,
            "profitable_duration_ms": episode.profitable_duration_ms,
            "executable_duration_ms": episode.executable_duration_ms,
            "time_to_half_reversion_ms": episode.time_to_half_reversion_ms,
            "time_to_reference_ms": episode.time_to_reference_ms,
            "survived_execution_latency": episode.survived_execution_latency,
            "produced_trade": episode.produced_trade,
            "not_traded_reason": episode.not_traded_reason.map(|value| format!("{value:?}")),
        })
        .to_string(),
    }
}

const fn venue_code(venue: Venue) -> &'static str {
    match venue {
        Venue::HyperliquidXyz => "hyperliquid_xyz",
        Venue::LighterStandard => "lighter_standard",
        Venue::Grvt => "grvt",
    }
}

const fn ticker_code(ticker: Ticker) -> &'static str {
    match ticker {
        Ticker::Nvda => "NVDA",
        Ticker::Tsla => "TSLA",
        Ticker::Msft => "MSFT",
        Ticker::Mu => "MU",
        Ticker::Sndk => "SNDK",
        Ticker::Crcl => "CRCL",
    }
}

#[cfg(test)]
mod calendar_path_tests {
    use super::nyse_calendar_rel_path;

    const NS_PER_SEC: i128 = 1_000_000_000;

    #[test]
    fn resolves_year_from_run_start() {
        // 2026-07-26T00:00:00Z
        assert_eq!(
            nyse_calendar_rel_path(1_784_937_600 * NS_PER_SEC),
            "calendars/nyse_2026.json"
        );
        // 2027-01-01T00:00:00Z
        assert_eq!(
            nyse_calendar_rel_path(1_798_761_600 * NS_PER_SEC),
            "calendars/nyse_2027.json"
        );
    }

    #[test]
    fn degenerate_timestamps_fall_back_to_epoch_year() {
        assert_eq!(nyse_calendar_rel_path(0), "calendars/nyse_1970.json");
    }
}

#[cfg(test)]
mod decision_evidence_tests {
    use super::{build_decision_leg, InstrumentRuntimeMeta};
    use paper_mvp::{
        ns, BookIngress, BookKey, BookState, BookUpdate, CanonicalPair, EntrySweepEvidence, FxBbo,
        FxIngress, FxPair, FxValuationEvidence, InstrumentPricingMeta, IntentKind, IntentRecord,
        Level, PaperMvpConfig, PaperMvpService, PricingLegInput, ScopeKey, Side, StablecoinUsdMode,
        StablecoinValuator, StateVersion, Ticker, TrustIngress, TrustKey, TrustState, Venue,
    };
    use rust_decimal_macros::dec;
    use std::collections::BTreeSet;

    #[test]
    fn decision_leg_preserves_exact_book_fx_sweep_and_limit() {
        let key = BookKey::new(Venue::Grvt, Ticker::Sndk);
        let mut book = BookState::new(key);
        book.apply_snapshot(
            BookUpdate::snapshot(
                4,
                19,
                vec![Level::new(dec!(1099), dec!(10))],
                vec![
                    Level::new(dec!(1100), dec!(1)),
                    Level::new(dec!(1101), dec!(2)),
                ],
            )
            .with_source_times(1_000_000_090, ns(90)),
            ns(95),
        )
        .unwrap();
        let metadata = InstrumentRuntimeMeta {
            pricing: InstrumentPricingMeta::new(dec!(0.1), dec!(0.1), dec!(1)),
            fx_pair: FxPair::UsdtUsd,
            quote_asset: "USDT".into(),
        };
        let fx = FxValuationEvidence::Public {
            pair: FxPair::UsdtUsd,
            version: StateVersion(7),
            source_time: Some(ns(89)),
            source_utc_ns: Some(1_000_000_089),
            admission_time: ns(94),
            bid_usd_per_quote: dec!(0.999),
            ask_usd_per_quote: dec!(1.001),
            selected_rate_usd_per_quote: dec!(1.001),
        };
        let pricing = PricingLegInput {
            venue: Venue::Grvt,
            book,
            metadata: metadata.pricing,
            fx: fx.clone(),
        };
        let intent = IntentRecord {
            intent_id: "sndk-grvt-entry".into(),
            leg_id: "sndk-grvt".into(),
            venue: Venue::Grvt,
            side: Side::Buy,
            kind: IntentKind::Open,
            quantity: dec!(3),
            t0_monotonic_ns: 100,
            deadline_monotonic_ns: 50_000_100,
            configured_latency_ms: 50,
        };
        let sweep = EntrySweepEvidence {
            vwap_native: dec!(1100.6666666666666666666666667),
            vwap_usd: dec!(1101.7673333333333333333333334),
            notional_native: dec!(3302),
            notional_usd: dec!(3305.302),
            worst_price_native: dec!(1101),
        };

        let evidence = build_decision_leg(&intent, &pricing, &metadata, fx, &sweep).unwrap();

        assert_eq!(evidence.bids, pricing.book.bids());
        assert_eq!(evidence.asks, pricing.book.asks());
        assert_eq!(evidence.book_generation, Some(4));
        assert_eq!(evidence.book_cursor, Some(19));
        assert_eq!(evidence.book_version, 1);
        assert_eq!(evidence.book_source_time_ns, Some(90));
        assert_eq!(evidence.book_admission_time_ns, Some(95));
        assert_eq!(evidence.fx_evidence.version(), Some(StateVersion(7)));
        assert_eq!(evidence.fx_evidence.admission_time(), Some(ns(94)));
        assert_eq!(
            evidence.fx_evidence.selected_rate_usd_per_quote(),
            dec!(1.001)
        );
        assert_eq!(evidence.worst_price_native, dec!(1101));
        assert_eq!(evidence.limit_price_native, dec!(1101));
    }

    #[test]
    fn pricing_and_decision_evidence_use_strict_predecessor_not_same_time_ingress() {
        let config_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
        let config_text = std::fs::read_to_string(config_dir.join("paper_mvp.toml"))
            .unwrap()
            .replace(
                "stablecoin_usd_mode = \"parity\"",
                "stablecoin_usd_mode = \"public_fx\"",
            );
        let effective = PaperMvpConfig::from_toml_str(&config_text).unwrap();
        let valuator = StablecoinValuator::new(StablecoinUsdMode::PublicFx);
        let engine = super::PaperStrategyEngine::new(
            &config_dir,
            "strict-predecessor",
            1_767_225_600_000_000_000,
            effective,
            valuator.clone(),
        )
        .unwrap();
        let mut service = PaperMvpService::new();
        let scope = ScopeKey::new(CanonicalPair::GrvtLighterStandard, Ticker::Sndk);
        let left_key = BookKey::new(Venue::Grvt, Ticker::Sndk);
        let right_key = BookKey::new(Venue::LighterStandard, Ticker::Sndk);
        for (key, bid, ask) in [
            (left_key, dec!(1099), dec!(1100)),
            (right_key, dec!(1130), dec!(1131)),
        ] {
            service
                .ingest_book(BookIngress::new(
                    ns(90),
                    key,
                    BookUpdate::snapshot(
                        1,
                        1,
                        vec![Level::new(bid, dec!(10))],
                        vec![Level::new(ask, dec!(10))],
                    )
                    .with_source_time(ns(89)),
                ))
                .unwrap();
            service
                .ingest_trust(TrustIngress {
                    economic_time: ns(90),
                    key: TrustKey::Book(key),
                    state: TrustState::usable(StateVersion(1)),
                })
                .unwrap();
        }
        for pair in [FxPair::UsdtUsd, FxPair::UsdcUsd] {
            service
                .ingest_fx(FxIngress {
                    economic_time: ns(90),
                    source_time: ns(89),
                    source_utc_ns: Some(89),
                    pair,
                    version: StateVersion(1),
                })
                .unwrap();
            service
                .ingest_trust(TrustIngress {
                    economic_time: ns(90),
                    key: TrustKey::Fx(pair),
                    state: TrustState::usable(StateVersion(1)),
                })
                .unwrap();
            valuator
                .record_public_mark(
                    pair,
                    StateVersion(1),
                    ns(89),
                    Some(89),
                    ns(90),
                    FxBbo::usd(),
                )
                .unwrap();
        }
        service.pump_through(ns(90)).unwrap();

        for (key, bid, ask) in [
            (left_key, dec!(1199), dec!(1200)),
            (right_key, dec!(1230), dec!(1231)),
        ] {
            service
                .ingest_book(BookIngress::new(
                    ns(100),
                    key,
                    BookUpdate::snapshot(
                        1,
                        2,
                        vec![Level::new(bid, dec!(10))],
                        vec![Level::new(ask, dec!(10))],
                    )
                    .with_source_time(ns(99)),
                ))
                .unwrap();
            service
                .ingest_trust(TrustIngress {
                    economic_time: ns(100),
                    key: TrustKey::Book(key),
                    state: TrustState::usable(StateVersion(2)),
                })
                .unwrap();
        }
        for pair in [FxPair::UsdtUsd, FxPair::UsdcUsd] {
            service
                .ingest_fx(FxIngress {
                    economic_time: ns(100),
                    source_time: ns(99),
                    source_utc_ns: Some(99),
                    pair,
                    version: StateVersion(2),
                })
                .unwrap();
            service
                .ingest_trust(TrustIngress {
                    economic_time: ns(100),
                    key: TrustKey::Fx(pair),
                    state: TrustState::usable(StateVersion(2)),
                })
                .unwrap();
            valuator
                .record_public_mark(
                    pair,
                    StateVersion(2),
                    ns(99),
                    Some(99),
                    ns(100),
                    FxBbo::new(dec!(1.1), dec!(1.1)),
                )
                .unwrap();
        }
        let trace = service.pump_through_trace(ns(100)).unwrap();
        assert_eq!(
            service.book_state(&left_key).unwrap().asks()[0].price,
            dec!(1200)
        );

        let prepared = engine
            .pricing_inputs(
                trace.before_time(ns(100)),
                scope,
                paper_mvp::Direction::BuyLeftSellRight,
                dec!(0),
                super::UsableMarkets {
                    books: &BTreeSet::from([left_key, right_key]),
                    fx_pairs: &BTreeSet::from([FxPair::UsdtUsd, FxPair::UsdcUsd]),
                },
                ns(100),
            )
            .unwrap();
        assert_eq!(prepared.inputs.left.book.asks()[0].price, dec!(1100));
        assert_eq!(prepared.inputs.right.book.bids()[0].price, dec!(1130));
        assert_eq!(prepared.left_fx.version(), Some(StateVersion(1)));
        assert_eq!(prepared.right_fx.version(), Some(StateVersion(1)));
        assert_eq!(prepared.left_fx.admission_time(), Some(ns(90)));
        assert!(matches!(
            prepared.left_fx,
            FxValuationEvidence::Public {
                source_time: Some(value),
                source_utc_ns: Some(89),
                ..
            } if value == ns(89)
        ));
        assert_eq!(
            prepared.inputs.left.fx.selected_rate_usd_per_quote(),
            dec!(1)
        );
    }
}
