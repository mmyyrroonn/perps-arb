//! PaperMvpRuntime: service, execution, acceptance, health rollups.
//! Extracted verbatim from the former monolithic paper_mvp.rs (T18).

use super::*;

#[derive(serde::Serialize)]
pub(super) struct FeedRollupDiagnostic {
    key: paper_mvp::BookKey,
    book_health: Option<String>,
    generation: Option<u64>,
    cursor: Option<u64>,
    source_age_ms: Option<u64>,
    source_time_is_future: bool,
    source_utc_ns: Option<String>,
    admission_age_ms: Option<u64>,
    max_source_age_ms: u64,
    trust_usable: Option<bool>,
    primary_lane_activity_age_ms: Option<u64>,
    primary_lane_generation: Option<u64>,
    primary_lane_live: bool,
    shadow_lane_activity_age_ms: Option<u64>,
    shadow_lane_generation: Option<u64>,
    shadow_lane_live: bool,
    ws_continuity_status: String,
    readiness_reason: Option<paper_mvp::ReadinessReason>,
}

#[derive(serde::Serialize)]
pub(super) struct FxRollupDiagnostic {
    pair: FxPair,
    source_age_ms: Option<u64>,
    source_time_is_future: bool,
    source_utc_ns: Option<String>,
    admission_age_ms: Option<u64>,
    max_source_age_ms: u64,
    source_age_is_diagnostic_only: bool,
    ws_generation: Option<u64>,
    ws_inbound_activity_age_ms: Option<u64>,
    ws_transport_ready: bool,
    ws_bbo_available_for_generation: bool,
    ws_continuity_status: String,
    trust_usable: Option<bool>,
    readiness_reason: Option<paper_mvp::ReadinessReason>,
}

#[derive(serde::Serialize)]
pub(super) struct ScopeRollupDiagnostic {
    scope: ScopeKey,
    left_book_health: Option<String>,
    right_book_health: Option<String>,
    left_source_age_ms: Option<u64>,
    right_source_age_ms: Option<u64>,
    left_source_time_is_future: bool,
    right_source_time_is_future: bool,
    source_skew_ms: Option<u64>,
    max_source_skew_ms: u64,
    source_synchronized: bool,
    left_trust_usable: Option<bool>,
    right_trust_usable: Option<bool>,
    left_ws_continuity_usable: bool,
    right_ws_continuity_usable: bool,
    readiness_reason: Option<paper_mvp::ReadinessReason>,
}

pub(super) fn publish_book_trust(
    runtime: &mut PaperMvpRuntime,
    key: paper_mvp::BookKey,
    trust_version: &mut u64,
    usable: bool,
    economic_time: MonotonicNs,
) -> Result<()> {
    *trust_version = trust_version.saturating_add(1);
    let version = StateVersion(*trust_version);
    runtime.ingest_trust(TrustIngress {
        economic_time,
        key: TrustKey::Book(key),
        state: if usable {
            paper_mvp::TrustState::usable(version)
        } else {
            paper_mvp::TrustState::unusable(version)
        },
    })?;
    Ok(())
}

/// Public-only paper runtime. It deliberately has no auth, signer, order, or private API field.
pub struct PaperMvpRuntime {
    pub effective_config: EffectiveConfig,
    pub service: PaperMvpService,
    pub execution: PaperExecutionPort,
    valuator: paper_mvp::StablecoinValuator,
    strategy: PaperStrategyEngine,
    acceptance: AcceptanceState,
    pub(super) run_id: String,
    pub(super) started: Instant,
    output_dir: PathBuf,
    run_started_at_ms: i64,
    next_calendar_boundary_ms: i64,
    next_funding_boundary_ms: BTreeMap<Venue, i64>,
    next_health_rollup: MonotonicNs,
    pub(super) ws_continuity: WsContinuityTracker,
    pub(super) fx_ws_continuity: FxWsContinuityTracker,
    shadow_outcome_counts: BTreeMap<paper_mvp::BookKey, ShadowTrustOutcomeHealth>,
    ingress_health: Option<IngressHealth>,
    #[cfg(test)]
    pub(super) pending_pin_sync_audit: Vec<Vec<String>>,
}

#[derive(Clone)]
pub(super) struct PaperMvpFinalizationFallback {
    output_dir: PathBuf,
    run_id: String,
    acceptance: AcceptanceState,
}

impl PaperMvpRuntime {
    pub(super) fn finalization_fallback(&self) -> PaperMvpFinalizationFallback {
        PaperMvpFinalizationFallback {
            output_dir: self.output_dir.clone(),
            run_id: self.run_id.clone(),
            acceptance: self.acceptance.clone(),
        }
    }

    pub fn start(config_dir: &Path, output_dir: &Path) -> Result<Self> {
        Self::start_with_acceptance_target(config_dir, output_dir, Duration::from_secs(3_600))
    }

    pub fn start_with_acceptance_target(
        config_dir: &Path,
        output_dir: &Path,
        acceptance_target: Duration,
    ) -> Result<Self> {
        Self::start_with_acceptance_target_and_writer_delay(
            config_dir,
            output_dir,
            acceptance_target,
            Duration::ZERO,
        )
    }

    #[cfg(test)]
    pub(super) fn start_with_test_writer_delay(
        config_dir: &Path,
        output_dir: &Path,
        acceptance_target: Duration,
        writer_delay: Duration,
    ) -> Result<Self> {
        Self::start_with_acceptance_target_and_writer_delay(
            config_dir,
            output_dir,
            acceptance_target,
            writer_delay,
        )
    }

    fn start_with_acceptance_target_and_writer_delay(
        config_dir: &Path,
        output_dir: &Path,
        acceptance_target: Duration,
        writer_delay: Duration,
    ) -> Result<Self> {
        let started = Instant::now();
        let effective_config = load_effective_config(config_dir)?;
        let transport_config = load_transport_audit_runtime_config(config_dir)?;
        std::fs::create_dir_all(output_dir)
            .with_context(|| format!("create paper output directory {}", output_dir.display()))?;
        #[cfg(debug_assertions)]
        let ledger = if writer_delay.is_zero() {
            paper_mvp::PaperLedgerHandle::writer(output_dir.join("paper.sqlite"))
        } else {
            paper_mvp::PaperLedgerHandle::writer_with_test_commit_delay(
                output_dir.join("paper.sqlite"),
                writer_delay,
            )
        }
        .context("start compact paper ledger writer")?;
        #[cfg(not(debug_assertions))]
        let ledger = {
            let _ = writer_delay;
            paper_mvp::PaperLedgerHandle::writer(output_dir.join("paper.sqlite"))
                .context("start compact paper ledger writer")?
        };
        let wall_now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        let now_ms = wall_now.as_millis();
        let now_ns = i128::try_from(wall_now.as_nanos()).unwrap_or(i128::MAX);
        ledger
            .interrupt_unfinished_runs(i64::try_from(now_ms).unwrap_or(i64::MAX))
            .context("mark unfinished compact paper runs as interrupted")?;
        let run_id = format!("paper-{now_ms}");
        ledger
            .create_run(RunSpec {
                run_id: run_id.clone(),
                started_at_ms: i64::try_from(now_ms).unwrap_or(i64::MAX),
                config_json: serde_json::to_string(&effective_config.config)?,
                config_hash: effective_config.hash_hex.clone(),
                fee_version: effective_config.config.fee_version.clone(),
                latency_model_version: effective_config.config.latency_model_version.clone(),
                reference_model_version: effective_config.config.model_version.clone(),
                stablecoin_usd_mode: effective_config.config.stablecoin_usd_mode,
                effective_model_label: effective_config.config.effective_model_label(),
            })
            .context("create fixed-100k paper run")?;
        let venue_terms =
            BTreeMap::from(Venue::ALL.map(|venue| (venue, effective_config.venue_terms(venue))));
        let valuator =
            paper_mvp::StablecoinValuator::new(effective_config.config.stablecoin_usd_mode);
        let strategy = PaperStrategyEngine::new(
            config_dir,
            run_id.clone(),
            now_ns,
            effective_config.clone(),
            valuator.clone(),
        )?;
        let mut execution =
            PaperExecutionPort::with_ledger_handle(ledger, venue_terms, valuator.clone());
        execution.set_wall_origin_ms(i64::try_from(now_ms).unwrap_or(i64::MAX));
        execution.set_max_hold(ms(effective_config.config.max_hold_ms))?;
        let next_funding_boundary_ms = BTreeMap::from(Venue::ALL.map(|venue| {
            let now = i64::try_from(now_ms).unwrap_or(i64::MAX);
            let interval_ms =
                i64::try_from(effective_config.config.venue(venue).funding_interval_ms)
                    .unwrap_or(i64::MAX);
            (venue, next_funding_boundary(now, interval_ms))
        }));

        let ws_continuity_timeout = MonotonicNs(
            u64::try_from(
                transport_config
                    .freshness
                    .inbound_activity_timeout()
                    .as_nanos(),
            )
            .unwrap_or(u64::MAX),
        );
        let stablecoin_usd_mode = effective_config.config.stablecoin_usd_mode;

        Ok(Self {
            effective_config,
            service: PaperMvpService::new(),
            execution,
            valuator,
            strategy,
            acceptance: {
                let mut state =
                    AcceptanceState::with_target_and_mode(acceptance_target, stablecoin_usd_mode);
                state.set_ledger_healthy(true);
                state.set_funding_calendar_healthy(true);
                state
            },
            run_id,
            started,
            output_dir: output_dir.to_path_buf(),
            run_started_at_ms: i64::try_from(now_ms).unwrap_or(i64::MAX),
            next_calendar_boundary_ms: next_shanghai_midnight(
                i64::try_from(now_ms).unwrap_or(i64::MAX),
            ),
            next_funding_boundary_ms,
            ws_continuity: WsContinuityTracker::new(ws_continuity_timeout),
            fx_ws_continuity: FxWsContinuityTracker::new(ws_continuity_timeout),
            next_health_rollup: ms(60_000),
            shadow_outcome_counts: BTreeMap::new(),
            ingress_health: None,
            #[cfg(test)]
            pending_pin_sync_audit: Vec::new(),
        })
    }

    pub fn set_clock_evidence(&mut self, evidence: ClockAcceptanceEvidence) {
        self.acceptance.set_clock_evidence(evidence);
    }

    pub(super) fn attach_ingress_health(&mut self, health: IngressHealth) {
        self.ingress_health = Some(health);
    }

    pub fn apply_clock_supervisor(&mut self, clock: &ClockSupervisor) {
        let observed_at = Instant::now();
        let consensus = clock.last_consensus();
        let last_refresh_age_ms = u64::try_from(
            observed_at
                .saturating_duration_since(clock.last_success_at())
                .as_millis(),
        )
        .unwrap_or(u64::MAX);
        self.set_clock_evidence(ClockAcceptanceEvidence {
            healthy: clock.status_at(observed_at) == ClockStatus::Healthy,
            source_count: consensus.source_count,
            local_minus_utc_ns: Some(consensus.local_minus_utc_ns),
            uncertainty_ns: Some(consensus.uncertainty_ns),
            last_refresh_age_ms,
            refresh_failures: clock.refresh_failures(),
            discontinuity_count: clock.discontinuity_count(),
        });
    }

    pub fn persist_clock_supervisor(
        &self,
        clock: &ClockSupervisor,
        record_kind: &str,
    ) -> Result<()> {
        let observed_at = Instant::now();
        let consensus = clock.last_consensus();
        let at_ms = self
            .run_started_at_ms
            .saturating_add(i64::try_from(self.elapsed_ns().0 / 1_000_000).unwrap_or(i64::MAX));
        self.execution
            .ledger()
            .write_clock_calibration(ClockCalibrationRecord {
                calibration_id: format!(
                    "{}:clock:{}:{}",
                    self.run_id,
                    record_kind,
                    self.elapsed_ns().0 / 1_000_000
                ),
                run_id: self.run_id.clone(),
                at_ms,
                record_kind: record_kind.into(),
                host: None,
                resolved_ip: None,
                status: format!("{:?}", clock.status_at(observed_at)),
                local_minus_utc_ns: Some(consensus.local_minus_utc_ns),
                uncertainty_ns: Some(consensus.uncertainty_ns),
                round_trip_ns: Some(consensus.max_round_trip_ns),
                detail_json: serde_json::to_string(&serde_json::json!({
                    "source_count": consensus.source_count,
                    "drift_bound_ns": clock.drift_bound_ns(observed_at),
                    "refresh_failures": clock.refresh_failures(),
                    "discontinuity_count": clock.discontinuity_count(),
                    "last_error": clock.last_error(),
                }))?,
            })?;
        Ok(())
    }

    pub fn record_clock_failure(&mut self, record_kind: &str, reason: &str) -> Result<()> {
        self.set_clock_evidence(ClockAcceptanceEvidence {
            healthy: false,
            source_count: 0,
            local_minus_utc_ns: None,
            uncertainty_ns: None,
            last_refresh_age_ms: u64::MAX,
            refresh_failures: 1,
            discontinuity_count: 0,
        });
        self.execution
            .ledger()
            .write_clock_calibration(ClockCalibrationRecord {
                calibration_id: format!(
                    "{}:clock:{}:{}",
                    self.run_id,
                    record_kind,
                    self.elapsed_ns().0 / 1_000_000
                ),
                run_id: self.run_id.clone(),
                at_ms: self.run_started_at_ms.saturating_add(
                    i64::try_from(self.elapsed_ns().0 / 1_000_000).unwrap_or(i64::MAX),
                ),
                record_kind: record_kind.into(),
                host: None,
                resolved_ip: None,
                status: "Fatal".into(),
                local_minus_utc_ns: None,
                uncertainty_ns: None,
                round_trip_ns: None,
                detail_json: serde_json::to_string(&serde_json::json!({ "reason": reason }))?,
            })?;
        Ok(())
    }

    pub fn ingest_book(&mut self, event: BookIngress) -> Result<()> {
        self.service.ingest_book(event)?;
        Ok(())
    }
    pub fn begin_book_rebuild(&mut self, event: BookRebuildIngress) -> Result<()> {
        self.service.begin_book_rebuild(event)?;
        Ok(())
    }

    pub fn ingest_fx(&mut self, event: FxIngress) -> Result<()> {
        self.service.ingest_fx(event)?;
        Ok(())
    }
    pub fn ingest_fx_mark(&mut self, event: FxIngress, bbo: FxBbo) -> Result<()> {
        self.ingest_fx(event)?;
        self.execution.record_fx_mark(
            event.pair,
            event.version,
            event.source_time,
            event.source_utc_ns,
            event.economic_time,
            bbo,
        )?;
        Ok(())
    }

    pub fn ingest_trust(&mut self, event: TrustIngress) -> Result<()> {
        self.service.ingest_trust(event)?;
        Ok(())
    }

    fn ws_continuity_status_at(
        &self,
        key: paper_mvp::BookKey,
        at: MonotonicNs,
    ) -> WsContinuityStatus {
        let primary_book_generation = self
            .service
            .book_state(&key)
            .and_then(|book| book.generation())
            .unwrap_or(u64::MAX);
        self.ws_continuity
            .status_at(key, primary_book_generation, at)
    }

    pub(super) fn usable_books_at(&self, at: MonotonicNs) -> BTreeSet<paper_mvp::BookKey> {
        let mut usable = BTreeSet::new();
        for venue in Venue::ALL {
            for ticker in Ticker::ALL {
                let key = paper_mvp::BookKey::new(venue, ticker);
                let book_usable = self.service.book_state(&key).is_some_and(|book| {
                    book.health() == paper_mvp::Health::Healthy
                        && !book.bids().is_empty()
                        && !book.asks().is_empty()
                });
                let trust_usable = self
                    .service
                    .trust_state(TrustKey::Book(key))
                    .is_some_and(|state| state.usable);
                if book_usable
                    && trust_usable
                    && self.ws_continuity_status_at(key, at) == WsContinuityStatus::Usable
                {
                    usable.insert(key);
                }
            }
        }
        usable
    }

    fn fx_ws_continuity_status_at(&self, pair: FxPair, at: MonotonicNs) -> FxWsContinuityStatus {
        self.fx_ws_continuity.status_at(
            pair,
            self.fx_ws_continuity
                .current_generation()
                .unwrap_or(u64::MAX),
            at,
        )
    }

    fn usable_fx_pairs_at(&self, at: MonotonicNs) -> BTreeSet<FxPair> {
        let mut usable = BTreeSet::new();
        let diagnostic_only = fx_is_diagnostic_only(self.valuator.mode());
        let freshness = ms(self.effective_config.config.gates.fx_freshness_ms);
        for pair in [FxPair::UsdtUsd, FxPair::UsdcUsd] {
            let price_available = self.service.fx_state(pair).is_some();
            let trust_usable = self
                .service
                .trust_state(TrustKey::Fx(pair))
                .is_some_and(|state| state.usable);
            let valuation_ready = diagnostic_only
                || self
                    .valuator
                    .evidence_for_pair_at(pair, paper_mvp::Side::Sell, at, false, freshness)
                    .is_ok();
            if price_available
                && trust_usable
                && valuation_ready
                && self.fx_ws_continuity_status_at(pair, at) == FxWsContinuityStatus::Usable
            {
                usable.insert(pair);
            }
        }
        usable
    }

    pub fn pump_through(&mut self, at: MonotonicNs) -> Result<()> {
        self.execution.precheck_completed_fx_query_floor(at)?;
        let wall_at = self
            .run_started_at_ms
            .saturating_add(i64::try_from(at.0 / 1_000_000).unwrap_or(i64::MAX));
        loop {
            let next_funding = self
                .next_funding_boundary_ms
                .values()
                .copied()
                .min()
                .unwrap_or(i64::MAX);
            let boundary_ms = self.next_calendar_boundary_ms.min(next_funding);
            if boundary_ms > wall_at {
                break;
            }
            let offset_ms = boundary_ms.saturating_sub(self.run_started_at_ms);
            let boundary = MonotonicNs(u64::try_from(offset_ms).unwrap_or_default() * 1_000_000);
            if boundary.0 > 0 {
                self.pump_core(MonotonicNs(boundary.0 - 1))?;
            }
            if self.next_calendar_boundary_ms == boundary_ms {
                let usable_books = self.usable_books_at(boundary);
                for trade_id in self.execution.active_trade_ids() {
                    self.execution.valuation_at(
                        &trade_id,
                        boundary,
                        self.service.sequencer().as_of_books(),
                        &usable_books,
                        true,
                    )?;
                }
                self.next_calendar_boundary_ms =
                    self.next_calendar_boundary_ms.saturating_add(86_400_000);
            }
            let due_venues: Vec<_> = self
                .next_funding_boundary_ms
                .iter()
                .filter_map(|(venue, due)| (*due == boundary_ms).then_some(*venue))
                .collect();
            for venue in due_venues {
                let scopes: Vec<_> = paper_mvp::all_core_scopes()
                    .into_iter()
                    .filter(|scope| {
                        let (left, right) = scope.pair.venues();
                        left == venue || right == venue
                    })
                    .collect();
                self.service.on_timer(TimerEvent::FundingSettlement {
                    economic_time: boundary,
                    id: format!("funding:{venue:?}:{boundary_ms}"),
                    scopes,
                })?;
                let affected: Vec<_> = self
                    .execution
                    .active_trade_ids()
                    .into_iter()
                    .filter(|trade_id| {
                        self.execution
                            .trade(trade_id)
                            .is_some_and(|trade| trade.exposures.contains_key(&venue))
                    })
                    .collect();
                for trade_id in affected {
                    self.execution.record_funding(
                        &trade_id,
                        venue,
                        None,
                        None,
                        boundary,
                        boundary_ms,
                    )?;
                    self.acceptance.record_funding_unavailable();
                }
                self.next_funding_boundary_ms.insert(
                    venue,
                    boundary_ms.saturating_add(
                        i64::try_from(
                            self.effective_config
                                .config
                                .venue(venue)
                                .funding_interval_ms,
                        )
                        .unwrap_or(i64::MAX),
                    ),
                );
            }
            self.pump_core(boundary)?;
        }
        self.pump_core(at)?;
        self.assert_no_due_work(at)?;
        self.execution.commit_completed_fx_query_floor(at)?;
        Ok(())
    }

    fn pump_core(&mut self, at: MonotonicNs) -> Result<()> {
        let ticks = self
            .strategy
            .schedule_reference_ticks(&mut self.service, at)?;
        self.admit_execution_outbox()?;
        self.sync_pending_book_pins();
        let mut reference_heartbeat = false;
        let mut opportunity_heartbeat = false;
        let mut reference_ready_scopes = BTreeSet::new();

        while let Some(slice_at) = self.service.sequencer().next_economic_time() {
            if slice_at > at {
                break;
            }
            let trace = self
                .service
                .pump_next_through_trace(at)?
                .expect("sequencer advertised a next time slice");
            let usable_books = self.usable_books_at(slice_at);
            let usable_fx_pairs = self.usable_fx_pairs_at(slice_at);

            self.dispatch_scheduled_actions(&trace, &usable_books)
                .with_context(|| format!("dispatch scheduled paper actions at {}", slice_at.0))?;
            self.sync_pending_book_pins();

            let retry_result = self.execution.retry_data_blocked_exits(
                slice_at,
                self.service.sequencer().as_of_books(),
                &usable_books,
                &usable_fx_pairs,
            );
            self.sync_pending_book_pins();
            retry_result
                .with_context(|| format!("retry data-blocked paper exits at {}", slice_at.0))?;

            let slice_ticks: Vec<_> = ticks
                .iter()
                .copied()
                .filter(|tick| tick.economic_time == slice_at)
                .collect();
            let pulse_result = self.strategy.process(
                &mut self.execution,
                &trace,
                &slice_ticks,
                crate::paper_engine::UsableMarkets {
                    books: &usable_books,
                    fx_pairs: &usable_fx_pairs,
                },
                slice_at,
            );
            self.sync_pending_book_pins();
            let pulse = pulse_result
                .with_context(|| format!("paper strategy process at {}", slice_at.0))?;
            self.admit_execution_outbox()?;
            self.sync_pending_book_pins();
            reference_heartbeat |= pulse.reference_heartbeat;
            opportunity_heartbeat |= pulse.opportunity_heartbeat;
            reference_ready_scopes.extend(pulse.reference_ready_scopes);
        }

        let usable_books = self.usable_books_at(at);
        let usable_fx_pairs = self.usable_fx_pairs_at(at);
        self.execution
            .retry_data_blocked_exits(
                at,
                self.service.sequencer().as_of_books(),
                &usable_books,
                &usable_fx_pairs,
            )
            .with_context(|| {
                format!(
                    "retry data-blocked paper exits at current watermark {}",
                    at.0
                )
            })?;
        self.sync_pending_book_pins();
        self.admit_execution_outbox()?;
        self.sync_pending_book_pins();
        let final_pulse = self
            .strategy
            .process(
                &mut self.execution,
                &paper_mvp::SequencerTrace::default(),
                &[],
                crate::paper_engine::UsableMarkets {
                    books: &usable_books,
                    fx_pairs: &usable_fx_pairs,
                },
                at,
            )
            .with_context(|| format!("final paper strategy process at {}", at.0))?;
        reference_heartbeat |= final_pulse.reference_heartbeat;
        opportunity_heartbeat |= final_pulse.opportunity_heartbeat;
        reference_ready_scopes.extend(final_pulse.reference_ready_scopes);
        self.observe_pulse(
            at,
            &usable_books,
            &usable_fx_pairs,
            EnginePulse {
                reference_heartbeat,
                opportunity_heartbeat,
                reference_ready_scopes: reference_ready_scopes.into_iter().collect(),
            },
        )
    }

    fn dispatch_scheduled_actions(
        &mut self,
        trace: &paper_mvp::SequencerTrace,
        usable_books: &BTreeSet<paper_mvp::BookKey>,
    ) -> Result<()> {
        for action in trace.scheduled_actions() {
            self.execution
                .execute_due_action(
                    &action.intent_id,
                    action.key.economic_time(),
                    self.service.sequencer().as_of_books(),
                    usable_books,
                )
                .with_context(|| {
                    format!(
                        "execute scheduled paper action id={} at {}",
                        action.intent_id,
                        action.key.economic_time().0
                    )
                })?;
        }
        Ok(())
    }

    fn admit_execution_outbox(&mut self) -> Result<()> {
        for action in self.execution.drain_scheduled_actions() {
            let intent_id = action.intent_id.clone();
            self.execution
                .precheck_completed_fx_query_floor(action.deadline)
                .with_context(|| {
                    format!(
                        "late scheduled action id={} deadline={} is below the completed FX query floor",
                        intent_id, action.deadline.0
                    )
                })?;
            let event = match action.kind {
                paper_mvp::ExecutionIntentKind::Recovery => TimerEvent::RecoveryDue {
                    economic_time: action.deadline,
                    id: action.intent_id,
                    leg_id: Some(action.leg_id),
                    scopes: Vec::new(),
                },
                paper_mvp::ExecutionIntentKind::Exit => TimerEvent::ExitDue {
                    economic_time: action.deadline,
                    id: action.intent_id,
                    leg_id: Some(action.leg_id),
                    scopes: Vec::new(),
                },
                paper_mvp::ExecutionIntentKind::Entry => TimerEvent::EntryDue {
                    economic_time: action.deadline,
                    id: action.intent_id,
                    scopes: Vec::new(),
                },
            };
            self.service.on_timer_strict(event).with_context(|| {
                format!(
                    "strict scheduled action admission id={} deadline={}",
                    intent_id, action.deadline.0
                )
            })?;
        }
        Ok(())
    }

    pub(super) fn assert_no_due_work(&self, target: MonotonicNs) -> Result<()> {
        let due = self.execution.pending_due_actions(target);
        if due.is_empty() {
            return Ok(());
        }
        let actions = due
            .iter()
            .map(|action| format!("{} deadline={}", action.intent_id, action.deadline.0))
            .collect::<Vec<_>>()
            .join(", ");
        anyhow::bail!(
            "cannot commit completed FX query floor target={} while scheduled actions remain: {actions}",
            target.0
        );
    }

    fn observe_pulse(
        &mut self,
        at: MonotonicNs,
        usable_books: &BTreeSet<paper_mvp::BookKey>,
        usable_fx_pairs: &BTreeSet<FxPair>,
        pulse: EnginePulse,
    ) -> Result<()> {
        let reference_ready: BTreeSet<_> = pulse.reference_ready_scopes.iter().copied().collect();
        for venue in Venue::ALL {
            for ticker in Ticker::ALL {
                let key = paper_mvp::BookKey::new(venue, ticker);
                if usable_books.contains(&key) {
                    self.acceptance.mark_feed_ready_at(key, at);
                } else {
                    self.acceptance.mark_feed_unready_with_reason(
                        key,
                        feed_readiness_reason(
                            self.service.book_state(&key),
                            self.service.trust_state(TrustKey::Book(key)),
                            self.ws_continuity_status_at(key, at),
                        )
                        .unwrap_or(paper_mvp::ReadinessReason::Unspecified),
                    );
                }
            }
        }
        let mut fx_reasons = BTreeMap::new();
        for pair in [FxPair::UsdtUsd, FxPair::UsdcUsd] {
            if usable_fx_pairs.contains(&pair) {
                self.acceptance.mark_fx_ready_at(pair, at);
            } else {
                let actual_source_reason = fx_readiness_reason(
                    self.service.fx_state(pair),
                    self.service.trust_state(TrustKey::Fx(pair)),
                    self.fx_ws_continuity_status_at(pair, at),
                );
                let reason = actual_source_reason.unwrap_or_else(|| {
                    if fx_is_diagnostic_only(self.valuator.mode()) {
                        paper_mvp::ReadinessReason::Unspecified
                    } else {
                        paper_mvp::ReadinessReason::FxStale
                    }
                });
                fx_reasons.insert(pair, reason);
                self.acceptance.mark_fx_unready_with_reason(pair, reason);
            }
        }
        for scope in paper_mvp::all_core_scopes() {
            let (left, right) = scope.pair.venues();
            let left_key = paper_mvp::BookKey::new(left, scope.ticker);
            let right_key = paper_mvp::BookKey::new(right, scope.ticker);
            let left_reason = feed_readiness_reason(
                self.service.book_state(&left_key),
                self.service.trust_state(TrustKey::Book(left_key)),
                self.ws_continuity_status_at(left_key, at),
            );
            let right_reason = feed_readiness_reason(
                self.service.book_state(&right_key),
                self.service.trust_state(TrustKey::Book(right_key)),
                self.ws_continuity_status_at(right_key, at),
            );
            let fx_reason = if fx_is_diagnostic_only(self.valuator.mode()) {
                None
            } else {
                [left, right]
                    .into_iter()
                    .map(paper_mvp::pair_for_venue)
                    .find_map(|pair| {
                        (!usable_fx_pairs.contains(&pair))
                            .then(|| fx_reasons.get(&pair).copied())
                            .flatten()
                    })
            };
            if let Some(reason) = scope_readiness_reason(
                left_reason,
                right_reason,
                fx_reason,
                reference_ready.contains(&scope),
            ) {
                self.acceptance
                    .mark_scope_unready_with_reason(scope, reason);
            } else {
                self.acceptance.mark_scope_ready_at(scope, at);
            }
        }
        if pulse.reference_heartbeat {
            self.acceptance.mark_reference_heartbeat(at);
        }
        if pulse.opportunity_heartbeat {
            self.acceptance.mark_opportunity_heartbeat(at);
        }
        let report = self.acceptance.report();
        if report.ready_feed_count == report.expected_feed_count
            && (fx_is_diagnostic_only(report.stablecoin_usd_mode)
                || report.ready_fx_count == report.expected_fx_count)
        {
            self.acceptance.clear_active_interruption();
        }
        self.acceptance.observe(at);
        self.persist_health_rollups(at)?;
        Ok(())
    }

    fn sync_pending_book_pins(&mut self) -> usize {
        let pins = self.execution.pending_book_pin_requests();
        let count = pins.len();
        #[cfg(test)]
        self.pending_pin_sync_audit
            .push(pins.iter().map(|pin| pin.intent_id.clone()).collect());
        self.service.reconcile_pending_book_pins(&pins);
        count
    }

    fn persist_health_rollups(&mut self, at: MonotonicNs) -> Result<()> {
        while at >= self.next_health_rollup {
            let database_path = self.output_dir.join("paper.sqlite");
            let wal_path = self.output_dir.join("paper.sqlite-wal");
            let database_bytes = file_size(&database_path);
            let wal_bytes = file_size(&wal_path);
            let database_rows = self.execution.ledger().total_row_count()?;
            let entry_integrity = self.execution.ledger().entry_evidence_integrity()?;
            let writer_health = self.execution.ledger().writer_health();
            self.acceptance
                .set_database_metrics(database_bytes, wal_bytes, database_rows);
            self.acceptance.set_entry_evidence_metrics(
                entry_integrity.decision_count,
                entry_integrity.leg_count,
                entry_integrity.ok,
            );
            let health = self.service.health_snapshot();
            let ingress_health = self
                .ingress_health
                .as_ref()
                .map(|health| health.snapshot(at));
            let acceptance = self.acceptance.report();
            let tick_ms = self.next_health_rollup.0 / 1_000_000;
            let payload_json = serde_json::to_string(&serde_json::json!({
                "book_ingress_events": health.book_ingress_events,
                "fx_ingress_events": health.fx_ingress_events,
                "trust_ingress_events": health.trust_ingress_events,
                "timer_events": health.timer_events,
                "evaluation_batches": health.evaluation_batches,
                "evaluated_scope_count": health.evaluated_scope_count,
                "qualified_ready": acceptance.qualified_ready,
                "qualified_ready_elapsed_ms": acceptance.qualified_ready_elapsed_ms,
                "minimum_feed_coverage_bps": acceptance.minimum_feed_coverage_bps,
                "minimum_scope_coverage_bps": acceptance.minimum_scope_coverage_bps,
                "minimum_fx_coverage_bps": acceptance.minimum_fx_coverage_bps,
                "stablecoin_usd_mode": acceptance.stablecoin_usd_mode,
                "fx_gating_role": acceptance.fx_gating_role,
                "feed_blocking_reasons": &acceptance.feed_blocking_reasons,
                "fx_blocking_reasons": &acceptance.fx_blocking_reasons,
                "diagnostic_only_fx": &acceptance.diagnostic_only_fx,
                "scope_blocking_reasons": &acceptance.scope_blocking_reasons,
                "feed_diagnostics": self.feed_rollup_diagnostics(at, &acceptance),
                "fx_diagnostics": self.fx_rollup_diagnostics(at, &acceptance),
                "scope_diagnostics": self.scope_rollup_diagnostics(at, &acceptance),
                "shadow_trust_outcomes": self.shadow_trust_outcomes(),
                "database_bytes": database_bytes,
                "wal_bytes": wal_bytes,
                "database_rows": database_rows,
                "entry_decision_count": entry_integrity.decision_count,
                "entry_decision_leg_count": entry_integrity.leg_count,
                "entry_evidence_integrity_ok": entry_integrity.ok,
                "ledger_writer": {
                    "queue_capacity": paper_mvp::LEDGER_WRITER_CAPACITY,
                    "queue_depth": writer_health.queue_depth,
                    "queue_high_water": writer_health.queue_high_water,
                    "command_count": writer_health.command_count,
                    "committed_rows": writer_health.committed_rows,
                    "last_transaction_rows": writer_health.last_transaction_rows,
                    "oldest_command_age_ns": writer_health.oldest_command_age.as_nanos().to_string(),
                    "commit_latency_buckets": writer_health.commit_latency_buckets,
                    "failure_reason": writer_health.failure_reason,
                },
                "ingress": ingress_health,
            }))?;
            self.execution.ledger().health_rollup(HealthRollupRecord {
                rollup_id: format!("{}:health:{}", self.run_id, tick_ms),
                run_id: self.run_id.clone(),
                at_ms: wall_now_ms(),
                payload_json,
            })?;
            self.next_health_rollup =
                MonotonicNs(self.next_health_rollup.0.saturating_add(ms(60_000).0));
        }
        Ok(())
    }

    fn feed_rollup_diagnostics(
        &self,
        at: MonotonicNs,
        acceptance: &paper_mvp::AcceptanceReport,
    ) -> Vec<FeedRollupDiagnostic> {
        let gates = self.effective_config.config.gates;
        Venue::ALL
            .into_iter()
            .flat_map(|venue| {
                Ticker::ALL.into_iter().map(move |ticker| {
                    let key = paper_mvp::BookKey::new(venue, ticker);
                    let book = self.service.book_state(&key);
                    let source_time = book.and_then(|book| book.source_time());
                    let max_source_age_ms = match venue {
                        Venue::HyperliquidXyz => gates.hyperliquid_source_age_ms,
                        Venue::LighterStandard | Venue::Grvt => gates.fast_source_age_ms,
                    };
                    let ws = self.ws_continuity.diagnostic_at(
                        key,
                        book.and_then(|book| book.generation()).unwrap_or(u64::MAX),
                        at,
                    );
                    FeedRollupDiagnostic {
                        key,
                        book_health: book.map(|book| format!("{:?}", book.health())),
                        generation: book.and_then(|book| book.generation()),
                        cursor: book.and_then(|book| book.cursor()),
                        source_age_ms: monotonic_age_ms(at, source_time),
                        source_time_is_future: source_time.is_some_and(|time| time > at),
                        source_utc_ns: book
                            .and_then(|book| book.source_utc_ns())
                            .map(|value| value.to_string()),
                        admission_age_ms: monotonic_age_ms(
                            at,
                            book.and_then(|book| book.admission_time()),
                        ),
                        max_source_age_ms,
                        trust_usable: self
                            .service
                            .trust_state(TrustKey::Book(key))
                            .map(|state| state.usable),
                        primary_lane_activity_age_ms: ws.primary.activity_age_ms,
                        primary_lane_generation: ws.primary.generation,
                        primary_lane_live: ws.primary.live,
                        shadow_lane_activity_age_ms: ws.shadow.activity_age_ms,
                        shadow_lane_generation: ws.shadow.generation,
                        shadow_lane_live: ws.shadow.live,
                        ws_continuity_status: format!("{:?}", ws.status),
                        readiness_reason: acceptance
                            .feed_blocking_reasons
                            .iter()
                            .find(|diagnostic| diagnostic.key == key)
                            .map(|diagnostic| diagnostic.reason),
                    }
                })
            })
            .collect()
    }

    fn fx_rollup_diagnostics(
        &self,
        at: MonotonicNs,
        acceptance: &paper_mvp::AcceptanceReport,
    ) -> Vec<FxRollupDiagnostic> {
        let max_source_age_ms = self.effective_config.config.gates.fx_freshness_ms;
        [FxPair::UsdtUsd, FxPair::UsdcUsd]
            .into_iter()
            .map(|pair| {
                let fx = self.service.fx_state(pair);
                let source_time = fx.and_then(|fx| fx.source_time);
                let ws = self.fx_ws_continuity.diagnostic_at(
                    pair,
                    self.fx_ws_continuity
                        .current_generation()
                        .unwrap_or(u64::MAX),
                    at,
                );
                FxRollupDiagnostic {
                    pair,
                    source_age_ms: monotonic_age_ms(at, source_time),
                    source_time_is_future: source_time.is_some_and(|time| time > at),
                    source_utc_ns: fx
                        .and_then(|fx| fx.source_utc_ns)
                        .map(|value| value.to_string()),
                    admission_age_ms: monotonic_age_ms(at, fx.map(|fx| fx.admission_time)),
                    max_source_age_ms,
                    source_age_is_diagnostic_only: acceptance.fx_gating_role
                        == paper_mvp::FxGatingRole::DiagnosticOnly,
                    ws_generation: ws.generation,
                    ws_inbound_activity_age_ms: ws.inbound_activity_age_ms,
                    ws_transport_ready: ws.transport_ready,
                    ws_bbo_available_for_generation: ws.bbo_available_for_generation,
                    ws_continuity_status: format!("{:?}", ws.status),
                    trust_usable: self
                        .service
                        .trust_state(TrustKey::Fx(pair))
                        .map(|state| state.usable),
                    readiness_reason: acceptance
                        .fx_blocking_reasons
                        .iter()
                        .chain(acceptance.diagnostic_only_fx.iter())
                        .find(|diagnostic| diagnostic.pair == pair)
                        .map(|diagnostic| diagnostic.reason),
                }
            })
            .collect()
    }

    fn scope_rollup_diagnostics(
        &self,
        at: MonotonicNs,
        acceptance: &paper_mvp::AcceptanceReport,
    ) -> Vec<ScopeRollupDiagnostic> {
        let gates = self.effective_config.config.gates;
        paper_mvp::all_core_scopes()
            .into_iter()
            .map(|scope| {
                let (left, right) = scope.pair.venues();
                let left_key = paper_mvp::BookKey::new(left, scope.ticker);
                let right_key = paper_mvp::BookKey::new(right, scope.ticker);
                let left_book = self.service.book_state(&left_key);
                let right_book = self.service.book_state(&right_key);
                let left_source_time = left_book.and_then(|book| book.source_time());
                let right_source_time = right_book.and_then(|book| book.source_time());
                let max_source_skew_ms = match scope.pair {
                    paper_mvp::CanonicalPair::GrvtLighterStandard => gates.grvt_lighter_skew_ms,
                    _ => gates.hyperliquid_pair_skew_ms,
                };
                let left_ws = self.ws_continuity.diagnostic_at(
                    left_key,
                    left_book
                        .and_then(|book| book.generation())
                        .unwrap_or(u64::MAX),
                    at,
                );
                let right_ws = self.ws_continuity.diagnostic_at(
                    right_key,
                    right_book
                        .and_then(|book| book.generation())
                        .unwrap_or(u64::MAX),
                    at,
                );
                ScopeRollupDiagnostic {
                    scope,
                    left_book_health: left_book.map(|book| format!("{:?}", book.health())),
                    right_book_health: right_book.map(|book| format!("{:?}", book.health())),
                    left_source_age_ms: monotonic_age_ms(at, left_source_time),
                    right_source_age_ms: monotonic_age_ms(at, right_source_time),
                    left_source_time_is_future: left_source_time.is_some_and(|time| time > at),
                    right_source_time_is_future: right_source_time.is_some_and(|time| time > at),
                    source_skew_ms: source_skew_ms(left_source_time, right_source_time),
                    max_source_skew_ms,
                    source_synchronized: left_book.zip(right_book).is_some_and(|(left, right)| {
                        left.is_source_synchronized_with(right, ms(max_source_skew_ms))
                    }),
                    left_trust_usable: self
                        .service
                        .trust_state(TrustKey::Book(left_key))
                        .map(|state| state.usable),
                    right_trust_usable: self
                        .service
                        .trust_state(TrustKey::Book(right_key))
                        .map(|state| state.usable),
                    left_ws_continuity_usable: left_ws.status == WsContinuityStatus::Usable,
                    right_ws_continuity_usable: right_ws.status == WsContinuityStatus::Usable,
                    readiness_reason: acceptance
                        .scope_blocking_reasons
                        .iter()
                        .find(|diagnostic| diagnostic.scope == scope)
                        .map(|diagnostic| diagnostic.reason),
                }
            })
            .collect()
    }

    pub fn mark_scope_ready(&mut self, scope: ScopeKey, at: MonotonicNs) {
        self.acceptance.mark_scope_ready_at(scope, at);
        self.acceptance.observe(at);
    }

    pub fn mark_reference_heartbeat(&mut self, at: MonotonicNs) {
        self.acceptance.mark_reference_heartbeat(at);
        self.acceptance.observe(at);
    }

    pub fn mark_opportunity_heartbeat(&mut self, at: MonotonicNs) {
        self.acceptance.mark_opportunity_heartbeat(at);
        self.acceptance.observe(at);
    }

    pub fn record_shadow_outcome(&mut self, key: paper_mvp::BookKey, outcome: ShadowTrustOutcome) {
        self.shadow_outcome_counts
            .entry(key)
            .or_insert_with(|| ShadowTrustOutcomeHealth::for_key(key))
            .record(outcome);
    }

    pub fn shadow_trust_outcomes(&self) -> Vec<ShadowTrustOutcomeHealth> {
        self.shadow_outcome_counts.values().cloned().collect()
    }

    pub fn record_interruption(&mut self, reason: impl Into<String>) {
        self.acceptance.record_interruption(reason);
    }

    pub fn record_runtime_failure(&mut self, reason: &str) {
        let normalized = reason.to_ascii_lowercase();
        if normalized.contains("l2 invariant")
            || normalized.contains("crossedbook")
            || normalized.contains("crossed book")
            || normalized.contains("invalid level")
        {
            self.acceptance.record_l2_invariant_violation();
        }
        if (normalized.contains("queue") && normalized.contains("overflow"))
            || (normalized.contains("paper ingress fatal")
                && (normalized.contains("item_capacity") || normalized.contains("byte_capacity")))
        {
            self.acceptance.record_queue_overflow();
        }
        self.acceptance.record_interruption(reason);
    }

    pub fn finish(self) -> Result<()> {
        self.finish_with_stop(false, "completed")
    }

    pub fn finish_with_stop(self, planned: bool, reason: &str) -> Result<()> {
        self.finish_with_stop_with_fatal(planned, reason, None)
    }

    pub fn finish_with_stop_with_fatal(
        mut self,
        planned: bool,
        reason: &str,
        fatal_message: Option<&str>,
    ) -> Result<()> {
        let output_root = self.output_dir.clone();
        let acceptance_path = self.output_dir.join("acceptance_state.json");
        let fixed_report_paths = ["paper-run.md", "paper-run.csv", "paper-run.json"]
            .map(|name| self.output_dir.join(name));
        let mut report_paths = fixed_report_paths.to_vec();
        let mut promoted = false;
        let database_path = self.output_dir.join("paper.sqlite");
        let mut final_ledger: Option<PaperLedger> = None;
        let authority_result = invalidate_completion_authority(&output_root, &acceptance_path);
        let begin_result = self
            .execution
            .ledger()
            .begin_run_finalization(&self.run_id)
            .context("persist pending paper run finalization")
            .map(|_| ());
        let pending_started = begin_result.is_ok();
        let initial_result = merge_initial_finalization_results(authority_result, begin_result);

        let finalization = (|| -> Result<()> {
            initial_result?;
            for path in &fixed_report_paths {
                preflight_artifact_target(&output_root, path)?;
            }

            self.execution
                .ledger()
                .checkpoint_wal()
                .context("checkpoint pending compact paper ledger WAL")?;

            let staging = tempfile::Builder::new()
                .prefix(".paper-finalization-")
                .tempdir_in(&self.output_dir)
                .context("create paper report staging directory")?;
            self.execution
                .ledger()
                .complete_run_finalization_with_fatal(&self.run_id, planned, reason, fatal_message)
                .context("promote pending paper run finalization")?;
            promoted = true;
            let writer_health = self
                .execution
                .ledger()
                .shutdown()
                .context("flush and join compact paper ledger writer")?;
            let reopened = PaperLedger::open(&database_path)
                .context("reopen finalized compact paper ledger readback")?;
            final_ledger = Some(reopened);
            let ledger = final_ledger
                .as_ref()
                .expect("final ledger assigned immediately above");
            let wal_path = self.output_dir.join("paper.sqlite-wal");
            let database_bytes = file_size(&database_path);
            let wal_bytes = file_size(&wal_path);
            let database_rows = ledger
                .total_row_count()
                .context("query finalized compact paper ledger row count")?;
            let entry_integrity = ledger
                .entry_evidence_integrity()
                .context("validate finalized entry evidence integrity")?;
            self.acceptance
                .set_ledger_healthy(writer_health.failure_reason.is_none() && !ledger.is_fatal());
            self.acceptance
                .set_database_metrics(database_bytes, wal_bytes, database_rows);
            self.acceptance.set_entry_evidence_metrics(
                entry_integrity.decision_count,
                entry_integrity.leg_count,
                entry_integrity.ok,
            );

            let report_builder = PaperReportBuilder::from_ledger(ledger);
            let report = report_builder
                .write_all(staging.path())
                .context("stage reconciled paper reports")?;
            if report.model.reconciliation == "ReconciliationFailed" {
                self.acceptance.record_reconciliation_failure();
            }
            let acceptance_json = serde_json::to_vec_pretty(&self.acceptance.report())
                .context("serialize paper MVP acceptance state")?;
            let relative_reports = collect_relative_files(staging.path())?;
            report_paths = relative_reports
                .iter()
                .map(|relative| self.output_dir.join(relative))
                .collect();
            for path in &report_paths {
                preflight_artifact_target(&output_root, path)?;
            }
            invalidate_report_namespace(&output_root)
                .context("invalidate prior paper report namespace")?;
            for (relative, target) in relative_reports.iter().zip(&report_paths) {
                atomic_install_file(&output_root, &staging.path().join(relative), target)?;
            }

            // This is the completion authority. It is atomically installed only
            // after every report artifact was atomically installed at its final path.
            atomic_write_artifact(&output_root, &acceptance_path, &acceptance_json)
                .context("publish paper MVP acceptance completion authority")?;
            Ok(())
        })();

        let Err(primary) = finalization else {
            return Ok(());
        };
        let detail = format!("{primary:#}");
        let (expected_planned, expected_reason) = if promoted {
            (planned, reason)
        } else {
            (false, "finalization-pending")
        };
        let mut recovery_failures = Vec::new();
        if final_ledger.is_none() {
            if let Err(error) = self.execution.ledger().shutdown() {
                recovery_failures.push(format!("shutdown failed ledger writer: {error}"));
            }
            match PaperLedger::open(&database_path) {
                Ok(ledger) => final_ledger = Some(ledger),
                Err(error) => recovery_failures.push(format!(
                    "reopen ledger for finalization-fatal downgrade: {error}"
                )),
            }
        }
        let stop_failure = match final_ledger.as_ref() {
            Some(ledger) if pending_started => ledger.mark_run_finalization_failed(
                &self.run_id,
                expected_planned,
                expected_reason,
                &detail,
            ),
            Some(ledger) => ledger.mark_unstarted_run_finalization_failed(&self.run_id, &detail),
            None => Err(paper_mvp::LedgerError::Fatal(paper_mvp::LedgerFatal {
                message: "final ledger unavailable for fail-closed downgrade".into(),
            })),
        };
        if let Err(error) = stop_failure {
            recovery_failures.push(format!("persist finalization-fatal state: {error}"));
        }

        if let Err(error) = invalidate_report_namespace(&output_root) {
            recovery_failures.push(format!("invalidate failed report namespace: {error:#}"));
        }
        if let Err(error) = invalidate_completion_authority(&output_root, &acceptance_path) {
            recovery_failures.push(format!("invalidate acceptance authority: {error:#}"));
        }

        self.acceptance
            .record_interruption(format!("finalization-fatal: {detail}"));
        self.acceptance.set_ledger_healthy(false);
        match serde_json::to_vec_pretty(&self.acceptance.report()) {
            Ok(failure_json) => {
                if let Err(error) =
                    atomic_write_artifact(&output_root, &acceptance_path, &failure_json)
                {
                    recovery_failures.push(format!(
                        "publish fail-closed acceptance evidence: {error:#}"
                    ));
                }
            }
            Err(error) => recovery_failures.push(format!(
                "serialize fail-closed acceptance evidence: {error}"
            )),
        }

        if recovery_failures.is_empty() {
            Err(primary)
        } else {
            Err(primary.context(format!(
                "secondary finalization recovery failures: {}",
                recovery_failures.join("; ")
            )))
        }
    }

    pub(super) fn elapsed_ns(&self) -> MonotonicNs {
        MonotonicNs(u64::try_from(self.started.elapsed().as_nanos()).unwrap_or(u64::MAX))
    }
    pub fn acceptance_report(&self) -> paper_mvp::AcceptanceReport {
        self.acceptance.report()
    }
}

impl PaperMvpFinalizationFallback {
    pub(super) fn finish_failure(mut self, cause: &str) -> Result<()> {
        let output_root = self.output_dir.clone();
        let acceptance_path = self.output_dir.join("acceptance_state.json");
        let database_path = self.output_dir.join("paper.sqlite");
        invalidate_completion_authority(&output_root, &acceptance_path)?;

        let ledger = PaperLedger::open(&database_path)
            .context("reopen ledger after coordinator handoff failure")?;
        ledger
            .mark_unstarted_run_finalization_failed(&self.run_id, cause)
            .context("persist coordinator handoff finalization failure")?;
        ledger
            .checkpoint_wal()
            .context("checkpoint coordinator handoff failure")?;

        let database_bytes = file_size(&database_path);
        let wal_bytes = file_size(&self.output_dir.join("paper.sqlite-wal"));
        let database_rows = ledger.total_row_count()?;
        let entry_integrity = ledger.entry_evidence_integrity()?;
        self.acceptance
            .record_interruption(format!("coordinator-handoff-fatal: {cause}"));
        self.acceptance.set_ledger_healthy(false);
        self.acceptance
            .set_database_metrics(database_bytes, wal_bytes, database_rows);
        self.acceptance.set_entry_evidence_metrics(
            entry_integrity.decision_count,
            entry_integrity.leg_count,
            entry_integrity.ok,
        );

        let staging = tempfile::Builder::new()
            .prefix(".paper-handoff-failure-")
            .tempdir_in(&self.output_dir)
            .context("create coordinator handoff failure staging directory")?;
        let report = PaperReportBuilder::from_ledger(&ledger)
            .write_all(staging.path())
            .context("stage coordinator handoff failure reports")?;
        if report.model.reconciliation == "ReconciliationFailed" {
            self.acceptance.record_reconciliation_failure();
        }
        let relative_reports = collect_relative_files(staging.path())?;
        let report_paths = relative_reports
            .iter()
            .map(|relative| self.output_dir.join(relative))
            .collect::<Vec<_>>();
        for path in &report_paths {
            preflight_artifact_target(&output_root, path)?;
        }
        invalidate_report_namespace(&output_root)?;
        for (relative, target) in relative_reports.iter().zip(&report_paths) {
            atomic_install_file(&output_root, &staging.path().join(relative), target)?;
        }

        let acceptance_json = serde_json::to_vec_pretty(&self.acceptance.report())
            .context("serialize coordinator handoff failure acceptance")?;
        atomic_write_artifact(&output_root, &acceptance_path, &acceptance_json)
            .context("publish coordinator handoff failure acceptance last")?;
        Ok(())
    }
}

fn merge_initial_finalization_results(authority: Result<()>, begin: Result<()>) -> Result<()> {
    match (authority, begin) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(error), Ok(())) | (Ok(()), Err(error)) => Err(error),
        (Err(authority), Err(begin)) => Err(authority.context(format!(
            "additional pending-finalization failure: {begin:#}"
        ))),
    }
}

fn lexical_absolute(path: &Path) -> Result<PathBuf> {
    let source = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .context("resolve current directory for paper artifact")?
            .join(path)
    };
    let mut normalized = PathBuf::new();
    for component in source.components() {
        match component {
            std::path::Component::Prefix(_) | std::path::Component::RootDir => {
                normalized.push(component.as_os_str());
            }
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                if !normalized.pop() {
                    anyhow::bail!(
                        "paper artifact path escapes its filesystem root: {}",
                        path.display()
                    );
                }
            }
            std::path::Component::Normal(value) => normalized.push(value),
        }
    }
    Ok(normalized)
}

#[cfg(not(windows))]
fn metadata_is_link_or_reparse(metadata: &std::fs::Metadata) -> bool {
    metadata.file_type().is_symlink()
}

#[cfg(windows)]
fn metadata_is_link_or_reparse(metadata: &std::fs::Metadata) -> bool {
    use std::os::windows::fs::MetadataExt as _;

    const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x400;
    metadata.file_type().is_symlink()
        || metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
}

fn validated_artifact_target(root: &Path, target: &Path) -> Result<PathBuf> {
    let root = lexical_absolute(root)?;
    let target = lexical_absolute(target)?;
    let relative = target.strip_prefix(&root).map_err(|_| {
        anyhow::anyhow!(
            "paper artifact target escapes output root: target={} root={}",
            target.display(),
            root.display()
        )
    })?;
    if relative.as_os_str().is_empty() {
        anyhow::bail!(
            "paper artifact target cannot be the output root: {}",
            root.display()
        );
    }

    let root_metadata = std::fs::symlink_metadata(&root)
        .with_context(|| format!("inspect paper output root {}", root.display()))?;
    if metadata_is_link_or_reparse(&root_metadata) || !root_metadata.file_type().is_dir() {
        anyhow::bail!(
            "paper output root is not a real directory: {}",
            root.display()
        );
    }

    let mut cursor = root;
    if let Some(parent) = relative.parent() {
        for component in parent.components() {
            let std::path::Component::Normal(value) = component else {
                anyhow::bail!(
                    "paper artifact relative path is not normalized: {}",
                    relative.display()
                );
            };
            cursor.push(value);
            match std::fs::symlink_metadata(&cursor) {
                Ok(metadata)
                    if !metadata_is_link_or_reparse(&metadata) && metadata.file_type().is_dir() => {
                }
                Ok(_) => anyhow::bail!(
                    "paper artifact ancestor is not a real directory: {}",
                    cursor.display()
                ),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => break,
                Err(error) => {
                    return Err(error).with_context(|| {
                        format!("inspect paper artifact ancestor {}", cursor.display())
                    });
                }
            }
        }
    }
    Ok(target)
}

fn preflight_artifact_target(root: &Path, path: &Path) -> Result<()> {
    let path = validated_artifact_target(root, path)?;
    match std::fs::symlink_metadata(&path) {
        Ok(metadata)
            if !metadata_is_link_or_reparse(&metadata) && metadata.file_type().is_file() =>
        {
            Ok(())
        }
        Ok(_) => anyhow::bail!(
            "paper finalization target is not a real regular file: {}",
            path.display()
        ),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error)
            .with_context(|| format!("inspect paper finalization target {}", path.display())),
    }
}

#[cfg(not(windows))]
fn unlink_link_leaf(path: &Path, _metadata: &std::fs::Metadata) -> std::io::Result<()> {
    std::fs::remove_file(path)
}

#[cfg(windows)]
fn unlink_link_leaf(path: &Path, metadata: &std::fs::Metadata) -> std::io::Result<()> {
    use std::os::windows::fs::MetadataExt as _;

    const FILE_ATTRIBUTE_DIRECTORY: u32 = 0x10;
    if metadata.file_attributes() & FILE_ATTRIBUTE_DIRECTORY != 0 {
        std::fs::remove_dir(path)
    } else {
        std::fs::remove_file(path)
    }
}

fn invalidate_completion_authority(root: &Path, path: &Path) -> Result<()> {
    let path = validated_artifact_target(root, path)?;
    match std::fs::symlink_metadata(&path) {
        Ok(metadata) if metadata_is_link_or_reparse(&metadata) => {
            unlink_link_leaf(&path, &metadata).with_context(|| {
                format!("unlink unsafe acceptance authority {}", path.display())
            })?;
            anyhow::bail!(
                "removed unsafe acceptance authority link: {}",
                path.display()
            )
        }
        Ok(metadata) if metadata.file_type().is_file() => std::fs::remove_file(&path)
            .with_context(|| format!("invalidate prior acceptance authority {}", path.display())),
        Ok(_) => anyhow::bail!(
            "acceptance authority is not a real regular file: {}",
            path.display()
        ),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error)
            .with_context(|| format!("inspect prior acceptance authority {}", path.display())),
    }
}

fn remove_owned_leaf(root: &Path, path: &Path) -> Result<()> {
    let path = validated_artifact_target(root, path)?;
    match std::fs::symlink_metadata(&path) {
        Ok(metadata) if metadata_is_link_or_reparse(&metadata) => {
            unlink_link_leaf(&path, &metadata)
                .with_context(|| format!("unlink paper report leaf {}", path.display()))
        }
        Ok(metadata) if metadata.file_type().is_file() => std::fs::remove_file(&path)
            .with_context(|| format!("remove paper report leaf {}", path.display())),
        Ok(_) => anyhow::bail!("paper report leaf is not a real file: {}", path.display()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => {
            Err(error).with_context(|| format!("inspect paper report leaf {}", path.display()))
        }
    }
}

fn remove_owned_tree_no_follow(path: &Path) -> Result<()> {
    let metadata = match std::fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => {
            return Err(error)
                .with_context(|| format!("inspect paper report namespace {}", path.display()));
        }
    };
    if metadata_is_link_or_reparse(&metadata) {
        return unlink_link_leaf(path, &metadata)
            .with_context(|| format!("unlink paper report namespace link {}", path.display()));
    }
    if metadata.file_type().is_file() {
        return std::fs::remove_file(path)
            .with_context(|| format!("remove paper report namespace file {}", path.display()));
    }
    if !metadata.file_type().is_dir() {
        anyhow::bail!(
            "unsupported paper report namespace entry: {}",
            path.display()
        );
    }
    for entry in std::fs::read_dir(path)
        .with_context(|| format!("read paper report namespace {}", path.display()))?
    {
        let entry = entry
            .with_context(|| format!("read paper report namespace entry in {}", path.display()))?;
        remove_owned_tree_no_follow(&entry.path())?;
    }
    std::fs::remove_dir(path)
        .with_context(|| format!("remove paper report namespace directory {}", path.display()))
}

fn invalidate_report_namespace(root: &Path) -> Result<()> {
    let mut failures = Vec::new();
    for name in ["paper-run.md", "paper-run.csv", "paper-run.json"] {
        if let Err(error) = remove_owned_leaf(root, &root.join(name)) {
            failures.push(format!("{}: {error:#}", root.join(name).display()));
        }
    }
    match validated_artifact_target(root, &root.join("calendar")) {
        Ok(calendar) => {
            if let Err(error) = remove_owned_tree_no_follow(&calendar) {
                failures.push(format!("{}: {error:#}", calendar.display()));
            }
        }
        Err(error) => failures.push(format!("calendar namespace validation: {error:#}")),
    }
    if failures.is_empty() {
        Ok(())
    } else {
        anyhow::bail!(
            "paper report namespace invalidation failed: {}",
            failures.join("; ")
        )
    }
}

fn atomic_write_artifact(root: &Path, path: &Path, bytes: &[u8]) -> Result<()> {
    use std::io::Write as _;

    let path = validated_artifact_target(root, path)?;
    let parent = path.parent().ok_or_else(|| {
        anyhow::anyhow!("paper artifact target has no parent: {}", path.display())
    })?;
    std::fs::create_dir_all(parent)
        .with_context(|| format!("create paper artifact directory {}", parent.display()))?;
    preflight_artifact_target(root, &path)?;
    let mut temporary = tempfile::Builder::new()
        .prefix(".paper-artifact-")
        .tempfile_in(parent)
        .with_context(|| {
            format!(
                "create paper artifact temporary file in {}",
                parent.display()
            )
        })?;
    temporary
        .write_all(bytes)
        .with_context(|| format!("write paper artifact temporary file for {}", path.display()))?;
    temporary
        .flush()
        .with_context(|| format!("flush paper artifact temporary file for {}", path.display()))?;
    temporary
        .as_file()
        .sync_all()
        .with_context(|| format!("sync paper artifact temporary file for {}", path.display()))?;
    temporary.persist(&path).map_err(|error| {
        anyhow::anyhow!(
            "atomically install paper artifact {}: {}",
            path.display(),
            error.error
        )
    })?;
    Ok(())
}

fn atomic_install_file(root: &Path, source: &Path, target: &Path) -> Result<()> {
    let bytes = std::fs::read(source)
        .with_context(|| format!("read staged paper artifact {}", source.display()))?;
    atomic_write_artifact(root, target, &bytes)
}

fn collect_relative_files(root: &Path) -> Result<Vec<PathBuf>> {
    fn visit(root: &Path, directory: &Path, output: &mut Vec<PathBuf>) -> Result<()> {
        let entries = std::fs::read_dir(directory).with_context(|| {
            format!("read staged paper report directory {}", directory.display())
        })?;
        for entry in entries {
            let entry = entry.with_context(|| {
                format!("read staged paper report entry in {}", directory.display())
            })?;
            let path = entry.path();
            let file_type = entry
                .file_type()
                .with_context(|| format!("inspect staged paper report entry {}", path.display()))?;
            if file_type.is_dir() {
                visit(root, &path, output)?;
            } else if file_type.is_file() {
                output.push(
                    path.strip_prefix(root)
                        .map(Path::to_path_buf)
                        .map_err(|error| {
                            anyhow::anyhow!("derive staged paper report path: {error}")
                        })?,
                );
            } else {
                anyhow::bail!(
                    "staged paper report is not a regular file: {}",
                    path.display()
                );
            }
        }
        Ok(())
    }

    let mut output = Vec::new();
    visit(root, root, &mut output)?;
    output.sort();
    Ok(output)
}
