//! Operator run loop: clock bootstrap, event pump, loop-lag accounting.
//! Extracted verbatim from the former monolithic paper_mvp.rs (T18).

use super::coordinator_worker::{
    CoordinatorBarrier, CoordinatorStopPlan, PaperCoordinatorState, PaperCoordinatorWorker,
};
use super::*;
use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
};

const FINAL_INGRESS_QUIESCE_TIMEOUT: Duration = Duration::from_secs(30);

pub(super) struct ClockRefreshUpdate {
    clock: ClockSupervisor,
    error: Option<String>,
}

pub(super) struct ClockRefreshShutdown {
    pub(super) updates: Vec<ClockRefreshUpdate>,
    pub(super) join_error: Option<String>,
}

pub(super) struct ClockRefreshWorker {
    updates: mpsc::Receiver<ClockRefreshUpdate>,
    shutdown: watch::Sender<bool>,
    task: Option<JoinHandle<()>>,
}

pub(super) enum ClockRefreshLoopEvent {
    Tick,
    Refresh(Option<Box<ClockRefreshUpdate>>),
}

pub(super) async fn next_clock_refresh_loop_event(
    tick: &mut tokio::time::Interval,
    worker: &mut ClockRefreshWorker,
) -> ClockRefreshLoopEvent {
    tokio::select! {
        _ = tick.tick() => ClockRefreshLoopEvent::Tick,
        update = worker.recv() => {
            ClockRefreshLoopEvent::Refresh(update.map(Box::new))
        },
    }
}

impl ClockRefreshWorker {
    pub(super) async fn recv(&mut self) -> Option<ClockRefreshUpdate> {
        self.updates.recv().await
    }

    #[cfg(test)]
    pub(super) fn try_recv(&mut self) -> Option<ClockRefreshUpdate> {
        self.updates.try_recv().ok()
    }

    pub(super) async fn shutdown(&mut self) -> ClockRefreshShutdown {
        let _ = self.shutdown.send(true);
        let join_error = match self.task.as_mut() {
            Some(task) => task.await.err().map(|error| error.to_string()),
            None => None,
        };
        self.task.take();
        let updates = self.updates.try_recv().ok().into_iter().collect();
        ClockRefreshShutdown {
            updates,
            join_error,
        }
    }
}

impl Drop for ClockRefreshWorker {
    fn drop(&mut self) {
        let _ = self.shutdown.send(true);
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

pub(super) fn spawn_clock_refresh_worker_with<Refresh, RefreshFuture>(
    clock: ClockSupervisor,
    period: Duration,
    mut refresh: Refresh,
) -> ClockRefreshWorker
where
    Refresh: FnMut(ClockSupervisor) -> RefreshFuture + Send + 'static,
    RefreshFuture: Future<Output = (ClockSupervisor, Option<String>)> + Send + 'static,
{
    let (updates_tx, updates) = mpsc::channel(1);
    let (shutdown, mut shutdown_rx) = watch::channel(false);
    let task = tokio::spawn(async move {
        let mut clock = clock;
        let mut interval = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
        interval.set_missed_tick_behavior(MissedTickBehavior::Skip);

        'worker: loop {
            tokio::select! {
                biased;
                _ = shutdown_rx.changed() => break,
                _ = interval.tick() => {}
            }

            let permit = tokio::select! {
                biased;
                result = updates_tx.reserve() => match result {
                    Ok(permit) => permit,
                    Err(_) => break 'worker,
                },
                _ = shutdown_rx.changed() => break 'worker,
            };

            let refresh = refresh(clock);
            tokio::pin!(refresh);
            let (updated_clock, error) = tokio::select! {
                biased;
                result = &mut refresh => result,
                _ = shutdown_rx.changed() => break 'worker,
            };
            let update = ClockRefreshUpdate {
                clock: updated_clock.clone(),
                error,
            };
            clock = updated_clock;
            permit.send(update);
        }
    });
    ClockRefreshWorker {
        updates,
        shutdown,
        task: Some(task),
    }
}

fn spawn_clock_refresh_worker(clock: ClockSupervisor, period: Duration) -> ClockRefreshWorker {
    spawn_clock_refresh_worker_with(clock, period, |mut clock| async move {
        let error = clock.refresh().await.err().map(|error| error.to_string());
        (clock, error)
    })
}

pub fn dry_run(config_dir: &Path) -> Result<String> {
    load_transport_audit_runtime_config(config_dir)?;
    let effective = load_effective_config(config_dir)?;
    Ok(format!(
        "PaperMvpRuntime ready: PaperExecutionPort; core_feeds=18; scopes=18; fx_pairs=2; config_hash={}; raw_writes=0; derived_writes=0; replay_writes=0; auth=none; signing=none; order_submission=none",
        effective.hash_hex
    ))
}

/// Upper bounds (ms) of the loop-lag histogram buckets; the final implicit
/// bucket collects everything at or above the last entry.
pub(super) const LOOP_LAG_BUCKET_UPPER_MS: [u64; 6] = [1, 5, 10, 50, 100, 250];
/// A single loop turn at or above this is reported immediately.
pub(super) const LOOP_LAG_WARN_MS: u64 = 250;
/// Summary cadence in processed ticks (~60s at the 100ms tick).
pub(super) const LOOP_LAG_REPORT_EVERY_TICKS: u32 = 600;

/// Latency accounting for the single-threaded paper loop.
///
/// Ledger writes run inline on this loop (SQLite, `synchronous=FULL`), so the
/// summaries this emits are the decision input for whether those writes must
/// move to a dedicated thread (review task T10): sustained `avg_us` growth or
/// a `p99` bucket above the 100ms tick budget means yes.
pub(super) struct LoopStopwatch {
    label: &'static str,
    count: u64,
    total_ns: u128,
    max_ns: u128,
    bucket_counts: [u64; LOOP_LAG_BUCKET_UPPER_MS.len() + 1],
}

impl LoopStopwatch {
    pub(super) const fn new(label: &'static str) -> Self {
        Self {
            label,
            count: 0,
            total_ns: 0,
            max_ns: 0,
            bucket_counts: [0; LOOP_LAG_BUCKET_UPPER_MS.len() + 1],
        }
    }

    /// Record one loop turn; returns an operator warning line for outliers.
    pub(super) fn observe(&mut self, elapsed: Duration) -> Option<String> {
        let ns = elapsed.as_nanos();
        let ms = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX);
        self.count = self.count.saturating_add(1);
        self.total_ns = self.total_ns.saturating_add(ns);
        self.max_ns = self.max_ns.max(ns);
        let bucket = LOOP_LAG_BUCKET_UPPER_MS
            .iter()
            .position(|upper| ms < *upper)
            .unwrap_or(LOOP_LAG_BUCKET_UPPER_MS.len());
        self.bucket_counts[bucket] += 1;
        (ms >= LOOP_LAG_WARN_MS)
            .then(|| format!("paper loop-lag warn label={} elapsed_ms={ms}", self.label))
    }

    /// Smallest histogram upper bound covering >= 99% of samples
    /// (`None` when the 99th percentile falls beyond the last bucket).
    pub(super) fn p99_upper_ms(&self) -> Option<u64> {
        if self.count == 0 {
            return None;
        }
        let threshold = self.count.saturating_sub(self.count / 100);
        let mut cumulative = 0;
        for (index, bucket) in self.bucket_counts.iter().enumerate() {
            cumulative += bucket;
            if cumulative >= threshold {
                return LOOP_LAG_BUCKET_UPPER_MS.get(index).copied();
            }
        }
        None
    }

    /// Format the window summary and reset counters (None when empty).
    pub(super) fn drain_summary(&mut self) -> Option<String> {
        if self.count == 0 {
            return None;
        }
        let avg_us = (self.total_ns / u128::from(self.count)) / 1_000;
        let max_us = self.max_ns / 1_000;
        let p99 = match self.p99_upper_ms() {
            Some(upper) => format!("p99_le_ms={upper}"),
            None => format!(
                "p99_gt_ms={}",
                LOOP_LAG_BUCKET_UPPER_MS[LOOP_LAG_BUCKET_UPPER_MS.len() - 1]
            ),
        };
        let line = format!(
            "paper loop-lag label={} count={} avg_us={avg_us} max_us={max_us} {p99}",
            self.label, self.count
        );
        *self = Self::new(self.label);
        Some(line)
    }
}

pub async fn run(
    config_dir: &Path,
    output_dir: &Path,
    dry: bool,
    duration: Option<Duration>,
    planned_stop: bool,
) -> Result<()> {
    if dry {
        println!("{}", dry_run(config_dir)?);
        return Ok(());
    }
    let target = duration.unwrap_or(Duration::from_secs(3_600));
    let first_ready_deadline = Duration::from_secs(300);
    let qualified_wall_deadline = first_ready_deadline.saturating_add(target.saturating_mul(5) / 4);
    let mut runtime =
        PaperMvpRuntime::start_with_acceptance_target(config_dir, output_dir, target)?;
    let mut clock = match bootstrap_clock(&runtime.effective_config.config.clock).await {
        Ok(clock) => {
            runtime.apply_clock_supervisor(&clock);
            runtime.persist_clock_supervisor(&clock, "bootstrap")?;
            clock
        }
        Err(error) => {
            let reason = format!("public clock bootstrap failed: {error}");
            runtime.record_clock_failure("bootstrap", &reason)?;
            runtime.record_runtime_failure(&reason);
            runtime.finish_with_stop_with_fatal(
                false,
                "public-clock-bootstrap-fatal",
                Some(&reason),
            )?;
            anyhow::bail!(reason);
        }
    };
    let ingress_clock = IngressClock::new(runtime.started);
    let mut sources =
        match PaperPublicSources::start_with_ingress_clock(config_dir, ingress_clock).await {
            Ok(sources) => sources,
            Err(error) => {
                let reason = format!("start three-venue public paper sources: {error:#}");
                runtime.record_runtime_failure(&reason);
                runtime.finish_with_stop_with_fatal(
                    false,
                    "public-source-start-fatal",
                    Some(&reason),
                )?;
                anyhow::bail!(reason);
            }
        };
    runtime.attach_ingress_health(sources.ingress_health.clone());
    let finalization_fallback = runtime.finalization_fallback();
    let runtime_started = runtime.started;
    let stablecoin_usd_mode = runtime.effective_config.config.stablecoin_usd_mode;
    let clock_refresh_period =
        Duration::from_millis(runtime.effective_config.config.clock.refresh_interval_ms);
    let coordinator_worker = PaperCoordinatorWorker::spawn(runtime)?;
    let mut ingress_coordinator = IngressCoordinator::new();
    let mut tick = tokio::time::interval(Duration::from_millis(100));
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut clock_refresh_worker = spawn_clock_refresh_worker(clock.clone(), clock_refresh_period);
    println!(
        "PaperMvpRuntime active: 3 venues + Kraken FX, PaperExecutionPort only; no auth/signing/order submission"
    );

    let shutdown_signal = tokio::signal::ctrl_c();
    tokio::pin!(shutdown_signal);
    let mut fatal = None;
    let mut tick_lag = LoopStopwatch::new("tick");
    let mut event_lag = LoopStopwatch::new("adapter-event");
    let mut ticks_since_lag_report: u32 = 0;
    let mut stop_reason = loop {
        tokio::select! {
            signal = &mut shutdown_signal => {
                match signal.context("wait for Ctrl-C") {
                    Ok(()) => {
                        eprintln!("paper shutdown phase=signal-received");
                        break "signal";
                    }
                    Err(error) => {
                        let reason = format!("wait for Ctrl-C failed: {error:#}");
                        let _ = coordinator_worker.record_runtime_failure(&reason).await;
                        fatal = Some(reason);
                        break "signal-fatal";
                    }
                }
            }
            event = sources.critical_receiver.recv() => {
                let Some(event) = event else {
                    fatal = Some("paper critical ingress channel closed".into());
                    break "public-source-fatal";
                };
                let event_started = Instant::now();
                let result = match ingress_coordinator
                    .push_critical(event)
                    .map_err(anyhow::Error::from)
                {
                    Ok(ready) => coordinator_worker.submit_ingress(ready, clock.clone()).await,
                    Err(error) => Err(error),
                };
                if let Err(error) = result {
                    let reason = format!("paper critical ingress failed: {error:#}");
                    let _ = coordinator_worker.record_runtime_failure(&reason).await;
                    fatal = Some(reason);
                    break "runtime-fatal";
                }
                if let Some(warning) = event_lag.observe(event_started.elapsed()) {
                    eprintln!("{warning}");
                }
            }
            batch = sources.transport_receiver.recv_batch() => {
                let Some(batch) = batch else {
                    fatal = Some("paper transport ingress channel closed".into());
                    break "public-source-fatal";
                };
                let event_started = Instant::now();
                let result = match ingress_coordinator
                    .push_transport_batch(batch)
                    .map_err(anyhow::Error::from)
                {
                    Ok(ready) => coordinator_worker.submit_ingress(ready, clock.clone()).await,
                    Err(error) => Err(error),
                };
                if let Err(error) = result {
                    let reason = format!("paper transport ingress failed: {error:#}");
                    let _ = coordinator_worker.record_runtime_failure(&reason).await;
                    fatal = Some(reason);
                    break "runtime-fatal";
                }
                if let Some(warning) = event_lag.observe(event_started.elapsed()) {
                    eprintln!("{warning}");
                }
            }
            loop_event = next_clock_refresh_loop_event(&mut tick, &mut clock_refresh_worker) => {
                match loop_event {
                    ClockRefreshLoopEvent::Tick => {
                        let tick_started = Instant::now();
                        if let Err(error) = drain_ingress_through_worker(
                            &coordinator_worker,
                            &mut sources,
                            &mut ingress_coordinator,
                            &clock,
                            CriticalIngress::Tick,
                            "tick",
                        )
                        .await
                        {
                            let reason = format!("paper ingress tick barrier failed: {error:#}");
                            let _ = coordinator_worker.record_runtime_failure(&reason).await;
                            fatal = Some(reason);
                            break "runtime-fatal";
                        }
                        if let Some(reason) =
                            blocking_public_source_fatal_for_mode(stablecoin_usd_mode, &sources)
                        {
                            fatal = Some(reason);
                            break "public-source-fatal";
                        }
                        let wall_now = wall_now_utc_ns();
                        let audit = sources.fx.audit_snapshot(wall_now);
                        let tick_result = coordinator_worker.tick(clock.clone(), audit, wall_now).await;
                        let coordinator_tick = match tick_result {
                            Ok(tick) => tick,
                            Err(error) => {
                                let reason = format!("paper runtime tick failed: {error:#}");
                                let _ = coordinator_worker.record_runtime_failure(&reason).await;
                                fatal = Some(reason);
                                break "runtime-fatal";
                            }
                        };
                        let _economic_time = coordinator_tick.elapsed;
                        if let Some(warning) = tick_lag.observe(tick_started.elapsed()) {
                            eprintln!("{warning}");
                        }
                        ticks_since_lag_report += 1;
                        if ticks_since_lag_report >= LOOP_LAG_REPORT_EVERY_TICKS {
                            ticks_since_lag_report = 0;
                            for line in [tick_lag.drain_summary(), event_lag.drain_summary()]
                                .into_iter()
                                .flatten()
                            {
                                eprintln!("{line}");
                            }
                        }
                        let acceptance = coordinator_tick.acceptance;
                        if duration.is_some() && acceptance.qualified_ready_complete {
                            break "duration";
                        }
                        if acceptance.first_all_ready_ms.is_none()
                            && runtime_started.elapsed() >= first_ready_deadline
                        {
                            fatal = Some(
                                "all 18 scopes did not become ready within five minutes".into(),
                            );
                            break "first-ready-timeout";
                        }
                        if duration.is_some() && runtime_started.elapsed() >= qualified_wall_deadline
                        {
                            fatal = Some(format!(
                                "qualified readiness target was not reached within {:?}",
                                qualified_wall_deadline
                            ));
                            break "qualified-ready-timeout";
                        }
                    }
                    ClockRefreshLoopEvent::Refresh(update) => match update {
                        Some(update) => {
                            clock = update.clock;
                            let update_error = update.error;
                            match coordinator_worker
                                .apply_clock(clock.clone(), Some("refresh"))
                                .await
                            {
                                Ok(true) => {
                                    fatal = Some("clock anchor discontinuity".into());
                                    break "clock-fatal-discontinuity";
                                }
                                Ok(false) => {}
                                Err(error) => {
                                    let reason =
                                        format!("apply periodic clock refresh failed: {error:#}");
                                    let _ = coordinator_worker.record_runtime_failure(&reason).await;
                                    fatal = Some(reason);
                                    break "clock-refresh-fatal";
                                }
                            }
                            if let Some(error) = update_error {
                                eprintln!("paper clock refresh degraded: {error}");
                            }
                        }
                        None => {
                            let reason =
                                "clock refresh worker update channel closed unexpectedly".to_owned();
                            let _ = coordinator_worker.record_runtime_failure(&reason).await;
                            fatal = Some(reason);
                            break "clock-refresh-worker-fatal";
                        }
                    },
                }
            }
        }
    };

    if let Err(error) = drain_ingress_through_worker(
        &coordinator_worker,
        &mut sources,
        &mut ingress_coordinator,
        &clock,
        CriticalIngress::Stop(StopRequest::new(stop_reason)),
        "stop",
    )
    .await
    {
        let reason = format!("paper ingress stop barrier failed: {error:#}");
        let _ = coordinator_worker.record_runtime_failure(&reason).await;
        if fatal.is_none() {
            stop_reason = "ingress-stop-fatal";
        }
        merge_fatal_reason(&mut fatal, reason);
    }

    let refresh_shutdown = clock_refresh_worker.shutdown().await;
    for update in refresh_shutdown.updates {
        clock = update.clock;
        let update_error = update.error;
        match coordinator_worker
            .apply_clock(clock.clone(), Some("refresh"))
            .await
        {
            Ok(true) if fatal.is_none() => {
                fatal = Some("clock anchor discontinuity".into());
                stop_reason = "clock-fatal-discontinuity";
            }
            Ok(_) => {}
            Err(error) => {
                let reason = format!("apply completed clock refresh during shutdown: {error:#}");
                let _ = coordinator_worker.record_runtime_failure(&reason).await;
                if fatal.is_none() {
                    fatal = Some(reason);
                    stop_reason = "clock-refresh-shutdown-fatal";
                }
            }
        }
        if let Some(error) = update_error {
            eprintln!("paper clock refresh degraded: {error}");
        }
    }
    if let Some(error) = refresh_shutdown.join_error {
        let reason = format!("clock refresh worker join failed: {error}");
        let _ = coordinator_worker.record_runtime_failure(&reason).await;
        if fatal.is_none() {
            fatal = Some(reason);
            stop_reason = "clock-refresh-worker-fatal";
        }
    }

    // Final loop-lag flush so short runs still leave the T10 decision data.
    for line in [tick_lag.drain_summary(), event_lag.drain_summary()]
        .into_iter()
        .flatten()
    {
        eprintln!("{line}");
    }

    let requested_planned = planned_stop || stop_reason == "duration";
    let stop_at = sources.ingress_clock.now();
    let stop_plan_result: Result<CoordinatorStopPlan> = async {
        let stop_plan = coordinator_worker.plan_stop(stop_at).await?;
        if stop_plan.requires_stop_grace {
            let _ = run_exit_grace_worker(
                &coordinator_worker,
                &mut sources,
                &mut ingress_coordinator,
                stablecoin_usd_mode,
                ExitGraceClock {
                    clock: &clock,
                    duration: Duration::from_secs(60),
                    pump_deadline: stop_plan.grace_deadline,
                },
            )
            .await?;
        }
        Ok(stop_plan)
    }
    .await;

    let final_ingress_result = with_ingress_quiesce_timeout(
        FINAL_INGRESS_QUIESCE_TIMEOUT,
        quiesce_and_drain_final_ingress_worker(
            &coordinator_worker,
            &mut sources,
            &mut ingress_coordinator,
            &clock,
        ),
    )
    .await;
    let (mut stop_phase_result, stop_plan) = match stop_plan_result {
        Ok(stop_plan) => (Ok(()), Some(stop_plan)),
        Err(error) => (Err(error), None),
    };
    let final_barrier = match final_ingress_result {
        Ok(barrier) => Some(barrier),
        Err(error) => {
            stop_phase_result = merge_stop_phase_results(stop_phase_result, Err(error));
            None
        }
    };
    if stop_phase_result.is_ok() {
        if let (Some(stop_plan), Some(final_barrier)) = (stop_plan, final_barrier) {
            stop_phase_result =
                finalize_stop_after_final_ingress(&coordinator_worker, stop_plan, final_barrier)
                    .await;
        }
    }

    let coordinator_state = coordinator_worker.into_state().await;
    let fx_diagnostic_only = fx_is_diagnostic_only(stablecoin_usd_mode);
    let PaperCoordinatorState {
        mut runtime,
        join_error,
    } = match coordinator_state {
        Ok(state) => state,
        Err(error) => {
            return finalize_coordinator_handoff_failure(
                finalization_fallback,
                error,
                async move { sources.shutdown(fx_diagnostic_only).await },
            )
            .await;
        }
    };
    if let Some(reason) = join_error {
        runtime.record_runtime_failure(&reason);
        merge_fatal_reason(&mut fatal, reason.clone());
        stop_phase_result =
            merge_stop_phase_results(stop_phase_result, Err(anyhow::anyhow!(reason)));
    }

    finalize_after_stop_phase(
        runtime,
        stop_phase_result,
        fatal,
        requested_planned,
        stop_reason,
        async move {
            eprintln!("paper shutdown phase=public-sources-begin");
            sources.shutdown(fx_diagnostic_only).await
        },
    )
    .await
}

pub(super) async fn finalize_stop_after_final_ingress(
    worker: &PaperCoordinatorWorker,
    stop_plan: CoordinatorStopPlan,
    final_barrier: CoordinatorBarrier,
) -> Result<()> {
    worker.finalize_stop(stop_plan, final_barrier).await
}

pub(super) async fn finalize_coordinator_handoff_failure<Shutdown>(
    fallback: PaperMvpFinalizationFallback,
    handoff_error: anyhow::Error,
    shutdown: Shutdown,
) -> Result<()>
where
    Shutdown: Future<Output = Result<()>>,
{
    let reason = format!("paper coordinator handoff failed: {handoff_error:#}");
    let finish_result = fallback.finish_failure(&reason);
    let shutdown_result = shutdown.await;
    let mut detail = reason;
    if let Err(error) = finish_result {
        detail.push_str(&format!("; fallback finalization failed: {error:#}"));
    }
    if let Err(error) = shutdown_result {
        detail.push_str(&format!("; public source shutdown failed: {error:#}"));
    }
    anyhow::bail!(detail)
}

fn merge_fatal_reason(fatal: &mut Option<String>, reason: String) {
    match fatal {
        Some(existing) => {
            existing.push_str("; ");
            existing.push_str(&reason);
        }
        None => *fatal = Some(reason),
    }
}

fn merge_stop_phase_results(stop_phase: Result<()>, final_ingress: Result<()>) -> Result<()> {
    match (stop_phase, final_ingress) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(error), Ok(())) | (Ok(()), Err(error)) => Err(error),
        (Err(stop_error), Err(ingress_error)) => Err(anyhow::anyhow!(
            "{stop_error:#}; final ingress quiesce failed: {ingress_error:#}"
        )),
    }
}

pub(super) async fn with_ingress_quiesce_timeout<Quiesce, Output>(
    timeout: Duration,
    quiesce: Quiesce,
) -> Result<Output>
where
    Quiesce: Future<Output = Result<Output>>,
{
    tokio::time::timeout(timeout, quiesce).await.map_err(|_| {
        anyhow::anyhow!(
            "paper ingress quiesce timed out after {} ms",
            timeout.as_millis()
        )
    })?
}

async fn quiesce_and_drain_final_ingress_worker(
    worker: &PaperCoordinatorWorker,
    sources: &mut PaperPublicSources,
    coordinator: &mut IngressCoordinator,
    clock: &ClockSupervisor,
) -> Result<CoordinatorBarrier> {
    let producer_stop = sources.stop_ingress_producers().await;
    while !sources.book_bridges_finished() {
        tokio::select! {
            event = sources.critical_receiver.recv() => {
                match event {
                    Some(event) => {
                        let ready = coordinator.push_critical(event)?;
                        worker.submit_ingress(ready, clock.clone()).await?;
                    }
                    None if sources.book_bridges_finished() => break,
                    None => anyhow::bail!("critical ingress closed before book bridges quiesced"),
                }
            }
            batch = sources.transport_receiver.recv_batch() => {
                let batch = batch.context(
                    "transport ingress closed while book bridges were quiescing"
                )?;
                let ready = coordinator.push_transport_batch(batch)?;
                worker.submit_ingress(ready, clock.clone()).await?;
            }
        }
    }
    let bridge_join = sources.join_book_bridges().await;
    let final_barrier = drain_ingress_through_worker(
        worker,
        sources,
        coordinator,
        clock,
        CriticalIngress::Tick,
        "producer-quiesced-final-barrier",
    )
    .await;

    let mut errors = Vec::new();
    if let Err(error) = producer_stop {
        errors.push(format!("stop public ingress producers: {error:#}"));
    }
    if let Err(error) = bridge_join {
        errors.push(format!("join public book bridges: {error:#}"));
    }
    let final_barrier = match final_barrier {
        Ok(barrier) => Some(barrier),
        Err(error) => {
            errors.push(format!("drain final public ingress barrier: {error:#}"));
            None
        }
    };
    if errors.is_empty() {
        Ok(final_barrier.expect("successful final ingress drain returns a barrier"))
    } else {
        anyhow::bail!(errors.join("; "))
    }
}

async fn drain_ingress_through_worker(
    worker: &PaperCoordinatorWorker,
    sources: &mut PaperPublicSources,
    coordinator: &mut IngressCoordinator,
    clock: &ClockSupervisor,
    control: CriticalIngress,
    context: &str,
) -> Result<CoordinatorBarrier> {
    let control = stamped_critical(&sources.ingress_clock, control);
    let control_sequence = control.stamp.ingress_sequence;
    let ready = coordinator.push_critical(control)?;
    worker.submit_ingress(ready, clock.clone()).await?;
    loop {
        match coordinator.finish_through(control_sequence) {
            Ok(()) => {
                return worker.barrier().await;
            }
            Err(gap) => {
                if let Some(fatal) = sources.ingress_health.fatal_diagnostic() {
                    anyhow::bail!("{gap}; {fatal}");
                }
            }
        }
        tokio::select! {
            event = sources.critical_receiver.recv() => {
                let event = event.with_context(|| {
                    format!("critical ingress closed before {context} barrier")
                })?;
                let ready = coordinator.push_critical(event)?;
                worker.submit_ingress(ready, clock.clone()).await?;
            }
            batch = sources.transport_receiver.recv_batch() => {
                let batch = batch.with_context(|| {
                    format!("transport ingress closed before {context} barrier")
                })?;
                let ready = coordinator.push_transport_batch(batch)?;
                worker.submit_ingress(ready, clock.clone()).await?;
            }
        }
    }
}

fn blocking_public_source_fatal_for_mode(
    stablecoin_usd_mode: paper_mvp::StablecoinUsdMode,
    sources: &PaperPublicSources,
) -> Option<String> {
    sources.fatal_diagnostic().or_else(|| {
        (!fx_is_diagnostic_only(stablecoin_usd_mode))
            .then(|| sources.fx_fatal_diagnostic())
            .flatten()
    })
}

pub(super) async fn finalize_after_stop_phase<Shutdown>(
    mut runtime: PaperMvpRuntime,
    stop_phase_result: Result<()>,
    prior_fatal: Option<String>,
    requested_planned: bool,
    stop_reason: &str,
    shutdown: Shutdown,
) -> Result<()>
where
    Shutdown: Future<Output = Result<()>>,
{
    let mut fatal = prior_fatal;
    let had_prior_fatal = fatal.is_some();
    let mut persisted_stop_reason = stop_reason.to_owned();

    if let Err(error) = stop_phase_result {
        let reason = format!("paper stop phase failed: {error:#}");
        runtime.record_runtime_failure(&reason);
        merge_fatal_reason(&mut fatal, reason);
        if !had_prior_fatal {
            persisted_stop_reason = "stop-grace-fatal".to_owned();
        }
    }

    let planned = requested_planned && fatal.is_none();
    eprintln!("paper shutdown phase=acceptance-begin planned={planned}");
    let persisted_fatal = fatal.clone();
    if let Err(error) = finish_before_public_shutdown(
        move || {
            runtime.finish_with_stop_with_fatal(
                planned,
                &persisted_stop_reason,
                persisted_fatal.as_deref(),
            )
        },
        shutdown,
    )
    .await
    {
        merge_fatal_reason(
            &mut fatal,
            format!("paper finalization or public shutdown failed: {error:#}"),
        );
    }

    if let Some(reason) = fatal {
        anyhow::bail!("paper public source failed closed: {reason}");
    }
    Ok(())
}

pub(super) async fn finish_before_public_shutdown<Finish, Shutdown>(
    finish: Finish,
    shutdown: Shutdown,
) -> Result<()>
where
    Finish: FnOnce() -> Result<()>,
    Shutdown: Future<Output = Result<()>>,
{
    let finish_result = finish();
    let shutdown_result = shutdown.await;
    finish_result?;
    shutdown_result?;
    Ok(())
}
pub(super) fn process_ordered_ingress(
    runtime: &mut PaperMvpRuntime,
    ready: Vec<OrderedIngress>,
    shadow_trust: &mut ShadowTrustTracker,
    trust_version: &mut u64,
    clock: &ClockSupervisor,
) -> Result<()> {
    for event in ready {
        let socket_receive = event.socket_receive;
        match event.payload {
            IngressPayload::Critical(payload) => process_adapter_event(
                runtime,
                payload,
                event.stamp.admission_time,
                socket_receive,
                shadow_trust,
                trust_version,
                clock,
            )?,
            IngressPayload::Transport(observation) => {
                runtime
                    .ws_continuity
                    .observe(&observation, event.stamp.admission_time);
            }
        }
    }
    Ok(())
}

pub(super) fn process_adapter_event(
    runtime: &mut PaperMvpRuntime,
    event: CriticalIngress,
    producer_admission: MonotonicNs,
    socket_receive: Option<venue_api::SocketReceiveStamp>,
    shadow_trust: &mut ShadowTrustTracker,
    trust_version: &mut u64,
    clock: &ClockSupervisor,
) -> Result<()> {
    match event {
        CriticalIngress::Rebuild { key, generation } => {
            shadow_trust.reset(key);
            runtime.ws_continuity.revoke_book(key);
            runtime.begin_book_rebuild(BookRebuildIngress::new(
                producer_admission,
                key,
                generation,
            ))?;
            publish_book_trust(runtime, key, trust_version, false, producer_admission)?;
        }
        CriticalIngress::Book(event) if event.role == PaperBookRole::Primary => {
            let key = event.key;
            if shadow_trust.admit_primary(&event) {
                publish_book_trust(runtime, key, trust_version, false, producer_admission)?;
                let ingress = primary_book_ingress_with_receive(
                    runtime,
                    &event,
                    clock,
                    producer_admission,
                    socket_receive,
                );
                runtime.ingest_book(ingress)?;
            }
            if shadow_trust.take_pending_rebuild(key) {
                runtime.begin_book_rebuild(BookRebuildIngress::new(
                    producer_admission,
                    key,
                    event.generation,
                ))?;
                publish_book_trust(runtime, key, trust_version, false, producer_admission)?;
                runtime.record_runtime_failure("shadow primary queue overflow");
            }
        }
        CriticalIngress::Book(shadow) => {
            let outcome = shadow_trust.observe_shadow(&shadow);
            let confirmed_primary = shadow_trust
                .take_full_book_consensus_snapshot(shadow.key, outcome)
                .into_iter()
                .collect::<Vec<_>>();
            let confirmed_primary = if confirmed_primary.is_empty() {
                shadow_trust.take_confirmed_primary(shadow.key)
            } else {
                confirmed_primary
            };
            runtime.record_shadow_outcome(shadow.key, outcome);
            if outcome == ShadowTrustOutcome::CurrentPrimaryConfirmed {
                if let Some(candidate) = confirmed_primary.last() {
                    runtime.ws_continuity.confirm_book(
                        shadow.key,
                        candidate.generation,
                        shadow.generation,
                    );
                    publish_book_trust(
                        runtime,
                        shadow.key,
                        trust_version,
                        true,
                        producer_admission,
                    )?;
                }
            }
            match outcome {
                ShadowTrustOutcome::CurrentPrimaryConflicted => {
                    runtime.ws_continuity.revoke_book(shadow.key);
                    publish_book_trust(
                        runtime,
                        shadow.key,
                        trust_version,
                        false,
                        producer_admission,
                    )?;
                    runtime.record_interruption(format!(
                        "primary_shadow_mismatch:{:?}:{:?}",
                        shadow.key.venue, shadow.key.ticker
                    ));
                }
                ShadowTrustOutcome::CurrentPrimaryConfirmed
                | ShadowTrustOutcome::OtherPrimaryConflicted
                | ShadowTrustOutcome::OtherPrimaryConfirmed
                | ShadowTrustOutcome::Ignored => {}
            }
        }
        CriticalIngress::Fatal(reason) => anyhow::bail!(reason),
        CriticalIngress::Tick | CriticalIngress::Stop(_) => {}
    }
    Ok(())
}

#[cfg(test)]
pub(super) fn confirmed_primary_book_ingress(
    runtime: &PaperMvpRuntime,
    candidate: &PaperBookEvent,
    clock: &ClockSupervisor,
    producer_admission: MonotonicNs,
) -> BookIngress {
    primary_book_ingress_with_receive(runtime, candidate, clock, producer_admission, None)
}

fn primary_book_ingress_with_receive(
    runtime: &PaperMvpRuntime,
    candidate: &PaperBookEvent,
    clock: &ClockSupervisor,
    producer_admission: MonotonicNs,
    socket_receive: Option<venue_api::SocketReceiveStamp>,
) -> BookIngress {
    let at = producer_admission;
    let source_utc_ns = candidate.source_event_time_ns;
    let receive_utc_ns = socket_receive
        .map(|receive| receive.wall_utc_ns)
        .unwrap_or_else(wall_now_utc_ns);
    let source_time = source_utc_ns
        .and_then(|source| conservative_source_time(runtime, clock, source, receive_utc_ns, at));
    let mut update = if candidate.snapshot {
        BookUpdate::snapshot(
            candidate.generation,
            candidate.cursor,
            candidate.bids.clone(),
            candidate.asks.clone(),
        )
    } else {
        BookUpdate::delta(
            candidate.generation,
            candidate.cursor,
            candidate.bids.clone(),
            candidate.asks.clone(),
        )
    };
    if let Some(source_time) = source_time {
        let source_utc_ns = source_utc_ns.expect("source time implies raw source UTC");
        update = update.with_source_times(source_utc_ns, source_time);
    }
    BookIngress::new(at, candidate.key, update)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn admit_fx_mark(
    runtime: &PaperMvpRuntime,
    clock: &ClockSupervisor,
    deduplicator: &mut FxDeduplicator,
    pair: FxPair,
    generation: u64,
    mark: &reference_fx::KrakenFxAuditMark,
    wall_now: i128,
    at: MonotonicNs,
) -> Option<(i128, MonotonicNs)> {
    let source_utc_ns = mark.source_time_utc_ns?;
    let source_time = conservative_source_time(runtime, clock, source_utc_ns, wall_now, at)?;
    if !deduplicator.should_ingest(pair, generation, mark) {
        return None;
    }
    Some((source_utc_ns, source_time))
}

#[allow(clippy::too_many_arguments)]
pub(super) fn ingest_fx_audit_snapshot(
    runtime: &mut PaperMvpRuntime,
    audit: reference_fx::KrakenFxAuditSnapshot,
    fx_version: &mut u64,
    deduplicator: &mut FxDeduplicator,
    clock: &ClockSupervisor,
    wall_now: i128,
    at: MonotonicNs,
) -> Result<()> {
    runtime.fx_ws_continuity.observe_snapshot(
        audit.generation,
        audit.ready,
        audit.last_inbound_receive_time_utc_ns,
        std::iter::empty::<FxPair>(),
        at,
    );
    let mut validated_bbo_pairs = Vec::new();
    for (pair, mark) in [
        (FxPair::UsdtUsd, audit.usdt_usd.as_ref()),
        (FxPair::UsdcUsd, audit.usdc_usd.as_ref()),
    ] {
        let Some(mark) = mark else {
            continue;
        };
        let Some((source_utc_ns, source_time)) = admit_fx_mark(
            runtime,
            clock,
            deduplicator,
            pair,
            audit.generation,
            mark,
            wall_now,
            at,
        ) else {
            continue;
        };
        *fx_version = fx_version.saturating_add(1);
        let version = StateVersion(*fx_version);
        runtime.ingest_fx_mark(
            FxIngress {
                economic_time: at,
                source_time,
                source_utc_ns: Some(source_utc_ns),
                pair,
                version,
            },
            FxBbo::new(mark.bid, mark.ask),
        )?;
        runtime.ingest_trust(TrustIngress {
            economic_time: at,
            key: TrustKey::Fx(pair),
            state: paper_mvp::TrustState::usable(version),
        })?;
        validated_bbo_pairs.push(pair);
    }
    runtime.fx_ws_continuity.observe_snapshot(
        audit.generation,
        audit.ready,
        audit.last_inbound_receive_time_utc_ns,
        validated_bbo_pairs,
        at,
    );
    Ok(())
}

pub(super) struct ExitGraceClock<'a> {
    clock: &'a ClockSupervisor,
    duration: Duration,
    pump_deadline: MonotonicNs,
}

pub(super) fn clamp_exit_grace_watermark(
    now: MonotonicNs,
    pump_deadline: MonotonicNs,
) -> MonotonicNs {
    MonotonicNs(now.0.min(pump_deadline.0))
}

async fn run_exit_grace_worker(
    worker: &PaperCoordinatorWorker,
    sources: &mut PaperPublicSources,
    ingress_coordinator: &mut IngressCoordinator,
    stablecoin_usd_mode: paper_mvp::StablecoinUsdMode,
    grace: ExitGraceClock<'_>,
) -> Result<CoordinatorBarrier> {
    let wall_deadline = tokio::time::Instant::now() + grace.duration;
    let mut tick = tokio::time::interval(Duration::from_millis(100));
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut requires_stop_grace = true;
    while tokio::time::Instant::now() < wall_deadline && requires_stop_grace {
        tokio::select! {
            event = sources.critical_receiver.recv() => {
                let event = event.context("critical ingress channel closed during stop grace")?;
                let ready = ingress_coordinator.push_critical(event)?;
                worker.submit_ingress(ready, grace.clock.clone()).await?;
            }
            batch = sources.transport_receiver.recv_batch() => {
                let batch = batch.context("transport ingress channel closed during stop grace")?;
                let ready = ingress_coordinator.push_transport_batch(batch)?;
                worker.submit_ingress(ready, grace.clock.clone()).await?;
            }
            _ = tick.tick() => {
                drain_ingress_through_worker(
                    worker,
                    sources,
                    ingress_coordinator,
                    grace.clock,
                    CriticalIngress::Tick,
                    "exit-grace-tick",
                )
                .await?;
                if let Some(reason) =
                    blocking_public_source_fatal_for_mode(stablecoin_usd_mode, sources)
                {
                    anyhow::bail!("public source failed during stop grace: {reason}");
                }
                let wall_now = wall_now_utc_ns();
                let audit = sources.fx.audit_snapshot(wall_now);
                requires_stop_grace = worker.exit_grace_tick(
                    grace.clock.clone(),
                    audit,
                    wall_now,
                    grace.pump_deadline,
                ).await?;
            }
        }
    }
    drain_ingress_through_worker(
        worker,
        sources,
        ingress_coordinator,
        grace.clock,
        CriticalIngress::Tick,
        "exit-grace-final-barrier",
    )
    .await
}

pub(super) fn conservative_source_time(
    runtime: &PaperMvpRuntime,
    clock: &ClockSupervisor,
    source_utc_ns: i128,
    receive_utc_ns: i128,
    receive_monotonic: MonotonicNs,
) -> Option<MonotonicNs> {
    let observed_at = Instant::now();
    if clock.status_at(observed_at) != ClockStatus::Healthy {
        return None;
    }
    clock
        .anchor()
        .conservative_source_time(
            receive_utc_ns,
            receive_monotonic,
            source_utc_ns,
            clock.drift_bound_ns(observed_at),
            runtime
                .effective_config
                .config
                .clock
                .future_tolerance_ms
                .saturating_mul(1_000_000),
        )
        .ok()
}
