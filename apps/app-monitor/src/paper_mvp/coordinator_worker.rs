use super::*;
use std::any::Any;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::{mpsc, oneshot};

pub(super) const COORDINATOR_CAPACITY: usize = 4_096;
const COORDINATOR_REPLY_TIMEOUT: Duration = Duration::from_millis(500);

pub(super) struct CoordinatorTick {
    pub(super) elapsed: MonotonicNs,
    pub(super) acceptance: paper_mvp::AcceptanceReport,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct CoordinatorBarrier {
    pub(super) watermark: Option<MonotonicNs>,
    /// Final contiguous ingress cutoff. This includes the stamped barrier Tick
    /// so actions scheduled by the last data frame can run before handoff.
    pub(super) data_watermark: Option<MonotonicNs>,
    /// Real producer data only; control Tick/Stop stamps cannot hide a payload
    /// that crossed the grace deadline.
    pub(super) late_data_watermark: Option<MonotonicNs>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct CoordinatorStopPlan {
    pub(super) stop_at: MonotonicNs,
    pub(super) grace_deadline: MonotonicNs,
    pub(super) requires_stop_grace: bool,
}

#[cfg(test)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct CoordinatorHealth {
    pub(super) capacity: usize,
    pub(super) queue_depth: usize,
    pub(super) queue_high_water: usize,
    pub(super) rejected_total: u64,
    pub(super) failure_reason: Option<String>,
}

struct CoordinatorHealthState {
    capacity: usize,
    queue_depth: AtomicUsize,
    queue_high_water: AtomicUsize,
    rejected_total: AtomicU64,
    failure_reason: Mutex<Option<String>>,
}

impl CoordinatorHealthState {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            queue_depth: AtomicUsize::new(0),
            queue_high_water: AtomicUsize::new(0),
            rejected_total: AtomicU64::new(0),
            failure_reason: Mutex::new(None),
        }
    }

    fn enqueue(&self) {
        let depth = self.queue_depth.fetch_add(1, Ordering::SeqCst) + 1;
        self.queue_high_water.fetch_max(depth, Ordering::SeqCst);
    }

    fn dequeue(&self) {
        let _ = self
            .queue_depth
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |depth| {
                Some(depth.saturating_sub(1))
            });
    }

    fn fail(&self, reason: String, rejected: bool) -> String {
        if rejected {
            self.rejected_total.fetch_add(1, Ordering::SeqCst);
        }
        let mut failure = self.failure_reason.lock().expect("coordinator health");
        if failure.is_none() {
            *failure = Some(reason);
        }
        failure.clone().expect("failure assigned above")
    }

    fn failure_reason(&self) -> Option<String> {
        self.failure_reason
            .lock()
            .expect("coordinator health")
            .clone()
    }

    #[cfg(test)]
    fn snapshot(&self) -> CoordinatorHealth {
        CoordinatorHealth {
            capacity: self.capacity,
            queue_depth: self.queue_depth.load(Ordering::SeqCst),
            queue_high_water: self.queue_high_water.load(Ordering::SeqCst),
            rejected_total: self.rejected_total.load(Ordering::SeqCst),
            failure_reason: self.failure_reason(),
        }
    }
}

enum CoordinatorCommand {
    Ingress {
        ready: Vec<OrderedIngress>,
        clock: ClockSupervisor,
    },
    Barrier(oneshot::Sender<Result<CoordinatorBarrier>>),
    Clock {
        clock: ClockSupervisor,
        persist_kind: Option<&'static str>,
        response: oneshot::Sender<Result<bool>>,
    },
    Tick {
        clock: ClockSupervisor,
        audit: reference_fx::KrakenFxAuditSnapshot,
        wall_now_utc_ns: i128,
        response: oneshot::Sender<Result<CoordinatorTick>>,
    },
    RecordFailure(String),
    PlanStop {
        at: MonotonicNs,
        response: oneshot::Sender<Result<CoordinatorStopPlan>>,
    },
    ExitGraceTick {
        clock: ClockSupervisor,
        audit: reference_fx::KrakenFxAuditSnapshot,
        wall_now_utc_ns: i128,
        pump_deadline: MonotonicNs,
        response: oneshot::Sender<Result<bool>>,
    },
    FinalizeStop {
        plan: CoordinatorStopPlan,
        barrier: CoordinatorBarrier,
        response: oneshot::Sender<Result<()>>,
    },
    #[cfg(test)]
    TestLedgerMutation {
        record: HealthRollupRecord,
        response: oneshot::Sender<Result<()>>,
    },
    #[cfg(test)]
    TestPanic,
    ReturnState(oneshot::Sender<Result<()>>),
}

struct QueuedCoordinatorCommand(CoordinatorCommand);

/// Standard-thread owner for economic state. Socket callbacks and the async
/// loop only stamp/drain ingress and submit typed work; SQLite waits happen on
/// this thread and therefore cannot rewrite producer admission timestamps.
pub(super) struct PaperCoordinatorWorker {
    sender: mpsc::Sender<QueuedCoordinatorCommand>,
    health: Arc<CoordinatorHealthState>,
    completion: Option<oneshot::Receiver<PaperCoordinatorState>>,
    join: Option<std::thread::JoinHandle<()>>,
    reply_timeout: Duration,
}

pub(super) struct PaperCoordinatorState {
    pub(super) runtime: PaperMvpRuntime,
    pub(super) join_error: Option<String>,
}

impl PaperCoordinatorWorker {
    pub(super) fn spawn(runtime: PaperMvpRuntime) -> Result<Self> {
        Self::spawn_with_limits(runtime, COORDINATOR_CAPACITY, COORDINATOR_REPLY_TIMEOUT)
    }

    #[cfg(test)]
    pub(super) fn spawn_with_test_limits(
        runtime: PaperMvpRuntime,
        capacity: usize,
        reply_timeout: Duration,
    ) -> Result<Self> {
        Self::spawn_with_limits(runtime, capacity, reply_timeout)
    }

    fn spawn_with_limits(
        runtime: PaperMvpRuntime,
        capacity: usize,
        reply_timeout: Duration,
    ) -> Result<Self> {
        if capacity == 0 {
            anyhow::bail!("paper coordinator queue capacity must be positive");
        }
        let (sender, receiver) = mpsc::channel(capacity);
        let health = Arc::new(CoordinatorHealthState::new(capacity));
        let thread_health = Arc::clone(&health);
        let (completion_tx, completion) = oneshot::channel();
        let join = std::thread::Builder::new()
            .name("paper-economic-coordinator".into())
            .spawn(move || {
                let state = coordinator_loop(runtime, receiver, &thread_health);
                let _ = completion_tx.send(state);
            })
            .context("spawn paper economic coordinator worker")?;
        Ok(Self {
            sender,
            health,
            completion: Some(completion),
            join: Some(join),
            reply_timeout,
        })
    }

    #[cfg(test)]
    pub(super) fn health(&self) -> CoordinatorHealth {
        self.health.snapshot()
    }

    async fn enqueue(&self, command: CoordinatorCommand, context: &str) -> Result<()> {
        if let Some(reason) = self.health.failure_reason() {
            anyhow::bail!("paper coordinator already fatal before {context}: {reason}");
        }
        self.health.enqueue();
        match self.sender.try_send(QueuedCoordinatorCommand(command)) {
            Ok(()) => Ok(()),
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.health.dequeue();
                let depth = self.health.queue_depth.load(Ordering::SeqCst);
                let reason = self.health.fail(
                    format!(
                        "paper coordinator queue full during {context}: capacity={} depth={depth}; fail closed",
                        self.health.capacity
                    ),
                    true,
                );
                anyhow::bail!(reason)
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                self.health.dequeue();
                let depth = self.health.queue_depth.load(Ordering::SeqCst);
                let reason = self.health.fail(
                    format!(
                        "paper coordinator queue closed during {context}: capacity={} depth={depth}; fail closed",
                        self.health.capacity
                    ),
                    true,
                );
                anyhow::bail!(reason)
            }
        }
    }

    async fn enqueue_handoff(&self, command: CoordinatorCommand) -> Result<()> {
        let permit = tokio::time::timeout(self.reply_timeout, self.sender.reserve())
            .await
            .map_err(|_| {
                let depth = self.health.queue_depth.load(Ordering::SeqCst);
                let reason = self.health.fail(
                    format!(
                        "paper coordinator shutdown enqueue timed out: capacity={} depth={depth}; fail closed",
                        self.health.capacity
                    ),
                    true,
                );
                anyhow::anyhow!(reason)
            })?
            .map_err(|_| {
                let reason = self.health.fail(
                    format!(
                        "paper coordinator queue closed before shutdown handoff: capacity={}; fail closed",
                        self.health.capacity
                    ),
                    true,
                );
                anyhow::anyhow!(reason)
            })?;
        self.health.enqueue();
        permit.send(QueuedCoordinatorCommand(command));
        Ok(())
    }

    async fn reply<T>(&self, response: oneshot::Receiver<Result<T>>, context: &str) -> Result<T> {
        match tokio::time::timeout(self.reply_timeout, response).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => {
                let reason = self.health.fail(
                    format!(
                        "paper coordinator dropped {context} reply: capacity={}; fail closed",
                        self.health.capacity
                    ),
                    false,
                );
                anyhow::bail!(reason)
            }
            Err(_) => {
                let depth = self.health.queue_depth.load(Ordering::SeqCst);
                let reason = self.health.fail(
                    format!(
                        "paper coordinator {context} reply timed out: capacity={} depth={depth}; fail closed",
                        self.health.capacity
                    ),
                    false,
                );
                anyhow::bail!(reason)
            }
        }
    }

    pub(super) async fn submit_ingress(
        &self,
        ready: Vec<OrderedIngress>,
        clock: ClockSupervisor,
    ) -> Result<()> {
        self.enqueue(CoordinatorCommand::Ingress { ready, clock }, "ingress")
            .await
    }

    pub(super) async fn barrier(&self) -> Result<CoordinatorBarrier> {
        let (response, result) = oneshot::channel();
        self.enqueue(CoordinatorCommand::Barrier(response), "barrier")
            .await?;
        self.reply(result, "barrier").await
    }

    pub(super) async fn apply_clock(
        &self,
        clock: ClockSupervisor,
        persist_kind: Option<&'static str>,
    ) -> Result<bool> {
        let (response, result) = oneshot::channel();
        self.enqueue(
            CoordinatorCommand::Clock {
                clock,
                persist_kind,
                response,
            },
            "clock update",
        )
        .await?;
        self.reply(result, "clock update").await
    }

    pub(super) async fn tick(
        &self,
        clock: ClockSupervisor,
        audit: reference_fx::KrakenFxAuditSnapshot,
        wall_now_utc_ns: i128,
    ) -> Result<CoordinatorTick> {
        let (response, result) = oneshot::channel();
        self.enqueue(
            CoordinatorCommand::Tick {
                clock,
                audit,
                wall_now_utc_ns,
                response,
            },
            "tick",
        )
        .await?;
        self.reply(result, "tick").await
    }

    pub(super) async fn record_runtime_failure(&self, reason: impl Into<String>) -> Result<()> {
        self.enqueue(
            CoordinatorCommand::RecordFailure(reason.into()),
            "failure audit",
        )
        .await
    }

    pub(super) async fn plan_stop(&self, at: MonotonicNs) -> Result<CoordinatorStopPlan> {
        let (response, result) = oneshot::channel();
        self.enqueue(CoordinatorCommand::PlanStop { at, response }, "stop plan")
            .await?;
        self.reply(result, "stop plan").await
    }

    pub(super) async fn exit_grace_tick(
        &self,
        clock: ClockSupervisor,
        audit: reference_fx::KrakenFxAuditSnapshot,
        wall_now_utc_ns: i128,
        pump_deadline: MonotonicNs,
    ) -> Result<bool> {
        let (response, result) = oneshot::channel();
        self.enqueue(
            CoordinatorCommand::ExitGraceTick {
                clock,
                audit,
                wall_now_utc_ns,
                pump_deadline,
                response,
            },
            "exit grace tick",
        )
        .await?;
        self.reply(result, "exit grace tick").await
    }

    pub(super) async fn finalize_stop(
        &self,
        plan: CoordinatorStopPlan,
        barrier: CoordinatorBarrier,
    ) -> Result<()> {
        let (response, result) = oneshot::channel();
        self.enqueue(
            CoordinatorCommand::FinalizeStop {
                plan,
                barrier,
                response,
            },
            "stop finalize",
        )
        .await?;
        self.reply(result, "stop finalize").await
    }

    #[cfg(test)]
    pub(super) async fn enqueue_test_ledger_mutation(
        &self,
        record: HealthRollupRecord,
    ) -> Result<oneshot::Receiver<Result<()>>> {
        let (response, result) = oneshot::channel();
        self.enqueue(
            CoordinatorCommand::TestLedgerMutation { record, response },
            "test ledger mutation",
        )
        .await?;
        Ok(result)
    }

    #[cfg(test)]
    pub(super) async fn enqueue_test_panic(&self) -> Result<()> {
        self.enqueue(CoordinatorCommand::TestPanic, "test panic")
            .await
    }

    pub(super) async fn into_state(mut self) -> Result<PaperCoordinatorState> {
        let (response, result) = oneshot::channel();
        self.enqueue_handoff(CoordinatorCommand::ReturnState(response))
            .await?;
        self.reply(result, "shutdown handoff").await?;

        let completion = self
            .completion
            .take()
            .expect("paper coordinator completion is present until handoff");
        let mut state = tokio::time::timeout(self.reply_timeout, completion)
            .await
            .map_err(|_| anyhow::anyhow!("paper coordinator completion timed out"))?
            .map_err(|_| anyhow::anyhow!("paper coordinator dropped completion state"))?;
        let join = self
            .join
            .take()
            .expect("paper coordinator join is present until handoff");
        if tokio::task::spawn_blocking(move || join.join())
            .await
            .map_err(|error| anyhow::anyhow!("paper coordinator join task failed: {error}"))?
            .is_err()
        {
            let reason = "paper coordinator worker panicked after state completion".to_owned();
            state.runtime.record_runtime_failure(&reason);
            state.join_error = Some(reason);
        }
        Ok(state)
    }
}

fn coordinator_loop(
    mut runtime: PaperMvpRuntime,
    mut receiver: mpsc::Receiver<QueuedCoordinatorCommand>,
    health: &CoordinatorHealthState,
) -> PaperCoordinatorState {
    let mut state = CoordinatorRuntimeState::default();

    while let Some(QueuedCoordinatorCommand(command)) = receiver.blocking_recv() {
        health.dequeue();
        if state.failure.is_none() {
            if let Some(reason) = health.failure_reason() {
                runtime.record_runtime_failure(&reason);
                state.failure = Some(reason);
            }
        }
        let processed = catch_unwind(AssertUnwindSafe(|| {
            process_coordinator_command(command, &mut runtime, &mut state)
        }));
        match processed {
            Ok(true) => break,
            Ok(false) => {}
            Err(payload) => {
                let reason = format!(
                    "paper coordinator command panicked: {}; fail closed",
                    panic_payload(payload.as_ref())
                );
                runtime.record_runtime_failure(&reason);
                health.fail(reason.clone(), false);
                state.failure = Some(reason);
            }
        }
    }
    if let Some(reason) = health.failure_reason() {
        runtime.record_runtime_failure(&reason);
    }
    PaperCoordinatorState {
        runtime,
        join_error: None,
    }
}

#[derive(Default)]
struct CoordinatorRuntimeState {
    shadow_trust: ShadowTrustTracker,
    trust_version: u64,
    fx_version: u64,
    fx_deduplicator: FxDeduplicator,
    failure: Option<String>,
    last_ingress_watermark: Option<MonotonicNs>,
    last_data_ingress_watermark: Option<MonotonicNs>,
}

fn process_coordinator_command(
    command: CoordinatorCommand,
    runtime: &mut PaperMvpRuntime,
    state: &mut CoordinatorRuntimeState,
) -> bool {
    match command {
        CoordinatorCommand::Ingress { ready, clock } => {
            if state.failure.is_none() {
                let command_watermark = ready.iter().map(|event| event.stamp.admission_time).max();
                let command_data_watermark = ready
                    .iter()
                    .filter(|event| match &event.payload {
                        IngressPayload::Transport(_) => true,
                        IngressPayload::Critical(payload) => {
                            !matches!(payload, CriticalIngress::Tick | CriticalIngress::Stop(_))
                        }
                    })
                    .map(|event| event.stamp.admission_time)
                    .max();
                if let Err(error) = process_ordered_ingress(
                    runtime,
                    ready,
                    &mut state.shadow_trust,
                    &mut state.trust_version,
                    &clock,
                ) {
                    let reason = format!("paper coordinator ingress failed: {error:#}");
                    runtime.record_runtime_failure(&reason);
                    state.failure = Some(reason);
                } else if let Some(watermark) = command_watermark {
                    state.last_ingress_watermark = Some(
                        state
                            .last_ingress_watermark
                            .map_or(watermark, |current| MonotonicNs(current.0.max(watermark.0))),
                    );
                    if let Some(watermark) = command_data_watermark {
                        state.last_data_ingress_watermark = Some(
                            state
                                .last_data_ingress_watermark
                                .map_or(watermark, |current| {
                                    MonotonicNs(current.0.max(watermark.0))
                                }),
                        );
                    }
                }
            }
            false
        }
        CoordinatorCommand::Barrier(response) => {
            let result = match state.failure.as_ref() {
                Some(reason) => Err(anyhow::anyhow!(reason.clone())),
                None => Ok(CoordinatorBarrier {
                    watermark: state.last_ingress_watermark,
                    data_watermark: state.last_ingress_watermark,
                    late_data_watermark: state.last_data_ingress_watermark,
                }),
            };
            let _ = response.send(result);
            false
        }
        CoordinatorCommand::Clock {
            clock,
            persist_kind,
            response,
        } => {
            let result = if let Some(reason) = &state.failure {
                Err(anyhow::anyhow!(reason.clone()))
            } else {
                runtime.apply_clock_supervisor(&clock);
                persist_kind
                    .map(|kind| runtime.persist_clock_supervisor(&clock, kind))
                    .transpose()
                    .map(|_| clock.status_at(Instant::now()) == ClockStatus::FatalDiscontinuity)
            };
            if let Err(error) = &result {
                let reason = format!("paper coordinator clock failed: {error:#}");
                runtime.record_runtime_failure(&reason);
                state.failure = Some(reason);
            }
            let _ = response.send(result);
            false
        }
        CoordinatorCommand::Tick {
            clock,
            audit,
            wall_now_utc_ns,
            response,
        } => {
            let result = if let Some(reason) = &state.failure {
                Err(anyhow::anyhow!(reason.clone()))
            } else {
                runtime.apply_clock_supervisor(&clock);
                let elapsed = runtime.elapsed_ns();
                ingest_fx_audit_snapshot(
                    runtime,
                    audit,
                    &mut state.fx_version,
                    &mut state.fx_deduplicator,
                    &clock,
                    wall_now_utc_ns,
                    elapsed,
                )
                .and_then(|()| runtime.pump_through(elapsed))
                .map(|()| CoordinatorTick {
                    elapsed,
                    acceptance: runtime.acceptance_report(),
                })
            };
            if let Err(error) = &result {
                let reason = format!("paper coordinator tick failed: {error:#}");
                runtime.record_runtime_failure(&reason);
                state.failure = Some(reason);
            }
            let _ = response.send(result);
            false
        }
        CoordinatorCommand::RecordFailure(reason) => {
            runtime.record_runtime_failure(&reason);
            false
        }
        CoordinatorCommand::PlanStop { at, response } => {
            let result = runtime
                .execution
                .plan_stop(at)
                .map(|grace_deadline| CoordinatorStopPlan {
                    stop_at: at,
                    grace_deadline,
                    requires_stop_grace: runtime.execution.requires_stop_grace(),
                })
                .map_err(anyhow::Error::from);
            let _ = response.send(result);
            false
        }
        CoordinatorCommand::ExitGraceTick {
            clock,
            audit,
            wall_now_utc_ns,
            pump_deadline,
            response,
        } => {
            runtime.apply_clock_supervisor(&clock);
            let elapsed = runtime.elapsed_ns();
            let pump_at = clamp_exit_grace_watermark(elapsed, pump_deadline);
            let result = ingest_fx_audit_snapshot(
                runtime,
                audit,
                &mut state.fx_version,
                &mut state.fx_deduplicator,
                &clock,
                wall_now_utc_ns,
                elapsed,
            )
            .and_then(|()| runtime.pump_through(pump_at))
            .map(|()| runtime.execution.requires_stop_grace());
            let _ = response.send(result);
            false
        }
        CoordinatorCommand::FinalizeStop {
            plan,
            barrier,
            response,
        } => {
            let result = (|| -> Result<()> {
                if let Some(reason) = state.failure.as_ref() {
                    anyhow::bail!(reason.clone());
                }
                if plan.requires_stop_grace
                    && barrier
                        .late_data_watermark
                        .is_some_and(|watermark| watermark > plan.grace_deadline)
                {
                    anyhow::bail!(
                        "post-grace ingress crossed stop deadline: data_watermark={} deadline={}; fail closed",
                        barrier.late_data_watermark.expect("checked above").0,
                        plan.grace_deadline.0
                    );
                }
                let final_data_watermark = barrier.data_watermark.unwrap_or(plan.stop_at);
                let pump_at = if plan.requires_stop_grace {
                    clamp_exit_grace_watermark(final_data_watermark, plan.grace_deadline)
                } else {
                    final_data_watermark
                };
                let finish_at = if plan.requires_stop_grace {
                    plan.grace_deadline
                } else {
                    pump_at
                };
                runtime.pump_through(pump_at)?;
                runtime.assert_no_due_work(finish_at)?;
                let trade_ids = runtime.execution.active_trade_ids();
                let usable_books = runtime.usable_books_at(finish_at);
                for trade_id in trade_ids {
                    runtime.execution.valuation_at(
                        &trade_id,
                        finish_at,
                        runtime.service.sequencer().as_of_books(),
                        &usable_books,
                        false,
                    )?;
                }
                runtime.execution.finish_stop(finish_at)?;
                Ok(())
            })();
            if let Err(error) = &result {
                let reason = format!("paper coordinator stop finalize failed: {error:#}");
                runtime.record_runtime_failure(&reason);
                state.failure = Some(reason);
            }
            let _ = response.send(result);
            false
        }
        #[cfg(test)]
        CoordinatorCommand::TestLedgerMutation { record, response } => {
            let result = runtime
                .execution
                .ledger()
                .health_rollup(record)
                .map(|_| ())
                .map_err(anyhow::Error::from);
            let _ = response.send(result);
            false
        }
        #[cfg(test)]
        CoordinatorCommand::TestPanic => {
            panic!("injected coordinator command panic");
        }
        CoordinatorCommand::ReturnState(response) => {
            let _ = response.send(Ok(()));
            true
        }
    }
}

fn panic_payload(payload: &(dyn Any + Send)) -> String {
    payload
        .downcast_ref::<&str>()
        .map(|value| (*value).to_owned())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "non-string panic payload".into())
}
