use super::*;
use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

pub const LEDGER_WRITER_CAPACITY: usize = 4_096;

#[derive(Clone, Debug)]
pub enum LedgerMutationBatch {
    InterruptUnfinishedRuns(i64),
    CreateRun(RunSpec),
    ReferenceSnapshots(Vec<ReferenceSnapshotRecord>),
    OpportunityEpisode(OpportunityEpisodeRecord),
    Entry(Box<EntryCommit>),
    ExecutionAttempt {
        attempt: Box<ExecutionAttemptEvidence>,
        fill: Option<FillRecord>,
        resolved_at_ms: i64,
    },
    CashEvent(CashEventRecord),
    ActionIntents {
        trade_id: String,
        trade_status: String,
        intents: Vec<IntentRecord>,
    },
    TradeStatus {
        trade_id: String,
        status: String,
    },
    Terminal(TerminalCommit),
    Valuation(ValuationRecord),
    HealthRollup(HealthRollupRecord),
    ClockCalibration(ClockCalibrationRecord),
    MarkRunStoppedAt {
        run_id: String,
        planned: bool,
        reason: String,
        stopped_at_ms: i64,
    },
    BeginRunFinalization(String),
    CompleteRunFinalization {
        run_id: String,
        planned: bool,
        reason: String,
        fatal_message: Option<String>,
    },
    MarkRunFinalizationFailed {
        run_id: String,
        expected_planned: bool,
        expected_reason: String,
        fatal_message: String,
    },
    MarkUnstartedRunFinalizationFailed {
        run_id: String,
        fatal_message: String,
    },
}

impl LedgerMutationBatch {
    fn command_id(&self) -> String {
        match self {
            Self::InterruptUnfinishedRuns(at) => format!("interrupt-unfinished:{at}"),
            Self::CreateRun(run) => format!("create-run:{}", run.run_id),
            Self::ReferenceSnapshots(rows) => format!(
                "reference-snapshots:{}:{}",
                rows.first().map_or("empty", |row| row.snapshot_id.as_str()),
                rows.len()
            ),
            Self::OpportunityEpisode(row) => format!("opportunity-episode:{}", row.episode_id),
            Self::Entry(entry) => format!("entry:{}", entry.trade_id),
            Self::ExecutionAttempt { attempt, .. } => {
                format!("execution-attempt:{}", attempt.attempt_id)
            }
            Self::CashEvent(event) => format!("cash-event:{}", event.event_id),
            Self::ActionIntents {
                trade_id,
                trade_status,
                ..
            } => format!("action-intents:{trade_id}:{trade_status}"),
            Self::TradeStatus { trade_id, status } => format!("trade-status:{trade_id}:{status}"),
            Self::Terminal(terminal) => {
                format!("terminal:{}:{}", terminal.trade_id, terminal.status)
            }
            Self::Valuation(value) => format!("valuation:{}", value.valuation_id),
            Self::HealthRollup(value) => format!("health-rollup:{}", value.rollup_id),
            Self::ClockCalibration(value) => {
                format!("clock-calibration:{}", value.calibration_id)
            }
            Self::MarkRunStoppedAt { run_id, .. } => format!("run-stop:{run_id}"),
            Self::BeginRunFinalization(run_id) => format!("run-finalization-begin:{run_id}"),
            Self::CompleteRunFinalization { run_id, .. } => {
                format!("run-finalization-complete:{run_id}")
            }
            Self::MarkRunFinalizationFailed { run_id, .. } => {
                format!("run-finalization-failed:{run_id}")
            }
            Self::MarkUnstartedRunFinalizationFailed { run_id, .. } => {
                format!("run-finalization-unstarted-failed:{run_id}")
            }
        }
    }
}

#[derive(Clone, Debug)]
pub enum LedgerQuery {
    EntryAdmission {
        run_id: String,
        ticker: Ticker,
        requirements: [(Venue, Decimal); 2],
    },
    TotalRowCount,
    EntryEvidenceIntegrity,
    RunIntervals,
    ReportSnapshot,
    TradeCount,
    FillCount,
    FillCountForTrade(String),
    ExecutionAttemptCount,
    ExecutionAttempt(String),
    FillFxEvidence(String),
    ValuationCount,
    LatestFillCommittedAtMs(String),
    TradeStatus(String),
    ActiveMutexCount,
    TotalReserved(String),
    RunStop(String),
    RunFatalMessage(String),
}

#[derive(Clone, Debug)]
pub enum LedgerQueryResult {
    EntryAdmission(EntryAdmission),
    U64(u64),
    EntryEvidenceIntegrity(EntryEvidenceIntegrity),
    RunIntervals(Vec<LedgerRunInterval>),
    ReportSnapshot(LedgerReportSnapshot),
    ExecutionAttempt(Box<Option<ExecutionAttemptEvidence>>),
    FxEvidence(Option<FxValuationEvidence>),
    OptionalI64(Option<i64>),
    String(String),
    Decimal(Decimal),
    RunStop((bool, Option<String>)),
    OptionalString(Option<String>),
}

#[derive(Clone, Debug)]
pub struct LedgerMutationAck {
    pub command_id: String,
    pub committed_rows: u64,
    pub committed_at: Instant,
    pub outcome: LedgerMutationOutcome,
    pub reference_snapshot_outcomes: Option<Vec<LedgerMutationOutcome>>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LedgerWriterHealth {
    pub queue_depth: usize,
    pub queue_high_water: usize,
    pub command_count: u64,
    pub committed_rows: u64,
    pub last_transaction_rows: u64,
    pub oldest_command_age: Duration,
    pub commit_latency_buckets: [u64; 7],
    pub failure_reason: Option<String>,
}

pub enum LedgerCommand {
    Mutation(
        Box<LedgerMutationBatch>,
        mpsc::Sender<Result<LedgerMutationAck, LedgerError>>,
    ),
    Query(
        LedgerQuery,
        mpsc::Sender<Result<LedgerQueryResult, LedgerError>>,
    ),
    Flush(mpsc::Sender<Result<LedgerWriterHealth, LedgerError>>),
    Shutdown(mpsc::Sender<Result<LedgerWriterHealth, LedgerError>>),
    #[cfg(debug_assertions)]
    TestExit(mpsc::Sender<()>),
    #[cfg(debug_assertions)]
    TestPanic(mpsc::Sender<()>),
}

struct QueuedLedgerCommand {
    queue_id: u64,
    command: LedgerCommand,
}

struct WriterState {
    active: AtomicBool,
    queue_high_water: AtomicUsize,
    next_queue_id: AtomicU64,
    queue: Mutex<VecDeque<(u64, Instant)>>,
    send_order: Mutex<()>,
    command_count: AtomicU64,
    committed_rows: AtomicU64,
    last_transaction_rows: AtomicU64,
    commit_latency_buckets: [AtomicU64; 7],
    failure_reason: Mutex<Option<String>>,
    join: Mutex<Option<JoinHandle<()>>>,
}

impl WriterState {
    fn new() -> Self {
        Self {
            active: AtomicBool::new(true),
            queue_high_water: AtomicUsize::new(0),
            next_queue_id: AtomicU64::new(0),
            queue: Mutex::new(VecDeque::new()),
            send_order: Mutex::new(()),
            command_count: AtomicU64::new(0),
            committed_rows: AtomicU64::new(0),
            last_transaction_rows: AtomicU64::new(0),
            commit_latency_buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            failure_reason: Mutex::new(None),
            join: Mutex::new(None),
        }
    }

    fn health(&self) -> LedgerWriterHealth {
        let queue = self.queue.lock().expect("writer queue state");
        LedgerWriterHealth {
            queue_depth: queue.len(),
            queue_high_water: self.queue_high_water.load(Ordering::SeqCst),
            command_count: self.command_count.load(Ordering::SeqCst),
            committed_rows: self.committed_rows.load(Ordering::SeqCst),
            last_transaction_rows: self.last_transaction_rows.load(Ordering::SeqCst),
            oldest_command_age: queue
                .front()
                .map_or(Duration::ZERO, |(_, enqueued_at)| enqueued_at.elapsed()),
            commit_latency_buckets: std::array::from_fn(|index| {
                self.commit_latency_buckets[index].load(Ordering::SeqCst)
            }),
            failure_reason: self.failure_reason.lock().expect("writer state").clone(),
        }
    }

    fn enqueue(&self, queue_id: u64, enqueued_at: Instant) {
        let mut queue = self.queue.lock().expect("writer queue state");
        queue.push_back((queue_id, enqueued_at));
        self.queue_high_water
            .fetch_max(queue.len(), Ordering::SeqCst);
    }

    fn dequeue(&self, queue_id: u64) {
        let mut queue = self.queue.lock().expect("writer queue state");
        if queue.front().is_some_and(|(id, _)| *id == queue_id) {
            queue.pop_front();
        } else if let Some(index) = queue.iter().position(|(id, _)| *id == queue_id) {
            queue.remove(index);
        }
    }

    fn fatal(&self, context: &str) -> LedgerError {
        let reason = self
            .failure_reason
            .lock()
            .expect("writer state")
            .clone()
            .unwrap_or_else(|| context.to_owned());
        LedgerError::Fatal(LedgerFatal { message: reason })
    }

    fn latch_failure(&self, reason: String) {
        let mut failure = self.failure_reason.lock().expect("writer state");
        if failure.is_none() {
            *failure = Some(reason);
        }
        self.active.store(false, Ordering::SeqCst);
    }
}

#[derive(Clone)]
#[doc(hidden)]
pub struct LedgerWriterClient {
    sender: mpsc::SyncSender<QueuedLedgerCommand>,
    state: Arc<WriterState>,
    path: PathBuf,
}

pub enum PaperLedgerHandle {
    Inline(PaperLedger),
    Writer(LedgerWriterClient),
}

impl From<PaperLedger> for PaperLedgerHandle {
    fn from(value: PaperLedger) -> Self {
        Self::Inline(value)
    }
}

impl PaperLedgerHandle {
    pub fn writer(path: impl AsRef<Path>) -> Result<Self, LedgerError> {
        Self::spawn_writer(path.as_ref().to_path_buf(), Duration::ZERO)
    }

    #[cfg(debug_assertions)]
    pub fn writer_with_test_commit_delay(
        path: impl AsRef<Path>,
        delay: Duration,
    ) -> Result<Self, LedgerError> {
        Self::spawn_writer(path.as_ref().to_path_buf(), delay)
    }

    fn spawn_writer(path: PathBuf, delay: Duration) -> Result<Self, LedgerError> {
        let (sender, receiver) = mpsc::sync_channel(LEDGER_WRITER_CAPACITY);
        let (startup_tx, startup_rx) = mpsc::channel();
        let state = Arc::new(WriterState::new());
        let thread_state = Arc::clone(&state);
        let thread_path = path.clone();
        let join = std::thread::Builder::new()
            .name("paper-ledger-writer".into())
            .spawn(move || {
                let ledger = match PaperLedger::open(&thread_path) {
                    Ok(ledger) => {
                        let _ = startup_tx.send(Ok(()));
                        ledger
                    }
                    Err(error) => {
                        thread_state.latch_failure(error.to_string());
                        let _ = startup_tx.send(Err(error));
                        return;
                    }
                };
                let _panic_guard = WriterPanicGuard {
                    state: &thread_state,
                };
                writer_loop(ledger, receiver, &thread_state, delay);
            })
            .map_err(|error| {
                LedgerError::Fatal(LedgerFatal {
                    message: format!("spawn paper ledger writer: {error}"),
                })
            })?;
        *state.join.lock().expect("writer join") = Some(join);
        startup_rx.recv().map_err(|_| {
            state.fatal("paper ledger writer exited before startup acknowledgement")
        })??;
        Ok(Self::Writer(LedgerWriterClient {
            sender,
            state,
            path,
        }))
    }

    pub fn database_path(&self) -> Option<&Path> {
        match self {
            Self::Inline(_) => None,
            Self::Writer(writer) => Some(&writer.path),
        }
    }

    pub fn inline_ledger(&self) -> Option<&PaperLedger> {
        match self {
            Self::Inline(ledger) => Some(ledger),
            Self::Writer(_) => None,
        }
    }

    pub fn clone_writer(&self) -> Result<Self, LedgerError> {
        match self {
            Self::Writer(writer) => Ok(Self::Writer(writer.clone())),
            Self::Inline(_) => Err(LedgerError::Validation(
                "inline paper ledger handle is deliberately single-owner".into(),
            )),
        }
    }

    fn send_command(&self, command: LedgerCommand) -> Result<(), LedgerError> {
        let Self::Writer(writer) = self else {
            return Err(LedgerError::Validation(
                "inline ledger does not accept writer commands".into(),
            ));
        };
        let _send_order = writer.state.send_order.lock().expect("writer send order");
        if !writer.state.active.load(Ordering::SeqCst) {
            return Err(writer.state.fatal("paper ledger writer is unavailable"));
        }
        let queue_id = writer.state.next_queue_id.fetch_add(1, Ordering::SeqCst);
        writer.state.enqueue(queue_id, Instant::now());
        if writer
            .sender
            .send(QueuedLedgerCommand { queue_id, command })
            .is_err()
        {
            writer.state.dequeue(queue_id);
            writer
                .state
                .latch_failure("paper ledger writer command channel disconnected".into());
            return Err(writer.state.fatal("paper ledger writer disconnected"));
        }
        Ok(())
    }

    fn mutation(&self, mutation: LedgerMutationBatch) -> Result<LedgerMutationAck, LedgerError> {
        match self {
            Self::Inline(ledger) => {
                apply_mutation(ledger, mutation).map(|applied| LedgerMutationAck {
                    command_id: applied.command_id,
                    committed_rows: applied.committed_rows,
                    committed_at: Instant::now(),
                    outcome: applied.outcome,
                    reference_snapshot_outcomes: applied.reference_snapshot_outcomes,
                })
            }
            Self::Writer(_) => {
                let (response_tx, response_rx) = mpsc::channel();
                self.send_command(LedgerCommand::Mutation(Box::new(mutation), response_tx))?;
                response_rx.recv().map_err(|_| self.writer_fatal())?
            }
        }
    }

    fn query(&self, query: LedgerQuery) -> Result<LedgerQueryResult, LedgerError> {
        match self {
            Self::Inline(ledger) => apply_query(ledger, query),
            Self::Writer(_) => {
                let (response_tx, response_rx) = mpsc::channel();
                self.send_command(LedgerCommand::Query(query, response_tx))?;
                response_rx.recv().map_err(|_| self.writer_fatal())?
            }
        }
    }

    fn writer_fatal(&self) -> LedgerError {
        match self {
            Self::Writer(writer) => writer
                .state
                .fatal("paper ledger writer exited without reply"),
            Self::Inline(_) => LedgerError::Fatal(LedgerFatal {
                message: "inline ledger has no writer".into(),
            }),
        }
    }

    pub fn flush(&self) -> Result<LedgerWriterHealth, LedgerError> {
        match self {
            Self::Inline(ledger) => {
                ledger.checkpoint_wal()?;
                Ok(LedgerWriterHealth::default())
            }
            Self::Writer(_) => {
                let (response_tx, response_rx) = mpsc::channel();
                self.send_command(LedgerCommand::Flush(response_tx))?;
                response_rx.recv().map_err(|_| self.writer_fatal())?
            }
        }
    }

    pub fn shutdown(&self) -> Result<LedgerWriterHealth, LedgerError> {
        let Self::Writer(writer) = self else {
            self.flush()?;
            return Ok(LedgerWriterHealth::default());
        };
        if !writer.state.active.load(Ordering::SeqCst) {
            join_writer(&writer.state)?;
            return Err(writer.state.fatal("paper ledger writer already exited"));
        }
        let (response_tx, response_rx) = mpsc::channel();
        if let Err(error) = self.send_command(LedgerCommand::Shutdown(response_tx)) {
            return match join_writer(&writer.state) {
                Ok(()) => Err(error),
                Err(join_error) => Err(join_error),
            };
        }
        let result = response_rx.recv().map_err(|_| self.writer_fatal());
        join_writer(&writer.state)?;
        result?
    }

    pub fn writer_health(&self) -> LedgerWriterHealth {
        match self {
            Self::Inline(_) => LedgerWriterHealth::default(),
            Self::Writer(writer) => writer.state.health(),
        }
    }

    #[cfg(debug_assertions)]
    pub fn force_writer_exit_for_test(&self) -> Result<(), LedgerError> {
        let (response_tx, response_rx) = mpsc::channel();
        self.send_command(LedgerCommand::TestExit(response_tx))?;
        response_rx.recv().map_err(|_| self.writer_fatal())
    }

    #[cfg(debug_assertions)]
    pub fn force_writer_panic_for_test(&self) -> Result<(), LedgerError> {
        let Self::Writer(writer) = self else {
            return Err(LedgerError::Validation(
                "inline ledger has no writer thread to panic".into(),
            ));
        };
        let (response_tx, response_rx) = mpsc::channel();
        self.send_command(LedgerCommand::TestPanic(response_tx))?;
        let _ = response_rx.recv();
        match join_writer(&writer.state) {
            Ok(()) => Err(writer
                .state
                .fatal("paper ledger writer panic command returned normally")),
            Err(error) => Err(error),
        }
    }

    pub fn interrupt_unfinished_runs(&self, at: i64) -> Result<u64, LedgerError> {
        let ack = self.mutation(LedgerMutationBatch::InterruptUnfinishedRuns(at))?;
        Ok(ack.committed_rows)
    }

    pub fn create_run(&self, run: RunSpec) -> Result<LedgerMutationOutcome, LedgerError> {
        Ok(self.mutation(LedgerMutationBatch::CreateRun(run))?.outcome)
    }

    pub fn write_reference_snapshots(
        &self,
        values: Vec<ReferenceSnapshotRecord>,
    ) -> Result<Vec<LedgerMutationOutcome>, LedgerError> {
        let ack = self.mutation(LedgerMutationBatch::ReferenceSnapshots(values))?;
        ack.reference_snapshot_outcomes.ok_or_else(|| {
            LedgerError::Validation(
                "ledger writer omitted typed reference snapshot outcomes".into(),
            )
        })
    }

    pub fn upsert_opportunity_episode(
        &self,
        value: OpportunityEpisodeRecord,
    ) -> Result<LedgerMutationOutcome, LedgerError> {
        Ok(self
            .mutation(LedgerMutationBatch::OpportunityEpisode(value))?
            .outcome)
    }

    pub fn commit_entry(&self, value: EntryCommit) -> Result<LedgerMutationOutcome, LedgerError> {
        Ok(self
            .mutation(LedgerMutationBatch::Entry(Box::new(value)))?
            .outcome)
    }

    pub fn commit_execution_attempt(
        &self,
        attempt: ExecutionAttemptEvidence,
        fill: Option<FillRecord>,
        resolved_at_ms: i64,
    ) -> Result<LedgerMutationOutcome, LedgerError> {
        Ok(self
            .mutation(LedgerMutationBatch::ExecutionAttempt {
                attempt: Box::new(attempt),
                fill,
                resolved_at_ms,
            })?
            .outcome)
    }

    pub fn commit_cash_event(
        &self,
        value: CashEventRecord,
    ) -> Result<LedgerMutationOutcome, LedgerError> {
        Ok(self
            .mutation(LedgerMutationBatch::CashEvent(value))?
            .outcome)
    }

    pub fn commit_action_intents(
        &self,
        trade_id: &str,
        trade_status: &str,
        intents: &[IntentRecord],
    ) -> Result<LedgerMutationOutcome, LedgerError> {
        Ok(self
            .mutation(LedgerMutationBatch::ActionIntents {
                trade_id: trade_id.into(),
                trade_status: trade_status.into(),
                intents: intents.to_vec(),
            })?
            .outcome)
    }

    pub fn commit_trade_status(
        &self,
        trade_id: &str,
        status: &str,
    ) -> Result<LedgerMutationOutcome, LedgerError> {
        Ok(self
            .mutation(LedgerMutationBatch::TradeStatus {
                trade_id: trade_id.into(),
                status: status.into(),
            })?
            .outcome)
    }

    pub fn commit_terminal(
        &self,
        value: TerminalCommit,
    ) -> Result<LedgerMutationOutcome, LedgerError> {
        Ok(self.mutation(LedgerMutationBatch::Terminal(value))?.outcome)
    }

    pub fn write_valuation(
        &self,
        value: ValuationRecord,
    ) -> Result<LedgerMutationOutcome, LedgerError> {
        Ok(self
            .mutation(LedgerMutationBatch::Valuation(value))?
            .outcome)
    }

    pub fn health_rollup(
        &self,
        value: HealthRollupRecord,
    ) -> Result<LedgerMutationOutcome, LedgerError> {
        Ok(self
            .mutation(LedgerMutationBatch::HealthRollup(value))?
            .outcome)
    }

    pub fn write_clock_calibration(
        &self,
        value: ClockCalibrationRecord,
    ) -> Result<LedgerMutationOutcome, LedgerError> {
        Ok(self
            .mutation(LedgerMutationBatch::ClockCalibration(value))?
            .outcome)
    }

    pub fn mark_run_stopped_at(
        &self,
        run_id: &str,
        planned: bool,
        reason: &str,
        stopped_at_ms: i64,
    ) -> Result<LedgerMutationOutcome, LedgerError> {
        Ok(self
            .mutation(LedgerMutationBatch::MarkRunStoppedAt {
                run_id: run_id.into(),
                planned,
                reason: reason.into(),
                stopped_at_ms,
            })?
            .outcome)
    }

    pub fn begin_run_finalization(
        &self,
        run_id: &str,
    ) -> Result<LedgerMutationOutcome, LedgerError> {
        Ok(self
            .mutation(LedgerMutationBatch::BeginRunFinalization(run_id.into()))?
            .outcome)
    }

    pub fn complete_run_finalization_with_fatal(
        &self,
        run_id: &str,
        planned: bool,
        reason: &str,
        fatal_message: Option<&str>,
    ) -> Result<LedgerMutationOutcome, LedgerError> {
        Ok(self
            .mutation(LedgerMutationBatch::CompleteRunFinalization {
                run_id: run_id.into(),
                planned,
                reason: reason.into(),
                fatal_message: fatal_message.map(str::to_owned),
            })?
            .outcome)
    }

    pub fn mark_run_finalization_failed(
        &self,
        run_id: &str,
        expected_planned: bool,
        expected_reason: &str,
        fatal_message: &str,
    ) -> Result<LedgerMutationOutcome, LedgerError> {
        Ok(self
            .mutation(LedgerMutationBatch::MarkRunFinalizationFailed {
                run_id: run_id.into(),
                expected_planned,
                expected_reason: expected_reason.into(),
                fatal_message: fatal_message.into(),
            })?
            .outcome)
    }

    pub fn mark_unstarted_run_finalization_failed(
        &self,
        run_id: &str,
        fatal_message: &str,
    ) -> Result<LedgerMutationOutcome, LedgerError> {
        Ok(self
            .mutation(LedgerMutationBatch::MarkUnstartedRunFinalizationFailed {
                run_id: run_id.into(),
                fatal_message: fatal_message.into(),
            })?
            .outcome)
    }

    pub fn checkpoint_wal(&self) -> Result<(), LedgerError> {
        self.flush().map(|_| ())
    }

    pub fn entry_admission(
        &self,
        run_id: &str,
        ticker: Ticker,
        requirements: [(Venue, Decimal); 2],
    ) -> Result<EntryAdmission, LedgerError> {
        match self.query(LedgerQuery::EntryAdmission {
            run_id: run_id.into(),
            ticker,
            requirements,
        })? {
            LedgerQueryResult::EntryAdmission(value) => Ok(value),
            _ => Err(query_type_error()),
        }
    }

    pub fn total_row_count(&self) -> Result<u64, LedgerError> {
        query_u64(self.query(LedgerQuery::TotalRowCount)?)
    }

    pub fn entry_evidence_integrity(&self) -> Result<EntryEvidenceIntegrity, LedgerError> {
        match self.query(LedgerQuery::EntryEvidenceIntegrity)? {
            LedgerQueryResult::EntryEvidenceIntegrity(value) => Ok(value),
            _ => Err(query_type_error()),
        }
    }

    pub fn run_intervals(&self) -> Result<Vec<LedgerRunInterval>, LedgerError> {
        match self.query(LedgerQuery::RunIntervals)? {
            LedgerQueryResult::RunIntervals(value) => Ok(value),
            _ => Err(query_type_error()),
        }
    }

    pub fn report_snapshot(&self) -> Result<LedgerReportSnapshot, LedgerError> {
        match self.query(LedgerQuery::ReportSnapshot)? {
            LedgerQueryResult::ReportSnapshot(value) => Ok(value),
            _ => Err(query_type_error()),
        }
    }

    pub fn trade_count(&self) -> Result<u64, LedgerError> {
        query_u64(self.query(LedgerQuery::TradeCount)?)
    }

    pub fn fill_count(&self) -> Result<u64, LedgerError> {
        query_u64(self.query(LedgerQuery::FillCount)?)
    }

    pub fn fill_count_for_trade(&self, trade_id: &str) -> Result<u64, LedgerError> {
        query_u64(self.query(LedgerQuery::FillCountForTrade(trade_id.into()))?)
    }

    pub fn execution_attempt_count(&self) -> Result<u64, LedgerError> {
        query_u64(self.query(LedgerQuery::ExecutionAttemptCount)?)
    }

    pub fn execution_attempt(
        &self,
        attempt_id: &str,
    ) -> Result<Option<ExecutionAttemptEvidence>, LedgerError> {
        match self.query(LedgerQuery::ExecutionAttempt(attempt_id.into()))? {
            LedgerQueryResult::ExecutionAttempt(value) => Ok(*value),
            _ => Err(query_type_error()),
        }
    }

    pub fn fill_fx_evidence(
        &self,
        fill_id: &str,
    ) -> Result<Option<FxValuationEvidence>, LedgerError> {
        match self.query(LedgerQuery::FillFxEvidence(fill_id.into()))? {
            LedgerQueryResult::FxEvidence(value) => Ok(value),
            _ => Err(query_type_error()),
        }
    }

    pub fn valuation_count(&self) -> Result<u64, LedgerError> {
        query_u64(self.query(LedgerQuery::ValuationCount)?)
    }

    pub fn latest_fill_committed_at_ms(&self, trade_id: &str) -> Result<Option<i64>, LedgerError> {
        match self.query(LedgerQuery::LatestFillCommittedAtMs(trade_id.into()))? {
            LedgerQueryResult::OptionalI64(value) => Ok(value),
            _ => Err(query_type_error()),
        }
    }

    pub fn trade_status(&self, trade_id: &str) -> Result<String, LedgerError> {
        match self.query(LedgerQuery::TradeStatus(trade_id.into()))? {
            LedgerQueryResult::String(value) => Ok(value),
            _ => Err(query_type_error()),
        }
    }

    pub fn active_mutex_count(&self) -> Result<u64, LedgerError> {
        query_u64(self.query(LedgerQuery::ActiveMutexCount)?)
    }

    pub fn total_reserved(&self, run_id: &str) -> Result<Decimal, LedgerError> {
        match self.query(LedgerQuery::TotalReserved(run_id.into()))? {
            LedgerQueryResult::Decimal(value) => Ok(value),
            _ => Err(query_type_error()),
        }
    }

    pub fn run_stop(&self, run_id: &str) -> Result<(bool, Option<String>), LedgerError> {
        match self.query(LedgerQuery::RunStop(run_id.into()))? {
            LedgerQueryResult::RunStop(value) => Ok(value),
            _ => Err(query_type_error()),
        }
    }

    pub fn run_fatal_message(&self, run_id: &str) -> Result<Option<String>, LedgerError> {
        match self.query(LedgerQuery::RunFatalMessage(run_id.into()))? {
            LedgerQueryResult::OptionalString(value) => Ok(value),
            _ => Err(query_type_error()),
        }
    }

    pub fn is_fatal(&self) -> bool {
        match self {
            Self::Inline(ledger) => ledger.is_fatal(),
            Self::Writer(writer) => {
                !writer.state.active.load(Ordering::SeqCst)
                    && writer
                        .state
                        .failure_reason
                        .lock()
                        .expect("writer state")
                        .is_some()
            }
        }
    }
}

fn join_writer(state: &WriterState) -> Result<(), LedgerError> {
    if let Some(join) = state.join.lock().expect("writer join").take() {
        if join.join().is_err() {
            state.latch_failure("paper ledger writer thread panicked".into());
            return Err(state.fatal("paper ledger writer join failed"));
        }
    }
    Ok(())
}

struct WriterPanicGuard<'a> {
    state: &'a WriterState,
}

impl Drop for WriterPanicGuard<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.state
                .latch_failure("paper ledger writer thread panicked".into());
        }
    }
}

fn query_type_error() -> LedgerError {
    LedgerError::Validation("ledger writer returned the wrong typed query result".into())
}

fn query_u64(value: LedgerQueryResult) -> Result<u64, LedgerError> {
    match value {
        LedgerQueryResult::U64(value) => Ok(value),
        _ => Err(query_type_error()),
    }
}

struct AppliedMutation {
    command_id: String,
    committed_rows: u64,
    outcome: LedgerMutationOutcome,
    reference_snapshot_outcomes: Option<Vec<LedgerMutationOutcome>>,
}

fn outcome_rows(outcome: LedgerMutationOutcome, committed: u64) -> u64 {
    match outcome {
        LedgerMutationOutcome::Committed => committed,
        LedgerMutationOutcome::AlreadyCommitted => 0,
    }
}

fn apply_mutation(
    ledger: &PaperLedger,
    mutation: LedgerMutationBatch,
) -> Result<AppliedMutation, LedgerError> {
    let command_id = mutation.command_id();
    let mut reference_snapshot_outcomes = None;
    let (outcome, committed_rows) = match mutation {
        LedgerMutationBatch::InterruptUnfinishedRuns(at) => {
            let rows = ledger.interrupt_unfinished_runs(at)?;
            (LedgerMutationOutcome::Committed, rows)
        }
        LedgerMutationBatch::CreateRun(run) => {
            let outcome = ledger.create_run(run)?;
            (outcome, outcome_rows(outcome, 4))
        }
        LedgerMutationBatch::ReferenceSnapshots(values) => {
            let outcomes = ledger.write_reference_snapshots(values)?;
            let rows = outcomes
                .iter()
                .filter(|outcome| **outcome == LedgerMutationOutcome::Committed)
                .count() as u64;
            let outcome = if rows == 0 {
                LedgerMutationOutcome::AlreadyCommitted
            } else {
                LedgerMutationOutcome::Committed
            };
            reference_snapshot_outcomes = Some(outcomes);
            (outcome, rows)
        }
        LedgerMutationBatch::OpportunityEpisode(value) => {
            let outcome = ledger.upsert_opportunity_episode(value)?;
            (outcome, outcome_rows(outcome, 1))
        }
        LedgerMutationBatch::Entry(value) => {
            let outcome = ledger.commit_entry(*value)?;
            (outcome, outcome_rows(outcome, 1))
        }
        LedgerMutationBatch::ExecutionAttempt {
            attempt,
            fill,
            resolved_at_ms,
        } => {
            let logical_rows = 1 + u64::from(fill.is_some());
            let outcome = ledger.commit_execution_attempt(*attempt, fill, resolved_at_ms)?;
            (outcome, outcome_rows(outcome, logical_rows))
        }
        LedgerMutationBatch::CashEvent(value) => {
            let outcome = ledger.commit_cash_event(value)?;
            (outcome, outcome_rows(outcome, 1))
        }
        LedgerMutationBatch::ActionIntents {
            trade_id,
            trade_status,
            intents,
        } => {
            let logical_rows = u64::try_from(intents.len()).unwrap_or(u64::MAX);
            let outcome = ledger.commit_action_intents(&trade_id, &trade_status, &intents)?;
            (outcome, outcome_rows(outcome, logical_rows))
        }
        LedgerMutationBatch::TradeStatus { trade_id, status } => {
            let outcome = ledger.commit_trade_status(&trade_id, &status)?;
            (outcome, outcome_rows(outcome, 1))
        }
        LedgerMutationBatch::Terminal(value) => {
            let outcome = ledger.commit_terminal(value)?;
            (outcome, outcome_rows(outcome, 1))
        }
        LedgerMutationBatch::Valuation(value) => {
            let outcome = ledger.write_valuation(value)?;
            (outcome, outcome_rows(outcome, 1))
        }
        LedgerMutationBatch::HealthRollup(value) => {
            let outcome = ledger.health_rollup(value)?;
            (outcome, outcome_rows(outcome, 1))
        }
        LedgerMutationBatch::ClockCalibration(value) => {
            let outcome = ledger.write_clock_calibration(value)?;
            (outcome, outcome_rows(outcome, 1))
        }
        LedgerMutationBatch::MarkRunStoppedAt {
            run_id,
            planned,
            reason,
            stopped_at_ms,
        } => {
            let outcome = ledger.mark_run_stopped_at(&run_id, planned, &reason, stopped_at_ms)?;
            (outcome, outcome_rows(outcome, 1))
        }
        LedgerMutationBatch::BeginRunFinalization(run_id) => {
            let outcome = ledger.begin_run_finalization(&run_id)?;
            (outcome, outcome_rows(outcome, 1))
        }
        LedgerMutationBatch::CompleteRunFinalization {
            run_id,
            planned,
            reason,
            fatal_message,
        } => {
            let outcome = ledger.complete_run_finalization_with_fatal(
                &run_id,
                planned,
                &reason,
                fatal_message.as_deref(),
            )?;
            (outcome, outcome_rows(outcome, 1))
        }
        LedgerMutationBatch::MarkRunFinalizationFailed {
            run_id,
            expected_planned,
            expected_reason,
            fatal_message,
        } => {
            let outcome = ledger.mark_run_finalization_failed(
                &run_id,
                expected_planned,
                &expected_reason,
                &fatal_message,
            )?;
            (outcome, outcome_rows(outcome, 1))
        }
        LedgerMutationBatch::MarkUnstartedRunFinalizationFailed {
            run_id,
            fatal_message,
        } => {
            let outcome = ledger.mark_unstarted_run_finalization_failed(&run_id, &fatal_message)?;
            (outcome, outcome_rows(outcome, 1))
        }
    };
    Ok(AppliedMutation {
        command_id,
        committed_rows,
        outcome,
        reference_snapshot_outcomes,
    })
}

fn apply_query(ledger: &PaperLedger, query: LedgerQuery) -> Result<LedgerQueryResult, LedgerError> {
    Ok(match query {
        LedgerQuery::EntryAdmission {
            run_id,
            ticker,
            requirements,
        } => LedgerQueryResult::EntryAdmission(ledger.entry_admission(
            &run_id,
            ticker,
            requirements,
        )?),
        LedgerQuery::TotalRowCount => LedgerQueryResult::U64(ledger.total_row_count()?),
        LedgerQuery::EntryEvidenceIntegrity => {
            LedgerQueryResult::EntryEvidenceIntegrity(ledger.entry_evidence_integrity()?)
        }
        LedgerQuery::RunIntervals => LedgerQueryResult::RunIntervals(ledger.run_intervals()?),
        LedgerQuery::ReportSnapshot => LedgerQueryResult::ReportSnapshot(ledger.report_snapshot()?),
        LedgerQuery::TradeCount => LedgerQueryResult::U64(ledger.trade_count()?),
        LedgerQuery::FillCount => LedgerQueryResult::U64(ledger.fill_count()?),
        LedgerQuery::FillCountForTrade(trade_id) => {
            LedgerQueryResult::U64(ledger.fill_count_for_trade(&trade_id)?)
        }
        LedgerQuery::ExecutionAttemptCount => {
            LedgerQueryResult::U64(ledger.execution_attempt_count()?)
        }
        LedgerQuery::ExecutionAttempt(attempt_id) => {
            LedgerQueryResult::ExecutionAttempt(Box::new(ledger.execution_attempt(&attempt_id)?))
        }
        LedgerQuery::FillFxEvidence(fill_id) => {
            LedgerQueryResult::FxEvidence(ledger.fill_fx_evidence(&fill_id)?)
        }
        LedgerQuery::ValuationCount => LedgerQueryResult::U64(ledger.valuation_count()?),
        LedgerQuery::LatestFillCommittedAtMs(trade_id) => {
            LedgerQueryResult::OptionalI64(ledger.latest_fill_committed_at_ms(&trade_id)?)
        }
        LedgerQuery::TradeStatus(trade_id) => {
            LedgerQueryResult::String(ledger.trade_status(&trade_id)?)
        }
        LedgerQuery::ActiveMutexCount => LedgerQueryResult::U64(ledger.active_mutex_count()?),
        LedgerQuery::TotalReserved(run_id) => {
            LedgerQueryResult::Decimal(ledger.total_reserved(&run_id)?)
        }
        LedgerQuery::RunStop(run_id) => LedgerQueryResult::RunStop(ledger.run_stop(&run_id)?),
        LedgerQuery::RunFatalMessage(run_id) => {
            LedgerQueryResult::OptionalString(ledger.run_fatal_message(&run_id)?)
        }
    })
}

fn writer_loop(
    ledger: PaperLedger,
    receiver: mpsc::Receiver<QueuedLedgerCommand>,
    state: &WriterState,
    test_delay: Duration,
) {
    while let Ok(queued) = receiver.recv() {
        state.dequeue(queued.queue_id);
        state.command_count.fetch_add(1, Ordering::SeqCst);
        match queued.command {
            LedgerCommand::Mutation(mutation, response) => {
                let started = Instant::now();
                if !test_delay.is_zero() {
                    std::thread::sleep(test_delay);
                }
                let result = apply_mutation(&ledger, *mutation).map(|applied| {
                    let elapsed = started.elapsed();
                    record_commit_latency(state, elapsed);
                    state
                        .committed_rows
                        .fetch_add(applied.committed_rows, Ordering::SeqCst);
                    state
                        .last_transaction_rows
                        .store(applied.committed_rows, Ordering::SeqCst);
                    LedgerMutationAck {
                        command_id: applied.command_id,
                        committed_rows: applied.committed_rows,
                        committed_at: Instant::now(),
                        outcome: applied.outcome,
                        reference_snapshot_outcomes: applied.reference_snapshot_outcomes,
                    }
                });
                let fatal = matches!(&result, Err(LedgerError::Fatal(_))) || ledger.is_fatal();
                let reason = result.as_ref().err().map(ToString::to_string);
                let _ = response.send(result);
                if fatal {
                    state.latch_failure(
                        reason.unwrap_or_else(|| "paper ledger entered fatal state".into()),
                    );
                    break;
                }
            }
            LedgerCommand::Query(query, response) => {
                let result = apply_query(&ledger, query);
                let fatal = matches!(&result, Err(LedgerError::Fatal(_))) || ledger.is_fatal();
                let reason = result.as_ref().err().map(ToString::to_string);
                let _ = response.send(result);
                if fatal {
                    state.latch_failure(
                        reason.unwrap_or_else(|| "paper ledger entered fatal state".into()),
                    );
                    break;
                }
            }
            LedgerCommand::Flush(response) => {
                let result = ledger.checkpoint_wal().map(|()| state.health());
                let fatal = result.is_err();
                let reason = result.as_ref().err().map(ToString::to_string);
                let _ = response.send(result);
                if fatal {
                    state.latch_failure(
                        reason.unwrap_or_else(|| "paper ledger flush failed".into()),
                    );
                    break;
                }
            }
            LedgerCommand::Shutdown(response) => {
                let result = ledger.checkpoint_wal().map(|()| state.health());
                if let Err(error) = &result {
                    state.latch_failure(error.to_string());
                } else {
                    state.active.store(false, Ordering::SeqCst);
                }
                let _ = response.send(result);
                break;
            }
            #[cfg(debug_assertions)]
            LedgerCommand::TestExit(response) => {
                state.latch_failure("forced writer exit for test".into());
                let _ = response.send(());
                break;
            }
            #[cfg(debug_assertions)]
            LedgerCommand::TestPanic(response) => {
                drop(response);
                panic!("injected paper ledger writer thread panic");
            }
        }
    }
    if state.active.swap(false, Ordering::SeqCst) {
        state.latch_failure("paper ledger writer command channel closed".into());
    }
}

fn record_commit_latency(state: &WriterState, elapsed: Duration) {
    const UPPER_MS: [u128; 6] = [1, 5, 10, 50, 100, 250];
    let elapsed_ms = elapsed.as_millis();
    let bucket = UPPER_MS
        .iter()
        .position(|upper| elapsed_ms < *upper)
        .unwrap_or(UPPER_MS.len());
    state.commit_latency_buckets[bucket].fetch_add(1, Ordering::SeqCst);
}
