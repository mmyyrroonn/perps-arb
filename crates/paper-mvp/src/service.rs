use crate::{
    AuthoritativeEvent, AuthoritativeEventSequencer, BookState, BoundaryKind, EvaluationBatchId,
    FxPair, MonotonicNs, PendingBookPin, ScopeKey, SequencerError, SequencerTrace, StateVersion,
    TrustKey, VersionedState,
};
use crate::{BookKey, BookUpdate};
use thiserror::Error;

/// In-memory DTO admitted from a public L2 adapter. It carries no raw frame payload.
#[derive(Clone, Debug)]
pub struct BookIngress {
    pub economic_time: MonotonicNs,
    pub key: BookKey,
    pub update: BookUpdate,
}

impl BookIngress {
    pub fn new(economic_time: MonotonicNs, key: BookKey, update: BookUpdate) -> Self {
        Self {
            economic_time,
            key,
            update,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BookRebuildIngress {
    pub economic_time: MonotonicNs,
    pub key: BookKey,
    pub generation: u64,
}

impl BookRebuildIngress {
    pub const fn new(economic_time: MonotonicNs, key: BookKey, generation: u64) -> Self {
        Self {
            economic_time,
            key,
            generation,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FxIngress {
    pub economic_time: MonotonicNs,
    pub source_time: MonotonicNs,
    pub source_utc_ns: Option<i128>,
    pub pair: FxPair,
    pub version: StateVersion,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TrustIngress {
    pub economic_time: MonotonicNs,
    pub key: TrustKey,
    pub state: crate::TrustState,
}

/// Timer/action inputs may only reach business state through the shared sequencer.
#[derive(Clone, Debug)]
pub enum TimerEvent {
    CalendarCutoff {
        economic_time: MonotonicNs,
        boundary_kind: BoundaryKind,
        boundary_id: String,
    },
    SessionTransition {
        economic_time: MonotonicNs,
        id: String,
        scopes: Vec<ScopeKey>,
    },
    FundingSettlement {
        economic_time: MonotonicNs,
        id: String,
        scopes: Vec<ScopeKey>,
    },
    ReferenceTick {
        economic_time: MonotonicNs,
        id: String,
        scopes: Vec<ScopeKey>,
    },
    Checkpoint {
        economic_time: MonotonicNs,
        id: String,
    },
    RecoveryDue {
        economic_time: MonotonicNs,
        id: String,
        leg_id: Option<String>,
        scopes: Vec<ScopeKey>,
    },
    ExitDue {
        economic_time: MonotonicNs,
        id: String,
        leg_id: Option<String>,
        scopes: Vec<ScopeKey>,
    },
    EntryDue {
        economic_time: MonotonicNs,
        id: String,
        scopes: Vec<ScopeKey>,
    },
}

impl TimerEvent {
    fn into_authoritative(self) -> AuthoritativeEvent {
        match self {
            Self::CalendarCutoff {
                economic_time,
                boundary_kind,
                boundary_id,
            } => match boundary_kind {
                BoundaryKind::CalendarDay => {
                    AuthoritativeEvent::calendar_cutoff(economic_time, boundary_id)
                }
                BoundaryKind::RunEnd => {
                    AuthoritativeEvent::run_end_cutoff(economic_time, boundary_id)
                }
            },
            Self::SessionTransition {
                economic_time,
                id,
                scopes,
            } => AuthoritativeEvent::session_transition(economic_time, id, scopes),
            Self::FundingSettlement {
                economic_time,
                id,
                scopes,
            } => AuthoritativeEvent::funding_settlement(economic_time, id, scopes),
            Self::ReferenceTick {
                economic_time,
                id,
                scopes,
            } => AuthoritativeEvent::reference_tick_for_scopes(economic_time, id, scopes),
            Self::Checkpoint { economic_time, id } => {
                AuthoritativeEvent::checkpoint(economic_time, id)
            }
            Self::RecoveryDue {
                economic_time,
                id,
                leg_id,
                scopes,
            } => AuthoritativeEvent::recovery_due(economic_time, id, leg_id, scopes),
            Self::ExitDue {
                economic_time,
                id,
                leg_id,
                scopes,
            } => AuthoritativeEvent::exit_due(economic_time, id, leg_id, scopes),
            Self::EntryDue {
                economic_time,
                id,
                scopes,
            } => AuthoritativeEvent::entry_due_for_scopes(economic_time, id, scopes),
        }
    }
}

/// The only compact hand-off from hot-path state to the later ledger implementation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PaperStateTransition {
    EvaluationBatch {
        id: EvaluationBatchId,
        scopes: Vec<ScopeKey>,
    },
}

/// T5's SQLite ledger implements this callback; hot-path book ingress never invokes it directly.
pub trait PaperLedgerCallback: Send {
    fn persist_transition(&mut self, transition: &PaperStateTransition) -> Result<(), String>;
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HealthSnapshot {
    pub book_ingress_events: u64,
    pub fx_ingress_events: u64,
    pub trust_ingress_events: u64,
    pub timer_events: u64,
    pub evaluation_batches: u64,
    pub evaluated_scope_count: u64,
    pub ledger_transition_callbacks: u64,
    pub raw_rows_written: u64,
    pub derived_rows_written: u64,
    pub replay_rows_written: u64,
    pub last_processed_time: Option<MonotonicNs>,
}

#[derive(Debug, Error)]
pub enum PaperMvpServiceError {
    #[error(transparent)]
    Sequencer(#[from] SequencerError),
    #[error("paper ledger callback failed: {0}")]
    LedgerCallback(String),
}

/// Slim public-data service: its only mutable market state is inside the sequencer.
pub struct PaperMvpService {
    sequencer: AuthoritativeEventSequencer,
    ledger_callback: Option<Box<dyn PaperLedgerCallback>>,
    health: HealthSnapshot,
    last_evaluated_scopes: Vec<ScopeKey>,
}

impl Default for PaperMvpService {
    fn default() -> Self {
        Self::new()
    }
}

impl PaperMvpService {
    pub fn new() -> Self {
        Self {
            sequencer: AuthoritativeEventSequencer::new(),
            ledger_callback: None,
            health: HealthSnapshot::default(),
            last_evaluated_scopes: Vec::new(),
        }
    }

    pub fn with_ledger_callback(callback: impl PaperLedgerCallback + 'static) -> Self {
        let mut service = Self::new();
        service.ledger_callback = Some(Box::new(callback));
        service
    }

    pub fn ingest_book(&mut self, ingress: BookIngress) -> Result<(), PaperMvpServiceError> {
        self.sequencer
            .try_push(AuthoritativeEvent::book_update_ingress(
                ingress.economic_time,
                ingress.key,
                ingress.update,
            ))?;
        self.health.book_ingress_events = self.health.book_ingress_events.saturating_add(1);
        Ok(())
    }

    pub fn begin_book_rebuild(
        &mut self,
        ingress: BookRebuildIngress,
    ) -> Result<(), PaperMvpServiceError> {
        self.sequencer.try_push(AuthoritativeEvent::book_rebuild(
            ingress.economic_time,
            ingress.key,
            ingress.generation,
        ))?;
        Ok(())
    }

    pub fn ingest_fx(&mut self, ingress: FxIngress) -> Result<(), PaperMvpServiceError> {
        self.sequencer
            .try_push(AuthoritativeEvent::fx_ingress_with_source_utc(
                ingress.economic_time,
                ingress.pair,
                ingress.version,
                Some(ingress.source_time),
                ingress.source_utc_ns,
            ))?;
        self.health.fx_ingress_events = self.health.fx_ingress_events.saturating_add(1);
        Ok(())
    }

    pub fn ingest_trust(&mut self, ingress: TrustIngress) -> Result<(), PaperMvpServiceError> {
        self.sequencer.try_push(AuthoritativeEvent::trust_ingress(
            ingress.economic_time,
            ingress.key,
            ingress.state,
        ))?;
        self.health.trust_ingress_events = self.health.trust_ingress_events.saturating_add(1);
        Ok(())
    }

    pub fn on_timer(&mut self, event: TimerEvent) -> Result<(), PaperMvpServiceError> {
        self.sequencer.try_push(event.into_authoritative())?;
        self.health.timer_events = self.health.timer_events.saturating_add(1);
        Ok(())
    }

    pub fn on_timer_strict(&mut self, event: TimerEvent) -> Result<(), PaperMvpServiceError> {
        self.sequencer.try_push_strict(event.into_authoritative())?;
        self.health.timer_events = self.health.timer_events.saturating_add(1);
        Ok(())
    }

    /// Later episode/execution code persists only state transitions through this narrow callback.
    pub fn persist_transition(
        &mut self,
        transition: PaperStateTransition,
    ) -> Result<(), PaperMvpServiceError> {
        if let Some(callback) = &mut self.ledger_callback {
            callback
                .persist_transition(&transition)
                .map_err(PaperMvpServiceError::LedgerCallback)?;
            self.health.ledger_transition_callbacks =
                self.health.ledger_transition_callbacks.saturating_add(1);
        }
        Ok(())
    }

    pub fn health_snapshot(&self) -> HealthSnapshot {
        self.health.clone()
    }

    pub fn last_evaluated_scopes(&self) -> &[ScopeKey] {
        &self.last_evaluated_scopes
    }

    pub fn sequencer(&self) -> &AuthoritativeEventSequencer {
        &self.sequencer
    }

    pub fn book_state(&self, key: &BookKey) -> Option<&BookState> {
        self.sequencer.book_state(key)
    }

    pub fn fx_state(&self, pair: FxPair) -> Option<&VersionedState<StateVersion>> {
        self.sequencer.fx_state(pair)
    }

    pub fn trust_state(&self, key: TrustKey) -> Option<crate::TrustState> {
        self.sequencer.trust_state(key)
    }

    pub fn reconcile_pending_book_pins(&mut self, pins: &[PendingBookPin]) {
        self.sequencer.reconcile_pending_book_pins(pins);
    }

    /// Process all admitted work at or before the caller's monotonic watermark.
    pub fn pump_through(&mut self, watermark: MonotonicNs) -> Result<(), PaperMvpServiceError> {
        self.pump_through_trace(watermark)?;
        Ok(())
    }

    pub fn pump_through_trace(
        &mut self,
        watermark: MonotonicNs,
    ) -> Result<SequencerTrace, PaperMvpServiceError> {
        let trace = self.sequencer.try_drain_through(watermark)?;
        self.record_trace(&trace);
        Ok(trace)
    }

    pub fn pump_next_through_trace(
        &mut self,
        watermark: MonotonicNs,
    ) -> Result<Option<SequencerTrace>, PaperMvpServiceError> {
        let trace = self.sequencer.try_drain_next_through(watermark)?;
        if let Some(trace) = &trace {
            self.record_trace(trace);
        }
        Ok(trace)
    }
    fn record_trace(&mut self, trace: &SequencerTrace) {
        for batch in trace.batches() {
            self.health.evaluation_batches = self.health.evaluation_batches.saturating_add(1);
            self.health.evaluated_scope_count = self
                .health
                .evaluated_scope_count
                .saturating_add(batch.scopes().len() as u64);
            self.last_evaluated_scopes = batch.scopes().to_vec();
        }
        self.health.last_processed_time = self.sequencer.last_processed_time();
    }
}
