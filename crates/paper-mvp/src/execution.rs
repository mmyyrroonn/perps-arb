use crate::{
    AsOfBooks, BookKey, CanonicalPair, CashEventRecord, Direction, EntryCommit,
    ExecutionAttemptEvidence, ExecutionAttemptFxState, ExecutionAttemptOutcome, ExecutionBookState,
    FillRecord, FxBbo, FxPair, FxValuationEvidence, Health, IntentKind, IntentRecord, LedgerError,
    MonotonicNs, PaperLedger, PaperLedgerHandle, PendingBookPin, ScopeKey, Side, StablecoinUsdMode,
    StablecoinValuator, StateVersion, TerminalCommit, Ticker, ValuationRecord, Venue,
    VenuePricingTerms,
};
use rust_decimal::Decimal;
use std::collections::{BTreeMap, BTreeSet};
use thiserror::Error;

const BPS: Decimal = Decimal::from_parts(10_000, 0, 0, false, 0);
const MAX_HOLD_NS: u64 = 300_000_000_000;
const STOP_GRACE_NS: u64 = 60_000_000_000;
const FX_FRESH_NS: u64 = 5_000_000_000;
/// FX marks older than this relative to the completed query floor are pruned.
/// Twice the freshness window keeps every mark a future `fx_at` lookup can use.
const FX_MARK_RETENTION_NS: u64 = 2 * FX_FRESH_NS;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TradeState {
    PendingEntry,
    Open,
    EntryLeggingFailure,
    FlatRecovered,
    Rejected,
    ExitPending,
    ExitLeggingFailure,
    ExitBlockedDataInvalid,
    Flat,
    FlatFundingUnavailable,
    OpenAtRunEnd,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExecutionIntentKind {
    Entry,
    Exit,
    Recovery,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExecutionActionStatus {
    Filled,
    LimitFokRejected,
    FokRejected,
    BookUnavailable,
    WsContinuityUnavailable,
    FxUnavailable,
    AlreadyResolved,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum IntentStatus {
    Pending,
    Filled,
    LimitFokRejected,
    FokRejected,
    BookUnavailable,
    WsContinuityUnavailable,
    FxUnavailable,
}

#[derive(Clone, Debug)]
pub struct ScheduledExecutionIntent {
    pub id: String,
    pub leg_id: String,
    pub trade_id: String,
    pub venue: Venue,
    pub side: Side,
    pub kind: ExecutionIntentKind,
    pub quantity: Decimal,
    pub deadline: MonotonicNs,
    pub limit_price_native: Option<Decimal>,
    status: IntentStatus,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScheduledExecutionAction {
    pub intent_id: String,
    pub leg_id: String,
    pub kind: ExecutionIntentKind,
    pub deadline: MonotonicNs,
}

#[derive(Clone, Debug)]
pub struct ExecutionTrade {
    pub id: String,
    pub run_id: String,
    pub ticker: Ticker,
    pub direction: Direction,
    pub state: TradeState,
    pub quantity: Decimal,
    pub reference_basis_at_entry_bps: Decimal,
    pub realized_net_pnl_usd: Option<Decimal>,
    pub signed_fill_cash_flow_usd: Decimal,
    pub fees_usd: Decimal,
    pub funding_cash_flow_usd: Decimal,
    pub exposures: BTreeMap<Venue, Decimal>,
    pub opened_at: Option<MonotonicNs>,
    previous_basis_bps: Option<Decimal>,
    funding_complete: bool,
    entry_intents: Vec<String>,
    exit_intents: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MarkView {
    CommittedPreAction,
    ProspectivePostAction,
}

impl MarkView {
    pub fn is_pre(self) -> bool {
        self == Self::CommittedPreAction
    }

    pub fn is_post(self) -> bool {
        self == Self::ProspectivePostAction
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExecutionActionResult {
    pub intent_id: String,
    pub status: ExecutionActionStatus,
    pub fill_id: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ValuationStatus {
    Available,
    Unavailable,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExecutionValuation {
    pub trade_id: String,
    pub status: ValuationStatus,
    pub liquidation_pnl_usd: Option<Decimal>,
}

#[derive(Clone, Debug, Error)]
pub enum ExecutionError {
    #[error(transparent)]
    Ledger(#[from] LedgerError),
    #[error("execution trade or intent does not exist: {0}")]
    NotFound(String),
    #[error("venue pricing terms are missing for {0:?}")]
    MissingVenueTerms(Venue),
    #[error("trade is not in a state that permits this action")]
    InvalidState,
    #[error("paper run is stopping and rejects new entry commitments")]
    RunStopping,
    #[error("monotonic deadline overflow")]
    TimeOverflow,
}

pub struct PaperExecutionPort {
    ledger: PaperLedgerHandle,
    venue_terms: BTreeMap<Venue, VenuePricingTerms>,
    trades: BTreeMap<String, ExecutionTrade>,
    valuator: StablecoinValuator,
    completed_fx_query_floor: MonotonicNs,
    intents: BTreeMap<String, ScheduledExecutionIntent>,
    scheduled_actions: Vec<ScheduledExecutionAction>,
    next_action_seq: u64,
    stop_grace_deadline: Option<MonotonicNs>,
    mark_audit: Vec<MarkView>,
    run_stopping: bool,
    max_hold_ns: u64,
    wall_origin_ms: i64,
}

impl PaperExecutionPort {
    pub fn new(ledger: PaperLedger, venue_terms: BTreeMap<Venue, VenuePricingTerms>) -> Self {
        Self::with_valuator(
            ledger,
            venue_terms,
            StablecoinValuator::new(StablecoinUsdMode::PublicFx),
        )
    }

    pub fn with_valuator(
        ledger: PaperLedger,
        venue_terms: BTreeMap<Venue, VenuePricingTerms>,
        valuator: StablecoinValuator,
    ) -> Self {
        Self::with_ledger_handle(ledger.into(), venue_terms, valuator)
    }

    pub fn with_ledger_handle(
        ledger: PaperLedgerHandle,
        venue_terms: BTreeMap<Venue, VenuePricingTerms>,
        valuator: StablecoinValuator,
    ) -> Self {
        Self {
            ledger,
            venue_terms,
            trades: BTreeMap::new(),
            valuator,
            completed_fx_query_floor: MonotonicNs(0),
            intents: BTreeMap::new(),
            scheduled_actions: Vec::new(),
            next_action_seq: 0,
            stop_grace_deadline: None,
            mark_audit: Vec::new(),
            run_stopping: false,
            max_hold_ns: MAX_HOLD_NS,
            wall_origin_ms: 0,
        }
    }

    pub fn ledger(&self) -> &PaperLedgerHandle {
        &self.ledger
    }

    pub fn drain_scheduled_actions(&mut self) -> Vec<ScheduledExecutionAction> {
        std::mem::take(&mut self.scheduled_actions)
    }
    pub fn is_stopping(&self) -> bool {
        self.run_stopping
    }
    pub fn set_max_hold(&mut self, max_hold: MonotonicNs) -> Result<(), ExecutionError> {
        if max_hold.0 == 0 {
            return Err(ExecutionError::InvalidState);
        }
        self.max_hold_ns = max_hold.0;
        Ok(())
    }
    pub fn record_fx_mark(
        &mut self,
        pair: FxPair,
        version: StateVersion,
        source_time: MonotonicNs,
        source_utc_ns: Option<i128>,
        admission_time: MonotonicNs,
        bbo: FxBbo,
    ) -> Result<(), ExecutionError> {
        self.valuator
            .record_public_mark(
                pair,
                version,
                source_time,
                source_utc_ns,
                admission_time,
                bbo,
            )
            .map_err(|_| ExecutionError::InvalidState)?;
        self.valuator.prune_public_marks(
            self.completed_fx_query_floor,
            MonotonicNs(FX_MARK_RETENTION_NS),
        );
        Ok(())
    }

    /// Reject a candidate completed-query floor before any caller-side mutation.
    ///
    /// Historical FX queries before the committed floor are unsupported and
    /// return [`ExecutionError::InvalidState`].
    pub fn precheck_completed_fx_query_floor(
        &self,
        candidate: MonotonicNs,
    ) -> Result<(), ExecutionError> {
        if candidate.0 < self.completed_fx_query_floor.0 {
            return Err(ExecutionError::InvalidState);
        }
        Ok(())
    }

    /// Commit a monotonic floor only after every due intent, boundary, and
    /// historical query at or before `floor` has completed successfully.
    ///
    /// This method repeats the monotonic check defensively. After commit,
    /// callers must not request historical FX state before `floor`.
    pub fn commit_completed_fx_query_floor(
        &mut self,
        floor: MonotonicNs,
    ) -> Result<(), ExecutionError> {
        self.precheck_completed_fx_query_floor(floor)?;
        self.completed_fx_query_floor = floor;
        self.valuator
            .prune_public_marks(floor, MonotonicNs(FX_MARK_RETENTION_NS));
        Ok(())
    }

    /// Number of retained FX marks for `pair` (retention-window diagnostic).
    pub fn fx_mark_count(&self, pair: FxPair) -> usize {
        self.valuator.public_mark_count(pair)
    }
    pub fn set_wall_origin_ms(&mut self, wall_origin_ms: i64) {
        self.wall_origin_ms = wall_origin_ms;
    }

    fn wall_ms(&self, at: MonotonicNs) -> i64 {
        self.wall_origin_ms
            .saturating_add(i64::try_from(at.0 / 1_000_000).unwrap_or(i64::MAX))
    }

    pub fn trade(&self, trade_id: &str) -> Option<&ExecutionTrade> {
        self.trades.get(trade_id)
    }

    pub fn pending_intents<'a>(
        &'a self,
        trade_id: &'a str,
    ) -> impl Iterator<Item = &'a ScheduledExecutionIntent> + 'a {
        self.intents.values().filter(move |intent| {
            intent.trade_id == trade_id && intent.status == IntentStatus::Pending
        })
    }

    pub fn pending_book_pin_requests(&self) -> Vec<PendingBookPin> {
        self.intents
            .values()
            .filter(|intent| intent.status == IntentStatus::Pending)
            .map(|intent| {
                let ticker = self
                    .trades
                    .get(&intent.trade_id)
                    .expect("pending execution intent must reference its owning trade")
                    .ticker;
                PendingBookPin {
                    intent_id: intent.id.clone(),
                    key: BookKey::new(intent.venue, ticker),
                    deadline: intent.deadline,
                }
            })
            .collect()
    }

    pub fn pending_intent_ids(&self) -> Vec<String> {
        self.intents
            .values()
            .filter(|intent| intent.status == IntentStatus::Pending)
            .map(|intent| intent.id.clone())
            .collect()
    }

    pub fn due_intent_ids(&self, at: MonotonicNs) -> Vec<String> {
        let mut due: Vec<_> = self
            .intents
            .values()
            .filter(|intent| intent.status == IntentStatus::Pending && intent.deadline <= at)
            .map(|intent| {
                let priority = match intent.kind {
                    ExecutionIntentKind::Recovery => 0_u8,
                    ExecutionIntentKind::Exit => 1,
                    ExecutionIntentKind::Entry => 2,
                };
                (priority, intent.deadline, intent.id.clone())
            })
            .collect();
        due.sort();
        due.into_iter().map(|(_, _, id)| id).collect()
    }

    pub fn mark_audit(&self) -> &[MarkView] {
        &self.mark_audit
    }

    pub fn commit_entry(&mut self, entry: EntryCommit) -> Result<(), ExecutionError> {
        if self.run_stopping {
            return Err(ExecutionError::RunStopping);
        }
        self.audit_mark_pair();
        self.ledger.commit_entry(entry.clone())?;
        let entry_ids: Vec<_> = entry
            .intents
            .iter()
            .map(|intent| intent.intent_id.clone())
            .collect();
        for intent in &entry.intents {
            let decision_leg = entry
                .decision
                .legs
                .iter()
                .find(|leg| leg.intent_id == intent.intent_id)
                .ok_or(ExecutionError::InvalidState)?;
            self.register_scheduled_intent(ScheduledExecutionIntent {
                id: intent.intent_id.clone(),
                leg_id: intent.leg_id.clone(),
                trade_id: entry.trade_id.clone(),
                venue: intent.venue,
                side: intent.side,
                kind: ExecutionIntentKind::Entry,
                quantity: intent.quantity,
                deadline: MonotonicNs(intent.deadline_monotonic_ns),
                limit_price_native: Some(decision_leg.limit_price_native),
                status: IntentStatus::Pending,
            });
        }
        self.trades.insert(
            entry.trade_id.clone(),
            ExecutionTrade {
                id: entry.trade_id,
                run_id: entry.run_id,
                ticker: entry.ticker,
                direction: entry.direction,
                state: TradeState::PendingEntry,
                quantity: entry.quantity,
                reference_basis_at_entry_bps: entry.frozen_reference_bps,
                realized_net_pnl_usd: None,
                signed_fill_cash_flow_usd: Decimal::ZERO,
                fees_usd: Decimal::ZERO,
                funding_cash_flow_usd: Decimal::ZERO,
                exposures: BTreeMap::new(),
                opened_at: None,
                previous_basis_bps: None,
                funding_complete: true,
                entry_intents: entry_ids,
                exit_intents: Vec::new(),
            },
        );
        Ok(())
    }

    fn register_scheduled_intent(&mut self, intent: ScheduledExecutionIntent) {
        if self.intents.contains_key(&intent.id) {
            return;
        }
        self.scheduled_actions.push(ScheduledExecutionAction {
            intent_id: intent.id.clone(),
            leg_id: intent.leg_id.clone(),
            kind: intent.kind,
            deadline: intent.deadline,
        });
        self.intents.insert(intent.id.clone(), intent);
    }

    pub fn execute_due_action(
        &mut self,
        intent_id: &str,
        now: MonotonicNs,
        books: &AsOfBooks,
        eligible_books: &BTreeSet<BookKey>,
    ) -> Result<ExecutionActionResult, ExecutionError> {
        let intent = self
            .intents
            .get(intent_id)
            .cloned()
            .ok_or_else(|| ExecutionError::NotFound(intent_id.into()))?;
        if intent.status != IntentStatus::Pending {
            return Ok(ExecutionActionResult {
                intent_id: intent.id,
                status: ExecutionActionStatus::AlreadyResolved,
                fill_id: None,
            });
        }
        if now < intent.deadline {
            return Err(ExecutionError::InvalidState);
        }
        self.precheck_completed_fx_query_floor(intent.deadline)?;
        let resolved_at_ms = self.wall_ms(intent.deadline);
        let ticker = self
            .trades
            .get(&intent.trade_id)
            .ok_or_else(|| ExecutionError::NotFound(intent.trade_id.clone()))?
            .ticker;
        let key = BookKey::new(intent.venue, ticker);
        let book = books.at_or_before(&key, intent.deadline);
        let Some(book) = book else {
            return self.reject_execution_attempt(
                &intent,
                SelectedExecutionBookEvidence::Unavailable,
                self.pre_fx_attempt_evidence(&intent),
                ExecutionAttemptOutcome::BookUnavailable,
                IntentStatus::BookUnavailable,
                ExecutionActionStatus::BookUnavailable,
                resolved_at_ms,
            );
        };
        if !eligible_books.contains(&key) {
            return self.reject_execution_attempt(
                &intent,
                SelectedExecutionBookEvidence::ContinuityUnavailable(book),
                self.pre_fx_attempt_evidence(&intent),
                ExecutionAttemptOutcome::ContinuityUnavailable,
                IntentStatus::WsContinuityUnavailable,
                ExecutionActionStatus::WsContinuityUnavailable,
                resolved_at_ms,
            );
        }
        let sweep = match intent.kind {
            ExecutionIntentKind::Entry => limit_fok_sweep(
                book,
                intent.side,
                intent.quantity,
                intent
                    .limit_price_native
                    .ok_or(ExecutionError::InvalidState)?,
            ),
            ExecutionIntentKind::Exit | ExecutionIntentKind::Recovery => {
                fok_sweep(book, intent.side, intent.quantity)
            }
        };
        let Some(sweep) = sweep else {
            let (outcome, intent_status, action_status) = match intent.kind {
                ExecutionIntentKind::Entry => (
                    ExecutionAttemptOutcome::LimitFokRejected,
                    IntentStatus::LimitFokRejected,
                    ExecutionActionStatus::LimitFokRejected,
                ),
                ExecutionIntentKind::Exit | ExecutionIntentKind::Recovery => (
                    ExecutionAttemptOutcome::MarketFokRejected,
                    IntentStatus::FokRejected,
                    ExecutionActionStatus::FokRejected,
                ),
            };
            return self.reject_execution_attempt(
                &intent,
                SelectedExecutionBookEvidence::Eligible(book),
                self.pre_fx_attempt_evidence(&intent),
                outcome,
                intent_status,
                action_status,
                resolved_at_ms,
            );
        };
        let Ok(fx_evidence) = self.valuator.evidence_at(
            intent.venue,
            intent.side,
            intent.deadline,
            false,
            MonotonicNs(FX_FRESH_NS),
        ) else {
            return self.reject_execution_attempt(
                &intent,
                SelectedExecutionBookEvidence::Eligible(book),
                ExecutionAttemptFxState::Unavailable {
                    pair: crate::pair_for_venue(intent.venue),
                },
                ExecutionAttemptOutcome::FxUnavailable,
                IntentStatus::FxUnavailable,
                ExecutionActionStatus::FxUnavailable,
                resolved_at_ms,
            );
        };
        let fx_rate = fx_evidence.selected_rate_usd_per_quote();
        let terms = self
            .venue_terms
            .get(&intent.venue)
            .copied()
            .ok_or(ExecutionError::MissingVenueTerms(intent.venue))?;
        let vwap_usd = sweep.vwap_native * fx_rate;
        let notional_usd = sweep.notional_native * fx_rate;
        let fee = notional_usd.abs() * terms.taker_fee_bps / BPS;
        let cash_flow = match intent.side {
            Side::Buy => -notional_usd,
            Side::Sell => notional_usd,
        };
        let fill_id = format!("fill:{}", intent.id);
        let committed_at_ms = self.wall_ms(intent.deadline);
        let attempt = execution_attempt_evidence(
            &intent,
            SelectedExecutionBookEvidence::Eligible(book),
            self.valuator.mode(),
            ExecutionAttemptFxState::Evaluated {
                evidence: fx_evidence.clone(),
            },
            ExecutionAttemptOutcome::Filled,
            Some(&sweep),
        );
        self.audit_mark_pair();
        self.ledger.commit_execution_attempt(
            attempt,
            Some(FillRecord {
                fill_id: fill_id.clone(),
                intent_id: intent.id.clone(),
                trade_id: intent.trade_id.clone(),
                venue: intent.venue,
                side: intent.side,
                kind: ledger_intent_kind(intent.kind),
                quantity: intent.quantity,
                vwap_usd,
                notional_usd,
                fx_evidence,
                signed_cash_flow_usd: cash_flow,
                fee_usd: fee,
                committed_at_ms,
                book_generation: book.generation().unwrap_or_default(),
                book_version: book.version().0,
            }),
            resolved_at_ms,
        )?;
        let trade = self.trades.get_mut(&intent.trade_id).expect("loaded above");
        trade.signed_fill_cash_flow_usd += cash_flow;
        trade.fees_usd += fee;
        let signed_quantity = match intent.side {
            Side::Buy => intent.quantity,
            Side::Sell => -intent.quantity,
        };
        let exposure = trade.exposures.entry(intent.venue).or_default();
        *exposure += signed_quantity;
        if exposure.is_zero() {
            trade.exposures.remove(&intent.venue);
        }
        self.intents
            .get_mut(intent_id)
            .expect("loaded above")
            .status = IntentStatus::Filled;
        self.resolve_action_group(&intent.trade_id, intent.deadline)?;
        Ok(ExecutionActionResult {
            intent_id: intent.id,
            status: ExecutionActionStatus::Filled,
            fill_id: Some(fill_id),
        })
    }

    fn pre_fx_attempt_evidence(
        &self,
        intent: &ScheduledExecutionIntent,
    ) -> ExecutionAttemptFxState {
        let pair = crate::pair_for_venue(intent.venue);
        match self.valuator.mode() {
            StablecoinUsdMode::Parity => ExecutionAttemptFxState::Evaluated {
                evidence: FxValuationEvidence::Parity {
                    pair,
                    selected_rate_usd_per_quote: Decimal::ONE,
                },
            },
            StablecoinUsdMode::PublicFx => ExecutionAttemptFxState::NotEvaluatedBeforeGate { pair },
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn reject_execution_attempt(
        &mut self,
        intent: &ScheduledExecutionIntent,
        book: SelectedExecutionBookEvidence<'_>,
        fx: ExecutionAttemptFxState,
        outcome: ExecutionAttemptOutcome,
        intent_status: IntentStatus,
        action_status: ExecutionActionStatus,
        resolved_at_ms: i64,
    ) -> Result<ExecutionActionResult, ExecutionError> {
        let attempt =
            execution_attempt_evidence(intent, book, self.valuator.mode(), fx, outcome, None);
        self.ledger
            .commit_execution_attempt(attempt, None, resolved_at_ms)?;
        self.intents
            .get_mut(&intent.id)
            .expect("loaded before rejection")
            .status = intent_status;
        self.resolve_action_group(&intent.trade_id, intent.deadline)?;
        Ok(ExecutionActionResult {
            intent_id: intent.id.clone(),
            status: action_status,
            fill_id: None,
        })
    }

    pub fn retry_data_blocked_exits(
        &mut self,
        at: MonotonicNs,
        books: &AsOfBooks,
        eligible_books: &BTreeSet<BookKey>,
        eligible_fx_pairs: &BTreeSet<FxPair>,
    ) -> Result<usize, ExecutionError> {
        // A late historical slice can remain in the sequencer after a newer
        // FX query floor has already been committed. It is not safe to query
        // that old time; the runtime will retry at its current watermark.
        if at.0 < self.completed_fx_query_floor.0 {
            return Ok(0);
        }
        self.precheck_completed_fx_query_floor(at)?;
        let blocked_trade_ids: Vec<_> = self
            .trades
            .values()
            .filter(|trade| {
                trade.state == TradeState::ExitBlockedDataInvalid && !trade.exposures.is_empty()
            })
            .map(|trade| trade.id.clone())
            .collect();
        let mut scheduled = 0;

        for trade_id in blocked_trade_ids {
            let exit_pending = self.intents.values().any(|intent| {
                intent.trade_id == trade_id
                    && intent.kind == ExecutionIntentKind::Exit
                    && intent.status == IntentStatus::Pending
            });
            if exit_pending {
                continue;
            }

            let ready = {
                let trade = self
                    .trades
                    .get(&trade_id)
                    .expect("blocked trade collected above");
                trade.exposures.iter().all(|(venue, exposure)| {
                    let key = BookKey::new(*venue, trade.ticker);
                    let side = if *exposure > Decimal::ZERO {
                        Side::Sell
                    } else {
                        Side::Buy
                    };
                    eligible_books.contains(&key)
                        && books
                            .at_or_before(&key, at)
                            .is_some_and(|book| fok_sweep(book, side, exposure.abs()).is_some())
                        && self
                            .valuator
                            .evidence_at(*venue, side, at, false, MonotonicNs(FX_FRESH_NS))
                            .is_ok_and(|evidence| {
                                self.valuator.mode() == StablecoinUsdMode::Parity
                                    || eligible_fx_pairs.contains(&evidence.pair())
                            })
                })
            };
            if !ready {
                continue;
            }

            self.schedule_exit(&trade_id, at, "ExitPending", TradeState::ExitPending)?;
            scheduled += 1;
        }

        Ok(scheduled)
    }

    pub fn signal_exit(
        &mut self,
        trade_id: &str,
        signed_basis_bps: Decimal,
        at: MonotonicNs,
    ) -> Result<bool, ExecutionError> {
        let trade = self
            .trades
            .get(trade_id)
            .ok_or_else(|| ExecutionError::NotFound(trade_id.into()))?;
        if trade.state != TradeState::Open {
            return Err(ExecutionError::InvalidState);
        }
        let hit = (signed_basis_bps - trade.reference_basis_at_entry_bps).abs()
            <= crate::REFERENCE_EXIT_TOLERANCE_BPS;
        let crossed = trade.previous_basis_bps.is_some_and(|previous| {
            (previous < trade.reference_basis_at_entry_bps
                && signed_basis_bps > trade.reference_basis_at_entry_bps)
                || (previous > trade.reference_basis_at_entry_bps
                    && signed_basis_bps < trade.reference_basis_at_entry_bps)
        });
        let max_hold = trade
            .opened_at
            .is_some_and(|opened| at.0.saturating_sub(opened.0) >= self.max_hold_ns);
        self.trades
            .get_mut(trade_id)
            .expect("loaded above")
            .previous_basis_bps = Some(signed_basis_bps);
        if hit || crossed || max_hold {
            self.schedule_exit(trade_id, at, "ExitPending", TradeState::ExitPending)?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Exit immediately when the priced opportunity that justified an open
    /// trade is no longer eligible. This is a reduce-only risk exit; it does
    /// not assert that the trade is profitable.
    pub fn signal_exit_if_edge_invalid(
        &mut self,
        trade_id: &str,
        at: MonotonicNs,
    ) -> Result<bool, ExecutionError> {
        let trade = self
            .trades
            .get(trade_id)
            .ok_or_else(|| ExecutionError::NotFound(trade_id.into()))?;
        if trade.state != TradeState::Open {
            return Ok(false);
        }
        self.schedule_exit(trade_id, at, "EdgeInvalidated", TradeState::ExitPending)?;
        Ok(true)
    }

    pub fn signal_exit_if_max_hold_data_invalid(
        &mut self,
        trade_id: &str,
        at: MonotonicNs,
    ) -> Result<bool, ExecutionError> {
        let trade = self
            .trades
            .get(trade_id)
            .ok_or_else(|| ExecutionError::NotFound(trade_id.into()))?;
        if trade.state != TradeState::Open {
            return Ok(false);
        }
        let max_hold = trade
            .opened_at
            .is_some_and(|opened| at.0.saturating_sub(opened.0) >= self.max_hold_ns);
        if !max_hold {
            return Ok(false);
        }
        self.schedule_exit(
            trade_id,
            at,
            "ExitBlockedDataInvalid",
            TradeState::ExitBlockedDataInvalid,
        )?;
        Ok(true)
    }

    pub fn plan_stop(&mut self, at: MonotonicNs) -> Result<MonotonicNs, ExecutionError> {
        let deadline = MonotonicNs(
            at.0.checked_add(STOP_GRACE_NS)
                .ok_or(ExecutionError::TimeOverflow)?,
        );
        self.stop_grace_deadline = Some(deadline);
        self.run_stopping = true;
        let open_ids: Vec<_> = self
            .trades
            .values()
            .filter(|trade| {
                matches!(
                    trade.state,
                    TradeState::Open | TradeState::ExitBlockedDataInvalid
                )
            })
            .map(|trade| trade.id.clone())
            .collect();
        for trade_id in open_ids {
            self.schedule_exit(&trade_id, at, "ExitPending", TradeState::ExitPending)?;
        }
        Ok(deadline)
    }

    pub fn requires_stop_grace(&self) -> bool {
        self.intents
            .values()
            .any(|intent| intent.status == IntentStatus::Pending)
            || self
                .trades
                .values()
                .any(|trade| !trade.exposures.is_empty())
    }

    pub fn active_trade_ids(&self) -> Vec<String> {
        self.trades
            .values()
            .filter(|trade| !trade.exposures.is_empty())
            .map(|trade| trade.id.clone())
            .collect()
    }

    /// Read-only finalization evidence for actions that must settle before an
    /// FX query floor may advance. Runtime coordination must not use this to
    /// execute actions; scheduled sequencer events remain the only dispatcher.
    pub fn pending_due_actions(&self, at: MonotonicNs) -> Vec<ScheduledExecutionAction> {
        let mut due: Vec<_> = self
            .intents
            .values()
            .filter(|intent| intent.status == IntentStatus::Pending && intent.deadline <= at)
            .map(|intent| ScheduledExecutionAction {
                intent_id: intent.id.clone(),
                leg_id: intent.leg_id.clone(),
                kind: intent.kind,
                deadline: intent.deadline,
            })
            .collect();
        due.sort_by(|left, right| {
            let priority = |kind| match kind {
                ExecutionIntentKind::Recovery => 0_u8,
                ExecutionIntentKind::Exit => 1,
                ExecutionIntentKind::Entry => 2,
            };
            priority(left.kind)
                .cmp(&priority(right.kind))
                .then_with(|| left.deadline.cmp(&right.deadline))
                .then_with(|| left.intent_id.cmp(&right.intent_id))
        });
        due
    }
    pub fn open_trade_scopes(&self) -> Vec<(String, ScopeKey)> {
        self.trades
            .values()
            .filter(|trade| trade.state == TradeState::Open)
            .filter_map(|trade| {
                let venues: Vec<_> = trade.exposures.keys().copied().collect();
                canonical_pair_for(&venues)
                    .map(|pair| (trade.id.clone(), ScopeKey::new(pair, trade.ticker)))
            })
            .collect()
    }

    pub fn finish_stop(&mut self, at: MonotonicNs) -> Result<(), ExecutionError> {
        let Some(deadline) = self.stop_grace_deadline else {
            return Err(ExecutionError::InvalidState);
        };
        if at < deadline && self.requires_stop_grace() {
            return Err(ExecutionError::InvalidState);
        }
        let ids: Vec<_> = self
            .trades
            .values()
            .filter(|trade| !trade.exposures.is_empty())
            .map(|trade| trade.id.clone())
            .collect();
        for id in ids {
            let run_id = self
                .trades
                .get(&id)
                .expect("collected above")
                .run_id
                .clone();
            self.ledger.commit_terminal(TerminalCommit {
                run_id,
                trade_id: id.clone(),
                status: "OpenAtRunEnd".into(),
                reason: "StopGraceExpired".into(),
                realized_net_pnl_usd: None,
                committed_at_ms: self.wall_ms(at),
            })?;
            let trade = self.trades.get_mut(&id).expect("collected above");
            trade.state = TradeState::OpenAtRunEnd;
            trade.realized_net_pnl_usd = None;
        }
        Ok(())
    }

    pub fn record_funding(
        &mut self,
        trade_id: &str,
        venue: Venue,
        settlement_mark_native: Option<Decimal>,
        funding_rate: Option<Decimal>,
        at: MonotonicNs,
        committed_at_ms: i64,
    ) -> Result<Option<Decimal>, ExecutionError> {
        let Some((mark_native, rate)) = settlement_mark_native.zip(funding_rate) else {
            let run_id = self
                .trades
                .get(trade_id)
                .ok_or_else(|| ExecutionError::NotFound(trade_id.into()))?
                .run_id
                .clone();
            self.ledger.commit_cash_event(CashEventRecord {
                event_id: format!("funding-unavailable:{trade_id}:{venue:?}:{committed_at_ms}"),
                run_id,
                trade_id: trade_id.into(),
                venue,
                kind: "funding_unavailable".into(),
                signed_amount_usd: Decimal::ZERO,
                committed_at_ms,
                evidence_status: "unavailable".into(),
            })?;
            let trade = self.trades.get_mut(trade_id).expect("loaded above");
            trade.funding_complete = false;
            trade.realized_net_pnl_usd = None;
            return Ok(None);
        };
        let (run_id, exposure) = {
            let trade = self
                .trades
                .get(trade_id)
                .ok_or_else(|| ExecutionError::NotFound(trade_id.into()))?;
            (
                trade.run_id.clone(),
                trade.exposures.get(&venue).copied().unwrap_or_default(),
            )
        };
        let position_sign = if exposure.is_sign_negative() {
            -Decimal::ONE
        } else {
            Decimal::ONE
        };
        let native_amount = -position_sign * (exposure.abs() * mark_native).abs() * rate;
        let side = if native_amount.is_sign_negative() {
            Side::Buy
        } else {
            Side::Sell
        };
        let Ok(fx_evidence) =
            self.valuator
                .evidence_at(venue, side, at, false, MonotonicNs(FX_FRESH_NS))
        else {
            self.ledger.commit_cash_event(CashEventRecord {
                event_id: format!("funding-unavailable:{trade_id}:{venue:?}:{committed_at_ms}"),
                run_id,
                trade_id: trade_id.into(),
                venue,
                kind: "funding_unavailable".into(),
                signed_amount_usd: Decimal::ZERO,
                committed_at_ms,
                evidence_status: "FxUnavailable".into(),
            })?;
            let trade = self.trades.get_mut(trade_id).expect("loaded above");
            trade.funding_complete = false;
            trade.realized_net_pnl_usd = None;
            return Ok(None);
        };
        let amount = native_amount * fx_evidence.selected_rate_usd_per_quote();
        self.audit_mark_pair();
        self.ledger.commit_cash_event(CashEventRecord {
            event_id: format!("funding:{trade_id}:{venue:?}:{committed_at_ms}"),
            run_id,
            trade_id: trade_id.into(),
            venue,
            kind: "funding".into(),
            signed_amount_usd: amount,
            committed_at_ms,
            evidence_status: "verified".into(),
        })?;
        self.trades
            .get_mut(trade_id)
            .expect("loaded above")
            .funding_cash_flow_usd += amount;
        Ok(Some(amount))
    }

    pub fn valuation_at(
        &self,
        trade_id: &str,
        at: MonotonicNs,
        books: &AsOfBooks,
        eligible_books: &BTreeSet<BookKey>,
        strict_before: bool,
    ) -> Result<ExecutionValuation, ExecutionError> {
        self.precheck_completed_fx_query_floor(at)?;
        let trade = self
            .trades
            .get(trade_id)
            .ok_or_else(|| ExecutionError::NotFound(trade_id.into()))?;
        let mut hypothetical_cash = Decimal::ZERO;
        let mut hypothetical_fees = Decimal::ZERO;
        let mut available = true;
        let mut unavailable_reason = None;
        let mut leg_evidence = Vec::new();
        for (venue, exposure) in &trade.exposures {
            let key = BookKey::new(*venue, trade.ticker);
            let book = if strict_before {
                books.strict_before(&key, at)
            } else {
                books.at_or_before(&key, at)
            };
            let book = eligible_books.contains(&key).then_some(book).flatten();
            let side = if *exposure > Decimal::ZERO {
                Side::Sell
            } else {
                Side::Buy
            };
            let Ok(fx_evidence) = self.valuator.evidence_at(
                *venue,
                side,
                at,
                strict_before,
                MonotonicNs(FX_FRESH_NS),
            ) else {
                leg_evidence.push(serde_json::json!({
                    "venue": venue,
                    "side": side,
                    "quantity": exposure.abs(),
                    "available": false,
                    "reason": "FxUnavailable",
                }));
                unavailable_reason = Some("FxUnavailable");
                available = false;
                break;
            };
            let fx_rate = fx_evidence.selected_rate_usd_per_quote();
            let sweep = book.and_then(|book| fok_sweep(book, side, exposure.abs()));
            let Some(sweep) = sweep else {
                leg_evidence.push(serde_json::json!({
                    "venue": venue, "side": side, "quantity": exposure.abs(),
                    "available": false,
                    "reason": "FokUnavailable",
                    "book_generation": book.and_then(|value| value.generation()),
                    "book_version": book.map(|value| value.version().0),
                    "source_time_ns": book.and_then(|value| value.source_time()).map(|value| value.0),
                    "admission_time_ns": book.and_then(|value| value.admission_time()).map(|value| value.0),
                }));
                unavailable_reason = Some("FokUnavailable");
                available = false;
                break;
            };
            let notional = sweep.notional_native * fx_rate;
            let terms = self
                .venue_terms
                .get(venue)
                .copied()
                .ok_or(ExecutionError::MissingVenueTerms(*venue))?;
            hypothetical_cash += if side == Side::Buy {
                -notional
            } else {
                notional
            };
            let fee = notional.abs() * terms.taker_fee_bps / BPS;
            hypothetical_fees += fee;
            leg_evidence.push(serde_json::json!({
                "venue": venue, "side": side, "quantity": exposure.abs(),
                "available": true,
                "notional_usd": notional,
                "fx_evidence": fx_evidence,
                "fx_rate_usd_per_quote": fx_rate,
                "fee_usd": fee,
                "book_generation": book.and_then(|value| value.generation()),
                "book_version": book.map(|value| value.version().0),
                "source_time_ns": book.and_then(|value| value.source_time()).map(|value| value.0),
                "admission_time_ns": book.and_then(|value| value.admission_time()).map(|value| value.0),
            }));
        }
        let value = available.then_some(
            trade.signed_fill_cash_flow_usd + hypothetical_cash
                - trade.fees_usd
                - hypothetical_fees
                + trade.funding_cash_flow_usd,
        );
        let valuation = ExecutionValuation {
            trade_id: trade_id.into(),
            status: if available {
                ValuationStatus::Available
            } else {
                ValuationStatus::Unavailable
            },
            liquidation_pnl_usd: value,
        };
        self.ledger.write_valuation(ValuationRecord {
            valuation_id: format!("valuation:{trade_id}:{}:{strict_before}", at.0),
            run_id: trade.run_id.clone(),
            trade_id: Some(trade_id.into()),
            boundary_time_ms: self.wall_ms(at),
            as_of_monotonic_ns: at.0,
            value_usd: value,
            unavailable_reason: unavailable_reason.map(str::to_owned),
            payload_json: serde_json::json!({
                "kind": "boundary",
                "strict_before": strict_before,
                "signed_fill_cash_flow_usd": trade.signed_fill_cash_flow_usd,
                "paid_fees_usd": trade.fees_usd,
                "funding_cash_flow_usd": trade.funding_cash_flow_usd,
                "prospective_close_legs": leg_evidence,
            })
            .to_string(),
        })?;
        Ok(valuation)
    }

    pub fn account_mark(
        &self,
        at: MonotonicNs,
        books: &AsOfBooks,
        eligible_books: &BTreeSet<BookKey>,
    ) -> Result<Option<Decimal>, ExecutionError> {
        self.precheck_completed_fx_query_floor(at)?;
        let mut equity = Decimal::from(100_000);
        for trade_id in self.trades.keys() {
            let trade = self.trades.get(trade_id).expect("known trade");
            let mut hypothetical_cash = Decimal::ZERO;
            let mut hypothetical_fees = Decimal::ZERO;
            let mut available = true;
            for (venue, exposure) in &trade.exposures {
                let key = BookKey::new(*venue, trade.ticker);
                let book = books.at_or_before(&key, at);
                let book = eligible_books.contains(&key).then_some(book).flatten();
                let side = if *exposure > Decimal::ZERO {
                    Side::Sell
                } else {
                    Side::Buy
                };
                let Some(sweep) = book.and_then(|book| fok_sweep(book, side, exposure.abs()))
                else {
                    available = false;
                    break;
                };
                let Ok(fx_evidence) =
                    self.valuator
                        .evidence_at(*venue, side, at, false, MonotonicNs(FX_FRESH_NS))
                else {
                    available = false;
                    break;
                };
                let fx_rate = fx_evidence.selected_rate_usd_per_quote();
                let notional = sweep.notional_native * fx_rate;
                let terms = self
                    .venue_terms
                    .get(venue)
                    .copied()
                    .ok_or(ExecutionError::MissingVenueTerms(*venue))?;
                hypothetical_cash += if side == Side::Buy {
                    -notional
                } else {
                    notional
                };
                hypothetical_fees += notional.abs() * terms.taker_fee_bps / BPS;
            }
            if !available {
                return Ok(None);
            }
            let pnl = trade.signed_fill_cash_flow_usd + hypothetical_cash
                - trade.fees_usd
                - hypothetical_fees
                + trade.funding_cash_flow_usd;
            equity += pnl;
        }
        Ok(Some(equity))
    }

    fn schedule_exit(
        &mut self,
        trade_id: &str,
        at: MonotonicNs,
        ledger_status: &str,
        memory_state: TradeState,
    ) -> Result<(), ExecutionError> {
        let trade = self
            .trades
            .get(trade_id)
            .ok_or_else(|| ExecutionError::NotFound(trade_id.into()))?;
        let exposures: Vec<_> = trade
            .exposures
            .iter()
            .map(|(venue, quantity)| (*venue, *quantity))
            .collect();
        if exposures.is_empty() {
            return Ok(());
        }
        let mut records = Vec::new();
        let mut scheduled = Vec::new();
        for (venue, exposure) in exposures {
            let terms = self
                .venue_terms
                .get(&venue)
                .copied()
                .ok_or(ExecutionError::MissingVenueTerms(venue))?;
            self.next_action_seq = self.next_action_seq.saturating_add(1);
            let id = format!("exit:{trade_id}:{}", self.next_action_seq);
            let leg_id = format!("exit-{venue:?}");
            let deadline = add_latency(at, terms.latency_ms)?;
            let side = if exposure > Decimal::ZERO {
                Side::Sell
            } else {
                Side::Buy
            };
            records.push(IntentRecord {
                intent_id: id.clone(),
                leg_id: leg_id.clone(),
                venue,
                side,
                kind: IntentKind::Close,
                quantity: exposure.abs(),
                t0_monotonic_ns: at.0,
                deadline_monotonic_ns: deadline.0,
                configured_latency_ms: terms.latency_ms,
            });
            scheduled.push(ScheduledExecutionIntent {
                id,
                leg_id,
                trade_id: trade_id.into(),
                venue,
                side,
                kind: ExecutionIntentKind::Exit,
                quantity: exposure.abs(),
                deadline,
                limit_price_native: None,
                status: IntentStatus::Pending,
            });
        }
        self.ledger
            .commit_action_intents(trade_id, ledger_status, &records)?;
        let trade = self.trades.get_mut(trade_id).expect("loaded above");
        trade.state = memory_state;
        trade.exit_intents = scheduled.iter().map(|intent| intent.id.clone()).collect();
        for intent in scheduled {
            self.register_scheduled_intent(intent);
        }
        Ok(())
    }

    fn schedule_recovery(&mut self, trade_id: &str, at: MonotonicNs) -> Result<(), ExecutionError> {
        let trade = self.trades.get(trade_id).expect("known trade");
        let Some((venue, exposure)) = trade.exposures.iter().next().map(|(v, q)| (*v, *q)) else {
            return Ok(());
        };
        let terms = self
            .venue_terms
            .get(&venue)
            .copied()
            .ok_or(ExecutionError::MissingVenueTerms(venue))?;
        self.next_action_seq = self.next_action_seq.saturating_add(1);
        let id = format!("recovery:{trade_id}:{}", self.next_action_seq);
        let leg_id = format!("recovery-{venue:?}");
        let deadline = add_latency(at, terms.latency_ms)?;
        let side = if exposure > Decimal::ZERO {
            Side::Sell
        } else {
            Side::Buy
        };
        let record = IntentRecord {
            intent_id: id.clone(),
            leg_id: leg_id.clone(),
            venue,
            side,
            kind: IntentKind::Recovery,
            quantity: exposure.abs(),
            t0_monotonic_ns: at.0,
            deadline_monotonic_ns: deadline.0,
            configured_latency_ms: terms.latency_ms,
        };
        self.ledger
            .commit_action_intents(trade_id, "EntryLeggingFailure", &[record])?;
        self.register_scheduled_intent(ScheduledExecutionIntent {
            id,
            leg_id,
            trade_id: trade_id.into(),
            venue,
            side,
            kind: ExecutionIntentKind::Recovery,
            quantity: exposure.abs(),
            deadline,
            limit_price_native: None,
            status: IntentStatus::Pending,
        });
        Ok(())
    }

    fn resolve_action_group(
        &mut self,
        trade_id: &str,
        at: MonotonicNs,
    ) -> Result<(), ExecutionError> {
        let (state, entry_ids, exit_ids, exposures_empty, funding_complete) = {
            let trade = self.trades.get(trade_id).expect("known trade");
            (
                trade.state,
                trade.entry_intents.clone(),
                trade.exit_intents.clone(),
                trade.exposures.is_empty(),
                trade.funding_complete,
            )
        };
        if state == TradeState::PendingEntry {
            let statuses: Vec<_> = entry_ids.iter().map(|id| self.intents[id].status).collect();
            if statuses.contains(&IntentStatus::Pending) {
                return Ok(());
            }
            let filled = statuses
                .iter()
                .filter(|status| **status == IntentStatus::Filled)
                .count();
            if filled == 2 {
                self.ledger.commit_trade_status(trade_id, "Open")?;
                let trade = self.trades.get_mut(trade_id).expect("known trade");
                trade.state = TradeState::Open;
                trade.opened_at = Some(at);
                if self.run_stopping {
                    self.schedule_exit(trade_id, at, "ExitPending", TradeState::ExitPending)?;
                }
            } else if filled == 0 {
                self.finish_trade(
                    trade_id,
                    TradeState::Rejected,
                    "BothEntryLegsRejected",
                    at,
                    true,
                )?;
            } else {
                self.schedule_recovery(trade_id, at)?;
                self.trades.get_mut(trade_id).expect("known trade").state =
                    TradeState::EntryLeggingFailure;
            }
            return Ok(());
        }
        if state == TradeState::EntryLeggingFailure {
            if exposures_empty {
                self.finish_trade(
                    trade_id,
                    TradeState::FlatRecovered,
                    "EntryRecovered",
                    at,
                    funding_complete,
                )?;
            } else {
                let recovery_pending = self.intents.values().any(|intent| {
                    intent.trade_id == trade_id
                        && intent.kind == ExecutionIntentKind::Recovery
                        && intent.status == IntentStatus::Pending
                });
                if !recovery_pending {
                    self.schedule_recovery(trade_id, at)?;
                }
            }
            return Ok(());
        }
        if matches!(
            state,
            TradeState::ExitPending
                | TradeState::ExitLeggingFailure
                | TradeState::ExitBlockedDataInvalid
        ) {
            let statuses: Vec<_> = exit_ids
                .iter()
                .filter_map(|id| self.intents.get(id))
                .map(|i| i.status)
                .collect();
            if statuses.contains(&IntentStatus::Pending) {
                return Ok(());
            }
            if exposures_empty {
                let terminal = if funding_complete {
                    TradeState::Flat
                } else {
                    TradeState::FlatFundingUnavailable
                };
                self.finish_trade(trade_id, terminal, "ExitComplete", at, funding_complete)?;
            } else if statuses.contains(&IntentStatus::Filled) {
                self.schedule_exit(
                    trade_id,
                    at,
                    "ExitLeggingFailure",
                    TradeState::ExitLeggingFailure,
                )?;
            } else {
                self.ledger
                    .commit_trade_status(trade_id, "ExitBlockedDataInvalid")?;
                self.trades.get_mut(trade_id).expect("known trade").state =
                    TradeState::ExitBlockedDataInvalid;
            }
        }
        Ok(())
    }

    fn finish_trade(
        &mut self,
        trade_id: &str,
        state: TradeState,
        reason: &str,
        at: MonotonicNs,
        pnl_available: bool,
    ) -> Result<(), ExecutionError> {
        let (run_id, realized) = {
            let trade = self.trades.get(trade_id).expect("known trade");
            let realized = pnl_available.then_some(
                trade.signed_fill_cash_flow_usd - trade.fees_usd + trade.funding_cash_flow_usd,
            );
            (trade.run_id.clone(), realized)
        };
        self.ledger.commit_terminal(TerminalCommit {
            run_id,
            trade_id: trade_id.into(),
            status: format!("{state:?}"),
            reason: reason.into(),
            realized_net_pnl_usd: realized,
            committed_at_ms: self.wall_ms(at),
        })?;
        let trade = self.trades.get_mut(trade_id).expect("known trade");
        trade.state = state;
        trade.realized_net_pnl_usd = realized;
        Ok(())
    }

    fn audit_mark_pair(&mut self) {
        self.mark_audit.clear();
        self.mark_audit.push(MarkView::CommittedPreAction);
        self.mark_audit.push(MarkView::ProspectivePostAction);
    }
}

fn canonical_pair_for(venues: &[Venue]) -> Option<CanonicalPair> {
    if venues.len() != 2 {
        return None;
    }
    match (venues[0], venues[1]) {
        (Venue::HyperliquidXyz, Venue::LighterStandard)
        | (Venue::LighterStandard, Venue::HyperliquidXyz) => {
            Some(CanonicalPair::HyperliquidXyzLighterStandard)
        }
        (Venue::HyperliquidXyz, Venue::Grvt) | (Venue::Grvt, Venue::HyperliquidXyz) => {
            Some(CanonicalPair::HyperliquidXyzGrvt)
        }
        (Venue::Grvt, Venue::LighterStandard) | (Venue::LighterStandard, Venue::Grvt) => {
            Some(CanonicalPair::GrvtLighterStandard)
        }
        _ => None,
    }
}

#[derive(Clone, Debug)]
struct SweepResult {
    consumed_levels: Vec<crate::Level>,
    vwap_native: Decimal,
    notional_native: Decimal,
    worst_price_native: Decimal,
}

#[derive(Clone, Copy)]
enum SelectedExecutionBookEvidence<'a> {
    Unavailable,
    ContinuityUnavailable(&'a crate::BookState),
    Eligible(&'a crate::BookState),
}

impl<'a> SelectedExecutionBookEvidence<'a> {
    fn book(self) -> Option<&'a crate::BookState> {
        match self {
            Self::Unavailable => None,
            Self::ContinuityUnavailable(book) | Self::Eligible(book) => Some(book),
        }
    }

    fn state(self) -> ExecutionBookState {
        match self {
            Self::Unavailable => ExecutionBookState::Unavailable,
            Self::ContinuityUnavailable(book) => ExecutionBookState::ContinuityUnavailable {
                health: book.health(),
            },
            Self::Eligible(book) => ExecutionBookState::Eligible {
                health: book.health(),
            },
        }
    }
}

fn ledger_intent_kind(kind: ExecutionIntentKind) -> IntentKind {
    match kind {
        ExecutionIntentKind::Entry => IntentKind::Open,
        ExecutionIntentKind::Exit => IntentKind::Close,
        ExecutionIntentKind::Recovery => IntentKind::Recovery,
    }
}

fn execution_attempt_evidence(
    intent: &ScheduledExecutionIntent,
    selected_book: SelectedExecutionBookEvidence<'_>,
    stablecoin_usd_mode: StablecoinUsdMode,
    fx: ExecutionAttemptFxState,
    outcome: ExecutionAttemptOutcome,
    sweep: Option<&SweepResult>,
) -> ExecutionAttemptEvidence {
    let book = selected_book.book();
    ExecutionAttemptEvidence {
        attempt_id: format!("attempt:{}", intent.id),
        intent_id: intent.id.clone(),
        trade_id: intent.trade_id.clone(),
        kind: ledger_intent_kind(intent.kind),
        venue: intent.venue,
        side: intent.side,
        deadline_monotonic_ns: intent.deadline.0,
        book_state: selected_book.state(),
        book_generation: book.and_then(crate::BookState::generation),
        book_version: book.map(|book| book.version().0),
        book_cursor: book.and_then(crate::BookState::cursor),
        bids: book.map_or_else(Vec::new, |book| book.bids().to_vec()),
        asks: book.map_or_else(Vec::new, |book| book.asks().to_vec()),
        requested_quantity: intent.quantity,
        limit_price_native: intent.limit_price_native,
        consumed_levels: sweep.map_or_else(Vec::new, |sweep| sweep.consumed_levels.clone()),
        vwap_native: sweep.map(|sweep| sweep.vwap_native),
        worst_price_native: sweep.map(|sweep| sweep.worst_price_native),
        stablecoin_usd_mode,
        fx,
        outcome,
        grvt_bundle_ids: Vec::new(),
    }
}

fn fok_sweep(book: &crate::BookState, side: Side, quantity: Decimal) -> Option<SweepResult> {
    fok_sweep_with_limit(book, side, quantity, None)
}

fn limit_fok_sweep(
    book: &crate::BookState,
    side: Side,
    quantity: Decimal,
    limit_price_native: Decimal,
) -> Option<SweepResult> {
    if limit_price_native <= Decimal::ZERO {
        return None;
    }
    fok_sweep_with_limit(book, side, quantity, Some(limit_price_native))
}

fn fok_sweep_with_limit(
    book: &crate::BookState,
    side: Side,
    quantity: Decimal,
    limit_price_native: Option<Decimal>,
) -> Option<SweepResult> {
    if book.health() != Health::Healthy || quantity <= Decimal::ZERO {
        return None;
    }
    let levels = match side {
        Side::Buy => book.asks(),
        Side::Sell => book.bids(),
    };
    let mut remaining = quantity;
    let mut notional = Decimal::ZERO;
    let mut consumed_levels = Vec::new();
    for level in levels {
        if limit_price_native.is_some_and(|limit| match side {
            Side::Buy => level.price > limit,
            Side::Sell => level.price < limit,
        }) {
            break;
        }
        let fill = remaining.min(level.quantity);
        notional += fill * level.price;
        remaining -= fill;
        consumed_levels.push(crate::Level::new(level.price, fill));
        if remaining.is_zero() {
            return Some(SweepResult {
                consumed_levels,
                vwap_native: notional / quantity,
                notional_native: notional,
                worst_price_native: level.price,
            });
        }
    }
    None
}

fn add_latency(at: MonotonicNs, latency_ms: u64) -> Result<MonotonicNs, ExecutionError> {
    at.0.checked_add(
        latency_ms
            .checked_mul(1_000_000)
            .ok_or(ExecutionError::TimeOverflow)?,
    )
    .map(MonotonicNs)
    .ok_or(ExecutionError::TimeOverflow)
}
