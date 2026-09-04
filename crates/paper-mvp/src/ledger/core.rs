//! Run lifecycle: open, create, stop, intervals, calendar snapshots.
//! Extracted verbatim from the former monolithic ledger.rs (T18).

use super::*;
#[derive(Debug)]
struct RunFinalizationState {
    planned: bool,
    reason: Option<String>,
    stopped_at_ms: Option<i64>,
    fatal_message: Option<String>,
}

impl PaperLedger {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, LedgerError> {
        let connection = Connection::open(path).map_err(Self::standalone_fatal)?;
        connection
            .execute_batch(
                "PRAGMA journal_mode=WAL; PRAGMA foreign_keys=ON; PRAGMA synchronous=FULL;",
            )
            .map_err(Self::standalone_fatal)?;
        let ledger = Self {
            connection: RefCell::new(connection),
            fatal: RefCell::new(None),
        };
        ledger.initialize_schema()?;
        Ok(ledger)
    }

    pub fn is_fatal(&self) -> bool {
        self.fatal.borrow().is_some()
    }

    pub fn fatal_state(&self) -> Option<LedgerFatal> {
        self.fatal.borrow().clone()
    }

    pub fn interrupt_unfinished_runs(&self, interrupted_at_ms: i64) -> Result<u64, LedgerError> {
        self.ensure_active()?;
        let changed = self
            .connection
            .borrow()
            .execute(
                "UPDATE runs
                 SET planned_stop=0,stop_reason='InterruptedAtCrash',stopped_at_ms=?1
                 WHERE stopped_at_ms IS NULL",
                [interrupted_at_ms],
            )
            .map_err(|error| self.mark_fatal(error))?;
        Ok(u64::try_from(changed).unwrap_or(u64::MAX))
    }

    pub fn create_run(&self, run: RunSpec) -> Result<LedgerMutationOutcome, LedgerError> {
        self.ensure_active()?;
        if run.run_id.is_empty()
            || run.config_hash.is_empty()
            || run.effective_model_label.is_empty()
        {
            return Err(LedgerError::Validation(
                "run id, config hash, and effective model label are required".into(),
            ));
        }
        let mut connection = self.connection.borrow_mut();
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|error| self.mark_fatal(error))?;
        let existing: Option<(String, String, String)> = transaction
            .query_row(
                "SELECT config_hash,stablecoin_usd_mode,effective_model_label FROM runs WHERE run_id=?1",
                [&run.run_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(|error| self.mark_fatal(error))?;
        if let Some((hash, stablecoin_usd_mode, effective_model_label)) = existing {
            return if hash == run.config_hash
                && stablecoin_usd_mode == run.stablecoin_usd_mode.as_str()
                && effective_model_label == run.effective_model_label
            {
                Ok(LedgerMutationOutcome::AlreadyCommitted)
            } else {
                Err(self.idempotency_fatal("run id reused with different config"))
            };
        }
        transaction
            .execute(
                "INSERT INTO runs(run_id,started_at_ms,initial_capital_usd,config_json,config_hash,
                 fee_version,latency_model_version,reference_model_version,stablecoin_usd_mode,
                 effective_model_label,planned_stop)
                 VALUES (?1,?2,'100000',?3,?4,?5,?6,?7,?8,?9,0)",
                params![
                    run.run_id,
                    run.started_at_ms,
                    run.config_json,
                    run.config_hash,
                    run.fee_version,
                    run.latency_model_version,
                    run.reference_model_version,
                    run.stablecoin_usd_mode.as_str(),
                    run.effective_model_label
                ],
            )
            .map_err(|error| self.mark_fatal(error))?;
        for (venue, equity) in [
            (Venue::HyperliquidXyz, Decimal::new(3_333_334, 2)),
            (Venue::LighterStandard, Decimal::new(3_333_333, 2)),
            (Venue::Grvt, Decimal::new(3_333_333, 2)),
        ] {
            insert_account_snapshot(
                &transaction,
                &format!("init:{}:{}", run.run_id, venue_code(venue)),
                &run.run_id,
                venue,
                run.started_at_ms,
                equity,
                Decimal::ZERO,
                equity,
            )
            .map_err(|error| self.mark_fatal(error))?;
        }
        transaction
            .commit()
            .map_err(|error| self.mark_fatal(error))?;
        Ok(LedgerMutationOutcome::Committed)
    }

    pub fn mark_run_stopped(
        &self,
        run_id: &str,
        planned: bool,
        reason: &str,
    ) -> Result<LedgerMutationOutcome, LedgerError> {
        self.mark_run_stopped_at(run_id, planned, reason, wall_now_ms())
    }

    pub fn mark_run_stopped_at(
        &self,
        run_id: &str,
        planned: bool,
        reason: &str,
        stopped_at_ms: i64,
    ) -> Result<LedgerMutationOutcome, LedgerError> {
        self.ensure_active()?;
        let connection = self.connection.borrow();
        let current: Option<(bool, Option<String>)> = connection
            .query_row(
                "SELECT planned_stop,stop_reason FROM runs WHERE run_id=?1",
                [run_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(Self::standalone_fatal)?;
        let Some((current_planned, current_reason)) = current else {
            return Err(LedgerError::NotFound(run_id.into()));
        };
        if current_planned == planned && current_reason.as_deref() == Some(reason) {
            return Ok(LedgerMutationOutcome::AlreadyCommitted);
        }
        if current_reason.is_some() {
            return Err(self.idempotency_fatal("run stop retried with different payload"));
        }
        let changed = connection
            .execute(
                "UPDATE runs SET planned_stop=?1,stop_reason=?2,stopped_at_ms=?3 WHERE run_id=?4",
                params![planned, reason, stopped_at_ms, run_id],
            )
            .map_err(Self::standalone_fatal)?;
        Ok(outcome(changed))
    }

    /// Persist the end timestamp without claiming that final evidence exists yet.
    pub fn begin_run_finalization(
        &self,
        run_id: &str,
    ) -> Result<LedgerMutationOutcome, LedgerError> {
        let current = self.run_finalization_state(run_id)?;
        if !current.planned
            && current.reason.as_deref() == Some("finalization-pending")
            && current.stopped_at_ms.is_some()
            && current.fatal_message.is_none()
        {
            return Ok(LedgerMutationOutcome::AlreadyCommitted);
        }
        if current.planned
            || current.reason.is_some()
            || current.stopped_at_ms.is_some()
            || current.fatal_message.is_some()
        {
            return Err(LedgerError::Validation(
                "run cannot enter the finalization-pending state".into(),
            ));
        }
        let connection = self.connection.borrow();
        let changed = connection
            .execute(
                "UPDATE runs
                 SET planned_stop=0,stop_reason='finalization-pending',stopped_at_ms=?1
                 WHERE run_id=?2 AND planned_stop=0 AND stop_reason IS NULL
                   AND stopped_at_ms IS NULL AND fatal_message IS NULL",
                params![wall_now_ms(), run_id],
            )
            .map_err(Self::standalone_fatal)?;
        if changed == 1 {
            Ok(LedgerMutationOutcome::Committed)
        } else {
            Err(LedgerError::Validation(
                "run state changed before finalization began".into(),
            ))
        }
    }

    pub fn mark_unstarted_run_finalization_failed(
        &self,
        run_id: &str,
        fatal_message: &str,
    ) -> Result<LedgerMutationOutcome, LedgerError> {
        if fatal_message.is_empty() {
            return Err(LedgerError::Validation(
                "finalization fatal message is required".into(),
            ));
        }
        let current = self.run_finalization_state(run_id)?;
        if current.planned
            || current.reason.is_some()
            || current.stopped_at_ms.is_some()
            || current.fatal_message.is_some()
        {
            return Err(LedgerError::Validation(
                "run is not an unstarted finalization".into(),
            ));
        }
        let connection = self.connection.borrow();
        let changed = connection.execute(
            "UPDATE runs SET planned_stop=0,stop_reason='finalization-fatal',stopped_at_ms=?1,fatal_message=?2
             WHERE run_id=?3 AND planned_stop=0 AND stop_reason IS NULL
               AND stopped_at_ms IS NULL AND fatal_message IS NULL",
            params![wall_now_ms(), fatal_message, run_id],
        ).map_err(Self::standalone_fatal)?;
        if changed == 1 {
            Ok(LedgerMutationOutcome::Committed)
        } else {
            Err(LedgerError::Validation(
                "run state changed before unstarted finalization failure".into(),
            ))
        }
    }

    /// Promote the exact pending stop before rendering reports that depend on
    /// the final stop payload. Later failures must use the guarded downgrade.
    pub fn complete_run_finalization(
        &self,
        run_id: &str,
        planned: bool,
        reason: &str,
    ) -> Result<LedgerMutationOutcome, LedgerError> {
        self.complete_run_finalization_with_fatal(run_id, planned, reason, None)
    }

    /// Promote a pending finalization while preserving the runtime failure that
    /// initiated it. The contextual fatal is durable evidence, not a ledger
    /// failure: report publication may still complete fail-closed.
    pub fn complete_run_finalization_with_fatal(
        &self,
        run_id: &str,
        planned: bool,
        reason: &str,
        fatal_message: Option<&str>,
    ) -> Result<LedgerMutationOutcome, LedgerError> {
        self.ensure_active()?;
        if reason.is_empty() || matches!(reason, "finalization-pending" | "finalization-fatal") {
            return Err(LedgerError::Validation(
                "final run stop reason is invalid".into(),
            ));
        }
        if fatal_message.is_some_and(str::is_empty) {
            return Err(LedgerError::Validation(
                "runtime fatal message cannot be empty".into(),
            ));
        }
        let current = self.run_finalization_state(run_id)?;
        if current.planned
            || current.reason.as_deref() != Some("finalization-pending")
            || current.stopped_at_ms.is_none()
            || current.fatal_message.is_some()
        {
            return Err(LedgerError::Validation(
                "run is not in the finalization-pending state".into(),
            ));
        }
        let connection = self.connection.borrow();
        let changed = connection
            .execute(
                "UPDATE runs SET planned_stop=?1,stop_reason=?2,fatal_message=?3
                 WHERE run_id=?4 AND planned_stop=0 AND stop_reason='finalization-pending'
                   AND stopped_at_ms IS NOT NULL AND fatal_message IS NULL",
                params![planned, reason, fatal_message, run_id],
            )
            .map_err(Self::standalone_fatal)?;
        if changed == 1 {
            Ok(LedgerMutationOutcome::Committed)
        } else {
            Err(LedgerError::Validation(
                "run finalization state changed before promotion".into(),
            ))
        }
    }

    /// One-way fail-closed transition for a process-observed finalization error.
    ///
    /// The caller supplies the exact state it observed (pending or promoted), so
    /// this recovery API cannot silently downgrade an unrelated stopped run.
    pub fn mark_run_finalization_failed(
        &self,
        run_id: &str,
        expected_planned: bool,
        expected_reason: &str,
        fatal_message: &str,
    ) -> Result<LedgerMutationOutcome, LedgerError> {
        if fatal_message.is_empty() {
            return Err(LedgerError::Validation(
                "finalization fatal message is required".into(),
            ));
        }
        let current = self.run_finalization_state(run_id)?;
        if !current.planned && current.reason.as_deref() == Some("finalization-fatal") {
            let finalization_suffix = format!("; finalization: {fatal_message}");
            if current.fatal_message.as_deref() == Some(fatal_message)
                || current
                    .fatal_message
                    .as_deref()
                    .is_some_and(|existing| existing.ends_with(&finalization_suffix))
            {
                return Ok(LedgerMutationOutcome::AlreadyCommitted);
            }
            return Err(LedgerError::Validation(
                "run is already in the finalization-fatal state".into(),
            ));
        }
        if current.stopped_at_ms.is_none()
            || current.planned != expected_planned
            || current.reason.as_deref() != Some(expected_reason)
        {
            return Err(LedgerError::Validation(
                "run finalization failure did not match the observed state".into(),
            ));
        }
        let prior_fatal = current.fatal_message.as_deref();
        let combined_fatal = prior_fatal.map_or_else(
            || fatal_message.to_owned(),
            |prior| format!("{prior}; finalization: {fatal_message}"),
        );
        let connection = self.connection.borrow();
        let changed = connection
            .execute(
                "UPDATE runs
                 SET planned_stop=0,stop_reason='finalization-fatal',fatal_message=?1
                 WHERE run_id=?2 AND planned_stop=?3 AND stop_reason=?4
                   AND stopped_at_ms IS NOT NULL AND fatal_message IS ?5",
                params![
                    combined_fatal,
                    run_id,
                    expected_planned,
                    expected_reason,
                    prior_fatal
                ],
            )
            .map_err(Self::standalone_fatal)?;
        if changed == 1 {
            Ok(LedgerMutationOutcome::Committed)
        } else {
            Err(LedgerError::Validation(
                "run finalization state changed before failure downgrade".into(),
            ))
        }
    }

    fn run_finalization_state(&self, run_id: &str) -> Result<RunFinalizationState, LedgerError> {
        self.connection
            .borrow()
            .query_row(
                "SELECT planned_stop,stop_reason,stopped_at_ms,fatal_message FROM runs WHERE run_id=?1",
                [run_id],
                |row| {
                    Ok(RunFinalizationState {
                        planned: row.get(0)?,
                        reason: row.get(1)?,
                        stopped_at_ms: row.get(2)?,
                        fatal_message: row.get(3)?,
                    })
                },
            )
            .optional()
            .map_err(Self::standalone_fatal)?
            .ok_or_else(|| LedgerError::NotFound(run_id.into()))
    }

    pub fn run_fatal_message(&self, run_id: &str) -> Result<Option<String>, LedgerError> {
        self.connection
            .borrow()
            .query_row(
                "SELECT fatal_message FROM runs WHERE run_id=?1",
                [run_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(Self::standalone_fatal)?
            .ok_or_else(|| LedgerError::NotFound(run_id.into()))
    }

    pub fn run_stop(&self, run_id: &str) -> Result<(bool, Option<String>), LedgerError> {
        self.connection
            .borrow()
            .query_row(
                "SELECT planned_stop,stop_reason FROM runs WHERE run_id=?1",
                [run_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(Self::standalone_fatal)
    }

    pub fn run_intervals(&self) -> Result<Vec<LedgerRunInterval>, LedgerError> {
        let connection = self.connection.borrow();
        let mut statement = connection
            .prepare(
                "SELECT run_id,started_at_ms,stopped_at_ms,initial_capital_usd,planned_stop,
                        stop_reason,stablecoin_usd_mode,effective_model_label
                 FROM runs ORDER BY started_at_ms,run_id",
            )
            .map_err(Self::standalone_fatal)?;
        let rows = statement
            .query_map([], |row| {
                let capital = row.get::<_, String>(3)?;
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, Option<i64>>(2)?,
                    capital,
                    row.get::<_, bool>(4)?,
                    row.get::<_, Option<String>>(5)?,
                    row.get::<_, String>(6)?,
                    row.get::<_, String>(7)?,
                ))
            })
            .map_err(Self::standalone_fatal)?;
        rows.map(|row| {
            let (
                run_id,
                started_at_ms,
                stopped_at_ms,
                capital,
                planned_stop,
                stop_reason,
                stablecoin_usd_mode,
                effective_model_label,
            ) = row.map_err(Self::standalone_fatal)?;
            Ok(LedgerRunInterval {
                run_id,
                started_at_ms,
                stopped_at_ms,
                initial_capital_usd: parse_decimal(&capital)?,
                planned_stop,
                stop_reason,
                stablecoin_usd_mode: serde_json::from_value(serde_json::Value::String(
                    stablecoin_usd_mode,
                ))
                .map_err(|error| {
                    LedgerError::Validation(format!("invalid stored stablecoin USD mode: {error}"))
                })?,
                effective_model_label,
            })
        })
        .collect()
    }
    pub fn calendar_snapshot(
        &self,
        run_id: &str,
        t0_ms: i64,
        t1_ms: i64,
    ) -> Result<LedgerCalendarSnapshot, LedgerError> {
        if t1_ms < t0_ms {
            return Err(LedgerError::Validation(
                "calendar interval end precedes start".into(),
            ));
        }
        let connection = self.connection.borrow();
        let run: Option<(String, bool, Option<String>)> = connection
            .query_row(
                "SELECT initial_capital_usd,planned_stop,stop_reason FROM runs WHERE run_id=?1",
                [run_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(Self::standalone_fatal)?;
        let Some((initial, planned, stop_reason)) = run else {
            return Err(LedgerError::NotFound(run_id.into()));
        };
        let initial_capital_usd = parse_decimal(&initial)?;
        let opening_value = boundary_trade_value_total(&connection, run_id, t0_ms)?;
        let ending_value = boundary_trade_value_total(&connection, run_id, t1_ms)?;
        let opening_equity_usd = opening_value.map(|value| initial_capital_usd + value);
        let ending_equity_usd = ending_value.map(|value| initial_capital_usd + value);
        let trade_close_attribution_usd = decimal_sum_connection_params(
            &connection,
            "SELECT realized_net_pnl_usd FROM paper_trades
             WHERE run_id=?1 AND realized_net_pnl_usd IS NOT NULL
               AND terminal_at_ms>=?2 AND terminal_at_ms<?3",
            params![run_id, t0_ms, t1_ms],
        )?;
        let total_fees_usd = decimal_sum_connection_params(
            &connection,
            "SELECT f.fee_usd FROM paper_fills f JOIN paper_trades t ON t.trade_id=f.trade_id
             WHERE t.run_id=?1 AND f.committed_at_ms>=?2 AND f.committed_at_ms<?3",
            params![run_id, t0_ms, t1_ms],
        )?;
        let funding_cash_flow_usd = decimal_sum_connection_params(
            &connection,
            "SELECT signed_amount_usd FROM paper_cash_events
             WHERE run_id=?1 AND committed_at_ms>=?2 AND committed_at_ms<?3",
            params![run_id, t0_ms, t1_ms],
        )?;
        let trade_count = connection
            .query_row(
                "SELECT COUNT(*) FROM paper_trades
                 WHERE run_id=?1 AND committed_at_ms>=?2 AND committed_at_ms<?3",
                params![run_id, t0_ms, t1_ms],
                |row| row.get(0),
            )
            .map_err(Self::standalone_fatal)?;
        let fill_count = connection
            .query_row(
                "SELECT COUNT(*) FROM paper_fills f JOIN paper_trades t ON t.trade_id=f.trade_id
                 WHERE t.run_id=?1 AND f.committed_at_ms>=?2 AND f.committed_at_ms<?3",
                params![run_id, t0_ms, t1_ms],
                |row| row.get(0),
            )
            .map_err(Self::standalone_fatal)?;
        let funding_unavailable_count = connection
            .query_row(
                "SELECT COUNT(*) FROM paper_cash_events
                 WHERE run_id=?1 AND committed_at_ms>=?2 AND committed_at_ms<?3
                   AND evidence_status!='verified'",
                params![run_id, t0_ms, t1_ms],
                |row| row.get(0),
            )
            .map_err(Self::standalone_fatal)?;
        Ok(LedgerCalendarSnapshot {
            run_id: run_id.into(),
            initial_capital_usd,
            opening_equity_usd,
            ending_equity_usd,
            trade_close_attribution_usd,
            total_fees_usd,
            funding_cash_flow_usd,
            trade_count,
            fill_count,
            funding_unavailable_count,
            planned_duration: planned && stop_reason.as_deref() == Some("duration"),
        })
    }
}
