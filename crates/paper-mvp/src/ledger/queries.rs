//! Reads, counters, report snapshot, and fatal/schema plumbing.
//! Extracted verbatim from the former monolithic ledger.rs (T18).

use super::*;

struct StoredEntryTrade {
    trade_id: String,
    run_id: String,
    episode_id: String,
    ticker: i64,
    direction: i64,
    quantity: String,
    decision_risk_notional_usd: String,
    frozen_reference_bps: String,
    left_venue: i64,
    right_venue: i64,
    left_reserve_usd: String,
    right_reserve_usd: String,
    committed_at_ms: i64,
}

struct StoredOpenIntent {
    intent_id: String,
    leg_id: String,
    venue: i64,
    side: i64,
    quantity: String,
    t0_monotonic_ns: String,
    deadline_monotonic_ns: String,
    configured_latency_ms: String,
}

struct StoredDecisionLeg {
    intent_id: String,
    decision_id: String,
    trade_id: String,
    venue: i64,
    side: i64,
    limit_price_native: String,
    payload_json: String,
}

struct StoredExecutionAttemptRow {
    attempt_id: String,
    intent_id: String,
    trade_id: String,
    venue: i64,
    kind: i64,
    outcome: String,
    payload_json: String,
}

struct StoredFillEvidenceRow {
    fill_id: String,
    intent_id: String,
    trade_id: String,
    venue: i64,
    side: i64,
    kind: i64,
    quantity: String,
    vwap_usd: String,
    notional_usd: String,
    fx_pair: i64,
    fx_version: Option<String>,
    fx_rate_usd_per_quote: String,
    fx_evidence_mode: String,
    fx_evidence_json: String,
    signed_cash_flow_usd: String,
    fee_usd: String,
    committed_at_ms: i64,
    book_generation: String,
    book_version: String,
}

#[derive(Clone, Copy)]
enum EntryIntegrityScope<'a> {
    All,
    RunInterval {
        run_id: &'a str,
        t0_ms: i64,
        t1_ms: i64,
    },
}

impl PaperLedger {
    pub fn execution_breakdown(&self) -> Result<LedgerExecutionBreakdown, LedgerError> {
        let connection = self.connection.borrow();
        let config_jsons = {
            let mut statement = connection
                .prepare("SELECT config_json FROM runs ORDER BY started_at_ms,run_id")
                .map_err(Self::standalone_fatal)?;
            let rows = statement
                .query_map([], |row| row.get::<_, String>(0))
                .map_err(Self::standalone_fatal)?;
            rows.collect::<Result<Vec<_>, _>>()
                .map_err(Self::standalone_fatal)?
        };
        let (reference_mode, venue_latency_ms) = if config_jsons.len() == 1 {
            report_config(&config_jsons[0])?
        } else {
            (None, VenueLatencyMs::default())
        };
        let opportunity_count = connection
            .query_row("SELECT COUNT(*) FROM opportunity_episodes", [], |row| {
                row.get(0)
            })
            .map_err(Self::standalone_fatal)?;
        let entry_decision_count = connection
            .query_row("SELECT COUNT(*) FROM paper_entry_decisions", [], |row| {
                row.get(0)
            })
            .map_err(Self::standalone_fatal)?;
        let entry_integrity =
            entry_evidence_integrity_connection(&connection, EntryIntegrityScope::All)?;
        let entry_fill_count = connection
            .query_row(
                "SELECT COUNT(*) FROM paper_fills WHERE kind=?1",
                [intent_kind_code(IntentKind::Open)],
                |row| row.get(0),
            )
            .map_err(Self::standalone_fatal)?;
        let recovery_fill_count = connection
            .query_row(
                "SELECT COUNT(*) FROM paper_fills WHERE kind=?1",
                [intent_kind_code(IntentKind::Recovery)],
                |row| row.get(0),
            )
            .map_err(Self::standalone_fatal)?;
        let normal_exit_fill_count = connection
            .query_row(
                "SELECT COUNT(*) FROM paper_fills WHERE kind=?1",
                [intent_kind_code(IntentKind::Close)],
                |row| row.get(0),
            )
            .map_err(Self::standalone_fatal)?;
        let attempt_outcome_count = |outcome: &str, legacy_reason: &str| {
            connection
                .query_row(
                    "SELECT
                       (SELECT COUNT(*) FROM paper_execution_attempts WHERE outcome=?1)
                       +
                       (SELECT COUNT(*) FROM paper_intents i
                        WHERE i.failure_reason=?2
                          AND NOT EXISTS(
                              SELECT 1 FROM paper_execution_attempts a WHERE a.intent_id=i.intent_id
                          ))",
                    params![outcome, legacy_reason],
                    |row| row.get(0),
                )
                .map_err(Self::standalone_fatal)
        };
        let recovery_fees_usd = decimal_sum_connection_params(
            &connection,
            "SELECT fee_usd FROM paper_fills WHERE kind=?1",
            [intent_kind_code(IntentKind::Recovery)],
        )?;
        let normal_exit_fees_usd = decimal_sum_connection_params(
            &connection,
            "SELECT fee_usd FROM paper_fills WHERE kind=?1",
            [intent_kind_code(IntentKind::Close)],
        )?;

        Ok(LedgerExecutionBreakdown {
            reference_mode,
            venue_latency_ms,
            opportunity_count,
            entry_decision_count,
            entry_decision_leg_count: entry_integrity.leg_count,
            entry_evidence_integrity_ok: entry_integrity.ok,
            entry_fill_count,
            limit_fok_rejected_count: attempt_outcome_count(
                "LimitFokRejected",
                "LimitFokRejected",
            )?,
            market_fok_rejected_count: attempt_outcome_count("MarketFokRejected", "FokRejected")?,
            book_unavailable_count: connection
                .query_row(
                    "SELECT COUNT(*) FROM paper_execution_attempts WHERE outcome='BookUnavailable'",
                    [],
                    |row| row.get(0),
                )
                .map_err(Self::standalone_fatal)?,
            ws_continuity_unavailable_count: attempt_outcome_count(
                "ContinuityUnavailable",
                "WsContinuityUnavailable",
            )?,
            fx_unavailable_count: attempt_outcome_count("FxUnavailable", "FxUnavailable")?,
            recovery_fill_count,
            recovery_fees_usd,
            recovery_pnl_usd: terminal_pnl_for_status(&connection, "FlatRecovered")?,
            normal_exit_fill_count,
            normal_exit_fees_usd,
            normal_exit_pnl_usd: terminal_pnl_for_status(&connection, "Flat")?,
        })
    }

    /// Attributes execution metrics to a half-open wall-clock interval. Intent
    /// failures use their persisted action-resolution time.
    pub fn execution_breakdown_for_interval(
        &self,
        run_id: &str,
        t0_ms: i64,
        t1_ms: i64,
    ) -> Result<LedgerExecutionBreakdown, LedgerError> {
        if t1_ms < t0_ms {
            return Err(LedgerError::Validation(
                "execution interval end precedes start".into(),
            ));
        }
        let connection = self.connection.borrow();
        let config_json: Option<String> = connection
            .query_row(
                "SELECT config_json FROM runs WHERE run_id=?1",
                [run_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(Self::standalone_fatal)?;
        let Some(config_json) = config_json else {
            return Err(LedgerError::NotFound(run_id.into()));
        };
        let (reference_mode, venue_latency_ms) = report_config(&config_json)?;
        let count = |sql: &str| -> Result<u64, LedgerError> {
            connection
                .query_row(sql, params![run_id, t0_ms, t1_ms], |row| row.get(0))
                .map_err(Self::standalone_fatal)
        };
        let count_fills = |kind: IntentKind| -> Result<u64, LedgerError> {
            connection
                .query_row(
                    "SELECT COUNT(*) FROM paper_fills f
                     JOIN paper_trades t ON t.trade_id=f.trade_id
                     WHERE t.run_id=?1 AND f.committed_at_ms>=?2 AND f.committed_at_ms<?3
                       AND f.kind=?4",
                    params![run_id, t0_ms, t1_ms, intent_kind_code(kind)],
                    |row| row.get(0),
                )
                .map_err(Self::standalone_fatal)
        };
        let attempt_outcome_count =
            |outcome: &str, legacy_reason: &str| -> Result<u64, LedgerError> {
                connection
                    .query_row(
                        "SELECT
                       (SELECT COUNT(*) FROM paper_execution_attempts a
                        JOIN paper_intents i ON i.intent_id=a.intent_id
                        JOIN paper_trades t ON t.trade_id=i.trade_id
                        WHERE t.run_id=?1 AND i.resolved_at_ms>=?2 AND i.resolved_at_ms<?3
                          AND a.outcome=?4)
                       +
                       (SELECT COUNT(*) FROM paper_intents i
                        JOIN paper_trades t ON t.trade_id=i.trade_id
                        WHERE t.run_id=?1 AND i.resolved_at_ms>=?2 AND i.resolved_at_ms<?3
                          AND i.failure_reason=?5
                          AND NOT EXISTS(
                              SELECT 1 FROM paper_execution_attempts a WHERE a.intent_id=i.intent_id
                          ))",
                        params![run_id, t0_ms, t1_ms, outcome, legacy_reason],
                        |row| row.get(0),
                    )
                    .map_err(Self::standalone_fatal)
            };
        let opportunity_count = count(
            "SELECT COUNT(*) FROM opportunity_episodes
             WHERE run_id=?1 AND started_at_ms>=?2 AND started_at_ms<?3",
        )?;
        let entry_decision_count = count(
            "SELECT COUNT(*) FROM paper_entry_decisions d
             JOIN paper_trades t ON t.trade_id=d.trade_id
             WHERE t.run_id=?1 AND t.committed_at_ms>=?2 AND t.committed_at_ms<?3",
        )?;
        let entry_decision_leg_count = count(
            "SELECT COUNT(*) FROM paper_entry_decision_legs l
             JOIN paper_trades t ON t.trade_id=l.trade_id
             WHERE t.run_id=?1 AND t.committed_at_ms>=?2 AND t.committed_at_ms<?3",
        )?;
        let entry_integrity = entry_evidence_integrity_connection(
            &connection,
            EntryIntegrityScope::RunInterval {
                run_id,
                t0_ms,
                t1_ms,
            },
        )?;
        let recovery_fees_usd = decimal_sum_connection_params(
            &connection,
            "SELECT f.fee_usd FROM paper_fills f
             JOIN paper_trades t ON t.trade_id=f.trade_id
             WHERE t.run_id=?1 AND f.committed_at_ms>=?2 AND f.committed_at_ms<?3
               AND f.kind=?4",
            params![run_id, t0_ms, t1_ms, intent_kind_code(IntentKind::Recovery)],
        )?;
        let normal_exit_fees_usd = decimal_sum_connection_params(
            &connection,
            "SELECT f.fee_usd FROM paper_fills f
             JOIN paper_trades t ON t.trade_id=f.trade_id
             WHERE t.run_id=?1 AND f.committed_at_ms>=?2 AND f.committed_at_ms<?3
               AND f.kind=?4",
            params![run_id, t0_ms, t1_ms, intent_kind_code(IntentKind::Close)],
        )?;

        Ok(LedgerExecutionBreakdown {
            reference_mode,
            venue_latency_ms,
            opportunity_count,
            entry_decision_count,
            entry_decision_leg_count,
            entry_evidence_integrity_ok: entry_integrity.ok
                && entry_decision_leg_count == entry_decision_count.saturating_mul(2),
            entry_fill_count: count_fills(IntentKind::Open)?,
            limit_fok_rejected_count: attempt_outcome_count(
                "LimitFokRejected",
                "LimitFokRejected",
            )?,
            market_fok_rejected_count: attempt_outcome_count("MarketFokRejected", "FokRejected")?,
            book_unavailable_count: connection
                .query_row(
                    "SELECT COUNT(*) FROM paper_execution_attempts a
                     JOIN paper_intents i ON i.intent_id=a.intent_id
                     JOIN paper_trades t ON t.trade_id=i.trade_id
                     WHERE t.run_id=?1 AND i.resolved_at_ms>=?2 AND i.resolved_at_ms<?3
                       AND a.outcome='BookUnavailable'",
                    params![run_id, t0_ms, t1_ms],
                    |row| row.get(0),
                )
                .map_err(Self::standalone_fatal)?,
            ws_continuity_unavailable_count: attempt_outcome_count(
                "ContinuityUnavailable",
                "WsContinuityUnavailable",
            )?,
            fx_unavailable_count: attempt_outcome_count("FxUnavailable", "FxUnavailable")?,
            recovery_fill_count: count_fills(IntentKind::Recovery)?,
            recovery_fees_usd,
            recovery_pnl_usd: terminal_pnl_for_status_interval(
                &connection,
                run_id,
                "FlatRecovered",
                t0_ms,
                t1_ms,
            )?,
            normal_exit_fill_count: count_fills(IntentKind::Close)?,
            normal_exit_fees_usd,
            normal_exit_pnl_usd: terminal_pnl_for_status_interval(
                &connection,
                run_id,
                "Flat",
                t0_ms,
                t1_ms,
            )?,
        })
    }

    pub fn entry_decision(
        &self,
        trade_id: &str,
    ) -> Result<Option<EntryDecisionEvidence>, LedgerError> {
        let payload: Option<String> = self
            .connection
            .borrow()
            .query_row(
                "SELECT payload_json FROM paper_entry_decisions WHERE trade_id=?1",
                [trade_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(Self::standalone_fatal)?;
        payload
            .map(|payload| {
                serde_json::from_str(&payload).map_err(|error| {
                    LedgerError::Validation(format!("invalid stored entry decision JSON: {error}"))
                })
            })
            .transpose()
    }

    pub fn entry_decision_count(&self) -> Result<u64, LedgerError> {
        self.count("paper_entry_decisions")
    }

    pub fn entry_decision_leg_count(&self) -> Result<u64, LedgerError> {
        self.count("paper_entry_decision_legs")
    }

    pub fn entry_evidence_integrity(&self) -> Result<EntryEvidenceIntegrity, LedgerError> {
        entry_evidence_integrity_connection(&self.connection.borrow(), EntryIntegrityScope::All)
    }

    pub fn fill_count_for_trade(&self, trade_id: &str) -> Result<u64, LedgerError> {
        self.connection
            .borrow()
            .query_row(
                "SELECT COUNT(*) FROM paper_fills WHERE trade_id=?1",
                [trade_id],
                |row| row.get(0),
            )
            .map_err(Self::standalone_fatal)
    }

    pub fn valuation_count(&self) -> Result<u64, LedgerError> {
        self.count("valuation_snapshots")
    }
    pub fn latest_fill_committed_at_ms(&self, trade_id: &str) -> Result<Option<i64>, LedgerError> {
        self.connection
            .borrow()
            .query_row(
                "SELECT MAX(committed_at_ms) FROM paper_fills WHERE trade_id=?1",
                [trade_id],
                |row| row.get(0),
            )
            .map_err(Self::standalone_fatal)
    }
    pub fn fill_count(&self) -> Result<u64, LedgerError> {
        self.count("paper_fills")
    }

    pub fn execution_attempt_count(&self) -> Result<u64, LedgerError> {
        self.count("paper_execution_attempts")
    }

    pub fn execution_attempt(
        &self,
        attempt_id: &str,
    ) -> Result<Option<ExecutionAttemptEvidence>, LedgerError> {
        let stored: Option<(String, String, i64, i64, String, String)> = self
            .connection
            .borrow()
            .query_row(
                "SELECT intent_id,trade_id,venue,kind,outcome,payload_json
                 FROM paper_execution_attempts WHERE attempt_id=?1",
                [attempt_id],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                    ))
                },
            )
            .optional()
            .map_err(Self::standalone_fatal)?;
        let Some((intent_id, trade_id, venue, kind, outcome, payload_json)) = stored else {
            return Ok(None);
        };
        let evidence: ExecutionAttemptEvidence =
            serde_json::from_str(&payload_json).map_err(|error| {
                LedgerError::Validation(format!("invalid stored execution attempt JSON: {error}"))
            })?;
        if evidence.attempt_id != attempt_id
            || evidence.intent_id != intent_id
            || evidence.trade_id != trade_id
            || venue_code(evidence.venue) != venue
            || intent_kind_code(evidence.kind) != kind
            || execution_attempt_outcome_str(evidence.outcome) != outcome
        {
            return Err(LedgerError::Validation(
                "execution attempt columns disagree with payload".into(),
            ));
        }
        Ok(Some(evidence))
    }

    pub fn fill_fx_evidence(
        &self,
        fill_id: &str,
    ) -> Result<Option<FxValuationEvidence>, LedgerError> {
        let json: Option<String> = self
            .connection
            .borrow()
            .query_row(
                "SELECT fx_evidence_json FROM paper_fills WHERE fill_id=?1",
                [fill_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(Self::standalone_fatal)?;
        json.map(|json| {
            serde_json::from_str(&json).map_err(|error| {
                LedgerError::Validation(format!("invalid stored fill FX evidence: {error}"))
            })
        })
        .transpose()
    }
    pub fn trade_count(&self) -> Result<u64, LedgerError> {
        self.count("paper_trades")
    }
    pub fn intent_count(&self) -> Result<u64, LedgerError> {
        self.count("paper_intents")
    }
    pub fn cash_event_count(&self) -> Result<u64, LedgerError> {
        self.count("paper_cash_events")
    }

    pub fn active_mutex_count(&self) -> Result<u64, LedgerError> {
        self.connection
            .borrow()
            .query_row(
                "SELECT COUNT(*) FROM paper_mutexes WHERE released_at_ms IS NULL",
                [],
                |row| row.get(0),
            )
            .map_err(Self::standalone_fatal)
    }

    pub fn report_snapshot(&self) -> Result<LedgerReportSnapshot, LedgerError> {
        let connection = self.connection.borrow();
        let mut run_statement = connection
            .prepare("SELECT run_id,initial_capital_usd,planned_stop,stop_reason FROM runs ORDER BY started_at_ms,run_id")
            .map_err(Self::standalone_fatal)?;
        let run_rows = run_statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, bool>(2)?,
                    row.get::<_, Option<String>>(3)?,
                ))
            })
            .map_err(Self::standalone_fatal)?;
        let mut run_ids = Vec::new();
        let mut initial = Decimal::ZERO;
        let mut all_runs_planned_duration = true;
        for row in run_rows {
            let (run_id, capital, planned, reason) = row.map_err(Self::standalone_fatal)?;
            run_ids.push(run_id);
            initial += parse_decimal(&capital)?;
            all_runs_planned_duration &= planned && reason.as_deref() == Some("duration");
        }
        all_runs_planned_duration &= !run_ids.is_empty();

        let mut latest_valuations: BTreeMap<String, Option<Decimal>> = BTreeMap::new();
        let mut valuation_statement = connection
            .prepare(
                "SELECT t.trade_id,v.value_usd
                 FROM paper_trades t
                 LEFT JOIN valuation_snapshots v ON v.rowid=(
                   SELECT MAX(v2.rowid) FROM valuation_snapshots v2
                   WHERE v2.trade_id=t.trade_id AND v2.boundary_time_ms=t.terminal_at_ms)
                 WHERE t.status='OpenAtRunEnd' ORDER BY t.trade_id",
            )
            .map_err(Self::standalone_fatal)?;
        let valuation_rows = valuation_statement
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?))
            })
            .map_err(Self::standalone_fatal)?;
        for row in valuation_rows {
            let (trade_id, value) = row.map_err(Self::standalone_fatal)?;
            latest_valuations.insert(trade_id, value.as_deref().map(parse_decimal).transpose()?);
        }

        let mut trade_statement = connection
            .prepare(
                "SELECT trade_id,status,realized_net_pnl_usd FROM paper_trades ORDER BY trade_id",
            )
            .map_err(Self::standalone_fatal)?;
        let trade_rows = trade_statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            })
            .map_err(Self::standalone_fatal)?;
        let mut closed = Decimal::ZERO;
        let mut open = Decimal::ZERO;
        let mut open_available = true;
        let mut unresolved_trade_count = 0_u64;
        for row in trade_rows {
            let (trade_id, status, realized) = row.map_err(Self::standalone_fatal)?;
            if let Some(realized) = realized {
                closed += parse_decimal(&realized)?;
            } else if status == "Rejected" {
                continue;
            } else if status == "OpenAtRunEnd" {
                match latest_valuations.get(&trade_id).copied().flatten() {
                    Some(value) => open += value,
                    None => open_available = false,
                }
            } else {
                unresolved_trade_count = unresolved_trade_count.saturating_add(1);
                open_available = false;
            }
        }
        drop(trade_statement);
        let run_count = u64::try_from(run_ids.len()).unwrap_or(u64::MAX);
        let pending_intent_count = connection
            .query_row(
                "SELECT COUNT(*) FROM paper_intents WHERE status='Pending'",
                [],
                |row| row.get(0),
            )
            .map_err(Self::standalone_fatal)?;
        let active_mutex_count = connection
            .query_row(
                "SELECT COUNT(*) FROM paper_mutexes WHERE released_at_ms IS NULL",
                [],
                |row| row.get(0),
            )
            .map_err(Self::standalone_fatal)?;
        let funding_unavailable_count = connection
            .query_row(
                "SELECT COUNT(*) FROM paper_cash_events WHERE evidence_status!='verified'",
                [],
                |row| row.get(0),
            )
            .map_err(Self::standalone_fatal)?;
        let total_fees_usd =
            decimal_sum_connection(&connection, "SELECT fee_usd FROM paper_fills")?;
        let funding_cash_flow_usd = decimal_sum_connection(
            &connection,
            "SELECT signed_amount_usd FROM paper_cash_events",
        )?;
        let terminal_fill_cash = decimal_sum_connection(
            &connection,
            "SELECT f.signed_cash_flow_usd FROM paper_fills f
             JOIN paper_trades t ON t.trade_id=f.trade_id
             WHERE t.terminal_at_ms IS NOT NULL AND t.status!='OpenAtRunEnd'",
        )?;
        let actual_account_equity = decimal_sum_connection(
            &connection,
            "SELECT a.equity_usd FROM account_snapshots a
             WHERE a.rowid=(SELECT MAX(a2.rowid) FROM account_snapshots a2
                            WHERE a2.run_id=a.run_id AND a2.venue=a.venue)",
        )?;
        let account_cash_equation_ok = actual_account_equity
            == initial - total_fees_usd + funding_cash_flow_usd + terminal_fill_cash;
        let trade_count = connection
            .query_row("SELECT COUNT(*) FROM paper_trades", [], |row| row.get(0))
            .map_err(Self::standalone_fatal)?;
        let fill_count = connection
            .query_row("SELECT COUNT(*) FROM paper_fills", [], |row| row.get(0))
            .map_err(Self::standalone_fatal)?;
        drop(valuation_statement);
        drop(run_statement);
        drop(connection);
        Ok(LedgerReportSnapshot {
            run_ids,
            initial_capital_usd: initial,
            closed_realized_pnl_usd: closed,
            open_liquidation_pnl_usd: open_available.then_some(open),
            total_fees_usd,
            funding_cash_flow_usd,
            run_count,
            all_runs_planned_duration,
            trade_count,
            fill_count,
            ledger_fatal: self.is_fatal(),
            account_cash_equation_ok,
            pending_intent_count,
            active_mutex_count,
            funding_unavailable_count,
            unresolved_trade_count,
        })
    }

    pub fn total_fees(&self) -> Result<Decimal, LedgerError> {
        self.decimal_sum("SELECT fee_usd FROM paper_fills")
    }

    pub fn total_cash_events(&self) -> Result<Decimal, LedgerError> {
        self.decimal_sum("SELECT signed_amount_usd FROM paper_cash_events")
    }

    pub fn account_equity(&self, run_id: &str, venue: Venue) -> Result<Decimal, LedgerError> {
        Ok(account_state(&self.connection.borrow(), run_id, venue)?.equity)
    }

    pub fn total_reserved(&self, run_id: &str) -> Result<Decimal, LedgerError> {
        let connection = self.connection.borrow();
        Venue::ALL
            .into_iter()
            .try_fold(Decimal::ZERO, |total, venue| {
                Ok(total + account_state(&connection, run_id, venue)?.reserved)
            })
    }

    pub fn logical_tables(&self) -> Result<Vec<String>, LedgerError> {
        let connection = self.connection.borrow();
        let mut statement = connection.prepare(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
        ).map_err(Self::standalone_fatal)?;
        let rows = statement
            .query_map([], |row| row.get(0))
            .map_err(Self::standalone_fatal)?;
        rows.collect::<Result<Vec<_>, _>>()
            .map_err(Self::standalone_fatal)
    }

    pub fn total_row_count(&self) -> Result<u64, LedgerError> {
        self.logical_tables()?
            .into_iter()
            .try_fold(0_u64, |total, table| {
                self.count(&table).map(|rows| total.saturating_add(rows))
            })
    }

    pub(super) fn count(&self, table: &str) -> Result<u64, LedgerError> {
        let sql = format!("SELECT COUNT(*) FROM {table}");
        self.connection
            .borrow()
            .query_row(&sql, [], |row| row.get(0))
            .map_err(Self::standalone_fatal)
    }

    pub(super) fn decimal_sum(&self, sql: &str) -> Result<Decimal, LedgerError> {
        let connection = self.connection.borrow();
        decimal_sum_connection(&connection, sql)
    }

    pub(super) fn ensure_active(&self) -> Result<(), LedgerError> {
        self.fatal
            .borrow()
            .clone()
            .map_or(Ok(()), |fatal| Err(LedgerError::Fatal(fatal)))
    }

    pub(super) fn mark_fatal(&self, error: rusqlite::Error) -> LedgerError {
        self.idempotency_fatal(&error.to_string())
    }

    pub(super) fn idempotency_fatal(&self, message: &str) -> LedgerError {
        let mut fatal = self.fatal.borrow_mut();
        let value = fatal
            .get_or_insert_with(|| LedgerFatal {
                message: message.to_owned(),
            })
            .clone();
        LedgerError::Fatal(value)
    }

    pub(super) fn standalone_fatal(error: rusqlite::Error) -> LedgerError {
        LedgerError::Fatal(LedgerFatal {
            message: error.to_string(),
        })
    }

    pub(super) fn initialize_schema(&self) -> Result<(), LedgerError> {
        let mut connection = self.connection.borrow_mut();
        connection
            .execute_batch(SCHEMA)
            .map_err(|error| self.mark_fatal(error))?;
        migrate_runs_provenance(&mut connection)?;
        migrate_paper_fills(&mut connection)?;
        let has_resolved_at_ms = {
            let mut statement = connection
                .prepare("PRAGMA table_info(paper_intents)")
                .map_err(|error| self.mark_fatal(error))?;
            let columns = statement
                .query_map([], |row| row.get::<_, String>(1))
                .map_err(|error| self.mark_fatal(error))?;
            columns
                .collect::<Result<Vec<_>, _>>()
                .map_err(|error| self.mark_fatal(error))?
                .iter()
                .any(|column| column == "resolved_at_ms")
        };
        if !has_resolved_at_ms {
            connection
                .execute(
                    "ALTER TABLE paper_intents ADD COLUMN resolved_at_ms INTEGER",
                    [],
                )
                .map_err(|error| self.mark_fatal(error))?;
        }
        Ok(())
    }
}

fn table_columns(connection: &Connection, table: &str) -> Result<Vec<String>, LedgerError> {
    let mut statement = connection
        .prepare(&format!("PRAGMA table_info({table})"))
        .map_err(PaperLedger::standalone_fatal)?;
    let columns = statement
        .query_map([], |row| row.get::<_, String>(1))
        .map_err(PaperLedger::standalone_fatal)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(PaperLedger::standalone_fatal)?;
    Ok(columns)
}

fn migrate_runs_provenance(connection: &mut Connection) -> Result<(), LedgerError> {
    let columns = table_columns(connection, "runs")?;
    let added_mode = !columns.iter().any(|column| column == "stablecoin_usd_mode");
    let added_label = !columns
        .iter()
        .any(|column| column == "effective_model_label");
    let transaction = connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(PaperLedger::standalone_fatal)?;
    if added_mode {
        transaction
            .execute(
                "ALTER TABLE runs ADD COLUMN stablecoin_usd_mode TEXT NOT NULL DEFAULT 'public_fx'",
                [],
            )
            .map_err(PaperLedger::standalone_fatal)?;
    }
    if added_label {
        transaction
            .execute(
                "ALTER TABLE runs ADD COLUMN effective_model_label TEXT NOT NULL DEFAULT ''",
                [],
            )
            .map_err(PaperLedger::standalone_fatal)?;
    }

    let rows = {
        let mut statement = transaction
            .prepare(
                "SELECT run_id,config_json,stablecoin_usd_mode,effective_model_label
                 FROM runs ORDER BY run_id",
            )
            .map_err(PaperLedger::standalone_fatal)?;
        let rows = statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                ))
            })
            .map_err(PaperLedger::standalone_fatal)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(PaperLedger::standalone_fatal)?;
        rows
    };
    for (run_id, config_json, stored_mode, stored_label) in rows {
        let stored_mode_valid = stablecoin_mode_from_str(&stored_mode).is_ok();
        let stored_label_valid = stored_mode_valid
            && stored_label
                .strip_suffix(&format!("+stablecoin:{stored_mode}"))
                .is_some_and(|model_version| !model_version.trim().is_empty());
        if stored_mode_valid && stored_label_valid {
            continue;
        }

        let config: serde_json::Value = serde_json::from_str(&config_json).map_err(|error| {
            LedgerError::Validation(format!(
                "invalid historical run config JSON for {run_id}: {error}"
            ))
        })?;
        let model_version = config
            .get("model_version")
            .and_then(serde_json::Value::as_str)
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| {
                LedgerError::Validation(format!(
                    "historical run {run_id} has no model_version provenance"
                ))
            })?;
        let mode = match config.get("stablecoin_usd_mode") {
            None => StablecoinUsdMode::PublicFx,
            Some(value) => {
                serde_json::from_value::<StablecoinUsdMode>(value.clone()).map_err(|error| {
                    LedgerError::Validation(format!(
                        "run {run_id} config has invalid stablecoin USD mode: {error}"
                    ))
                })?
            }
        };
        let effective_model_label = format!("{}+stablecoin:{}", model_version, mode.as_str());
        if stored_mode != mode.as_str() || stored_label != effective_model_label {
            transaction
                .execute(
                    "UPDATE runs SET stablecoin_usd_mode=?1,effective_model_label=?2 WHERE run_id=?3",
                    params![mode.as_str(), effective_model_label, run_id],
                )
                .map_err(PaperLedger::standalone_fatal)?;
        }
    }
    transaction.commit().map_err(PaperLedger::standalone_fatal)
}

struct LegacyFillRow {
    fill_id: String,
    intent_id: String,
    trade_id: String,
    venue: i64,
    side: i64,
    kind: i64,
    quantity: String,
    vwap_usd: String,
    notional_usd: String,
    fx_pair: i64,
    fx_version: String,
    fx_rate_usd_per_quote: String,
    signed_cash_flow_usd: String,
    fee_usd: String,
    committed_at_ms: i64,
    book_generation: String,
    book_version: String,
}

fn migrate_paper_fills(connection: &mut Connection) -> Result<(), LedgerError> {
    if table_columns(connection, "paper_fills")?
        .iter()
        .any(|column| column == "fx_evidence_json")
    {
        return Ok(());
    }
    connection
        .pragma_update(None, "foreign_keys", "OFF")
        .map_err(PaperLedger::standalone_fatal)?;
    let migration = (|| -> Result<(), LedgerError> {
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(PaperLedger::standalone_fatal)?;
        transaction
            .execute(PAPER_FILLS_V2_SCHEMA, [])
            .map_err(PaperLedger::standalone_fatal)?;
        let rows = {
            let mut statement = transaction
                .prepare(
                    "SELECT fill_id,intent_id,trade_id,venue,side,kind,quantity,vwap_usd,
                            notional_usd,fx_pair,fx_version,fx_rate_usd_per_quote,
                            signed_cash_flow_usd,fee_usd,committed_at_ms,book_generation,
                            book_version FROM paper_fills ORDER BY fill_id",
                )
                .map_err(PaperLedger::standalone_fatal)?;
            let rows = statement
                .query_map([], |row| {
                    Ok(LegacyFillRow {
                        fill_id: row.get(0)?,
                        intent_id: row.get(1)?,
                        trade_id: row.get(2)?,
                        venue: row.get(3)?,
                        side: row.get(4)?,
                        kind: row.get(5)?,
                        quantity: row.get(6)?,
                        vwap_usd: row.get(7)?,
                        notional_usd: row.get(8)?,
                        fx_pair: row.get(9)?,
                        fx_version: row.get(10)?,
                        fx_rate_usd_per_quote: row.get(11)?,
                        signed_cash_flow_usd: row.get(12)?,
                        fee_usd: row.get(13)?,
                        committed_at_ms: row.get(14)?,
                        book_generation: row.get(15)?,
                        book_version: row.get(16)?,
                    })
                })
                .map_err(PaperLedger::standalone_fatal)?
                .collect::<Result<Vec<_>, _>>()
                .map_err(PaperLedger::standalone_fatal)?;
            rows
        };
        let old_count = rows.len();
        for row in rows {
            let version = parse_stored_u64(&row.fx_version)?;
            if version == 0 {
                return Err(LedgerError::Validation(format!(
                    "legacy fill {} has zero public FX version",
                    row.fill_id
                )));
            }
            let rate = parse_decimal(&row.fx_rate_usd_per_quote)?;
            let evidence = FxValuationEvidence::Public {
                pair: fx_pair_from_code(row.fx_pair)?,
                version: StateVersion(version),
                source_time: None,
                source_utc_ns: None,
                admission_time: MonotonicNs::ZERO,
                bid_usd_per_quote: rate,
                ask_usd_per_quote: rate,
                selected_rate_usd_per_quote: rate,
            };
            let evidence_json = serde_json::to_string(&evidence).map_err(|error| {
                LedgerError::Validation(format!(
                    "legacy fill {} FX evidence cannot be serialized: {error}",
                    row.fill_id
                ))
            })?;
            transaction
                .execute(
                    "INSERT INTO paper_fills_v2(fill_id,intent_id,trade_id,venue,side,kind,
                     quantity,vwap_usd,notional_usd,fx_pair,fx_version,fx_rate_usd_per_quote,
                     fx_evidence_mode,fx_evidence_json,signed_cash_flow_usd,fee_usd,
                     committed_at_ms,book_generation,book_version)
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,'public_fx',?13,?14,?15,?16,?17,?18)",
                    params![
                        row.fill_id,
                        row.intent_id,
                        row.trade_id,
                        row.venue,
                        row.side,
                        row.kind,
                        row.quantity,
                        row.vwap_usd,
                        row.notional_usd,
                        row.fx_pair,
                        row.fx_version,
                        row.fx_rate_usd_per_quote,
                        evidence_json,
                        row.signed_cash_flow_usd,
                        row.fee_usd,
                        row.committed_at_ms,
                        row.book_generation,
                        row.book_version,
                    ],
                )
                .map_err(PaperLedger::standalone_fatal)?;
        }
        let new_count: usize = transaction
            .query_row("SELECT COUNT(*) FROM paper_fills_v2", [], |row| row.get(0))
            .map_err(PaperLedger::standalone_fatal)?;
        if new_count != old_count {
            return Err(LedgerError::Validation(
                "paper_fills migration row count mismatch".into(),
            ));
        }
        transaction
            .execute_batch(
                "DROP TABLE paper_fills;
                 ALTER TABLE paper_fills_v2 RENAME TO paper_fills;",
            )
            .map_err(PaperLedger::standalone_fatal)?;
        transaction.commit().map_err(PaperLedger::standalone_fatal)
    })();
    let foreign_keys = connection
        .pragma_update(None, "foreign_keys", "ON")
        .map_err(PaperLedger::standalone_fatal);
    migration.and(foreign_keys)
}

fn entry_evidence_integrity_connection(
    connection: &Connection,
    scope: EntryIntegrityScope<'_>,
) -> Result<EntryEvidenceIntegrity, LedgerError> {
    let (decision_count, leg_count, trade_count, open_intent_count): (u64, u64, u64, u64) =
        match scope {
            EntryIntegrityScope::All => (
                connection
                    .query_row("SELECT COUNT(*) FROM paper_entry_decisions", [], |row| {
                        row.get(0)
                    })
                    .map_err(PaperLedger::standalone_fatal)?,
                connection
                    .query_row(
                        "SELECT COUNT(*) FROM paper_entry_decision_legs",
                        [],
                        |row| row.get(0),
                    )
                    .map_err(PaperLedger::standalone_fatal)?,
                connection
                    .query_row("SELECT COUNT(*) FROM paper_trades", [], |row| row.get(0))
                    .map_err(PaperLedger::standalone_fatal)?,
                connection
                    .query_row(
                        "SELECT COUNT(*) FROM paper_intents WHERE kind=?1",
                        [intent_kind_code(IntentKind::Open)],
                        |row| row.get(0),
                    )
                    .map_err(PaperLedger::standalone_fatal)?,
            ),
            EntryIntegrityScope::RunInterval {
                run_id,
                t0_ms,
                t1_ms,
            } => (
                connection
                    .query_row(
                        "SELECT COUNT(*) FROM paper_entry_decisions d
                     JOIN paper_trades t ON t.trade_id=d.trade_id
                     WHERE t.run_id=?1 AND t.committed_at_ms>=?2 AND t.committed_at_ms<?3",
                        params![run_id, t0_ms, t1_ms],
                        |row| row.get(0),
                    )
                    .map_err(PaperLedger::standalone_fatal)?,
                connection
                    .query_row(
                        "SELECT COUNT(*) FROM paper_entry_decision_legs l
                     JOIN paper_trades t ON t.trade_id=l.trade_id
                     WHERE t.run_id=?1 AND t.committed_at_ms>=?2 AND t.committed_at_ms<?3",
                        params![run_id, t0_ms, t1_ms],
                        |row| row.get(0),
                    )
                    .map_err(PaperLedger::standalone_fatal)?,
                connection
                    .query_row(
                        "SELECT COUNT(*) FROM paper_trades
                     WHERE run_id=?1 AND committed_at_ms>=?2 AND committed_at_ms<?3",
                        params![run_id, t0_ms, t1_ms],
                        |row| row.get(0),
                    )
                    .map_err(PaperLedger::standalone_fatal)?,
                connection
                    .query_row(
                        "SELECT COUNT(*) FROM paper_intents i
                     JOIN paper_trades t ON t.trade_id=i.trade_id
                     WHERE t.run_id=?1 AND t.committed_at_ms>=?2 AND t.committed_at_ms<?3
                       AND i.kind=?4",
                        params![run_id, t0_ms, t1_ms, intent_kind_code(IntentKind::Open)],
                        |row| row.get(0),
                    )
                    .map_err(PaperLedger::standalone_fatal)?,
            ),
        };
    let mut ok = decision_count == trade_count
        && leg_count == decision_count.saturating_mul(2)
        && open_intent_count == trade_count.saturating_mul(2);
    let (resolved_intent_count, matched_attempt_count, scoped_attempt_count): (u64, u64, u64) =
        match scope {
            EntryIntegrityScope::All => (
                connection
                    .query_row(
                        "SELECT COUNT(*) FROM paper_intents WHERE status!='Pending'",
                        [],
                        |row| row.get(0),
                    )
                    .map_err(PaperLedger::standalone_fatal)?,
                connection
                    .query_row(
                        "SELECT COUNT(*) FROM paper_intents i
                         JOIN paper_execution_attempts a ON a.intent_id=i.intent_id
                         WHERE i.status!='Pending' AND a.trade_id=i.trade_id
                           AND a.venue=i.venue AND a.kind=i.kind
                           AND ((i.status='Filled' AND a.outcome='Filled'
                                 AND (SELECT COUNT(*) FROM paper_fills f
                                      WHERE f.intent_id=i.intent_id)=1)
                                OR (i.status='Failed'
                                    AND (SELECT COUNT(*) FROM paper_fills f
                                         WHERE f.intent_id=i.intent_id)=0
                                    AND ((a.outcome='LimitFokRejected'
                                          AND i.failure_reason='LimitFokRejected')
                                         OR (a.outcome='MarketFokRejected'
                                             AND i.failure_reason='MarketFokRejected')
                                         OR (a.outcome='BookUnavailable'
                                             AND i.failure_reason='BookUnavailable')
                                         OR (a.outcome='ContinuityUnavailable'
                                             AND i.failure_reason='ContinuityUnavailable')
                                         OR (a.outcome='FxUnavailable'
                                             AND i.failure_reason='FxUnavailable'))))",
                        [],
                        |row| row.get(0),
                    )
                    .map_err(PaperLedger::standalone_fatal)?,
                connection
                    .query_row("SELECT COUNT(*) FROM paper_execution_attempts", [], |row| {
                        row.get(0)
                    })
                    .map_err(PaperLedger::standalone_fatal)?,
            ),
            EntryIntegrityScope::RunInterval {
                run_id,
                t0_ms,
                t1_ms,
            } => (
                connection
                    .query_row(
                        "SELECT COUNT(*) FROM paper_intents i
                         JOIN paper_trades t ON t.trade_id=i.trade_id
                         WHERE t.run_id=?1 AND t.committed_at_ms>=?2 AND t.committed_at_ms<?3
                           AND i.status!='Pending'",
                        params![run_id, t0_ms, t1_ms],
                        |row| row.get(0),
                    )
                    .map_err(PaperLedger::standalone_fatal)?,
                connection
                    .query_row(
                        "SELECT COUNT(*) FROM paper_intents i
                         JOIN paper_trades t ON t.trade_id=i.trade_id
                         JOIN paper_execution_attempts a ON a.intent_id=i.intent_id
                         WHERE t.run_id=?1 AND t.committed_at_ms>=?2 AND t.committed_at_ms<?3
                           AND i.status!='Pending' AND a.trade_id=i.trade_id
                           AND a.venue=i.venue AND a.kind=i.kind
                           AND ((i.status='Filled' AND a.outcome='Filled'
                                 AND (SELECT COUNT(*) FROM paper_fills f
                                      WHERE f.intent_id=i.intent_id)=1)
                                OR (i.status='Failed'
                                    AND (SELECT COUNT(*) FROM paper_fills f
                                         WHERE f.intent_id=i.intent_id)=0
                                    AND ((a.outcome='LimitFokRejected'
                                          AND i.failure_reason='LimitFokRejected')
                                         OR (a.outcome='MarketFokRejected'
                                             AND i.failure_reason='MarketFokRejected')
                                         OR (a.outcome='BookUnavailable'
                                             AND i.failure_reason='BookUnavailable')
                                         OR (a.outcome='ContinuityUnavailable'
                                             AND i.failure_reason='ContinuityUnavailable')
                                         OR (a.outcome='FxUnavailable'
                                             AND i.failure_reason='FxUnavailable'))))",
                        params![run_id, t0_ms, t1_ms],
                        |row| row.get(0),
                    )
                    .map_err(PaperLedger::standalone_fatal)?,
                connection
                    .query_row(
                        "SELECT COUNT(*) FROM paper_execution_attempts a
                         JOIN paper_trades t ON t.trade_id=a.trade_id
                         WHERE t.run_id=?1 AND t.committed_at_ms>=?2 AND t.committed_at_ms<?3",
                        params![run_id, t0_ms, t1_ms],
                        |row| row.get(0),
                    )
                    .map_err(PaperLedger::standalone_fatal)?,
            ),
        };
    ok &= resolved_intent_count == matched_attempt_count
        && scoped_attempt_count == matched_attempt_count;
    ok &= scoped_execution_attempts_are_valid(connection, scope)?;

    let trades = match scope {
        EntryIntegrityScope::All => connection
            .prepare(
                "SELECT trade_id,run_id,episode_id,ticker,direction,quantity,
                        decision_risk_notional_usd,frozen_reference_bps,left_venue,right_venue,
                        left_reserve_usd,right_reserve_usd,committed_at_ms
                 FROM paper_trades ORDER BY trade_id",
            )
            .map_err(PaperLedger::standalone_fatal)?
            .query_map([], stored_entry_trade_from_row)
            .map_err(PaperLedger::standalone_fatal)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(PaperLedger::standalone_fatal)?,
        EntryIntegrityScope::RunInterval {
            run_id,
            t0_ms,
            t1_ms,
        } => connection
            .prepare(
                "SELECT trade_id,run_id,episode_id,ticker,direction,quantity,
                        decision_risk_notional_usd,frozen_reference_bps,left_venue,right_venue,
                        left_reserve_usd,right_reserve_usd,committed_at_ms
                 FROM paper_trades
                 WHERE run_id=?1 AND committed_at_ms>=?2 AND committed_at_ms<?3
                 ORDER BY trade_id",
            )
            .map_err(PaperLedger::standalone_fatal)?
            .query_map(params![run_id, t0_ms, t1_ms], stored_entry_trade_from_row)
            .map_err(PaperLedger::standalone_fatal)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(PaperLedger::standalone_fatal)?,
    };
    for trade in &trades {
        match validate_stored_entry(connection, trade) {
            Ok(valid) => ok &= valid,
            Err(LedgerError::Validation(_)) => ok = false,
            Err(error) => return Err(error),
        }
    }

    Ok(EntryEvidenceIntegrity {
        decision_count,
        leg_count,
        ok,
    })
}

fn scoped_execution_attempts_are_valid(
    connection: &Connection,
    scope: EntryIntegrityScope<'_>,
) -> Result<bool, LedgerError> {
    let attempts = match scope {
        EntryIntegrityScope::All => connection
            .prepare(
                "SELECT attempt_id,intent_id,trade_id,venue,kind,outcome,payload_json
                 FROM paper_execution_attempts ORDER BY attempt_id",
            )
            .map_err(PaperLedger::standalone_fatal)?
            .query_map([], stored_execution_attempt_from_row)
            .map_err(PaperLedger::standalone_fatal)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(PaperLedger::standalone_fatal)?,
        EntryIntegrityScope::RunInterval {
            run_id,
            t0_ms,
            t1_ms,
        } => connection
            .prepare(
                "SELECT a.attempt_id,a.intent_id,a.trade_id,a.venue,a.kind,a.outcome,a.payload_json
                 FROM paper_execution_attempts a
                 JOIN paper_trades t ON t.trade_id=a.trade_id
                 WHERE t.run_id=?1 AND t.committed_at_ms>=?2 AND t.committed_at_ms<?3
                 ORDER BY a.attempt_id",
            )
            .map_err(PaperLedger::standalone_fatal)?
            .query_map(
                params![run_id, t0_ms, t1_ms],
                stored_execution_attempt_from_row,
            )
            .map_err(PaperLedger::standalone_fatal)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(PaperLedger::standalone_fatal)?,
    };

    for stored in attempts {
        let Some(attempt) = decode_stored_execution_attempt(&stored) else {
            return Ok(false);
        };
        let Some(owner) = stored_execution_intent_owner(connection, &attempt.intent_id)
            .map_err(PaperLedger::standalone_fatal)?
        else {
            return Ok(false);
        };
        if validate_execution_attempt_owner(&attempt, &owner).is_err()
            || owner.status == "Pending"
            || owner.resolved_at_ms.is_none()
        {
            return Ok(false);
        }
        let fills = stored_fill_rows(connection, &attempt.intent_id)?;
        let fill = match attempt.outcome {
            ExecutionAttemptOutcome::Filled if fills.len() == 1 => {
                let Some(fill) = decode_stored_fill(&fills[0]) else {
                    return Ok(false);
                };
                Some(fill)
            }
            ExecutionAttemptOutcome::Filled => return Ok(false),
            _ if fills.is_empty() => None,
            _ => return Ok(false),
        };
        if fill
            .as_ref()
            .is_some_and(|fill| owner.resolved_at_ms != Some(fill.committed_at_ms))
        {
            return Ok(false);
        }
        if validate_execution_attempt(&attempt, fill.as_ref()).is_err() {
            return Ok(false);
        }
    }
    Ok(true)
}

fn stored_execution_attempt_from_row(
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<StoredExecutionAttemptRow> {
    Ok(StoredExecutionAttemptRow {
        attempt_id: row.get(0)?,
        intent_id: row.get(1)?,
        trade_id: row.get(2)?,
        venue: row.get(3)?,
        kind: row.get(4)?,
        outcome: row.get(5)?,
        payload_json: row.get(6)?,
    })
}

fn decode_stored_execution_attempt(
    stored: &StoredExecutionAttemptRow,
) -> Option<ExecutionAttemptEvidence> {
    let attempt: ExecutionAttemptEvidence = serde_json::from_str(&stored.payload_json).ok()?;
    (stored.attempt_id == attempt.attempt_id
        && stored.intent_id == attempt.intent_id
        && stored.trade_id == attempt.trade_id
        && stored.venue == venue_code(attempt.venue)
        && stored.kind == intent_kind_code(attempt.kind)
        && stored.outcome == execution_attempt_outcome_str(attempt.outcome))
    .then_some(attempt)
}

fn stored_fill_rows(
    connection: &Connection,
    intent_id: &str,
) -> Result<Vec<StoredFillEvidenceRow>, LedgerError> {
    connection
        .prepare(
            "SELECT fill_id,intent_id,trade_id,venue,side,kind,quantity,vwap_usd,notional_usd,
                    fx_pair,fx_version,fx_rate_usd_per_quote,fx_evidence_mode,fx_evidence_json,
                    signed_cash_flow_usd,fee_usd,committed_at_ms,book_generation,book_version
             FROM paper_fills WHERE intent_id=?1 ORDER BY fill_id",
        )
        .map_err(PaperLedger::standalone_fatal)?
        .query_map([intent_id], |row| {
            Ok(StoredFillEvidenceRow {
                fill_id: row.get(0)?,
                intent_id: row.get(1)?,
                trade_id: row.get(2)?,
                venue: row.get(3)?,
                side: row.get(4)?,
                kind: row.get(5)?,
                quantity: row.get(6)?,
                vwap_usd: row.get(7)?,
                notional_usd: row.get(8)?,
                fx_pair: row.get(9)?,
                fx_version: row.get(10)?,
                fx_rate_usd_per_quote: row.get(11)?,
                fx_evidence_mode: row.get(12)?,
                fx_evidence_json: row.get(13)?,
                signed_cash_flow_usd: row.get(14)?,
                fee_usd: row.get(15)?,
                committed_at_ms: row.get(16)?,
                book_generation: row.get(17)?,
                book_version: row.get(18)?,
            })
        })
        .map_err(PaperLedger::standalone_fatal)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(PaperLedger::standalone_fatal)
}

fn decode_stored_fill(stored: &StoredFillEvidenceRow) -> Option<FillRecord> {
    let fx_evidence: FxValuationEvidence = serde_json::from_str(&stored.fx_evidence_json).ok()?;
    fx_evidence.validate().ok()?;
    let fx_version = stored
        .fx_version
        .as_deref()
        .map(str::parse::<u64>)
        .transpose()
        .ok()?;
    let fx_rate = parse_decimal(&stored.fx_rate_usd_per_quote).ok()?;
    if fx_pair_from_code(stored.fx_pair).ok()? != fx_evidence.pair()
        || fx_version != fx_evidence.version().map(|version| version.0)
        || fx_rate != fx_evidence.selected_rate_usd_per_quote()
        || stored.fx_evidence_mode != fx_evidence.mode_str()
    {
        return None;
    }
    Some(FillRecord {
        fill_id: stored.fill_id.clone(),
        intent_id: stored.intent_id.clone(),
        trade_id: stored.trade_id.clone(),
        venue: venue_from_code(stored.venue).ok()?,
        side: match stored.side {
            0 => Side::Buy,
            1 => Side::Sell,
            _ => return None,
        },
        kind: match stored.kind {
            0 => IntentKind::Open,
            1 => IntentKind::Close,
            2 => IntentKind::Recovery,
            _ => return None,
        },
        quantity: parse_decimal(&stored.quantity).ok()?,
        vwap_usd: parse_decimal(&stored.vwap_usd).ok()?,
        notional_usd: parse_decimal(&stored.notional_usd).ok()?,
        fx_evidence,
        signed_cash_flow_usd: parse_decimal(&stored.signed_cash_flow_usd).ok()?,
        fee_usd: parse_decimal(&stored.fee_usd).ok()?,
        committed_at_ms: stored.committed_at_ms,
        book_generation: stored.book_generation.parse().ok()?,
        book_version: stored.book_version.parse().ok()?,
    })
}

fn stored_entry_trade_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<StoredEntryTrade> {
    Ok(StoredEntryTrade {
        trade_id: row.get(0)?,
        run_id: row.get(1)?,
        episode_id: row.get(2)?,
        ticker: row.get(3)?,
        direction: row.get(4)?,
        quantity: row.get(5)?,
        decision_risk_notional_usd: row.get(6)?,
        frozen_reference_bps: row.get(7)?,
        left_venue: row.get(8)?,
        right_venue: row.get(9)?,
        left_reserve_usd: row.get(10)?,
        right_reserve_usd: row.get(11)?,
        committed_at_ms: row.get(12)?,
    })
}

fn validate_stored_entry(
    connection: &Connection,
    trade: &StoredEntryTrade,
) -> Result<bool, LedgerError> {
    let stored_decision: Option<(String, String, String, String)> = connection
        .query_row(
            "SELECT decision_id,run_id,economic_time_ns,payload_json
             FROM paper_entry_decisions WHERE trade_id=?1",
            [&trade.trade_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()
        .map_err(PaperLedger::standalone_fatal)?;
    let Some((decision_id, decision_run_id, economic_time_ns, decision_json)) = stored_decision
    else {
        return Ok(false);
    };
    let Ok(decision) = serde_json::from_str::<EntryDecisionEvidence>(&decision_json) else {
        return Ok(false);
    };
    let direction = match trade.direction {
        value if value == direction_code(Direction::SellLeftBuyRight) => {
            Direction::SellLeftBuyRight
        }
        value if value == direction_code(Direction::BuyLeftSellRight) => {
            Direction::BuyLeftSellRight
        }
        _ => return Ok(false),
    };
    if decision_id != decision.decision_id
        || decision_run_id != trade.run_id
        || parse_stored_u64(&economic_time_ns)? != decision.economic_time_ns
        || ticker_code(decision.scope.ticker) != trade.ticker
        || decision.wall_time_ms != trade.committed_at_ms
    {
        return Ok(false);
    }

    let stored_intents = connection
        .prepare(
            "SELECT intent_id,leg_id,venue,side,quantity,t0_monotonic_ns,
                    deadline_monotonic_ns,configured_latency_ms
             FROM paper_intents WHERE trade_id=?1 AND kind=?2 ORDER BY intent_id",
        )
        .map_err(PaperLedger::standalone_fatal)?
        .query_map(
            params![trade.trade_id, intent_kind_code(IntentKind::Open)],
            |row| {
                Ok(StoredOpenIntent {
                    intent_id: row.get(0)?,
                    leg_id: row.get(1)?,
                    venue: row.get(2)?,
                    side: row.get(3)?,
                    quantity: row.get(4)?,
                    t0_monotonic_ns: row.get(5)?,
                    deadline_monotonic_ns: row.get(6)?,
                    configured_latency_ms: row.get(7)?,
                })
            },
        )
        .map_err(PaperLedger::standalone_fatal)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(PaperLedger::standalone_fatal)?;
    if stored_intents.len() != 2 {
        return Ok(false);
    }
    let intent_for_venue = |venue: i64| -> Result<Option<IntentRecord>, LedgerError> {
        let Some(intent) = stored_intents.iter().find(|intent| intent.venue == venue) else {
            return Ok(None);
        };
        let side = match intent.side {
            value if value == side_code(Side::Buy) => Side::Buy,
            value if value == side_code(Side::Sell) => Side::Sell,
            _ => return Ok(None),
        };
        Ok(Some(IntentRecord {
            intent_id: intent.intent_id.clone(),
            leg_id: intent.leg_id.clone(),
            venue: venue_from_code(intent.venue)?,
            side,
            kind: IntentKind::Open,
            quantity: parse_decimal(&intent.quantity)?,
            t0_monotonic_ns: parse_stored_u64(&intent.t0_monotonic_ns)?,
            deadline_monotonic_ns: parse_stored_u64(&intent.deadline_monotonic_ns)?,
            configured_latency_ms: parse_stored_u64(&intent.configured_latency_ms)?,
        }))
    };
    let Some(left_intent) = intent_for_venue(trade.left_venue)? else {
        return Ok(false);
    };
    let Some(right_intent) = intent_for_venue(trade.right_venue)? else {
        return Ok(false);
    };
    let entry = EntryCommit {
        run_id: trade.run_id.clone(),
        episode_id: trade.episode_id.clone(),
        trade_id: trade.trade_id.clone(),
        ticker: decision.scope.ticker,
        direction,
        quantity: parse_decimal(&trade.quantity)?,
        decision_risk_notional_usd: parse_decimal(&trade.decision_risk_notional_usd)?,
        frozen_reference_bps: parse_decimal(&trade.frozen_reference_bps)?,
        committed_at_ms: trade.committed_at_ms,
        left_reserve_usd: parse_decimal(&trade.left_reserve_usd)?,
        right_reserve_usd: parse_decimal(&trade.right_reserve_usd)?,
        decision: decision.clone(),
        intents: [left_intent, right_intent],
    };
    if validate_entry(&entry).is_err() {
        return Ok(false);
    }

    let stored_legs = connection
        .prepare(
            "SELECT intent_id,decision_id,trade_id,venue,side,limit_price_native,payload_json
             FROM paper_entry_decision_legs WHERE trade_id=?1 ORDER BY intent_id",
        )
        .map_err(PaperLedger::standalone_fatal)?
        .query_map([&trade.trade_id], |row| {
            Ok(StoredDecisionLeg {
                intent_id: row.get(0)?,
                decision_id: row.get(1)?,
                trade_id: row.get(2)?,
                venue: row.get(3)?,
                side: row.get(4)?,
                limit_price_native: row.get(5)?,
                payload_json: row.get(6)?,
            })
        })
        .map_err(PaperLedger::standalone_fatal)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(PaperLedger::standalone_fatal)?;
    if stored_legs.len() != 2 {
        return Ok(false);
    }
    for expected in &decision.legs {
        let Some(stored) = stored_legs
            .iter()
            .find(|stored| stored.intent_id == expected.intent_id)
        else {
            return Ok(false);
        };
        let Ok(payload) = serde_json::from_str::<EntryDecisionLegEvidence>(&stored.payload_json)
        else {
            return Ok(false);
        };
        if stored.decision_id != decision.decision_id
            || stored.trade_id != trade.trade_id
            || stored.venue != venue_code(expected.venue)
            || stored.side != side_code(expected.side)
            || parse_decimal(&stored.limit_price_native)? != expected.limit_price_native
            || payload != *expected
        {
            return Ok(false);
        }
    }
    Ok(true)
}

fn parse_stored_u64(value: &str) -> Result<u64, LedgerError> {
    value
        .parse()
        .map_err(|_| LedgerError::Validation(format!("invalid stored u64: {value}")))
}

fn report_config(
    config_json: &str,
) -> Result<(Option<ReferenceMode>, VenueLatencyMs), LedgerError> {
    let config: serde_json::Value = serde_json::from_str(config_json).map_err(|error| {
        LedgerError::Validation(format!("invalid stored run config JSON: {error}"))
    })?;
    let reference_mode = config
        .pointer("/reference/mode")
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|error| {
            LedgerError::Validation(format!("invalid stored reference mode: {error}"))
        })?;
    let latency = |pointer: &str| -> Result<Option<u64>, LedgerError> {
        let Some(value) = config.pointer(pointer) else {
            return Ok(None);
        };
        value.as_u64().map(Some).ok_or_else(|| {
            LedgerError::Validation(format!("invalid stored venue latency at {pointer}"))
        })
    };
    Ok((
        reference_mode,
        VenueLatencyMs {
            hyperliquid_xyz: latency("/venues/hyperliquid_xyz/latency_ms")?,
            grvt: latency("/venues/grvt/latency_ms")?,
            lighter_standard: latency("/venues/lighter_standard/latency_ms")?,
        },
    ))
}

fn terminal_pnl_for_status(
    connection: &Connection,
    status: &str,
) -> Result<Option<Decimal>, LedgerError> {
    let (trade_count, available_count): (u64, u64) = connection
        .query_row(
            "SELECT COUNT(*),COUNT(realized_net_pnl_usd) FROM paper_trades WHERE status=?1",
            [status],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(PaperLedger::standalone_fatal)?;
    if trade_count != available_count {
        return Ok(None);
    }
    decimal_sum_connection_params(
        connection,
        "SELECT realized_net_pnl_usd FROM paper_trades WHERE status=?1",
        [status],
    )
    .map(Some)
}

fn terminal_pnl_for_status_interval(
    connection: &Connection,
    run_id: &str,
    status: &str,
    t0_ms: i64,
    t1_ms: i64,
) -> Result<Option<Decimal>, LedgerError> {
    let (trade_count, available_count): (u64, u64) = connection
        .query_row(
            "SELECT COUNT(*),COUNT(realized_net_pnl_usd) FROM paper_trades
             WHERE run_id=?1 AND status=?2 AND terminal_at_ms>=?3 AND terminal_at_ms<?4",
            params![run_id, status, t0_ms, t1_ms],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(PaperLedger::standalone_fatal)?;
    if trade_count != available_count {
        return Ok(None);
    }
    decimal_sum_connection_params(
        connection,
        "SELECT realized_net_pnl_usd FROM paper_trades
         WHERE run_id=?1 AND status=?2 AND terminal_at_ms>=?3 AND terminal_at_ms<?4",
        params![run_id, status, t0_ms, t1_ms],
    )
    .map(Some)
}
