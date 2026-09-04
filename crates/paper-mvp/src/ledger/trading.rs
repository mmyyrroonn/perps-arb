//! Trading writes: admission, entry, fills, cash, intents, terminal.
//! Extracted verbatim from the former monolithic ledger.rs (T18).

use super::*;

impl PaperLedger {
    pub fn entry_admission(
        &self,
        run_id: &str,
        ticker: Ticker,
        requirements: [(Venue, Decimal); 2],
    ) -> Result<EntryAdmission, LedgerError> {
        self.ensure_active()?;
        let connection = self.connection.borrow();
        let run_exists: bool = connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM runs WHERE run_id=?1)",
                [run_id],
                |row| row.get(0),
            )
            .map_err(Self::standalone_fatal)?;
        if !run_exists {
            return Err(LedgerError::NotFound(run_id.into()));
        }

        let mut account_available = true;
        let mut mutex_available = true;
        for (venue, required) in requirements {
            if required < Decimal::ZERO {
                return Err(LedgerError::Validation(
                    "entry reserve requirement cannot be negative".into(),
                ));
            }
            let account = account_state(&connection, run_id, venue)?;
            account_available &= account.available >= required;
            let held: bool = connection
                .query_row(
                    "SELECT EXISTS(
                         SELECT 1 FROM paper_mutexes
                         WHERE run_id=?1 AND ticker=?2 AND venue=?3
                           AND released_at_ms IS NULL)",
                    params![run_id, ticker_code(ticker), venue_code(venue)],
                    |row| row.get(0),
                )
                .map_err(Self::standalone_fatal)?;
            mutex_available &= !held;
        }
        Ok(EntryAdmission {
            account_available,
            mutex_available,
        })
    }

    pub fn commit_entry(&self, entry: EntryCommit) -> Result<LedgerMutationOutcome, LedgerError> {
        self.ensure_active()?;
        validate_entry(&entry)?;
        let decision_json = serde_json::to_string(&entry.decision).map_err(|error| {
            LedgerError::Validation(format!("entry decision cannot be serialized: {error}"))
        })?;
        let leg_json = entry
            .decision
            .legs
            .each_ref()
            .map(serde_json::to_string)
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| {
                LedgerError::Validation(format!("entry decision leg cannot be serialized: {error}"))
            })?;
        let mut connection = self.connection.borrow_mut();
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|error| self.mark_fatal(error))?;
        let existing: Option<Vec<String>> = transaction
            .query_row(
                "SELECT run_id,episode_id,ticker,direction,quantity,decision_risk_notional_usd,
                        frozen_reference_bps,left_venue,right_venue,left_reserve_usd,
                        right_reserve_usd,committed_at_ms
                 FROM paper_trades WHERE trade_id=?1",
                [&entry.trade_id],
                |row| {
                    Ok(vec![
                        row.get(0)?,
                        row.get(1)?,
                        row.get::<_, i64>(2)?.to_string(),
                        row.get::<_, i64>(3)?.to_string(),
                        row.get(4)?,
                        row.get(5)?,
                        row.get(6)?,
                        row.get::<_, i64>(7)?.to_string(),
                        row.get::<_, i64>(8)?.to_string(),
                        row.get(9)?,
                        row.get(10)?,
                        row.get::<_, i64>(11)?.to_string(),
                    ])
                },
            )
            .optional()
            .map_err(|error| self.mark_fatal(error))?;
        if let Some(stored) = existing {
            let expected = vec![
                entry.run_id.clone(),
                entry.episode_id.clone(),
                ticker_code(entry.ticker).to_string(),
                direction_code(entry.direction).to_string(),
                decimal_text(entry.quantity),
                decimal_text(entry.decision_risk_notional_usd),
                decimal_text(entry.frozen_reference_bps),
                venue_code(entry.intents[0].venue).to_string(),
                venue_code(entry.intents[1].venue).to_string(),
                decimal_text(entry.left_reserve_usd),
                decimal_text(entry.right_reserve_usd),
                entry.committed_at_ms.to_string(),
            ];
            let mut statement = transaction
                .prepare(
                    "SELECT intent_id,leg_id,venue,side,kind,quantity,t0_monotonic_ns,
                            deadline_monotonic_ns,configured_latency_ms
                     FROM paper_intents WHERE trade_id=?1 AND kind=?2 ORDER BY intent_id",
                )
                .map_err(|error| self.mark_fatal(error))?;
            let stored_intents = statement
                .query_map(
                    params![entry.trade_id, intent_kind_code(IntentKind::Open)],
                    |row| {
                        Ok(vec![
                            row.get(0)?,
                            row.get(1)?,
                            row.get::<_, i64>(2)?.to_string(),
                            row.get::<_, i64>(3)?.to_string(),
                            row.get::<_, i64>(4)?.to_string(),
                            row.get(5)?,
                            row.get(6)?,
                            row.get(7)?,
                            row.get(8)?,
                        ])
                    },
                )
                .map_err(|error| self.mark_fatal(error))?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|error| self.mark_fatal(error))?;
            let mut expected_intents: Vec<_> = entry
                .intents
                .iter()
                .map(|intent| {
                    vec![
                        intent.intent_id.clone(),
                        intent.leg_id.clone(),
                        venue_code(intent.venue).to_string(),
                        side_code(intent.side).to_string(),
                        intent_kind_code(intent.kind).to_string(),
                        decimal_text(intent.quantity),
                        u64_text(intent.t0_monotonic_ns),
                        u64_text(intent.deadline_monotonic_ns),
                        u64_text(intent.configured_latency_ms),
                    ]
                })
                .collect();
            expected_intents.sort_by(|left, right| left[0].cmp(&right[0]));
            let stored_decision: Option<String> = transaction
                .query_row(
                    "SELECT payload_json FROM paper_entry_decisions WHERE trade_id=?1",
                    [&entry.trade_id],
                    |row| row.get(0),
                )
                .optional()
                .map_err(|error| self.mark_fatal(error))?;
            let stored_legs = transaction
                .prepare(
                    "SELECT payload_json FROM paper_entry_decision_legs
                     WHERE trade_id=?1 ORDER BY intent_id",
                )
                .map_err(|error| self.mark_fatal(error))?
                .query_map([&entry.trade_id], |row| row.get::<_, String>(0))
                .map_err(|error| self.mark_fatal(error))?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|error| self.mark_fatal(error))?;
            let mut expected_legs: Vec<_> = entry
                .decision
                .legs
                .iter()
                .zip(&leg_json)
                .map(|(leg, payload)| (leg.intent_id.clone(), payload.clone()))
                .collect();
            expected_legs.sort_by(|left, right| left.0.cmp(&right.0));
            let expected_legs: Vec<_> = expected_legs
                .into_iter()
                .map(|(_, payload)| payload)
                .collect();
            return if stored == expected
                && stored_intents == expected_intents
                && stored_decision.as_deref() == Some(decision_json.as_str())
                && stored_legs == expected_legs
            {
                Ok(LedgerMutationOutcome::AlreadyCommitted)
            } else {
                Err(self.idempotency_fatal("trade id reused with different entry"))
            };
        }
        let run_mode: Option<String> = transaction
            .query_row(
                "SELECT stablecoin_usd_mode FROM runs WHERE run_id=?1",
                [&entry.run_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(|error| self.mark_fatal(error))?;
        let run_mode = run_mode
            .ok_or_else(|| LedgerError::NotFound(entry.run_id.clone()))
            .and_then(|mode| stablecoin_mode_from_str(&mode))?;
        if entry
            .decision
            .legs
            .iter()
            .any(|leg| leg.fx_evidence.mode_str() != run_mode.as_str())
        {
            return Err(self.idempotency_fatal("entry FX evidence mode disagrees with owning run"));
        }
        ensure_run_exists(&transaction, &entry.run_id)?;
        let left_venue = entry.intents[0].venue;
        let right_venue = entry.intents[1].venue;
        let left_account = account_state(&transaction, &entry.run_id, left_venue)?;
        let right_account = account_state(&transaction, &entry.run_id, right_venue)?;
        if left_account.available < entry.left_reserve_usd {
            return Err(LedgerError::InsufficientCapital {
                venue: left_venue,
                available: left_account.available,
                required: entry.left_reserve_usd,
            });
        }
        if right_account.available < entry.right_reserve_usd {
            return Err(LedgerError::InsufficientCapital {
                venue: right_venue,
                available: right_account.available,
                required: entry.right_reserve_usd,
            });
        }
        acquire_mutex(&transaction, &entry, left_venue)?;
        acquire_mutex(&transaction, &entry, right_venue)?;
        transaction
            .execute(
                "INSERT INTO paper_entry_decisions(
                 decision_id,trade_id,run_id,economic_time_ns,payload_json)
                 VALUES (?1,?2,?3,?4,?5)",
                params![
                    entry.decision.decision_id,
                    entry.trade_id,
                    entry.run_id,
                    u64_text(entry.decision.economic_time_ns),
                    decision_json
                ],
            )
            .map_err(|error| self.mark_fatal(error))?;
        for (leg, payload) in entry.decision.legs.iter().zip(&leg_json) {
            transaction
                .execute(
                    "INSERT INTO paper_entry_decision_legs(
                     intent_id,decision_id,trade_id,venue,side,limit_price_native,payload_json)
                     VALUES (?1,?2,?3,?4,?5,?6,?7)",
                    params![
                        leg.intent_id,
                        entry.decision.decision_id,
                        entry.trade_id,
                        venue_code(leg.venue),
                        side_code(leg.side),
                        decimal_text(leg.limit_price_native),
                        payload
                    ],
                )
                .map_err(|error| self.mark_fatal(error))?;
        }
        transaction
            .execute(
                "INSERT INTO paper_trades(
                 trade_id,run_id,episode_id,ticker,direction,quantity,decision_risk_notional_usd,
                 frozen_reference_bps,status,realized_net_pnl_usd,fees_usd,left_venue,right_venue,
                 left_reserve_usd,right_reserve_usd,committed_at_ms,terminal_at_ms,terminal_reason)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8,'PendingEntry',NULL,'0',?9,?10,?11,?12,?13,NULL,NULL)",
                params![entry.trade_id, entry.run_id, entry.episode_id, ticker_code(entry.ticker),
                    direction_code(entry.direction), decimal_text(entry.quantity),
                    decimal_text(entry.decision_risk_notional_usd),
                    decimal_text(entry.frozen_reference_bps), venue_code(left_venue),
                    venue_code(right_venue), decimal_text(entry.left_reserve_usd),
                    decimal_text(entry.right_reserve_usd), entry.committed_at_ms],
            )
            .map_err(|error| self.mark_fatal(error))?;
        for intent in &entry.intents {
            transaction
                .execute(
                    "INSERT INTO paper_intents(
                     intent_id,trade_id,leg_id,venue,side,kind,quantity,t0_monotonic_ns,
                     deadline_monotonic_ns,configured_latency_ms,status)
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,'Pending')",
                    params![
                        intent.intent_id,
                        entry.trade_id,
                        intent.leg_id,
                        venue_code(intent.venue),
                        side_code(intent.side),
                        intent_kind_code(intent.kind),
                        decimal_text(intent.quantity),
                        u64_text(intent.t0_monotonic_ns),
                        u64_text(intent.deadline_monotonic_ns),
                        u64_text(intent.configured_latency_ms)
                    ],
                )
                .map_err(|error| self.mark_fatal(error))?;
        }
        for (venue, reserve, account) in [
            (left_venue, entry.left_reserve_usd, left_account),
            (right_venue, entry.right_reserve_usd, right_account),
        ] {
            let reserved = account.reserved + reserve;
            insert_account_snapshot(
                &transaction,
                &format!("reserve:{}:{}", entry.trade_id, venue_code(venue)),
                &entry.run_id,
                venue,
                entry.committed_at_ms,
                account.equity - reserved,
                reserved,
                account.equity,
            )
            .map_err(|error| self.mark_fatal(error))?;
        }
        transaction
            .commit()
            .map_err(|error| self.mark_fatal(error))?;
        Ok(LedgerMutationOutcome::Committed)
    }

    pub fn commit_execution_attempt(
        &self,
        attempt: ExecutionAttemptEvidence,
        fill: Option<FillRecord>,
        resolved_at_ms: i64,
    ) -> Result<LedgerMutationOutcome, LedgerError> {
        self.ensure_active()?;
        let payload_json = serde_json::to_string(&attempt).map_err(|error| {
            LedgerError::Validation(format!(
                "execution attempt evidence cannot be serialized: {error}"
            ))
        })?;
        let outcome_text = execution_attempt_outcome_str(attempt.outcome);
        let mut connection = self.connection.borrow_mut();
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|error| self.mark_fatal(error))?;

        let existing: Option<(String, String, i64, i64, String, String)> = transaction
            .query_row(
                "SELECT intent_id,trade_id,venue,kind,outcome,payload_json
                 FROM paper_execution_attempts WHERE attempt_id=?1",
                [&attempt.attempt_id],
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
            .map_err(|error| self.mark_fatal(error))?;
        if let Some(stored) = existing {
            let expected = (
                attempt.intent_id.clone(),
                attempt.trade_id.clone(),
                venue_code(attempt.venue),
                intent_kind_code(attempt.kind),
                outcome_text.to_owned(),
                payload_json,
            );
            if stored != expected {
                return Err(
                    self.idempotency_fatal("execution attempt id reused with different payload")
                );
            }
            let stored_intent: (String, Option<String>, Option<i64>) = transaction
                .query_row(
                    "SELECT status,failure_reason,resolved_at_ms FROM paper_intents WHERE intent_id=?1",
                    [&attempt.intent_id],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .map_err(|error| self.mark_fatal(error))?;
            let resolution_matches = match attempt.outcome {
                ExecutionAttemptOutcome::Filled => {
                    stored_intent == ("Filled".into(), None, Some(resolved_at_ms))
                        && fill.as_ref().is_some_and(|fill| {
                            stored_fill_columns(&transaction, &fill.fill_id)
                                .ok()
                                .flatten()
                                .is_some_and(|stored| {
                                    fill_columns(fill).is_ok_and(|expected| stored == expected)
                                })
                        })
                }
                outcome => {
                    stored_intent
                        == (
                            "Failed".into(),
                            execution_attempt_failure_reason(outcome).map(str::to_owned),
                            Some(resolved_at_ms),
                        )
                        && fill.is_none()
                }
            };
            return if resolution_matches {
                Ok(LedgerMutationOutcome::AlreadyCommitted)
            } else {
                Err(self.idempotency_fatal(
                    "execution attempt resolution disagrees with committed payload",
                ))
            };
        }

        let owner_attempt_id: Option<String> = transaction
            .query_row(
                "SELECT attempt_id FROM paper_execution_attempts WHERE intent_id=?1",
                [&attempt.intent_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(|error| self.mark_fatal(error))?;
        if owner_attempt_id.is_some() {
            return Err(self.idempotency_fatal("execution intent reused by a different attempt id"));
        }

        validate_execution_attempt(&attempt, fill.as_ref())?;
        if fill
            .as_ref()
            .is_some_and(|fill| fill.committed_at_ms != resolved_at_ms)
        {
            return Err(LedgerError::Validation(
                "fill commit time disagrees with execution resolution time".into(),
            ));
        }
        let intent = stored_execution_intent_owner(&transaction, &attempt.intent_id)
            .map_err(|error| self.mark_fatal(error))?;
        let Some(owner) = intent else {
            return Err(LedgerError::NotFound(attempt.intent_id));
        };
        if validate_execution_attempt_owner(&attempt, &owner).is_err() {
            return Err(
                self.idempotency_fatal("execution attempt disagrees with owning intent or run")
            );
        }
        if owner.status != "Pending" || owner.resolved_at_ms.is_some() {
            return Err(self.idempotency_fatal("resolved intent has no matching execution attempt"));
        }

        transaction
            .execute(
                "INSERT INTO paper_execution_attempts(
                 attempt_id,intent_id,trade_id,venue,kind,outcome,payload_json)
                 VALUES (?1,?2,?3,?4,?5,?6,?7)",
                params![
                    attempt.attempt_id,
                    attempt.intent_id,
                    attempt.trade_id,
                    venue_code(attempt.venue),
                    intent_kind_code(attempt.kind),
                    outcome_text,
                    payload_json,
                ],
            )
            .map_err(|error| self.mark_fatal(error))?;

        if let Some(fill) = fill {
            if stored_fill_columns(&transaction, &fill.fill_id)?.is_some() {
                return Err(self
                    .idempotency_fatal("fill id already exists before execution attempt commit"));
            }
            let columns = fill_columns(&fill)?;
            transaction
                .execute(
                    "INSERT INTO paper_fills(
                     fill_id,intent_id,trade_id,venue,side,kind,quantity,vwap_usd,notional_usd,
                     fx_pair,fx_version,fx_rate_usd_per_quote,fx_evidence_mode,fx_evidence_json,
                     signed_cash_flow_usd,fee_usd,committed_at_ms,book_generation,book_version)
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19)",
                    rusqlite::params_from_iter(columns.iter()),
                )
                .map_err(|error| self.mark_fatal(error))?;
            let changed = transaction
                .execute(
                    "UPDATE paper_intents SET status='Filled',failure_reason=NULL,resolved_at_ms=?1
                     WHERE intent_id=?2 AND status='Pending'",
                    params![resolved_at_ms, fill.intent_id],
                )
                .map_err(|error| self.mark_fatal(error))?;
            if changed != 1 {
                return Err(self.idempotency_fatal(
                    "filled execution attempt did not resolve exactly one pending intent",
                ));
            }
            let (run_id, stored_fees): (String, String) = transaction
                .query_row(
                    "SELECT t.run_id,t.fees_usd FROM paper_trades t WHERE t.trade_id=?1",
                    [&fill.trade_id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .map_err(|error| self.mark_fatal(error))?;
            transaction
                .execute(
                    "UPDATE paper_trades SET fees_usd=?1 WHERE trade_id=?2",
                    params![
                        decimal_text(parse_decimal(&stored_fees)? + fill.fee_usd),
                        fill.trade_id
                    ],
                )
                .map_err(|error| self.mark_fatal(error))?;
            let account = account_state(&transaction, &run_id, fill.venue)?;
            let equity = account.equity - fill.fee_usd;
            insert_account_snapshot(
                &transaction,
                &format!("fill:{}:{}", fill.fill_id, venue_code(fill.venue)),
                &run_id,
                fill.venue,
                fill.committed_at_ms,
                equity - account.reserved,
                account.reserved,
                equity,
            )
            .map_err(|error| self.mark_fatal(error))?;
        } else {
            let reason = execution_attempt_failure_reason(attempt.outcome)
                .expect("validated non-fill outcome has a failure reason");
            let changed = transaction
                .execute(
                    "UPDATE paper_intents SET status='Failed',failure_reason=?1,resolved_at_ms=?2
                     WHERE intent_id=?3 AND status='Pending'",
                    params![reason, resolved_at_ms, attempt.intent_id],
                )
                .map_err(|error| self.mark_fatal(error))?;
            if changed != 1 {
                return Err(self.idempotency_fatal(
                    "execution rejection did not resolve exactly one pending intent",
                ));
            }
        }
        transaction
            .commit()
            .map_err(|error| self.mark_fatal(error))?;
        Ok(LedgerMutationOutcome::Committed)
    }

    pub fn commit_fill(&self, fill: FillRecord) -> Result<LedgerMutationOutcome, LedgerError> {
        self.ensure_active()?;
        if fill.fill_id.is_empty() || fill.fee_usd < Decimal::ZERO || fill.quantity <= Decimal::ZERO
        {
            return Err(LedgerError::Validation(
                "fill identity/amount is invalid".into(),
            ));
        }
        fill.fx_evidence
            .validate()
            .map_err(|message| LedgerError::Validation(message.into()))?;
        let fx_pair = i64::from(fill.fx_evidence.pair() as u8);
        let fx_version = fill
            .fx_evidence
            .version()
            .map(|version| u64_text(version.0));
        let fx_rate = decimal_text(fill.fx_evidence.selected_rate_usd_per_quote());
        let fx_evidence_mode = fill.fx_evidence.mode_str();
        let fx_evidence_json = serde_json::to_string(&fill.fx_evidence).map_err(|error| {
            LedgerError::Validation(format!("fill FX evidence cannot be serialized: {error}"))
        })?;
        let mut connection = self.connection.borrow_mut();
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|error| self.mark_fatal(error))?;
        let existing: Option<Vec<Option<String>>> = transaction
            .query_row(
                "SELECT intent_id,trade_id,venue,side,kind,quantity,vwap_usd,notional_usd,
                        fx_pair,fx_version,fx_rate_usd_per_quote,fx_evidence_mode,fx_evidence_json,
                        signed_cash_flow_usd,fee_usd,committed_at_ms,book_generation,book_version
                 FROM paper_fills WHERE fill_id=?1",
                [&fill.fill_id],
                |row| {
                    Ok(vec![
                        Some(row.get(0)?),
                        Some(row.get(1)?),
                        Some(row.get::<_, i64>(2)?.to_string()),
                        Some(row.get::<_, i64>(3)?.to_string()),
                        Some(row.get::<_, i64>(4)?.to_string()),
                        Some(row.get(5)?),
                        Some(row.get(6)?),
                        Some(row.get(7)?),
                        Some(row.get::<_, i64>(8)?.to_string()),
                        row.get(9)?,
                        Some(row.get(10)?),
                        Some(row.get(11)?),
                        Some(row.get(12)?),
                        Some(row.get(13)?),
                        Some(row.get(14)?),
                        Some(row.get::<_, i64>(15)?.to_string()),
                        Some(row.get(16)?),
                        Some(row.get(17)?),
                    ])
                },
            )
            .optional()
            .map_err(|error| self.mark_fatal(error))?;
        if let Some(stored) = existing {
            let expected = vec![
                Some(fill.intent_id.clone()),
                Some(fill.trade_id.clone()),
                Some(venue_code(fill.venue).to_string()),
                Some(side_code(fill.side).to_string()),
                Some(intent_kind_code(fill.kind).to_string()),
                Some(decimal_text(fill.quantity)),
                Some(decimal_text(fill.vwap_usd)),
                Some(decimal_text(fill.notional_usd)),
                Some(fx_pair.to_string()),
                fx_version.clone(),
                Some(fx_rate.clone()),
                Some(fx_evidence_mode.into()),
                Some(fx_evidence_json.clone()),
                Some(decimal_text(fill.signed_cash_flow_usd)),
                Some(decimal_text(fill.fee_usd)),
                Some(fill.committed_at_ms.to_string()),
                Some(u64_text(fill.book_generation)),
                Some(u64_text(fill.book_version)),
            ];
            return if stored == expected {
                Ok(LedgerMutationOutcome::AlreadyCommitted)
            } else {
                Err(self.idempotency_fatal("fill id reused with different payload"))
            };
        }
        let owning_run: Option<(String, String)> = transaction
            .query_row(
                "SELECT t.run_id,r.stablecoin_usd_mode
                 FROM paper_trades t JOIN runs r ON r.run_id=t.run_id
                 WHERE t.trade_id=?1",
                [&fill.trade_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(|error| self.mark_fatal(error))?;
        let (run_id, run_mode) = owning_run
            .ok_or_else(|| LedgerError::NotFound(fill.trade_id.clone()))
            .and_then(|(run_id, mode)| {
                stablecoin_mode_from_str(&mode).map(|mode| (run_id, mode))
            })?;
        if fill.fx_evidence.mode_str() != run_mode.as_str() {
            return Err(self.idempotency_fatal("fill FX evidence mode disagrees with owning run"));
        }
        let intent_exists: bool = transaction
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM paper_intents WHERE intent_id=?1 AND trade_id=?2)",
                params![fill.intent_id, fill.trade_id],
                |row| row.get(0),
            )
            .map_err(|error| self.mark_fatal(error))?;
        if !intent_exists {
            return Err(LedgerError::NotFound(fill.intent_id));
        }
        transaction
            .execute(
                "INSERT INTO paper_fills(
                 fill_id,intent_id,trade_id,venue,side,kind,quantity,vwap_usd,notional_usd,fx_pair,fx_version,fx_rate_usd_per_quote,
                 fx_evidence_mode,fx_evidence_json,signed_cash_flow_usd,fee_usd,committed_at_ms,
                 book_generation,book_version)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19)",
                params![
                    fill.fill_id,
                    fill.intent_id,
                    fill.trade_id,
                    venue_code(fill.venue),
                    side_code(fill.side),
                    intent_kind_code(fill.kind),
                    decimal_text(fill.quantity),
                    decimal_text(fill.vwap_usd),
                    decimal_text(fill.notional_usd),
                    fx_pair,
                    fx_version,
                    fx_rate,
                    fx_evidence_mode,
                    fx_evidence_json,
                    decimal_text(fill.signed_cash_flow_usd),
                    decimal_text(fill.fee_usd),
                    fill.committed_at_ms,
                    u64_text(fill.book_generation),
                    u64_text(fill.book_version)
                ],
            )
            .map_err(|error| self.mark_fatal(error))?;
        transaction
            .execute(
                "UPDATE paper_intents SET status='Filled',resolved_at_ms=?1 WHERE intent_id=?2",
                params![fill.committed_at_ms, fill.intent_id],
            )
            .map_err(|error| self.mark_fatal(error))?;
        let stored_fees: String = transaction
            .query_row(
                "SELECT fees_usd FROM paper_trades WHERE trade_id=?1",
                [&fill.trade_id],
                |row| row.get(0),
            )
            .map_err(|error| self.mark_fatal(error))?;
        transaction
            .execute(
                "UPDATE paper_trades SET fees_usd=?1 WHERE trade_id=?2",
                params![
                    decimal_text(parse_decimal(&stored_fees)? + fill.fee_usd),
                    fill.trade_id
                ],
            )
            .map_err(|error| self.mark_fatal(error))?;
        let account = account_state(&transaction, &run_id, fill.venue)?;
        let equity = account.equity - fill.fee_usd;
        insert_account_snapshot(
            &transaction,
            &format!("fill:{}:{}", fill.fill_id, venue_code(fill.venue)),
            &run_id,
            fill.venue,
            fill.committed_at_ms,
            equity - account.reserved,
            account.reserved,
            equity,
        )
        .map_err(|error| self.mark_fatal(error))?;
        transaction
            .commit()
            .map_err(|error| self.mark_fatal(error))?;
        Ok(LedgerMutationOutcome::Committed)
    }

    pub fn commit_cash_event(
        &self,
        event: CashEventRecord,
    ) -> Result<LedgerMutationOutcome, LedgerError> {
        self.ensure_active()?;
        let mut connection = self.connection.borrow_mut();
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|error| self.mark_fatal(error))?;
        let existing: Option<Vec<String>> = transaction
            .query_row(
                "SELECT run_id,trade_id,venue,kind,signed_amount_usd,committed_at_ms,evidence_status
                 FROM paper_cash_events WHERE event_id=?1",
                [&event.event_id],
                |row| {
                    Ok(vec![
                        row.get(0)?, row.get(1)?, row.get::<_, i64>(2)?.to_string(),
                        row.get(3)?, row.get(4)?, row.get::<_, i64>(5)?.to_string(), row.get(6)?,
                    ])
                },
            )
            .optional()
            .map_err(|error| self.mark_fatal(error))?;
        if let Some(stored) = existing {
            let expected = vec![
                event.run_id.clone(),
                event.trade_id.clone(),
                venue_code(event.venue).to_string(),
                event.kind.clone(),
                decimal_text(event.signed_amount_usd),
                event.committed_at_ms.to_string(),
                event.evidence_status.clone(),
            ];
            return if stored == expected {
                Ok(LedgerMutationOutcome::AlreadyCommitted)
            } else {
                Err(self.idempotency_fatal("cash event id reused with different payload"))
            };
        }
        transaction
            .execute(
                "INSERT INTO paper_cash_events(
                 event_id,run_id,trade_id,venue,kind,signed_amount_usd,committed_at_ms,evidence_status)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
                params![event.event_id, event.run_id, event.trade_id, venue_code(event.venue),
                    event.kind, decimal_text(event.signed_amount_usd), event.committed_at_ms,
                    event.evidence_status],
            )
            .map_err(|error| self.mark_fatal(error))?;
        let account = account_state(&transaction, &event.run_id, event.venue)?;
        let equity = account.equity + event.signed_amount_usd;
        insert_account_snapshot(
            &transaction,
            &format!("cash:{}:{}", event.event_id, venue_code(event.venue)),
            &event.run_id,
            event.venue,
            event.committed_at_ms,
            equity - account.reserved,
            account.reserved,
            equity,
        )
        .map_err(|error| self.mark_fatal(error))?;
        transaction
            .commit()
            .map_err(|error| self.mark_fatal(error))?;
        Ok(LedgerMutationOutcome::Committed)
    }

    pub fn commit_action_intents(
        &self,
        trade_id: &str,
        trade_status: &str,
        intents: &[IntentRecord],
    ) -> Result<LedgerMutationOutcome, LedgerError> {
        self.ensure_active()?;
        let mut connection = self.connection.borrow_mut();
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|error| self.mark_fatal(error))?;
        let exists: bool = transaction
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM paper_trades WHERE trade_id=?1)",
                [trade_id],
                |row| row.get(0),
            )
            .map_err(|error| self.mark_fatal(error))?;
        if !exists {
            return Err(LedgerError::NotFound(trade_id.into()));
        }
        let mut inserted = 0;
        for intent in intents {
            type StoredIntent = (
                String,
                String,
                i64,
                i64,
                i64,
                String,
                String,
                String,
                String,
            );
            let stored: Option<StoredIntent> = transaction
                .query_row(
                    "SELECT trade_id,leg_id,venue,side,kind,quantity,t0_monotonic_ns,
                            deadline_monotonic_ns,configured_latency_ms
                     FROM paper_intents WHERE intent_id=?1",
                    [&intent.intent_id],
                    |row| {
                        Ok((
                            row.get(0)?,
                            row.get(1)?,
                            row.get(2)?,
                            row.get(3)?,
                            row.get(4)?,
                            row.get(5)?,
                            row.get(6)?,
                            row.get(7)?,
                            row.get(8)?,
                        ))
                    },
                )
                .optional()
                .map_err(|error| self.mark_fatal(error))?;
            let expected = (
                trade_id.to_owned(),
                intent.leg_id.clone(),
                venue_code(intent.venue),
                side_code(intent.side),
                intent_kind_code(intent.kind),
                decimal_text(intent.quantity),
                u64_text(intent.t0_monotonic_ns),
                u64_text(intent.deadline_monotonic_ns),
                u64_text(intent.configured_latency_ms),
            );
            if let Some(stored) = stored {
                if stored != expected {
                    return Err(
                        self.idempotency_fatal("action intent id reused with different payload")
                    );
                }
                continue;
            }
            inserted += transaction
                .execute(
                    "INSERT INTO paper_intents(
                     intent_id,trade_id,leg_id,venue,side,kind,quantity,t0_monotonic_ns,
                     deadline_monotonic_ns,configured_latency_ms,status)
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,'Pending')",
                    params![
                        intent.intent_id,
                        trade_id,
                        intent.leg_id,
                        venue_code(intent.venue),
                        side_code(intent.side),
                        intent_kind_code(intent.kind),
                        decimal_text(intent.quantity),
                        u64_text(intent.t0_monotonic_ns),
                        u64_text(intent.deadline_monotonic_ns),
                        u64_text(intent.configured_latency_ms)
                    ],
                )
                .map_err(|error| self.mark_fatal(error))?;
        }
        transaction
            .execute(
                "UPDATE paper_trades SET status=?1 WHERE trade_id=?2",
                params![trade_status, trade_id],
            )
            .map_err(|error| self.mark_fatal(error))?;
        transaction
            .commit()
            .map_err(|error| self.mark_fatal(error))?;
        Ok(outcome(inserted))
    }

    pub fn commit_trade_status(
        &self,
        trade_id: &str,
        status: &str,
    ) -> Result<LedgerMutationOutcome, LedgerError> {
        self.ensure_active()?;
        let connection = self.connection.borrow();
        let current: Option<String> = connection
            .query_row(
                "SELECT status FROM paper_trades WHERE trade_id=?1",
                [trade_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(Self::standalone_fatal)?;
        let Some(current) = current else {
            return Err(LedgerError::NotFound(trade_id.into()));
        };
        if current == status {
            return Ok(LedgerMutationOutcome::AlreadyCommitted);
        }
        let changed = connection
            .execute(
                "UPDATE paper_trades SET status=?1 WHERE trade_id=?2",
                params![status, trade_id],
            )
            .map_err(Self::standalone_fatal)?;
        Ok(outcome(changed))
    }

    pub fn trade_status(&self, trade_id: &str) -> Result<String, LedgerError> {
        self.connection
            .borrow()
            .query_row(
                "SELECT status FROM paper_trades WHERE trade_id=?1",
                [trade_id],
                |row| row.get(0),
            )
            .map_err(Self::standalone_fatal)
    }

    pub fn mark_intent_failed(
        &self,
        intent_id: &str,
        reason: &str,
        resolved_at_ms: i64,
    ) -> Result<LedgerMutationOutcome, LedgerError> {
        self.ensure_active()?;
        let changed = self
            .connection
            .borrow()
            .execute(
                "UPDATE paper_intents SET status='Failed',failure_reason=?1,resolved_at_ms=?2
             WHERE intent_id=?3 AND status='Pending'",
                params![reason, resolved_at_ms, intent_id],
            )
            .map_err(|error| self.mark_fatal(error))?;
        Ok(outcome(changed))
    }

    pub fn commit_terminal(
        &self,
        terminal: TerminalCommit,
    ) -> Result<LedgerMutationOutcome, LedgerError> {
        self.ensure_active()?;
        let mut connection = self.connection.borrow_mut();
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|error| self.mark_fatal(error))?;
        type StoredTrade = (String, i64, i64, String, String, Option<String>);
        let trade: Option<StoredTrade> = transaction
            .query_row(
                "SELECT status,left_venue,right_venue,left_reserve_usd,right_reserve_usd,
                        realized_net_pnl_usd FROM paper_trades WHERE trade_id=?1 AND run_id=?2",
                params![terminal.trade_id, terminal.run_id],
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
            .map_err(|error| self.mark_fatal(error))?;
        let Some((status, left_code, right_code, left_reserve, right_reserve, realized)) = trade
        else {
            return Err(LedgerError::NotFound(terminal.trade_id));
        };
        if status == terminal.status {
            return if realized == terminal.realized_net_pnl_usd.map(decimal_text) {
                Ok(LedgerMutationOutcome::AlreadyCommitted)
            } else {
                Err(self.idempotency_fatal("terminal retry changed realized PnL"))
            };
        }
        let (fill_cash_by_venue, fill_fees, cash_events) =
            trade_cash_components(&transaction, &terminal.trade_id)?;
        if let Some(realized) = terminal.realized_net_pnl_usd {
            let expected =
                fill_cash_by_venue.values().copied().sum::<Decimal>() - fill_fees + cash_events;
            if realized != expected {
                return Err(LedgerError::Validation(format!(
                    "terminal realized PnL {realized} does not reconcile to {expected}"
                )));
            }
        }
        transaction
            .execute(
                "UPDATE paper_trades SET status=?1,terminal_reason=?2,realized_net_pnl_usd=?3,
                 terminal_at_ms=?4 WHERE trade_id=?5",
                params![
                    terminal.status,
                    terminal.reason,
                    terminal.realized_net_pnl_usd.map(decimal_text),
                    terminal.committed_at_ms,
                    terminal.trade_id
                ],
            )
            .map_err(|error| self.mark_fatal(error))?;
        for (venue, release) in [
            (venue_from_code(left_code)?, parse_decimal(&left_reserve)?),
            (venue_from_code(right_code)?, parse_decimal(&right_reserve)?),
        ] {
            let account = account_state(&transaction, &terminal.run_id, venue)?;
            let reserved = (account.reserved - release).max(Decimal::ZERO);
            let closing_cash = if terminal.status == "OpenAtRunEnd" {
                Decimal::ZERO
            } else {
                fill_cash_by_venue.get(&venue).copied().unwrap_or_default()
            };
            let equity = account.equity + closing_cash;
            insert_account_snapshot(
                &transaction,
                &format!("terminal:{}:{}", terminal.trade_id, venue_code(venue)),
                &terminal.run_id,
                venue,
                terminal.committed_at_ms,
                equity - reserved,
                reserved,
                equity,
            )
            .map_err(|error| self.mark_fatal(error))?;
        }
        transaction
            .execute(
                "UPDATE paper_mutexes SET released_at_ms=?1
                 WHERE run_id=?2 AND owner_trade_id=?3 AND released_at_ms IS NULL",
                params![terminal.committed_at_ms, terminal.run_id, terminal.trade_id],
            )
            .map_err(|error| self.mark_fatal(error))?;
        transaction
            .commit()
            .map_err(|error| self.mark_fatal(error))?;
        Ok(LedgerMutationOutcome::Committed)
    }
}

fn fill_columns(fill: &FillRecord) -> Result<Vec<Option<String>>, LedgerError> {
    fill.fx_evidence
        .validate()
        .map_err(|message| LedgerError::Validation(message.into()))?;
    let fx_json = serde_json::to_string(&fill.fx_evidence).map_err(|error| {
        LedgerError::Validation(format!("fill FX evidence cannot be serialized: {error}"))
    })?;
    Ok(vec![
        Some(fill.fill_id.clone()),
        Some(fill.intent_id.clone()),
        Some(fill.trade_id.clone()),
        Some(venue_code(fill.venue).to_string()),
        Some(side_code(fill.side).to_string()),
        Some(intent_kind_code(fill.kind).to_string()),
        Some(decimal_text(fill.quantity)),
        Some(decimal_text(fill.vwap_usd)),
        Some(decimal_text(fill.notional_usd)),
        Some(i64::from(fill.fx_evidence.pair() as u8).to_string()),
        fill.fx_evidence
            .version()
            .map(|version| u64_text(version.0)),
        Some(decimal_text(fill.fx_evidence.selected_rate_usd_per_quote())),
        Some(fill.fx_evidence.mode_str().into()),
        Some(fx_json),
        Some(decimal_text(fill.signed_cash_flow_usd)),
        Some(decimal_text(fill.fee_usd)),
        Some(fill.committed_at_ms.to_string()),
        Some(u64_text(fill.book_generation)),
        Some(u64_text(fill.book_version)),
    ])
}

fn stored_fill_columns(
    transaction: &Transaction<'_>,
    fill_id: &str,
) -> Result<Option<Vec<Option<String>>>, LedgerError> {
    transaction
        .query_row(
            "SELECT fill_id,intent_id,trade_id,venue,side,kind,quantity,vwap_usd,notional_usd,
                    fx_pair,fx_version,fx_rate_usd_per_quote,fx_evidence_mode,fx_evidence_json,
                    signed_cash_flow_usd,fee_usd,committed_at_ms,book_generation,book_version
             FROM paper_fills WHERE fill_id=?1",
            [fill_id],
            |row| {
                Ok(vec![
                    Some(row.get(0)?),
                    Some(row.get(1)?),
                    Some(row.get(2)?),
                    Some(row.get::<_, i64>(3)?.to_string()),
                    Some(row.get::<_, i64>(4)?.to_string()),
                    Some(row.get::<_, i64>(5)?.to_string()),
                    Some(row.get(6)?),
                    Some(row.get(7)?),
                    Some(row.get(8)?),
                    Some(row.get::<_, i64>(9)?.to_string()),
                    row.get(10)?,
                    Some(row.get(11)?),
                    Some(row.get(12)?),
                    Some(row.get(13)?),
                    Some(row.get(14)?),
                    Some(row.get(15)?),
                    Some(row.get::<_, i64>(16)?.to_string()),
                    Some(row.get(17)?),
                    Some(row.get(18)?),
                ])
            },
        )
        .optional()
        .map_err(PaperLedger::standalone_fatal)
}
