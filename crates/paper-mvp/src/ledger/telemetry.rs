//! Telemetry writes: valuations, reference/clock snapshots, rollups.
//! Extracted verbatim from the former monolithic ledger.rs (T18).

use super::*;

impl PaperLedger {
    pub fn write_valuation(
        &self,
        value: ValuationRecord,
    ) -> Result<LedgerMutationOutcome, LedgerError> {
        self.ensure_active()?;
        let connection = self.connection.borrow();
        let existing: Option<Vec<Option<String>>> = connection
            .query_row(
                "SELECT run_id,trade_id,boundary_time_ms,as_of_monotonic_ns,value_usd,
                        unavailable_reason,payload_json
                 FROM valuation_snapshots WHERE valuation_id=?1",
                [&value.valuation_id],
                |row| {
                    Ok(vec![
                        Some(row.get(0)?),
                        row.get(1)?,
                        Some(row.get::<_, i64>(2)?.to_string()),
                        Some(row.get(3)?),
                        row.get(4)?,
                        row.get(5)?,
                        Some(row.get(6)?),
                    ])
                },
            )
            .optional()
            .map_err(|error| self.mark_fatal(error))?;
        if let Some(stored) = existing {
            let expected = vec![
                Some(value.run_id.clone()),
                value.trade_id.clone(),
                Some(value.boundary_time_ms.to_string()),
                Some(u64_text(value.as_of_monotonic_ns)),
                value.value_usd.map(decimal_text),
                value.unavailable_reason.clone(),
                Some(value.payload_json.clone()),
            ];
            return if stored == expected {
                Ok(LedgerMutationOutcome::AlreadyCommitted)
            } else {
                Err(self.idempotency_fatal("valuation id reused with different payload"))
            };
        }
        let changed = self
            .connection
            .borrow()
            .execute(
                "INSERT INTO valuation_snapshots(
             valuation_id,run_id,trade_id,boundary_time_ms,as_of_monotonic_ns,value_usd,
             unavailable_reason,payload_json) VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
                params![
                    value.valuation_id,
                    value.run_id,
                    value.trade_id,
                    value.boundary_time_ms,
                    u64_text(value.as_of_monotonic_ns),
                    value.value_usd.map(decimal_text),
                    value.unavailable_reason,
                    value.payload_json
                ],
            )
            .map_err(|error| self.mark_fatal(error))?;
        Ok(outcome(changed))
    }

    pub fn checkpoint_wal(&self) -> Result<(), LedgerError> {
        self.ensure_active()?;
        let (busy, log_frames, checkpointed_frames): (i64, i64, i64) = self
            .connection
            .borrow()
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })
            .map_err(|error| self.mark_fatal(error))?;
        if busy != 0 {
            return Err(LedgerError::Validation(format!(
                "WAL checkpoint remained busy: log_frames={log_frames}, checkpointed_frames={checkpointed_frames}"
            )));
        }
        Ok(())
    }

    pub fn write_reference_snapshot(
        &self,
        value: ReferenceSnapshotRecord,
    ) -> Result<LedgerMutationOutcome, LedgerError> {
        let mut outcomes = self.write_reference_snapshots(vec![value])?;
        outcomes
            .pop()
            .ok_or_else(|| LedgerError::Validation("batch returned no outcome".into()))
    }

    /// Write a whole tick's snapshots in **one** transaction (single fsync).
    ///
    /// Each record keeps the same per-id idempotency contract as
    /// [`Self::write_reference_snapshot`]; a payload conflict fails the ledger
    /// closed and rolls back the entire batch.
    pub fn write_reference_snapshots(
        &self,
        values: Vec<ReferenceSnapshotRecord>,
    ) -> Result<Vec<LedgerMutationOutcome>, LedgerError> {
        self.ensure_active()?;
        if values.is_empty() {
            return Ok(Vec::new());
        }
        let mut connection = self.connection.borrow_mut();
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|error| self.mark_fatal(error))?;
        let mut outcomes = Vec::with_capacity(values.len());
        for value in values {
            let existing: Option<Vec<Option<String>>> = transaction
                .query_row(
                    "SELECT run_id,scope_key,session,tick_id,sample_count,applied_reference_bps,payload_json
                     FROM reference_snapshots WHERE snapshot_id=?1",
                    [&value.snapshot_id],
                    |row| Ok(vec![
                        Some(row.get(0)?), Some(row.get(1)?),
                        Some(row.get::<_, i64>(2)?.to_string()), Some(row.get(3)?),
                        Some(row.get(4)?), row.get(5)?, Some(row.get(6)?),
                    ]),
                )
                .optional()
                .map_err(|error| self.mark_fatal(error))?;
            if let Some(stored) = existing {
                let expected = vec![
                    Some(value.run_id.clone()),
                    Some(value.scope_key.clone()),
                    Some(i64::from(value.session).to_string()),
                    Some(value.tick_id.clone()),
                    Some(u64_text(value.sample_count)),
                    value.applied_reference_bps.map(decimal_text),
                    Some(value.payload_json.clone()),
                ];
                if stored == expected {
                    outcomes.push(LedgerMutationOutcome::AlreadyCommitted);
                    continue;
                }
                // Dropping the transaction rolls back every row of this batch.
                return Err(
                    self.idempotency_fatal("reference snapshot id reused with different payload")
                );
            }
            let changed = transaction
                .execute(
                    "INSERT INTO reference_snapshots(
                     snapshot_id,run_id,scope_key,session,tick_id,sample_count,
                     applied_reference_bps,payload_json) VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
                    params![
                        value.snapshot_id,
                        value.run_id,
                        value.scope_key,
                        value.session,
                        value.tick_id,
                        u64_text(value.sample_count),
                        value.applied_reference_bps.map(decimal_text),
                        value.payload_json
                    ],
                )
                .map_err(|error| self.mark_fatal(error))?;
            outcomes.push(outcome(changed));
        }
        transaction
            .commit()
            .map_err(|error| self.mark_fatal(error))?;
        Ok(outcomes)
    }

    pub fn upsert_opportunity_episode(
        &self,
        value: OpportunityEpisodeRecord,
    ) -> Result<LedgerMutationOutcome, LedgerError> {
        self.ensure_active()?;
        let changed = self
            .connection
            .borrow()
            .execute(
                "INSERT INTO opportunity_episodes(
                 episode_id,run_id,scope_key,direction,status,started_at_ms,ended_at_ms,payload_json)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8)
                 ON CONFLICT(episode_id) DO UPDATE SET
                 status=excluded.status,ended_at_ms=excluded.ended_at_ms,payload_json=excluded.payload_json",
                params![
                    value.episode_id,
                    value.run_id,
                    value.scope_key,
                    value.direction,
                    value.status,
                    value.started_at_ms,
                    value.ended_at_ms,
                    value.payload_json
                ],
            )
            .map_err(|error| self.mark_fatal(error))?;
        Ok(outcome(changed))
    }

    pub fn write_clock_calibration(
        &self,
        value: ClockCalibrationRecord,
    ) -> Result<LedgerMutationOutcome, LedgerError> {
        self.ensure_active()?;
        if value.calibration_id.is_empty()
            || value.run_id.is_empty()
            || value.record_kind.is_empty()
            || value.status.is_empty()
        {
            return Err(LedgerError::Validation(
                "clock calibration identifiers, kind, and status must be non-empty".into(),
            ));
        }
        let connection = self.connection.borrow();
        let existing: Option<Vec<Option<String>>> = connection
            .query_row(
                "SELECT run_id,at_ms,record_kind,host,resolved_ip,status,
                        local_minus_utc_ns,uncertainty_ns,round_trip_ns,detail_json
                 FROM clock_calibrations WHERE calibration_id=?1",
                [&value.calibration_id],
                |row| {
                    Ok(vec![
                        Some(row.get(0)?),
                        Some(row.get::<_, i64>(1)?.to_string()),
                        Some(row.get(2)?),
                        row.get(3)?,
                        row.get(4)?,
                        Some(row.get(5)?),
                        row.get(6)?,
                        row.get(7)?,
                        row.get(8)?,
                        Some(row.get(9)?),
                    ])
                },
            )
            .optional()
            .map_err(|error| self.mark_fatal(error))?;
        let expected = clock_calibration_payload(&value);
        if let Some(stored) = existing {
            return if stored == expected {
                Ok(LedgerMutationOutcome::AlreadyCommitted)
            } else {
                Err(self.idempotency_fatal("clock calibration id reused with different payload"))
            };
        }
        let changed = connection
            .execute(
                "INSERT INTO clock_calibrations(
                    calibration_id,run_id,at_ms,record_kind,host,resolved_ip,status,
                    local_minus_utc_ns,uncertainty_ns,round_trip_ns,detail_json)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
                params![
                    value.calibration_id,
                    value.run_id,
                    value.at_ms,
                    value.record_kind,
                    value.host,
                    value.resolved_ip,
                    value.status,
                    value.local_minus_utc_ns.map(|number| number.to_string()),
                    value.uncertainty_ns.map(u64_text),
                    value.round_trip_ns.map(u64_text),
                    value.detail_json,
                ],
            )
            .map_err(|error| self.mark_fatal(error))?;
        Ok(outcome(changed))
    }

    pub fn clock_calibrations(
        &self,
        run_id: &str,
    ) -> Result<Vec<ClockCalibrationRecord>, LedgerError> {
        let connection = self.connection.borrow();
        let mut statement = connection
            .prepare(
                "SELECT calibration_id,at_ms,record_kind,host,resolved_ip,status,
                        local_minus_utc_ns,uncertainty_ns,round_trip_ns,detail_json
                 FROM clock_calibrations WHERE run_id=?1 ORDER BY at_ms,calibration_id",
            )
            .map_err(Self::standalone_fatal)?;
        let rows = statement
            .query_map([run_id], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, Option<String>>(3)?,
                    row.get::<_, Option<String>>(4)?,
                    row.get::<_, String>(5)?,
                    row.get::<_, Option<String>>(6)?,
                    row.get::<_, Option<String>>(7)?,
                    row.get::<_, Option<String>>(8)?,
                    row.get::<_, String>(9)?,
                ))
            })
            .map_err(Self::standalone_fatal)?;
        rows.map(|row| {
            let (
                calibration_id,
                at_ms,
                record_kind,
                host,
                resolved_ip,
                status,
                local_minus_utc_ns,
                uncertainty_ns,
                round_trip_ns,
                detail_json,
            ) = row.map_err(Self::standalone_fatal)?;
            Ok(ClockCalibrationRecord {
                calibration_id,
                run_id: run_id.into(),
                at_ms,
                record_kind,
                host,
                resolved_ip,
                status,
                local_minus_utc_ns: parse_optional_i128(
                    local_minus_utc_ns,
                    "clock local_minus_utc_ns",
                )?,
                uncertainty_ns: parse_optional_u64(uncertainty_ns, "clock uncertainty_ns")?,
                round_trip_ns: parse_optional_u64(round_trip_ns, "clock round_trip_ns")?,
                detail_json,
            })
        })
        .collect()
    }

    pub fn health_rollup(
        &self,
        value: HealthRollupRecord,
    ) -> Result<LedgerMutationOutcome, LedgerError> {
        self.ensure_active()?;
        let connection = self.connection.borrow();
        let existing: Option<Vec<String>> = connection
            .query_row(
                "SELECT run_id,at_ms,payload_json FROM health_rollups WHERE rollup_id=?1",
                [&value.rollup_id],
                |row| {
                    Ok(vec![
                        row.get(0)?,
                        row.get::<_, i64>(1)?.to_string(),
                        row.get(2)?,
                    ])
                },
            )
            .optional()
            .map_err(|error| self.mark_fatal(error))?;
        if let Some(stored) = existing {
            let expected = vec![
                value.run_id.clone(),
                value.at_ms.to_string(),
                value.payload_json.clone(),
            ];
            return if stored == expected {
                Ok(LedgerMutationOutcome::AlreadyCommitted)
            } else {
                Err(self.idempotency_fatal("health rollup id reused with different payload"))
            };
        }
        let changed = connection
            .execute(
                "INSERT INTO health_rollups(rollup_id,run_id,at_ms,payload_json)
                 VALUES (?1,?2,?3,?4)",
                params![
                    value.rollup_id,
                    value.run_id,
                    value.at_ms,
                    value.payload_json
                ],
            )
            .map_err(|error| self.mark_fatal(error))?;
        Ok(outcome(changed))
    }
}
