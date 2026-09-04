//! Free helpers: validation, codes, cash components, schema DDL.
//! Extracted verbatim from the former monolithic ledger.rs (T18).

use super::*;

#[derive(Clone, Copy)]
pub(super) struct AccountState {
    pub(super) available: Decimal,
    pub(super) reserved: Decimal,
    pub(super) equity: Decimal,
}

pub(super) struct StoredExecutionIntentOwner {
    pub(super) trade_id: String,
    pub(super) venue: i64,
    pub(super) side: i64,
    pub(super) kind: i64,
    pub(super) quantity: String,
    pub(super) deadline_monotonic_ns: String,
    pub(super) status: String,
    pub(super) stablecoin_usd_mode: String,
    pub(super) resolved_at_ms: Option<i64>,
}

pub(super) fn stored_execution_intent_owner(
    connection: &Connection,
    intent_id: &str,
) -> rusqlite::Result<Option<StoredExecutionIntentOwner>> {
    connection
        .query_row(
            "SELECT i.trade_id,i.venue,i.side,i.kind,i.quantity,i.deadline_monotonic_ns,
                    i.status,r.stablecoin_usd_mode,i.resolved_at_ms
             FROM paper_intents i
             JOIN paper_trades t ON t.trade_id=i.trade_id
             JOIN runs r ON r.run_id=t.run_id
             WHERE i.intent_id=?1",
            [intent_id],
            |row| {
                Ok(StoredExecutionIntentOwner {
                    trade_id: row.get(0)?,
                    venue: row.get(1)?,
                    side: row.get(2)?,
                    kind: row.get(3)?,
                    quantity: row.get(4)?,
                    deadline_monotonic_ns: row.get(5)?,
                    status: row.get(6)?,
                    stablecoin_usd_mode: row.get(7)?,
                    resolved_at_ms: row.get(8)?,
                })
            },
        )
        .optional()
}

pub(super) fn validate_execution_attempt_owner(
    attempt: &ExecutionAttemptEvidence,
    owner: &StoredExecutionIntentOwner,
) -> Result<(), LedgerError> {
    if owner.trade_id != attempt.trade_id
        || owner.venue != venue_code(attempt.venue)
        || owner.side != side_code(attempt.side)
        || owner.kind != intent_kind_code(attempt.kind)
        || parse_decimal(&owner.quantity)? != attempt.requested_quantity
        || owner.deadline_monotonic_ns != u64_text(attempt.deadline_monotonic_ns)
        || owner.stablecoin_usd_mode != attempt.stablecoin_usd_mode.as_str()
    {
        return Err(LedgerError::Validation(
            "execution attempt disagrees with owning intent or run".into(),
        ));
    }
    Ok(())
}

pub(super) fn validate_entry(entry: &EntryCommit) -> Result<(), LedgerError> {
    if entry.run_id.is_empty()
        || entry.trade_id.is_empty()
        || entry.episode_id.is_empty()
        || entry.quantity <= Decimal::ZERO
        || entry.left_reserve_usd < Decimal::ZERO
        || entry.right_reserve_usd < Decimal::ZERO
        || entry.intents[0].venue == entry.intents[1].venue
        || entry.intents[0].intent_id == entry.intents[1].intent_id
        || entry.decision.decision_id.is_empty()
        || entry.decision.economic_time_ns != entry.intents[0].t0_monotonic_ns
        || entry.decision.economic_time_ns != entry.intents[1].t0_monotonic_ns
        || entry.decision.wall_time_ms != entry.committed_at_ms
        || entry.decision.scope.ticker != entry.ticker
        || entry.decision.scope.pair.venues() != (entry.intents[0].venue, entry.intents[1].venue)
        || entry.decision.applied_reference_basis_bps != entry.frozen_reference_bps
        || entry.decision.target_quantity != entry.quantity
        || entry.decision.decision_risk_notional_usd != entry.decision_risk_notional_usd
        || !entry.decision.account_available
        || !entry.decision.mutex_available
        || entry.decision.gross_convergence_capture_bps < Decimal::ZERO
        || entry.decision.open_taker_fees_bps < Decimal::ZERO
        || entry.decision.reserved_close_taker_fees_bps < Decimal::ZERO
        || entry.decision.exit_liquidity_reserve_bps < Decimal::ZERO
        || entry.decision.latency_failure_reserve_bps < Decimal::ZERO
        || entry.decision.funding_reserve_bps < Decimal::ZERO
    {
        return Err(LedgerError::Validation(
            "entry fields are inconsistent".into(),
        ));
    }
    let expected_sides = match entry.direction {
        Direction::SellLeftBuyRight => [Side::Sell, Side::Buy],
        Direction::BuyLeftSellRight => [Side::Buy, Side::Sell],
    };
    for (index, expected_side) in expected_sides.into_iter().enumerate() {
        let intent = &entry.intents[index];
        let leg = &entry.decision.legs[index];
        let selected_fx = leg.fx_evidence.selected_rate_usd_per_quote();
        let side_rate_matches = match leg.fx_evidence.public_bid_ask() {
            Some((bid, ask)) => {
                selected_fx
                    == match leg.side {
                        Side::Buy => ask,
                        Side::Sell => bid,
                    }
            }
            None => selected_fx == Decimal::ONE,
        };
        let Some(reproduced_sweep) = reproduce_decision_sweep(leg, selected_fx) else {
            return Err(LedgerError::Validation(format!(
                "entry decision leg {} cannot be reproduced from persisted L2",
                leg.intent_id
            )));
        };
        if leg.vwap_native != reproduced_sweep.vwap_native
            || leg.vwap_usd != reproduced_sweep.vwap_usd
            || leg.notional_native != reproduced_sweep.notional_native
            || leg.notional_usd != reproduced_sweep.notional_usd
            || leg.worst_price_native != reproduced_sweep.worst_price_native
            || leg.limit_price_native != reproduced_sweep.worst_price_native
        {
            return Err(LedgerError::Validation(format!(
                "entry decision leg {} sweep aggregates do not match persisted L2",
                leg.intent_id
            )));
        }
        if intent.kind != IntentKind::Open
            || intent.intent_id != leg.intent_id
            || intent.venue != leg.venue
            || intent.side != leg.side
            || intent.side != expected_side
            || intent.quantity != leg.quantity
            || leg.quantity != entry.quantity
            || leg.bids.is_empty()
            || leg.asks.is_empty()
            || leg.book_health != crate::Health::Healthy
            || leg.book_generation.is_none()
            || leg.book_version == 0
            || leg.book_cursor.is_none()
            || leg.book_admission_time_ns.is_none()
            || leg.quote_asset.trim().is_empty()
            || leg.lot_size <= Decimal::ZERO
            || leg.min_quantity < Decimal::ZERO
            || leg.min_notional_usd < Decimal::ZERO
            || leg.fx_evidence.validate().is_err()
            || leg
                .fx_evidence
                .admission_time()
                .is_some_and(|time| time.0 >= entry.decision.economic_time_ns)
            || leg
                .book_admission_time_ns
                .is_some_and(|time| time >= entry.decision.economic_time_ns)
            || !side_rate_matches
            || leg.vwap_native <= Decimal::ZERO
            || leg.worst_price_native <= Decimal::ZERO
            || leg.limit_price_native != leg.worst_price_native
        {
            return Err(LedgerError::Validation(
                "entry decision leg evidence is inconsistent".into(),
            ));
        }
    }
    Ok(())
}

pub(super) fn validate_execution_attempt(
    attempt: &ExecutionAttemptEvidence,
    fill: Option<&FillRecord>,
) -> Result<(), LedgerError> {
    if attempt.attempt_id != format!("attempt:{}", attempt.intent_id)
        || attempt.intent_id.is_empty()
        || attempt.trade_id.is_empty()
        || attempt.requested_quantity <= Decimal::ZERO
        || (attempt.kind == IntentKind::Open) != attempt.limit_price_native.is_some()
        || attempt
            .limit_price_native
            .is_some_and(|price| price <= Decimal::ZERO)
        || !valid_attempt_levels(&attempt.bids, true)
        || !valid_attempt_levels(&attempt.asks, false)
        || (!attempt.bids.is_empty()
            && !attempt.asks.is_empty()
            && attempt.bids[0].price >= attempt.asks[0].price)
    {
        return Err(LedgerError::Validation(
            "execution attempt identity, order type, or selected book is invalid".into(),
        ));
    }
    if attempt.fx.pair() != crate::pair_for_venue(attempt.venue) {
        return Err(LedgerError::Validation(
            "execution attempt FX pair disagrees with its venue".into(),
        ));
    }

    match attempt.stablecoin_usd_mode {
        StablecoinUsdMode::Parity => {
            if attempt.outcome == ExecutionAttemptOutcome::FxUnavailable
                || !matches!(
                    &attempt.fx,
                    ExecutionAttemptFxState::Evaluated { evidence }
                        if evidence.validate().is_ok()
                            && evidence.mode_str() == StablecoinUsdMode::Parity.as_str()
                            && evidence.selected_rate_usd_per_quote() == Decimal::ONE
                )
            {
                return Err(LedgerError::Validation(
                    "parity execution attempts require exact-one evidence and cannot be FX unavailable"
                        .into(),
                ));
            }
        }
        StablecoinUsdMode::PublicFx => {
            let fx_matches_outcome = match attempt.outcome {
                ExecutionAttemptOutcome::Filled => matches!(
                    &attempt.fx,
                    ExecutionAttemptFxState::Evaluated { evidence }
                        if evidence.validate().is_ok()
                            && evidence.mode_str() == StablecoinUsdMode::PublicFx.as_str()
                ),
                ExecutionAttemptOutcome::LimitFokRejected
                | ExecutionAttemptOutcome::MarketFokRejected
                | ExecutionAttemptOutcome::BookUnavailable
                | ExecutionAttemptOutcome::ContinuityUnavailable => matches!(
                    &attempt.fx,
                    ExecutionAttemptFxState::NotEvaluatedBeforeGate { .. }
                ),
                ExecutionAttemptOutcome::FxUnavailable => {
                    matches!(&attempt.fx, ExecutionAttemptFxState::Unavailable { .. })
                }
            };
            if !fx_matches_outcome {
                return Err(LedgerError::Validation(
                    "public-FX attempt evidence disagrees with the execution gate that resolved it"
                        .into(),
                ));
            }
        }
    }

    let book_state_matches_outcome = match attempt.book_state {
        ExecutionBookState::Unavailable => {
            attempt.outcome == ExecutionAttemptOutcome::BookUnavailable
                && attempt.book_generation.is_none()
                && attempt.book_version.is_none()
                && attempt.book_cursor.is_none()
                && attempt.bids.is_empty()
                && attempt.asks.is_empty()
        }
        ExecutionBookState::ContinuityUnavailable { .. } => {
            attempt.outcome == ExecutionAttemptOutcome::ContinuityUnavailable
                && attempt.book_version.is_some()
        }
        ExecutionBookState::Eligible { health } => {
            matches!(
                attempt.outcome,
                ExecutionAttemptOutcome::Filled
                    | ExecutionAttemptOutcome::LimitFokRejected
                    | ExecutionAttemptOutcome::MarketFokRejected
                    | ExecutionAttemptOutcome::FxUnavailable
            ) && health == Health::Healthy
                && attempt.book_generation.is_some()
                && attempt.book_version.is_some_and(|version| version > 0)
                && attempt.book_cursor.is_some()
                && !attempt.bids.is_empty()
                && !attempt.asks.is_empty()
        }
    };
    if !book_state_matches_outcome {
        return Err(LedgerError::Validation(
            "execution attempt book state, metadata, and outcome disagree".into(),
        ));
    }
    let reproduced = reproduce_attempt_sweep(attempt);
    match attempt.outcome {
        ExecutionAttemptOutcome::Filled => {
            let fill = fill.ok_or_else(|| {
                LedgerError::Validation("filled execution attempt requires a fill".into())
            })?;
            let (consumed_levels, vwap_native, worst_price_native) =
                reproduced.ok_or_else(|| {
                    LedgerError::Validation("filled execution attempt cannot be reproduced".into())
                })?;
            let fx = attempt.fx.evaluated().expect("validated above");
            let notional_native = vwap_native * attempt.requested_quantity;
            let notional_usd = notional_native * fx.selected_rate_usd_per_quote();
            let signed_cash_flow_usd = match attempt.side {
                Side::Buy => -notional_usd,
                Side::Sell => notional_usd,
            };
            if attempt.consumed_levels != consumed_levels
                || attempt.vwap_native != Some(vwap_native)
                || attempt.worst_price_native != Some(worst_price_native)
                || attempt.book_generation.is_none()
                || attempt.book_version.is_none()
                || fill.fill_id != format!("fill:{}", attempt.intent_id)
                || fill.intent_id != attempt.intent_id
                || fill.trade_id != attempt.trade_id
                || fill.kind != attempt.kind
                || fill.venue != attempt.venue
                || fill.side != attempt.side
                || fill.quantity != attempt.requested_quantity
                || fill.vwap_usd != vwap_native * fx.selected_rate_usd_per_quote()
                || fill.notional_usd != notional_usd
                || fill.signed_cash_flow_usd != signed_cash_flow_usd
                || fill.fx_evidence != *fx
                || Some(fill.book_generation) != attempt.book_generation
                || Some(fill.book_version) != attempt.book_version
                || fill.fee_usd < Decimal::ZERO
            {
                return Err(LedgerError::Validation(
                    "fill disagrees with execution attempt evidence".into(),
                ));
            }
        }
        ExecutionAttemptOutcome::LimitFokRejected => {
            if attempt.kind != IntentKind::Open || reproduced.is_some() {
                return Err(LedgerError::Validation(
                    "Limit-FOK rejection evidence is inconsistent".into(),
                ));
            }
            validate_non_fill_attempt(attempt, fill)?;
        }
        ExecutionAttemptOutcome::MarketFokRejected => {
            if attempt.kind == IntentKind::Open || reproduced.is_some() {
                return Err(LedgerError::Validation(
                    "market-FOK rejection evidence is inconsistent".into(),
                ));
            }
            validate_non_fill_attempt(attempt, fill)?;
        }
        ExecutionAttemptOutcome::BookUnavailable => {
            if !attempt.bids.is_empty()
                || !attempt.asks.is_empty()
                || attempt.book_generation.is_some()
                || attempt.book_version.is_some()
                || attempt.book_cursor.is_some()
            {
                return Err(LedgerError::Validation(
                    "book-unavailable attempt must not invent a selected book".into(),
                ));
            }
            validate_non_fill_attempt(attempt, fill)?;
        }
        ExecutionAttemptOutcome::ContinuityUnavailable => validate_non_fill_attempt(attempt, fill)?,
        ExecutionAttemptOutcome::FxUnavailable => {
            if reproduced.is_none() {
                return Err(LedgerError::Validation(
                    "FX-unavailable attempt must preserve a FOK-capable selected book".into(),
                ));
            }
            validate_non_fill_attempt(attempt, fill)?
        }
    }
    Ok(())
}

fn validate_non_fill_attempt(
    attempt: &ExecutionAttemptEvidence,
    fill: Option<&FillRecord>,
) -> Result<(), LedgerError> {
    if fill.is_some()
        || !attempt.consumed_levels.is_empty()
        || attempt.vwap_native.is_some()
        || attempt.worst_price_native.is_some()
    {
        Err(LedgerError::Validation(
            "non-fill execution attempt contains fill-only evidence".into(),
        ))
    } else {
        Ok(())
    }
}

fn valid_attempt_levels(levels: &[Level], descending: bool) -> bool {
    levels
        .iter()
        .all(|level| level.price > Decimal::ZERO && level.quantity > Decimal::ZERO)
        && levels.windows(2).all(|pair| {
            if descending {
                pair[0].price > pair[1].price
            } else {
                pair[0].price < pair[1].price
            }
        })
}

fn reproduce_attempt_sweep(
    attempt: &ExecutionAttemptEvidence,
) -> Option<(Vec<Level>, Decimal, Decimal)> {
    let levels = match attempt.side {
        Side::Buy => &attempt.asks,
        Side::Sell => &attempt.bids,
    };
    let mut remaining = attempt.requested_quantity;
    let mut notional = Decimal::ZERO;
    let mut consumed_levels = Vec::new();
    for level in levels {
        if attempt
            .limit_price_native
            .is_some_and(|limit| match attempt.side {
                Side::Buy => level.price > limit,
                Side::Sell => level.price < limit,
            })
        {
            break;
        }
        let quantity = remaining.min(level.quantity);
        notional += quantity * level.price;
        remaining -= quantity;
        consumed_levels.push(Level::new(level.price, quantity));
        if remaining.is_zero() {
            let worst = level.price;
            return Some((
                consumed_levels,
                notional / attempt.requested_quantity,
                worst,
            ));
        }
    }
    None
}

struct ReproducedSweep {
    vwap_native: Decimal,
    vwap_usd: Decimal,
    notional_native: Decimal,
    notional_usd: Decimal,
    worst_price_native: Decimal,
}

fn reproduce_decision_sweep(
    leg: &EntryDecisionLegEvidence,
    selected_fx: Decimal,
) -> Option<ReproducedSweep> {
    let valid_levels = |levels: &[Level], descending: bool| {
        levels
            .iter()
            .all(|level| level.price > Decimal::ZERO && level.quantity > Decimal::ZERO)
            && levels.windows(2).all(|pair| {
                if descending {
                    pair[0].price > pair[1].price
                } else {
                    pair[0].price < pair[1].price
                }
            })
    };
    if !valid_levels(&leg.bids, true)
        || !valid_levels(&leg.asks, false)
        || leg.bids[0].price >= leg.asks[0].price
    {
        return None;
    }
    let levels = match leg.side {
        Side::Buy => &leg.asks,
        Side::Sell => &leg.bids,
    };
    let mut remaining = leg.quantity;
    let mut notional = Decimal::ZERO;
    let mut worst = None;
    for level in levels {
        if remaining <= Decimal::ZERO {
            break;
        }
        let consumed = remaining.min(level.quantity);
        notional += consumed * level.price;
        remaining -= consumed;
        worst = Some(level.price);
    }
    if remaining > Decimal::ZERO {
        return None;
    }
    worst.map(|worst_price_native| {
        let notional_usd = notional * selected_fx;
        ReproducedSweep {
            vwap_native: notional / leg.quantity,
            vwap_usd: notional_usd / leg.quantity,
            notional_native: notional,
            notional_usd,
            worst_price_native,
        }
    })
}

pub(super) fn ensure_run_exists(
    transaction: &Transaction<'_>,
    run_id: &str,
) -> Result<(), LedgerError> {
    let exists: bool = transaction
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM runs WHERE run_id=?1)",
            [run_id],
            |row| row.get(0),
        )
        .map_err(PaperLedger::standalone_fatal)?;
    if exists {
        Ok(())
    } else {
        Err(LedgerError::NotFound(run_id.into()))
    }
}

pub(super) fn acquire_mutex(
    transaction: &Transaction<'_>,
    entry: &EntryCommit,
    venue: Venue,
) -> Result<(), LedgerError> {
    let changed = transaction.execute(
        "INSERT INTO paper_mutexes(run_id,ticker,venue,owner_trade_id,acquired_at_ms,released_at_ms)
         VALUES (?1,?2,?3,?4,?5,NULL)
         ON CONFLICT(run_id,ticker,venue) DO UPDATE SET owner_trade_id=excluded.owner_trade_id,
         acquired_at_ms=excluded.acquired_at_ms,released_at_ms=NULL
         WHERE paper_mutexes.released_at_ms IS NOT NULL",
        params![entry.run_id, ticker_code(entry.ticker), venue_code(venue), entry.trade_id,
            entry.committed_at_ms],
    ).map_err(PaperLedger::standalone_fatal)?;
    if changed == 1 {
        Ok(())
    } else {
        Err(LedgerError::MutexConflict {
            ticker: entry.ticker,
            venue,
        })
    }
}

pub(super) fn account_state(
    connection: &Connection,
    run_id: &str,
    venue: Venue,
) -> Result<AccountState, LedgerError> {
    let row: Option<(String, String, String)> = connection
        .query_row(
            "SELECT available_usd,reserved_usd,equity_usd FROM account_snapshots
         WHERE run_id=?1 AND venue=?2 ORDER BY rowid DESC LIMIT 1",
            params![run_id, venue_code(venue)],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(PaperLedger::standalone_fatal)?;
    let Some((available, reserved, equity)) = row else {
        return Err(LedgerError::NotFound(format!("account {run_id}/{venue:?}")));
    };
    Ok(AccountState {
        available: parse_decimal(&available)?,
        reserved: parse_decimal(&reserved)?,
        equity: parse_decimal(&equity)?,
    })
}

pub(super) fn trade_cash_components(
    connection: &Connection,
    trade_id: &str,
) -> Result<(BTreeMap<Venue, Decimal>, Decimal, Decimal), LedgerError> {
    let mut by_venue = BTreeMap::new();
    let mut fees = Decimal::ZERO;
    let mut fill_statement = connection
        .prepare("SELECT venue,signed_cash_flow_usd,fee_usd FROM paper_fills WHERE trade_id=?1")
        .map_err(PaperLedger::standalone_fatal)?;
    let fills = fill_statement
        .query_map([trade_id], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })
        .map_err(PaperLedger::standalone_fatal)?;
    for fill in fills {
        let (venue, cash, fee) = fill.map_err(PaperLedger::standalone_fatal)?;
        *by_venue.entry(venue_from_code(venue)?).or_default() += parse_decimal(&cash)?;
        fees += parse_decimal(&fee)?;
    }
    drop(fill_statement);

    let mut cash_events = Decimal::ZERO;
    let mut event_statement = connection
        .prepare("SELECT signed_amount_usd FROM paper_cash_events WHERE trade_id=?1")
        .map_err(PaperLedger::standalone_fatal)?;
    let events = event_statement
        .query_map([trade_id], |row| row.get::<_, String>(0))
        .map_err(PaperLedger::standalone_fatal)?;
    for event in events {
        cash_events += parse_decimal(&event.map_err(PaperLedger::standalone_fatal)?)?;
    }
    Ok((by_venue, fees, cash_events))
}

#[allow(clippy::too_many_arguments)]
pub(super) fn insert_account_snapshot(
    transaction: &Transaction<'_>,
    snapshot_id: &str,
    run_id: &str,
    venue: Venue,
    at_ms: i64,
    available: Decimal,
    reserved: Decimal,
    equity: Decimal,
) -> rusqlite::Result<usize> {
    transaction.execute(
        "INSERT INTO account_snapshots(snapshot_id,run_id,venue,at_ms,available_usd,reserved_usd,equity_usd,mark_status)
         VALUES (?1,?2,?3,?4,?5,?6,?7,'Available')",
        params![snapshot_id, run_id, venue_code(venue), at_ms, decimal_text(available),
            decimal_text(reserved), decimal_text(equity)],
    )
}

pub(super) fn decimal_text(value: Decimal) -> String {
    value.normalize().to_string()
}
pub(super) fn parse_decimal(value: &str) -> Result<Decimal, LedgerError> {
    value
        .parse()
        .map_err(|_| LedgerError::Validation(format!("invalid stored decimal: {value}")))
}
pub(super) fn u64_text(value: u64) -> String {
    value.to_string()
}
pub(super) fn outcome(changed: usize) -> LedgerMutationOutcome {
    if changed == 0 {
        LedgerMutationOutcome::AlreadyCommitted
    } else {
        LedgerMutationOutcome::Committed
    }
}
pub(super) const fn venue_code(value: Venue) -> i64 {
    value as i64
}
pub(super) const fn ticker_code(value: Ticker) -> i64 {
    value as i64
}
pub(super) const fn direction_code(value: Direction) -> i64 {
    value as i64
}
pub(super) const fn side_code(value: Side) -> i64 {
    value as i64
}
pub(super) const fn intent_kind_code(value: IntentKind) -> i64 {
    value as i64
}
pub(super) const fn execution_attempt_outcome_str(value: ExecutionAttemptOutcome) -> &'static str {
    match value {
        ExecutionAttemptOutcome::Filled => "Filled",
        ExecutionAttemptOutcome::LimitFokRejected => "LimitFokRejected",
        ExecutionAttemptOutcome::MarketFokRejected => "MarketFokRejected",
        ExecutionAttemptOutcome::BookUnavailable => "BookUnavailable",
        ExecutionAttemptOutcome::ContinuityUnavailable => "ContinuityUnavailable",
        ExecutionAttemptOutcome::FxUnavailable => "FxUnavailable",
    }
}
pub(super) const fn execution_attempt_failure_reason(
    value: ExecutionAttemptOutcome,
) -> Option<&'static str> {
    match value {
        ExecutionAttemptOutcome::Filled => None,
        ExecutionAttemptOutcome::LimitFokRejected => Some("LimitFokRejected"),
        ExecutionAttemptOutcome::MarketFokRejected => Some("MarketFokRejected"),
        ExecutionAttemptOutcome::BookUnavailable => Some("BookUnavailable"),
        ExecutionAttemptOutcome::ContinuityUnavailable => Some("ContinuityUnavailable"),
        ExecutionAttemptOutcome::FxUnavailable => Some("FxUnavailable"),
    }
}
pub(super) fn venue_from_code(value: i64) -> Result<Venue, LedgerError> {
    match value {
        0 => Ok(Venue::HyperliquidXyz),
        1 => Ok(Venue::LighterStandard),
        2 => Ok(Venue::Grvt),
        _ => Err(LedgerError::Validation("unknown stored venue".into())),
    }
}

pub(super) fn fx_pair_from_code(value: i64) -> Result<FxPair, LedgerError> {
    match value {
        0 => Ok(FxPair::UsdtUsd),
        1 => Ok(FxPair::UsdcUsd),
        _ => Err(LedgerError::Validation("unknown stored FX pair".into())),
    }
}

pub(super) fn stablecoin_mode_from_str(value: &str) -> Result<StablecoinUsdMode, LedgerError> {
    match value {
        "parity" => Ok(StablecoinUsdMode::Parity),
        "public_fx" => Ok(StablecoinUsdMode::PublicFx),
        _ => Err(LedgerError::Validation(format!(
            "invalid stored stablecoin USD mode: {value}"
        ))),
    }
}

pub(super) fn wall_now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| i64::try_from(duration.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or_default()
}

pub(super) const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS runs(run_id TEXT PRIMARY KEY,started_at_ms INTEGER NOT NULL,stopped_at_ms INTEGER,initial_capital_usd TEXT NOT NULL,config_json TEXT NOT NULL,config_hash TEXT NOT NULL,fee_version TEXT NOT NULL,latency_model_version TEXT NOT NULL,reference_model_version TEXT NOT NULL,stablecoin_usd_mode TEXT NOT NULL,effective_model_label TEXT NOT NULL,planned_stop INTEGER NOT NULL,stop_reason TEXT,fatal_message TEXT);
CREATE TABLE IF NOT EXISTS reference_snapshots(snapshot_id TEXT PRIMARY KEY,run_id TEXT NOT NULL,scope_key TEXT NOT NULL,session INTEGER NOT NULL,tick_id TEXT NOT NULL,sample_count TEXT NOT NULL,applied_reference_bps TEXT,payload_json TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS opportunity_episodes(episode_id TEXT PRIMARY KEY,run_id TEXT NOT NULL,scope_key TEXT NOT NULL,direction INTEGER NOT NULL,status TEXT NOT NULL,started_at_ms INTEGER NOT NULL,ended_at_ms INTEGER,payload_json TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS paper_trades(trade_id TEXT PRIMARY KEY,run_id TEXT NOT NULL,episode_id TEXT NOT NULL,ticker INTEGER NOT NULL,direction INTEGER NOT NULL,quantity TEXT NOT NULL,decision_risk_notional_usd TEXT NOT NULL,frozen_reference_bps TEXT NOT NULL,status TEXT NOT NULL,realized_net_pnl_usd TEXT,fees_usd TEXT NOT NULL,left_venue INTEGER NOT NULL,right_venue INTEGER NOT NULL,left_reserve_usd TEXT NOT NULL,right_reserve_usd TEXT NOT NULL,committed_at_ms INTEGER NOT NULL,terminal_at_ms INTEGER,terminal_reason TEXT);
CREATE TABLE IF NOT EXISTS paper_intents(intent_id TEXT PRIMARY KEY,trade_id TEXT NOT NULL,leg_id TEXT NOT NULL,venue INTEGER NOT NULL,side INTEGER NOT NULL,kind INTEGER NOT NULL,quantity TEXT NOT NULL,t0_monotonic_ns TEXT NOT NULL,deadline_monotonic_ns TEXT NOT NULL,configured_latency_ms TEXT NOT NULL,status TEXT NOT NULL,failure_reason TEXT,resolved_at_ms INTEGER);
CREATE TABLE IF NOT EXISTS paper_entry_decisions(decision_id TEXT PRIMARY KEY,trade_id TEXT NOT NULL UNIQUE,run_id TEXT NOT NULL,economic_time_ns TEXT NOT NULL,payload_json TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS paper_entry_decision_legs(intent_id TEXT PRIMARY KEY,decision_id TEXT NOT NULL,trade_id TEXT NOT NULL,venue INTEGER NOT NULL,side INTEGER NOT NULL,limit_price_native TEXT NOT NULL,payload_json TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS paper_fills(fill_id TEXT PRIMARY KEY,intent_id TEXT NOT NULL,trade_id TEXT NOT NULL,venue INTEGER NOT NULL,side INTEGER NOT NULL,kind INTEGER NOT NULL,quantity TEXT NOT NULL,vwap_usd TEXT NOT NULL,notional_usd TEXT NOT NULL,fx_pair INTEGER NOT NULL,fx_version TEXT,fx_rate_usd_per_quote TEXT NOT NULL,fx_evidence_mode TEXT NOT NULL,fx_evidence_json TEXT NOT NULL,signed_cash_flow_usd TEXT NOT NULL,fee_usd TEXT NOT NULL,committed_at_ms INTEGER NOT NULL,book_generation TEXT NOT NULL,book_version TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS paper_execution_attempts(attempt_id TEXT PRIMARY KEY,intent_id TEXT NOT NULL UNIQUE,trade_id TEXT NOT NULL,venue INTEGER NOT NULL,kind INTEGER NOT NULL,outcome TEXT NOT NULL,payload_json TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS paper_cash_events(event_id TEXT PRIMARY KEY,run_id TEXT NOT NULL,trade_id TEXT NOT NULL,venue INTEGER NOT NULL,kind TEXT NOT NULL,signed_amount_usd TEXT NOT NULL,committed_at_ms INTEGER NOT NULL,evidence_status TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS recovery_attributions(attribution_id TEXT PRIMARY KEY,run_id TEXT NOT NULL,trade_id TEXT NOT NULL,failure_detected_at_ms INTEGER NOT NULL,recovery_adverse_usd TEXT,unavailable_reason TEXT,payload_json TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS paper_mutexes(run_id TEXT NOT NULL,ticker INTEGER NOT NULL,venue INTEGER NOT NULL,owner_trade_id TEXT NOT NULL,acquired_at_ms INTEGER NOT NULL,released_at_ms INTEGER,PRIMARY KEY(run_id,ticker,venue));
CREATE TABLE IF NOT EXISTS valuation_snapshots(valuation_id TEXT PRIMARY KEY,run_id TEXT NOT NULL,trade_id TEXT,boundary_time_ms INTEGER NOT NULL,as_of_monotonic_ns TEXT NOT NULL,value_usd TEXT,unavailable_reason TEXT,payload_json TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS account_snapshots(snapshot_id TEXT PRIMARY KEY,run_id TEXT NOT NULL,venue INTEGER NOT NULL,at_ms INTEGER NOT NULL,available_usd TEXT NOT NULL,reserved_usd TEXT NOT NULL,equity_usd TEXT NOT NULL,mark_status TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS health_rollups(rollup_id TEXT PRIMARY KEY,run_id TEXT NOT NULL,at_ms INTEGER NOT NULL,payload_json TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS clock_calibrations(calibration_id TEXT PRIMARY KEY,run_id TEXT NOT NULL,at_ms INTEGER NOT NULL,record_kind TEXT NOT NULL,host TEXT,resolved_ip TEXT,status TEXT NOT NULL,local_minus_utc_ns TEXT,uncertainty_ns TEXT,round_trip_ns TEXT,detail_json TEXT NOT NULL);
"#;

pub(super) const PAPER_FILLS_V2_SCHEMA: &str = "CREATE TABLE paper_fills_v2(fill_id TEXT PRIMARY KEY,intent_id TEXT NOT NULL,trade_id TEXT NOT NULL,venue INTEGER NOT NULL,side INTEGER NOT NULL,kind INTEGER NOT NULL,quantity TEXT NOT NULL,vwap_usd TEXT NOT NULL,notional_usd TEXT NOT NULL,fx_pair INTEGER NOT NULL,fx_version TEXT,fx_rate_usd_per_quote TEXT NOT NULL,fx_evidence_mode TEXT NOT NULL,fx_evidence_json TEXT NOT NULL,signed_cash_flow_usd TEXT NOT NULL,fee_usd TEXT NOT NULL,committed_at_ms INTEGER NOT NULL,book_generation TEXT NOT NULL,book_version TEXT NOT NULL)";
pub(super) fn clock_calibration_payload(value: &ClockCalibrationRecord) -> Vec<Option<String>> {
    vec![
        Some(value.run_id.clone()),
        Some(value.at_ms.to_string()),
        Some(value.record_kind.clone()),
        value.host.clone(),
        value.resolved_ip.clone(),
        Some(value.status.clone()),
        value.local_minus_utc_ns.map(|number| number.to_string()),
        value.uncertainty_ns.map(u64_text),
        value.round_trip_ns.map(u64_text),
        Some(value.detail_json.clone()),
    ]
}

pub(super) fn parse_optional_i128(
    value: Option<String>,
    field: &str,
) -> Result<Option<i128>, LedgerError> {
    value
        .map(|value| {
            value
                .parse()
                .map_err(|error| LedgerError::Validation(format!("invalid {field}: {error}")))
        })
        .transpose()
}

pub(super) fn parse_optional_u64(
    value: Option<String>,
    field: &str,
) -> Result<Option<u64>, LedgerError> {
    value
        .map(|value| {
            value
                .parse()
                .map_err(|error| LedgerError::Validation(format!("invalid {field}: {error}")))
        })
        .transpose()
}

pub(super) fn boundary_trade_value_total(
    connection: &Connection,
    run_id: &str,
    boundary_ms: i64,
) -> Result<Option<Decimal>, LedgerError> {
    type BoundaryTrade = (String, String, Option<String>, Option<i64>, Option<i64>);
    let mut statement = connection
        .prepare(
            "SELECT t.trade_id,t.status,t.realized_net_pnl_usd,t.terminal_at_ms,
                    (SELECT MIN(f.committed_at_ms) FROM paper_fills f WHERE f.trade_id=t.trade_id)
             FROM paper_trades t WHERE t.run_id=?1 ORDER BY t.trade_id",
        )
        .map_err(PaperLedger::standalone_fatal)?;
    let trades = statement
        .query_map([run_id], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
            ))
        })
        .map_err(PaperLedger::standalone_fatal)?;
    let mut total = Decimal::ZERO;
    for trade in trades {
        let (trade_id, status, realized, terminal_at_ms, first_fill_at_ms): BoundaryTrade =
            trade.map_err(PaperLedger::standalone_fatal)?;
        if first_fill_at_ms.is_none_or(|at| at >= boundary_ms) {
            continue;
        }
        if terminal_at_ms.is_some_and(|at| at < boundary_ms) && status != "OpenAtRunEnd" {
            let Some(realized) = realized else {
                return Ok(None);
            };
            total += parse_decimal(&realized)?;
            continue;
        }
        let valuation_boundary = if status == "OpenAtRunEnd" {
            terminal_at_ms
                .filter(|at| *at <= boundary_ms)
                .unwrap_or(boundary_ms)
        } else {
            boundary_ms
        };
        let valuation: Option<(Option<String>, Option<String>)> = connection
            .query_row(
                "SELECT value_usd,unavailable_reason FROM valuation_snapshots
                 WHERE run_id=?1 AND trade_id=?2 AND boundary_time_ms=?3
                 ORDER BY rowid DESC LIMIT 1",
                params![run_id, trade_id, valuation_boundary],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(PaperLedger::standalone_fatal)?;
        let Some((Some(value), None)) = valuation else {
            return Ok(None);
        };
        total += parse_decimal(&value)?;
    }
    Ok(Some(total))
}

pub(super) fn decimal_sum_connection_params(
    connection: &Connection,
    sql: &str,
    query_params: impl rusqlite::Params,
) -> Result<Decimal, LedgerError> {
    let mut statement = connection
        .prepare(sql)
        .map_err(PaperLedger::standalone_fatal)?;
    let values = statement
        .query_map(query_params, |row| row.get::<_, String>(0))
        .map_err(PaperLedger::standalone_fatal)?;
    let mut total = Decimal::ZERO;
    for value in values {
        total += parse_decimal(&value.map_err(PaperLedger::standalone_fatal)?)?;
    }
    Ok(total)
}

pub(super) fn decimal_sum_connection(
    connection: &Connection,
    sql: &str,
) -> Result<Decimal, LedgerError> {
    let mut statement = connection
        .prepare(sql)
        .map_err(PaperLedger::standalone_fatal)?;
    let values = statement
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(PaperLedger::standalone_fatal)?;
    let mut total = Decimal::ZERO;
    for value in values {
        total += parse_decimal(&value.map_err(PaperLedger::standalone_fatal)?)?;
    }
    Ok(total)
}
