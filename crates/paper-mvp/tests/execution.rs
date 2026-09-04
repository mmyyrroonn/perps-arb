use paper_mvp::{
    ns, AsOfBooks, BookKey, BookState, BookUpdate, Direction, EntryCommit, ExecutionActionResult,
    ExecutionActionStatus, ExecutionAttemptFxState, ExecutionAttemptOutcome, ExecutionBookState,
    ExecutionError, ExecutionIntentKind, FxBbo, FxPair, FxValuationEvidence, Health, IntentKind,
    IntentRecord, Level, PaperExecutionPort, PaperLedger, PaperLedgerHandle, PaperReportBuilder,
    RunSpec, Side, StablecoinUsdMode, StablecoinValuator, StateVersion, Ticker, TradeState,
    ValuationStatus, Venue, VenuePricingTerms,
};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::collections::{BTreeMap, BTreeSet};
use tempfile::TempDir;

mod support;

fn ledger() -> (TempDir, PaperLedger) {
    ledger_with_mode(StablecoinUsdMode::PublicFx)
}

fn ledger_with_mode(mode: StablecoinUsdMode) -> (TempDir, PaperLedger) {
    let dir = tempfile::tempdir().unwrap();
    let ledger = PaperLedger::open(dir.path().join("execution.sqlite")).unwrap();
    ledger
        .create_run(RunSpec {
            run_id: "run-x".into(),
            started_at_ms: 0,
            config_json: "{}".into(),
            config_hash: "hash".into(),
            fee_version: "fee".into(),
            latency_model_version: "latency".into(),
            reference_model_version: "reference".into(),
            stablecoin_usd_mode: mode,
            effective_model_label: format!("paper-test+stablecoin:{}", mode.as_str()),
        })
        .unwrap();
    (dir, ledger)
}

fn venue_terms() -> BTreeMap<Venue, VenuePricingTerms> {
    BTreeMap::from([
        (Venue::HyperliquidXyz, VenuePricingTerms::new(dec!(1), 50)),
        (Venue::LighterStandard, VenuePricingTerms::new(dec!(1), 300)),
        (Venue::Grvt, VenuePricingTerms::new(dec!(1), 50)),
    ])
}

fn port() -> (TempDir, PaperExecutionPort) {
    let (dir, ledger) = ledger();
    let mut port = PaperExecutionPort::new(ledger, venue_terms());
    port.record_fx_mark(
        FxPair::UsdcUsd,
        StateVersion(1),
        ns(0),
        None,
        ns(0),
        FxBbo::usd(),
    )
    .unwrap();
    port.record_fx_mark(
        FxPair::UsdtUsd,
        StateVersion(1),
        ns(0),
        None,
        ns(0),
        FxBbo::usd(),
    )
    .unwrap();
    (dir, port)
}

fn parity_port() -> (TempDir, PaperExecutionPort) {
    let (dir, ledger) = ledger_with_mode(StablecoinUsdMode::Parity);
    let valuator = StablecoinValuator::new(StablecoinUsdMode::Parity);
    let port = PaperExecutionPort::with_valuator(ledger, venue_terms(), valuator);
    (dir, port)
}

#[test]
fn writer_ack_precedes_execution_state_publication() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("writer-execution.sqlite");
    let handle = PaperLedgerHandle::writer_with_test_commit_delay(
        &path,
        std::time::Duration::from_millis(600),
    )
    .unwrap();
    handle
        .create_run(RunSpec {
            run_id: "run-x".into(),
            started_at_ms: 0,
            config_json: "{}".into(),
            config_hash: "hash".into(),
            fee_version: "fee".into(),
            latency_model_version: "latency".into(),
            reference_model_version: "reference".into(),
            stablecoin_usd_mode: StablecoinUsdMode::PublicFx,
            effective_model_label: "writer-ack+stablecoin:public_fx".into(),
        })
        .unwrap();
    let mut port = PaperExecutionPort::with_ledger_handle(
        handle.clone_writer().unwrap(),
        venue_terms(),
        StablecoinValuator::new(StablecoinUsdMode::PublicFx),
    );
    let (result_tx, result_rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let result = port.commit_entry(entry());
        result_tx.send((result, port)).unwrap();
    });

    assert!(
        result_rx
            .recv_timeout(std::time::Duration::from_millis(100))
            .is_err(),
        "execution state must remain behind the durable mutation acknowledgement"
    );
    let (result, port) = result_rx
        .recv_timeout(std::time::Duration::from_secs(2))
        .unwrap();
    result.unwrap();
    assert_eq!(
        port.trade("trade-x").unwrap().state,
        TradeState::PendingEntry
    );
    let reopened = PaperLedger::open(&path).unwrap();
    assert_eq!(reopened.trade_count().unwrap(), 1);
    drop(reopened);
    handle.shutdown().unwrap();
}

#[test]
fn fx_marks_are_pruned_to_the_retention_window() {
    let (_dir, mut port) = port();
    // One mark per second for ten minutes: advancing the completed-query floor
    // keeps only the final ~10s while a new admission alone cannot prune.
    for second in 1..=600_u64 {
        port.record_fx_mark(
            FxPair::UsdcUsd,
            StateVersion(second),
            ns(second * 1_000_000_000),
            None,
            ns(second * 1_000_000_000),
            FxBbo::usd(),
        )
        .unwrap();
    }
    port.commit_completed_fx_query_floor(ns(600_000_000_000))
        .unwrap();
    let retained = port.fx_mark_count(FxPair::UsdcUsd);
    assert!(
        (2..=12).contains(&retained),
        "retention window should keep ~10s of marks, got {retained}"
    );
    // Per-pair anchoring never advances past that pair's newest admission.
    assert_eq!(port.fx_mark_count(FxPair::UsdtUsd), 1);
    assert!(matches!(
        port.commit_completed_fx_query_floor(ns(599_000_000_000)),
        Err(ExecutionError::InvalidState)
    ));
    assert_eq!(port.fx_mark_count(FxPair::UsdcUsd), retained);
}

#[test]
fn overdue_boundary_valuation_keeps_preboundary_fx_after_new_mark_arrives() {
    let (_dir, mut port) = port();
    let books = open_trade(&mut port);
    let boundary = ns(4_000_000_000);
    let preboundary = ns(boundary.0 - 1_000_000);
    port.record_fx_mark(
        FxPair::UsdcUsd,
        StateVersion(2),
        preboundary,
        None,
        preboundary,
        FxBbo::usd(),
    )
    .unwrap();

    // Simulate an event-loop stall: a much newer mark is ingested before the
    // overdue strict-before boundary query executes.
    port.record_fx_mark(
        FxPair::UsdcUsd,
        StateVersion(3),
        ns(20_000_000_000),
        None,
        ns(20_000_000_000),
        FxBbo::usd(),
    )
    .unwrap();

    let valuation = port
        .valuation_at("trade-x", boundary, &books, &all_ws_eligible_books(), true)
        .unwrap();
    assert_eq!(
        valuation.status,
        ValuationStatus::Available,
        "new admission must not prune FX required by an overdue boundary query"
    );
}

#[test]
fn valuation_at_completed_fx_query_floor_is_allowed_and_before_is_rejected() {
    let (_dir, mut port) = port();
    let books = open_trade(&mut port);
    port.commit_completed_fx_query_floor(ns(1_000_000_000))
        .unwrap();

    let at_floor = port
        .valuation_at(
            "trade-x",
            ns(1_000_000_000),
            &books,
            &all_ws_eligible_books(),
            false,
        )
        .unwrap();
    assert_eq!(at_floor.status, ValuationStatus::Available);

    assert!(matches!(
        port.valuation_at(
            "trade-x",
            ns(999_000_000),
            &books,
            &all_ws_eligible_books(),
            false,
        ),
        Err(ExecutionError::InvalidState)
    ));
}

fn entry() -> EntryCommit {
    let intents = [
        IntentRecord {
            intent_id: "entry-a".into(),
            leg_id: "a".into(),
            venue: Venue::HyperliquidXyz,
            side: Side::Sell,
            kind: IntentKind::Open,
            quantity: dec!(10),
            t0_monotonic_ns: 1,
            deadline_monotonic_ns: 50_000_000,
            configured_latency_ms: 50,
        },
        IntentRecord {
            intent_id: "entry-b".into(),
            leg_id: "b".into(),
            venue: Venue::LighterStandard,
            side: Side::Buy,
            kind: IntentKind::Open,
            quantity: dec!(10),
            t0_monotonic_ns: 1,
            deadline_monotonic_ns: 300_000_000,
            configured_latency_ms: 300,
        },
    ];
    EntryCommit {
        run_id: "run-x".into(),
        episode_id: "ep-x".into(),
        trade_id: "trade-x".into(),
        ticker: Ticker::Nvda,
        direction: Direction::SellLeftBuyRight,
        quantity: dec!(10),
        decision_risk_notional_usd: dec!(1_000),
        frozen_reference_bps: Decimal::ZERO,
        committed_at_ms: 1,
        left_reserve_usd: dec!(1_100),
        right_reserve_usd: dec!(1_100),
        decision: support::entry_decision(
            "trade-x",
            Ticker::Nvda,
            Direction::SellLeftBuyRight,
            dec!(10),
            dec!(1_000),
            Decimal::ZERO,
            1,
            &intents,
        ),
        intents,
    }
}

fn parity_entry() -> EntryCommit {
    let mut entry = entry();
    for leg in &mut entry.decision.legs {
        leg.fx_evidence = FxValuationEvidence::Parity {
            pair: match leg.venue {
                Venue::HyperliquidXyz | Venue::LighterStandard => FxPair::UsdcUsd,
                Venue::Grvt => FxPair::UsdtUsd,
            },
            selected_rate_usd_per_quote: Decimal::ONE,
        };
    }
    entry
}

#[test]
fn parity_entry_normal_exit_valuation_fees_reserves_and_reconciliation_need_no_public_fx() {
    let (_dir, mut port) = parity_port();
    port.commit_entry(parity_entry()).unwrap();
    let books = entry_books(dec!(100));

    for intent_id in ["entry-a", "entry-b"] {
        assert_eq!(
            execute_due(&mut port, intent_id, &books).unwrap().status,
            ExecutionActionStatus::Filled
        );
        let evidence = port
            .ledger()
            .fill_fx_evidence(&format!("fill:{intent_id}"))
            .unwrap()
            .unwrap();
        assert!(matches!(evidence, FxValuationEvidence::Parity { .. }));
        assert_eq!(evidence.selected_rate_usd_per_quote(), Decimal::ONE);
    }
    assert_eq!(port.trade("trade-x").unwrap().fees_usd, dec!(0.19));
    assert_eq!(
        port.valuation_at(
            "trade-x",
            ns(350_000_000),
            &books,
            &all_ws_eligible_books(),
            false,
        )
        .unwrap()
        .status,
        ValuationStatus::Available
    );

    assert!(port
        .signal_exit("trade-x", Decimal::ZERO, ns(400_000_000))
        .unwrap());
    let exit_ids: Vec<_> = port
        .pending_intents("trade-x")
        .filter(|intent| intent.kind == ExecutionIntentKind::Exit)
        .map(|intent| intent.id.clone())
        .collect();
    for intent_id in exit_ids {
        assert_eq!(
            execute_due(&mut port, &intent_id, &books).unwrap().status,
            ExecutionActionStatus::Filled
        );
        let evidence = port
            .ledger()
            .fill_fx_evidence(&format!("fill:{intent_id}"))
            .unwrap()
            .unwrap();
        assert_eq!(evidence.selected_rate_usd_per_quote(), Decimal::ONE);
    }
    assert_eq!(port.trade("trade-x").unwrap().state, TradeState::Flat);
    assert_eq!(
        port.ledger().total_reserved("run-x").unwrap(),
        Decimal::ZERO
    );
    port.ledger()
        .mark_run_stopped_at("run-x", true, "duration", 1_000)
        .unwrap();
    let report = PaperReportBuilder::from_ledger(port.ledger().inline_ledger().unwrap())
        .run_report()
        .unwrap();
    assert_eq!(report.model.reconciliation, "PASS");
    assert_eq!(report.model.fx_unavailable_count, 0);
}

#[test]
fn invalidated_edge_schedules_a_reduce_only_exit_for_an_open_trade() {
    let (_dir, mut port) = port();
    open_trade(&mut port);

    assert!(port
        .signal_exit_if_edge_invalid("trade-x", ns(500_000_000))
        .unwrap());
    assert_eq!(
        port.pending_intents("trade-x")
            .filter(|intent| intent.kind == ExecutionIntentKind::Exit)
            .count(),
        2
    );
    assert_eq!(
        port.trade("trade-x").unwrap().state,
        TradeState::ExitPending
    );
}

#[test]
fn parity_recovery_fill_uses_exact_one_without_public_fx() {
    let (_dir, mut port) = parity_port();
    port.commit_entry(parity_entry()).unwrap();
    let books = entry_books(dec!(1));
    assert_eq!(
        execute_due(&mut port, "entry-a", &books).unwrap().status,
        ExecutionActionStatus::Filled
    );
    assert_eq!(
        execute_due(&mut port, "entry-b", &books).unwrap().status,
        ExecutionActionStatus::LimitFokRejected
    );
    let recovery_id = port
        .pending_intents("trade-x")
        .find(|intent| intent.kind == ExecutionIntentKind::Recovery)
        .unwrap()
        .id
        .clone();
    assert_eq!(
        execute_due(&mut port, &recovery_id, &books).unwrap().status,
        ExecutionActionStatus::Filled
    );
    let evidence = port
        .ledger()
        .fill_fx_evidence(&format!("fill:{recovery_id}"))
        .unwrap()
        .unwrap();
    assert_eq!(evidence.selected_rate_usd_per_quote(), Decimal::ONE);
    assert_eq!(
        port.trade("trade-x").unwrap().state,
        TradeState::FlatRecovered
    );
}

#[test]
fn execution_attempt_evidence_survives_reopen_for_entry_rejection_and_recovery() {
    let (dir, mut port) = parity_port();
    port.commit_entry(parity_entry()).unwrap();
    let books = entry_books(dec!(1));

    assert_eq!(
        execute_due(&mut port, "entry-a", &books).unwrap().status,
        ExecutionActionStatus::Filled
    );
    assert_eq!(
        execute_due(&mut port, "entry-b", &books).unwrap().status,
        ExecutionActionStatus::LimitFokRejected
    );
    let recovery_id = port
        .pending_intents("trade-x")
        .find(|intent| intent.kind == ExecutionIntentKind::Recovery)
        .unwrap()
        .id
        .clone();
    assert_eq!(
        execute_due(&mut port, &recovery_id, &books).unwrap().status,
        ExecutionActionStatus::Filled
    );
    drop(port);

    let ledger = PaperLedger::open(dir.path().join("execution.sqlite")).unwrap();
    let entry_fill = ledger
        .execution_attempt("attempt:entry-a")
        .unwrap()
        .unwrap();
    assert_eq!(entry_fill.intent_id, "entry-a");
    assert_eq!(entry_fill.trade_id, "trade-x");
    assert_eq!(entry_fill.kind, IntentKind::Open);
    assert_eq!(entry_fill.venue, Venue::HyperliquidXyz);
    assert_eq!(entry_fill.side, Side::Sell);
    assert_eq!(entry_fill.deadline_monotonic_ns, 50_000_000);
    assert_eq!(entry_fill.book_generation, Some(1));
    assert_eq!(entry_fill.book_version, Some(1));
    assert_eq!(entry_fill.book_cursor, Some(1));
    assert_eq!(entry_fill.bids, vec![Level::new(dec!(100), dec!(100))]);
    assert_eq!(entry_fill.asks, vec![Level::new(dec!(101), dec!(100))]);
    assert_eq!(entry_fill.requested_quantity, dec!(10));
    assert_eq!(entry_fill.limit_price_native, Some(dec!(100)));
    assert_eq!(
        entry_fill.consumed_levels,
        vec![Level::new(dec!(100), dec!(10))]
    );
    assert_eq!(entry_fill.vwap_native, Some(dec!(100)));
    assert_eq!(entry_fill.worst_price_native, Some(dec!(100)));
    assert_eq!(entry_fill.stablecoin_usd_mode, StablecoinUsdMode::Parity);
    assert_eq!(
        entry_fill.fx,
        ExecutionAttemptFxState::Evaluated {
            evidence: FxValuationEvidence::Parity {
                pair: FxPair::UsdcUsd,
                selected_rate_usd_per_quote: Decimal::ONE,
            }
        }
    );
    assert_eq!(entry_fill.outcome, ExecutionAttemptOutcome::Filled);
    assert_eq!(
        entry_fill.book_state,
        ExecutionBookState::Eligible {
            health: Health::Healthy
        }
    );
    assert!(entry_fill.grvt_bundle_ids.is_empty());

    let rejected = ledger
        .execution_attempt("attempt:entry-b")
        .unwrap()
        .unwrap();
    assert_eq!(rejected.outcome, ExecutionAttemptOutcome::LimitFokRejected);
    assert_eq!(
        rejected.book_state,
        ExecutionBookState::Eligible {
            health: Health::Healthy
        }
    );
    assert_eq!(rejected.bids, vec![Level::new(dec!(89), dec!(100))]);
    assert_eq!(rejected.asks, vec![Level::new(dec!(90), dec!(1))]);
    assert_eq!(rejected.requested_quantity, dec!(10));
    assert_eq!(rejected.limit_price_native, Some(dec!(100)));
    assert!(rejected.consumed_levels.is_empty());
    assert_eq!(rejected.vwap_native, None);
    assert_eq!(rejected.worst_price_native, None);
    assert_eq!(
        rejected
            .fx
            .evaluated()
            .unwrap()
            .selected_rate_usd_per_quote(),
        Decimal::ONE
    );
    assert!(matches!(
        rejected.fx,
        ExecutionAttemptFxState::Evaluated {
            evidence: FxValuationEvidence::Parity { .. }
        }
    ));

    let recovery = ledger
        .execution_attempt(&format!("attempt:{recovery_id}"))
        .unwrap()
        .unwrap();
    assert_eq!(recovery.kind, IntentKind::Recovery);
    assert_eq!(
        recovery.book_state,
        ExecutionBookState::Eligible {
            health: Health::Healthy
        }
    );
    assert_eq!(recovery.limit_price_native, None);
    assert_eq!(recovery.outcome, ExecutionAttemptOutcome::Filled);
    assert_eq!(
        recovery.consumed_levels,
        vec![Level::new(dec!(101), dec!(10))]
    );
    assert_eq!(recovery.vwap_native, Some(dec!(101)));
    assert_eq!(recovery.worst_price_native, Some(dec!(101)));
    assert_eq!(ledger.execution_attempt_count().unwrap(), 3);
}

#[test]
fn execution_attempt_evidence_survives_reopen_for_exit_fill_and_market_rejection() {
    let (dir, mut port) = port();
    let books = open_trade(&mut port);
    assert!(port
        .signal_exit("trade-x", Decimal::ZERO, ns(400_000_000))
        .unwrap());
    let exits: Vec<_> = port
        .pending_intents("trade-x")
        .filter(|intent| intent.kind == ExecutionIntentKind::Exit)
        .map(|intent| (intent.id.clone(), intent.venue, intent.deadline))
        .collect();
    let mut exit_books = books;
    record_book(
        &mut exit_books,
        Venue::LighterStandard,
        650_000_000,
        dec!(89),
        dec!(1),
        dec!(90),
        dec!(100),
    );
    let (filled_id, _, filled_deadline) = exits
        .iter()
        .find(|(_, venue, _)| *venue == Venue::HyperliquidXyz)
        .unwrap();
    assert_eq!(
        port.execute_due_action(
            filled_id,
            *filled_deadline,
            &exit_books,
            &all_ws_eligible_books(),
        )
        .unwrap()
        .status,
        ExecutionActionStatus::Filled
    );
    let (rejected_id, _, rejected_deadline) = exits
        .iter()
        .find(|(_, venue, _)| *venue == Venue::LighterStandard)
        .unwrap();
    assert_eq!(
        port.execute_due_action(
            rejected_id,
            *rejected_deadline,
            &exit_books,
            &all_ws_eligible_books(),
        )
        .unwrap()
        .status,
        ExecutionActionStatus::FokRejected
    );
    drop(port);

    let ledger = PaperLedger::open(dir.path().join("execution.sqlite")).unwrap();
    let filled = ledger
        .execution_attempt(&format!("attempt:{filled_id}"))
        .unwrap()
        .unwrap();
    assert_eq!(filled.kind, IntentKind::Close);
    assert_eq!(filled.outcome, ExecutionAttemptOutcome::Filled);
    assert_eq!(
        filled.book_state,
        ExecutionBookState::Eligible {
            health: Health::Healthy
        }
    );
    assert_eq!(filled.limit_price_native, None);
    assert_eq!(
        filled.consumed_levels,
        vec![Level::new(dec!(101), dec!(10))]
    );
    assert_eq!(filled.vwap_native, Some(dec!(101)));
    assert_eq!(filled.worst_price_native, Some(dec!(101)));

    let rejected = ledger
        .execution_attempt(&format!("attempt:{rejected_id}"))
        .unwrap()
        .unwrap();
    assert_eq!(rejected.kind, IntentKind::Close);
    assert_eq!(rejected.outcome, ExecutionAttemptOutcome::MarketFokRejected);
    assert_eq!(
        rejected.book_state,
        ExecutionBookState::Eligible {
            health: Health::Healthy
        }
    );
    assert_eq!(rejected.bids, vec![Level::new(dec!(89), dec!(1))]);
    assert_eq!(rejected.asks, vec![Level::new(dec!(90), dec!(100))]);
    assert!(rejected.consumed_levels.is_empty());
    assert_eq!(rejected.vwap_native, None);
    assert_eq!(rejected.worst_price_native, None);
    assert!(matches!(
        rejected.fx,
        ExecutionAttemptFxState::NotEvaluatedBeforeGate { .. }
    ));
}

#[test]
fn execution_attempt_evidence_distinguishes_book_continuity_and_fx_unavailable() {
    let (_book_dir, mut book_port) = parity_port();
    book_port.commit_entry(parity_entry()).unwrap();
    let empty_books = AsOfBooks::new(ns(2_000_000_000));
    assert_eq!(
        book_port
            .execute_due_action(
                "entry-a",
                ns(50_000_000),
                &empty_books,
                &all_ws_eligible_books(),
            )
            .unwrap()
            .status,
        ExecutionActionStatus::BookUnavailable
    );
    let book_missing = book_port
        .ledger()
        .execution_attempt("attempt:entry-a")
        .unwrap()
        .unwrap();
    assert_eq!(
        book_missing.outcome,
        ExecutionAttemptOutcome::BookUnavailable
    );
    assert_eq!(book_missing.book_state, ExecutionBookState::Unavailable);
    assert_eq!(book_missing.book_generation, None);
    assert_eq!(book_missing.book_version, None);
    assert_eq!(book_missing.book_cursor, None);
    assert!(book_missing.bids.is_empty());
    assert!(book_missing.asks.is_empty());
    assert!(matches!(
        book_missing.fx,
        ExecutionAttemptFxState::Evaluated {
            evidence: FxValuationEvidence::Parity { .. }
        }
    ));

    let (_continuity_dir, mut continuity_port) = parity_port();
    continuity_port.commit_entry(parity_entry()).unwrap();
    let selected_books = entry_books(dec!(100));
    assert_eq!(
        continuity_port
            .execute_due_action("entry-a", ns(50_000_000), &selected_books, &BTreeSet::new(),)
            .unwrap()
            .status,
        ExecutionActionStatus::WsContinuityUnavailable
    );
    let continuity = continuity_port
        .ledger()
        .execution_attempt("attempt:entry-a")
        .unwrap()
        .unwrap();
    assert_eq!(
        continuity.outcome,
        ExecutionAttemptOutcome::ContinuityUnavailable
    );
    assert_eq!(
        continuity.book_state,
        ExecutionBookState::ContinuityUnavailable {
            health: Health::Healthy
        }
    );
    assert_eq!(continuity.bids, vec![Level::new(dec!(100), dec!(100))]);
    assert_eq!(continuity.asks, vec![Level::new(dec!(101), dec!(100))]);

    let (_fx_dir, ledger) = ledger();
    let mut fx_port = PaperExecutionPort::new(ledger, venue_terms());
    fx_port.commit_entry(entry()).unwrap();
    assert_eq!(
        execute_due(&mut fx_port, "entry-a", &selected_books)
            .unwrap()
            .status,
        ExecutionActionStatus::FxUnavailable
    );
    let fx_missing = fx_port
        .ledger()
        .execution_attempt("attempt:entry-a")
        .unwrap()
        .unwrap();
    assert_eq!(fx_missing.outcome, ExecutionAttemptOutcome::FxUnavailable);
    assert_eq!(
        fx_missing.book_state,
        ExecutionBookState::Eligible {
            health: Health::Healthy
        }
    );
    assert_eq!(fx_missing.bids, vec![Level::new(dec!(100), dec!(100))]);
    assert_eq!(fx_missing.asks, vec![Level::new(dec!(101), dec!(100))]);
    assert!(matches!(
        fx_missing.fx,
        ExecutionAttemptFxState::Unavailable { .. }
    ));
}

#[test]
fn execution_failure_precedence_is_book_then_continuity_then_fok_then_fx() {
    let empty_books = AsOfBooks::new(ns(2_000_000_000));
    let selected_books = entry_books(dec!(100));

    let (_book_dir, book_ledger) = ledger();
    let mut book_port = PaperExecutionPort::new(book_ledger, venue_terms());
    book_port.commit_entry(entry()).unwrap();
    assert_eq!(
        book_port
            .execute_due_action(
                "entry-a",
                ns(50_000_000),
                &empty_books,
                &all_ws_eligible_books(),
            )
            .unwrap()
            .status,
        ExecutionActionStatus::BookUnavailable
    );

    let (_continuity_dir, continuity_ledger) = ledger();
    let mut continuity_port = PaperExecutionPort::new(continuity_ledger, venue_terms());
    continuity_port.commit_entry(entry()).unwrap();
    assert_eq!(
        continuity_port
            .execute_due_action("entry-a", ns(50_000_000), &selected_books, &BTreeSet::new(),)
            .unwrap()
            .status,
        ExecutionActionStatus::WsContinuityUnavailable
    );

    let (_fok_dir, fok_ledger) = ledger();
    let mut fok_port = PaperExecutionPort::new(fok_ledger, venue_terms());
    fok_port.commit_entry(entry()).unwrap();
    let insufficient_books = entry_books(dec!(1));
    assert_eq!(
        fok_port
            .execute_due_action(
                "entry-b",
                ns(300_000_000),
                &insufficient_books,
                &all_ws_eligible_books(),
            )
            .unwrap()
            .status,
        ExecutionActionStatus::LimitFokRejected
    );

    let (_fx_dir, fx_ledger) = ledger();
    let mut fx_port = PaperExecutionPort::new(fx_ledger, venue_terms());
    fx_port.commit_entry(entry()).unwrap();
    assert_eq!(
        fx_port
            .execute_due_action(
                "entry-a",
                ns(50_000_000),
                &selected_books,
                &all_ws_eligible_books(),
            )
            .unwrap()
            .status,
        ExecutionActionStatus::FxUnavailable
    );
}

#[test]
fn parity_funding_converts_native_settlement_mark_at_exact_one() {
    let (_dir, mut port) = parity_port();
    port.commit_entry(parity_entry()).unwrap();
    let books = entry_books(dec!(100));
    execute_due(&mut port, "entry-a", &books).unwrap();
    execute_due(&mut port, "entry-b", &books).unwrap();

    let amount = port
        .record_funding(
            "trade-x",
            Venue::HyperliquidXyz,
            Some(dec!(100)),
            Some(dec!(0.001)),
            ns(350_000_000),
            350,
        )
        .unwrap();
    assert_eq!(amount, Some(dec!(1)));
    assert_eq!(
        port.trade("trade-x").unwrap().funding_cash_flow_usd,
        dec!(1)
    );
    let report = PaperReportBuilder::from_ledger(port.ledger().inline_ledger().unwrap())
        .run_report()
        .unwrap();
    assert_eq!(report.model.funding_unavailable_count, 0);
}

#[test]
fn public_fx_funding_direction_uses_ask_for_payments_and_bid_for_receipts() {
    for (venue, rate, expected) in [
        (Venue::LighterStandard, dec!(0.001), dec!(-1.01)),
        (Venue::LighterStandard, dec!(-0.001), dec!(0.99)),
        (Venue::HyperliquidXyz, dec!(0.001), dec!(0.99)),
        (Venue::HyperliquidXyz, dec!(-0.001), dec!(-1.01)),
    ] {
        let (_dir, mut port) = port();
        port.record_fx_mark(
            FxPair::UsdcUsd,
            StateVersion(2),
            ns(0),
            Some(0),
            ns(0),
            FxBbo::new(dec!(0.99), dec!(1.01)),
        )
        .unwrap();
        open_trade(&mut port);

        let amount = port
            .record_funding(
                "trade-x",
                venue,
                Some(dec!(100)),
                Some(rate),
                ns(350_000_000),
                350,
            )
            .unwrap();
        assert_eq!(amount, Some(expected), "venue={venue:?} rate={rate}");
        let report = PaperReportBuilder::from_ledger(port.ledger().inline_ledger().unwrap())
            .run_report()
            .unwrap();
        assert_eq!(report.model.funding_unavailable_count, 0);
    }
}

#[test]
fn parity_funding_direction_keeps_all_signed_combinations_at_exact_one() {
    for (venue, rate, expected) in [
        (Venue::LighterStandard, dec!(0.001), dec!(-1)),
        (Venue::LighterStandard, dec!(-0.001), dec!(1)),
        (Venue::HyperliquidXyz, dec!(0.001), dec!(1)),
        (Venue::HyperliquidXyz, dec!(-0.001), dec!(-1)),
    ] {
        let (_dir, mut port) = parity_port();
        port.commit_entry(parity_entry()).unwrap();
        let books = entry_books(dec!(100));
        execute_due(&mut port, "entry-a", &books).unwrap();
        execute_due(&mut port, "entry-b", &books).unwrap();

        let amount = port
            .record_funding(
                "trade-x",
                venue,
                Some(dec!(100)),
                Some(rate),
                ns(350_000_000),
                350,
            )
            .unwrap();
        assert_eq!(amount, Some(expected), "venue={venue:?} rate={rate}");
        let report = PaperReportBuilder::from_ledger(port.ledger().inline_ledger().unwrap())
            .run_report()
            .unwrap();
        assert_eq!(report.model.funding_unavailable_count, 0);
    }
}

#[test]
fn parity_bypasses_marks_while_public_fx_preserves_stale_failure() {
    let parity = StablecoinValuator::new(StablecoinUsdMode::Parity);
    let parity_evidence = parity
        .evidence_at(
            Venue::Grvt,
            Side::Buy,
            ns(20_000_000_000),
            true,
            ns(5_000_000_000),
        )
        .unwrap();
    assert_eq!(parity_evidence.selected_rate_usd_per_quote(), Decimal::ONE);

    let public = StablecoinValuator::new(StablecoinUsdMode::PublicFx);
    public
        .record_public_mark(
            FxPair::UsdtUsd,
            StateVersion(1),
            ns(1),
            Some(1),
            ns(1),
            FxBbo::new(dec!(0.99), dec!(1.01)),
        )
        .unwrap();
    assert!(public
        .evidence_at(
            Venue::Grvt,
            Side::Buy,
            ns(20_000_000_000),
            true,
            ns(5_000_000_000),
        )
        .is_err());
}

#[test]
fn entry_commit_emits_each_pending_leg_once_for_event_time_scheduling() {
    let (_dir, mut port) = port();
    port.commit_entry(entry()).unwrap();

    let actions = port.drain_scheduled_actions();
    assert_eq!(actions.len(), 2);
    assert_eq!(actions[0].intent_id, "entry-a");
    assert_eq!(actions[0].kind, ExecutionIntentKind::Entry);
    assert_eq!(actions[0].deadline, ns(50_000_000));
    assert_eq!(actions[1].intent_id, "entry-b");
    assert_eq!(actions[1].deadline, ns(300_000_000));
    assert!(port.drain_scheduled_actions().is_empty());
}

#[test]
fn entry_legging_failure_emits_one_recovery_action_at_its_own_deadline() {
    let (_dir, mut port) = port();
    port.commit_entry(entry()).unwrap();
    assert_eq!(port.drain_scheduled_actions().len(), 2);

    let books = entry_books(dec!(1));
    execute_due(&mut port, "entry-a", &books).unwrap();
    execute_due(&mut port, "entry-b", &books).unwrap();

    let actions = port.drain_scheduled_actions();
    assert_eq!(actions.len(), 1);
    assert_eq!(actions[0].kind, ExecutionIntentKind::Recovery);
    assert_eq!(actions[0].deadline, ns(350_000_000));
    assert!(port.drain_scheduled_actions().is_empty());
}

#[test]
fn exit_signal_emits_each_close_leg_once_at_its_own_deadline() {
    let (_dir, mut port) = port();
    port.commit_entry(entry()).unwrap();
    assert_eq!(port.drain_scheduled_actions().len(), 2);
    let books = entry_books(dec!(100));
    execute_due(&mut port, "entry-a", &books).unwrap();
    execute_due(&mut port, "entry-b", &books).unwrap();

    assert!(port
        .signal_exit("trade-x", Decimal::ZERO, ns(400_000_000))
        .unwrap());
    let actions = port.drain_scheduled_actions();
    assert_eq!(actions.len(), 2);
    assert_eq!(actions[0].kind, ExecutionIntentKind::Exit);
    assert_eq!(actions[0].deadline, ns(450_000_000));
    assert_eq!(actions[1].deadline, ns(700_000_000));
    assert!(port.drain_scheduled_actions().is_empty());
}

#[test]
fn pending_book_pin_requests_are_deterministic_and_resolved_intents_disappear() {
    let (_dir, mut port) = port();
    port.commit_entry(entry()).unwrap();

    let requests = port.pending_book_pin_requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].intent_id, "entry-a");
    assert_eq!(
        requests[0].key,
        BookKey::new(Venue::HyperliquidXyz, Ticker::Nvda)
    );
    assert_eq!(requests[0].deadline, ns(50_000_000));
    assert_eq!(requests[1].intent_id, "entry-b");
    assert_eq!(
        requests[1].key,
        BookKey::new(Venue::LighterStandard, Ticker::Nvda)
    );
    assert_eq!(requests[1].deadline, ns(300_000_000));

    let books = entry_books(dec!(100));
    execute_due(&mut port, "entry-a", &books).unwrap();
    let requests = port.pending_book_pin_requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].intent_id, "entry-b");

    execute_due(&mut port, "entry-b", &books).unwrap();
    assert!(port.pending_book_pin_requests().is_empty());
}

fn record_book(
    ring: &mut AsOfBooks,
    venue: Venue,
    at: u64,
    bid: Decimal,
    bid_qty: Decimal,
    ask: Decimal,
    ask_qty: Decimal,
) {
    record_book_for(ring, venue, Ticker::Nvda, at, bid, bid_qty, ask, ask_qty);
}

#[allow(clippy::too_many_arguments)]
fn record_book_for(
    ring: &mut AsOfBooks,
    venue: Venue,
    ticker: Ticker,
    at: u64,
    bid: Decimal,
    bid_qty: Decimal,
    ask: Decimal,
    ask_qty: Decimal,
) {
    let key = BookKey::new(venue, ticker);
    let mut state = ring
        .at_or_before(&key, ns(at.saturating_sub(1)))
        .cloned()
        .unwrap_or_else(|| BookState::new(key));
    let generation = state.generation().unwrap_or(1);
    let cursor = state.cursor().unwrap_or(0) + 1;
    if state.cursor().is_none() {
        state
            .apply_snapshot(
                BookUpdate::snapshot(
                    generation,
                    cursor,
                    vec![Level::new(bid, bid_qty)],
                    vec![Level::new(ask, ask_qty)],
                )
                .with_source_time(ns(at)),
                ns(at),
            )
            .unwrap();
    } else {
        let mut bids: Vec<_> = state
            .bids()
            .iter()
            .map(|level| Level::new(level.price, Decimal::ZERO))
            .collect();
        bids.push(Level::new(bid, bid_qty));
        let mut asks: Vec<_> = state
            .asks()
            .iter()
            .map(|level| Level::new(level.price, Decimal::ZERO))
            .collect();
        asks.push(Level::new(ask, ask_qty));
        state
            .apply_delta(
                BookUpdate::delta(generation, cursor, bids, asks).with_source_time(ns(at)),
                ns(at),
            )
            .unwrap();
    }
    ring.record_state(state).unwrap();
}

fn sndk_grvt_lighter_entry() -> EntryCommit {
    let intents = [
        IntentRecord {
            intent_id: "sndk-grvt-entry".into(),
            leg_id: "grvt".into(),
            venue: Venue::Grvt,
            side: Side::Buy,
            kind: IntentKind::Open,
            quantity: dec!(1),
            t0_monotonic_ns: 1,
            deadline_monotonic_ns: 50_000_000,
            configured_latency_ms: 50,
        },
        IntentRecord {
            intent_id: "sndk-lighter-entry".into(),
            leg_id: "lighter".into(),
            venue: Venue::LighterStandard,
            side: Side::Sell,
            kind: IntentKind::Open,
            quantity: dec!(1),
            t0_monotonic_ns: 1,
            deadline_monotonic_ns: 300_000_000,
            configured_latency_ms: 300,
        },
    ];
    let mut decision = support::entry_decision(
        "sndk-trade",
        Ticker::Sndk,
        Direction::BuyLeftSellRight,
        dec!(1),
        dec!(1130),
        Decimal::ZERO,
        1,
        &intents,
    );
    for (leg, (bid, ask, execution_price)) in decision.legs.iter_mut().zip([
        (dec!(1099), dec!(1100), dec!(1100)),
        (dec!(1130), dec!(1131), dec!(1130)),
    ]) {
        leg.bids = vec![Level::new(bid, dec!(1))];
        leg.asks = vec![Level::new(ask, dec!(1))];
        leg.vwap_native = execution_price;
        leg.vwap_usd = execution_price;
        leg.notional_native = execution_price;
        leg.notional_usd = execution_price;
        leg.worst_price_native = execution_price;
        leg.limit_price_native = execution_price;
    }
    EntryCommit {
        run_id: "run-x".into(),
        episode_id: "sndk-episode".into(),
        trade_id: "sndk-trade".into(),
        ticker: Ticker::Sndk,
        direction: Direction::BuyLeftSellRight,
        quantity: dec!(1),
        decision_risk_notional_usd: dec!(1130),
        frozen_reference_bps: Decimal::ZERO,
        committed_at_ms: 1,
        left_reserve_usd: dec!(1500),
        right_reserve_usd: dec!(1500),
        decision,
        intents,
    }
}

fn entry_books(right_ask_qty: Decimal) -> AsOfBooks {
    let mut books = AsOfBooks::new(ns(2_000_000_000));
    record_book(
        &mut books,
        Venue::HyperliquidXyz,
        40_000_000,
        dec!(100),
        dec!(100),
        dec!(101),
        dec!(100),
    );
    record_book(
        &mut books,
        Venue::LighterStandard,
        250_000_000,
        dec!(89),
        dec!(100),
        dec!(90),
        right_ask_qty,
    );
    books
}

fn all_ws_eligible_books() -> BTreeSet<BookKey> {
    Venue::ALL
        .into_iter()
        .flat_map(|venue| {
            Ticker::ALL
                .into_iter()
                .map(move |ticker| BookKey::new(venue, ticker))
        })
        .collect()
}

fn execute_due(
    port: &mut PaperExecutionPort,
    intent_id: &str,
    books: &AsOfBooks,
) -> Result<ExecutionActionResult, ExecutionError> {
    let deadline = port
        .pending_intents("trade-x")
        .find(|intent| intent.id == intent_id)
        .map(|intent| intent.deadline)
        .ok_or_else(|| ExecutionError::NotFound(intent_id.into()))?;
    port.execute_due_action(intent_id, deadline, books, &all_ws_eligible_books())
}

fn open_trade(port: &mut PaperExecutionPort) -> AsOfBooks {
    port.commit_entry(entry()).unwrap();
    let books = entry_books(dec!(100));
    execute_due(port, "entry-a", &books).unwrap();
    execute_due(port, "entry-b", &books).unwrap();
    assert_eq!(port.trade("trade-x").unwrap().state, TradeState::Open);
    books
}

fn block_exit_with_unavailable_books(port: &mut PaperExecutionPort, books: &AsOfBooks) {
    port.signal_exit("trade-x", Decimal::ZERO, ns(400_000_000))
        .unwrap();
    let exit_intents: Vec<_> = port
        .pending_intents("trade-x")
        .filter(|intent| intent.kind == ExecutionIntentKind::Exit)
        .map(|intent| (intent.id.clone(), intent.deadline))
        .collect();
    assert_eq!(exit_intents.len(), 2);

    for (intent_id, deadline) in exit_intents {
        let result = port
            .execute_due_action(&intent_id, deadline, books, &BTreeSet::new())
            .unwrap();
        assert_eq!(
            result.status,
            ExecutionActionStatus::WsContinuityUnavailable
        );
    }

    assert_eq!(
        port.trade("trade-x").unwrap().state,
        TradeState::ExitBlockedDataInvalid
    );
    assert_eq!(
        port.pending_intents("trade-x")
            .filter(|intent| intent.kind == ExecutionIntentKind::Exit)
            .count(),
        0
    );
}

#[test]
fn disconnect_at_exit_deadline_retries_once_after_recovery_and_flattens() {
    let (_dir, mut port) = port();
    let books = open_trade(&mut port);
    block_exit_with_unavailable_books(&mut port, &books);

    let mut recovery_books = books.clone();
    record_book(
        &mut recovery_books,
        Venue::HyperliquidXyz,
        6_000_000_000,
        dec!(94),
        dec!(100),
        dec!(95),
        dec!(100),
    );
    record_book(
        &mut recovery_books,
        Venue::LighterStandard,
        6_000_000_000,
        dec!(95),
        dec!(100),
        dec!(96),
        dec!(100),
    );
    let eligible_books = all_ws_eligible_books();
    let eligible_fx_pairs = BTreeSet::from([FxPair::UsdcUsd]);

    // The seed FX mark is stale at this current pump time, so otherwise
    // complete market data must not re-arm the blocked exit.
    assert_eq!(
        port.retry_data_blocked_exits(
            ns(6_000_000_000),
            &recovery_books,
            &eligible_books,
            &eligible_fx_pairs,
        )
        .unwrap(),
        0
    );
    assert_eq!(port.pending_intents("trade-x").count(), 0);

    port.record_fx_mark(
        FxPair::UsdcUsd,
        StateVersion(2),
        ns(6_000_000_000),
        None,
        ns(6_000_000_000),
        FxBbo::usd(),
    )
    .unwrap();

    // Fresh FX is still unavailable to execution until runtime eligibility
    // recovers, and missing book eligibility must likewise suppress retries.
    assert_eq!(
        port.retry_data_blocked_exits(
            ns(6_000_000_000),
            &recovery_books,
            &eligible_books,
            &BTreeSet::new(),
        )
        .unwrap(),
        0
    );
    assert_eq!(
        port.retry_data_blocked_exits(
            ns(6_000_000_000),
            &recovery_books,
            &BTreeSet::new(),
            &eligible_fx_pairs,
        )
        .unwrap(),
        0
    );
    assert_eq!(port.pending_intents("trade-x").count(), 0);

    // Current but incomplete reverse-side depth is not FOK-capable.
    record_book(
        &mut recovery_books,
        Venue::LighterStandard,
        6_100_000_000,
        dec!(95),
        dec!(1),
        dec!(96),
        dec!(100),
    );
    assert_eq!(
        port.retry_data_blocked_exits(
            ns(6_100_000_000),
            &recovery_books,
            &eligible_books,
            &eligible_fx_pairs,
        )
        .unwrap(),
        0
    );
    assert_eq!(port.pending_intents("trade-x").count(), 0);

    record_book(
        &mut recovery_books,
        Venue::LighterStandard,
        6_200_000_000,
        dec!(95),
        dec!(100),
        dec!(96),
        dec!(100),
    );
    assert_eq!(
        port.retry_data_blocked_exits(
            ns(6_200_000_000),
            &recovery_books,
            &eligible_books,
            &eligible_fx_pairs,
        )
        .unwrap(),
        1
    );
    let first_group: Vec<_> = port
        .pending_intents("trade-x")
        .filter(|intent| intent.kind == ExecutionIntentKind::Exit)
        .map(|intent| intent.id.clone())
        .collect();
    assert_eq!(first_group.len(), 2);
    let recovered_deadlines: BTreeMap<_, _> = port
        .pending_intents("trade-x")
        .filter(|intent| intent.kind == ExecutionIntentKind::Exit)
        .map(|intent| (intent.venue, intent.deadline))
        .collect();
    assert_eq!(
        recovered_deadlines,
        BTreeMap::from([
            (Venue::HyperliquidXyz, ns(6_250_000_000)),
            (Venue::LighterStandard, ns(6_500_000_000)),
        ])
    );

    // A second pass in the same pump cannot create another group.
    assert_eq!(
        port.retry_data_blocked_exits(
            ns(6_200_000_000),
            &recovery_books,
            &eligible_books,
            &eligible_fx_pairs,
        )
        .unwrap(),
        0
    );
    assert_eq!(
        port.pending_intents("trade-x")
            .filter(|intent| intent.kind == ExecutionIntentKind::Exit)
            .map(|intent| intent.id.clone())
            .collect::<Vec<_>>(),
        first_group
    );

    for intent_id in first_group {
        assert_eq!(
            execute_due(&mut port, &intent_id, &recovery_books)
                .unwrap()
                .status,
            ExecutionActionStatus::Filled
        );
    }
    let trade = port.trade("trade-x").unwrap();
    assert_eq!(trade.state, TradeState::Flat);
    assert!(trade.exposures.is_empty());
    assert!(trade.realized_net_pnl_usd.is_some());
    assert_eq!(port.ledger().fill_count_for_trade("trade-x").unwrap(), 4);
}

#[test]
fn planned_stop_reschedules_data_blocked_exit() {
    let (_dir, mut port) = port();
    let books = open_trade(&mut port);
    block_exit_with_unavailable_books(&mut port, &books);

    port.plan_stop(ns(1_000_000_000)).unwrap();

    assert_eq!(
        port.trade("trade-x").unwrap().state,
        TradeState::ExitPending
    );
    assert_eq!(
        port.pending_intents("trade-x")
            .filter(|intent| intent.kind == ExecutionIntentKind::Exit)
            .count(),
        port.trade("trade-x").unwrap().exposures.len()
    );
}
#[test]
fn fills_use_direction_correct_as_of_fx_bid_and_ask() {
    let (_dir, mut port) = port();
    port.record_fx_mark(
        FxPair::UsdcUsd,
        StateVersion(2),
        ns(1),
        None,
        ns(1),
        FxBbo::new(dec!(0.99), dec!(1.01)),
    )
    .unwrap();
    port.commit_entry(entry()).unwrap();
    let books = entry_books(dec!(100));
    execute_due(&mut port, "entry-a", &books).unwrap();

    let trade = port.trade("trade-x").unwrap();
    assert_eq!(trade.signed_fill_cash_flow_usd, dec!(990));
    assert_eq!(trade.fees_usd, dec!(0.099));
}

#[test]
fn due_action_rejects_book_absent_from_ws_eligible_set() {
    let (_dir, mut port) = port();
    port.commit_entry(entry()).unwrap();
    let books = entry_books(dec!(100));
    let deadline = port
        .pending_intents("trade-x")
        .find(|intent| intent.id == "entry-a")
        .expect("entry action")
        .deadline;

    let result = port
        .execute_due_action("entry-a", deadline, &books, &BTreeSet::new())
        .unwrap();
    assert_eq!(
        result.status,
        ExecutionActionStatus::WsContinuityUnavailable
    );
    assert_eq!(port.ledger().fill_count().unwrap(), 0);
}

#[test]
fn empty_selected_snapshot_persists_continuity_failure_and_resolves_atomically() {
    let (_dir, mut port) = parity_port();
    port.commit_entry(parity_entry()).unwrap();
    let key = BookKey::new(Venue::HyperliquidXyz, Ticker::Nvda);
    let mut selected = BookState::new(key);
    selected
        .apply_snapshot(
            BookUpdate::snapshot(7, 11, Vec::new(), Vec::new()).with_source_time(ns(40_000_000)),
            ns(40_000_000),
        )
        .unwrap();
    let mut books = AsOfBooks::new(ns(2_000_000_000));
    books.record_state(selected).unwrap();
    let deadline = port
        .pending_intents("trade-x")
        .find(|intent| intent.id == "entry-a")
        .expect("entry action")
        .deadline;

    let result = port
        .execute_due_action("entry-a", deadline, &books, &BTreeSet::new())
        .unwrap();

    assert_eq!(
        result.status,
        ExecutionActionStatus::WsContinuityUnavailable
    );
    let attempt = port
        .ledger()
        .execution_attempt("attempt:entry-a")
        .unwrap()
        .expect("persisted continuity attempt");
    assert_eq!(
        attempt.book_state,
        ExecutionBookState::ContinuityUnavailable {
            health: Health::Healthy
        }
    );
    assert_eq!(attempt.book_generation, Some(7));
    assert_eq!(attempt.book_cursor, Some(11));
    assert!(attempt.book_version.is_some_and(|version| version > 0));
    assert!(attempt.bids.is_empty());
    assert!(attempt.asks.is_empty());
    assert!(port
        .pending_intents("trade-x")
        .all(|intent| intent.id != "entry-a"));
    assert_eq!(port.ledger().execution_attempt_count().unwrap(), 1);
}

#[test]
fn entry_limit_fok_accepts_exact_boundary_price() {
    let (_dir, mut port) = port();
    port.commit_entry(entry()).unwrap();
    let books = entry_books(dec!(100));

    let result = execute_due(&mut port, "entry-a", &books).unwrap();

    assert_eq!(result.status, ExecutionActionStatus::Filled);
    assert_eq!(port.ledger().fill_count_for_trade("trade-x").unwrap(), 1);
}

#[test]
fn entry_limit_fok_rejects_full_depth_one_price_step_beyond_buy_limit() {
    let (_dir, mut port) = port();
    port.commit_entry(entry()).unwrap();
    let mut books = entry_books(dec!(100));
    record_book(
        &mut books,
        Venue::LighterStandard,
        260_000_000,
        dec!(99),
        dec!(100),
        dec!(100.01),
        dec!(100),
    );

    let result = execute_due(&mut port, "entry-b", &books).unwrap();

    assert_eq!(result.status, ExecutionActionStatus::LimitFokRejected);
    assert_eq!(port.ledger().fill_count_for_trade("trade-x").unwrap(), 0);
}

#[test]
fn legging_failure_recovers_only_the_filled_leg_and_never_fabricates_pnl() {
    let (_dir, mut port) = port();
    port.commit_entry(entry()).unwrap();
    let books = entry_books(dec!(1));
    assert_eq!(
        execute_due(&mut port, "entry-a", &books).unwrap().status,
        ExecutionActionStatus::Filled
    );
    assert_eq!(
        execute_due(&mut port, "entry-b", &books).unwrap().status,
        ExecutionActionStatus::LimitFokRejected
    );
    assert_eq!(
        port.trade("trade-x").unwrap().state,
        TradeState::EntryLeggingFailure
    );
    assert!(port
        .trade("trade-x")
        .unwrap()
        .realized_net_pnl_usd
        .is_none());

    let recovery_id = port
        .pending_intents("trade-x")
        .find(|intent| intent.kind == ExecutionIntentKind::Recovery)
        .unwrap()
        .id
        .clone();
    let recovery_pins = port.pending_book_pin_requests();
    assert_eq!(recovery_pins.len(), 1);
    assert_eq!(recovery_pins[0].intent_id, recovery_id);
    assert_eq!(
        recovery_pins[0].key,
        BookKey::new(Venue::HyperliquidXyz, Ticker::Nvda)
    );
    let mut recovery_books = books.clone();
    record_book(
        &mut recovery_books,
        Venue::HyperliquidXyz,
        340_000_000,
        dec!(99),
        dec!(100),
        dec!(110),
        dec!(100),
    );
    execute_due(&mut port, &recovery_id, &recovery_books).unwrap();
    let trade = port.trade("trade-x").unwrap();
    assert_eq!(trade.state, TradeState::FlatRecovered);
    assert!(trade.realized_net_pnl_usd.is_some());
    assert_eq!(port.ledger().fill_count_for_trade("trade-x").unwrap(), 2);
    assert!(port.pending_book_pin_requests().is_empty());
}

#[test]
fn sndk_grvt_limit_rejects_lighter_fills_independently_then_market_recovers() {
    let (_dir, mut port) = port();
    port.commit_entry(sndk_grvt_lighter_entry()).unwrap();
    let scheduled = port.drain_scheduled_actions();
    assert_eq!(scheduled.len(), 2);
    assert_eq!(scheduled[0].intent_id, "sndk-grvt-entry");
    assert_eq!(scheduled[0].deadline, ns(50_000_000));
    assert_eq!(scheduled[1].intent_id, "sndk-lighter-entry");
    assert_eq!(scheduled[1].deadline, ns(300_000_000));

    let mut books = AsOfBooks::new(ns(2_000_000_000));
    record_book_for(
        &mut books,
        Venue::Grvt,
        Ticker::Sndk,
        40_000_000,
        dec!(1099),
        dec!(10),
        dec!(1100.01),
        dec!(10),
    );
    record_book_for(
        &mut books,
        Venue::LighterStandard,
        Ticker::Sndk,
        250_000_000,
        dec!(1130),
        dec!(10),
        dec!(1131),
        dec!(10),
    );

    let grvt = port
        .execute_due_action(
            "sndk-grvt-entry",
            ns(50_000_000),
            &books,
            &all_ws_eligible_books(),
        )
        .unwrap();
    assert_eq!(grvt.status, ExecutionActionStatus::LimitFokRejected);
    assert_eq!(
        port.trade("sndk-trade").unwrap().state,
        TradeState::PendingEntry,
        "the 50ms rejection must not cancel or accelerate the 300ms leg"
    );

    let lighter = port
        .execute_due_action(
            "sndk-lighter-entry",
            ns(300_000_000),
            &books,
            &all_ws_eligible_books(),
        )
        .unwrap();
    assert_eq!(lighter.status, ExecutionActionStatus::Filled);
    assert_eq!(
        port.trade("sndk-trade").unwrap().state,
        TradeState::EntryLeggingFailure
    );
    assert_eq!(port.ledger().fill_count_for_trade("sndk-trade").unwrap(), 1);

    let recovery = port
        .drain_scheduled_actions()
        .into_iter()
        .find(|action| action.kind == ExecutionIntentKind::Recovery)
        .expect("one Lighter recovery action");
    assert_eq!(recovery.deadline, ns(600_000_000));
    record_book_for(
        &mut books,
        Venue::LighterStandard,
        Ticker::Sndk,
        590_000_000,
        dec!(1139),
        dec!(10),
        dec!(1140),
        dec!(10),
    );
    let recovered = port
        .execute_due_action(
            &recovery.intent_id,
            recovery.deadline,
            &books,
            &all_ws_eligible_books(),
        )
        .unwrap();
    assert_eq!(recovered.status, ExecutionActionStatus::Filled);
    let trade = port.trade("sndk-trade").unwrap();
    assert_eq!(trade.state, TradeState::FlatRecovered);
    assert!(trade.exposures.is_empty());
    assert_eq!(port.ledger().fill_count_for_trade("sndk-trade").unwrap(), 2);
    assert!(trade
        .realized_net_pnl_usd
        .is_some_and(|pnl| pnl < Decimal::ZERO));
}

#[test]
fn action_cannot_execute_before_its_scheduled_deadline() {
    let (_dir, mut port) = port();
    port.commit_entry(entry()).unwrap();
    let books = entry_books(dec!(100));
    assert!(matches!(
        port.execute_due_action("entry-a", ns(49_999_999), &books, &all_ws_eligible_books()),
        Err(ExecutionError::InvalidState)
    ));
    assert_eq!(port.ledger().fill_count().unwrap(), 0);
    assert_eq!(
        port.pending_book_pin_requests()
            .into_iter()
            .map(|pin| pin.intent_id)
            .collect::<Vec<_>>(),
        vec!["entry-a".to_owned(), "entry-b".to_owned()]
    );
}

#[test]
fn deadline_never_reads_a_future_book_and_fok_is_all_or_zero() {
    let (_dir, mut port) = port();
    port.commit_entry(entry()).unwrap();
    let mut books = entry_books(dec!(1));
    record_book(
        &mut books,
        Venue::LighterStandard,
        301_000_000,
        dec!(89),
        dec!(100),
        dec!(90),
        dec!(100),
    );
    execute_due(&mut port, "entry-a", &books).unwrap();
    let action = execute_due(&mut port, "entry-b", &books).unwrap();
    assert_eq!(action.status, ExecutionActionStatus::LimitFokRejected);
    assert_eq!(port.ledger().fill_count_for_trade("trade-x").unwrap(), 1);
}

#[test]
fn open_trade_has_null_realized_pnl_and_persisted_liquidation_value() {
    let (_dir, mut port) = port();
    port.commit_entry(entry()).unwrap();
    let books = entry_books(dec!(100));
    execute_due(&mut port, "entry-a", &books).unwrap();
    execute_due(&mut port, "entry-b", &books).unwrap();
    assert_eq!(port.trade("trade-x").unwrap().state, TradeState::Open);
    assert_eq!(port.ledger().trade_status("trade-x").unwrap(), "Open");
    assert!(port
        .trade("trade-x")
        .unwrap()
        .realized_net_pnl_usd
        .is_none());
    let valuation = port
        .valuation_at(
            "trade-x",
            ns(350_000_000),
            &books,
            &all_ws_eligible_books(),
            false,
        )
        .unwrap();
    assert_eq!(valuation.status, ValuationStatus::Available);
    assert!(valuation.liquidation_pnl_usd.is_some());
    assert_eq!(port.ledger().valuation_count().unwrap(), 1);
}

#[test]
fn in_memory_account_mark_does_not_persist_a_boundary_valuation() {
    let (_dir, mut port) = port();
    port.commit_entry(entry()).unwrap();
    let books = entry_books(dec!(100));
    execute_due(&mut port, "entry-a", &books).unwrap();
    execute_due(&mut port, "entry-b", &books).unwrap();
    assert!(port
        .account_mark(ns(350_000_000), &books, &all_ws_eligible_books())
        .unwrap()
        .is_some());
    assert_eq!(port.ledger().valuation_count().unwrap(), 0);
}

#[test]
fn reference_exit_flattens_both_legs_and_realized_pnl_uses_signed_cash_flows() {
    let (_dir, mut port) = port();
    port.commit_entry(entry()).unwrap();
    let books = entry_books(dec!(100));
    execute_due(&mut port, "entry-a", &books).unwrap();
    execute_due(&mut port, "entry-b", &books).unwrap();
    port.signal_exit("trade-x", Decimal::ZERO, ns(400_000_000))
        .unwrap();

    let mut exit_books = books.clone();
    record_book(
        &mut exit_books,
        Venue::HyperliquidXyz,
        440_000_000,
        dec!(94),
        dec!(100),
        dec!(95),
        dec!(100),
    );
    record_book(
        &mut exit_books,
        Venue::LighterStandard,
        650_000_000,
        dec!(95),
        dec!(100),
        dec!(96),
        dec!(100),
    );
    let ids: Vec<_> = port
        .pending_intents("trade-x")
        .filter(|intent| intent.kind == ExecutionIntentKind::Exit)
        .map(|intent| intent.id.clone())
        .collect();
    let exit_pins = port.pending_book_pin_requests();
    assert_eq!(exit_pins.len(), 2);
    assert_eq!(
        exit_pins
            .iter()
            .map(|pin| pin.intent_id.clone())
            .collect::<BTreeSet<_>>(),
        ids.iter().cloned().collect()
    );
    assert_eq!(
        exit_pins.iter().map(|pin| pin.key).collect::<BTreeSet<_>>(),
        BTreeSet::from([
            BookKey::new(Venue::HyperliquidXyz, Ticker::Nvda),
            BookKey::new(Venue::LighterStandard, Ticker::Nvda),
        ])
    );
    for id in ids {
        execute_due(&mut port, &id, &exit_books).unwrap();
    }
    let trade = port.trade("trade-x").unwrap();
    assert_eq!(trade.state, TradeState::Flat);
    assert_eq!(trade.realized_net_pnl_usd, Some(dec!(99.62)));
    assert!(port.pending_book_pin_requests().is_empty());
}

#[test]
fn failed_residual_exit_does_not_create_an_unbounded_retry_chain() {
    let (_dir, mut port) = port();
    port.commit_entry(entry()).unwrap();
    let books = entry_books(dec!(100));
    execute_due(&mut port, "entry-a", &books).unwrap();
    execute_due(&mut port, "entry-b", &books).unwrap();
    port.signal_exit("trade-x", Decimal::ZERO, ns(400_000_000))
        .unwrap();

    let mut exit_books = books.clone();
    record_book(
        &mut exit_books,
        Venue::HyperliquidXyz,
        440_000_000,
        dec!(94),
        dec!(100),
        dec!(95),
        dec!(100),
    );
    record_book(
        &mut exit_books,
        Venue::LighterStandard,
        650_000_000,
        dec!(95),
        dec!(1),
        dec!(96),
        dec!(100),
    );
    let initial_exit_ids: Vec<_> = port
        .pending_intents("trade-x")
        .filter(|intent| intent.kind == ExecutionIntentKind::Exit)
        .map(|intent| intent.id.clone())
        .collect();
    for id in initial_exit_ids {
        execute_due(&mut port, &id, &exit_books).unwrap();
    }
    let retry_id = port
        .pending_intents("trade-x")
        .find(|intent| intent.kind == ExecutionIntentKind::Exit)
        .expect("one residual exit retry")
        .id
        .clone();
    assert_eq!(
        execute_due(&mut port, &retry_id, &exit_books)
            .unwrap()
            .status,
        ExecutionActionStatus::FokRejected
    );
    assert_eq!(
        port.trade("trade-x").unwrap().state,
        TradeState::ExitBlockedDataInvalid
    );
    assert_eq!(
        port.pending_intents("trade-x")
            .filter(|intent| intent.kind == ExecutionIntentKind::Exit)
            .count(),
        0
    );

    assert_eq!(
        port.trade("trade-x")
            .unwrap()
            .exposures
            .keys()
            .copied()
            .collect::<Vec<_>>(),
        vec![Venue::LighterStandard]
    );

    let recovery_at = ns(1_100_000_000);
    record_book(
        &mut exit_books,
        Venue::LighterStandard,
        recovery_at.0,
        dec!(95),
        dec!(100),
        dec!(96),
        dec!(100),
    );
    let eligible_books = all_ws_eligible_books();
    let eligible_fx_pairs = BTreeSet::from([FxPair::UsdcUsd]);
    assert_eq!(
        port.retry_data_blocked_exits(
            recovery_at,
            &exit_books,
            &eligible_books,
            &eligible_fx_pairs,
        )
        .unwrap(),
        1
    );

    let recovered_id = {
        let mut exits = port
            .pending_intents("trade-x")
            .filter(|intent| intent.kind == ExecutionIntentKind::Exit);
        let intent = exits.next().expect("one recovered residual exit");
        assert_eq!(intent.venue, Venue::LighterStandard);
        assert_eq!(intent.deadline, ns(1_400_000_000));
        let id = intent.id.clone();
        assert!(exits.next().is_none());
        id
    };

    assert_eq!(
        port.retry_data_blocked_exits(
            recovery_at,
            &exit_books,
            &eligible_books,
            &eligible_fx_pairs,
        )
        .unwrap(),
        0
    );
    assert_eq!(
        port.pending_intents("trade-x")
            .filter(|intent| intent.kind == ExecutionIntentKind::Exit)
            .count(),
        1
    );
    assert_eq!(
        execute_due(&mut port, &recovered_id, &exit_books)
            .unwrap()
            .status,
        ExecutionActionStatus::Filled
    );
    let trade = port.trade("trade-x").unwrap();
    assert_eq!(trade.state, TradeState::Flat);
    assert!(trade.exposures.is_empty());
    assert!(trade.realized_net_pnl_usd.is_some());
}

#[test]
fn retry_data_blocked_exit_skips_times_before_completed_fx_floor() {
    let (_dir, mut port) = port();
    let books = open_trade(&mut port);
    block_exit_with_unavailable_books(&mut port, &books);

    port.commit_completed_fx_query_floor(ns(6_000_000_000))
        .unwrap();

    let eligible_books = all_ws_eligible_books();
    let eligible_fx_pairs = BTreeSet::from([FxPair::UsdcUsd]);
    assert_eq!(
        port.retry_data_blocked_exits(
            ns(5_000_000_000),
            &books,
            &eligible_books,
            &eligible_fx_pairs,
        )
        .unwrap(),
        0
    );
    assert_eq!(port.pending_intents("trade-x").count(), 0);
}

#[test]
fn unknown_funding_keeps_flat_trade_realized_pnl_unavailable() {
    let (_dir, mut port) = port();
    port.commit_entry(entry()).unwrap();
    let books = entry_books(dec!(100));
    execute_due(&mut port, "entry-a", &books).unwrap();
    execute_due(&mut port, "entry-b", &books).unwrap();
    port.record_funding(
        "trade-x",
        Venue::HyperliquidXyz,
        None,
        None,
        ns(500_000_000),
        500,
    )
    .unwrap();
    let mut exit_books = books.clone();
    record_book(
        &mut exit_books,
        Venue::HyperliquidXyz,
        650_000_000,
        dec!(99),
        dec!(100),
        dec!(100),
        dec!(100),
    );
    record_book(
        &mut exit_books,
        Venue::LighterStandard,
        650_000_000,
        dec!(99),
        dec!(100),
        dec!(100),
        dec!(100),
    );

    port.signal_exit("trade-x", Decimal::ZERO, ns(600_000_000))
        .unwrap();
    let ids: Vec<_> = port
        .pending_intents("trade-x")
        .map(|i| i.id.clone())
        .collect();
    for id in ids {
        execute_due(&mut port, &id, &exit_books).unwrap();
    }
    assert_eq!(
        port.trade("trade-x").unwrap().state,
        TradeState::FlatFundingUnavailable
    );
    assert!(port
        .trade("trade-x")
        .unwrap()
        .realized_net_pnl_usd
        .is_none());
}

#[test]
fn planned_stop_has_sixty_second_grace_then_preserves_open_exposure() {
    let (_dir, mut port) = port();
    port.commit_entry(entry()).unwrap();
    let books = entry_books(dec!(100));
    execute_due(&mut port, "entry-a", &books).unwrap();
    execute_due(&mut port, "entry-b", &books).unwrap();
    let grace = port.plan_stop(ns(1_000_000_000)).unwrap();
    assert_eq!(grace, ns(61_000_000_000));
    port.finish_stop(ns(61_000_000_000)).unwrap();
    assert_eq!(
        port.trade("trade-x").unwrap().state,
        TradeState::OpenAtRunEnd
    );
    assert!(port
        .trade("trade-x")
        .unwrap()
        .realized_net_pnl_usd
        .is_none());
}

#[test]
fn every_account_mutation_records_pre_and_post_mark_sequence() {
    let (_dir, mut port) = port();
    port.commit_entry(entry()).unwrap();
    let books = entry_books(dec!(100));
    execute_due(&mut port, "entry-a", &books).unwrap();
    assert!(port
        .mark_audit()
        .windows(2)
        .all(|window| window[0].is_pre() && window[1].is_post()));
}

#[test]
fn persisted_execution_times_use_the_run_wall_clock_origin() {
    let (_dir, mut port) = port();
    port.set_wall_origin_ms(1_700_000_000_000);
    port.commit_entry(entry()).unwrap();
    let books = entry_books(dec!(100));
    execute_due(&mut port, "entry-a", &books).unwrap();
    assert_eq!(
        port.ledger()
            .latest_fill_committed_at_ms("trade-x")
            .unwrap(),
        Some(1_700_000_000_050)
    );
}

#[test]
fn liquidation_valuation_uses_direction_correct_fx() {
    let (_dir, mut port) = port();
    port.record_fx_mark(
        FxPair::UsdcUsd,
        StateVersion(2),
        ns(1),
        None,
        ns(1),
        FxBbo::new(dec!(0.99), dec!(1.01)),
    )
    .unwrap();
    port.commit_entry(entry()).unwrap();
    let books = entry_books(dec!(100));
    execute_due(&mut port, "entry-a", &books).unwrap();
    execute_due(&mut port, "entry-b", &books).unwrap();

    let valuation = port
        .valuation_at(
            "trade-x",
            ns(350_000_000),
            &books,
            &all_ws_eligible_books(),
            false,
        )
        .unwrap();
    assert_eq!(valuation.status, ValuationStatus::Available);
    assert_eq!(valuation.liquidation_pnl_usd, Some(dec!(-58.38002)));
    assert_eq!(
        port.account_mark(ns(350_000_000), &books, &all_ws_eligible_books())
            .unwrap(),
        Some(dec!(99941.61998))
    );
}

#[test]
fn planned_stop_preserves_independent_entry_deadlines_then_exits_market_fok() {
    let (_dir, mut port) = port();
    port.commit_entry(entry()).unwrap();
    port.plan_stop(ns(1)).unwrap();

    assert_eq!(
        port.pending_intents("trade-x")
            .map(|intent| (intent.id.as_str(), intent.deadline))
            .collect::<Vec<_>>(),
        vec![("entry-a", ns(50_000_000)), ("entry-b", ns(300_000_000))]
    );
    assert!(port.requires_stop_grace());

    let books = entry_books(dec!(100));
    execute_due(&mut port, "entry-a", &books).unwrap();
    assert_eq!(
        port.trade("trade-x").unwrap().state,
        TradeState::PendingEntry
    );
    execute_due(&mut port, "entry-b", &books).unwrap();
    assert_eq!(
        port.trade("trade-x").unwrap().state,
        TradeState::ExitPending
    );

    let exits: Vec<_> = port
        .pending_intents("trade-x")
        .filter(|intent| intent.kind == ExecutionIntentKind::Exit)
        .map(|intent| (intent.id.clone(), intent.deadline))
        .collect();
    assert_eq!(exits.len(), 2);
    for (intent_id, deadline) in exits {
        port.execute_due_action(&intent_id, deadline, &books, &all_ws_eligible_books())
            .unwrap();
    }

    assert!(port.pending_intent_ids().is_empty());
    assert!(!port.requires_stop_grace());
    assert_eq!(port.trade("trade-x").unwrap().state, TradeState::Flat);
    assert_eq!(port.ledger().trade_status("trade-x").unwrap(), "Flat");
    assert_eq!(port.ledger().active_mutex_count().unwrap(), 0);
    assert_eq!(port.ledger().total_reserved("run-x").unwrap(), dec!(0));
}
