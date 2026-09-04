use paper_mvp::{
    CanonicalPair, CashEventRecord, ClockCalibrationRecord, Direction, EntryCommit,
    EntryDecisionEvidence, EntryDecisionLegEvidence, ExecutionAttemptEvidence,
    ExecutionAttemptFxState, ExecutionAttemptOutcome, ExecutionBookState, FillRecord, FxPair,
    FxValuationEvidence, Health, HealthRollupRecord, IntentKind, IntentRecord, LedgerError,
    LedgerMutationOutcome, Level, MonotonicNs, PaperLedger, PaperLedgerHandle, ReferenceMode,
    ReferenceSnapshotRecord, RunSpec, ScopeKey, Side, StablecoinUsdMode, StateVersion,
    TerminalCommit, Ticker, ValuationRecord, Venue, LEDGER_WRITER_CAPACITY,
};
use rusqlite::{params, Connection};
use rust_decimal_macros::dec;
use tempfile::TempDir;

#[test]
fn ledger_writer_oldest_command_age_tracks_current_front_and_clears_when_empty() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("writer-age.sqlite");
    let handle = PaperLedgerHandle::writer_with_test_commit_delay(
        &path,
        std::time::Duration::from_millis(200),
    )
    .unwrap();
    assert_eq!(
        handle.writer_health().oldest_command_age,
        std::time::Duration::ZERO
    );

    let first = handle.clone_writer().unwrap();
    let second = handle.clone_writer().unwrap();
    let (result_tx, result_rx) = std::sync::mpsc::channel();
    let first_tx = result_tx.clone();
    std::thread::spawn(move || {
        first_tx.send(first.create_run(run_spec())).unwrap();
    });
    std::thread::sleep(std::time::Duration::from_millis(40));
    std::thread::spawn(move || {
        result_tx.send(second.create_run(run_spec())).unwrap();
    });
    std::thread::sleep(std::time::Duration::from_millis(40));

    let queued = handle.writer_health();
    assert_eq!(queued.queue_depth, 1);
    assert!(queued.oldest_command_age >= std::time::Duration::from_millis(30));

    result_rx
        .recv_timeout(std::time::Duration::from_secs(2))
        .unwrap()
        .unwrap();
    result_rx
        .recv_timeout(std::time::Duration::from_secs(2))
        .unwrap()
        .unwrap();
    let empty = handle.writer_health();
    assert_eq!(empty.queue_depth, 0);
    assert_eq!(empty.oldest_command_age, std::time::Duration::ZERO);
    handle.shutdown().unwrap();
}

#[test]
fn writer_forced_exit_is_fatal_but_normal_shutdown_is_not_a_crash() {
    let dir = tempfile::tempdir().unwrap();
    let forced = PaperLedgerHandle::writer(dir.path().join("forced-exit.sqlite")).unwrap();
    forced.create_run(run_spec()).unwrap();
    forced.force_writer_exit_for_test().unwrap();
    let error = forced.create_run(run_spec()).unwrap_err().to_string();
    assert!(error.contains("forced writer exit"), "{error}");
    assert!(!error.contains("panicked"), "{error}");
    let shutdown_error = forced.shutdown().unwrap_err().to_string();
    assert!(
        shutdown_error.contains("forced writer exit"),
        "{shutdown_error}"
    );

    let normal = PaperLedgerHandle::writer(dir.path().join("normal-shutdown.sqlite")).unwrap();
    normal.create_run(run_spec()).unwrap();
    let health = normal.shutdown().unwrap();
    assert!(health.failure_reason.is_none());
}

#[test]
fn writer_thread_panic_is_reported_as_join_failure() {
    let dir = tempfile::tempdir().unwrap();
    let handle = PaperLedgerHandle::writer(dir.path().join("writer-panic.sqlite")).unwrap();
    handle.create_run(run_spec()).unwrap();
    let command_error = handle
        .force_writer_panic_for_test()
        .unwrap_err()
        .to_string();
    assert!(
        command_error.contains("writer thread panicked"),
        "{command_error}"
    );
    let join_error = handle.shutdown().unwrap_err().to_string();
    assert!(
        join_error.contains("writer thread panicked"),
        "{join_error}"
    );
}

#[test]
fn writer_reference_snapshot_mixed_outcomes_match_inline_ledger() {
    let snapshot = |id: &str| ReferenceSnapshotRecord {
        snapshot_id: id.into(),
        run_id: "run-1".into(),
        scope_key: "NVDA:HL-LIGHTER".into(),
        session: 1,
        tick_id: "tick-1".into(),
        sample_count: 60,
        applied_reference_bps: Some(dec!(2)),
        payload_json: "{}".into(),
    };

    let (_inline_dir, inline) = temp_ledger();
    inline
        .write_reference_snapshot(snapshot("reference-existing"))
        .unwrap();
    let expected = inline
        .write_reference_snapshots(vec![
            snapshot("reference-existing"),
            snapshot("reference-new"),
        ])
        .unwrap();
    assert_eq!(
        expected,
        vec![
            LedgerMutationOutcome::AlreadyCommitted,
            LedgerMutationOutcome::Committed,
        ]
    );

    let writer_dir = tempfile::tempdir().unwrap();
    let writer = PaperLedgerHandle::writer(writer_dir.path().join("writer-mixed.sqlite")).unwrap();
    writer.create_run(run_spec()).unwrap();
    writer
        .write_reference_snapshots(vec![snapshot("reference-existing")])
        .unwrap();
    let actual = writer
        .write_reference_snapshots(vec![
            snapshot("reference-existing"),
            snapshot("reference-new"),
        ])
        .unwrap();
    assert_eq!(actual, expected);
    writer.shutdown().unwrap();
}

#[test]
fn ledger_writer_ack_is_post_commit_idempotent_and_exit_is_fail_closed() {
    assert_eq!(LEDGER_WRITER_CAPACITY, 4_096);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("writer.sqlite");
    let handle = PaperLedgerHandle::writer_with_test_commit_delay(
        &path,
        std::time::Duration::from_millis(600),
    )
    .unwrap();
    let writer = handle.clone_writer().unwrap();
    let (result_tx, result_rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        result_tx.send(writer.create_run(run_spec())).unwrap();
    });

    assert!(
        result_rx
            .recv_timeout(std::time::Duration::from_millis(100))
            .is_err(),
        "the writer must not acknowledge before the delayed FULL commit"
    );
    let outcome = result_rx
        .recv_timeout(std::time::Duration::from_secs(2))
        .unwrap()
        .unwrap();
    assert_eq!(outcome, LedgerMutationOutcome::Committed);
    let reopened = PaperLedger::open(&path).unwrap();
    assert_eq!(reopened.run_intervals().unwrap().len(), 1);
    drop(reopened);

    assert_eq!(
        handle.create_run(run_spec()).unwrap(),
        LedgerMutationOutcome::AlreadyCommitted
    );
    let mut conflicting = run_spec();
    conflicting.config_hash = "conflict".into();
    assert!(matches!(
        handle.create_run(conflicting),
        Err(LedgerError::Fatal(_))
    ));
    assert!(matches!(
        handle.create_run(run_spec()),
        Err(LedgerError::Fatal(_))
    ));
    let health = handle.shutdown().unwrap_err();
    assert!(matches!(health, LedgerError::Fatal(_)));

    let reopened = PaperLedger::open(&path).unwrap();
    assert_eq!(reopened.run_intervals().unwrap().len(), 1);
    assert!(reopened.report_snapshot().unwrap().account_cash_equation_ok);
}

#[test]
fn parity_fx_evidence_rejects_non_parity_rate_and_serializes_only_parity_fields() {
    let invalid = FxValuationEvidence::Parity {
        pair: FxPair::UsdtUsd,
        selected_rate_usd_per_quote: dec!(0.9999),
    };
    assert!(invalid.validate().is_err());

    let evidence = FxValuationEvidence::Parity {
        pair: FxPair::UsdcUsd,
        selected_rate_usd_per_quote: dec!(1),
    };
    evidence.validate().unwrap();
    let json = serde_json::to_value(evidence).unwrap();
    assert_eq!(json["mode"], "parity");
    for absent in [
        "version",
        "source_time",
        "source_utc_ns",
        "admission_time",
        "bid_usd_per_quote",
        "ask_usd_per_quote",
        "bid",
        "ask",
    ] {
        assert!(json.get(absent).is_none(), "unexpected field {absent}");
    }
}

fn temp_ledger() -> (TempDir, PaperLedger) {
    temp_ledger_with_mode(StablecoinUsdMode::PublicFx)
}

fn temp_ledger_with_mode(mode: StablecoinUsdMode) -> (TempDir, PaperLedger) {
    let dir = tempfile::tempdir().unwrap();
    let ledger = PaperLedger::open(dir.path().join("paper.sqlite")).unwrap();
    ledger.create_run(run_spec_with_mode(mode)).unwrap();
    (dir, ledger)
}

fn run_spec() -> RunSpec {
    run_spec_with_mode(StablecoinUsdMode::PublicFx)
}

fn run_spec_with_mode(mode: StablecoinUsdMode) -> RunSpec {
    RunSpec {
        run_id: "run-1".into(),
        started_at_ms: 1,
        config_json: serde_json::json!({
            "model_version": "model-v1",
            "stablecoin_usd_mode": mode,
        })
        .to_string(),
        config_hash: "hash".into(),
        fee_version: "fee-v1".into(),
        latency_model_version: "latency-v1".into(),
        reference_model_version: "reference-v1".into(),
        stablecoin_usd_mode: mode,
        effective_model_label: format!("model-v1+stablecoin:{}", mode.as_str()),
    }
}

#[test]
fn partially_migrated_run_provenance_is_repaired_and_restart_safe() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("partial-run-migration.sqlite");
    let connection = Connection::open(&path).unwrap();
    connection
        .execute_batch(
            "CREATE TABLE runs(run_id TEXT PRIMARY KEY,started_at_ms INTEGER NOT NULL,stopped_at_ms INTEGER,initial_capital_usd TEXT NOT NULL,config_json TEXT NOT NULL,config_hash TEXT NOT NULL,fee_version TEXT NOT NULL,latency_model_version TEXT NOT NULL,reference_model_version TEXT NOT NULL,stablecoin_usd_mode TEXT NOT NULL,effective_model_label TEXT NOT NULL,planned_stop INTEGER NOT NULL,stop_reason TEXT,fatal_message TEXT);
             INSERT INTO runs VALUES ('partial-run',1,NULL,'100000','{\"model_version\":\"legacy-model\"}','legacy-hash','fee-v1','latency-v1','reference-v1','','',0,NULL,NULL);
             INSERT INTO runs VALUES ('invalid-run',2,NULL,'100000','{\"model_version\":\"invalid-model\"}','invalid-hash','fee-v1','latency-v1','reference-v1','bogus','bogus-label',0,NULL,NULL);",
        )
        .unwrap();
    drop(connection);

    for _ in 0..2 {
        let ledger = PaperLedger::open(&path).unwrap();
        let runs = ledger.run_intervals().unwrap();
        let partial = runs.iter().find(|run| run.run_id == "partial-run").unwrap();
        assert_eq!(partial.stablecoin_usd_mode, StablecoinUsdMode::PublicFx);
        assert_eq!(
            partial.effective_model_label,
            "legacy-model+stablecoin:public_fx"
        );
        let invalid = runs.iter().find(|run| run.run_id == "invalid-run").unwrap();
        assert_eq!(invalid.stablecoin_usd_mode, StablecoinUsdMode::PublicFx);
        assert_eq!(
            invalid.effective_model_label,
            "invalid-model+stablecoin:public_fx"
        );
        drop(ledger);
    }

    let connection = Connection::open(&path).unwrap();
    let (mode, label): (String, String) = connection
        .query_row(
            "SELECT stablecoin_usd_mode,effective_model_label FROM runs WHERE run_id='partial-run'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(mode, "public_fx");
    assert_eq!(label, "legacy-model+stablecoin:public_fx");
    let (mode, label): (String, String) = connection
        .query_row(
            "SELECT stablecoin_usd_mode,effective_model_label FROM runs WHERE run_id='invalid-run'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(mode, "public_fx");
    assert_eq!(label, "invalid-model+stablecoin:public_fx");
}

fn public_fx_evidence(
    pair: FxPair,
    version: u64,
    bid: rust_decimal::Decimal,
    ask: rust_decimal::Decimal,
    selected: rust_decimal::Decimal,
) -> FxValuationEvidence {
    FxValuationEvidence::Public {
        pair,
        version: StateVersion(version),
        source_time: Some(MonotonicNs(89)),
        source_utc_ns: Some(1_000_000_089),
        admission_time: MonotonicNs(94),
        bid_usd_per_quote: bid,
        ask_usd_per_quote: ask,
        selected_rate_usd_per_quote: selected,
    }
}

#[test]
fn legacy_flat_entry_leg_fx_evidence_decodes_as_typed_public_evidence() {
    let expected = entry().decision.legs[0].clone();
    let mut legacy = serde_json::to_value(&expected).unwrap();
    let object = legacy.as_object_mut().unwrap();
    let fx = object.remove("fx_evidence").unwrap();
    object.insert("fx_pair".into(), fx["pair"].clone());
    object.insert("fx_version".into(), fx["version"].clone());
    object.insert("fx_source_time_ns".into(), fx["source_time"].clone());
    object.insert("fx_source_utc_ns".into(), fx["source_utc_ns"].clone());
    object.insert("fx_admission_time_ns".into(), fx["admission_time"].clone());
    object.insert(
        "fx_bid_usd_per_quote".into(),
        fx["bid_usd_per_quote"].clone(),
    );
    object.insert(
        "fx_ask_usd_per_quote".into(),
        fx["ask_usd_per_quote"].clone(),
    );
    object.insert(
        "selected_fx_rate_usd_per_quote".into(),
        fx["selected_rate_usd_per_quote"].clone(),
    );
    let decoded: EntryDecisionLegEvidence = serde_json::from_value(legacy).unwrap();

    assert_eq!(decoded, expected);
    let new_json = serde_json::to_value(decoded).unwrap();
    assert_eq!(new_json["fx_evidence"]["mode"], "public");
    assert!(new_json.get("fx_version").is_none());
    assert!(new_json.get("selected_fx_rate_usd_per_quote").is_none());
}

#[test]
fn run_stablecoin_provenance_is_queried_and_participates_in_idempotency() {
    let (_dir, ledger) = temp_ledger();
    let interval = ledger.run_intervals().unwrap().remove(0);
    assert_eq!(interval.stablecoin_usd_mode, StablecoinUsdMode::PublicFx);
    assert_eq!(
        interval.effective_model_label,
        "model-v1+stablecoin:public_fx"
    );

    let mut changed_mode = run_spec();
    changed_mode.stablecoin_usd_mode = StablecoinUsdMode::Parity;
    assert!(matches!(
        ledger.create_run(changed_mode),
        Err(LedgerError::Fatal(_))
    ));

    let (_dir, ledger) = temp_ledger();
    let mut changed_label = run_spec();
    changed_label.effective_model_label = "other+stablecoin:public_fx".into();
    assert!(matches!(
        ledger.create_run(changed_label),
        Err(LedgerError::Fatal(_))
    ));
}

#[test]
fn existing_runs_and_public_fills_migrate_without_inventing_parity_provenance() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("legacy.sqlite");
    let connection = Connection::open(&path).unwrap();
    connection
        .execute_batch(
            "CREATE TABLE runs(run_id TEXT PRIMARY KEY,started_at_ms INTEGER NOT NULL,stopped_at_ms INTEGER,initial_capital_usd TEXT NOT NULL,config_json TEXT NOT NULL,config_hash TEXT NOT NULL,fee_version TEXT NOT NULL,latency_model_version TEXT NOT NULL,reference_model_version TEXT NOT NULL,planned_stop INTEGER NOT NULL,stop_reason TEXT,fatal_message TEXT);
             CREATE TABLE paper_fills(fill_id TEXT PRIMARY KEY,intent_id TEXT NOT NULL,trade_id TEXT NOT NULL,venue INTEGER NOT NULL,side INTEGER NOT NULL,kind INTEGER NOT NULL,quantity TEXT NOT NULL,vwap_usd TEXT NOT NULL,notional_usd TEXT NOT NULL,fx_pair INTEGER NOT NULL,fx_version TEXT NOT NULL,fx_rate_usd_per_quote TEXT NOT NULL,signed_cash_flow_usd TEXT NOT NULL,fee_usd TEXT NOT NULL,committed_at_ms INTEGER NOT NULL,book_generation TEXT NOT NULL,book_version TEXT NOT NULL);",
        )
        .unwrap();
    connection
        .execute(
            "INSERT INTO runs VALUES (?1,1,NULL,'100000',?2,'legacy-hash','fee-v1','latency-v1','reference-v1',0,NULL,NULL)",
            params!["legacy-run", r#"{"model_version":"legacy-model"}"#],
        )
        .unwrap();
    connection
        .execute(
            "INSERT INTO paper_fills VALUES ('legacy-fill','legacy-intent','legacy-trade',0,1,0,'2','100','200',1,'41','0.9999','200','0.1',2,'3','4')",
            [],
        )
        .unwrap();
    drop(connection);

    let ledger = PaperLedger::open(&path).unwrap();
    let run = ledger.run_intervals().unwrap().remove(0);
    assert_eq!(run.stablecoin_usd_mode, StablecoinUsdMode::PublicFx);
    assert_eq!(
        run.effective_model_label,
        "legacy-model+stablecoin:public_fx"
    );
    assert!(matches!(
        ledger.fill_fx_evidence("legacy-fill").unwrap(),
        Some(FxValuationEvidence::Public {
            version: StateVersion(41),
            ..
        })
    ));
    drop(ledger);

    let connection = Connection::open(&path).unwrap();
    let columns = connection
        .prepare("PRAGMA table_info(paper_fills)")
        .unwrap()
        .query_map([], |row| {
            Ok((row.get::<_, String>(1)?, row.get::<_, bool>(3)?))
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert!(columns.contains(&("fx_version".into(), false)));
    assert!(columns.contains(&("fx_evidence_mode".into(), true)));
    assert!(columns.contains(&("fx_evidence_json".into(), true)));
    let (version, mode, json): (Option<String>, String, String) = connection
        .query_row(
            "SELECT fx_version,fx_evidence_mode,fx_evidence_json FROM paper_fills WHERE fill_id='legacy-fill'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(version.as_deref(), Some("41"));
    assert_eq!(mode, "public_fx");
    assert!(matches!(
        serde_json::from_str::<FxValuationEvidence>(&json).unwrap(),
        FxValuationEvidence::Public {
            version: StateVersion(41),
            ..
        }
    ));
}

fn intent(id: &str, venue: Venue, side: Side) -> IntentRecord {
    IntentRecord {
        intent_id: id.into(),
        leg_id: format!("leg-{id}"),
        venue,
        side,
        kind: IntentKind::Open,
        quantity: dec!(50),
        t0_monotonic_ns: 100,
        deadline_monotonic_ns: 200,
        configured_latency_ms: 50,
    }
}

fn entry() -> EntryCommit {
    EntryCommit {
        run_id: "run-1".into(),
        episode_id: "episode-1".into(),
        trade_id: "trade-1".into(),
        ticker: Ticker::Nvda,
        direction: Direction::SellLeftBuyRight,
        quantity: dec!(50),
        decision_risk_notional_usd: dec!(10_000),
        frozen_reference_bps: dec!(2.5),
        committed_at_ms: 100,
        left_reserve_usd: dec!(10_010),
        right_reserve_usd: dec!(9_990),
        decision: decision(),
        intents: [
            intent("intent-a", Venue::HyperliquidXyz, Side::Sell),
            intent("intent-b", Venue::LighterStandard, Side::Buy),
        ],
    }
}

fn decision() -> EntryDecisionEvidence {
    EntryDecisionEvidence {
        decision_id: "decision:trade-1".into(),
        economic_time_ns: 100,
        wall_time_ms: 100,
        scope: ScopeKey::new(CanonicalPair::HyperliquidXyzLighterStandard, Ticker::Nvda),
        session: 1,
        reference_mode: ReferenceMode::Adaptive,
        applied_reference_basis_bps: dec!(2.5),
        target_quantity: dec!(50),
        decision_risk_notional_usd: dec!(10_000),
        gross_convergence_capture_bps: dec!(20),
        open_taker_fees_bps: dec!(0.9),
        reserved_close_taker_fees_bps: dec!(0.9),
        exit_liquidity_reserve_bps: dec!(1),
        latency_failure_reserve_bps: dec!(0),
        funding_reserve_bps: dec!(0),
        candidate_net_bps: dec!(17.2),
        account_available: true,
        mutex_available: true,
        legs: [
            EntryDecisionLegEvidence {
                intent_id: "intent-a".into(),
                venue: Venue::HyperliquidXyz,
                side: Side::Sell,
                quantity: dec!(50),
                bids: vec![
                    Level::new(dec!(101), dec!(50)),
                    Level::new(dec!(100), dec!(50)),
                ],
                asks: vec![Level::new(dec!(102), dec!(50))],
                book_health: Health::Healthy,
                book_generation: Some(1),
                book_version: 7,
                book_cursor: Some(10),
                book_source_time_ns: Some(90),
                book_source_utc_ns: Some(1_000_000_090),
                book_admission_time_ns: Some(95),
                quote_asset: "USDC".into(),
                lot_size: dec!(1),
                min_quantity: dec!(1),
                min_notional_usd: dec!(1),
                fx_evidence: public_fx_evidence(
                    FxPair::UsdcUsd,
                    3,
                    dec!(0.999),
                    dec!(1.001),
                    dec!(0.999),
                ),
                vwap_native: dec!(101),
                vwap_usd: dec!(100.899),
                notional_native: dec!(5_050),
                notional_usd: dec!(5_044.95),
                worst_price_native: dec!(101),
                limit_price_native: dec!(101),
            },
            EntryDecisionLegEvidence {
                intent_id: "intent-b".into(),
                venue: Venue::LighterStandard,
                side: Side::Buy,
                quantity: dec!(50),
                bids: vec![Level::new(dec!(98), dec!(50))],
                asks: vec![
                    Level::new(dec!(99), dec!(50)),
                    Level::new(dec!(100), dec!(50)),
                ],
                book_health: Health::Healthy,
                book_generation: Some(2),
                book_version: 8,
                book_cursor: Some(11),
                book_source_time_ns: Some(91),
                book_source_utc_ns: Some(1_000_000_091),
                book_admission_time_ns: Some(96),
                quote_asset: "USDT".into(),
                lot_size: dec!(1),
                min_quantity: dec!(1),
                min_notional_usd: dec!(1),
                fx_evidence: FxValuationEvidence::Public {
                    pair: FxPair::UsdtUsd,
                    version: StateVersion(4),
                    source_time: Some(MonotonicNs(88)),
                    source_utc_ns: Some(1_000_000_088),
                    admission_time: MonotonicNs(93),
                    bid_usd_per_quote: dec!(0.998),
                    ask_usd_per_quote: dec!(1.002),
                    selected_rate_usd_per_quote: dec!(1.002),
                },
                vwap_native: dec!(99),
                vwap_usd: dec!(99.198),
                notional_native: dec!(4_950),
                notional_usd: dec!(4_959.9),
                worst_price_native: dec!(99),
                limit_price_native: dec!(99),
            },
        ],
    }
}

fn entry_with_mode(mode: StablecoinUsdMode) -> EntryCommit {
    let mut value = entry();
    if mode == StablecoinUsdMode::Parity {
        for leg in &mut value.decision.legs {
            leg.fx_evidence = FxValuationEvidence::Parity {
                pair: leg.fx_evidence.pair(),
                selected_rate_usd_per_quote: dec!(1),
            };
            leg.notional_usd = leg.notional_native;
            leg.vwap_usd = leg.vwap_native;
        }
    }
    value
}

#[test]
fn parity_entry_evidence_is_fatal_for_public_fx_run() {
    let (_dir, ledger) = temp_ledger_with_mode(StablecoinUsdMode::PublicFx);

    assert!(matches!(
        ledger.commit_entry(entry_with_mode(StablecoinUsdMode::Parity)),
        Err(LedgerError::Fatal(_))
    ));
    assert_eq!(ledger.trade_count().unwrap(), 0);
}

#[test]
fn public_entry_evidence_is_fatal_for_parity_run() {
    let (_dir, ledger) = temp_ledger_with_mode(StablecoinUsdMode::Parity);

    assert!(matches!(
        ledger.commit_entry(entry_with_mode(StablecoinUsdMode::PublicFx)),
        Err(LedgerError::Fatal(_))
    ));
    assert_eq!(ledger.trade_count().unwrap(), 0);
}

#[test]
fn entry_trade_intents_and_full_decision_evidence_commit_atomically() {
    let (_dir, ledger) = temp_ledger();
    let entry = entry();

    assert_eq!(
        ledger.commit_entry(entry.clone()).unwrap(),
        LedgerMutationOutcome::Committed
    );
    assert_eq!(
        ledger.entry_decision("trade-1").unwrap(),
        Some(entry.decision)
    );
    assert_eq!(ledger.entry_decision_count().unwrap(), 1);
    assert_eq!(ledger.entry_decision_leg_count().unwrap(), 2);
}

#[test]
fn entry_decision_aggregates_must_reproduce_from_persisted_book_levels() {
    let (_dir, ledger) = temp_ledger();
    let mut forged = entry();
    let leg = &mut forged.decision.legs[0];
    leg.vwap_native = dec!(99);
    leg.vwap_usd = dec!(98.901);
    leg.notional_native = dec!(4_950);
    leg.notional_usd = dec!(4_945.05);
    leg.worst_price_native = dec!(99);
    leg.limit_price_native = dec!(99);

    assert!(matches!(
        ledger.commit_entry(forged),
        Err(LedgerError::Validation(_))
    ));
    assert_eq!(ledger.trade_count().unwrap(), 0);
    assert_eq!(ledger.entry_decision_count().unwrap(), 0);
}

#[test]
fn reproduced_sweep_uses_pricing_order_of_operations_for_fractional_vwap() {
    let (_dir, ledger) = temp_ledger();
    let mut value = entry();
    value.quantity = dec!(3);
    value.decision.target_quantity = dec!(3);
    for intent in &mut value.intents {
        intent.quantity = dec!(3);
    }
    for (leg, notional) in value.decision.legs.iter_mut().zip([dec!(301), dec!(299)]) {
        leg.quantity = dec!(3);
        match leg.side {
            Side::Sell => {
                leg.bids = vec![
                    Level::new(dec!(101), dec!(1)),
                    Level::new(dec!(100), dec!(2)),
                ];
                leg.asks = vec![Level::new(dec!(102), dec!(3))];
                leg.worst_price_native = dec!(100);
            }
            Side::Buy => {
                leg.bids = vec![Level::new(dec!(98), dec!(3))];
                leg.asks = vec![
                    Level::new(dec!(99), dec!(1)),
                    Level::new(dec!(100), dec!(2)),
                ];
                leg.worst_price_native = dec!(100);
            }
        }
        leg.limit_price_native = leg.worst_price_native;
        leg.notional_native = notional;
        leg.vwap_native = notional / leg.quantity;
        leg.notional_usd = notional * leg.fx_evidence.selected_rate_usd_per_quote();
        leg.vwap_usd = leg.notional_usd / leg.quantity;
    }
    assert_eq!(
        ledger.commit_entry(value).unwrap(),
        LedgerMutationOutcome::Committed
    );
}

#[test]
fn reused_trade_id_with_changed_decision_evidence_is_ledger_fatal() {
    let (_dir, ledger) = temp_ledger();
    let first = entry();
    ledger.commit_entry(first.clone()).unwrap();
    assert_eq!(
        ledger.commit_entry(first).unwrap(),
        LedgerMutationOutcome::AlreadyCommitted
    );

    let mut changed = entry();
    changed.decision.legs[0].book_cursor = Some(11);
    assert!(matches!(
        ledger.commit_entry(changed),
        Err(LedgerError::Fatal(_))
    ));
}

#[test]
fn existing_trade_id_owner_collision_is_sticky_fatal() {
    let (_dir, ledger) = temp_ledger();
    ledger.commit_entry(entry()).unwrap();

    let mut conflicting = entry();
    conflicting.run_id = "missing-run".into();
    assert!(matches!(
        ledger.commit_entry(conflicting),
        Err(LedgerError::Fatal(_))
    ));
    assert!(ledger.is_fatal());
    assert!(matches!(
        ledger.mark_run_stopped("run-1", true, "blocked"),
        Err(LedgerError::Fatal(_))
    ));
}

fn fill() -> FillRecord {
    FillRecord {
        fill_id: "fill-a".into(),
        intent_id: "intent-a".into(),
        trade_id: "trade-1".into(),
        venue: Venue::HyperliquidXyz,
        side: Side::Sell,
        kind: IntentKind::Open,
        quantity: dec!(50),
        vwap_usd: dec!(200),
        notional_usd: dec!(10_000),
        signed_cash_flow_usd: dec!(10_000),
        fx_evidence: public_fx_evidence(FxPair::UsdcUsd, 1, dec!(1), dec!(1), dec!(1)),
        fee_usd: dec!(1.25),
        committed_at_ms: 200,
        book_generation: 1,
        book_version: 7,
    }
}

fn fill_with_mode(mode: StablecoinUsdMode) -> FillRecord {
    let mut value = fill();
    if mode == StablecoinUsdMode::Parity {
        value.fx_evidence = FxValuationEvidence::Parity {
            pair: FxPair::UsdcUsd,
            selected_rate_usd_per_quote: dec!(1),
        };
    }
    value
}

fn execution_attempt() -> ExecutionAttemptEvidence {
    ExecutionAttemptEvidence {
        attempt_id: "attempt:intent-a".into(),
        intent_id: "intent-a".into(),
        trade_id: "trade-1".into(),
        kind: IntentKind::Open,
        venue: Venue::HyperliquidXyz,
        side: Side::Sell,
        deadline_monotonic_ns: 200,
        book_state: ExecutionBookState::Eligible {
            health: Health::Healthy,
        },
        book_generation: Some(1),
        book_version: Some(7),
        book_cursor: Some(9),
        bids: vec![
            Level::new(dec!(201), dec!(20)),
            Level::new(dec!(199), dec!(40)),
        ],
        asks: vec![Level::new(dec!(202), dec!(50))],
        requested_quantity: dec!(50),
        limit_price_native: Some(dec!(199)),
        consumed_levels: vec![
            Level::new(dec!(201), dec!(20)),
            Level::new(dec!(199), dec!(30)),
        ],
        vwap_native: Some(dec!(199.8)),
        worst_price_native: Some(dec!(199)),
        stablecoin_usd_mode: StablecoinUsdMode::PublicFx,
        fx: ExecutionAttemptFxState::Evaluated {
            evidence: public_fx_evidence(FxPair::UsdcUsd, 1, dec!(1), dec!(1), dec!(1)),
        },
        outcome: ExecutionAttemptOutcome::Filled,
        grvt_bundle_ids: Vec::new(),
    }
}

#[test]
fn execution_attempt_commit_is_atomic_idempotent_and_conflicts_are_sticky_fatal() {
    let (dir, ledger) = temp_ledger();
    ledger.commit_entry(entry()).unwrap();
    let attempt = execution_attempt();
    let mut attempt_fill = fill();
    attempt_fill.fill_id = "fill:intent-a".into();
    attempt_fill.vwap_usd = dec!(199.8);
    attempt_fill.notional_usd = dec!(9990);
    attempt_fill.signed_cash_flow_usd = dec!(9990);
    assert_eq!(
        ledger
            .commit_execution_attempt(attempt.clone(), Some(attempt_fill.clone()), 200)
            .unwrap(),
        LedgerMutationOutcome::Committed
    );
    assert_eq!(ledger.execution_attempt_count().unwrap(), 1);
    assert_eq!(ledger.fill_count().unwrap(), 1);
    assert_eq!(
        ledger
            .commit_execution_attempt(attempt.clone(), Some(attempt_fill.clone()), 200)
            .unwrap(),
        LedgerMutationOutcome::AlreadyCommitted
    );
    assert_eq!(ledger.execution_attempt_count().unwrap(), 1);
    assert_eq!(ledger.fill_count().unwrap(), 1);
    drop(ledger);

    let ledger = PaperLedger::open(dir.path().join("paper.sqlite")).unwrap();
    assert_eq!(
        ledger.execution_attempt(&attempt.attempt_id).unwrap(),
        Some(attempt.clone())
    );
    let mut conflicting = attempt;
    conflicting.book_cursor = Some(10);
    assert!(matches!(
        ledger.commit_execution_attempt(conflicting, Some(attempt_fill), 200),
        Err(LedgerError::Fatal(_))
    ));
    assert!(ledger.is_fatal());
}

#[test]
fn legacy_null_execution_fx_state_is_rejected_as_ambiguous() {
    let mut json = serde_json::to_value(execution_attempt()).unwrap();
    json["fx"] = serde_json::Value::Null;

    assert!(serde_json::from_value::<ExecutionAttemptEvidence>(json).is_err());
}

#[test]
fn execution_fx_state_tags_are_explicit_and_wrong_gate_states_are_rejected() {
    let evaluated = ExecutionAttemptFxState::Evaluated {
        evidence: public_fx_evidence(FxPair::UsdcUsd, 1, dec!(1), dec!(1), dec!(1)),
    };
    let not_evaluated = ExecutionAttemptFxState::NotEvaluatedBeforeGate {
        pair: FxPair::UsdcUsd,
    };
    let unavailable = ExecutionAttemptFxState::Unavailable {
        pair: FxPair::UsdcUsd,
    };
    assert_eq!(
        serde_json::to_value(&evaluated).unwrap()["state"],
        "evaluated"
    );
    assert_eq!(
        serde_json::to_value(&not_evaluated).unwrap()["state"],
        "not_evaluated_before_gate"
    );
    assert_eq!(
        serde_json::to_value(&unavailable).unwrap()["state"],
        "unavailable"
    );

    let (_dir, ledger) = temp_ledger();
    ledger.commit_entry(entry()).unwrap();
    let mut attempt = execution_attempt();
    make_non_fill(&mut attempt, ExecutionAttemptOutcome::LimitFokRejected);
    attempt.limit_price_native = Some(dec!(200));
    attempt.fx = unavailable;
    assert!(matches!(
        ledger.commit_execution_attempt(attempt, None, 200),
        Err(LedgerError::Validation(_))
    ));

    let (_dir, ledger) = temp_ledger();
    ledger.commit_entry(entry()).unwrap();
    let mut attempt = execution_attempt();
    make_non_fill(&mut attempt, ExecutionAttemptOutcome::FxUnavailable);
    attempt.fx = not_evaluated;
    assert!(matches!(
        ledger.commit_execution_attempt(attempt, None, 200),
        Err(LedgerError::Validation(_))
    ));
}

#[test]
fn execution_book_state_rejects_versioned_empty_fok_and_outcome_mismatches() {
    assert_eq!(
        serde_json::to_value(ExecutionBookState::Unavailable).unwrap()["state"],
        "unavailable"
    );
    assert_eq!(
        serde_json::to_value(ExecutionBookState::ContinuityUnavailable {
            health: Health::Gap,
        })
        .unwrap()["state"],
        "continuity_unavailable"
    );
    assert_eq!(
        serde_json::to_value(ExecutionBookState::Eligible {
            health: Health::Healthy,
        })
        .unwrap()["state"],
        "eligible"
    );

    let (_dir, ledger) = temp_ledger();
    ledger.commit_entry(entry()).unwrap();
    let mut attempt = execution_attempt();
    make_non_fill(&mut attempt, ExecutionAttemptOutcome::LimitFokRejected);
    attempt.limit_price_native = Some(dec!(200));
    attempt.book_state = ExecutionBookState::Eligible {
        health: Health::Healthy,
    };
    attempt.bids.clear();
    attempt.asks.clear();
    attempt.fx = ExecutionAttemptFxState::NotEvaluatedBeforeGate {
        pair: FxPair::UsdcUsd,
    };
    assert!(matches!(
        ledger.commit_execution_attempt(attempt, None, 200),
        Err(LedgerError::Validation(_))
    ));

    let (_dir, ledger) = temp_ledger();
    ledger.commit_entry(entry()).unwrap();
    let mut attempt = execution_attempt();
    make_non_fill(&mut attempt, ExecutionAttemptOutcome::BookUnavailable);
    attempt.book_state = ExecutionBookState::Eligible {
        health: Health::Healthy,
    };
    attempt.book_generation = None;
    attempt.book_version = None;
    attempt.book_cursor = None;
    attempt.bids.clear();
    attempt.asks.clear();
    attempt.fx = ExecutionAttemptFxState::NotEvaluatedBeforeGate {
        pair: FxPair::UsdcUsd,
    };
    assert!(matches!(
        ledger.commit_execution_attempt(attempt, None, 200),
        Err(LedgerError::Validation(_))
    ));

    let (_dir, ledger) = temp_ledger();
    ledger.commit_entry(entry()).unwrap();
    let mut attempt = execution_attempt();
    make_non_fill(&mut attempt, ExecutionAttemptOutcome::ContinuityUnavailable);
    attempt.book_state = ExecutionBookState::Eligible {
        health: Health::Healthy,
    };
    attempt.fx = ExecutionAttemptFxState::NotEvaluatedBeforeGate {
        pair: FxPair::UsdcUsd,
    };
    assert!(matches!(
        ledger.commit_execution_attempt(attempt, None, 200),
        Err(LedgerError::Validation(_))
    ));
}

#[test]
fn execution_book_state_rejects_single_sided_eligible_book() {
    let (_dir, ledger) = temp_ledger();
    ledger.commit_entry(entry()).unwrap();
    let mut attempt = execution_attempt();
    attempt.asks.clear();

    assert!(matches!(
        ledger.commit_execution_attempt(attempt, Some(filled_attempt_fill()), 200),
        Err(LedgerError::Validation(_))
    ));
    assert_eq!(ledger.execution_attempt_count().unwrap(), 0);
    assert_eq!(ledger.fill_count().unwrap(), 0);
}

fn filled_attempt_fill() -> FillRecord {
    let mut attempt_fill = fill();
    attempt_fill.fill_id = "fill:intent-a".into();
    attempt_fill.vwap_usd = dec!(199.8);
    attempt_fill.notional_usd = dec!(9990);
    attempt_fill.signed_cash_flow_usd = dec!(9990);
    attempt_fill
}

#[test]
fn execution_attempt_rejects_public_cross_pair_fx() {
    let (_dir, ledger) = temp_ledger();
    ledger.commit_entry(entry()).unwrap();
    let mut attempt = execution_attempt();
    let wrong_public = public_fx_evidence(FxPair::UsdtUsd, 1, dec!(1), dec!(1), dec!(1));
    attempt.fx = ExecutionAttemptFxState::Evaluated {
        evidence: wrong_public.clone(),
    };
    let mut attempt_fill = filled_attempt_fill();
    attempt_fill.fx_evidence = wrong_public;
    assert!(matches!(
        ledger.commit_execution_attempt(attempt, Some(attempt_fill), 200),
        Err(LedgerError::Validation(_))
    ));
}

#[test]
fn execution_attempt_rejects_parity_cross_pair_fx() {
    let (_dir, ledger) = temp_ledger_with_mode(StablecoinUsdMode::Parity);
    ledger
        .commit_entry(entry_with_mode(StablecoinUsdMode::Parity))
        .unwrap();
    let wrong_parity = FxValuationEvidence::Parity {
        pair: FxPair::UsdtUsd,
        selected_rate_usd_per_quote: dec!(1),
    };
    let mut attempt = execution_attempt();
    attempt.stablecoin_usd_mode = StablecoinUsdMode::Parity;
    attempt.fx = ExecutionAttemptFxState::Evaluated {
        evidence: wrong_parity.clone(),
    };
    let mut attempt_fill = filled_attempt_fill();
    attempt_fill.fx_evidence = wrong_parity;
    assert!(matches!(
        ledger.commit_execution_attempt(attempt, Some(attempt_fill), 200),
        Err(LedgerError::Validation(_))
    ));
}

#[test]
fn execution_attempt_rejection_resolves_intent_without_creating_a_fill() {
    let (_dir, ledger) = temp_ledger();
    ledger.commit_entry(entry()).unwrap();
    let mut attempt = execution_attempt();
    attempt.outcome = ExecutionAttemptOutcome::LimitFokRejected;
    attempt.limit_price_native = Some(dec!(200));
    attempt.consumed_levels.clear();
    attempt.vwap_native = None;
    attempt.worst_price_native = None;
    attempt.fx = ExecutionAttemptFxState::NotEvaluatedBeforeGate {
        pair: FxPair::UsdcUsd,
    };

    assert_eq!(
        ledger
            .commit_execution_attempt(attempt.clone(), None, 200)
            .unwrap(),
        LedgerMutationOutcome::Committed
    );
    assert_eq!(
        ledger.execution_attempt(&attempt.attempt_id).unwrap(),
        Some(attempt)
    );
    assert_eq!(ledger.fill_count().unwrap(), 0);
    assert_eq!(ledger.execution_attempt_count().unwrap(), 1);
}

fn make_non_fill(attempt: &mut ExecutionAttemptEvidence, outcome: ExecutionAttemptOutcome) {
    attempt.outcome = outcome;
    attempt.consumed_levels.clear();
    attempt.vwap_native = None;
    attempt.worst_price_native = None;
}

#[test]
fn execution_attempt_outcome_matrix_rejects_parity_fx_unavailable() {
    let (_dir, ledger) = temp_ledger_with_mode(StablecoinUsdMode::Parity);
    ledger
        .commit_entry(entry_with_mode(StablecoinUsdMode::Parity))
        .unwrap();
    let mut attempt = execution_attempt();
    attempt.stablecoin_usd_mode = StablecoinUsdMode::Parity;
    attempt.fx = ExecutionAttemptFxState::Evaluated {
        evidence: FxValuationEvidence::Parity {
            pair: FxPair::UsdcUsd,
            selected_rate_usd_per_quote: dec!(1),
        },
    };
    make_non_fill(&mut attempt, ExecutionAttemptOutcome::FxUnavailable);

    assert!(matches!(
        ledger.commit_execution_attempt(attempt, None, 200),
        Err(LedgerError::Validation(_))
    ));
}

#[test]
fn execution_attempt_outcome_matrix_rejects_limit_fok_without_versioned_book() {
    let (_dir, ledger) = temp_ledger();
    ledger.commit_entry(entry()).unwrap();
    let mut attempt = execution_attempt();
    make_non_fill(&mut attempt, ExecutionAttemptOutcome::LimitFokRejected);
    attempt.limit_price_native = Some(dec!(200));
    attempt.book_version = None;
    attempt.fx = ExecutionAttemptFxState::NotEvaluatedBeforeGate {
        pair: FxPair::UsdcUsd,
    };

    assert!(matches!(
        ledger.commit_execution_attempt(attempt, None, 200),
        Err(LedgerError::Validation(_))
    ));
}

fn close_attempt_without_selected_book(ledger: &PaperLedger) -> ExecutionAttemptEvidence {
    ledger.commit_entry(entry()).unwrap();
    ledger
        .commit_action_intents(
            "trade-1",
            "ExitPending",
            &[IntentRecord {
                intent_id: "exit-a".into(),
                leg_id: "exit-left".into(),
                venue: Venue::HyperliquidXyz,
                side: Side::Buy,
                kind: IntentKind::Close,
                quantity: dec!(50),
                t0_monotonic_ns: 300,
                deadline_monotonic_ns: 350,
                configured_latency_ms: 50,
            }],
        )
        .unwrap();
    ExecutionAttemptEvidence {
        attempt_id: "attempt:exit-a".into(),
        intent_id: "exit-a".into(),
        trade_id: "trade-1".into(),
        kind: IntentKind::Close,
        venue: Venue::HyperliquidXyz,
        side: Side::Buy,
        deadline_monotonic_ns: 350,
        book_state: ExecutionBookState::Eligible {
            health: Health::Healthy,
        },
        book_generation: None,
        book_version: None,
        book_cursor: None,
        bids: Vec::new(),
        asks: Vec::new(),
        requested_quantity: dec!(50),
        limit_price_native: None,
        consumed_levels: Vec::new(),
        vwap_native: None,
        worst_price_native: None,
        stablecoin_usd_mode: StablecoinUsdMode::PublicFx,
        fx: ExecutionAttemptFxState::NotEvaluatedBeforeGate {
            pair: FxPair::UsdcUsd,
        },
        outcome: ExecutionAttemptOutcome::MarketFokRejected,
        grvt_bundle_ids: Vec::new(),
    }
}

#[test]
fn execution_attempt_outcome_matrix_rejects_market_fok_without_versioned_book() {
    let (_dir, ledger) = temp_ledger();
    let attempt = close_attempt_without_selected_book(&ledger);

    assert!(matches!(
        ledger.commit_execution_attempt(attempt, None, 350),
        Err(LedgerError::Validation(_))
    ));
}

#[test]
fn execution_attempt_outcome_matrix_rejects_continuity_without_selected_book() {
    let (_dir, ledger) = temp_ledger();
    ledger.commit_entry(entry()).unwrap();
    let mut attempt = execution_attempt();
    make_non_fill(&mut attempt, ExecutionAttemptOutcome::ContinuityUnavailable);
    attempt.book_state = ExecutionBookState::ContinuityUnavailable {
        health: Health::Healthy,
    };
    attempt.book_generation = None;
    attempt.book_version = None;
    attempt.book_cursor = None;
    attempt.bids.clear();
    attempt.asks.clear();
    attempt.fx = ExecutionAttemptFxState::NotEvaluatedBeforeGate {
        pair: FxPair::UsdcUsd,
    };

    assert!(matches!(
        ledger.commit_execution_attempt(attempt, None, 200),
        Err(LedgerError::Validation(_))
    ));
}

#[test]
fn execution_attempt_outcome_matrix_rejects_fx_unavailable_without_fok_book() {
    let (_dir, ledger) = temp_ledger();
    ledger.commit_entry(entry()).unwrap();
    let mut attempt = execution_attempt();
    make_non_fill(&mut attempt, ExecutionAttemptOutcome::FxUnavailable);
    attempt.book_generation = None;
    attempt.book_version = None;
    attempt.book_cursor = None;
    attempt.bids.clear();
    attempt.asks.clear();
    attempt.fx = ExecutionAttemptFxState::Unavailable {
        pair: FxPair::UsdcUsd,
    };

    assert!(matches!(
        ledger.commit_execution_attempt(attempt, None, 200),
        Err(LedgerError::Validation(_))
    ));
}

#[test]
fn execution_attempt_fill_rolls_back_evidence_and_resolution_on_late_transaction_failure() {
    let (dir, ledger) = temp_ledger();
    ledger.commit_entry(entry()).unwrap();
    let path = dir.path().join("paper.sqlite");
    let collision = Connection::open(&path).unwrap();
    collision
        .execute(
            "INSERT INTO account_snapshots(
             snapshot_id,run_id,venue,at_ms,available_usd,reserved_usd,equity_usd,mark_status)
             VALUES ('fill:fill:intent-a:0','run-1',0,199,'0','0','0','Available')",
            [],
        )
        .unwrap();
    drop(collision);
    let attempt = execution_attempt();
    let mut attempt_fill = fill();
    attempt_fill.fill_id = "fill:intent-a".into();
    attempt_fill.vwap_usd = dec!(199.8);
    attempt_fill.notional_usd = dec!(9990);
    attempt_fill.signed_cash_flow_usd = dec!(9990);

    assert!(matches!(
        ledger.commit_execution_attempt(attempt, Some(attempt_fill), 200),
        Err(LedgerError::Fatal(_))
    ));
    drop(ledger);

    let connection = Connection::open(&path).unwrap();
    assert_eq!(
        connection
            .query_row("SELECT COUNT(*) FROM paper_execution_attempts", [], |row| {
                row.get::<_, u64>(0)
            })
            .unwrap(),
        0
    );
    assert_eq!(
        connection
            .query_row("SELECT COUNT(*) FROM paper_fills", [], |row| row
                .get::<_, u64>(0))
            .unwrap(),
        0
    );
    let (status, resolved_at_ms, fees): (String, Option<i64>, String) = connection
        .query_row(
            "SELECT i.status,i.resolved_at_ms,t.fees_usd
             FROM paper_intents i JOIN paper_trades t ON t.trade_id=i.trade_id
             WHERE i.intent_id='intent-a'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(status, "Pending");
    assert_eq!(resolved_at_ms, None);
    assert_eq!(fees, "0");
}

#[test]
fn execution_attempt_fill_rolls_back_when_resolution_update_is_ignored() {
    let (dir, ledger) = temp_ledger();
    ledger.commit_entry(entry()).unwrap();
    let path = dir.path().join("paper.sqlite");
    let connection = Connection::open(&path).unwrap();
    connection
        .execute_batch(
            "CREATE TRIGGER ignore_filled_attempt_resolution
             BEFORE UPDATE OF status ON paper_intents
             WHEN OLD.intent_id='intent-a'
             BEGIN SELECT RAISE(IGNORE); END;",
        )
        .unwrap();
    drop(connection);
    let attempt = execution_attempt();
    let mut attempt_fill = fill();
    attempt_fill.fill_id = "fill:intent-a".into();
    attempt_fill.vwap_usd = dec!(199.8);
    attempt_fill.notional_usd = dec!(9990);
    attempt_fill.signed_cash_flow_usd = dec!(9990);

    assert!(matches!(
        ledger.commit_execution_attempt(attempt, Some(attempt_fill), 200),
        Err(LedgerError::Fatal(_))
    ));
    assert!(ledger.is_fatal());
    drop(ledger);

    let connection = Connection::open(&path).unwrap();
    assert_eq!(
        connection
            .query_row("SELECT COUNT(*) FROM paper_execution_attempts", [], |row| {
                row.get::<_, u64>(0)
            })
            .unwrap(),
        0
    );
    assert_eq!(
        connection
            .query_row("SELECT COUNT(*) FROM paper_fills", [], |row| row
                .get::<_, u64>(0))
            .unwrap(),
        0
    );
    let (status, resolved_at_ms, fees): (String, Option<i64>, String) = connection
        .query_row(
            "SELECT i.status,i.resolved_at_ms,t.fees_usd
             FROM paper_intents i JOIN paper_trades t ON t.trade_id=i.trade_id
             WHERE i.intent_id='intent-a'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(status, "Pending");
    assert_eq!(resolved_at_ms, None);
    assert_eq!(fees, "0");
}

#[test]
fn execution_attempt_rejection_rolls_back_evidence_when_resolution_update_fails() {
    let (dir, ledger) = temp_ledger();
    ledger.commit_entry(entry()).unwrap();
    let path = dir.path().join("paper.sqlite");
    let connection = Connection::open(&path).unwrap();
    connection
        .execute_batch(
            "CREATE TRIGGER fail_attempt_resolution
             BEFORE UPDATE ON paper_intents
             BEGIN SELECT RAISE(ABORT, 'forced resolution failure'); END;",
        )
        .unwrap();
    drop(connection);
    let mut attempt = execution_attempt();
    attempt.outcome = ExecutionAttemptOutcome::LimitFokRejected;
    attempt.limit_price_native = Some(dec!(200));
    attempt.consumed_levels.clear();
    attempt.vwap_native = None;
    attempt.worst_price_native = None;
    attempt.fx = ExecutionAttemptFxState::NotEvaluatedBeforeGate {
        pair: FxPair::UsdcUsd,
    };

    assert!(matches!(
        ledger.commit_execution_attempt(attempt, None, 200),
        Err(LedgerError::Fatal(_))
    ));
    drop(ledger);

    let connection = Connection::open(&path).unwrap();
    assert_eq!(
        connection
            .query_row("SELECT COUNT(*) FROM paper_execution_attempts", [], |row| {
                row.get::<_, u64>(0)
            })
            .unwrap(),
        0
    );
    let (status, resolved_at_ms): (String, Option<i64>) = connection
        .query_row(
            "SELECT status,resolved_at_ms FROM paper_intents WHERE intent_id='intent-a'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(status, "Pending");
    assert_eq!(resolved_at_ms, None);
}

#[test]
fn parity_fill_evidence_is_fatal_for_public_fx_run() {
    let (_dir, ledger) = temp_ledger_with_mode(StablecoinUsdMode::PublicFx);
    ledger
        .commit_entry(entry_with_mode(StablecoinUsdMode::PublicFx))
        .unwrap();

    assert!(matches!(
        ledger.commit_fill(fill_with_mode(StablecoinUsdMode::Parity)),
        Err(LedgerError::Fatal(_))
    ));
    assert_eq!(ledger.fill_count().unwrap(), 0);
}

#[test]
fn public_fill_evidence_is_fatal_for_parity_run() {
    let (_dir, ledger) = temp_ledger_with_mode(StablecoinUsdMode::Parity);
    ledger
        .commit_entry(entry_with_mode(StablecoinUsdMode::Parity))
        .unwrap();

    assert!(matches!(
        ledger.commit_fill(fill_with_mode(StablecoinUsdMode::PublicFx)),
        Err(LedgerError::Fatal(_))
    ));
    assert_eq!(ledger.fill_count().unwrap(), 0);
}

#[test]
fn parity_fx_evidence_writes_null_public_version_and_tagged_payload() {
    let (dir, ledger) = temp_ledger_with_mode(StablecoinUsdMode::Parity);
    ledger
        .commit_entry(entry_with_mode(StablecoinUsdMode::Parity))
        .unwrap();
    ledger
        .commit_fill(fill_with_mode(StablecoinUsdMode::Parity))
        .unwrap();
    drop(ledger);

    let connection = Connection::open(dir.path().join("paper.sqlite")).unwrap();
    let (version, mode, json): (Option<String>, String, String) = connection
        .query_row(
            "SELECT fx_version,fx_evidence_mode,fx_evidence_json FROM paper_fills WHERE fill_id='fill-a'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(version, None);
    assert_eq!(mode, "parity");
    assert_eq!(
        serde_json::from_str::<FxValuationEvidence>(&json).unwrap(),
        FxValuationEvidence::Parity {
            pair: FxPair::UsdcUsd,
            selected_rate_usd_per_quote: dec!(1),
        }
    );
}

#[test]
fn same_fill_id_is_idempotent_and_does_not_charge_twice() {
    let (_dir, ledger) = temp_ledger();
    ledger.commit_entry(entry()).unwrap();
    assert_eq!(
        ledger.commit_fill(fill()).unwrap(),
        LedgerMutationOutcome::Committed
    );
    assert_eq!(
        ledger.commit_fill(fill()).unwrap(),
        LedgerMutationOutcome::AlreadyCommitted
    );
    assert_eq!(ledger.fill_count().unwrap(), 1);
    assert_eq!(ledger.total_fees().unwrap(), dec!(1.25));
}

#[test]
fn existing_fill_id_owner_collision_is_sticky_fatal() {
    let (_dir, ledger) = temp_ledger();
    ledger.commit_entry(entry()).unwrap();
    ledger.commit_fill(fill()).unwrap();

    let mut conflicting = fill();
    conflicting.trade_id = "missing-trade".into();
    assert!(matches!(
        ledger.commit_fill(conflicting),
        Err(LedgerError::Fatal(_))
    ));
    assert!(ledger.is_fatal());
    assert!(matches!(
        ledger.mark_run_stopped("run-1", true, "blocked"),
        Err(LedgerError::Fatal(_))
    ));
}

#[test]
fn mutex_reserve_trade_and_two_intents_are_all_or_nothing() {
    let (_dir, ledger) = temp_ledger();
    let mut impossible = entry();
    impossible.left_reserve_usd = dec!(40_000);
    assert!(matches!(
        ledger.commit_entry(impossible),
        Err(LedgerError::InsufficientCapital { .. })
    ));
    assert_eq!(ledger.trade_count().unwrap(), 0);
    assert_eq!(ledger.intent_count().unwrap(), 0);
    assert_eq!(ledger.active_mutex_count().unwrap(), 0);
}

#[test]
fn venue_ticker_mutex_conflict_is_atomic_and_deterministic() {
    let (_dir, ledger) = temp_ledger();
    ledger.commit_entry(entry()).unwrap();
    let mut second = entry();
    second.trade_id = "trade-2".into();
    second.episode_id = "episode-2".into();
    second.intents[0].intent_id = "intent-c".into();
    second.intents[1].intent_id = "intent-d".into();
    second.decision.decision_id = "decision:trade-2".into();
    second.decision.legs[0].intent_id = "intent-c".into();
    second.decision.legs[1].intent_id = "intent-d".into();
    assert!(matches!(
        ledger.commit_entry(second),
        Err(LedgerError::MutexConflict { .. })
    ));
    assert_eq!(ledger.trade_count().unwrap(), 1);
    assert_eq!(ledger.intent_count().unwrap(), 2);
}

#[test]
fn same_cash_event_is_idempotent() {
    let (_dir, ledger) = temp_ledger();
    ledger.commit_entry(entry()).unwrap();
    let event = CashEventRecord {
        event_id: "funding-1".into(),
        run_id: "run-1".into(),
        trade_id: "trade-1".into(),
        venue: Venue::HyperliquidXyz,
        kind: "funding".into(),
        signed_amount_usd: dec!(-3.5),
        committed_at_ms: 300,
        evidence_status: "verified".into(),
    };
    ledger.commit_cash_event(event.clone()).unwrap();
    ledger.commit_cash_event(event).unwrap();
    assert_eq!(ledger.cash_event_count().unwrap(), 1);
    assert_eq!(ledger.total_cash_events().unwrap(), dec!(-3.5));
}

#[test]
fn terminal_release_is_idempotent_and_releases_both_mutexes_and_reserves() {
    let (_dir, ledger) = temp_ledger();
    ledger.commit_entry(entry()).unwrap();
    ledger.commit_fill(fill()).unwrap();
    let terminal = TerminalCommit {
        run_id: "run-1".into(),
        trade_id: "trade-1".into(),
        status: "Flat".into(),
        reason: "ReferenceCross".into(),
        realized_net_pnl_usd: Some(dec!(9998.75)),
        committed_at_ms: 400,
    };
    ledger.commit_terminal(terminal.clone()).unwrap();
    ledger.commit_terminal(terminal).unwrap();
    assert_eq!(ledger.active_mutex_count().unwrap(), 0);
    assert_eq!(ledger.total_reserved("run-1").unwrap(), dec!(0));
    let total_equity = Venue::ALL
        .into_iter()
        .map(|venue| ledger.account_equity("run-1", venue).unwrap())
        .sum::<rust_decimal::Decimal>();
    assert_eq!(total_equity, dec!(109998.75));
}

#[test]
fn terminal_rejects_realized_pnl_that_does_not_reconcile_to_ledger_cash_flows() {
    let (_dir, ledger) = temp_ledger();
    ledger.commit_entry(entry()).unwrap();
    ledger.commit_fill(fill()).unwrap();
    let mut terminal = TerminalCommit {
        run_id: "run-1".into(),
        trade_id: "trade-1".into(),
        status: "Flat".into(),
        reason: "test".into(),
        realized_net_pnl_usd: Some(dec!(1)),
        committed_at_ms: 400,
    };
    assert!(matches!(
        ledger.commit_terminal(terminal.clone()),
        Err(LedgerError::Validation(_))
    ));
    terminal.realized_net_pnl_usd = Some(dec!(9998.75));
    ledger.commit_terminal(terminal).unwrap();
}

#[test]
fn action_intent_retry_requires_an_identical_payload() {
    let (_dir, ledger) = temp_ledger();
    ledger.commit_entry(entry()).unwrap();
    let action = IntentRecord {
        intent_id: "exit-a".into(),
        leg_id: "exit-left".into(),
        venue: Venue::HyperliquidXyz,
        side: Side::Buy,
        kind: IntentKind::Close,
        quantity: dec!(50),
        t0_monotonic_ns: 300,
        deadline_monotonic_ns: 350,
        configured_latency_ms: 50,
    };
    assert_eq!(
        ledger
            .commit_action_intents("trade-1", "ExitPending", std::slice::from_ref(&action))
            .unwrap(),
        LedgerMutationOutcome::Committed
    );
    assert_eq!(
        ledger
            .commit_action_intents("trade-1", "ExitPending", std::slice::from_ref(&action))
            .unwrap(),
        LedgerMutationOutcome::AlreadyCommitted
    );
    let mut conflicting = action;
    conflicting.quantity = dec!(49);
    assert!(matches!(
        ledger.commit_action_intents("trade-1", "ExitPending", &[conflicting]),
        Err(LedgerError::Fatal(_))
    ));
}

#[test]
fn conflicting_retry_enters_sticky_ledger_fatal_and_blocks_mutations() {
    let (_dir, ledger) = temp_ledger();
    ledger.commit_entry(entry()).unwrap();
    ledger.commit_fill(fill()).unwrap();
    let mut conflicting = fill();
    conflicting.fee_usd = dec!(9);
    assert!(matches!(
        ledger.commit_fill(conflicting),
        Err(LedgerError::Fatal(_))
    ));
    assert!(ledger.is_fatal());
    assert!(matches!(
        ledger.commit_cash_event(CashEventRecord {
            event_id: "blocked".into(),
            run_id: "run-1".into(),
            trade_id: "trade-1".into(),
            venue: Venue::HyperliquidXyz,
            kind: "funding".into(),
            signed_amount_usd: dec!(1),
            committed_at_ms: 500,
            evidence_status: "verified".into(),
        }),
        Err(LedgerError::Fatal(_))
    ));
}

#[test]
fn fill_retry_compares_the_complete_economic_payload() {
    let (_dir, ledger) = temp_ledger();
    ledger.commit_entry(entry()).unwrap();
    ledger.commit_fill(fill()).unwrap();
    let mut conflicting = fill();
    conflicting.vwap_usd = dec!(201);
    assert!(matches!(
        ledger.commit_fill(conflicting),
        Err(LedgerError::Fatal(_))
    ));
}

#[test]
fn valuation_retry_rejects_a_conflicting_payload() {
    let (_dir, ledger) = temp_ledger();
    let valuation = ValuationRecord {
        valuation_id: "valuation-1".into(),
        run_id: "run-1".into(),
        trade_id: None,
        boundary_time_ms: 100,
        as_of_monotonic_ns: 99,
        value_usd: Some(dec!(5)),
        unavailable_reason: None,
        payload_json: "{}".into(),
    };
    assert_eq!(
        ledger.write_valuation(valuation.clone()).unwrap(),
        LedgerMutationOutcome::Committed
    );
    assert_eq!(
        ledger.write_valuation(valuation.clone()).unwrap(),
        LedgerMutationOutcome::AlreadyCommitted
    );
    let mut conflicting = valuation;
    conflicting.value_usd = Some(dec!(6));
    assert!(matches!(
        ledger.write_valuation(conflicting),
        Err(LedgerError::Fatal(_))
    ));
}

#[test]
fn wal_can_be_checkpointed_after_mutations() {
    let (_dir, ledger) = temp_ledger();
    ledger.commit_entry(entry()).unwrap();
    ledger.checkpoint_wal().unwrap();
    assert!(!ledger.is_fatal());
}

#[test]
fn entry_retry_compares_all_immutable_fields_and_intents() {
    let (_dir, ledger) = temp_ledger();
    ledger.commit_entry(entry()).unwrap();
    let mut conflicting = entry();
    conflicting.left_reserve_usd = dec!(10_011);
    assert!(matches!(
        ledger.commit_entry(conflicting),
        Err(LedgerError::Fatal(_))
    ));
}

#[test]
fn cash_event_retry_compares_venue_kind_time_and_evidence() {
    let (_dir, ledger) = temp_ledger();
    ledger.commit_entry(entry()).unwrap();
    let event = CashEventRecord {
        event_id: "funding-complete".into(),
        run_id: "run-1".into(),
        trade_id: "trade-1".into(),
        venue: Venue::HyperliquidXyz,
        kind: "funding".into(),
        signed_amount_usd: dec!(-1),
        committed_at_ms: 500,
        evidence_status: "verified".into(),
    };
    ledger.commit_cash_event(event.clone()).unwrap();
    let mut conflicting = event;
    conflicting.evidence_status = "unavailable".into();
    assert!(matches!(
        ledger.commit_cash_event(conflicting),
        Err(LedgerError::Fatal(_))
    ));
}

#[test]
fn reference_snapshot_retry_rejects_conflicting_evidence() {
    let (_dir, ledger) = temp_ledger();
    let snapshot = ReferenceSnapshotRecord {
        snapshot_id: "reference-1".into(),
        run_id: "run-1".into(),
        scope_key: "NVDA:HL-LIGHTER".into(),
        session: 1,
        tick_id: "tick-1".into(),
        sample_count: 60,
        applied_reference_bps: Some(dec!(2)),
        payload_json: "{}".into(),
    };
    assert_eq!(
        ledger.write_reference_snapshot(snapshot.clone()).unwrap(),
        LedgerMutationOutcome::Committed
    );
    assert_eq!(
        ledger.write_reference_snapshot(snapshot.clone()).unwrap(),
        LedgerMutationOutcome::AlreadyCommitted
    );
    let mut conflicting = snapshot;
    conflicting.sample_count = 61;
    assert!(matches!(
        ledger.write_reference_snapshot(conflicting),
        Err(LedgerError::Fatal(_))
    ));
}

#[test]
fn reference_snapshot_batch_is_atomic_and_idempotent() {
    let (dir, ledger) = temp_ledger();
    let snap = |id: &str| ReferenceSnapshotRecord {
        snapshot_id: id.into(),
        run_id: "run-1".into(),
        scope_key: "NVDA:HL-LIGHTER".into(),
        session: 1,
        tick_id: "tick-1".into(),
        sample_count: 60,
        applied_reference_bps: Some(dec!(2)),
        payload_json: "{}".into(),
    };

    assert_eq!(
        ledger.write_reference_snapshots(Vec::new()).unwrap(),
        Vec::new()
    );

    let batch = vec![
        snap("reference-a"),
        snap("reference-b"),
        snap("reference-c"),
    ];
    assert_eq!(
        ledger.write_reference_snapshots(batch.clone()).unwrap(),
        vec![LedgerMutationOutcome::Committed; 3]
    );
    assert_eq!(
        ledger.write_reference_snapshots(batch).unwrap(),
        vec![LedgerMutationOutcome::AlreadyCommitted; 3]
    );

    // A conflicting record anywhere in the batch rolls back the whole batch.
    let fresh = snap("reference-d");
    let mut conflicting = snap("reference-a");
    conflicting.sample_count = 61;
    assert!(matches!(
        ledger.write_reference_snapshots(vec![fresh.clone(), conflicting]),
        Err(LedgerError::Fatal(_))
    ));

    // Reopen the same database: the fresh row must not have survived the
    // rolled-back batch, so a clean write commits it as new.
    drop(ledger);
    let reopened = PaperLedger::open(dir.path().join("paper.sqlite")).unwrap();
    assert_eq!(
        reopened.write_reference_snapshot(fresh).unwrap(),
        LedgerMutationOutcome::Committed
    );
}

#[test]
fn health_rollup_retry_rejects_conflicting_evidence() {
    let (_dir, ledger) = temp_ledger();
    let rollup = HealthRollupRecord {
        rollup_id: "health-1".into(),
        run_id: "run-1".into(),
        at_ms: 60_000,
        payload_json: "{\"ready\":true}".into(),
    };
    assert_eq!(
        ledger.health_rollup(rollup.clone()).unwrap(),
        LedgerMutationOutcome::Committed
    );
    assert_eq!(
        ledger.health_rollup(rollup.clone()).unwrap(),
        LedgerMutationOutcome::AlreadyCommitted
    );
    let mut conflicting = rollup;
    conflicting.payload_json = "{\"ready\":false}".into();
    assert!(matches!(
        ledger.health_rollup(conflicting),
        Err(LedgerError::Fatal(_))
    ));
}
#[test]
fn unfinished_run_is_marked_interrupted_without_fabricating_activity() {
    let (_dir, ledger) = temp_ledger();
    assert_eq!(ledger.interrupt_unfinished_runs(1_000).unwrap(), 1);
    assert_eq!(
        ledger.run_stop("run-1").unwrap(),
        (false, Some("InterruptedAtCrash".into()))
    );
    assert_eq!(ledger.fill_count().unwrap(), 0);
    assert_eq!(ledger.cash_event_count().unwrap(), 0);
    assert_eq!(ledger.interrupt_unfinished_runs(2_000).unwrap(), 0);
}

#[test]
fn finalization_failure_downgrade_is_one_way_and_preserves_stop_time() {
    let (_dir, ledger) = temp_ledger();
    ledger.begin_run_finalization("run-1").unwrap();
    let pending = ledger.run_intervals().unwrap().pop().unwrap();
    assert!(pending.stopped_at_ms.is_some());
    assert!(!pending.planned_stop);
    assert_eq!(pending.stop_reason.as_deref(), Some("finalization-pending"));
    ledger
        .complete_run_finalization("run-1", true, "duration")
        .unwrap();
    let stopped_at_ms = pending.stopped_at_ms;

    assert_eq!(
        ledger
            .mark_run_finalization_failed(
                "run-1",
                true,
                "duration",
                "write paper-run.csv: access denied",
            )
            .unwrap(),
        LedgerMutationOutcome::Committed
    );
    assert_eq!(
        ledger
            .mark_run_finalization_failed(
                "run-1",
                true,
                "duration",
                "write paper-run.csv: access denied",
            )
            .unwrap(),
        LedgerMutationOutcome::AlreadyCommitted
    );
    let interval = ledger.run_intervals().unwrap().pop().unwrap();
    assert_eq!(interval.stopped_at_ms, stopped_at_ms);
    assert!(!interval.planned_stop);
    assert_eq!(interval.stop_reason.as_deref(), Some("finalization-fatal"));
    assert_eq!(
        ledger.run_fatal_message("run-1").unwrap().as_deref(),
        Some("write paper-run.csv: access denied")
    );

    assert!(ledger
        .mark_run_finalization_failed(
            "run-1",
            false,
            "finalization-fatal",
            "different later failure",
        )
        .is_err());
    assert!(ledger.mark_run_stopped("run-1", true, "duration").is_err());
    assert_eq!(
        ledger.run_fatal_message("run-1").unwrap().as_deref(),
        Some("write paper-run.csv: access denied")
    );
}

#[test]
fn runtime_fatal_survives_a_later_finalization_failure() {
    let (_dir, ledger) = temp_ledger();
    ledger.begin_run_finalization("run-1").unwrap();
    ledger
        .complete_run_finalization_with_fatal(
            "run-1",
            false,
            "runtime-fatal",
            Some("late scheduled action id=intent-a"),
        )
        .unwrap();

    ledger
        .mark_run_finalization_failed(
            "run-1",
            false,
            "runtime-fatal",
            "write paper-run.csv: access denied",
        )
        .unwrap();

    assert_eq!(
        ledger.run_stop("run-1").unwrap(),
        (false, Some("finalization-fatal".into()))
    );
    let fatal = ledger.run_fatal_message("run-1").unwrap().unwrap();
    assert!(fatal.contains("late scheduled action id=intent-a"));
    assert!(fatal.contains("write paper-run.csv: access denied"));
}

#[test]
fn clock_calibration_records_preserve_consensus_and_rejection_evidence() {
    let (_dir, ledger) = temp_ledger();
    let rejected = ClockCalibrationRecord {
        calibration_id: "clock-rejected-a".into(),
        run_id: "run-1".into(),
        at_ms: 1_000,
        record_kind: "sample".into(),
        host: Some("time-a.example".into()),
        resolved_ip: Some("203.0.113.10".into()),
        status: "RejectedRtt".into(),
        local_minus_utc_ns: Some(1_300_000_000),
        uncertainty_ns: Some(600_000_000),
        round_trip_ns: Some(1_200_000_000),
        detail_json: "{\"reason\":\"rtt\"}".into(),
    };
    let consensus = ClockCalibrationRecord {
        calibration_id: "clock-consensus-1".into(),
        run_id: "run-1".into(),
        at_ms: 1_001,
        record_kind: "consensus".into(),
        host: None,
        resolved_ip: None,
        status: "Healthy".into(),
        local_minus_utc_ns: Some(1_305_000_000),
        uncertainty_ns: Some(12_000_000),
        round_trip_ns: Some(24_000_000),
        detail_json: "{\"source_count\":2}".into(),
    };

    assert_eq!(
        ledger.write_clock_calibration(rejected.clone()).unwrap(),
        LedgerMutationOutcome::Committed
    );
    assert_eq!(
        ledger.write_clock_calibration(consensus.clone()).unwrap(),
        LedgerMutationOutcome::Committed
    );
    assert_eq!(
        ledger.write_clock_calibration(consensus.clone()).unwrap(),
        LedgerMutationOutcome::AlreadyCommitted
    );

    assert_eq!(
        ledger.clock_calibrations("run-1").unwrap(),
        vec![rejected, consensus],
    );
}

#[test]
fn schema_contains_only_the_sixteen_compact_logical_tables() {
    let (_dir, ledger) = temp_ledger();
    assert_eq!(
        ledger.logical_tables().unwrap(),
        vec![
            "account_snapshots",
            "clock_calibrations",
            "health_rollups",
            "opportunity_episodes",
            "paper_cash_events",
            "paper_entry_decision_legs",
            "paper_entry_decisions",
            "paper_execution_attempts",
            "paper_fills",
            "paper_intents",
            "paper_mutexes",
            "paper_trades",
            "recovery_attributions",
            "reference_snapshots",
            "runs",
            "valuation_snapshots",
        ]
    );
}

#[test]
fn create_run_initializes_exact_fixed_100k_venue_capital() {
    let (_dir, ledger) = temp_ledger();
    assert_eq!(
        ledger
            .account_equity("run-1", Venue::HyperliquidXyz)
            .unwrap(),
        dec!(33333.34)
    );
    assert_eq!(
        ledger
            .account_equity("run-1", Venue::LighterStandard)
            .unwrap(),
        dec!(33333.33)
    );
    assert_eq!(
        ledger.account_equity("run-1", Venue::Grvt).unwrap(),
        dec!(33333.33)
    );
}

#[test]
fn entry_admission_reports_real_capital_and_mutex_state_before_arbitration() {
    let (_dir, ledger) = temp_ledger();
    let venues = [
        (Venue::HyperliquidXyz, dec!(10_010)),
        (Venue::LighterStandard, dec!(9_990)),
    ];

    let ready = ledger
        .entry_admission("run-1", Ticker::Nvda, venues)
        .unwrap();
    assert!(ready.account_available);
    assert!(ready.mutex_available);

    let too_large = ledger
        .entry_admission(
            "run-1",
            Ticker::Nvda,
            [
                (Venue::HyperliquidXyz, dec!(40_000)),
                (Venue::LighterStandard, dec!(9_990)),
            ],
        )
        .unwrap();
    assert!(!too_large.account_available);
    assert!(too_large.mutex_available);

    ledger.commit_entry(entry()).unwrap();
    let locked = ledger
        .entry_admission("run-1", Ticker::Nvda, venues)
        .unwrap();
    assert!(locked.account_available);
    assert!(!locked.mutex_available);
}
