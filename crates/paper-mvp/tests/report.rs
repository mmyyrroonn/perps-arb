use paper_mvp::{
    CashEventRecord, Direction, EntryCommit, ExecutionAttemptEvidence, ExecutionAttemptFxState,
    ExecutionAttemptOutcome, ExecutionBookState, FillRecord, FxGatingRole, FxPair,
    FxValuationEvidence, Health, IntentKind, IntentRecord, Level, MonotonicNs,
    OpportunityEpisodeRecord, PaperLedger, PaperReportBuilder, ReferenceMode, ReportError, RunSpec,
    Side, StablecoinUsdMode, StateVersion, TerminalCommit, Ticker, ValuationRecord, Venue,
};
use rust_decimal_macros::dec;

mod support;

fn public_fx(pair: FxPair) -> FxValuationEvidence {
    FxValuationEvidence::Public {
        pair,
        version: StateVersion(1),
        source_time: None,
        source_utc_ns: None,
        admission_time: MonotonicNs::ZERO,
        bid_usd_per_quote: dec!(1),
        ask_usd_per_quote: dec!(1),
        selected_rate_usd_per_quote: dec!(1),
    }
}

fn ledger() -> (tempfile::TempDir, PaperLedger) {
    let dir = tempfile::tempdir().unwrap();
    let ledger = PaperLedger::open(dir.path().join("report.sqlite")).unwrap();
    ledger
        .create_run(RunSpec {
            run_id: "report-run".into(),
            started_at_ms: 0,
            config_json: "{}".into(),
            config_hash: "hash".into(),
            fee_version: "fee".into(),
            latency_model_version: "latency".into(),
            reference_model_version: "reference".into(),
            stablecoin_usd_mode: StablecoinUsdMode::PublicFx,
            effective_model_label: "paper-test+stablecoin:public_fx".into(),
        })
        .unwrap();
    ledger
        .mark_run_stopped_at("report-run", true, "duration", 1_000)
        .unwrap();

    (dir, ledger)
}

#[test]
fn stablecoin_run_provenance_is_present_in_every_report_format() {
    let (_dir, ledger) = ledger();
    let output = PaperReportBuilder::from_ledger(&ledger)
        .run_report()
        .unwrap();

    assert_eq!(
        output.model.stablecoin_usd_mode,
        Some(StablecoinUsdMode::PublicFx)
    );
    assert_eq!(
        output.model.effective_model_label.as_deref(),
        Some("paper-test+stablecoin:public_fx")
    );
    assert_eq!(output.model.fx_gating_role, Some(FxGatingRole::Blocking));
    assert!(output.markdown.contains("stablecoin_usd_mode=public_fx"));
    assert!(output.markdown.contains("fx_gating_role=blocking"));
    assert!(output
        .csv
        .contains("stablecoin_usd_mode,fx_gating_role,effective_model_label"));
    assert!(output
        .json_text
        .contains("\"effective_model_label\":\"paper-test+stablecoin:public_fx\""));
}

#[test]
fn parity_report_formats_share_mode_gating_role_and_public_data_status() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = PaperLedger::open(dir.path().join("parity-report.sqlite")).unwrap();
    ledger
        .create_run(RunSpec {
            run_id: "parity-report".into(),
            started_at_ms: 0,
            config_json: "{}".into(),
            config_hash: "parity-hash".into(),
            fee_version: "fee".into(),
            latency_model_version: "latency".into(),
            reference_model_version: "reference".into(),
            stablecoin_usd_mode: StablecoinUsdMode::Parity,
            effective_model_label: "paper-test+stablecoin:parity".into(),
        })
        .unwrap();
    ledger
        .mark_run_stopped_at("parity-report", true, "duration", 1_000)
        .unwrap();

    let output = PaperReportBuilder::from_ledger(&ledger)
        .run_report()
        .unwrap();
    assert_eq!(
        output.model.stablecoin_usd_mode,
        Some(StablecoinUsdMode::Parity)
    );
    assert_eq!(
        output.model.fx_gating_role,
        Some(FxGatingRole::DiagnosticOnly)
    );
    assert_eq!(
        output.model.actual_account_pnl_status,
        "UnavailablePublicDataOnly"
    );
    for rendered in [&output.markdown, &output.csv, &output.json_text] {
        assert!(rendered.contains("parity"));
        assert!(rendered.contains("diagnostic_only"));
        assert!(rendered.contains("UnavailablePublicDataOnly"));
    }
}

fn report_entry(
    run_id: &str,
    episode_id: &str,
    trade_id: &str,
    direction: Direction,
    committed_at_ms: i64,
    intents: [IntentRecord; 2],
) -> EntryCommit {
    EntryCommit {
        run_id: run_id.into(),
        episode_id: episode_id.into(),
        trade_id: trade_id.into(),
        ticker: Ticker::Nvda,
        direction,
        quantity: dec!(1),
        decision_risk_notional_usd: dec!(100),
        frozen_reference_bps: dec!(0),
        committed_at_ms,
        left_reserve_usd: dec!(100),
        right_reserve_usd: dec!(100),
        decision: support::entry_decision(
            trade_id,
            Ticker::Nvda,
            direction,
            dec!(1),
            dec!(100),
            dec!(0),
            committed_at_ms,
            &intents,
        ),
        intents,
    }
}

fn configured_ledger() -> (tempfile::TempDir, PaperLedger) {
    let dir = tempfile::tempdir().unwrap();
    let ledger = PaperLedger::open(dir.path().join("configured-report.sqlite")).unwrap();
    ledger
        .create_run(RunSpec {
            run_id: "configured-report".into(),
            started_at_ms: 0,
            config_json: serde_json::json!({
                "reference": { "mode": "zero" },
                "venues": {
                    "hyperliquid_xyz": { "latency_ms": 50 },
                    "grvt": { "latency_ms": 50 },
                    "lighter_standard": { "latency_ms": 300 }
                }
            })
            .to_string(),
            config_hash: "hash".into(),
            fee_version: "fee".into(),
            latency_model_version: "latency".into(),
            reference_model_version: "reference".into(),
            stablecoin_usd_mode: StablecoinUsdMode::PublicFx,
            effective_model_label: "paper-test+stablecoin:public_fx".into(),
        })
        .unwrap();
    (dir, ledger)
}

fn report_fill(
    fill_id: &str,
    intent_id: &str,
    trade_id: &str,
    execution: (Venue, Side, IntentKind),
    signed_cash_flow_usd: rust_decimal::Decimal,
    fee_usd: rust_decimal::Decimal,
) -> FillRecord {
    let (venue, side, kind) = execution;
    FillRecord {
        fill_id: fill_id.into(),
        intent_id: intent_id.into(),
        trade_id: trade_id.into(),
        venue,
        side,
        kind,
        quantity: dec!(1),
        vwap_usd: signed_cash_flow_usd.abs(),
        notional_usd: signed_cash_flow_usd.abs(),
        fx_evidence: public_fx(paper_mvp::pair_for_venue(venue)),
        signed_cash_flow_usd,
        fee_usd,
        committed_at_ms: 10,
        book_generation: 1,
        book_version: 1,
    }
}

fn commit_report_fill(ledger: &PaperLedger, mut fill: FillRecord, deadline: u64) {
    fill.fill_id = format!("fill:{}", fill.intent_id);
    let price = fill.vwap_usd;
    let (bids, asks, consumed_levels) = match fill.side {
        Side::Buy => (
            vec![Level::new(price - dec!(1), fill.quantity)],
            vec![Level::new(price, fill.quantity)],
            vec![Level::new(price, fill.quantity)],
        ),
        Side::Sell => (
            vec![Level::new(price, fill.quantity)],
            vec![Level::new(price + dec!(1), fill.quantity)],
            vec![Level::new(price, fill.quantity)],
        ),
    };
    let attempt = ExecutionAttemptEvidence {
        attempt_id: format!("attempt:{}", fill.intent_id),
        intent_id: fill.intent_id.clone(),
        trade_id: fill.trade_id.clone(),
        kind: fill.kind,
        venue: fill.venue,
        side: fill.side,
        deadline_monotonic_ns: deadline,
        book_state: ExecutionBookState::Eligible {
            health: Health::Healthy,
        },
        book_generation: Some(fill.book_generation),
        book_version: Some(fill.book_version),
        book_cursor: Some(1),
        bids,
        asks,
        requested_quantity: fill.quantity,
        limit_price_native: (fill.kind == IntentKind::Open).then_some(price),
        consumed_levels,
        vwap_native: Some(price),
        worst_price_native: Some(price),
        stablecoin_usd_mode: StablecoinUsdMode::PublicFx,
        fx: ExecutionAttemptFxState::Evaluated {
            evidence: fill.fx_evidence.clone(),
        },
        outcome: ExecutionAttemptOutcome::Filled,
        grvt_bundle_ids: Vec::new(),
    };
    ledger
        .commit_execution_attempt(attempt, Some(fill.clone()), fill.committed_at_ms)
        .unwrap();
}

#[allow(clippy::too_many_arguments)]
fn commit_report_rejection(
    ledger: &PaperLedger,
    intent_id: &str,
    trade_id: &str,
    venue: Venue,
    side: Side,
    kind: IntentKind,
    deadline: u64,
    outcome: ExecutionAttemptOutcome,
    resolved_at_ms: i64,
) {
    let (book_generation, book_version, book_cursor, bids, asks) =
        if outcome == ExecutionAttemptOutcome::BookUnavailable {
            (None, None, None, Vec::new(), Vec::new())
        } else {
            let (bids, asks) = match (outcome, side) {
                (ExecutionAttemptOutcome::LimitFokRejected, Side::Buy) => (
                    vec![Level::new(dec!(99), dec!(1))],
                    vec![Level::new(dec!(101), dec!(1))],
                ),
                (ExecutionAttemptOutcome::LimitFokRejected, Side::Sell) => (
                    vec![Level::new(dec!(99), dec!(1))],
                    vec![Level::new(dec!(101), dec!(1))],
                ),
                (_, Side::Buy) => (
                    vec![Level::new(dec!(99), dec!(1))],
                    vec![Level::new(dec!(100), dec!(0.5))],
                ),
                (_, Side::Sell) => (
                    vec![Level::new(dec!(100), dec!(0.5))],
                    vec![Level::new(dec!(101), dec!(1))],
                ),
            };
            (Some(1), Some(1), Some(1), bids, asks)
        };
    let attempt = ExecutionAttemptEvidence {
        attempt_id: format!("attempt:{intent_id}"),
        intent_id: intent_id.into(),
        trade_id: trade_id.into(),
        kind,
        venue,
        side,
        deadline_monotonic_ns: deadline,
        book_state: match outcome {
            ExecutionAttemptOutcome::BookUnavailable => ExecutionBookState::Unavailable,
            ExecutionAttemptOutcome::ContinuityUnavailable => {
                ExecutionBookState::ContinuityUnavailable {
                    health: Health::Healthy,
                }
            }
            ExecutionAttemptOutcome::Filled
            | ExecutionAttemptOutcome::LimitFokRejected
            | ExecutionAttemptOutcome::MarketFokRejected
            | ExecutionAttemptOutcome::FxUnavailable => ExecutionBookState::Eligible {
                health: Health::Healthy,
            },
        },
        book_generation,
        book_version,
        book_cursor,
        bids,
        asks,
        requested_quantity: dec!(1),
        limit_price_native: (kind == IntentKind::Open).then_some(dec!(100)),
        consumed_levels: Vec::new(),
        vwap_native: None,
        worst_price_native: None,
        stablecoin_usd_mode: StablecoinUsdMode::PublicFx,
        fx: if outcome == ExecutionAttemptOutcome::FxUnavailable {
            ExecutionAttemptFxState::Unavailable {
                pair: paper_mvp::pair_for_venue(venue),
            }
        } else {
            ExecutionAttemptFxState::NotEvaluatedBeforeGate {
                pair: paper_mvp::pair_for_venue(venue),
            }
        },
        outcome,
        grvt_bundle_ids: Vec::new(),
    };
    ledger
        .commit_execution_attempt(attempt, None, resolved_at_ms)
        .unwrap();
}

fn ledger_with_one_resolved_attempt(filled: bool) -> (tempfile::TempDir, PaperLedger) {
    let (dir, ledger) = ledger();
    ledger
        .commit_entry(report_entry(
            "report-run",
            "deep-attempt-episode",
            "deep-attempt-trade",
            Direction::SellLeftBuyRight,
            1,
            [
                IntentRecord {
                    intent_id: "deep-attempt-left".into(),
                    leg_id: "left".into(),
                    venue: Venue::HyperliquidXyz,
                    side: Side::Sell,
                    kind: IntentKind::Open,
                    quantity: dec!(1),
                    t0_monotonic_ns: 1,
                    deadline_monotonic_ns: 51,
                    configured_latency_ms: 50,
                },
                IntentRecord {
                    intent_id: "deep-attempt-right".into(),
                    leg_id: "right".into(),
                    venue: Venue::LighterStandard,
                    side: Side::Buy,
                    kind: IntentKind::Open,
                    quantity: dec!(1),
                    t0_monotonic_ns: 1,
                    deadline_monotonic_ns: 301,
                    configured_latency_ms: 300,
                },
            ],
        ))
        .unwrap();
    if filled {
        commit_report_fill(
            &ledger,
            report_fill(
                "ignored",
                "deep-attempt-left",
                "deep-attempt-trade",
                (Venue::HyperliquidXyz, Side::Sell, IntentKind::Open),
                dec!(100),
                dec!(0.1),
            ),
            51,
        );
    } else {
        commit_report_rejection(
            &ledger,
            "deep-attempt-left",
            "deep-attempt-trade",
            Venue::HyperliquidXyz,
            Side::Sell,
            IntentKind::Open,
            51,
            ExecutionAttemptOutcome::LimitFokRejected,
            20,
        );
    }
    assert!(
        PaperReportBuilder::from_ledger(&ledger)
            .run_report()
            .unwrap()
            .model
            .entry_evidence_integrity_ok
    );
    (dir, ledger)
}

#[test]
fn separate_execution_metrics_match_ledger_in_every_format() {
    let (_dir, ledger) = configured_ledger();
    ledger
        .upsert_opportunity_episode(OpportunityEpisodeRecord {
            episode_id: "opportunity-1".into(),
            run_id: "configured-report".into(),
            scope_key: "nvda:hl-lighter".into(),
            direction: 0,
            status: "Committed".into(),
            started_at_ms: 1,
            ended_at_ms: Some(2),
            payload_json: "{}".into(),
        })
        .unwrap();

    ledger
        .commit_entry(report_entry(
            "configured-report",
            "rejected-episode",
            "rejected",
            Direction::SellLeftBuyRight,
            1,
            [
                IntentRecord {
                    intent_id: "rejected-limit".into(),
                    leg_id: "left".into(),
                    venue: Venue::HyperliquidXyz,
                    side: Side::Sell,
                    kind: IntentKind::Open,
                    quantity: dec!(1),
                    t0_monotonic_ns: 1,
                    deadline_monotonic_ns: 51,
                    configured_latency_ms: 50,
                },
                IntentRecord {
                    intent_id: "rejected-market".into(),
                    leg_id: "right".into(),
                    venue: Venue::LighterStandard,
                    side: Side::Buy,
                    kind: IntentKind::Open,
                    quantity: dec!(1),
                    t0_monotonic_ns: 1,
                    deadline_monotonic_ns: 301,
                    configured_latency_ms: 300,
                },
            ],
        ))
        .unwrap();
    commit_report_rejection(
        &ledger,
        "rejected-limit",
        "rejected",
        Venue::HyperliquidXyz,
        Side::Sell,
        IntentKind::Open,
        51,
        ExecutionAttemptOutcome::LimitFokRejected,
        20,
    );
    commit_report_rejection(
        &ledger,
        "rejected-market",
        "rejected",
        Venue::LighterStandard,
        Side::Buy,
        IntentKind::Open,
        301,
        ExecutionAttemptOutcome::BookUnavailable,
        20,
    );
    ledger
        .commit_terminal(TerminalCommit {
            run_id: "configured-report".into(),
            trade_id: "rejected".into(),
            status: "Rejected".into(),
            reason: "BothEntryLegsRejected".into(),
            realized_net_pnl_usd: None,
            committed_at_ms: 20,
        })
        .unwrap();

    ledger
        .commit_entry(report_entry(
            "configured-report",
            "recovered-episode",
            "recovered",
            Direction::BuyLeftSellRight,
            2,
            [
                IntentRecord {
                    intent_id: "recovered-open".into(),
                    leg_id: "left".into(),
                    venue: Venue::HyperliquidXyz,
                    side: Side::Buy,
                    kind: IntentKind::Open,
                    quantity: dec!(1),
                    t0_monotonic_ns: 2,
                    deadline_monotonic_ns: 52,
                    configured_latency_ms: 50,
                },
                IntentRecord {
                    intent_id: "recovered-reject".into(),
                    leg_id: "right".into(),
                    venue: Venue::LighterStandard,
                    side: Side::Sell,
                    kind: IntentKind::Open,
                    quantity: dec!(1),
                    t0_monotonic_ns: 2,
                    deadline_monotonic_ns: 302,
                    configured_latency_ms: 300,
                },
            ],
        ))
        .unwrap();
    commit_report_fill(
        &ledger,
        report_fill(
            "recovered-open-fill",
            "recovered-open",
            "recovered",
            (Venue::HyperliquidXyz, Side::Buy, IntentKind::Open),
            dec!(-100),
            dec!(0.1),
        ),
        52,
    );
    commit_report_rejection(
        &ledger,
        "recovered-reject",
        "recovered",
        Venue::LighterStandard,
        Side::Sell,
        IntentKind::Open,
        302,
        ExecutionAttemptOutcome::ContinuityUnavailable,
        30,
    );
    ledger
        .commit_action_intents(
            "recovered",
            "EntryLeggingFailure",
            &[
                IntentRecord {
                    intent_id: "recovery-close".into(),
                    leg_id: "left".into(),
                    venue: Venue::HyperliquidXyz,
                    side: Side::Sell,
                    kind: IntentKind::Recovery,
                    quantity: dec!(1),
                    t0_monotonic_ns: 302,
                    deadline_monotonic_ns: 352,
                    configured_latency_ms: 50,
                },
                IntentRecord {
                    intent_id: "recovery-market-reject".into(),
                    leg_id: "right".into(),
                    venue: Venue::LighterStandard,
                    side: Side::Buy,
                    kind: IntentKind::Recovery,
                    quantity: dec!(1),
                    t0_monotonic_ns: 302,
                    deadline_monotonic_ns: 602,
                    configured_latency_ms: 300,
                },
            ],
        )
        .unwrap();
    commit_report_fill(
        &ledger,
        report_fill(
            "recovery-fill",
            "recovery-close",
            "recovered",
            (Venue::HyperliquidXyz, Side::Sell, IntentKind::Recovery),
            dec!(99),
            dec!(0.1),
        ),
        352,
    );
    commit_report_rejection(
        &ledger,
        "recovery-market-reject",
        "recovered",
        Venue::LighterStandard,
        Side::Buy,
        IntentKind::Recovery,
        602,
        ExecutionAttemptOutcome::MarketFokRejected,
        30,
    );
    ledger
        .commit_terminal(TerminalCommit {
            run_id: "configured-report".into(),
            trade_id: "recovered".into(),
            status: "FlatRecovered".into(),
            reason: "EntryLeggingRecovered".into(),
            realized_net_pnl_usd: Some(dec!(-1.2)),
            committed_at_ms: 30,
        })
        .unwrap();

    ledger
        .commit_entry(report_entry(
            "configured-report",
            "normal-episode",
            "normal",
            Direction::SellLeftBuyRight,
            3,
            [
                IntentRecord {
                    intent_id: "normal-open-left".into(),
                    leg_id: "left".into(),
                    venue: Venue::HyperliquidXyz,
                    side: Side::Sell,
                    kind: IntentKind::Open,
                    quantity: dec!(1),
                    t0_monotonic_ns: 3,
                    deadline_monotonic_ns: 53,
                    configured_latency_ms: 50,
                },
                IntentRecord {
                    intent_id: "normal-open-right".into(),
                    leg_id: "right".into(),
                    venue: Venue::LighterStandard,
                    side: Side::Buy,
                    kind: IntentKind::Open,
                    quantity: dec!(1),
                    t0_monotonic_ns: 3,
                    deadline_monotonic_ns: 303,
                    configured_latency_ms: 300,
                },
            ],
        ))
        .unwrap();
    for (fill, deadline) in [
        (
            report_fill(
                "normal-open-left-fill",
                "normal-open-left",
                "normal",
                (Venue::HyperliquidXyz, Side::Sell, IntentKind::Open),
                dec!(101),
                dec!(0.1),
            ),
            53,
        ),
        (
            report_fill(
                "normal-open-right-fill",
                "normal-open-right",
                "normal",
                (Venue::LighterStandard, Side::Buy, IntentKind::Open),
                dec!(-100),
                dec!(0.1),
            ),
            303,
        ),
    ] {
        commit_report_fill(&ledger, fill, deadline);
    }
    ledger
        .commit_action_intents(
            "normal",
            "Exiting",
            &[
                IntentRecord {
                    intent_id: "normal-close-left".into(),
                    leg_id: "left".into(),
                    venue: Venue::HyperliquidXyz,
                    side: Side::Buy,
                    kind: IntentKind::Close,
                    quantity: dec!(1),
                    t0_monotonic_ns: 400,
                    deadline_monotonic_ns: 450,
                    configured_latency_ms: 50,
                },
                IntentRecord {
                    intent_id: "normal-close-right".into(),
                    leg_id: "right".into(),
                    venue: Venue::LighterStandard,
                    side: Side::Sell,
                    kind: IntentKind::Close,
                    quantity: dec!(1),
                    t0_monotonic_ns: 400,
                    deadline_monotonic_ns: 700,
                    configured_latency_ms: 300,
                },
            ],
        )
        .unwrap();
    for (fill, deadline) in [
        (
            report_fill(
                "normal-close-left-fill",
                "normal-close-left",
                "normal",
                (Venue::HyperliquidXyz, Side::Buy, IntentKind::Close),
                dec!(-100),
                dec!(0.1),
            ),
            450,
        ),
        (
            report_fill(
                "normal-close-right-fill",
                "normal-close-right",
                "normal",
                (Venue::LighterStandard, Side::Sell, IntentKind::Close),
                dec!(102),
                dec!(0.1),
            ),
            700,
        ),
    ] {
        commit_report_fill(&ledger, fill, deadline);
    }
    ledger
        .commit_terminal(TerminalCommit {
            run_id: "configured-report".into(),
            trade_id: "normal".into(),
            status: "Flat".into(),
            reason: "ReferenceHit".into(),
            realized_net_pnl_usd: Some(dec!(2.6)),
            committed_at_ms: 40,
        })
        .unwrap();
    ledger
        .mark_run_stopped_at("configured-report", true, "duration", 1_000)
        .unwrap();

    let builder = PaperReportBuilder::from_ledger(&ledger);
    let output = builder.run_report().unwrap();
    let model = &output.model;
    assert_eq!(model.reference_mode, Some(ReferenceMode::Zero));
    assert_eq!(model.venue_latency_ms.hyperliquid_xyz, Some(50));
    assert_eq!(model.venue_latency_ms.grvt, Some(50));
    assert_eq!(model.venue_latency_ms.lighter_standard, Some(300));
    assert_eq!(model.opportunity_count, 1);
    assert_eq!(model.entry_decision_count, 3);
    assert_eq!(model.entry_fill_count, 3);
    assert_eq!(model.limit_fok_rejected_count, 1);
    assert_eq!(model.market_fok_rejected_count, 1);
    assert_eq!(model.book_unavailable_count, 1);
    assert_eq!(model.ws_continuity_unavailable_count, 1);
    assert_eq!(model.fx_unavailable_count, 0);
    assert_eq!(model.recovery_fill_count, 1);
    assert_eq!(model.recovery_fees_usd, dec!(0.1));
    assert_eq!(model.recovery_pnl_usd, Some(dec!(-1.2)));
    assert_eq!(model.normal_exit_fill_count, 2);
    assert_eq!(model.normal_exit_fees_usd, dec!(0.2));
    assert_eq!(model.normal_exit_pnl_usd, Some(dec!(2.6)));
    assert_eq!(model.actual_account_pnl_status, "UnavailablePublicDataOnly");
    assert!(output.markdown.contains("Limit FOK rejected: 1"));
    assert!(output.markdown.contains("Book unavailable: 1"));
    assert!(output.markdown.contains("Recovery PnL: -1.2 USD"));
    assert!(output.csv.contains("reference_mode"));
    assert!(output.csv.contains("limit_fok_rejected_count"));
    assert!(output.csv.contains("book_unavailable_count"));
    assert!(output
        .json_text
        .contains("\"actual_account_pnl_status\":\"UnavailablePublicDataOnly\""));
    assert!(output.json_text.contains("\"book_unavailable_count\":1"));

    let calendar = builder.calendar_reports().unwrap().remove(0).model;
    assert_eq!(calendar.reference_mode, Some(ReferenceMode::Zero));
    assert_eq!(calendar.venue_latency_ms.lighter_standard, Some(300));
    assert_eq!(calendar.opportunity_count, 1);
    assert_eq!(calendar.entry_decision_count, 3);
    assert_eq!(calendar.entry_decision_leg_count, 6);
    assert!(calendar.entry_evidence_integrity_ok);
    assert_eq!(calendar.entry_fill_count, 3);
    assert_eq!(calendar.limit_fok_rejected_count, 1);
    assert_eq!(calendar.market_fok_rejected_count, 1);
    assert_eq!(calendar.book_unavailable_count, 1);
    assert_eq!(calendar.recovery_fill_count, 1);
    assert_eq!(calendar.recovery_fees_usd, dec!(0.1));
    assert_eq!(calendar.recovery_pnl_usd, Some(dec!(-1.2)));
    assert_eq!(calendar.normal_exit_fill_count, 2);
    assert_eq!(calendar.normal_exit_fees_usd, dec!(0.2));
    assert_eq!(calendar.normal_exit_pnl_usd, Some(dec!(2.6)));
}

#[test]
fn markdown_csv_and_json_share_one_model_and_reconcile() {
    let (_dir, ledger) = ledger();
    let output = PaperReportBuilder::from_ledger(&ledger)
        .run_report()
        .unwrap();
    assert_eq!(output.json.total_pnl_usd, output.model.total_pnl_usd);
    assert_eq!(output.csv_model.total_pnl_usd, output.model.total_pnl_usd);
    assert!(output.markdown.contains("Reconciliation: PASS"));
    assert!(output
        .csv
        .contains("report-run,100000,0,0,0,100000,0,0,0,0,PASS"));
    assert_eq!(output.model.total_pnl_usd, Some(dec!(0)));
}

#[test]
fn missing_entry_decision_leg_fails_reconciliation_instead_of_reporting_pass() {
    let (dir, ledger) = ledger();
    let intents = [
        IntentRecord {
            intent_id: "integrity-left".into(),
            leg_id: "integrity-left".into(),
            venue: Venue::HyperliquidXyz,
            side: Side::Sell,
            kind: IntentKind::Open,
            quantity: dec!(1),
            t0_monotonic_ns: 1,
            deadline_monotonic_ns: 50_000_001,
            configured_latency_ms: 50,
        },
        IntentRecord {
            intent_id: "integrity-right".into(),
            leg_id: "integrity-right".into(),
            venue: Venue::LighterStandard,
            side: Side::Buy,
            kind: IntentKind::Open,
            quantity: dec!(1),
            t0_monotonic_ns: 1,
            deadline_monotonic_ns: 300_000_001,
            configured_latency_ms: 300,
        },
    ];
    ledger
        .commit_entry(report_entry(
            "report-run",
            "integrity-episode",
            "integrity-trade",
            Direction::SellLeftBuyRight,
            1,
            intents,
        ))
        .unwrap();
    drop(ledger);

    let connection = rusqlite::Connection::open(dir.path().join("report.sqlite")).unwrap();
    connection
        .execute(
            "DELETE FROM paper_entry_decision_legs WHERE intent_id='integrity-left'",
            [],
        )
        .unwrap();
    drop(connection);
    let ledger = PaperLedger::open(dir.path().join("report.sqlite")).unwrap();

    let output = PaperReportBuilder::from_ledger(&ledger)
        .run_report()
        .unwrap();
    assert_eq!(output.model.entry_decision_count, 1);
    assert_eq!(output.model.entry_decision_leg_count, 1);
    assert!(!output.model.entry_evidence_integrity_ok);
    assert_eq!(output.model.reconciliation, "ReconciliationFailed");
}

#[test]
fn resolved_intent_without_execution_attempt_fails_entry_evidence_integrity() {
    let (_dir, ledger) = ledger();
    let intents = [
        IntentRecord {
            intent_id: "attempt-integrity-left".into(),
            leg_id: "left".into(),
            venue: Venue::HyperliquidXyz,
            side: Side::Sell,
            kind: IntentKind::Open,
            quantity: dec!(1),
            t0_monotonic_ns: 1,
            deadline_monotonic_ns: 50_000_001,
            configured_latency_ms: 50,
        },
        IntentRecord {
            intent_id: "attempt-integrity-right".into(),
            leg_id: "right".into(),
            venue: Venue::LighterStandard,
            side: Side::Buy,
            kind: IntentKind::Open,
            quantity: dec!(1),
            t0_monotonic_ns: 1,
            deadline_monotonic_ns: 300_000_001,
            configured_latency_ms: 300,
        },
    ];
    ledger
        .commit_entry(report_entry(
            "report-run",
            "attempt-integrity-episode",
            "attempt-integrity-trade",
            Direction::SellLeftBuyRight,
            1,
            intents,
        ))
        .unwrap();
    ledger
        .mark_intent_failed("attempt-integrity-left", "LimitFokRejected", 20)
        .unwrap();

    let output = PaperReportBuilder::from_ledger(&ledger)
        .run_report()
        .unwrap();
    assert!(!output.model.entry_evidence_integrity_ok);
    assert_eq!(output.model.reconciliation, "ReconciliationFailed");
}

#[test]
fn execution_attempt_outcome_mismatch_fails_entry_evidence_integrity() {
    let (dir, ledger) = ledger();
    let intents = [
        IntentRecord {
            intent_id: "outcome-integrity-left".into(),
            leg_id: "left".into(),
            venue: Venue::HyperliquidXyz,
            side: Side::Sell,
            kind: IntentKind::Open,
            quantity: dec!(1),
            t0_monotonic_ns: 1,
            deadline_monotonic_ns: 51,
            configured_latency_ms: 50,
        },
        IntentRecord {
            intent_id: "outcome-integrity-right".into(),
            leg_id: "right".into(),
            venue: Venue::LighterStandard,
            side: Side::Buy,
            kind: IntentKind::Open,
            quantity: dec!(1),
            t0_monotonic_ns: 1,
            deadline_monotonic_ns: 301,
            configured_latency_ms: 300,
        },
    ];
    ledger
        .commit_entry(report_entry(
            "report-run",
            "outcome-integrity-episode",
            "outcome-integrity-trade",
            Direction::SellLeftBuyRight,
            1,
            intents,
        ))
        .unwrap();
    commit_report_rejection(
        &ledger,
        "outcome-integrity-left",
        "outcome-integrity-trade",
        Venue::HyperliquidXyz,
        Side::Sell,
        IntentKind::Open,
        51,
        ExecutionAttemptOutcome::LimitFokRejected,
        20,
    );
    drop(ledger);

    let connection = rusqlite::Connection::open(dir.path().join("report.sqlite")).unwrap();
    connection
        .execute(
            "UPDATE paper_intents SET failure_reason='FxUnavailable'
             WHERE intent_id='outcome-integrity-left'",
            [],
        )
        .unwrap();
    drop(connection);
    let ledger = PaperLedger::open(dir.path().join("report.sqlite")).unwrap();

    let output = PaperReportBuilder::from_ledger(&ledger)
        .run_report()
        .unwrap();
    assert!(!output.model.entry_evidence_integrity_ok);
    assert_eq!(output.model.reconciliation, "ReconciliationFailed");
}

#[test]
fn invalid_execution_attempt_json_fails_report_integrity() {
    let (dir, ledger) = ledger_with_one_resolved_attempt(false);
    drop(ledger);
    let path = dir.path().join("report.sqlite");
    let connection = rusqlite::Connection::open(&path).unwrap();
    connection
        .execute(
            "UPDATE paper_execution_attempts SET payload_json='{'
             WHERE attempt_id='attempt:deep-attempt-left'",
            [],
        )
        .unwrap();
    drop(connection);
    let ledger = PaperLedger::open(&path).unwrap();

    let output = PaperReportBuilder::from_ledger(&ledger)
        .run_report()
        .unwrap();
    assert!(!output.model.entry_evidence_integrity_ok);
    assert_eq!(output.model.reconciliation, "ReconciliationFailed");
}

#[test]
fn execution_attempt_payload_column_drift_fails_report_integrity() {
    let (dir, ledger) = ledger_with_one_resolved_attempt(false);
    drop(ledger);
    let path = dir.path().join("report.sqlite");
    let connection = rusqlite::Connection::open(&path).unwrap();
    let payload: String = connection
        .query_row(
            "SELECT payload_json FROM paper_execution_attempts
             WHERE attempt_id='attempt:deep-attempt-left'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let mut payload: serde_json::Value = serde_json::from_str(&payload).unwrap();
    payload["trade_id"] = serde_json::Value::String("drifted-trade".into());
    connection
        .execute(
            "UPDATE paper_execution_attempts SET payload_json=?1
             WHERE attempt_id='attempt:deep-attempt-left'",
            [serde_json::to_string(&payload).unwrap()],
        )
        .unwrap();
    drop(connection);
    let ledger = PaperLedger::open(&path).unwrap();

    let output = PaperReportBuilder::from_ledger(&ledger)
        .run_report()
        .unwrap();
    assert!(!output.model.entry_evidence_integrity_ok);
    assert_eq!(output.model.reconciliation, "ReconciliationFailed");
}

#[test]
fn rejection_attempt_owner_drift_fails_report_integrity() {
    let (dir, ledger) = ledger_with_one_resolved_attempt(false);
    drop(ledger);
    let path = dir.path().join("report.sqlite");
    let connection = rusqlite::Connection::open(&path).unwrap();
    let payload: String = connection
        .query_row(
            "SELECT payload_json FROM paper_execution_attempts
             WHERE attempt_id='attempt:deep-attempt-left'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let mut attempt: ExecutionAttemptEvidence = serde_json::from_str(&payload).unwrap();
    attempt.requested_quantity = dec!(2);
    connection
        .execute(
            "UPDATE paper_execution_attempts SET payload_json=?1
             WHERE attempt_id='attempt:deep-attempt-left'",
            [serde_json::to_string(&attempt).unwrap()],
        )
        .unwrap();
    drop(connection);
    let ledger = PaperLedger::open(&path).unwrap();

    let output = PaperReportBuilder::from_ledger(&ledger)
        .run_report()
        .unwrap();
    assert!(!output.model.entry_evidence_integrity_ok);
    assert_eq!(output.model.reconciliation, "ReconciliationFailed");
}

#[test]
fn coordinated_attempt_and_fill_owner_drift_fails_report_integrity() {
    let (dir, ledger) = ledger_with_one_resolved_attempt(true);
    drop(ledger);
    let path = dir.path().join("report.sqlite");
    let connection = rusqlite::Connection::open(&path).unwrap();
    let payload: String = connection
        .query_row(
            "SELECT payload_json FROM paper_execution_attempts
             WHERE attempt_id='attempt:deep-attempt-left'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let mut attempt: ExecutionAttemptEvidence = serde_json::from_str(&payload).unwrap();
    attempt.requested_quantity = dec!(2);
    attempt.bids[0].quantity = dec!(2);
    attempt.consumed_levels[0].quantity = dec!(2);
    connection
        .execute(
            "UPDATE paper_execution_attempts SET payload_json=?1
             WHERE attempt_id='attempt:deep-attempt-left'",
            [serde_json::to_string(&attempt).unwrap()],
        )
        .unwrap();
    connection
        .execute(
            "UPDATE paper_fills
             SET quantity='2',notional_usd='200',signed_cash_flow_usd='200'
             WHERE fill_id='fill:deep-attempt-left'",
            [],
        )
        .unwrap();
    drop(connection);
    let ledger = PaperLedger::open(&path).unwrap();

    let output = PaperReportBuilder::from_ledger(&ledger)
        .run_report()
        .unwrap();
    assert!(!output.model.entry_evidence_integrity_ok);
    assert_eq!(output.model.reconciliation, "ReconciliationFailed");
}

#[test]
fn fill_resolution_time_drift_fails_report_integrity() {
    let (dir, ledger) = ledger_with_one_resolved_attempt(true);
    drop(ledger);
    let path = dir.path().join("report.sqlite");
    let connection = rusqlite::Connection::open(&path).unwrap();
    connection
        .execute(
            "UPDATE paper_fills SET committed_at_ms=11
             WHERE fill_id='fill:deep-attempt-left'",
            [],
        )
        .unwrap();
    drop(connection);
    let ledger = PaperLedger::open(&path).unwrap();

    let output = PaperReportBuilder::from_ledger(&ledger)
        .run_report()
        .unwrap();
    assert!(!output.model.entry_evidence_integrity_ok);
    assert_eq!(output.model.reconciliation, "ReconciliationFailed");
}

#[test]
fn single_sided_eligible_attempt_fails_report_integrity() {
    let (dir, ledger) = ledger_with_one_resolved_attempt(true);
    drop(ledger);
    let path = dir.path().join("report.sqlite");
    let connection = rusqlite::Connection::open(&path).unwrap();
    let payload: String = connection
        .query_row(
            "SELECT payload_json FROM paper_execution_attempts
             WHERE attempt_id='attempt:deep-attempt-left'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let mut attempt: ExecutionAttemptEvidence = serde_json::from_str(&payload).unwrap();
    attempt.asks.clear();
    connection
        .execute(
            "UPDATE paper_execution_attempts SET payload_json=?1
             WHERE attempt_id='attempt:deep-attempt-left'",
            [serde_json::to_string(&attempt).unwrap()],
        )
        .unwrap();
    drop(connection);
    let ledger = PaperLedger::open(&path).unwrap();

    let output = PaperReportBuilder::from_ledger(&ledger)
        .run_report()
        .unwrap();
    assert!(!output.model.entry_evidence_integrity_ok);
    assert_eq!(output.model.reconciliation, "ReconciliationFailed");
}

#[test]
fn corrupt_fill_economics_book_or_fx_fails_report_integrity() {
    for mutation in [
        "UPDATE paper_fills SET notional_usd='999' WHERE fill_id='fill:deep-attempt-left'",
        "UPDATE paper_fills SET book_version='999' WHERE fill_id='fill:deep-attempt-left'",
        "UPDATE paper_fills SET fx_rate_usd_per_quote='0.5' WHERE fill_id='fill:deep-attempt-left'",
    ] {
        let (dir, ledger) = ledger_with_one_resolved_attempt(true);
        drop(ledger);
        let path = dir.path().join("report.sqlite");
        let connection = rusqlite::Connection::open(&path).unwrap();
        connection.execute(mutation, []).unwrap();
        drop(connection);
        let ledger = PaperLedger::open(&path).unwrap();

        let output = PaperReportBuilder::from_ledger(&ledger)
            .run_report()
            .unwrap();
        assert!(
            !output.model.entry_evidence_integrity_ok,
            "corrupt fill survived report integrity: {mutation}"
        );
        assert_eq!(output.model.reconciliation, "ReconciliationFailed");
    }
}

#[test]
fn unavailable_open_valuation_is_null_blank_and_never_zero_filled() {
    let (_dir, ledger) = ledger();
    ledger
        .commit_entry(report_entry(
            "report-run",
            "episode",
            "open-trade",
            Direction::SellLeftBuyRight,
            1,
            [
                IntentRecord {
                    intent_id: "a".into(),
                    leg_id: "a".into(),
                    venue: Venue::HyperliquidXyz,
                    side: Side::Sell,
                    kind: IntentKind::Open,
                    quantity: dec!(1),
                    t0_monotonic_ns: 1,
                    deadline_monotonic_ns: 2,
                    configured_latency_ms: 50,
                },
                IntentRecord {
                    intent_id: "b".into(),
                    leg_id: "b".into(),
                    venue: Venue::LighterStandard,
                    side: Side::Buy,
                    kind: IntentKind::Open,
                    quantity: dec!(1),
                    t0_monotonic_ns: 1,
                    deadline_monotonic_ns: 2,
                    configured_latency_ms: 300,
                },
            ],
        ))
        .unwrap();
    ledger
        .write_valuation(ValuationRecord {
            valuation_id: "cutoff-open".into(),
            run_id: "report-run".into(),
            trade_id: Some("open-trade".into()),
            boundary_time_ms: 10,
            as_of_monotonic_ns: 9,
            value_usd: None,
            unavailable_reason: Some("FokUnavailable".into()),
            payload_json: "{}".into(),
        })
        .unwrap();

    let output = PaperReportBuilder::from_ledger(&ledger)
        .run_report()
        .unwrap();
    assert_eq!(output.model.total_pnl_usd, None);
    assert_eq!(output.model.reconciliation, "UnresolvedTrades");
    assert!(output.markdown.contains("Total PnL: Unavailable"));
    assert!(output
        .csv
        .contains("report-run,100000,0,,,,0,0,1,0,UnresolvedTrades"));
    assert!(output.json_text.contains("\"total_pnl_usd\":null"));
}

#[test]
fn write_all_emits_the_same_markdown_csv_and_json_payloads() {
    let (_dir, ledger) = ledger();
    let output_dir = tempfile::tempdir().unwrap();
    let output = PaperReportBuilder::from_ledger(&ledger)
        .write_all(output_dir.path())
        .unwrap();
    assert_eq!(
        std::fs::read_to_string(output_dir.path().join("paper-run.md")).unwrap(),
        output.markdown
    );
    assert_eq!(
        std::fs::read_to_string(output_dir.path().join("paper-run.csv")).unwrap(),
        output.csv
    );
    assert_eq!(
        std::fs::read_to_string(output_dir.path().join("paper-run.json")).unwrap(),
        output.json_text
    );
    let calendar_path = output_dir
        .path()
        .join("calendar/1970-01-01/paper-calendar.json");
    let calendar: paper_mvp::RunReportModel =
        serde_json::from_slice(&std::fs::read(calendar_path).unwrap()).unwrap();
    assert_eq!(calendar.report_kind, "CalendarDay");
    assert_eq!(calendar.calendar_date.as_deref(), Some("1970-01-01"));
    assert_eq!(calendar.reconciliation, "PASS");
}

#[test]
fn unavailable_funding_evidence_can_never_report_pass() {
    let (_dir, ledger) = ledger();
    let trade_id = "funding-trade";
    ledger
        .commit_entry(report_entry(
            "report-run",
            "funding-episode",
            trade_id,
            Direction::SellLeftBuyRight,
            1,
            [
                IntentRecord {
                    intent_id: "funding-a".into(),
                    leg_id: "a".into(),
                    venue: Venue::HyperliquidXyz,
                    side: Side::Sell,
                    kind: IntentKind::Open,
                    quantity: dec!(1),
                    t0_monotonic_ns: 1,
                    deadline_monotonic_ns: 2,
                    configured_latency_ms: 50,
                },
                IntentRecord {
                    intent_id: "funding-b".into(),
                    leg_id: "b".into(),
                    venue: Venue::LighterStandard,
                    side: Side::Buy,
                    kind: IntentKind::Open,
                    quantity: dec!(1),
                    t0_monotonic_ns: 1,
                    deadline_monotonic_ns: 2,
                    configured_latency_ms: 300,
                },
            ],
        ))
        .unwrap();
    ledger
        .commit_cash_event(CashEventRecord {
            event_id: "funding-missing".into(),
            run_id: "report-run".into(),
            trade_id: trade_id.into(),
            venue: Venue::HyperliquidXyz,
            kind: "funding_unavailable".into(),
            signed_amount_usd: dec!(0),
            committed_at_ms: 10,
            evidence_status: "unavailable".into(),
        })
        .unwrap();
    ledger
        .commit_terminal(TerminalCommit {
            run_id: "report-run".into(),
            trade_id: trade_id.into(),
            status: "FlatFundingUnavailable".into(),
            reason: "missing evidence".into(),
            realized_net_pnl_usd: None,
            committed_at_ms: 11,
        })
        .unwrap();

    let output = PaperReportBuilder::from_ledger(&ledger)
        .run_report()
        .unwrap();
    assert_eq!(output.model.reconciliation, "FundingUnavailable");
    assert_eq!(output.model.funding_unavailable_count, 1);
    assert_ne!(output.model.reconciliation, "PASS");
}
#[test]
fn multi_day_flat_run_reconciles_each_shanghai_calendar_day() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = PaperLedger::open(dir.path().join("multi-day.sqlite")).unwrap();
    ledger
        .create_run(RunSpec {
            run_id: "multi-day".into(),
            started_at_ms: 0,
            config_json: "{}".into(),
            config_hash: "hash".into(),
            fee_version: "fee".into(),
            latency_model_version: "latency".into(),
            reference_model_version: "reference".into(),
            stablecoin_usd_mode: StablecoinUsdMode::PublicFx,
            effective_model_label: "paper-test+stablecoin:public_fx".into(),
        })
        .unwrap();
    ledger
        .mark_run_stopped_at("multi-day", true, "duration", 86_400_000)
        .unwrap();

    let reports = PaperReportBuilder::from_ledger(&ledger)
        .calendar_reports()
        .unwrap();
    assert_eq!(reports.len(), 2);
    assert!(reports.iter().all(|report| {
        report.model.reconciliation == "PASS"
            && report.model.total_pnl_usd == Some(dec!(0))
            && report.model.ending_equity_usd == Some(dec!(100_000))
    }));
}
#[test]
fn calendar_bridge_counts_ten_then_five_while_run_total_remains_fifteen() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = PaperLedger::open(dir.path().join("bridge.sqlite")).unwrap();
    ledger
        .create_run(RunSpec {
            run_id: "bridge".into(),
            started_at_ms: 0,
            config_json: "{}".into(),
            config_hash: "hash".into(),
            fee_version: "fee".into(),
            latency_model_version: "latency".into(),
            reference_model_version: "reference".into(),
            stablecoin_usd_mode: StablecoinUsdMode::PublicFx,
            effective_model_label: "paper-test+stablecoin:public_fx".into(),
        })
        .unwrap();
    ledger
        .commit_entry(report_entry(
            "bridge",
            "bridge-episode",
            "bridge-trade",
            Direction::BuyLeftSellRight,
            1_000,
            [
                IntentRecord {
                    intent_id: "bridge-a".into(),
                    leg_id: "a".into(),
                    venue: Venue::HyperliquidXyz,
                    side: Side::Buy,
                    kind: IntentKind::Open,
                    quantity: dec!(1),
                    t0_monotonic_ns: 1,
                    deadline_monotonic_ns: 2,
                    configured_latency_ms: 50,
                },
                IntentRecord {
                    intent_id: "bridge-b".into(),
                    leg_id: "b".into(),
                    venue: Venue::LighterStandard,
                    side: Side::Sell,
                    kind: IntentKind::Open,
                    quantity: dec!(1),
                    t0_monotonic_ns: 1,
                    deadline_monotonic_ns: 2,
                    configured_latency_ms: 300,
                },
            ],
        ))
        .unwrap();
    commit_report_fill(
        &ledger,
        FillRecord {
            fill_id: "bridge-fill".into(),
            intent_id: "bridge-a".into(),
            trade_id: "bridge-trade".into(),
            venue: Venue::HyperliquidXyz,
            side: Side::Buy,
            kind: IntentKind::Open,
            quantity: dec!(1),
            vwap_usd: dec!(100),
            notional_usd: dec!(100),
            fx_evidence: public_fx(FxPair::UsdcUsd),
            signed_cash_flow_usd: dec!(-100),
            fee_usd: dec!(0),
            committed_at_ms: 2_000,
            book_generation: 1,
            book_version: 1,
        },
        2,
    );
    commit_report_rejection(
        &ledger,
        "bridge-b",
        "bridge-trade",
        Venue::LighterStandard,
        Side::Sell,
        IntentKind::Open,
        2,
        ExecutionAttemptOutcome::LimitFokRejected,
        57_600_001,
    );
    ledger
        .write_valuation(ValuationRecord {
            valuation_id: "bridge-midnight".into(),
            run_id: "bridge".into(),
            trade_id: Some("bridge-trade".into()),
            boundary_time_ms: 57_600_000,
            as_of_monotonic_ns: 57_599_999,
            value_usd: Some(dec!(10)),
            unavailable_reason: None,
            payload_json: "{}".into(),
        })
        .unwrap();
    ledger
        .write_valuation(ValuationRecord {
            valuation_id: "bridge-run-end".into(),
            run_id: "bridge".into(),
            trade_id: Some("bridge-trade".into()),
            boundary_time_ms: 86_399_000,
            as_of_monotonic_ns: 86_399_000,
            value_usd: Some(dec!(15)),
            unavailable_reason: None,
            payload_json: "{}".into(),
        })
        .unwrap();
    ledger
        .commit_terminal(TerminalCommit {
            run_id: "bridge".into(),
            trade_id: "bridge-trade".into(),
            status: "OpenAtRunEnd".into(),
            reason: "StopGraceExpired".into(),
            realized_net_pnl_usd: None,
            committed_at_ms: 86_399_000,
        })
        .unwrap();
    ledger
        .mark_run_stopped_at("bridge", true, "duration", 86_400_000)
        .unwrap();

    let builder = PaperReportBuilder::from_ledger(&ledger);
    assert_eq!(
        builder.run_report().unwrap().model.total_pnl_usd,
        Some(dec!(15))
    );
    let reports = builder.calendar_reports().unwrap();
    assert_eq!(reports.len(), 2);
    assert_eq!(reports[0].model.total_pnl_usd, Some(dec!(10)));
    assert_eq!(reports[1].model.total_pnl_usd, Some(dec!(5)));
    assert_eq!(reports[0].model.entry_decision_count, 1);
    assert_eq!(reports[0].model.entry_decision_leg_count, 2);
    assert_eq!(reports[0].model.entry_fill_count, 1);
    assert_eq!(reports[0].model.limit_fok_rejected_count, 0);
    assert_eq!(reports[1].model.entry_decision_count, 0);
    assert_eq!(reports[1].model.entry_decision_leg_count, 0);
    assert_eq!(reports[1].model.entry_fill_count, 0);
    assert_eq!(reports[1].model.limit_fok_rejected_count, 1);
    assert!(reports
        .iter()
        .all(|report| report.model.reconciliation == "PASS"));
}

#[test]
fn calendar_report_run_id_cannot_escape_the_staging_directory() {
    let (_ledger_dir, ledger) = ledger();
    let external = tempfile::tempdir().unwrap();
    let escaped = external.path().join("escaped-report");
    let unsafe_run_id = escaped.to_string_lossy().into_owned();
    ledger
        .create_run(RunSpec {
            run_id: unsafe_run_id.clone(),
            started_at_ms: 0,
            config_json: "{}".into(),
            config_hash: "second-hash".into(),
            fee_version: "fee".into(),
            latency_model_version: "latency".into(),
            reference_model_version: "reference".into(),
            stablecoin_usd_mode: StablecoinUsdMode::PublicFx,
            effective_model_label: "paper-test+stablecoin:public_fx".into(),
        })
        .unwrap();
    ledger
        .mark_run_stopped_at(&unsafe_run_id, true, "duration", 1_000)
        .unwrap();
    let output_parent = tempfile::tempdir().unwrap();
    let output = output_parent.path().join("must-not-exist");

    let error = PaperReportBuilder::from_ledger(&ledger)
        .write_all(&output)
        .expect_err("unsafe run id must fail before report publication");

    assert!(matches!(error, ReportError::UnsafePathComponent { .. }));
    assert!(!output.exists());
    assert!(!escaped.exists());
}

#[test]
fn calendar_report_run_id_rejects_cross_platform_unsafe_components_before_writes() {
    for unsafe_run_id in [
        r"nested\run",
        "run:stream",
        "trailing.",
        "trailing ",
        "control\nrun",
    ] {
        let (_ledger_dir, ledger) = ledger();
        ledger
            .create_run(RunSpec {
                run_id: unsafe_run_id.into(),
                started_at_ms: 0,
                config_json: "{}".into(),
                config_hash: "second-hash".into(),
                fee_version: "fee".into(),
                latency_model_version: "latency".into(),
                reference_model_version: "reference".into(),
                stablecoin_usd_mode: StablecoinUsdMode::PublicFx,
                effective_model_label: "paper-test+stablecoin:public_fx".into(),
            })
            .unwrap();
        ledger
            .mark_run_stopped_at(unsafe_run_id, true, "duration", 1_000)
            .unwrap();
        let output_parent = tempfile::tempdir().unwrap();
        let output = output_parent.path().join("must-not-exist");

        let error = PaperReportBuilder::from_ledger(&ledger)
            .write_all(&output)
            .expect_err("unsafe run id must fail before report publication");

        assert_eq!(
            error.to_string(),
            format!("unsafe paper report path component for run_id: {unsafe_run_id}")
        );
        assert!(matches!(error, ReportError::UnsafePathComponent { .. }));
        assert!(!output.exists(), "output was created for {unsafe_run_id:?}");
    }
}
