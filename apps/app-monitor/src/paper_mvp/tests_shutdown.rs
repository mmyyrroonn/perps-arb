use super::*;
use rust_decimal_macros::dec;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

fn copy_config_tree(source: &Path, destination: &Path) {
    std::fs::create_dir_all(destination).unwrap();
    for entry in std::fs::read_dir(source).unwrap() {
        let entry = entry.unwrap();
        let target = destination.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_config_tree(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

fn public_fx_config() -> (tempfile::TempDir, PathBuf) {
    let temp = tempfile::tempdir().unwrap();
    let config = temp.path().join("config");
    let workspace_config = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
    copy_config_tree(&workspace_config, &config);
    let path = config.join("paper_mvp.toml");
    let source = std::fs::read_to_string(&path).unwrap().replace(
        "stablecoin_usd_mode = \"parity\"",
        "stablecoin_usd_mode = \"public_fx\"",
    );
    std::fs::write(path, source).unwrap();
    (temp, config)
}

fn readiness_transport(
    venue: Venue,
    role: ConnectionRole,
    kind: TransportEventKind,
) -> TransportObservation {
    let venue_code = match venue {
        Venue::HyperliquidXyz => adapter_hyperliquid::VENUE_CODE,
        Venue::Grvt => adapter_grvt::VENUE_CODE,
        Venue::LighterStandard => adapter_lighter::VENUE_CODE,
    };
    TransportObservation {
        venue_code: venue_code.into(),
        instrument: None,
        connection_id: format!("{venue_code}-readiness"),
        role,
        generation: 7,
        kind,
        source_event_time_ns: None,
        cursor: None,
        receive: None,
        parse_done_monotonic_ns: None,
        detail_code: None,
        raw_len: None,
        raw_blake3: None,
    }
}

fn retained_bytes_transport(detail_capacity: usize) -> TransportObservation {
    let mut venue_code = String::with_capacity(23);
    venue_code.push_str("hyperliquid_xyz");
    let mut instrument = String::with_capacity(29);
    instrument.push_str("xyz:NVDA");
    let mut connection_id = String::with_capacity(31);
    connection_id.push_str("capacity-test");
    let mut detail_code = String::with_capacity(detail_capacity);
    detail_code.push_str("detail");
    TransportObservation {
        venue_code,
        instrument: Some(instrument),
        connection_id,
        role: ConnectionRole::Primary,
        generation: 1,
        kind: TransportEventKind::DataFrameReceived,
        source_event_time_ns: Some(1),
        cursor: Some(venue_api::SequenceCursor::PreviousCurrent {
            previous: 1,
            current: 2,
        }),
        receive: Some(venue_api::SocketReceiveStamp::capture(1, 1)),
        parse_done_monotonic_ns: Some(2),
        raw_len: Some(3),
        raw_blake3: Some([7; 32]),
        detail_code: Some(detail_code),
    }
}

#[test]
fn writer_forced_exit_rejects_mutation_and_last_acknowledged_ledger_reconciles() {
    let output = tempfile::tempdir().unwrap();
    let config = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
    let runtime = PaperMvpRuntime::start(&config, output.path()).unwrap();
    let run_id = runtime.run_id.clone();
    runtime
        .execution
        .ledger()
        .force_writer_exit_for_test()
        .unwrap();

    assert!(matches!(
        runtime
            .execution
            .ledger()
            .health_rollup(HealthRollupRecord {
                rollup_id: format!("{run_id}:after-writer-exit"),
                run_id,
                at_ms: 1,
                payload_json: "{}".into(),
            }),
        Err(paper_mvp::LedgerError::Fatal(_))
    ));
    let reopened = PaperLedger::open(output.path().join("paper.sqlite")).unwrap();
    assert_eq!(reopened.run_intervals().unwrap().len(), 1);
    assert!(reopened.report_snapshot().unwrap().account_cash_equation_ok);
}

#[tokio::test]
async fn coordinator_command_panic_retains_runtime_and_finalizes_before_source_shutdown() {
    let output = tempfile::tempdir().unwrap();
    let config = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
    let runtime = PaperMvpRuntime::start(&config, output.path()).unwrap();
    let worker = super::coordinator_worker::PaperCoordinatorWorker::spawn(runtime).unwrap();
    worker.enqueue_test_panic().await.unwrap();
    let error = worker.barrier().await.unwrap_err().to_string();
    assert!(
        error.contains("injected coordinator command panic"),
        "{error}"
    );

    let state = worker.into_state().await.unwrap();
    assert!(state.runtime.acceptance_report().interruptions > 0);
    let shutdown_observed = Arc::new(AtomicBool::new(false));
    let shutdown_flag = Arc::clone(&shutdown_observed);
    let output_path = output.path().to_path_buf();
    let callback_output = output_path.clone();
    let result = finalize_after_stop_phase(
        state.runtime,
        Ok(()),
        Some(error.clone()),
        false,
        "coordinator-command-panic",
        async move {
            for name in [
                "paper-run.md",
                "paper-run.csv",
                "paper-run.json",
                "acceptance_state.json",
            ] {
                assert!(
                    callback_output.join(name).is_file(),
                    "{name} must exist before public source shutdown"
                );
            }
            shutdown_flag.store(true, Ordering::SeqCst);
            Ok(())
        },
    )
    .await;
    assert!(result.is_err());
    assert!(shutdown_observed.load(Ordering::SeqCst));

    let ledger = PaperLedger::open(output_path.join("paper.sqlite")).unwrap();
    let interval = ledger.run_intervals().unwrap().pop().unwrap();
    assert!(!interval.planned_stop);
    let fatal = ledger.run_fatal_message(&interval.run_id).unwrap().unwrap();
    assert!(
        fatal.contains("injected coordinator command panic"),
        "{fatal}"
    );
}

#[tokio::test]
async fn coordinator_handoff_failure_uses_fallback_and_always_shuts_sources() {
    let output = tempfile::tempdir().unwrap();
    let config = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
    let runtime = PaperMvpRuntime::start(&config, output.path()).unwrap();
    let fallback = runtime.finalization_fallback();
    runtime
        .execution
        .ledger()
        .force_writer_exit_for_test()
        .unwrap();
    drop(runtime);

    let shutdown_observed = Arc::new(AtomicBool::new(false));
    let shutdown_flag = Arc::clone(&shutdown_observed);
    let output_path = output.path().to_path_buf();
    let callback_output = output_path.clone();
    let result = finalize_coordinator_handoff_failure(
        fallback,
        anyhow::anyhow!("injected coordinator completion loss"),
        async move {
            for name in [
                "paper-run.md",
                "paper-run.csv",
                "paper-run.json",
                "acceptance_state.json",
            ] {
                assert!(
                    callback_output.join(name).is_file(),
                    "{name} must exist before public source shutdown"
                );
            }
            shutdown_flag.store(true, Ordering::SeqCst);
            Ok(())
        },
    )
    .await;
    let error = result.unwrap_err().to_string();
    assert!(
        error.contains("injected coordinator completion loss"),
        "{error}"
    );
    assert!(shutdown_observed.load(Ordering::SeqCst));

    let ledger = PaperLedger::open(output_path.join("paper.sqlite")).unwrap();
    let interval = ledger.run_intervals().unwrap().pop().unwrap();
    assert!(!interval.planned_stop);
    let fatal = ledger.run_fatal_message(&interval.run_id).unwrap().unwrap();
    assert!(
        fatal.contains("injected coordinator completion loss"),
        "{fatal}"
    );
}

#[test]
fn ingress_retained_bytes_counts_struct_and_every_owned_string_capacity() {
    let observation = retained_bytes_transport(47);
    let expected = std::mem::size_of::<TransportObservation>()
        + observation.venue_code.capacity()
        + observation.instrument.as_ref().unwrap().capacity()
        + observation.connection_id.capacity()
        + observation.detail_code.as_ref().unwrap().capacity();
    assert_eq!(observation.retained_bytes(), expected);
}

#[tokio::test]
async fn ingress_item_and_byte_high_water_are_exact_and_release_after_drain() {
    let first = retained_bytes_transport(47);
    let second = retained_bytes_transport(79);
    let expected_bytes = first.retained_bytes() + second.retained_bytes();
    let clock = IngressClock::new(Instant::now());
    let (senders, mut receivers, health) = ingress_lanes(clock);
    senders.transport.try_send(first).unwrap();
    senders.transport.try_send(second).unwrap();

    let queued = health.snapshot(senders.clock.now());
    assert_eq!(queued.transport.current_items, 2);
    assert_eq!(queued.transport.high_water_items, 2);
    assert_eq!(queued.transport.current_bytes, expected_bytes);
    assert_eq!(queued.transport.high_water_bytes, expected_bytes);
    assert_eq!(queued.transport.enqueued_total, 2);
    assert_eq!(queued.transport.producer_rate_1s, 2);
    assert_eq!(queued.transport.producer_rate_1m, 2);

    let batch = receivers.transport.recv_batch().await.unwrap();
    assert_eq!(batch.len(), 2);
    let drained = health.snapshot(senders.clock.now());
    assert_eq!(drained.transport.current_items, 0);
    assert_eq!(drained.transport.current_bytes, 0);
    assert_eq!(drained.transport.drained_total, 2);
    assert_eq!(drained.transport.drain_rate_1s, 2);
    assert_eq!(drained.transport.drain_rate_1m, 2);
    assert_eq!(drained.transport.last_batch_size, 2);
    assert_eq!(drained.transport.max_batch_size, 2);
}

#[test]
fn ingress_true_item_and_byte_exhaustion_latch_complete_fail_closed_diagnostics() {
    let item = retained_bytes_transport(47);
    let item_bytes = item.retained_bytes();
    let item_limits = IngressLimits {
        transport_items: 2,
        transport_bytes: item_bytes * 8,
        ..IngressLimits::default()
    };
    let (item_senders, _item_receivers, item_health) =
        ingress_lanes_with_limits(IngressClock::new(Instant::now()), item_limits);
    item_senders
        .transport
        .try_send(retained_bytes_transport(47))
        .unwrap();
    item_senders
        .transport
        .try_send(retained_bytes_transport(47))
        .unwrap();
    let item_error = item_senders
        .transport
        .try_send(retained_bytes_transport(47))
        .expect_err("the configured item cap must fail closed");
    assert_eq!(item_error.lane, IngressLane::Transport);
    assert_eq!(item_error.reason, IngressFailureReason::ItemCapacity);
    assert_eq!(item_error.depth_items, 2);
    assert_eq!(item_error.depth_bytes, item_bytes * 2);
    assert_eq!(item_error.high_water_items, 2);
    assert_eq!(item_error.high_water_bytes, item_bytes * 2);
    assert_eq!(item_error.rejected_total, 1);
    assert_eq!(item_error.producer_rate_1s, 2);
    assert_eq!(item_error.drain_rate_1s, 0);
    assert!(item_error.oldest_age_ns.is_some());
    let diagnostic = item_error.to_string();
    for field in [
        "lane=transport",
        "reason=item_capacity",
        "depth_items=2",
        "depth_bytes=",
        "producer_rate_1s=2",
        "drain_rate_1s=0",
        "oldest_age_ns=",
    ] {
        assert!(diagnostic.contains(field), "missing {field}: {diagnostic}");
    }
    assert_eq!(
        item_health.fatal_diagnostic().as_deref(),
        Some(diagnostic.as_str())
    );

    let byte_limits = IngressLimits {
        transport_items: 8,
        transport_bytes: item_bytes,
        ..IngressLimits::default()
    };
    let (byte_senders, _byte_receivers, byte_health) =
        ingress_lanes_with_limits(IngressClock::new(Instant::now()), byte_limits);
    byte_senders
        .transport
        .try_send(retained_bytes_transport(47))
        .unwrap();
    let byte_error = byte_senders
        .transport
        .try_send(retained_bytes_transport(47))
        .expect_err("the configured byte cap must fail closed");
    assert_eq!(byte_error.reason, IngressFailureReason::ByteCapacity);
    assert_eq!(byte_error.depth_items, 1);
    assert_eq!(byte_error.depth_bytes, item_bytes);
    assert_eq!(byte_error.high_water_bytes, item_bytes);
    assert_eq!(
        byte_health
            .snapshot(byte_senders.clock.now())
            .transport
            .rejected_total,
        1
    );
}

#[tokio::test]
async fn ingress_cancelled_critical_send_latches_missing_sequence_fatal() {
    let (senders, _receivers, health) = ingress_lanes_with_limits(
        IngressClock::new(Instant::now()),
        IngressLimits {
            critical_items: 1,
            transport_items: 1,
            transport_bytes: 1_024,
            transport_batch_max: 1,
        },
    );
    senders.critical.send(CriticalIngress::Tick).await.unwrap();

    let critical = senders.critical.clone();
    let blocked = tokio::spawn(async move { critical.send(CriticalIngress::Tick).await });
    tokio::task::yield_now().await;
    blocked.abort();
    let _ = blocked.await;

    let fatal = health
        .fatal_diagnostic()
        .expect("a cancelled stamped send must make the missing sequence explicit");
    assert!(fatal.contains("lane=critical"), "{fatal}");
    assert!(fatal.contains("reason=missing_sequence"), "{fatal}");
    assert!(fatal.contains("rejected_total=1"), "{fatal}");
}

#[tokio::test(start_paused = true)]
async fn ingress_quiesce_timeout_is_bounded_and_fail_closed() {
    let error = with_ingress_quiesce_timeout(
        Duration::from_millis(50),
        std::future::pending::<Result<()>>(),
    )
    .await
    .expect_err("a stuck producer quiesce must fail closed at the deadline");
    assert!(
        error
            .to_string()
            .contains("paper ingress quiesce timed out"),
        "{error:#}"
    );
}

#[test]
fn ingress_stop_gap_duplicate_and_time_regression_are_fatal() {
    let envelope = |sequence, admission_time, payload| IngressEnvelope {
        stamp: IngressStamp {
            admission_time: MonotonicNs(admission_time),
            ingress_sequence: sequence,
        },
        socket_receive: None,
        payload_bytes: 0,
        payload,
    };

    let mut missing = IngressCoordinator::new();
    assert!(missing
        .push_critical(envelope(2, 20, CriticalIngress::Tick))
        .unwrap()
        .is_empty());
    let gap = missing
        .finish_through(2)
        .expect_err("stop with sequence one missing must be fatal");
    assert_eq!(gap.reason, IngressFailureReason::MissingSequence);
    assert_eq!(gap.expected_sequence, Some(1));
    assert_eq!(gap.observed_sequence, Some(2));

    let mut duplicate = IngressCoordinator::new();
    duplicate
        .push_critical(envelope(2, 20, CriticalIngress::Tick))
        .unwrap();
    let duplicate_error = duplicate
        .push_critical(envelope(2, 20, CriticalIngress::Tick))
        .expect_err("duplicate buffered sequence must be fatal");
    assert_eq!(
        duplicate_error.reason,
        IngressFailureReason::DuplicateSequence
    );

    let mut regressive = IngressCoordinator::new();
    regressive
        .push_critical(envelope(1, 200, CriticalIngress::Tick))
        .unwrap();
    let time_error = regressive
        .push_critical(envelope(
            2,
            100,
            CriticalIngress::Stop(StopRequest::new("test-stop")),
        ))
        .expect_err("admission-time regression must be fatal");
    assert_eq!(time_error.reason, IngressFailureReason::TimeRegression);
    assert_eq!(time_error.expected_sequence, Some(2));
    assert_eq!(time_error.observed_sequence, Some(2));
}

fn fixture_entry_decision(
    trade_id: &str,
    left_intent_id: &str,
    right_intent_id: &str,
) -> paper_mvp::EntryDecisionEvidence {
    let leg = |intent_id: &str, venue: Venue, side: paper_mvp::Side| {
        let (bids, asks, execution_price) = match side {
            paper_mvp::Side::Sell => (
                vec![paper_mvp::Level::new(dec!(100), dec!(1))],
                vec![paper_mvp::Level::new(dec!(101), dec!(1))],
                dec!(100),
            ),
            paper_mvp::Side::Buy => (
                vec![paper_mvp::Level::new(dec!(99), dec!(1))],
                vec![paper_mvp::Level::new(dec!(100), dec!(1))],
                dec!(100),
            ),
        };
        let (quote_asset, fx_pair) = match venue {
            Venue::HyperliquidXyz => ("USDC", FxPair::UsdcUsd),
            Venue::LighterStandard => ("USDC", FxPair::UsdcUsd),
            Venue::Grvt => unreachable!("shutdown fixture only uses HL and Lighter"),
        };
        paper_mvp::EntryDecisionLegEvidence {
            intent_id: intent_id.into(),
            venue,
            side,
            quantity: dec!(1),
            bids,
            asks,
            book_health: paper_mvp::Health::Healthy,
            book_generation: Some(1),
            book_version: 1,
            book_cursor: Some(1),
            book_source_time_ns: Some(0),
            book_source_utc_ns: Some(0),
            book_admission_time_ns: Some(0),
            quote_asset: quote_asset.into(),
            lot_size: dec!(1),
            min_quantity: dec!(1),
            min_notional_usd: dec!(1),
            fx_evidence: paper_mvp::FxValuationEvidence::Parity {
                pair: fx_pair,
                selected_rate_usd_per_quote: dec!(1),
            },
            vwap_native: execution_price,
            vwap_usd: execution_price,
            notional_native: execution_price,
            notional_usd: execution_price,
            worst_price_native: execution_price,
            limit_price_native: execution_price,
        }
    };
    paper_mvp::EntryDecisionEvidence {
        decision_id: format!("decision:{trade_id}"),
        economic_time_ns: 1,
        wall_time_ms: 0,
        scope: ScopeKey::new(
            paper_mvp::CanonicalPair::HyperliquidXyzLighterStandard,
            Ticker::Nvda,
        ),
        session: 1,
        reference_mode: paper_mvp::ReferenceMode::Zero,
        applied_reference_basis_bps: Decimal::ZERO,
        target_quantity: dec!(1),
        decision_risk_notional_usd: dec!(100),
        gross_convergence_capture_bps: dec!(1),
        open_taker_fees_bps: Decimal::ZERO,
        reserved_close_taker_fees_bps: Decimal::ZERO,
        exit_liquidity_reserve_bps: Decimal::ZERO,
        latency_failure_reserve_bps: Decimal::ZERO,
        funding_reserve_bps: Decimal::ZERO,
        candidate_net_bps: dec!(1),
        account_available: true,
        mutex_available: true,
        legs: [
            leg(left_intent_id, Venue::HyperliquidXyz, paper_mvp::Side::Sell),
            leg(
                right_intent_id,
                Venue::LighterStandard,
                paper_mvp::Side::Buy,
            ),
        ],
    }
}

fn seed_open_trade_for_shutdown(runtime: &mut PaperMvpRuntime, trade_id: &str) {
    let left_intent_id = format!("{trade_id}-entry-a");
    let right_intent_id = format!("{trade_id}-entry-b");
    runtime
        .execution
        .commit_entry(paper_mvp::EntryCommit {
            run_id: runtime.run_id.clone(),
            episode_id: format!("{trade_id}-episode"),
            trade_id: trade_id.into(),
            ticker: Ticker::Nvda,
            direction: paper_mvp::Direction::SellLeftBuyRight,
            quantity: dec!(1),
            decision_risk_notional_usd: dec!(100),
            frozen_reference_bps: Decimal::ZERO,
            committed_at_ms: 0,
            left_reserve_usd: dec!(110),
            right_reserve_usd: dec!(110),
            decision: fixture_entry_decision(trade_id, &left_intent_id, &right_intent_id),
            intents: [
                paper_mvp::IntentRecord {
                    intent_id: left_intent_id.clone(),
                    leg_id: "a".into(),
                    venue: Venue::HyperliquidXyz,
                    side: paper_mvp::Side::Sell,
                    kind: paper_mvp::IntentKind::Open,
                    quantity: dec!(1),
                    t0_monotonic_ns: 1,
                    deadline_monotonic_ns: ms(50).0,
                    configured_latency_ms: 50,
                },
                paper_mvp::IntentRecord {
                    intent_id: right_intent_id.clone(),
                    leg_id: "b".into(),
                    venue: Venue::LighterStandard,
                    side: paper_mvp::Side::Buy,
                    kind: paper_mvp::IntentKind::Open,
                    quantity: dec!(1),
                    t0_monotonic_ns: 1,
                    deadline_monotonic_ns: ms(300).0,
                    configured_latency_ms: 300,
                },
            ],
        })
        .unwrap();

    let mut entry_books = paper_mvp::AsOfBooks::new(ms(2_000));
    for (venue, at, bid, ask) in [
        (Venue::HyperliquidXyz, ms(40), dec!(100), dec!(101)),
        (Venue::LighterStandard, ms(250), dec!(99), dec!(100)),
    ] {
        let key = paper_mvp::BookKey::new(venue, Ticker::Nvda);
        let mut state = paper_mvp::BookState::new(key);
        state
            .apply_snapshot(
                BookUpdate::snapshot(
                    1,
                    1,
                    vec![paper_mvp::Level::new(bid, dec!(10))],
                    vec![paper_mvp::Level::new(ask, dec!(10))],
                )
                .with_source_time(at),
                at,
            )
            .unwrap();
        entry_books.record_state(state).unwrap();
    }
    let usable = BTreeSet::from([
        paper_mvp::BookKey::new(Venue::HyperliquidXyz, Ticker::Nvda),
        paper_mvp::BookKey::new(Venue::LighterStandard, Ticker::Nvda),
    ]);
    runtime
        .execution
        .execute_due_action(&left_intent_id, ms(50), &entry_books, &usable)
        .unwrap();
    runtime
        .execution
        .execute_due_action(&right_intent_id, ms(300), &entry_books, &usable)
        .unwrap();
    assert_eq!(
        runtime.execution.ledger().trade_status(trade_id).unwrap(),
        "Open"
    );
}

#[test]
fn unrelated_strategy_batches_preserve_open_trade_until_max_hold() {
    let output = tempfile::tempdir().unwrap();
    let config = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
    let mut runtime = PaperMvpRuntime::start(&config, output.path()).unwrap();
    let trade_id = "unrelated-market";
    seed_open_trade_for_shutdown(&mut runtime, trade_id);
    let mut strategy = PaperStrategyEngine::new(
        &config,
        runtime.run_id.clone(),
        1_767_225_600_000_000_000,
        runtime.effective_config.clone(),
        paper_mvp::StablecoinValuator::new(paper_mvp::StablecoinUsdMode::Parity),
    )
    .unwrap();
    let trade_scope = ScopeKey::new(
        paper_mvp::CanonicalPair::HyperliquidXyzLighterStandard,
        Ticker::Nvda,
    );
    let mut service = paper_mvp::PaperMvpService::new();

    for (at, key, expected) in [
        (
            ms(400),
            paper_mvp::BookKey::new(Venue::HyperliquidXyz, Ticker::Tsla),
            paper_mvp::TradeState::Open,
        ),
        (
            ms(500),
            paper_mvp::BookKey::new(Venue::Grvt, Ticker::Nvda),
            paper_mvp::TradeState::Open,
        ),
        (
            ms(31_000),
            paper_mvp::BookKey::new(Venue::Grvt, Ticker::Tsla),
            paper_mvp::TradeState::ExitBlockedDataInvalid,
        ),
    ] {
        service
            .ingest_book(BookIngress::new(
                at,
                key,
                BookUpdate::snapshot(
                    1,
                    1,
                    vec![paper_mvp::Level::new(dec!(100), dec!(1000))],
                    vec![paper_mvp::Level::new(dec!(101), dec!(1000))],
                )
                .with_source_time(at),
            ))
            .unwrap();
        let trace = service.pump_through_trace(at).unwrap();
        assert!(!trace.batches().is_empty());
        assert!(trace
            .batches()
            .iter()
            .all(|batch| !batch.scopes().contains(&trade_scope)));
        strategy
            .process(
                &mut runtime.execution,
                &trace,
                &[],
                crate::paper_engine::UsableMarkets {
                    books: &BTreeSet::new(),
                    fx_pairs: &BTreeSet::new(),
                },
                at,
            )
            .unwrap();
        assert_eq!(runtime.execution.trade(trade_id).unwrap().state, expected);
    }
}

#[test]
fn public_fx_readiness_rejects_new_admission_with_stale_source_time() {
    let (_config_temp, config) = public_fx_config();
    let output = tempfile::tempdir().unwrap();
    let mut runtime = PaperMvpRuntime::start_with_acceptance_target(
        &config,
        output.path(),
        Duration::from_millis(1),
    )
    .unwrap();
    let admission = ms(9_000);
    let at = ms(10_000);
    runtime.set_clock_evidence(ClockAcceptanceEvidence {
        healthy: true,
        source_count: 3,
        local_minus_utc_ns: Some(0),
        uncertainty_ns: Some(1),
        last_refresh_age_ms: 0,
        refresh_failures: 0,
        discontinuity_count: 0,
    });

    for venue in Venue::ALL {
        for role in [ConnectionRole::Primary, ConnectionRole::Shadow] {
            runtime.ws_continuity.observe(
                &readiness_transport(venue, role, TransportEventKind::Connected),
                admission,
            );
            runtime.ws_continuity.observe(
                &readiness_transport(venue, role, TransportEventKind::SubscribeAck),
                admission,
            );
        }
        for ticker in Ticker::ALL {
            let key = paper_mvp::BookKey::new(venue, ticker);
            runtime
                .ingest_book(BookIngress::new(
                    admission,
                    key,
                    BookUpdate::snapshot(
                        7,
                        1,
                        vec![paper_mvp::Level::new(dec!(100), dec!(10_000))],
                        vec![paper_mvp::Level::new(dec!(101), dec!(10_000))],
                    )
                    .with_source_time(admission),
                ))
                .unwrap();
            runtime
                .ingest_trust(TrustIngress {
                    economic_time: admission,
                    key: TrustKey::Book(key),
                    state: paper_mvp::TrustState::usable(StateVersion(7)),
                })
                .unwrap();
            runtime.ws_continuity.confirm_book(key, 7, 7);
        }
    }

    let stale_source = ms(1_000);
    let valuator = paper_mvp::StablecoinValuator::new(paper_mvp::StablecoinUsdMode::PublicFx);
    for (index, pair) in [FxPair::UsdtUsd, FxPair::UsdcUsd].into_iter().enumerate() {
        let version = StateVersion(u64::try_from(index).unwrap() + 1);
        let bbo = FxBbo::new(dec!(0.99), dec!(1.01));
        runtime
            .ingest_fx_mark(
                FxIngress {
                    economic_time: admission,
                    source_time: stale_source,
                    source_utc_ns: Some(1_000_000_000),
                    pair,
                    version,
                },
                bbo,
            )
            .unwrap();
        runtime
            .ingest_trust(TrustIngress {
                economic_time: admission,
                key: TrustKey::Fx(pair),
                state: paper_mvp::TrustState::usable(version),
            })
            .unwrap();
        valuator
            .record_public_mark(
                pair,
                version,
                stale_source,
                Some(1_000_000_000),
                admission,
                bbo,
            )
            .unwrap();
        assert!(valuator
            .evidence_for_pair_at(pair, paper_mvp::Side::Sell, at, false, ms(5_000),)
            .is_err());
    }
    runtime.fx_ws_continuity.observe_snapshot(
        7,
        true,
        Some(9_000_000_000),
        [FxPair::UsdtUsd, FxPair::UsdcUsd],
        admission,
    );

    runtime.pump_through(at).unwrap();
    runtime.pump_through(MonotonicNs(at.0 + 1_000_000)).unwrap();
    let report = runtime.acceptance_report();
    assert_eq!(
        report.stablecoin_usd_mode,
        paper_mvp::StablecoinUsdMode::PublicFx
    );
    assert_eq!(report.ready_feed_count, report.expected_feed_count);
    assert_eq!(report.ready_fx_count, 0);
    assert_eq!(report.ready_scope_count, 0);
    assert!(!report.qualified_ready);
    assert_eq!(report.qualified_ready_elapsed_ms, 0);
    assert_eq!(report.fx_blocking_reasons.len(), report.expected_fx_count);
    assert!(report
        .fx_blocking_reasons
        .iter()
        .all(|diagnostic| diagnostic.reason == paper_mvp::ReadinessReason::FxStale));
    assert_eq!(
        report.scope_blocking_reasons.len(),
        report.expected_scope_count
    );
    assert!(report
        .scope_blocking_reasons
        .iter()
        .all(|diagnostic| diagnostic.reason == paper_mvp::ReadinessReason::FxStale));
}

#[test]
fn fx_acceptance_uses_live_ws_continuity_when_bbo_source_time_is_old() {
    let output = tempfile::tempdir().unwrap();
    let config = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
    let mut runtime = PaperMvpRuntime::start(&config, output.path()).unwrap();
    for (version, pair) in [(1, FxPair::UsdtUsd), (2, FxPair::UsdcUsd)] {
        let version = StateVersion(version);
        runtime
            .ingest_fx_mark(
                FxIngress {
                    economic_time: MonotonicNs::ZERO,
                    source_time: MonotonicNs::ZERO,
                    source_utc_ns: Some(0),
                    pair,
                    version,
                },
                FxBbo::new(dec!(0.9999), dec!(1.0001)),
            )
            .unwrap();
        runtime
            .ingest_trust(TrustIngress {
                economic_time: MonotonicNs::ZERO,
                key: TrustKey::Fx(pair),
                state: paper_mvp::TrustState::usable(version),
            })
            .unwrap();
    }
    runtime.fx_ws_continuity.observe_snapshot(
        7,
        true,
        Some(1_000),
        [FxPair::UsdtUsd, FxPair::UsdcUsd],
        ms(9_999),
    );

    runtime.pump_through(ms(10_000)).unwrap();

    let report = runtime.acceptance_report();
    assert_eq!(report.ready_fx_count, report.expected_fx_count);
    assert!(report.fx_blocking_reasons.is_empty());
}

#[test]
fn exit_grace_watermark_clamps_overshoot_to_deadline() {
    assert_eq!(
        clamp_exit_grace_watermark(ms(60_001), ms(60_000)),
        ms(60_000)
    );
    assert_eq!(
        clamp_exit_grace_watermark(ms(59_999), ms(60_000)),
        ms(59_999)
    );
}

#[tokio::test]
async fn final_barrier_pumps_books_arriving_after_last_grace_tick_before_finish_stop() {
    let output = tempfile::tempdir().unwrap();
    let config = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
    let mut runtime = PaperMvpRuntime::start(&config, output.path()).unwrap();
    let trade_id = "final-pump-trade";
    runtime
        .execution
        .commit_entry(paper_mvp::EntryCommit {
            run_id: runtime.run_id.clone(),
            episode_id: "final-pump-episode".into(),
            trade_id: trade_id.into(),
            ticker: Ticker::Nvda,
            direction: paper_mvp::Direction::SellLeftBuyRight,
            quantity: dec!(1),
            decision_risk_notional_usd: dec!(100),
            frozen_reference_bps: Decimal::ZERO,
            committed_at_ms: 0,
            left_reserve_usd: dec!(110),
            right_reserve_usd: dec!(110),
            decision: fixture_entry_decision(trade_id, "final-entry-a", "final-entry-b"),
            intents: [
                paper_mvp::IntentRecord {
                    intent_id: "final-entry-a".into(),
                    leg_id: "a".into(),
                    venue: Venue::HyperliquidXyz,
                    side: paper_mvp::Side::Sell,
                    kind: paper_mvp::IntentKind::Open,
                    quantity: dec!(1),
                    t0_monotonic_ns: 1,
                    deadline_monotonic_ns: ms(50).0,
                    configured_latency_ms: 50,
                },
                paper_mvp::IntentRecord {
                    intent_id: "final-entry-b".into(),
                    leg_id: "b".into(),
                    venue: Venue::LighterStandard,
                    side: paper_mvp::Side::Buy,
                    kind: paper_mvp::IntentKind::Open,
                    quantity: dec!(1),
                    t0_monotonic_ns: 1,
                    deadline_monotonic_ns: ms(300).0,
                    configured_latency_ms: 300,
                },
            ],
        })
        .unwrap();

    let mut entry_books = paper_mvp::AsOfBooks::new(ms(2_000));
    for (venue, at, bid, ask) in [
        (Venue::HyperliquidXyz, ms(40), dec!(100), dec!(101)),
        (Venue::LighterStandard, ms(250), dec!(99), dec!(100)),
    ] {
        let key = paper_mvp::BookKey::new(venue, Ticker::Nvda);
        let mut state = paper_mvp::BookState::new(key);
        state
            .apply_snapshot(
                BookUpdate::snapshot(
                    1,
                    1,
                    vec![paper_mvp::Level::new(bid, dec!(10))],
                    vec![paper_mvp::Level::new(ask, dec!(10))],
                )
                .with_source_time(at),
                at,
            )
            .unwrap();
        entry_books.record_state(state).unwrap();
    }
    let usable = BTreeSet::from([
        paper_mvp::BookKey::new(Venue::HyperliquidXyz, Ticker::Nvda),
        paper_mvp::BookKey::new(Venue::LighterStandard, Ticker::Nvda),
    ]);
    runtime
        .execution
        .execute_due_action("final-entry-a", ms(50), &entry_books, &usable)
        .unwrap();
    runtime
        .execution
        .execute_due_action("final-entry-b", ms(300), &entry_books, &usable)
        .unwrap();
    assert_eq!(
        runtime.execution.ledger().trade_status(trade_id).unwrap(),
        "Open"
    );

    let clock = ClockSupervisor::new(
        runtime.effective_config.config.clock.clone(),
        crate::paper_clock::RunClockAnchor::new(0, 0, Instant::now()),
        crate::paper_clock::ClockConsensus {
            local_minus_utc_ns: 0,
            uncertainty_ns: 0,
            source_count: 3,
            max_round_trip_ns: 0,
            observed_at: Instant::now(),
        },
    );
    let worker = super::coordinator_worker::PaperCoordinatorWorker::spawn(runtime).unwrap();
    let stop_plan = worker.plan_stop(ms(1_000)).await.unwrap();
    let grace_deadline = stop_plan.grace_deadline;
    assert!(stop_plan.requires_stop_grace);

    let book_event = |venue, role, cursor, bid, ask, identity: u8| PaperBookEvent {
        key: paper_mvp::BookKey::new(venue, Ticker::Nvda),
        role,
        generation: 7,
        cursor,
        source_cursor: venue_api::SequenceCursor::Single { current: cursor },
        snapshot: true,
        bids: vec![paper_mvp::Level::new(bid, dec!(10))],
        asks: vec![paper_mvp::Level::new(ask, dec!(10))],
        source_event_time_ns: Some(i128::from(cursor)),
        canonical_identity: vec![identity],
    };
    let mut ordered = Vec::new();
    for venue in [Venue::HyperliquidXyz, Venue::LighterStandard] {
        for role in [ConnectionRole::Primary, ConnectionRole::Shadow] {
            for kind in [
                TransportEventKind::Connected,
                TransportEventKind::SubscribeAck,
            ] {
                ordered.push(OrderedIngress {
                    stamp: IngressStamp {
                        admission_time: ms(1_001),
                        ingress_sequence: u64::try_from(ordered.len()).unwrap() + 1,
                    },
                    socket_receive: None,
                    payload_bytes: 0,
                    payload: IngressPayload::Transport(readiness_transport(venue, role, kind)),
                });
            }
        }
    }
    for (admission_time, event) in [
        (
            ms(1_049),
            book_event(
                Venue::HyperliquidXyz,
                PaperBookRole::Primary,
                1,
                dec!(99),
                dec!(100),
                1,
            ),
        ),
        (
            ms(1_049),
            book_event(
                Venue::HyperliquidXyz,
                PaperBookRole::Shadow,
                1,
                dec!(99),
                dec!(100),
                1,
            ),
        ),
        (
            ms(1_299),
            book_event(
                Venue::LighterStandard,
                PaperBookRole::Primary,
                1,
                dec!(100),
                dec!(101),
                2,
            ),
        ),
        (
            ms(1_299),
            book_event(
                Venue::LighterStandard,
                PaperBookRole::Shadow,
                1,
                dec!(100),
                dec!(101),
                2,
            ),
        ),
    ] {
        ordered.push(OrderedIngress {
            stamp: IngressStamp {
                admission_time,
                ingress_sequence: u64::try_from(ordered.len()).unwrap() + 1,
            },
            socket_receive: None,
            payload_bytes: 0,
            payload: IngressPayload::Critical(CriticalIngress::Book(event)),
        });
    }
    ordered.push(OrderedIngress {
        stamp: IngressStamp {
            admission_time: ms(1_301),
            ingress_sequence: u64::try_from(ordered.len()).unwrap() + 1,
        },
        socket_receive: None,
        payload_bytes: 0,
        payload: IngressPayload::Critical(CriticalIngress::Tick),
    });
    worker.submit_ingress(ordered, clock).await.unwrap();
    let barrier = worker.barrier().await.unwrap();
    assert_eq!(barrier.watermark, Some(ms(1_301)));
    worker.finalize_stop(stop_plan, barrier).await.unwrap();

    let state = worker.into_state().await.unwrap();
    assert_eq!(
        state
            .runtime
            .execution
            .ledger()
            .trade_status(trade_id)
            .unwrap(),
        "Flat"
    );
    assert!(state.runtime.execution.pending_intent_ids().is_empty());
    state.runtime.assert_no_due_work(grace_deadline).unwrap();
    state.runtime.execution.ledger().shutdown().unwrap();
}

#[tokio::test]
async fn final_barrier_fails_closed_when_data_arrives_after_grace_deadline() {
    let output = tempfile::tempdir().unwrap();
    let config = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
    let mut runtime = PaperMvpRuntime::start(&config, output.path()).unwrap();
    seed_open_trade_for_shutdown(&mut runtime, "late-data-trade");
    let clock = ClockSupervisor::new(
        runtime.effective_config.config.clock.clone(),
        crate::paper_clock::RunClockAnchor::new(0, 0, Instant::now()),
        crate::paper_clock::ClockConsensus {
            local_minus_utc_ns: 0,
            uncertainty_ns: 0,
            source_count: 3,
            max_round_trip_ns: 0,
            observed_at: Instant::now(),
        },
    );
    let worker = super::coordinator_worker::PaperCoordinatorWorker::spawn(runtime).unwrap();
    let stop_plan = worker.plan_stop(ms(1_000)).await.unwrap();
    let grace_deadline = stop_plan.grace_deadline;
    assert!(stop_plan.requires_stop_grace);
    let late = MonotonicNs(grace_deadline.0 + 1);
    worker
        .submit_ingress(
            vec![OrderedIngress {
                stamp: IngressStamp {
                    admission_time: late,
                    ingress_sequence: 1,
                },
                socket_receive: None,
                payload_bytes: 0,
                payload: IngressPayload::Transport(readiness_transport(
                    Venue::HyperliquidXyz,
                    ConnectionRole::Primary,
                    TransportEventKind::Connected,
                )),
            }],
            clock,
        )
        .await
        .unwrap();
    let barrier = worker.barrier().await.unwrap();
    assert_eq!(barrier.data_watermark, Some(late));

    let error = worker
        .finalize_stop(stop_plan, barrier)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("post-grace ingress crossed stop deadline"),
        "{error}"
    );

    let state = worker.into_state().await.unwrap();
    assert!(state.runtime.acceptance_report().interruptions > 0);
    state.runtime.execution.ledger().shutdown().unwrap();
}

#[tokio::test]
async fn run_loop_no_grace_branch_pumps_final_data_before_handoff() {
    let output = tempfile::tempdir().unwrap();
    let config = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
    let runtime = PaperMvpRuntime::start(&config, output.path()).unwrap();
    let clock = ClockSupervisor::new(
        runtime.effective_config.config.clock.clone(),
        crate::paper_clock::RunClockAnchor::new(0, 0, Instant::now()),
        crate::paper_clock::ClockConsensus {
            local_minus_utc_ns: 0,
            uncertainty_ns: 0,
            source_count: 3,
            max_round_trip_ns: 0,
            observed_at: Instant::now(),
        },
    );
    let worker = super::coordinator_worker::PaperCoordinatorWorker::spawn(runtime).unwrap();
    let stop_plan = worker.plan_stop(ms(1_000)).await.unwrap();
    assert!(!stop_plan.requires_stop_grace);

    let final_cutoff = ms(1_200);
    let key = paper_mvp::BookKey::new(Venue::HyperliquidXyz, Ticker::Nvda);
    worker
        .submit_ingress(
            vec![OrderedIngress {
                stamp: IngressStamp {
                    admission_time: final_cutoff,
                    ingress_sequence: 1,
                },
                socket_receive: None,
                payload_bytes: 0,
                payload: IngressPayload::Critical(CriticalIngress::Book(PaperBookEvent {
                    key,
                    role: PaperBookRole::Primary,
                    generation: 7,
                    cursor: 1,
                    source_cursor: venue_api::SequenceCursor::Single { current: 1 },
                    snapshot: true,
                    bids: vec![paper_mvp::Level::new(dec!(100), dec!(10))],
                    asks: vec![paper_mvp::Level::new(dec!(101), dec!(10))],
                    source_event_time_ns: Some(1),
                    canonical_identity: vec![7],
                })),
            }],
            clock,
        )
        .await
        .unwrap();
    let final_barrier = worker.barrier().await.unwrap();
    assert_eq!(final_barrier.data_watermark, Some(final_cutoff));

    finalize_stop_after_final_ingress(&worker, stop_plan, final_barrier)
        .await
        .unwrap();

    let state = worker.into_state().await.unwrap();
    let book = state
        .runtime
        .service
        .book_state(&key)
        .expect("the no-grace run-loop branch must process the final book");
    assert_eq!(book.generation(), Some(7));
    assert_eq!(
        state.runtime.service.sequencer().last_processed_time(),
        Some(final_cutoff)
    );
    assert!(state
        .runtime
        .service
        .sequencer()
        .next_economic_time()
        .is_none());
    state.runtime.execution.ledger().shutdown().unwrap();
}

#[test]
fn regressive_pump_fails_before_acceptance_mutation() {
    let output = tempfile::tempdir().unwrap();
    let config = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
    let mut runtime = PaperMvpRuntime::start(&config, output.path()).unwrap();
    runtime.pump_through(ms(1_000)).unwrap();
    let regressions_before = runtime.acceptance_report().time_regressions;

    assert!(runtime.pump_through(ms(999)).is_err());

    assert_eq!(
        runtime.acceptance_report().time_regressions,
        regressions_before,
        "floor precheck must reject a regressive pump before acceptance observes it"
    );
}

#[test]
fn floor_precondition_reports_unadmitted_due_intent_before_commit() {
    let output = tempfile::tempdir().unwrap();
    let config = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
    let mut runtime = PaperMvpRuntime::start(&config, output.path()).unwrap();
    runtime
        .execution
        .commit_entry(paper_mvp::EntryCommit {
            run_id: runtime.run_id.clone(),
            episode_id: "floor-episode".into(),
            trade_id: "floor-trade".into(),
            ticker: Ticker::Nvda,
            direction: paper_mvp::Direction::SellLeftBuyRight,
            quantity: dec!(1),
            decision_risk_notional_usd: dec!(100),
            frozen_reference_bps: Decimal::ZERO,
            committed_at_ms: 0,
            left_reserve_usd: dec!(110),
            right_reserve_usd: dec!(110),
            decision: fixture_entry_decision("floor-trade", "floor-a", "floor-b"),
            intents: [
                paper_mvp::IntentRecord {
                    intent_id: "floor-a".into(),
                    leg_id: "a".into(),
                    venue: Venue::HyperliquidXyz,
                    side: paper_mvp::Side::Sell,
                    kind: paper_mvp::IntentKind::Open,
                    quantity: dec!(1),
                    t0_monotonic_ns: 1,
                    deadline_monotonic_ns: 50_000_000,
                    configured_latency_ms: 50,
                },
                paper_mvp::IntentRecord {
                    intent_id: "floor-b".into(),
                    leg_id: "b".into(),
                    venue: Venue::LighterStandard,
                    side: paper_mvp::Side::Buy,
                    kind: paper_mvp::IntentKind::Open,
                    quantity: dec!(1),
                    t0_monotonic_ns: 1,
                    deadline_monotonic_ns: 50_000_000,
                    configured_latency_ms: 50,
                },
            ],
        })
        .unwrap();

    let error = runtime.assert_no_due_work(ms(100)).unwrap_err();
    assert!(format!("{error:#}").contains("floor-a deadline=50000000"));
    assert!(runtime
        .execution
        .precheck_completed_fx_query_floor(ms(100))
        .is_ok());
}

#[test]
fn runtime_fatal_persists_contextual_error_message() {
    let output = tempfile::tempdir().unwrap();
    let config = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
    let runtime = PaperMvpRuntime::start(&config, output.path()).unwrap();
    let run_id = runtime.run_id.clone();

    runtime
        .finish_with_stop_with_fatal(
            false,
            "runtime-fatal",
            Some("late scheduled action id=intent-a requested=50 processed=100"),
        )
        .unwrap();

    let ledger = PaperLedger::open(output.path().join("paper.sqlite")).unwrap();
    assert_eq!(
        ledger.run_stop(&run_id).unwrap(),
        (false, Some("runtime-fatal".into()))
    );
    assert!(ledger
        .run_fatal_message(&run_id)
        .unwrap()
        .is_some_and(|message| message.contains("late scheduled action")));
}

#[test]
fn pump_admits_execution_outbox_as_sequenced_actions() {
    let output = tempfile::tempdir().unwrap();
    let config = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
    let mut runtime = PaperMvpRuntime::start(&config, output.path()).unwrap();
    runtime
        .execution
        .commit_entry(paper_mvp::EntryCommit {
            run_id: runtime.run_id.clone(),
            episode_id: "outbox-episode".into(),
            trade_id: "outbox-trade".into(),
            ticker: Ticker::Nvda,
            direction: paper_mvp::Direction::SellLeftBuyRight,
            quantity: dec!(1),
            decision_risk_notional_usd: dec!(100),
            frozen_reference_bps: Decimal::ZERO,
            committed_at_ms: 0,
            left_reserve_usd: dec!(110),
            right_reserve_usd: dec!(110),
            decision: fixture_entry_decision("outbox-trade", "outbox-a", "outbox-b"),
            intents: [
                paper_mvp::IntentRecord {
                    intent_id: "outbox-a".into(),
                    leg_id: "a".into(),
                    venue: Venue::HyperliquidXyz,
                    side: paper_mvp::Side::Sell,
                    kind: paper_mvp::IntentKind::Open,
                    quantity: dec!(1),
                    t0_monotonic_ns: 1,
                    deadline_monotonic_ns: 100_000_000,
                    configured_latency_ms: 100,
                },
                paper_mvp::IntentRecord {
                    intent_id: "outbox-b".into(),
                    leg_id: "b".into(),
                    venue: Venue::LighterStandard,
                    side: paper_mvp::Side::Buy,
                    kind: paper_mvp::IntentKind::Open,
                    quantity: dec!(1),
                    t0_monotonic_ns: 1,
                    deadline_monotonic_ns: 300_000_000,
                    configured_latency_ms: 300,
                },
            ],
        })
        .unwrap();

    runtime.pump_through(ms(500)).unwrap();

    assert_eq!(runtime.service.health_snapshot().timer_events, 2);
    assert!(runtime.execution.pending_intent_ids().is_empty());
}

#[test]
fn pump_wires_pending_pin_registration_and_resolved_removal_around_drain() {
    let output = tempfile::tempdir().unwrap();
    let config = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
    let mut runtime = PaperMvpRuntime::start(&config, output.path()).unwrap();
    runtime
        .execution
        .commit_entry(paper_mvp::EntryCommit {
            run_id: runtime.run_id.clone(),
            episode_id: "pin-episode".into(),
            trade_id: "pin-trade".into(),
            ticker: Ticker::Nvda,
            direction: paper_mvp::Direction::SellLeftBuyRight,
            quantity: dec!(1),
            decision_risk_notional_usd: dec!(100),
            frozen_reference_bps: Decimal::ZERO,
            committed_at_ms: 0,
            left_reserve_usd: dec!(110),
            right_reserve_usd: dec!(110),
            decision: fixture_entry_decision("pin-trade", "pin-a", "pin-b"),
            intents: [
                paper_mvp::IntentRecord {
                    intent_id: "pin-a".into(),
                    leg_id: "a".into(),
                    venue: Venue::HyperliquidXyz,
                    side: paper_mvp::Side::Sell,
                    kind: paper_mvp::IntentKind::Open,
                    quantity: dec!(1),
                    t0_monotonic_ns: 1,
                    deadline_monotonic_ns: 1_000_000_000,
                    configured_latency_ms: 1_000,
                },
                paper_mvp::IntentRecord {
                    intent_id: "pin-b".into(),
                    leg_id: "b".into(),
                    venue: Venue::LighterStandard,
                    side: paper_mvp::Side::Buy,
                    kind: paper_mvp::IntentKind::Open,
                    quantity: dec!(1),
                    t0_monotonic_ns: 1,
                    deadline_monotonic_ns: 1_000_000_000,
                    configured_latency_ms: 1_000,
                },
            ],
        })
        .unwrap();

    let key = paper_mvp::BookKey::new(Venue::HyperliquidXyz, Ticker::Nvda);
    runtime
        .ingest_book(BookIngress::new(
            ms(900),
            key,
            BookUpdate::snapshot(
                1,
                1,
                vec![paper_mvp::Level::new(dec!(100), dec!(1))],
                vec![paper_mvp::Level::new(dec!(101), dec!(1))],
            ),
        ))
        .unwrap();
    runtime
        .ingest_book(BookIngress::new(
            ms(1_100),
            key,
            BookUpdate::snapshot(
                1,
                2,
                vec![paper_mvp::Level::new(dec!(102), dec!(1))],
                vec![paper_mvp::Level::new(dec!(103), dec!(1))],
            ),
        ))
        .unwrap();

    runtime.pump_through(ms(4_000)).unwrap();

    assert_eq!(
        runtime.pending_pin_sync_audit[0],
        vec!["pin-a".to_owned(), "pin-b".to_owned()]
    );
    let expected_pins = vec!["pin-a".to_owned(), "pin-b".to_owned()];
    let first_released = runtime
        .pending_pin_sync_audit
        .iter()
        .position(Vec::is_empty)
        .expect("resolved entry actions must eventually release their book pins");
    assert!(
        runtime.pending_pin_sync_audit[..first_released]
            .iter()
            .all(|pins| pins == &expected_pins),
        "pins must remain retained until the due actions resolve: {:?}",
        runtime.pending_pin_sync_audit
    );
    assert!(
        runtime.pending_pin_sync_audit[first_released..]
            .iter()
            .all(Vec::is_empty),
        "resolved book pins must not be reintroduced: {:?}",
        runtime.pending_pin_sync_audit
    );
    assert!(runtime.execution.pending_book_pin_requests().is_empty());
    assert!(
        runtime
            .service
            .sequencer()
            .as_of_books()
            .at_or_before(&key, ms(1_000))
            .is_none(),
        "the deadline view may be pruned after its scheduled actions resolve"
    );
    assert_eq!(
        runtime
            .service
            .sequencer()
            .as_of_books()
            .at_or_before(&key, MonotonicNs(u64::MAX))
            .map(paper_mvp::BookState::version),
        Some(paper_mvp::BookVersion(2)),
        "resolved removal permits old-view pruning while the latest view remains"
    );
}

#[test]
fn raw_primary_ahead_of_shadow_revokes_trust_until_the_new_book_is_confirmed() {
    let output = tempfile::tempdir().unwrap();
    let config = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
    let mut runtime = PaperMvpRuntime::start(&config, output.path()).unwrap();
    let now = Instant::now();
    let clock = ClockSupervisor::new(
        runtime.effective_config.config.clock.clone(),
        crate::paper_clock::RunClockAnchor::new(0, 0, now),
        crate::paper_clock::ClockConsensus {
            local_minus_utc_ns: 0,
            uncertainty_ns: 0,
            source_count: 3,
            max_round_trip_ns: 0,
            observed_at: now,
        },
    );
    let key = paper_mvp::BookKey::new(Venue::Grvt, Ticker::Nvda);
    let source_utc_ns = wall_now_utc_ns();
    let primary = PaperBookEvent {
        key,
        role: PaperBookRole::Primary,
        generation: 0,
        cursor: 1,
        source_cursor: venue_api::SequenceCursor::Single { current: 1 },
        snapshot: true,
        bids: vec![paper_mvp::Level::new(dec!(100), dec!(1))],
        asks: vec![paper_mvp::Level::new(dec!(101), dec!(1))],
        source_event_time_ns: Some(source_utc_ns),
        canonical_identity: vec![1],
    };
    let shadow = PaperBookEvent {
        role: PaperBookRole::Shadow,
        ..primary.clone()
    };
    let ahead_primary = PaperBookEvent {
        cursor: 2,
        source_cursor: venue_api::SequenceCursor::Single { current: 2 },
        source_event_time_ns: Some(source_utc_ns.saturating_add(1)),
        canonical_identity: vec![2],
        ..primary.clone()
    };
    let mut shadow_trust = ShadowTrustTracker::default();
    let mut trust_version = 0;
    let primary_admission = runtime.elapsed_ns();

    process_adapter_event(
        &mut runtime,
        CriticalIngress::Book(primary),
        primary_admission,
        None,
        &mut shadow_trust,
        &mut trust_version,
        &clock,
    )
    .unwrap();
    let shadow_admission = runtime.elapsed_ns();
    process_adapter_event(
        &mut runtime,
        CriticalIngress::Book(shadow),
        shadow_admission,
        None,
        &mut shadow_trust,
        &mut trust_version,
        &clock,
    )
    .unwrap();
    runtime.pump_through(runtime.elapsed_ns()).unwrap();
    assert_eq!(
        runtime
            .service
            .book_state(&key)
            .and_then(paper_mvp::BookState::admission_time),
        Some(primary_admission),
        "shadow confirmation must preserve the primary producer admission time"
    );
    assert!(runtime
        .service
        .trust_state(TrustKey::Book(key))
        .is_some_and(|state| state.usable));

    let ahead_admission = runtime.elapsed_ns();
    process_adapter_event(
        &mut runtime,
        CriticalIngress::Book(ahead_primary),
        ahead_admission,
        None,
        &mut shadow_trust,
        &mut trust_version,
        &clock,
    )
    .unwrap();
    runtime.pump_through(runtime.elapsed_ns()).unwrap();
    assert!(runtime
        .service
        .trust_state(TrustKey::Book(key))
        .is_some_and(|state| !state.usable));
}

#[test]
fn ingress_primary_book_keeps_t1_across_t2_pump_and_t3_shadow_confirmation() {
    let output = tempfile::tempdir().unwrap();
    let config = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
    let mut runtime = PaperMvpRuntime::start(&config, output.path()).unwrap();
    let now = Instant::now();
    let clock = ClockSupervisor::new(
        runtime.effective_config.config.clock.clone(),
        crate::paper_clock::RunClockAnchor::new(0, 0, now),
        crate::paper_clock::ClockConsensus {
            local_minus_utc_ns: 0,
            uncertainty_ns: 0,
            source_count: 3,
            max_round_trip_ns: 0,
            observed_at: now,
        },
    );
    let key = paper_mvp::BookKey::new(Venue::Grvt, Ticker::Nvda);
    let primary = PaperBookEvent {
        key,
        role: PaperBookRole::Primary,
        generation: 0,
        cursor: 1,
        source_cursor: venue_api::SequenceCursor::Single { current: 1 },
        snapshot: true,
        bids: vec![paper_mvp::Level::new(dec!(100), dec!(1))],
        asks: vec![paper_mvp::Level::new(dec!(101), dec!(1))],
        source_event_time_ns: Some(wall_now_utc_ns()),
        canonical_identity: vec![7],
    };
    let shadow = PaperBookEvent {
        role: PaperBookRole::Shadow,
        ..primary.clone()
    };
    let mut shadow_trust = ShadowTrustTracker::default();
    let mut trust_version = 0;
    let t1 = MonotonicNs(100);
    let t2 = MonotonicNs(200);
    let t3 = MonotonicNs(300);

    process_adapter_event(
        &mut runtime,
        CriticalIngress::Book(primary),
        t1,
        None,
        &mut shadow_trust,
        &mut trust_version,
        &clock,
    )
    .unwrap();
    runtime
        .service
        .on_timer(TimerEvent::Checkpoint {
            economic_time: t2,
            id: "between-primary-and-shadow".into(),
        })
        .unwrap();
    runtime.pump_through(t2).unwrap();

    assert_eq!(
        runtime
            .service
            .book_state(&key)
            .and_then(paper_mvp::BookState::admission_time),
        Some(t1),
        "the authoritative book must enter at producer time before the t2 action"
    );
    assert!(runtime
        .service
        .trust_state(TrustKey::Book(key))
        .is_some_and(|state| !state.usable));
    assert_eq!(runtime.service.sequencer().last_processed_time(), Some(t2));

    process_adapter_event(
        &mut runtime,
        CriticalIngress::Book(shadow),
        t3,
        None,
        &mut shadow_trust,
        &mut trust_version,
        &clock,
    )
    .unwrap();
    runtime.pump_through(t3).unwrap();

    assert_eq!(
        runtime
            .service
            .book_state(&key)
            .and_then(paper_mvp::BookState::admission_time),
        Some(t1),
        "shadow confirmation must not reinsert or clamp the t1 book"
    );
    assert!(runtime
        .service
        .trust_state(TrustKey::Book(key))
        .is_some_and(|state| state.usable));
}

#[tokio::test]
async fn acceptance_finishes_before_public_sources_shutdown() {
    let finished = Arc::new(AtomicBool::new(false));
    let finish_flag = Arc::clone(&finished);
    let shutdown_flag = Arc::clone(&finished);

    finish_before_public_shutdown(
        move || {
            finish_flag.store(true, Ordering::SeqCst);
            Ok(())
        },
        async move {
            assert!(shutdown_flag.load(Ordering::SeqCst));
            Ok(())
        },
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn finalization_failure_still_awaits_public_shutdown_callback() {
    let shutdown_observed = Arc::new(AtomicBool::new(false));
    let shutdown_flag = Arc::clone(&shutdown_observed);

    let result = finish_before_public_shutdown(
        || Err(anyhow::anyhow!("injected artifact finalization failure")),
        async move {
            shutdown_flag.store(true, Ordering::SeqCst);
            Ok(())
        },
    )
    .await;

    let error = result.expect_err("the artifact finalization error must be returned");
    assert!(format!("{error:#}").contains("injected artifact finalization failure"));
    assert!(shutdown_observed.load(Ordering::SeqCst));
}

fn assert_failed_finalization_is_durable(output: &std::path::Path, expected_cause: &str) {
    let ledger = PaperLedger::open(output.join("paper.sqlite")).unwrap();
    let intervals = ledger.run_intervals().unwrap();
    assert_eq!(intervals.len(), 1);
    assert!(intervals[0].stopped_at_ms.is_some());
    assert!(!intervals[0].planned_stop);
    assert_eq!(
        intervals[0].stop_reason.as_deref(),
        Some("finalization-fatal")
    );
    let fatal_message = ledger
        .run_fatal_message(&intervals[0].run_id)
        .unwrap()
        .expect("finalization cause must be durable");
    assert!(
        fatal_message.contains(expected_cause),
        "fatal message {fatal_message:?} must contain {expected_cause:?}"
    );

    for name in ["paper-run.md", "paper-run.json"] {
        assert!(
            !output.join(name).exists(),
            "{name} must not survive a failed bundle publication"
        );
    }
    let acceptance_path = output.join("acceptance_state.json");
    if acceptance_path.is_file() {
        let acceptance: paper_mvp::AcceptanceReport =
            serde_json::from_slice(&std::fs::read(&acceptance_path).unwrap()).unwrap();
        assert!(acceptance.interruptions >= 1);
        assert!(!acceptance.qualified_ready);
        assert!(!acceptance.qualified_ready_complete);
        assert!(!acceptance.ledger_healthy);
    }
}

fn stale_qualifying_acceptance(runtime: &PaperMvpRuntime) -> Vec<u8> {
    let mut value = serde_json::to_value(runtime.acceptance_report()).unwrap();
    value["qualified_ready"] = serde_json::Value::Bool(true);
    value["qualified_ready_complete"] = serde_json::Value::Bool(true);
    value["ledger_healthy"] = serde_json::Value::Bool(true);
    serde_json::to_vec_pretty(&value).unwrap()
}

#[cfg(unix)]
fn try_symlink_file(target: &std::path::Path, link: &std::path::Path) -> bool {
    std::os::unix::fs::symlink(target, link).unwrap();
    true
}

#[cfg(windows)]
fn try_symlink_file(target: &std::path::Path, link: &std::path::Path) -> bool {
    match std::os::windows::fs::symlink_file(target, link) {
        Ok(()) => true,
        Err(error)
            if error.kind() == std::io::ErrorKind::PermissionDenied
                || error.kind() == std::io::ErrorKind::Unsupported
                || error.raw_os_error() == Some(1314) =>
        {
            false
        }
        Err(error) => panic!("create test file symlink: {error}"),
    }
}

#[cfg(unix)]
fn try_symlink_dir(target: &std::path::Path, link: &std::path::Path) -> bool {
    std::os::unix::fs::symlink(target, link).unwrap();
    true
}

#[cfg(windows)]
fn try_symlink_dir(target: &std::path::Path, link: &std::path::Path) -> bool {
    match std::os::windows::fs::symlink_dir(target, link) {
        Ok(()) => true,
        Err(error)
            if error.kind() == std::io::ErrorKind::PermissionDenied
                || error.raw_os_error() == Some(1314) =>
        {
            false
        }
        Err(error) => panic!("create test directory symlink: {error}"),
    }
}
#[tokio::test]
async fn acceptance_path_collision_downgrades_planned_stop_and_awaits_shutdown() {
    let output = tempfile::tempdir().unwrap();
    let config = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
    let runtime = PaperMvpRuntime::start(&config, output.path()).unwrap();
    std::fs::create_dir(output.path().join("acceptance_state.json")).unwrap();
    let shutdown_observed = Arc::new(AtomicBool::new(false));
    let shutdown_flag = Arc::clone(&shutdown_observed);

    let result = finalize_after_stop_phase(runtime, Ok(()), None, true, "duration", async move {
        shutdown_flag.store(true, Ordering::SeqCst);
        Ok(())
    })
    .await;

    let error = format!("{:#}", result.expect_err("acceptance collision must fail"));
    assert!(error.contains("acceptance_state.json"), "{error}");
    assert!(shutdown_observed.load(Ordering::SeqCst));
    assert_failed_finalization_is_durable(output.path(), "acceptance_state.json");
    assert!(output.path().join("acceptance_state.json").is_dir());
    assert!(!output.path().join("paper-run.csv").exists());
}

#[tokio::test]
async fn report_path_collision_downgrades_planned_stop_without_partial_pass_bundle() {
    let output = tempfile::tempdir().unwrap();
    let config = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
    let runtime = PaperMvpRuntime::start(&config, output.path()).unwrap();
    std::fs::create_dir(output.path().join("paper-run.csv")).unwrap();
    let stale_calendar = output.path().join("calendar/obsolete/paper-calendar.json");
    std::fs::create_dir_all(stale_calendar.parent().unwrap()).unwrap();
    std::fs::write(&stale_calendar, br#"{"reconciliation":"PASS"}"#).unwrap();
    let shutdown_observed = Arc::new(AtomicBool::new(false));
    let shutdown_flag = Arc::clone(&shutdown_observed);

    let result = finalize_after_stop_phase(runtime, Ok(()), None, true, "duration", async move {
        shutdown_flag.store(true, Ordering::SeqCst);
        Ok(())
    })
    .await;

    let error = format!("{:#}", result.expect_err("report collision must fail"));
    assert!(!output.path().join("calendar").exists());
    assert!(error.contains("paper-run.csv"), "{error}");
    assert!(shutdown_observed.load(Ordering::SeqCst));
    assert_failed_finalization_is_durable(output.path(), "paper-run.csv");
    assert!(output.path().join("paper-run.csv").is_dir());
}

#[tokio::test]
async fn calendar_collision_after_promotion_downgrades_and_awaits_shutdown() {
    use chrono::TimeZone as _;

    let output = tempfile::tempdir().unwrap();
    let config = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
    let runtime = PaperMvpRuntime::start(&config, output.path()).unwrap();
    let started_at_ms = runtime.execution.ledger().run_intervals().unwrap()[0].started_at_ms;
    let shanghai = chrono::FixedOffset::east_opt(8 * 60 * 60).unwrap();
    let date = shanghai
        .timestamp_millis_opt(started_at_ms)
        .single()
        .unwrap()
        .date_naive();
    let collision = output
        .path()
        .join("calendar")
        .join(date.to_string())
        .join("paper-calendar.csv");
    std::fs::create_dir_all(&collision).unwrap();
    let shutdown_observed = Arc::new(AtomicBool::new(false));
    let shutdown_flag = Arc::clone(&shutdown_observed);

    let result = finalize_after_stop_phase(runtime, Ok(()), None, true, "duration", async move {
        shutdown_flag.store(true, Ordering::SeqCst);
        Ok(())
    })
    .await;

    let error = format!(
        "{:#}",
        result.expect_err("post-promotion calendar collision must fail")
    );
    assert!(error.contains("paper-calendar.csv"), "{error}");

    assert!(shutdown_observed.load(Ordering::SeqCst));
    assert_failed_finalization_is_durable(output.path(), "paper-calendar.csv");
    assert!(!output.path().join("calendar").exists());
}
#[tokio::test]
async fn preexisting_ledger_fatal_invalidates_stale_authority_and_stops_run() {
    let output = tempfile::tempdir().unwrap();
    let config = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
    let runtime = PaperMvpRuntime::start(&config, output.path()).unwrap();
    std::fs::write(
        output.path().join("acceptance_state.json"),
        stale_qualifying_acceptance(&runtime),
    )
    .unwrap();
    std::fs::write(
        output.path().join("paper-run.json"),
        br#"{"reconciliation":"PASS"}"#,
    )
    .unwrap();
    let run_id = runtime.execution.ledger().run_intervals().unwrap()[0]
        .run_id
        .clone();
    let poison = runtime.execution.ledger().create_run(RunSpec {
        run_id,
        started_at_ms: 0,
        config_json: "{}".into(),
        config_hash: "conflicting-config-hash".into(),
        fee_version: "conflict".into(),
        latency_model_version: "conflict".into(),
        reference_model_version: "conflict".into(),
        stablecoin_usd_mode: paper_mvp::StablecoinUsdMode::PublicFx,
        effective_model_label: "conflict+stablecoin:public_fx".into(),
    });
    assert!(poison.is_err());
    let shutdown_observed = Arc::new(AtomicBool::new(false));
    let shutdown_flag = Arc::clone(&shutdown_observed);

    let result = finalize_after_stop_phase(runtime, Ok(()), None, true, "duration", async move {
        shutdown_flag.store(true, Ordering::SeqCst);
        Ok(())
    })
    .await;

    let error = format!(
        "{:#}",
        result.expect_err("preexisting ledger fatal must fail")
    );
    assert!(error.contains("different config"), "{error}");
    assert!(shutdown_observed.load(Ordering::SeqCst));
    assert_failed_finalization_is_durable(output.path(), "different config");
}

#[tokio::test]
async fn acceptance_leaf_symlink_is_unlinked_without_touching_external_pass() {
    let output = tempfile::tempdir().unwrap();
    let external = tempfile::tempdir().unwrap();
    let external_acceptance = external.path().join("stale-pass.json");
    let stale_bytes = br#"{"qualified_ready":true,"qualified_ready_complete":true}"#;
    std::fs::write(&external_acceptance, stale_bytes).unwrap();
    if !try_symlink_file(
        &external_acceptance,
        &output.path().join("acceptance_state.json"),
    ) {
        return;
    }
    let config = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
    let runtime = PaperMvpRuntime::start(&config, output.path()).unwrap();
    let shutdown_observed = Arc::new(AtomicBool::new(false));
    let shutdown_flag = Arc::clone(&shutdown_observed);

    let result = finalize_after_stop_phase(runtime, Ok(()), None, true, "duration", async move {
        shutdown_flag.store(true, Ordering::SeqCst);
        Ok(())
    })
    .await;

    let error = format!(
        "{:#}",
        result.expect_err("acceptance symlink must fail closed")
    );
    assert!(error.contains("acceptance_state.json"), "{error}");
    assert!(shutdown_observed.load(Ordering::SeqCst));
    assert_failed_finalization_is_durable(output.path(), "acceptance_state.json");
    assert_eq!(std::fs::read(&external_acceptance).unwrap(), stale_bytes);
    assert!(
        !std::fs::symlink_metadata(output.path().join("acceptance_state.json"))
            .unwrap()
            .file_type()
            .is_symlink()
    );
}

#[tokio::test]
async fn calendar_ancestor_symlink_cannot_publish_outside_output_root() {
    let output = tempfile::tempdir().unwrap();
    let external = tempfile::tempdir().unwrap();
    let marker = external.path().join("marker.txt");
    std::fs::write(&marker, b"external-unchanged").unwrap();
    if !try_symlink_dir(external.path(), &output.path().join("calendar")) {
        return;
    }
    let config = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
    let runtime = PaperMvpRuntime::start(&config, output.path()).unwrap();
    let shutdown_observed = Arc::new(AtomicBool::new(false));
    let shutdown_flag = Arc::clone(&shutdown_observed);

    let result = finalize_after_stop_phase(runtime, Ok(()), None, true, "duration", async move {
        shutdown_flag.store(true, Ordering::SeqCst);
        Ok(())
    })
    .await;

    let error = format!(
        "{:#}",
        result.expect_err("calendar symlink must fail closed")
    );
    assert!(error.contains("calendar"), "{error}");
    assert!(shutdown_observed.load(Ordering::SeqCst));
    assert_failed_finalization_is_durable(output.path(), "calendar");
    assert_eq!(std::fs::read(&marker).unwrap(), b"external-unchanged");
    assert_eq!(std::fs::read_dir(external.path()).unwrap().count(), 1);
    assert!(!output.path().join("calendar").exists());
}

#[test]
fn started_run_loop_has_no_bare_signal_or_refresh_error_exit() {
    let source = include_str!("run_loop.rs");
    assert!(!source.contains("signal.context(\"wait for Ctrl-C\")?;"));
    assert!(!source.contains("apply_clock_refresh_update(&mut runtime, &mut clock, *update)?"));
}
#[tokio::test]
async fn planned_duration_success_publishes_complete_parseable_bundle() {
    let output = tempfile::tempdir().unwrap();
    let config = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
    let runtime = PaperMvpRuntime::start(&config, output.path()).unwrap();

    finalize_after_stop_phase(runtime, Ok(()), None, true, "duration", async { Ok(()) })
        .await
        .unwrap();

    let acceptance: paper_mvp::AcceptanceReport = serde_json::from_slice(
        &std::fs::read(output.path().join("acceptance_state.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(
        acceptance.database_bytes,
        file_size(&output.path().join("paper.sqlite"))
    );
    assert_eq!(
        acceptance.wal_bytes,
        file_size(&output.path().join("paper.sqlite-wal"))
    );
    assert!(acceptance.ledger_healthy);
    let report: paper_mvp::RunReportModel =
        serde_json::from_slice(&std::fs::read(output.path().join("paper-run.json")).unwrap())
            .unwrap();
    assert_eq!(report.reconciliation, "PASS");
    assert!(!std::fs::read_to_string(output.path().join("paper-run.md"))
        .unwrap()
        .is_empty());
    assert!(
        !std::fs::read_to_string(output.path().join("paper-run.csv"))
            .unwrap()
            .is_empty()
    );
    let ledger = PaperLedger::open(output.path().join("paper.sqlite")).unwrap();
    assert_eq!(acceptance.database_rows, ledger.total_row_count().unwrap());
    let interval = ledger.run_intervals().unwrap().pop().unwrap();
    assert!(interval.planned_stop);
    assert_eq!(interval.stop_reason.as_deref(), Some("duration"));
    assert!(interval.stopped_at_ms.is_some());
}

#[tokio::test]
async fn reused_output_replaces_obsolete_flat_calendar_namespace() {
    use std::collections::BTreeSet;

    let output = tempfile::tempdir().unwrap();
    let config = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
    let first = PaperMvpRuntime::start(&config, output.path()).unwrap();
    let first_id = first.execution.ledger().run_intervals().unwrap()[0]
        .run_id
        .clone();
    first.finish_with_stop(true, "duration").unwrap();
    let date_dir = std::fs::read_dir(output.path().join("calendar"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    assert!(date_dir.join("paper-calendar.json").is_file());

    let second = PaperMvpRuntime::start(&config, output.path()).unwrap();
    let second_id = second.execution.ledger().run_intervals().unwrap()[1]
        .run_id
        .clone();
    second.finish_with_stop(true, "duration").unwrap();

    for name in [
        "paper-calendar.md",
        "paper-calendar.csv",
        "paper-calendar.json",
    ] {
        assert!(
            !date_dir.join(name).exists(),
            "obsolete flat {name} survived"
        );
    }
    let actual_ids: BTreeSet<String> = std::fs::read_dir(&date_dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(actual_ids, BTreeSet::from([first_id, second_id]));
    for run_id in actual_ids {
        for name in [
            "paper-calendar.md",
            "paper-calendar.csv",
            "paper-calendar.json",
        ] {
            assert!(date_dir.join(&run_id).join(name).is_file());
        }
    }
}
#[tokio::test]
async fn stop_grace_failure_still_finalizes_artifacts_before_shutdown_error_returns() {
    let output = tempfile::tempdir().unwrap();
    let config = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
    let runtime = PaperMvpRuntime::start(&config, output.path()).unwrap();
    let shutdown_observed = Arc::new(AtomicBool::new(false));
    let shutdown_flag = Arc::clone(&shutdown_observed);

    let result = finalize_after_stop_phase(
        runtime,
        Err(anyhow::anyhow!("injected stop-grace failure")),
        None,
        true,
        "duration",
        async move {
            shutdown_flag.store(true, Ordering::SeqCst);
            Ok(())
        },
    )
    .await;

    let error = result.expect_err("injected stop-grace failure must remain fatal");
    assert!(format!("{error:#}").contains("injected stop-grace failure"));
    assert!(shutdown_observed.load(Ordering::SeqCst));

    let acceptance = std::fs::read_to_string(output.path().join("acceptance_state.json")).unwrap();
    let acceptance: paper_mvp::AcceptanceReport = serde_json::from_str(&acceptance).unwrap();
    assert_eq!(acceptance.interruptions, 1);
    assert!(!acceptance.qualified_ready_complete);

    for name in ["paper-run.md", "paper-run.csv"] {
        let contents = std::fs::read_to_string(output.path().join(name)).unwrap();
        assert!(!contents.trim().is_empty(), "{name} must be non-empty");
    }
    let report_json = std::fs::read_to_string(output.path().join("paper-run.json")).unwrap();
    let report: paper_mvp::RunReportModel = serde_json::from_str(&report_json).unwrap();
    assert_eq!(report.reconciliation, "IncompleteRun");

    let ledger = PaperLedger::open(output.path().join("paper.sqlite")).unwrap();
    let intervals = ledger.run_intervals().unwrap();
    assert_eq!(intervals.len(), 1);
    assert!(intervals[0].stopped_at_ms.is_some());
    assert!(!intervals[0].planned_stop);
    assert_eq!(
        intervals[0].stop_reason.as_deref(),
        Some("stop-grace-fatal")
    );
}

#[tokio::test]
async fn prior_fatal_remains_persisted_first_cause_when_stop_phase_also_fails() {
    let output = tempfile::tempdir().unwrap();
    let config = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
    let runtime = PaperMvpRuntime::start(&config, output.path()).unwrap();

    let result = finalize_after_stop_phase(
        runtime,
        Err(anyhow::anyhow!("secondary stop failure")),
        Some("original public failure".to_owned()),
        true,
        "public-source-fatal",
        async { Ok(()) },
    )
    .await;

    let error = format!(
        "{:#}",
        result.expect_err("the original fatal must remain fatal")
    );
    let original = error.find("original public failure").unwrap();
    let secondary = error.find("secondary stop failure").unwrap();
    assert!(original < secondary, "the first cause must remain first");

    let ledger = PaperLedger::open(output.path().join("paper.sqlite")).unwrap();
    let intervals = ledger.run_intervals().unwrap();
    assert_eq!(intervals.len(), 1);
    assert!(!intervals[0].planned_stop);
    assert_eq!(
        intervals[0].stop_reason.as_deref(),
        Some("public-source-fatal")
    );
}

#[test]
fn rollup_time_diagnostics_keep_future_times_distinct_from_staleness() {
    assert_eq!(
        monotonic_age_ms(MonotonicNs(4_250_000), Some(MonotonicNs(1_000_000))),
        Some(3)
    );
    assert_eq!(
        monotonic_age_ms(MonotonicNs(1_000_000), Some(MonotonicNs(4_250_000))),
        None
    );
    assert_eq!(
        source_skew_ms(Some(MonotonicNs(7_750_000)), Some(MonotonicNs(5_000_000))),
        Some(2)
    );
    assert_eq!(source_skew_ms(Some(MonotonicNs(1)), None), None);
}

#[test]
fn clock_rejected_fx_mark_remains_retryable_until_validated_admission() {
    let output = tempfile::tempdir().unwrap();
    let config = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
    let runtime = PaperMvpRuntime::start(&config, output.path()).unwrap();
    let started_at = Instant::now();
    let consensus = crate::paper_clock::ClockConsensus {
        local_minus_utc_ns: 0,
        uncertainty_ns: 0,
        source_count: 3,
        max_round_trip_ns: 0,
        observed_at: started_at,
    };
    let mut clock = ClockSupervisor::new(
        runtime.effective_config.config.clock.clone(),
        crate::paper_clock::RunClockAnchor::new(0, 0, started_at),
        consensus.clone(),
    );
    let wall_now = wall_now_utc_ns();
    let mark = reference_fx::KrakenFxAuditMark {
        source_time_utc_ns: Some(wall_now),
        receive_time_utc_ns: wall_now,
        bid: dec!(1.0000),
        ask: dec!(1.0001),
    };
    let mut deduplicator = FxDeduplicator::default();
    let at = runtime.elapsed_ns();

    clock.record_refresh_failure(Instant::now());
    assert!(admit_fx_mark(
        &runtime,
        &clock,
        &mut deduplicator,
        FxPair::UsdtUsd,
        7,
        &mark,
        wall_now,
        at,
    )
    .is_none());

    let recovered_at = Instant::now();
    clock.record_consensus(
        crate::paper_clock::ClockConsensus {
            observed_at: recovered_at,
            ..consensus
        },
        recovered_at,
    );
    assert!(admit_fx_mark(
        &runtime,
        &clock,
        &mut deduplicator,
        FxPair::UsdtUsd,
        7,
        &mark,
        wall_now,
        at,
    )
    .is_some());
    assert!(admit_fx_mark(
        &runtime,
        &clock,
        &mut deduplicator,
        FxPair::UsdtUsd,
        7,
        &mark,
        wall_now,
        at,
    )
    .is_none());
}
