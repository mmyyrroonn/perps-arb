//! Property tests for the paper core invariants (review task T16).
//!
//! - Book: applied updates never cross the L2 book; every rejected or
//!   gap-detected update leaves the depth exactly as it was.
//! - Ledger: terminal PnL must reconcile to ledger cash flows, and replaying
//!   the same commits is idempotent (no double counting).
//! - Sequencer: the drained batch order is invariant under arrival
//!   permutation (the determinism claim replay relies on).

use proptest::prelude::*;
use rust_decimal::Decimal;

use paper_mvp::{
    ns, AuthoritativeEvent, AuthoritativeEventSequencer, BookError, BookKey, BookState, BookUpdate,
    EntryCommit, FillRecord, FxPair, FxValuationEvidence, IntentKind, IntentRecord, LedgerError,
    LedgerMutationOutcome, Level, MonotonicNs, OriginSequencerItemKey, PaperLedger, RunSpec,
    SequencerError, Side, StablecoinUsdMode, StateVersion, TerminalCommit, Ticker, Venue,
};

// ---------------------------------------------------------------------------
// Book invariants
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
enum BookOp {
    Snapshot {
        bids: Vec<(u32, u32)>,
        asks: Vec<(u32, u32)>,
    },
    Delta {
        bids: Vec<(u32, u32)>,
        asks: Vec<(u32, u32)>,
    },
    /// Delta with a cursor jump: must degrade to Gap without touching depth.
    JumpDelta,
    /// Explicit rebuild followed by nothing (next snapshot re-arms the book).
    Rebuild,
}

fn levels(raw: &[(u32, u32)]) -> Vec<Level> {
    raw.iter()
        .map(|(price, quantity)| {
            Level::new(
                Decimal::new(i64::from(*price), 2),
                Decimal::new(i64::from(*quantity), 1),
            )
        })
        .collect()
}

fn side_strategy() -> impl Strategy<Value = Vec<(u32, u32)>> {
    proptest::collection::vec(((1_u32..300), (0_u32..5)), 0..6)
}

fn invalid_level_strategy() -> impl Strategy<Value = Level> {
    prop_oneof![
        ((-100_i32..1), (-5_i32..6)).prop_map(|(price, quantity)| Level::new(
            Decimal::new(i64::from(price), 2),
            Decimal::new(i64::from(quantity), 1),
        )),
        ((1_i32..300), (-5_i32..0)).prop_map(|(price, quantity)| Level::new(
            Decimal::new(i64::from(price), 2),
            Decimal::new(i64::from(quantity), 1),
        )),
    ]
}

fn level(price: i64, quantity: i64) -> Level {
    Level::new(Decimal::new(price, 0), Decimal::new(quantity, 0))
}

fn healthy_book() -> BookState {
    let key = BookKey::new(Venue::HyperliquidXyz, Ticker::Nvda);
    let mut book = BookState::new(key);
    book.apply_snapshot(
        BookUpdate::snapshot(
            1,
            1,
            vec![level(100, 1), level(90, 2)],
            vec![level(200, 1), level(210, 2)],
        ),
        ns(1),
    )
    .expect("healthy property baseline");
    book
}

fn op_strategy() -> impl Strategy<Value = BookOp> {
    prop_oneof![
        (side_strategy(), side_strategy()).prop_map(|(bids, asks)| BookOp::Snapshot { bids, asks }),
        (side_strategy(), side_strategy()).prop_map(|(bids, asks)| BookOp::Delta { bids, asks }),
        Just(BookOp::JumpDelta),
        Just(BookOp::Rebuild),
    ]
}

fn assert_not_crossed(book: &BookState) {
    if let (Some(best_bid), Some(best_ask)) = (book.bids().first(), book.asks().first()) {
        assert!(
            best_bid.price < best_ask.price,
            "book crossed: bid {} >= ask {}",
            best_bid.price,
            best_ask.price
        );
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn book_updates_never_cross_and_rejections_leave_depth_intact(
        ops in proptest::collection::vec(op_strategy(), 1..40)
    ) {
        let key = BookKey::new(Venue::HyperliquidXyz, Ticker::Nvda);
        let mut book = BookState::new(key);
        let mut generation = 1_u64;
        let mut cursor = 0_u64;
        let mut clock = 0_u64;
        let mut rebuilding = true; // NoSnapshot behaves like "awaiting snapshot".

        for op in ops {
            clock += 1;
            let before = book.clone();
            match op {
                BookOp::Snapshot { bids, asks } => {
                    cursor += 1;
                    let update =
                        BookUpdate::snapshot(generation, cursor, levels(&bids), levels(&asks));
                    match book.apply_snapshot(update, ns(clock)) {
                        Ok(_) => {
                            rebuilding = false;
                            assert_not_crossed(&book);
                        }
                        Err(_) => prop_assert_eq!(&book, &before),
                    }
                }
                BookOp::Delta { bids, asks } => {
                    cursor += 1;
                    let update =
                        BookUpdate::delta(generation, cursor, levels(&bids), levels(&asks));
                    match book.apply_delta(update, ns(clock)) {
                        Ok(paper_mvp::BookApplyOutcome::Applied(_)) => assert_not_crossed(&book),
                        Ok(_) => {
                            // Gap / duplicate: depth must be untouched.
                            prop_assert_eq!(book.bids(), before.bids());
                            prop_assert_eq!(book.asks(), before.asks());
                        }
                        Err(_) => prop_assert_eq!(&book, &before),
                    }
                }
                BookOp::JumpDelta => {
                    if rebuilding {
                        continue;
                    }
                    // Skip far ahead of the expected cursor: contract says Gap.
                    let update = BookUpdate::delta(generation, cursor + 1_000, vec![], vec![]);
                    let _ = book.apply_delta(update, ns(clock));
                    prop_assert_eq!(book.bids(), before.bids());
                    prop_assert_eq!(book.asks(), before.asks());
                    cursor += 1_000;
                }
                BookOp::Rebuild => {
                    generation += 1;
                    book.begin_rebuild(generation, ns(clock));
                    prop_assert!(book.bids().is_empty() && book.asks().is_empty());
                    // The replacement snapshot must carry the rebuild generation.
                    cursor += 1;
                    let update = BookUpdate::snapshot(
                        generation,
                        cursor,
                        levels(&[(100, 1)]),
                        levels(&[(200, 1)]),
                    );
                    prop_assert!(book.apply_snapshot(update, ns(clock)).is_ok());
                    rebuilding = false;
                }
            }
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    #[test]
    fn invalid_snapshot_levels_preserve_exact_book_state(
        invalid in invalid_level_strategy(),
        invalid_on_bid in any::<bool>(),
    ) {
        let mut book = healthy_book();
        let before = book.clone();
        let (bids, asks) = if invalid_on_bid {
            (vec![level(95, 3), invalid], vec![level(205, 3)])
        } else {
            (vec![level(95, 3)], vec![level(205, 3), invalid])
        };

        prop_assert_eq!(
            book.apply_snapshot(BookUpdate::snapshot(2, 2, bids, asks), ns(2)),
            Err(BookError::InvalidLevel)
        );
        prop_assert_eq!(book, before);
    }

    #[test]
    fn invalid_delta_after_valid_upserts_restores_exact_book_state(
        invalid in invalid_level_strategy(),
    ) {
        let mut book = healthy_book();
        let before = book.clone();
        let update = BookUpdate::delta(
            1,
            2,
            vec![level(100, 7), level(80, 4)],
            vec![level(200, 8), level(220, 5), invalid],
        );

        prop_assert_eq!(
            book.apply_delta(update, ns(2)),
            Err(BookError::InvalidLevel)
        );
        prop_assert_eq!(book, before);
    }

    #[test]
    fn late_crossed_delta_after_both_side_mutations_restores_exact_book_state(
        pivot in 101_i64..200,
        bid_quantity in 1_i64..10,
        ask_quantity in 1_i64..10,
    ) {
        let mut book = healthy_book();
        let before = book.clone();
        let update = BookUpdate::delta(
            1,
            2,
            vec![level(pivot + 1, bid_quantity)],
            vec![level(pivot, ask_quantity)],
        );

        prop_assert_eq!(
            book.apply_delta(update, ns(2)),
            Err(BookError::CrossedBook)
        );
        prop_assert_eq!(book, before);
    }
}

// ---------------------------------------------------------------------------
// Ledger cash equation + idempotent replay
// ---------------------------------------------------------------------------

fn ledger_fixture() -> (tempfile::TempDir, PaperLedger) {
    let dir = tempfile::tempdir().unwrap();
    let ledger = PaperLedger::open(dir.path().join("prop.sqlite")).unwrap();
    ledger
        .create_run(RunSpec {
            run_id: "run-prop".into(),
            started_at_ms: 1,
            config_json: "{}".into(),
            config_hash: "hash".into(),
            fee_version: "fee-v1".into(),
            latency_model_version: "latency-v1".into(),
            reference_model_version: "reference-v1".into(),
            stablecoin_usd_mode: StablecoinUsdMode::PublicFx,
            effective_model_label: "paper-test+stablecoin:public_fx".into(),
        })
        .unwrap();
    (dir, ledger)
}

fn prop_entry() -> EntryCommit {
    let intent = |id: &str, venue: Venue, side: Side| IntentRecord {
        intent_id: id.into(),
        leg_id: format!("leg-{id}"),
        venue,
        side,
        kind: IntentKind::Open,
        quantity: Decimal::new(50, 0),
        t0_monotonic_ns: 100,
        deadline_monotonic_ns: 200,
        configured_latency_ms: 50,
    };
    let intents = [
        intent("intent-a", Venue::HyperliquidXyz, Side::Sell),
        intent("intent-b", Venue::LighterStandard, Side::Buy),
    ];
    EntryCommit {
        run_id: "run-prop".into(),
        episode_id: "episode-prop".into(),
        trade_id: "trade-prop".into(),
        ticker: Ticker::Nvda,
        direction: Direction::SellLeftBuyRight,
        quantity: Decimal::new(50, 0),
        decision_risk_notional_usd: Decimal::new(10_000, 0),
        frozen_reference_bps: Decimal::new(25, 1),
        committed_at_ms: 100,
        left_reserve_usd: Decimal::new(10_010, 0),
        right_reserve_usd: Decimal::new(9_990, 0),
        decision: support::entry_decision(
            "trade-prop",
            Ticker::Nvda,
            Direction::SellLeftBuyRight,
            Decimal::new(50, 0),
            Decimal::new(10_000, 0),
            Decimal::new(25, 1),
            100,
            &intents,
        ),
        intents,
    }
}

use paper_mvp::Direction;

mod support;

proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]

    #[test]
    fn terminal_reconciles_exactly_and_replay_is_idempotent(
        vwap_cents in 100_u32..19_900,
        fee_cents in 0_u32..5_000,
    ) {
        let (_dir, ledger) = ledger_fixture();
        ledger.commit_entry(prop_entry()).unwrap();

        let vwap = Decimal::new(i64::from(vwap_cents), 2);
        let quantity = Decimal::new(50, 0);
        let notional = quantity * vwap;
        let fee = Decimal::new(i64::from(fee_cents), 2);
        let fill = FillRecord {
            fill_id: "fill-prop".into(),
            intent_id: "intent-a".into(),
            trade_id: "trade-prop".into(),
            venue: Venue::HyperliquidXyz,
            side: Side::Sell,
            kind: IntentKind::Open,
            quantity,
            vwap_usd: vwap,
            notional_usd: notional,
            signed_cash_flow_usd: notional,
            fx_evidence: FxValuationEvidence::Public {
                pair: FxPair::UsdcUsd,
                version: StateVersion(1),
                source_time: None,
                source_utc_ns: None,
                admission_time: MonotonicNs::ZERO,
                bid_usd_per_quote: Decimal::ONE,
                ask_usd_per_quote: Decimal::ONE,
                selected_rate_usd_per_quote: Decimal::ONE,
            },
            fee_usd: fee,
            committed_at_ms: 200,
            book_generation: 1,
            book_version: 7,
        };
        prop_assert_eq!(
            ledger.commit_fill(fill.clone()).unwrap(),
            LedgerMutationOutcome::Committed
        );
        // Replay is idempotent: same id, same payload, no double counting.
        prop_assert_eq!(
            ledger.commit_fill(fill).unwrap(),
            LedgerMutationOutcome::AlreadyCommitted
        );
        prop_assert_eq!(ledger.fill_count().unwrap(), 1);
        prop_assert_eq!(ledger.total_fees().unwrap(), fee);

        // A terminal that does not reconcile to cash flows is rejected...
        let realized = notional - fee;
        let mut wrong = TerminalCommit {
            run_id: "run-prop".into(),
            trade_id: "trade-prop".into(),
            status: "Flat".into(),
            reason: "prop".into(),
            realized_net_pnl_usd: Some(realized + Decimal::new(1, 2)),
            committed_at_ms: 400,
        };
        prop_assert!(matches!(
            ledger.commit_terminal(wrong.clone()),
            Err(LedgerError::Validation(_))
        ));
        // ...and the exact reconciliation is accepted, idempotently.
        wrong.realized_net_pnl_usd = Some(realized);
        let terminal = wrong;
        ledger.commit_terminal(terminal.clone()).unwrap();
        ledger.commit_terminal(terminal).unwrap();
        prop_assert_eq!(ledger.active_mutex_count().unwrap(), 0);
        prop_assert_eq!(ledger.total_reserved("run-prop").unwrap(), Decimal::ZERO);
    }
}

// ---------------------------------------------------------------------------
// Sequencer arrival-permutation invariance
// ---------------------------------------------------------------------------

fn drained_order(events: &[AuthoritativeEvent]) -> Vec<String> {
    let mut sequencer = AuthoritativeEventSequencer::new();
    for event in events {
        sequencer.push(event.clone());
    }
    let trace = sequencer.try_drain_through(ns(1_000_000)).unwrap();
    trace
        .batches()
        .iter()
        .map(|batch| format!("{}:{:?}", batch.time.0, batch.id()))
        .collect()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    #[test]
    fn drain_order_is_invariant_under_arrival_permutation(
        times in proptest::collection::btree_set(1_u64..500, 1..20),
        seed in any::<u64>(),
    ) {
        // Distinct economic times, two event classes per time.
        let mut events = Vec::new();
        for (index, time) in times.iter().enumerate() {
            events.push(AuthoritativeEvent::reference_tick(
                ns(*time * 1_000),
                format!("tick-{index}"),
            ));
            events.push(AuthoritativeEvent::checkpoint(
                ns(*time * 1_000),
                format!("checkpoint-{index}"),
            ));
        }
        let canonical = drained_order(&events);

        // Deterministic shuffle from the seed (no external RNG dependency).
        let mut shuffled = events.clone();
        let mut state = seed | 1;
        for i in (1..shuffled.len()).rev() {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            let j = (state >> 33) as usize % (i + 1);
            shuffled.swap(i, j);
        }
        let permuted = drained_order(&shuffled);
        prop_assert_eq!(canonical, permuted);
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    #[test]
    fn same_time_ingress_global_seq_follows_randomized_arrival_order(
        event_count in 1_usize..20,
        seed in any::<u64>(),
    ) {
        let mut arrivals: Vec<u64> = (1..=event_count as u64).collect();
        let mut state = seed | 1;
        for index in (1..arrivals.len()).rev() {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let swap_with = (state >> 33) as usize % (index + 1);
            arrivals.swap(index, swap_with);
        }

        let key = BookKey::new(Venue::HyperliquidXyz, Ticker::Nvda);
        let mut sequencer = AuthoritativeEventSequencer::new();
        let mut assigned = Vec::with_capacity(arrivals.len());
        for (arrival_index, version) in arrivals.iter().enumerate() {
            let item_key = sequencer.push(AuthoritativeEvent::book_ingress(
                ns(1_000),
                key,
                *version,
            ));
            let OriginSequencerItemKey::Ingress { global_seq } = item_key.class_tie_key() else {
                return Err(TestCaseError::fail("ingress did not receive ingress origin"));
            };
            prop_assert_eq!(*global_seq, arrival_index as u64 + 1);
            assigned.push(*global_seq);
        }

        let trace = sequencer.try_drain().expect("same-time ingress drain");
        let drained: Vec<u64> = trace
            .ordered_keys()
            .iter()
            .filter_map(|item_key| match item_key.class_tie_key() {
                OriginSequencerItemKey::Ingress { global_seq } => Some(*global_seq),
                _ => None,
            })
            .collect();
        prop_assert_eq!(drained, assigned);
    }

    #[test]
    fn same_slice_late_invalid_delta_requeues_without_advancing_or_mutating(
        invalid in invalid_level_strategy(),
        valid_quantity in 1_i64..10,
    ) {
        let key = BookKey::new(Venue::HyperliquidXyz, Ticker::Nvda);
        let mut sequencer = AuthoritativeEventSequencer::new();
        sequencer.push(AuthoritativeEvent::book_update_ingress(
            ns(1),
            key,
            BookUpdate::snapshot(
                1,
                1,
                vec![level(100, 1)],
                vec![level(200, 1)],
            ),
        ));
        sequencer.try_drain().expect("baseline snapshot drain");
        let baseline = sequencer.book_state(&key).expect("baseline book").clone();

        sequencer.push(AuthoritativeEvent::book_update_ingress(
            ns(2),
            key,
            BookUpdate::delta(1, 2, vec![level(101, valid_quantity)], Vec::new()),
        ));
        sequencer.push(AuthoritativeEvent::book_update_ingress(
            ns(2),
            key,
            BookUpdate::delta(
                1,
                3,
                vec![level(102, valid_quantity)],
                vec![level(210, valid_quantity), invalid],
            ),
        ));

        prop_assert!(matches!(
            sequencer.try_drain(),
            Err(SequencerError::Book(BookError::InvalidLevel))
        ));
        prop_assert_eq!(sequencer.book_state(&key), Some(&baseline));
        prop_assert_eq!(sequencer.last_processed_time(), Some(ns(1)));
        prop_assert_eq!(sequencer.next_economic_time(), Some(ns(2)));

        prop_assert!(matches!(
            sequencer.try_drain(),
            Err(SequencerError::Book(BookError::InvalidLevel))
        ));
        prop_assert_eq!(sequencer.book_state(&key), Some(&baseline));
        prop_assert_eq!(sequencer.last_processed_time(), Some(ns(1)));
        prop_assert_eq!(sequencer.next_economic_time(), Some(ns(2)));
    }
}
