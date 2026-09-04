use super::*;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

#[test]
fn observe_warns_only_at_or_above_threshold() {
    let mut lag = LoopStopwatch::new("tick");
    assert!(lag
        .observe(Duration::from_millis(LOOP_LAG_WARN_MS - 1))
        .is_none());
    let warning = lag
        .observe(Duration::from_millis(LOOP_LAG_WARN_MS))
        .expect("threshold breach must warn");
    assert!(warning.contains("label=tick"));
    assert!(warning.contains(&format!("elapsed_ms={LOOP_LAG_WARN_MS}")));
}

#[test]
fn drain_summary_reports_percentile_and_resets() {
    let mut lag = LoopStopwatch::new("tick");
    assert!(lag.drain_summary().is_none());
    for _ in 0..99 {
        lag.observe(Duration::from_micros(200));
    }
    lag.observe(Duration::from_millis(60));
    assert_eq!(lag.p99_upper_ms(), Some(1));
    let summary = lag.drain_summary().expect("non-empty window");
    assert!(summary.contains("label=tick count=100"));
    assert!(summary.contains("p99_le_ms=1"));
    assert!(lag.drain_summary().is_none(), "drain must reset the window");
}

#[test]
fn p99_beyond_last_bucket_reports_gt_marker() {
    let mut lag = LoopStopwatch::new("adapter-event");
    lag.observe(Duration::from_millis(400));
    assert_eq!(lag.p99_upper_ms(), None);
    let summary = lag.drain_summary().expect("non-empty window");
    assert!(summary.contains("p99_gt_ms=250"));
}

#[tokio::test(start_paused = true)]
async fn blackholed_clock_refresh_does_not_block_loop_ticks() {
    let now = Instant::now();
    let supervisor = ClockSupervisor::new(
        paper_mvp::ClockConfig {
            ntp_hosts: ["a".into(), "b".into(), "c".into()],
            source_timeout_ms: 2_000,
            refresh_interval_ms: 100,
            healthy_ttl_ms: 180_000,
            min_consensus_sources: 2,
            max_offset_disagreement_ms: 50,
            max_round_trip_ms: 500,
            max_uncertainty_ms: 100,
            max_anchor_drift_ms: 100,
            max_oscillator_drift_ppm: 100,
            future_tolerance_ms: 10,
        },
        crate::paper_clock::RunClockAnchor::new(0, 0, now),
        crate::paper_clock::ClockConsensus {
            local_minus_utc_ns: 0,
            uncertainty_ns: 0,
            source_count: 3,
            max_round_trip_ns: 0,
            observed_at: now,
        },
    );
    let refresh_calls = Arc::new(AtomicUsize::new(0));
    let calls = Arc::clone(&refresh_calls);
    let mut worker =
        spawn_clock_refresh_worker_with(supervisor, Duration::from_millis(100), move |clock| {
            let calls = Arc::clone(&calls);
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_secs(2)).await;
                (clock, None)
            }
        });
    let mut heartbeat = tokio::time::interval_at(
        tokio::time::Instant::now() + Duration::from_millis(100),
        Duration::from_millis(100),
    );
    heartbeat.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut observed_ticks = 0;

    for _ in 0..15 {
        match next_clock_refresh_loop_event(&mut heartbeat, &mut worker).await {
            ClockRefreshLoopEvent::Tick => observed_ticks += 1,
            ClockRefreshLoopEvent::Refresh(Some(_)) => {
                panic!("a blackholed refresh must not publish an update")
            }
            ClockRefreshLoopEvent::Refresh(None) => {
                panic!("the clock refresh worker must remain alive")
            }
        }
        tokio::task::yield_now().await;
    }

    assert_eq!(observed_ticks, 15, "the heartbeat must keep polling");
    assert_eq!(
        refresh_calls.load(Ordering::SeqCst),
        1,
        "refresh is single-flight"
    );
    assert!(
        worker.try_recv().is_none(),
        "blackholed refresh has no update"
    );

    let shutdown = tokio::time::timeout(Duration::from_millis(10), worker.shutdown())
        .await
        .expect("shutdown must cancel the in-flight refresh promptly");
    assert!(shutdown.updates.is_empty());
    assert!(shutdown.join_error.is_none());
}

#[tokio::test(start_paused = true)]
async fn queued_clock_refresh_update_blocks_next_refresh_until_consumed() {
    let now = Instant::now();
    let supervisor = ClockSupervisor::new(
        paper_mvp::ClockConfig {
            ntp_hosts: ["a".into(), "b".into(), "c".into()],
            source_timeout_ms: 2_000,
            refresh_interval_ms: 100,
            healthy_ttl_ms: 180_000,
            min_consensus_sources: 2,
            max_offset_disagreement_ms: 50,
            max_round_trip_ms: 500,
            max_uncertainty_ms: 100,
            max_anchor_drift_ms: 100,
            max_oscillator_drift_ppm: 100,
            future_tolerance_ms: 10,
        },
        crate::paper_clock::RunClockAnchor::new(0, 0, now),
        crate::paper_clock::ClockConsensus {
            local_minus_utc_ns: 0,
            uncertainty_ns: 0,
            source_count: 3,
            max_round_trip_ns: 0,
            observed_at: now,
        },
    );
    let refresh_calls = Arc::new(AtomicUsize::new(0));
    let calls = Arc::clone(&refresh_calls);
    let mut worker =
        spawn_clock_refresh_worker_with(supervisor, Duration::from_millis(100), move |clock| {
            let calls = Arc::clone(&calls);
            async move {
                let call = calls.fetch_add(1, Ordering::SeqCst) + 1;
                (clock, Some(format!("refresh-{call}")))
            }
        });

    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_millis(100)).await;
    tokio::task::yield_now().await;
    assert_eq!(
        refresh_calls.load(Ordering::SeqCst),
        1,
        "the first refresh must publish one queued update"
    );

    tokio::time::advance(Duration::from_millis(300)).await;
    tokio::task::yield_now().await;
    assert_eq!(
        refresh_calls.load(Ordering::SeqCst),
        1,
        "the worker must not advance hidden clock state while its previous update is queued"
    );

    worker
        .try_recv()
        .expect("the first completed refresh must occupy the update queue");
    tokio::task::yield_now().await;
    assert_eq!(
        refresh_calls.load(Ordering::SeqCst),
        2,
        "consuming the first update must release exactly one next refresh"
    );

    let shutdown = worker.shutdown().await;
    assert_eq!(
        shutdown.updates.len(),
        1,
        "shutdown must drain the second completed refresh"
    );
    assert!(shutdown.join_error.is_none());
}

fn ingress_test_book(role: PaperBookRole) -> PaperBookEvent {
    PaperBookEvent {
        key: paper_mvp::BookKey::new(Venue::HyperliquidXyz, Ticker::Nvda),
        role,
        generation: 7,
        cursor: 11,
        source_cursor: venue_api::SequenceCursor::Single { current: 11 },
        snapshot: true,
        bids: vec![paper_mvp::Level::new(Decimal::from(100), Decimal::ONE)],
        asks: vec![paper_mvp::Level::new(Decimal::from(101), Decimal::ONE)],
        source_event_time_ns: None,
        canonical_identity: vec![1, 2, 3],
    }
}

fn ingress_test_transport(index: usize) -> TransportObservation {
    TransportObservation {
        venue_code: adapter_hyperliquid::VENUE_CODE.into(),
        instrument: Some("xyz:NVDA".into()),
        connection_id: format!("ingress-{index}"),
        role: ConnectionRole::Primary,
        generation: 7,
        kind: TransportEventKind::DataFrameReceived,
        source_event_time_ns: None,
        cursor: Some(venue_api::SequenceCursor::Single {
            current: u64::try_from(index).unwrap(),
        }),
        receive: None,
        parse_done_monotonic_ns: None,
        raw_len: Some(32),
        raw_blake3: None,
        detail_code: Some(format!("frame-{index}")),
    }
}

#[tokio::test]
async fn ingress_split_lanes_merge_600_transport_and_critical_events_contiguously() {
    let clock = IngressClock::new(Instant::now());
    let (senders, mut receivers, health) = ingress_lanes(clock);
    for index in 0..600 {
        senders
            .transport
            .try_send(ingress_test_transport(index))
            .unwrap();
    }

    let primary = senders
        .critical
        .send(CriticalIngress::Book(ingress_test_book(
            PaperBookRole::Primary,
        )));
    let shadow = senders
        .critical
        .send(CriticalIngress::Book(ingress_test_book(
            PaperBookRole::Shadow,
        )));
    let rebuild = senders.critical.send(CriticalIngress::Rebuild {
        key: paper_mvp::BookKey::new(Venue::HyperliquidXyz, Ticker::Nvda),
        generation: 8,
    });
    let tick = senders.critical.send(CriticalIngress::Tick);
    tokio::try_join!(primary, shadow, rebuild, tick).unwrap();

    let before = health.snapshot(senders.clock.now());
    assert_eq!(before.transport.current_items, 600);
    assert_eq!(before.transport.high_water_items, 600);
    assert_eq!(before.critical.current_items, 4);
    assert_eq!(before.critical.high_water_items, 4);
    assert_eq!(before.transport.by_event_kind["DataFrameReceived"], 600);
    assert_eq!(
        before.transport.by_venue[adapter_hyperliquid::VENUE_CODE],
        600
    );
    assert_eq!(before.critical.by_event_kind["book"], 2);
    assert_eq!(before.critical.by_event_kind["rebuild"], 1);
    assert_eq!(before.critical.by_event_kind["tick"], 1);

    let mut coordinator = IngressCoordinator::new();
    for _ in 0..4 {
        let envelope = receivers.critical.recv().await.unwrap();
        assert!(
            coordinator.push_critical(envelope).unwrap().is_empty(),
            "later critical sequences must wait for earlier transport sequences"
        );
    }
    let batch = receivers.transport.recv_batch().await.unwrap();
    assert_eq!(batch.len(), 600);
    let ordered = coordinator.push_transport_batch(batch).unwrap();
    assert_eq!(ordered.len(), 604);
    assert_eq!(
        ordered
            .iter()
            .map(|event| event.stamp.ingress_sequence)
            .collect::<Vec<_>>(),
        (1..=604).collect::<Vec<_>>()
    );
    assert!(ordered
        .windows(2)
        .all(|pair| { pair[0].stamp.admission_time <= pair[1].stamp.admission_time }));
    assert_eq!(
        ordered
            .iter()
            .filter(|event| matches!(
                event.payload,
                IngressPayload::Critical(CriticalIngress::Book(_))
            ))
            .count(),
        2,
        "a transport burst beyond the former 512 cap must not block book delivery"
    );
    assert!(matches!(
        ordered.last().map(|event| &event.payload),
        Some(IngressPayload::Critical(CriticalIngress::Tick))
    ));
    assert!(health.fatal_diagnostic().is_none());

    let after = health.snapshot(senders.clock.now());
    assert_eq!(after.transport.current_items, 0);
    assert_eq!(after.transport.drained_total, 600);
    assert_eq!(after.transport.last_batch_size, 600);
    assert_eq!(after.transport.max_batch_size, 600);
    assert_eq!(after.critical.current_items, 0);
    assert_eq!(after.critical.drained_total, 4);
}

#[tokio::test]
async fn coordinator_barrier_timeout_preempts_a_600ms_writer_stall() {
    let output = tempfile::tempdir().unwrap();
    let config = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
    let runtime = PaperMvpRuntime::start_with_test_writer_delay(
        &config,
        output.path(),
        Duration::from_secs(60),
        Duration::from_millis(600),
    )
    .unwrap();
    let run_id = runtime.run_id.clone();
    let worker = super::coordinator_worker::PaperCoordinatorWorker::spawn_with_test_limits(
        runtime,
        paper_mvp::LEDGER_WRITER_CAPACITY,
        Duration::from_millis(100),
    )
    .unwrap();
    let mutation = worker
        .enqueue_test_ledger_mutation(HealthRollupRecord {
            rollup_id: format!("{run_id}:barrier-timeout"),
            run_id,
            at_ms: 1,
            payload_json: "{}".into(),
        })
        .await
        .unwrap();

    let started = Instant::now();
    let error = worker.barrier().await.unwrap_err().to_string();
    assert!(started.elapsed() < Duration::from_millis(300));
    assert!(error.contains("barrier reply timed out"), "{error}");
    assert!(error.contains("capacity=4096"), "{error}");
    mutation.await.unwrap().unwrap();
    let state = worker.into_state().await.unwrap();
    assert!(state.runtime.acceptance_report().interruptions > 0);
    state.runtime.execution.ledger().shutdown().unwrap();
}

#[tokio::test]
async fn coordinator_queue_saturation_is_capacity_diagnostic_and_fatal() {
    let output = tempfile::tempdir().unwrap();
    let config = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
    let runtime = PaperMvpRuntime::start_with_test_writer_delay(
        &config,
        output.path(),
        Duration::from_secs(60),
        Duration::from_millis(600),
    )
    .unwrap();
    let run_id = runtime.run_id.clone();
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
    let worker = super::coordinator_worker::PaperCoordinatorWorker::spawn_with_test_limits(
        runtime,
        1,
        Duration::from_secs(2),
    )
    .unwrap();
    let mutation = worker
        .enqueue_test_ledger_mutation(HealthRollupRecord {
            rollup_id: format!("{run_id}:queue-saturation"),
            run_id,
            at_ms: 1,
            payload_json: "{}".into(),
        })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(25)).await;
    worker
        .submit_ingress(Vec::new(), clock.clone())
        .await
        .unwrap();
    let error = worker
        .submit_ingress(Vec::new(), clock)
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("coordinator queue full"), "{error}");
    assert!(error.contains("capacity=1"), "{error}");
    assert!(error.contains("depth=1"), "{error}");
    let health = worker.health();
    assert_eq!(health.capacity, 1);
    assert_eq!(health.rejected_total, 1);
    assert!(health
        .failure_reason
        .as_deref()
        .unwrap()
        .contains("queue full"));

    mutation.await.unwrap().unwrap();
    let state = worker.into_state().await.unwrap();
    assert!(state.runtime.acceptance_report().interruptions > 0);
    state.runtime.execution.ledger().shutdown().unwrap();
}

#[tokio::test]
async fn writer_stall_keeps_5000_transport_and_book_producers_lossless() {
    let output = tempfile::tempdir().unwrap();
    let config = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
    let runtime = PaperMvpRuntime::start_with_test_writer_delay(
        &config,
        output.path(),
        Duration::from_secs(60),
        Duration::from_millis(600),
    )
    .unwrap();
    let run_id = runtime.run_id.clone();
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
    let mut ack_rx = worker
        .enqueue_test_ledger_mutation(HealthRollupRecord {
            rollup_id: format!("{run_id}:writer-stall"),
            run_id,
            at_ms: 1,
            payload_json: "{}".into(),
        })
        .await
        .unwrap();

    let (senders, mut receivers, health) = ingress_lanes(IngressClock::new(Instant::now()));
    for index in 0..5_000 {
        senders
            .transport
            .try_send(ingress_test_transport(index))
            .unwrap();
    }
    senders
        .critical
        .send(CriticalIngress::Book(ingress_test_book(
            PaperBookRole::Primary,
        )))
        .await
        .unwrap();
    senders
        .critical
        .send(CriticalIngress::Stop(StopRequest::new("writer-stall")))
        .await
        .unwrap();

    assert!(
        ack_rx.try_recv().is_err(),
        "the durability boundary is still stalled"
    );
    let queued = health.snapshot(senders.clock.now());
    assert_eq!(queued.transport.enqueued_total, 5_000);
    assert_eq!(queued.transport.high_water_items, 5_000);
    assert_eq!(queued.transport.rejected_total, 0);
    assert_eq!(queued.critical.enqueued_total, 2);

    let mut coordinator = IngressCoordinator::new();
    for _ in 0..2 {
        let event = receivers.critical.recv().await.unwrap();
        assert!(coordinator.push_critical(event).unwrap().is_empty());
    }
    let mut delivered_sequences = Vec::new();
    while delivered_sequences.len() < 5_002 {
        let batch = receivers.transport.recv_batch().await.unwrap();
        let ready = coordinator.push_transport_batch(batch).unwrap();
        delivered_sequences.extend(ready.iter().map(|event| event.stamp.ingress_sequence));
        worker.submit_ingress(ready, clock.clone()).await.unwrap();
    }
    assert_eq!(delivered_sequences, (1..=5_002).collect::<Vec<_>>());
    coordinator.finish_through(5_002).unwrap();
    tokio::time::timeout(Duration::from_secs(2), ack_rx)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let barrier = worker.barrier().await.unwrap();
    assert!(barrier.watermark.is_some());
    assert!(barrier.data_watermark.is_some());
    let stop_plan = worker
        .plan_stop(barrier.watermark.expect("stop ingress watermark"))
        .await
        .unwrap();
    assert!(!stop_plan.requires_stop_grace);
    worker.finalize_stop(stop_plan, barrier).await.unwrap();
    let state = worker.into_state().await.unwrap();
    let key = paper_mvp::BookKey::new(Venue::HyperliquidXyz, Ticker::Nvda);
    let book = state
        .runtime
        .service
        .book_state(&key)
        .expect("the production coordinator path must publish the final primary book");
    assert_eq!(book.generation(), Some(7));
    assert_eq!(
        book.bids().first().map(|level| level.price),
        Some(Decimal::from(100))
    );
    assert!(state
        .runtime
        .service
        .sequencer()
        .next_economic_time()
        .is_none());
    let drained = health.snapshot(senders.clock.now());
    assert_eq!(drained.transport.current_items, 0);
    assert_eq!(drained.transport.drained_total, 5_000);
    assert_eq!(drained.critical.current_items, 0);
    assert_eq!(drained.critical.drained_total, 2);
    state.runtime.execution.ledger().shutdown().unwrap();
}

#[tokio::test(start_paused = true)]
async fn ingress_book_economic_time_is_producer_admission_not_delayed_dequeue() {
    let output = tempfile::tempdir().unwrap();
    let config = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
    let runtime = PaperMvpRuntime::start(&config, output.path()).unwrap();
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
    let producer_admission = MonotonicNs(100);
    tokio::time::advance(Duration::from_millis(700)).await;

    let ingress = confirmed_primary_book_ingress(
        &runtime,
        &ingress_test_book(PaperBookRole::Primary),
        &clock,
        producer_admission,
    );

    assert_eq!(ingress.economic_time, producer_admission);
}

#[test]
fn ingress_clock_atomically_assigns_time_and_contiguous_sequence() {
    assert_eq!(CRITICAL_INGRESS_CAPACITY, 4_096);
    assert_eq!(TRANSPORT_INGRESS_CAPACITY, 65_536);
    assert_eq!(TRANSPORT_INGRESS_BYTES, 64 * 1024 * 1024);
    assert_eq!(TRANSPORT_BATCH_MAX, 1_024);

    let clock = Arc::new(IngressClock::new(Instant::now()));
    let barrier = Arc::new(std::sync::Barrier::new(8));
    let stamps = Arc::new(std::sync::Mutex::new(Vec::new()));
    let workers: Vec<_> = (0..8)
        .map(|_| {
            let clock = Arc::clone(&clock);
            let barrier = Arc::clone(&barrier);
            let stamps = Arc::clone(&stamps);
            std::thread::spawn(move || {
                barrier.wait();
                for _ in 0..128 {
                    stamps.lock().unwrap().push(clock.stamp());
                }
            })
        })
        .collect();
    for worker in workers {
        worker.join().unwrap();
    }
    let mut stamps = Arc::into_inner(stamps).unwrap().into_inner().unwrap();
    stamps.sort_by_key(|stamp| stamp.ingress_sequence);
    assert_eq!(stamps.len(), 1_024);
    assert_eq!(
        stamps
            .iter()
            .map(|stamp| stamp.ingress_sequence)
            .collect::<Vec<_>>(),
        (1..=1_024).collect::<Vec<_>>()
    );
    assert!(
        stamps
            .windows(2)
            .all(|pair| pair[0].admission_time <= pair[1].admission_time),
        "time and sequence must come from the same mutex-protected state"
    );
}

#[tokio::test]
async fn ingress_transport_drainer_keeps_fifo_batches_at_1024() {
    let (senders, receivers, _health) = ingress_lanes(IngressClock::new(Instant::now()));
    for index in 0..1_100 {
        senders
            .transport
            .try_send(ingress_test_transport(index))
            .unwrap();
    }
    let (mut batches, task) = spawn_transport_batch_drainer(receivers.transport);
    let first = batches.recv_batch().await.unwrap();
    let second = batches.recv_batch().await.unwrap();
    assert_eq!(first.len(), TRANSPORT_BATCH_MAX);
    assert_eq!(second.len(), 1_100 - TRANSPORT_BATCH_MAX);
    let actual: Vec<_> = first
        .into_iter()
        .chain(second)
        .map(|envelope| envelope.payload.connection_id)
        .collect();
    let expected: Vec<_> = (0..1_100).map(|index| format!("ingress-{index}")).collect();
    assert_eq!(
        actual, expected,
        "the drainer must not sort transport input"
    );
    task.abort();
}

#[tokio::test]
async fn ingress_transport_drainer_retains_budget_until_coordinator_receive() {
    let (senders, receivers, health) = ingress_lanes(IngressClock::new(Instant::now()));
    let mut expected_bytes = 0;
    for index in 0..(TRANSPORT_BATCH_MAX * 2) {
        let observation = ingress_test_transport(index);
        expected_bytes += observation.retained_bytes();
        senders.transport.try_send(observation).unwrap();
    }
    let (mut batches, task) = spawn_transport_batch_drainer(receivers.transport);
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;

    let buffered = health.snapshot(senders.clock.now());
    assert_eq!(buffered.transport.current_items, TRANSPORT_BATCH_MAX * 2);
    assert_eq!(buffered.transport.current_bytes, expected_bytes);
    assert_eq!(buffered.transport.drained_total, 0);

    assert_eq!(
        batches.recv_batch().await.unwrap().len(),
        TRANSPORT_BATCH_MAX
    );
    let after_first = health.snapshot(senders.clock.now());
    assert_eq!(after_first.transport.current_items, TRANSPORT_BATCH_MAX);
    assert_eq!(
        after_first.transport.drained_total,
        TRANSPORT_BATCH_MAX as u64
    );
    assert_eq!(
        batches.recv_batch().await.unwrap().len(),
        TRANSPORT_BATCH_MAX
    );
    let after_second = health.snapshot(senders.clock.now());
    assert_eq!(after_second.transport.current_items, 0);
    assert_eq!(
        after_second.transport.drained_total,
        (TRANSPORT_BATCH_MAX * 2) as u64
    );
    task.abort();
}
