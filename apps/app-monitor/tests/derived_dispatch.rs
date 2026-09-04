use std::sync::{Arc, Mutex};
use std::time::Duration;

use app_monitor::derived_dispatch::{
    complete_cleanup_with_fatal, ensure_empty_live_ingress, final_derived_stop_reason,
    race_with_fatal, DerivedDispatch, DerivedProgress, FatalRace, LIVE_DERIVED_QUEUE_CAPACITY,
};
use core_domain::IngestSeq;
use market_data::{
    ActivationCrashPoint, ActivationRawInput, AssignedMeta, IngressCoordinator, OutboxDispatcher,
    RawInput,
};
use storage::{
    ActivationOutboxInsert, CheckpointUpdate, CommitResult, DerivedBatchCommit, DerivedEventRow,
    DerivedStore, OutboxState,
};
fn progress(meta: AssignedMeta, roots: u64) -> DerivedProgress {
    DerivedProgress {
        committed_ingest_seq: meta.ingest_seq,
        roots_committed: roots,
        stages_committed: roots.saturating_mul(7),
        all_required_strict_usable: false,
    }
}
fn assigned_meta(seq: u64) -> AssignedMeta {
    AssignedMeta {
        ingest_seq: IngestSeq(seq),
        receive_wall_time_utc_ns: seq as i128,
        receive_monotonic_ns: seq as u128,
    }
}

fn seed_pending_outbox(store: &DerivedStore, request_id: Vec<u8>, payload: Vec<u8>, root: u64) {
    let payload_hash = core_domain::stable_payload_hash(&payload);
    let batch = DerivedBatchCommit {
        root_ingest_seq: root,
        stage_code: 70,
        events: vec![DerivedEventRow {
            derived_subseq: 0,
            event_type: "OutboxFixture".into(),
            stable_payload_hash: [1; 32],
            derived_schema_version: 1,
            payload: b"fixture".to_vec(),
        }],
        ordered_batch_hash: [2; 32],
        checkpoint: CheckpointUpdate {
            processor_id: format!("derived-dispatch-test-{root}"),
            last_committed_domain_order_root: root,
            last_committed_stage: 70,
            last_committed_subseq: 0,
            root_raw_segment_hash: [3; 32],
            structural_config_hash: [4; 32],
            derived_schema_version: 1,
        },
        activation_outbox: Some(ActivationOutboxInsert {
            activation_request_id: request_id,
            cost_model_payload: payload,
            cost_model_payload_hash: payload_hash,
            created_utc_ns: root as i64,
        }),
    };
    assert_eq!(store.commit_batch(batch).unwrap(), CommitResult::Applied);
}

fn attach_counting_dispatch(
    data: &std::path::Path,
    capacity: usize,
) -> (Arc<IngressCoordinator>, DerivedDispatch) {
    let mut roots = 0;
    let dispatch = DerivedDispatch::spawn(capacity, IngestSeq::ZERO, move |meta, _payload| {
        roots += 1;
        Ok(progress(meta, roots))
    })
    .unwrap();
    let subscriber = dispatch.subscriber();
    let ingress = Arc::new(IngressCoordinator::open(data).unwrap().with_subscriber(
        move |meta, payload| {
            let _ = subscriber.enqueue(meta, payload);
        },
    ));
    (ingress, dispatch)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_ingress_returns_before_slow_derived_processing_finishes() {
    let dir = tempfile::tempdir().unwrap();
    let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
    let (release_tx, release_rx) = std::sync::mpsc::sync_channel(1);
    let mut roots = 0;
    let mut dispatch = DerivedDispatch::spawn(4, IngestSeq::ZERO, move |meta, _payload| {
        entered_tx.send(()).unwrap();
        release_rx.recv().unwrap();
        roots += 1;
        Ok(progress(meta, roots))
    })
    .unwrap();
    let subscriber = dispatch.subscriber();
    let ingress = Arc::new(
        IngressCoordinator::open(dir.path())
            .unwrap()
            .with_subscriber(move |meta, payload| {
                let _ = subscriber.enqueue(meta, payload);
            }),
    );

    let ingest = tokio::spawn({
        let ingress = Arc::clone(&ingress);
        async move { ingress.ingest(RawInput::new(3, b"root-1".to_vec())).await }
    });
    tokio::task::spawn_blocking(move || entered_rx.recv().unwrap())
        .await
        .unwrap();

    let meta = tokio::time::timeout(Duration::from_millis(250), ingest)
        .await
        .expect("raw ingest must not wait for the blocked derived processor")
        .unwrap()
        .unwrap();
    assert_eq!(meta.ingest_seq, IngestSeq(1));
    assert_eq!(dispatch.committed_ingest_seq(), IngestSeq::ZERO);
    assert_eq!(
        ingress.last_valid_seq(),
        IngestSeq(1),
        "subscriber must run only after append_fsync assigns the durable sequence"
    );

    release_tx.send(()).unwrap();
    let report = dispatch.close_and_drain(meta.ingest_seq).await.unwrap();
    assert_eq!(report.committed_ingest_seq, meta.ingest_seq);
    assert_eq!(report.roots_committed, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bounded_queue_full_latches_fatal_instead_of_silent_drop() {
    let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
    let (release_tx, release_rx) = std::sync::mpsc::sync_channel(1);
    let mut dispatch = DerivedDispatch::spawn(1, IngestSeq::ZERO, move |meta, _payload| {
        entered_tx.send(()).ok();
        release_rx.recv().unwrap();
        Ok(progress(meta, meta.ingest_seq.0))
    })
    .unwrap();
    let subscriber = dispatch.subscriber();
    subscriber
        .enqueue(
            AssignedMeta {
                ingest_seq: IngestSeq(1),
                receive_wall_time_utc_ns: 1,
                receive_monotonic_ns: 1,
            },
            b"one",
        )
        .unwrap();
    tokio::task::spawn_blocking(move || entered_rx.recv().unwrap())
        .await
        .unwrap();
    subscriber
        .enqueue(
            AssignedMeta {
                ingest_seq: IngestSeq(2),
                receive_wall_time_utc_ns: 2,
                receive_monotonic_ns: 2,
            },
            b"two",
        )
        .unwrap();

    let error = subscriber
        .enqueue(
            AssignedMeta {
                ingest_seq: IngestSeq(3),
                receive_wall_time_utc_ns: 3,
                receive_monotonic_ns: 3,
            },
            b"three",
        )
        .unwrap_err();
    assert!(error.to_string().contains("full"));
    assert!(dispatch.fatal_diagnostic().unwrap().contains("full"));

    release_tx.send(()).unwrap();
    release_tx.send(()).unwrap();
    assert!(dispatch.close_and_drain(IngestSeq(3)).await.is_err());
    assert_eq!(dispatch.committed_ingest_seq(), IngestSeq(2));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn drain_is_strictly_ordered_and_requires_exact_committed_watermark() {
    let observed = Arc::new(Mutex::new(Vec::new()));
    let observed_worker = Arc::clone(&observed);
    let mut dispatch = DerivedDispatch::spawn(4, IngestSeq::ZERO, move |meta, _payload| {
        observed_worker.lock().unwrap().push(meta.ingest_seq.0);
        Ok(progress(meta, meta.ingest_seq.0))
    })
    .unwrap();
    let subscriber = dispatch.subscriber();
    for seq in 1..=3 {
        subscriber
            .enqueue(
                AssignedMeta {
                    ingest_seq: IngestSeq(seq),
                    receive_wall_time_utc_ns: seq as i128,
                    receive_monotonic_ns: seq as u128,
                },
                &[seq as u8],
            )
            .unwrap();
    }

    let report = dispatch.close_and_drain(IngestSeq(3)).await.unwrap();
    assert_eq!(&*observed.lock().unwrap(), &[1, 2, 3]);
    assert_eq!(report.committed_ingest_seq, IngestSeq(3));
    assert_eq!(report.roots_committed, 3);
    assert_eq!(report.stages_committed, 21);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_error_latches_fatal_and_does_not_advance_watermark() {
    let mut dispatch = DerivedDispatch::spawn(1, IngestSeq::ZERO, |_meta, _payload| {
        Err(anyhow::anyhow!("sqlite commit failed"))
    })
    .unwrap();
    dispatch
        .subscriber()
        .enqueue(
            AssignedMeta {
                ingest_seq: IngestSeq(1),
                receive_wall_time_utc_ns: 1,
                receive_monotonic_ns: 1,
            },
            b"root",
        )
        .unwrap();

    let error = dispatch.close_and_drain(IngestSeq(1)).await.unwrap_err();
    assert!(error.to_string().contains("sqlite commit failed"));
    assert_eq!(dispatch.committed_ingest_seq(), IngestSeq::ZERO);
    assert!(dispatch
        .fatal_diagnostic()
        .unwrap()
        .contains("sqlite commit failed"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_panic_is_latched_and_does_not_advance_watermark() {
    let mut dispatch = DerivedDispatch::spawn(1, IngestSeq::ZERO, |_meta, _payload| {
        panic!("derived worker panic fixture")
    })
    .unwrap();
    dispatch
        .subscriber()
        .enqueue(assigned_meta(1), b"root")
        .unwrap();

    let error = dispatch.close_and_drain(IngestSeq(1)).await.unwrap_err();
    assert!(error.to_string().contains("panic"));
    assert_eq!(dispatch.committed_ingest_seq(), IngestSeq::ZERO);
    assert!(dispatch.fatal_diagnostic().unwrap().contains("panic"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn processor_cannot_claim_the_wrong_committed_watermark() {
    let mut dispatch = DerivedDispatch::spawn(1, IngestSeq::ZERO, |meta, _payload| {
        let mut reported = progress(meta, 1);
        reported.committed_ingest_seq = IngestSeq(99);
        Ok(reported)
    })
    .unwrap();
    dispatch
        .subscriber()
        .enqueue(assigned_meta(1), b"root")
        .unwrap();

    let error = dispatch.close_and_drain(IngestSeq(1)).await.unwrap_err();
    assert!(error.to_string().contains("reported watermark"));
    assert_eq!(dispatch.committed_ingest_seq(), IngestSeq::ZERO);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn finalize_through_outbox_derives_activation_before_closing_sender() {
    let dir = tempfile::tempdir().unwrap();
    let derived = DerivedStore::open(&dir.path().join("derived.db")).unwrap();
    let request_id = b"activation-fixed-point".to_vec();
    seed_pending_outbox(&derived, request_id.clone(), b"cost-model".to_vec(), 100);
    let (ingress, mut dispatch) = attach_counting_dispatch(dir.path(), 8);
    let first = ingress
        .ingest(RawInput::new(3, b"pre-outbox-root".to_vec()))
        .await
        .unwrap();
    assert_eq!(first.ingest_seq, IngestSeq(1));

    let report = dispatch
        .finalize_through_outbox(&OutboxDispatcher::new(), &derived, &ingress)
        .await
        .unwrap();
    assert_eq!(ingress.last_valid_seq(), IngestSeq(2));
    assert_eq!(report.committed_ingest_seq, IngestSeq(2));
    assert_eq!(report.roots_committed, 2);
    assert_eq!(
        derived.get_outbox(&request_id).unwrap().unwrap().state,
        OutboxState::Delivered
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn outbox_error_is_fatal_and_finalization_still_closes_dispatch() {
    let dir = tempfile::tempdir().unwrap();
    let derived = DerivedStore::open(&dir.path().join("derived.db")).unwrap();
    let request_id = b"activation-determinism".to_vec();
    seed_pending_outbox(&derived, request_id.clone(), b"new-payload".to_vec(), 101);
    let (ingress, mut dispatch) = attach_counting_dispatch(dir.path(), 8);
    ingress
        .ingest_activation_with_crash(
            ActivationRawInput {
                request_id,
                schema_version: 3,
                payload: b"old-payload".to_vec(),
            },
            ActivationCrashPoint::None,
        )
        .await
        .unwrap();

    let error = dispatch
        .finalize_through_outbox(&OutboxDispatcher::new(), &derived, &ingress)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("outbox"));
    assert!(dispatch.fatal_diagnostic().is_some());
    assert_eq!(dispatch.progress().committed_ingest_seq, IngestSeq(1));
    assert!(dispatch
        .subscriber()
        .enqueue(assigned_meta(2), b"after-close")
        .is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fatal_signal_interrupts_long_heartbeat_future_within_250ms() {
    let mut dispatch = DerivedDispatch::spawn(1, IngestSeq::ZERO, |_meta, _payload| {
        Err(anyhow::anyhow!("processor failed"))
    })
    .unwrap();
    let mut fatal = dispatch.fatal_receiver();
    dispatch
        .subscriber()
        .enqueue(assigned_meta(1), b"root")
        .unwrap();

    let raced = tokio::time::timeout(
        Duration::from_millis(250),
        race_with_fatal(&mut fatal, tokio::time::sleep(Duration::from_secs(60))),
    )
    .await
    .expect("fatal must interrupt a long heartbeat await");
    assert!(matches!(raced, FatalRace::Fatal(ref d) if d.contains("processor failed")));
    assert!(dispatch.close_and_drain(IngestSeq(1)).await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_cleanup_observes_fatal_promptly_without_dropping_cleanup() {
    let mut dispatch = DerivedDispatch::spawn(1, IngestSeq::ZERO, |_meta, _payload| {
        Err(anyhow::anyhow!("shutdown processor failed"))
    })
    .unwrap();
    let fatal = dispatch.fatal_receiver();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let (noticed_tx, noticed_rx) = tokio::sync::oneshot::channel::<String>();
    let cleanup_finished = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let cleanup_finished_task = Arc::clone(&cleanup_finished);

    let cleanup = tokio::spawn(async move {
        complete_cleanup_with_fatal(
            fatal,
            async move {
                let _ = release_rx.await;
                cleanup_finished_task.store(true, std::sync::atomic::Ordering::SeqCst);
            },
            move |diagnostic| {
                let _ = noticed_tx.send(diagnostic);
            },
        )
        .await;
    });
    dispatch
        .subscriber()
        .enqueue(assigned_meta(1), b"root")
        .unwrap();

    let diagnostic = tokio::time::timeout(Duration::from_millis(250), noticed_rx)
        .await
        .expect("fatal must preempt the long shutdown await")
        .unwrap();
    assert!(diagnostic.contains("shutdown processor failed"));
    assert!(!cleanup.is_finished(), "safe cleanup must remain owned");
    assert!(!cleanup_finished.load(std::sync::atomic::Ordering::SeqCst));

    release_tx.send(()).unwrap();
    cleanup.await.unwrap();
    assert!(cleanup_finished.load(std::sync::atomic::Ordering::SeqCst));
    assert!(dispatch.close_and_drain(IngestSeq(1)).await.is_err());
}

#[test]
fn final_derived_failure_preserves_specific_outbox_stop_reason() {
    assert_eq!(
        final_derived_stop_reason("fatal-outbox"),
        "fatal-outbox",
        "generic derived failure normalization must not erase the concrete outbox class"
    );
    assert_eq!(
        final_derived_stop_reason("duration"),
        "fatal-derived-pipeline"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn progress_reads_are_consistent_snapshots() {
    let mut dispatch = DerivedDispatch::spawn(2_048, IngestSeq::ZERO, |meta, _payload| {
        std::thread::yield_now();
        Ok(progress(meta, meta.ingest_seq.0))
    })
    .unwrap();
    let subscriber = dispatch.subscriber();
    for seq in 1..=1_024 {
        subscriber.enqueue(assigned_meta(seq), &[0]).unwrap();
    }
    loop {
        let snapshot = dispatch.progress();
        assert_eq!(snapshot.stages_committed, snapshot.roots_committed * 7);
        assert_eq!(snapshot.committed_ingest_seq.0, snapshot.roots_committed);
        if snapshot.committed_ingest_seq == IngestSeq(1_024) {
            break;
        }
        tokio::task::yield_now().await;
    }
    dispatch.close_and_drain(IngestSeq(1_024)).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn out_of_order_and_closed_sender_fail_closed() {
    let mut out_of_order = DerivedDispatch::spawn(2, IngestSeq::ZERO, |meta, _payload| {
        Ok(progress(meta, meta.ingest_seq.0))
    })
    .unwrap();
    out_of_order
        .subscriber()
        .enqueue(assigned_meta(2), b"two")
        .unwrap();
    let error = out_of_order
        .close_and_drain(IngestSeq(2))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("out of order"));
    assert_eq!(
        out_of_order.progress().committed_ingest_seq,
        IngestSeq::ZERO
    );

    let mut closed = DerivedDispatch::spawn(1, IngestSeq::ZERO, |meta, _payload| {
        Ok(progress(meta, meta.ingest_seq.0))
    })
    .unwrap();
    let subscriber = closed.subscriber();
    closed.close_and_drain(IngestSeq::ZERO).await.unwrap();
    let error = subscriber.enqueue(assigned_meta(1), b"late").unwrap_err();
    assert!(error.to_string().contains("closed"));
    assert!(closed.fatal_diagnostic().unwrap().contains("closed"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_capacity_accepts_exact_bound_then_fails_next_enqueue() {
    let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
    let (release_tx, release_rx) = std::sync::mpsc::sync_channel(1);
    let mut first = true;
    let mut dispatch = DerivedDispatch::spawn(
        LIVE_DERIVED_QUEUE_CAPACITY,
        IngestSeq::ZERO,
        move |meta, _payload| {
            if first {
                first = false;
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
            }
            Ok(progress(meta, meta.ingest_seq.0))
        },
    )
    .unwrap();
    let subscriber = dispatch.subscriber();
    subscriber.enqueue(assigned_meta(1), b"in-flight").unwrap();
    tokio::task::spawn_blocking(move || entered_rx.recv().unwrap())
        .await
        .unwrap();
    for seq in 2..=(LIVE_DERIVED_QUEUE_CAPACITY as u64 + 1) {
        subscriber.enqueue(assigned_meta(seq), &[0]).unwrap();
    }
    let rejected = LIVE_DERIVED_QUEUE_CAPACITY as u64 + 2;
    assert!(subscriber
        .enqueue(assigned_meta(rejected), &[0])
        .unwrap_err()
        .to_string()
        .contains("full"));
    release_tx.send(()).unwrap();
    assert!(dispatch.close_and_drain(IngestSeq(rejected)).await.is_err());
    assert_eq!(
        dispatch.progress().committed_ingest_seq,
        IngestSeq(rejected - 1)
    );
}

#[test]
fn live_public_rejects_nonempty_raw_ingress() {
    ensure_empty_live_ingress(IngestSeq::ZERO).unwrap();
    assert!(ensure_empty_live_ingress(IngestSeq(1))
        .unwrap_err()
        .to_string()
        .contains("empty run data dir"));
}
