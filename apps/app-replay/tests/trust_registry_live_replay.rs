//! Durable ingress and raw-log replay must produce identical exact-feed trust.

use std::sync::{Arc, Mutex};

use app_monitor::derived_worker::DerivedWorker;
use app_replay::replay_record;
use core_domain::IngestSeq;
use market_data::{
    encode_semantic_decision, evidence_hash, AssignedMeta, ClockQuality, IngressCoordinator,
    RawInput, RequiredFeedTrustRegistry, SemanticTrustDecision, SemanticTrustDecisionKind,
    SEMANTIC_TRUST_SCHEMA, SEMANTIC_TRUST_STREAM,
};
use storage::RawEventLog;
use venue_api::ConnectionRole;

#[derive(Clone, Debug, PartialEq, Eq)]
struct TrustView {
    registry: RequiredFeedTrustRegistry,
    ready_count: (usize, usize),
    all_required: bool,
    nvda_leg: bool,
    tsla_leg: bool,
}

fn view(worker: &DerivedWorker) -> TrustView {
    let registry = worker.trust_registry().clone();
    TrustView {
        ready_count: registry.required_ready_count(),
        all_required: registry.all_required_strict_usable(),
        nvda_leg: registry.leg_strict_usable("grvt", "NVDA"),
        tsla_leg: registry.leg_strict_usable("grvt", "TSLA"),
        registry,
    }
}

fn decision(
    kind: SemanticTrustDecisionKind,
    instrument: &str,
    role: ConnectionRole,
    generation: u64,
    peer_generation: Option<u64>,
) -> SemanticTrustDecision {
    SemanticTrustDecision {
        kind,
        venue: if matches!(
            kind,
            SemanticTrustDecisionKind::AuditBackpressureCleared
                | SemanticTrustDecisionKind::ClockQualityChanged
        ) {
            "monitor".into()
        } else {
            "grvt".into()
        },
        instrument: instrument.into(),
        role,
        generation,
        peer_generation,
        clock_quality: (kind == SemanticTrustDecisionKind::ClockQualityChanged)
            .then_some(ClockQuality::Valid),
        evidence_hash: evidence_hash(
            format!(
                "{}:{instrument}:{role:?}:{generation}:{peer_generation:?}",
                kind.as_str()
            )
            .as_bytes(),
        ),
    }
}

fn lifecycle(
    instrument: &str,
    role: ConnectionRole,
    generation: u64,
) -> Vec<SemanticTrustDecision> {
    [
        SemanticTrustDecisionKind::ConnectionRestored,
        SemanticTrustDecisionKind::SubscriptionAccepted,
        SemanticTrustDecisionKind::FirstSnapshotAccepted,
        SemanticTrustDecisionKind::FeedBecameFresh,
    ]
    .into_iter()
    .map(|kind| decision(kind, instrument, role, generation, None))
    .collect()
}

fn sequence() -> Vec<SemanticTrustDecision> {
    let mut out = vec![
        decision(
            SemanticTrustDecisionKind::AuditBackpressureCleared,
            "",
            ConnectionRole::Primary,
            0,
            None,
        ),
        decision(
            SemanticTrustDecisionKind::ClockQualityChanged,
            "",
            ConnectionRole::Primary,
            0,
            None,
        ),
        decision(
            SemanticTrustDecisionKind::DiscoverySucceeded,
            "",
            ConnectionRole::Primary,
            0,
            None,
        ),
    ];
    out.extend(lifecycle("NVDA", ConnectionRole::Primary, 1));
    out.extend(lifecycle("NVDA", ConnectionRole::Shadow, 1));
    out.push(decision(
        SemanticTrustDecisionKind::ShadowMatched,
        "NVDA",
        ConnectionRole::Shadow,
        1,
        Some(1),
    ));
    out.extend(lifecycle("NVDA", ConnectionRole::Primary, 2));
    out.extend(lifecycle("NVDA", ConnectionRole::Shadow, 2));
    out.push(decision(
        SemanticTrustDecisionKind::ShadowMatched,
        "NVDA",
        ConnectionRole::Shadow,
        2,
        Some(2),
    ));
    out
}

fn block_on<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(future)
}

#[test]
fn durable_live_and_raw_replay_have_identical_generation_safe_registry() {
    let tmp = tempfile::tempdir().unwrap();
    let live_db = tmp.path().join("live-derived.db");
    let live_worker = Arc::new(Mutex::new(DerivedWorker::new_fixture(
        opportunity_engine::DerivedEventSequencer::open(&live_db).unwrap(),
        "legacy-replay-run",
        "legacy-fee-unset",
        [0x11; 32],
        [0x22; 32],
    )));
    let live_trace = Arc::new(Mutex::new(Vec::new()));
    let subscriber_worker = Arc::clone(&live_worker);
    let subscriber_trace = Arc::clone(&live_trace);
    let ingress = IngressCoordinator::open(tmp.path())
        .unwrap()
        .with_subscriber(move |meta: AssignedMeta, payload: &[u8]| {
            let mut worker = subscriber_worker.lock().unwrap();
            worker.on_assigned(meta, payload).unwrap();
            subscriber_trace.lock().unwrap().push(view(&worker));
        });

    for item in sequence() {
        let wire = encode_semantic_decision(&item);
        block_on(ingress.ingest(RawInput {
            schema_version: SEMANTIC_TRUST_SCHEMA,
            payload: wire,
            source: market_data::EventSourceMeta {
                venue: item.venue.clone(),
                instrument: item.instrument.clone(),
                stream: SEMANTIC_TRUST_STREAM.into(),
                adapter_schema_version: SEMANTIC_TRUST_SCHEMA,
                generation: Some(item.generation),
                raw_blake3: Some(item.evidence_hash),
                ..Default::default()
            },
        }))
        .unwrap();
    }
    drop(ingress);

    let live_final = view(&live_worker.lock().unwrap());
    assert_eq!(live_final.ready_count, (2, 36));
    assert!(!live_final.all_required);
    assert!(live_final.nvda_leg);
    assert!(!live_final.tsla_leg);

    let replay_db = tmp.path().join("replay-derived.db");
    let mut replay_worker = DerivedWorker::new_fixture(
        opportunity_engine::DerivedEventSequencer::open(&replay_db).unwrap(),
        "legacy-replay-run",
        "legacy-fee-unset",
        [0x11; 32],
        [0x22; 32],
    );
    let reader = RawEventLog::open_reader(tmp.path()).unwrap();
    let mut replay_trace = Vec::new();
    for record in reader.scan_from(IngestSeq(1)) {
        let record = record.unwrap();
        replay_record(&mut replay_worker, &record, [0x11; 32], false).unwrap();
        replay_trace.push(view(&replay_worker));
    }

    assert_eq!(*live_trace.lock().unwrap(), replay_trace);
    assert_eq!(live_final, view(&replay_worker));
}
