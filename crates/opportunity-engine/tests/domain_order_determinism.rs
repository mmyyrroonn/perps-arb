//! Domain-order determinism: pipeline semantic hash is independent of thread schedule.

use core_domain::events::StageCode;
use core_domain::ids::{CanonicalInstrumentId, PairId, VenueId};
use core_domain::{Direction, TargetBucketUsd};
use opportunity_engine::stages::{
    pipeline_domain_order_hash, BookStateFact, DerivedEventSequencer, DerivedPipeline,
    OpportunityScopeFact, RootPipelineInput, ScheduleNoise, ScopeDomainFacts, VenueHealthFact,
    STAGE_ORDER,
};
use opportunity_engine::{
    decode_stage_payload, NormalizationPayload, OpportunityPayload, ReportingPayload, RiskPayload,
    SimulationPayload, STAGE_PAYLOAD_SCHEMA_VERSION,
};
use opportunity_engine::{is_legacy_label_placeholder, BookStatePayload, VenueHealthPayload};
use storage::CommitResult;

fn scope(
    inst: &str,
    va: &str,
    vb: &str,
    dir: Direction,
    bucket: TargetBucketUsd,
    net_bps: i64,
) -> OpportunityScopeFact {
    let instrument = CanonicalInstrumentId::from_str(inst);
    let ticker = inst.rsplit(':').next().unwrap_or("TICK");
    OpportunityScopeFact {
        instrument,
        pair_id: PairId::new(instrument, VenueId::from_str(va), VenueId::from_str(vb)),
        direction: dir,
        target_bucket: bucket,
        facts: ScopeDomainFacts::synthetic(va, vb, ticker, net_bps),
    }
}

fn sample_root(root: u64) -> RootPipelineInput {
    let nvda = CanonicalInstrumentId::from_str("equity:US:NVDA");
    let aapl = CanonicalInstrumentId::from_str("equity:US:AAPL");

    let mut input = RootPipelineInput::new(root);
    input.root_raw_segment_hash = [0xAA; 32];
    input.structural_config_hash = [0xBB; 32];

    // Intentionally unsorted venue order — finalize must not depend on it.
    input.venues = vec![
        VenueHealthFact::with_adapter("lighter_standard", "Connected"),
        VenueHealthFact::with_adapter("extended_direct", "Degraded"),
        VenueHealthFact::with_adapter("hyperliquid_xyz", "Connected"),
        VenueHealthFact::with_adapter("grvt", "Connecting"),
    ];

    input.books = vec![
        BookStateFact::healthy(aapl, "grvt", 2, 9),
        BookStateFact::healthy(nvda, "hyperliquid_xyz", 1, 3),
        {
            let mut b = BookStateFact::healthy(nvda, "lighter_standard", 1, 4);
            b.health = "Stale".into();
            b
        },
        BookStateFact::healthy(aapl, "extended_direct", 5, 1),
    ];

    // Multiple instruments × directions × buckets so shuffle would change
    // subseq assignment if sort were skipped.
    input.scopes = vec![
        scope(
            "equity:US:NVDA",
            "hyperliquid_xyz",
            "lighter_standard",
            Direction::SellBBuyA,
            TargetBucketUsd::U50k,
            12,
        ),
        scope(
            "equity:US:AAPL",
            "grvt",
            "extended_direct",
            Direction::SellABuyB,
            TargetBucketUsd::U1k,
            3,
        ),
        scope(
            "equity:US:NVDA",
            "hyperliquid_xyz",
            "lighter_standard",
            Direction::SellABuyB,
            TargetBucketUsd::U1k,
            8,
        ),
        scope(
            "equity:US:NVDA",
            "hyperliquid_xyz",
            "lighter_standard",
            Direction::SellABuyB,
            TargetBucketUsd::U10k,
            5,
        ),
        scope(
            "equity:US:AAPL",
            "grvt",
            "extended_direct",
            Direction::SellBBuyA,
            TargetBucketUsd::U5k,
            1,
        ),
        scope(
            "equity:US:NVDA",
            "hyperliquid_xyz",
            "lighter_standard",
            Direction::SellBBuyA,
            TargetBucketUsd::U5k,
            9,
        ),
    ];

    input
}

#[test]
fn domain_order_independent_of_thread_schedule() {
    let pipeline = DerivedPipeline::new();
    let input = sample_root(100);

    // "Thread schedule" A: no shuffle of draft futures.
    let batches_a = pipeline.process_root(&input, ScheduleNoise::None);
    // "Thread schedule" B/C: different internal draft permutations.
    let batches_b = pipeline.process_root(&input, ScheduleNoise::Shuffle { seed: 0xDEAD_BEEF });
    let batches_c = pipeline.process_root(&input, ScheduleNoise::Shuffle { seed: 0xCAFE_BABE });

    assert_eq!(batches_a.len(), 7);
    assert_eq!(batches_b.len(), 7);
    assert_eq!(batches_c.len(), 7);

    // Stage codes fixed and complete.
    for batches in [&batches_a, &batches_b, &batches_c] {
        for (i, b) in batches.iter().enumerate() {
            assert_eq!(b.stage_code, STAGE_ORDER[i].as_u16());
            assert!(b.stage_complete);
            assert_eq!(b.root_ingest_seq, 100);
            // derived_subseq is dense 0..N-1
            for (j, e) in b.events.iter().enumerate() {
                assert_eq!(e.domain_order.derived_subseq, j as u32);
                assert_eq!(e.domain_order.stage_code, b.stage_code);
                assert_eq!(e.domain_order.root_ingest_seq, 100);
            }
        }
    }

    let hash_a = pipeline_domain_order_hash(&batches_a);
    let hash_b = pipeline_domain_order_hash(&batches_b);
    let hash_c = pipeline_domain_order_hash(&batches_c);

    assert_eq!(
        hash_a, hash_b,
        "semantic domain_order hash must ignore draft shuffle B"
    );
    assert_eq!(
        hash_a, hash_c,
        "semantic domain_order hash must ignore draft shuffle C"
    );

    // Per-stage ordered_batch_hash equality (stronger than pipeline aggregate).
    for i in 0..7 {
        assert_eq!(
            batches_a[i].ordered_batch_hash, batches_b[i].ordered_batch_hash,
            "stage {} ordered_batch_hash diverged under shuffle",
            batches_a[i].stage_code
        );
        assert_eq!(batches_a[i].events, batches_b[i].events);
        assert_eq!(batches_a[i].events, batches_c[i].events);
    }

    // Sanity: we actually produced multi-event stages so the test is meaningful.
    assert!(batches_a[0].events.len() >= 3, "venue health multi-event");
    assert!(batches_a[3].events.len() >= 4, "opportunity multi-event");
}

#[test]
fn sequencer_is_sole_commit_path_and_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("derived.db");
    let sequencer = DerivedEventSequencer::open(&path).unwrap();
    let pipeline = DerivedPipeline::new();
    let input = sample_root(200);

    let batches = pipeline
        .process_and_commit(&sequencer, &input, ScheduleNoise::Shuffle { seed: 99 })
        .unwrap();

    // All seven stages persisted.
    for stage in STAGE_ORDER {
        let m = sequencer
            .store()
            .get_batch_manifest(200, stage.as_u16())
            .unwrap()
            .expect("manifest present");
        assert!(m.stage_complete);
        assert_eq!(
            m.event_count as usize,
            batches
                .iter()
                .find(|b| b.stage_code == stage.as_u16())
                .unwrap()
                .events
                .len()
        );
        assert_eq!(
            m.ordered_batch_hash,
            batches
                .iter()
                .find(|b| b.stage_code == stage.as_u16())
                .unwrap()
                .ordered_batch_hash
        );
    }

    let cp = sequencer
        .store()
        .get_checkpoint("derived-sequencer")
        .unwrap()
        .unwrap();
    assert_eq!(cp.last_committed_domain_order_root, 200);
    assert_eq!(cp.last_committed_stage, StageCode::Reporting.as_u16());

    // Replay with a different schedule noise is still idempotent.
    let batches2 = pipeline.process_root(&input, ScheduleNoise::Shuffle { seed: 1_234_567 });
    let results = sequencer.commit_pipeline(&batches2).unwrap();
    assert!(results.iter().all(|r| *r == CommitResult::IdempotentNoOp));
    assert_eq!(
        pipeline_domain_order_hash(&batches),
        pipeline_domain_order_hash(&batches2)
    );
}

#[test]
fn stages_run_sequentially_not_concurrent_commit() {
    // M0 processes stage N fully before stage N+1 for the same root.
    let pipeline = DerivedPipeline::new();
    let batches = pipeline.process_root(&sample_root(1), ScheduleNoise::None);
    let mut prev = 0u16;
    for b in &batches {
        assert!(b.stage_code > prev);
        prev = b.stage_code;
        assert!(b.stage_complete);
    }
    assert_eq!(prev, 70);
}

#[test]
fn stage_payloads_are_structured_not_label_placeholders() {
    let pipeline = DerivedPipeline::new();
    let batches = pipeline.process_root(&sample_root(300), ScheduleNoise::None);

    for b in &batches {
        for e in &b.events {
            assert!(
                !is_legacy_label_placeholder(&e.payload),
                "stage {} event still uses label placeholder: {:?}",
                b.stage_code,
                String::from_utf8_lossy(&e.payload)
            );
        }
    }

    // Decode each stage type to prove versioned structure.
    let vh: VenueHealthPayload = decode_stage_payload(&batches[0].events[0].payload).unwrap();
    assert_eq!(vh.schema_version, STAGE_PAYLOAD_SCHEMA_VERSION);
    assert!(!vh.venue_code.is_empty());

    let book: BookStatePayload = decode_stage_payload(&batches[1].events[0].payload).unwrap();
    assert_eq!(book.schema_version, STAGE_PAYLOAD_SCHEMA_VERSION);
    assert!(!book.health.is_empty());

    let norm: NormalizationPayload = decode_stage_payload(&batches[2].events[0].payload).unwrap();
    assert_eq!(norm.schema_version, STAGE_PAYLOAD_SCHEMA_VERSION);
    assert!(!norm.sizing_status.is_empty());

    let opp: OpportunityPayload = decode_stage_payload(&batches[3].events[0].payload).unwrap();
    assert_eq!(opp.schema_version, STAGE_PAYLOAD_SCHEMA_VERSION);
    assert!(!opp.lifecycle_phase.is_empty());

    let sim: SimulationPayload = decode_stage_payload(&batches[4].events[0].payload).unwrap();
    assert_eq!(sim.schema_version, STAGE_PAYLOAD_SCHEMA_VERSION);
    assert!(!sim.sample_id_hex.is_empty());
    assert!(sim.outcome == "Completed" || sim.outcome == "Incomplete");

    let risk: RiskPayload = decode_stage_payload(&batches[5].events[0].payload).unwrap();
    assert_eq!(risk.schema_version, STAGE_PAYLOAD_SCHEMA_VERSION);
    assert!(risk.decision == "Allow" || risk.decision == "Reject");

    let rep: ReportingPayload = decode_stage_payload(&batches[6].events[0].payload).unwrap();
    assert_eq!(rep.schema_version, STAGE_PAYLOAD_SCHEMA_VERSION);
    assert!(!rep.risk_decision.is_empty());
}

#[test]
fn sequencer_rejects_late_stage_mismatch_without_writing_earlier_stages() {
    let dir = tempfile::tempdir().unwrap();
    let sequencer = DerivedEventSequencer::open(&dir.path().join("derived.db")).unwrap();
    let pipeline = DerivedPipeline::new();
    let input = sample_root(201);
    let batches = pipeline.process_root(&input, ScheduleNoise::None);

    let mut conflicting_reporting = batches[6].clone();
    conflicting_reporting.ordered_batch_hash = [0xEE; 32];
    assert_eq!(
        sequencer.commit(&conflicting_reporting).unwrap(),
        CommitResult::Applied
    );

    let error = sequencer.commit_pipeline(&batches).unwrap_err();
    assert!(error.to_string().contains("stage=70"));
    for stage in STAGE_ORDER[..6].iter().copied() {
        assert!(sequencer
            .store()
            .get_batch_manifest(201, stage.as_u16())
            .unwrap()
            .is_none());
    }
}

#[test]
fn derived_pipeline_process_and_commit_is_root_atomic() {
    let dir = tempfile::tempdir().unwrap();
    let sequencer = DerivedEventSequencer::open(&dir.path().join("derived.db")).unwrap();
    let pipeline = DerivedPipeline::new();
    let input = sample_root(202);
    let batches = pipeline.process_root(&input, ScheduleNoise::None);
    let mut conflicting_reporting = batches[6].clone();
    conflicting_reporting.ordered_batch_hash = [0xEF; 32];
    sequencer.commit(&conflicting_reporting).unwrap();

    let error = pipeline
        .process_and_commit(&sequencer, &input, ScheduleNoise::None)
        .unwrap_err();
    assert!(error.to_string().contains("stage=70"));
    for stage in STAGE_ORDER[..6].iter().copied() {
        assert!(sequencer
            .store()
            .get_batch_manifest(202, stage.as_u16())
            .unwrap()
            .is_none());
    }
}
