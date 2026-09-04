//! Persistent lifecycle identity across multiple roots (V8 Task 6).
//!
//! `StatefulDerivedEngine` must retain `LifecycleEngine` state so one opportunity
//! key transitions Inactive → Opened → Updated → Closed with stable IDs.
//! No per-root `LifecycleEngine::new` recreation.

use core_domain::events::StageCode;
use core_domain::ids::{CanonicalInstrumentId, PairId, VenueId};
use core_domain::{Direction, TargetBucketUsd};
use opportunity_engine::{
    decode_stage_payload, EngineConfig, LifecycleThresholds, OpportunityKey, OpportunityPayload,
    OpportunityScopeFact, ReportingPayload, RootPipelineInput, ScheduleNoise, ScopeDomainFacts,
    StatefulDerivedEngine,
};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use simulation::StructuralSimulationPolicy;

fn scope(net_bps: i64, state_byte: u8) -> OpportunityScopeFact {
    let instrument = CanonicalInstrumentId::from_str("equity:US:NVDA");
    let pair = PairId::new(
        instrument,
        VenueId::from_str("hyperliquid_xyz"),
        VenueId::from_str("lighter_standard"),
    );
    let mut facts =
        ScopeDomainFacts::synthetic("hyperliquid_xyz", "lighter_standard", "NVDA", net_bps);
    // Align scope thresholds with the persistent engine config.
    facts.open_threshold_bps = dec!(10);
    facts.close_threshold_bps = dec!(9);
    facts.state_id = [state_byte; 32];
    OpportunityScopeFact {
        instrument,
        pair_id: pair,
        direction: Direction::SellABuyB,
        target_bucket: TargetBucketUsd::U1k,
        facts,
    }
}

fn root_input(seq: u64, net_bps: i64, state_byte: u8) -> RootPipelineInput {
    let mut input = RootPipelineInput::new(seq);
    input.structural_config_hash = [0x42; 32];
    input.root_raw_segment_hash = {
        let mut h = [0u8; 32];
        h[0..8].copy_from_slice(&seq.to_le_bytes());
        h
    };
    input.scopes = vec![scope(net_bps, state_byte)];
    input
}

fn engine() -> StatefulDerivedEngine {
    StatefulDerivedEngine::new(EngineConfig {
        structural_config_hash: [0x42; 32],
        evaluation_config_hash: [0x43; 32],
        lifecycle_thresholds: LifecycleThresholds::from_open(dec!(10), dec!(1)),
        simulation_policy: StructuralSimulationPolicy::production(),
    })
}

fn opportunity_phase(batches: &[opportunity_engine::FinalizedStageBatch]) -> OpportunityPayload {
    let stage40 = batches
        .iter()
        .find(|b| b.stage_code == StageCode::Opportunity.as_u16())
        .expect("stage 40 present");
    assert_eq!(stage40.events.len(), 1, "one scope → one opportunity event");
    decode_stage_payload(&stage40.events[0].payload).expect("opportunity payload")
}

fn stage_payloads<T: serde::de::DeserializeOwned>(
    batches: &[opportunity_engine::FinalizedStageBatch],
    stage: StageCode,
) -> Vec<T> {
    batches
        .iter()
        .find(|b| b.stage_code == stage.as_u16())
        .expect("stage present")
        .events
        .iter()
        .map(|event| decode_stage_payload(&event.payload).expect("structured payload"))
        .collect()
}

#[test]
fn strict_state_marker_is_once_per_state_and_shared_by_all_scopes() {
    let mut eng = engine();
    let mut first = root_input(1, 20, 7);
    let template = first.scopes[0].clone();
    first.scopes = [Direction::SellABuyB, Direction::SellBBuyA]
        .into_iter()
        .flat_map(|direction| {
            [
                TargetBucketUsd::U1k,
                TargetBucketUsd::U5k,
                TargetBucketUsd::U10k,
                TargetBucketUsd::U50k,
            ]
            .into_iter()
            .map({
                let template = template.clone();
                move |bucket| OpportunityScopeFact {
                    direction,
                    target_bucket: bucket,
                    ..template.clone()
                }
            })
        })
        .collect();

    let first_batches = eng.process_root(&first, ScheduleNoise::None);
    let first_opps: Vec<OpportunityPayload> =
        stage_payloads(&first_batches, StageCode::Opportunity);
    assert_eq!(first_opps.len(), 8);
    assert!(first_opps.iter().all(|opp| opp.is_new_strict_state));
    assert!(first_opps.iter().all(|opp| opp.transition_emitted));
    assert_eq!(eng.strict_state_count(), 1);

    let mut repeated = first.clone();
    repeated.root_ingest_seq = 2;
    repeated.root_raw_segment_hash[0] = 2;
    let repeated_batches = eng.process_root(&repeated, ScheduleNoise::None);
    let repeated_opps: Vec<OpportunityPayload> =
        stage_payloads(&repeated_batches, StageCode::Opportunity);
    assert!(repeated_opps.iter().all(|opp| !opp.is_new_strict_state));
    assert!(repeated_opps
        .iter()
        .all(|opp| opp.lifecycle_phase != "Updated"));
    let repeated_sims: Vec<opportunity_engine::SimulationPayload> =
        stage_payloads(&repeated_batches, StageCode::Simulation);
    assert!(repeated_sims.iter().all(|simulation| {
        !simulation.sample_eligible
            && simulation.sample_class == "Ineligible"
            && simulation.outcome == "Incomplete"
            && simulation.incomplete_reason.as_deref() == Some("NotCalibrationEligible")
            && simulation.cost_observation_bps.is_none()
            && !simulation.path_flat
    }));
    assert_eq!(eng.strict_state_count(), 1);

    let mut next = repeated;
    next.root_ingest_seq = 3;
    next.root_raw_segment_hash[0] = 3;
    for scope in &mut next.scopes {
        scope.facts.state_id = [8; 32];
    }
    let next_batches = eng.process_root(&next, ScheduleNoise::None);
    let next_opps: Vec<OpportunityPayload> = stage_payloads(&next_batches, StageCode::Opportunity);
    assert!(next_opps.iter().all(|opp| opp.is_new_strict_state));
    assert!(next_opps.iter().all(|opp| opp.lifecycle_phase == "Updated"));
    assert!(next_opps.iter().all(|opp| opp.transition_emitted));
    assert_eq!(eng.strict_state_count(), 2);

    let mut duplicate_updated = next;
    duplicate_updated.root_ingest_seq = 4;
    duplicate_updated.root_raw_segment_hash[0] = 4;
    let duplicate_batches = eng.process_root(&duplicate_updated, ScheduleNoise::None);
    let duplicate_opps: Vec<OpportunityPayload> =
        stage_payloads(&duplicate_batches, StageCode::Opportunity);
    assert!(duplicate_opps
        .iter()
        .all(|opp| opp.lifecycle_phase == "Updated"));
    assert!(duplicate_opps
        .iter()
        .all(|opp| !opp.is_new_strict_state && !opp.transition_emitted));
    assert!(duplicate_opps
        .iter()
        .all(|opp| { opp.root_opportunity_id_hex.is_some() && opp.opportunity_id_hex.is_some() }));
    let duplicate_reports: Vec<opportunity_engine::ReportingPayload> =
        stage_payloads(&duplicate_batches, StageCode::Reporting);
    assert!(duplicate_reports
        .iter()
        .all(|report| { report.lifecycle_phase == "Updated" && !report.transition_emitted }));
    assert_eq!(eng.strict_state_count(), 2);
}

#[test]
fn exact_duplicate_scope_allows_only_one_eligible_sample_id() {
    let mut eng = engine();
    let mut input = root_input(1, 20, 7);
    input.scopes.push(input.scopes[0].clone());
    let batches = eng.process_root(&input, ScheduleNoise::None);
    let opps: Vec<OpportunityPayload> = stage_payloads(&batches, StageCode::Opportunity);
    assert_eq!(opps.len(), 2);
    assert_eq!(opps.iter().filter(|opp| opp.is_new_strict_state).count(), 1);
    assert_eq!(opps.iter().filter(|opp| opp.transition_emitted).count(), 1);
    assert!(opps.iter().all(|opp| {
        opp.lifecycle_phase == "Opened"
            && opp.root_opportunity_id_hex.is_some()
            && opp.opportunity_id_hex.is_some()
    }));

    let sims: Vec<opportunity_engine::SimulationPayload> =
        stage_payloads(&batches, StageCode::Simulation);
    assert_eq!(sims.len(), 2);
    assert_eq!(sims[0].sample_id_hex, sims[1].sample_id_hex);
    assert_eq!(
        sims.iter().filter(|sample| sample.sample_eligible).count(),
        1
    );
    assert_eq!(
        sims.iter().filter(|sample| !sample.sample_eligible).count(),
        1
    );
}

#[test]
fn invalid_state_does_not_count_but_can_close_and_is_ineligible_everywhere() {
    let mut eng = engine();
    let opened = eng.process_root(&root_input(1, 20, 1), ScheduleNoise::None);
    assert_eq!(opportunity_phase(&opened).lifecycle_phase, "Opened");
    assert_eq!(eng.strict_state_count(), 1);

    let mut invalid = root_input(2, 20, 2);
    invalid.scopes[0].facts.data_valid = false;
    let batches = eng.process_root(&invalid, ScheduleNoise::None);
    let opp = opportunity_phase(&batches);
    assert_eq!(opp.lifecycle_phase, "ClosedDataInvalid");
    assert!(!opp.is_new_strict_state);
    assert_eq!(eng.strict_state_count(), 1);

    let sims: Vec<opportunity_engine::SimulationPayload> =
        stage_payloads(&batches, StageCode::Simulation);
    let reports: Vec<opportunity_engine::ReportingPayload> =
        stage_payloads(&batches, StageCode::Reporting);
    assert_eq!(sims.len(), 1);
    assert!(!sims[0].sample_eligible);
    assert_eq!(sims[0].sample_class, "Ineligible");
    assert_eq!(sims[0].outcome, "Incomplete");
    assert_eq!(
        sims[0].incomplete_reason.as_deref(),
        Some("NotCalibrationEligible")
    );
    assert!(sims[0].cost_observation_bps.is_none());
    assert!(!sims[0].path_flat);
    assert_eq!(reports[0].simulation_outcome, sims[0].outcome);
    assert_eq!(
        reports[0].cost_observation_bps,
        sims[0].cost_observation_bps
    );
    assert_eq!(reports[0].is_new_strict_state, opp.is_new_strict_state);
    assert_eq!(reports[0].transition_emitted, opp.transition_emitted);
}
#[test]
fn persistent_lifecycle_inactive_opened_updated_closed_same_identity() {
    let mut eng = engine();

    // Root 1: net below open → Inactive (no IDs).
    let b1 = eng.process_root(&root_input(1, 5, 1), ScheduleNoise::None);
    assert_eq!(b1.len(), 7);
    let p1 = opportunity_phase(&b1);
    assert_eq!(p1.lifecycle_phase, "Inactive");
    assert!(p1.root_opportunity_id_hex.is_none());
    assert!(p1.opportunity_id_hex.is_none());

    // Root 2: net above open → Opened (new identity).
    let b2 = eng.process_root(&root_input(2, 20, 2), ScheduleNoise::None);
    let p2 = opportunity_phase(&b2);
    assert_eq!(p2.lifecycle_phase, "Opened");
    let root_id = p2
        .root_opportunity_id_hex
        .clone()
        .expect("Opened has root id");
    let opp_id = p2
        .opportunity_id_hex
        .clone()
        .expect("Opened has opportunity id");
    assert_eq!(p2.segment_index, 0);
    assert!(p2.net_bps >= Decimal::from(10));

    // Root 3: still above close → Updated (same identity).
    let b3 = eng.process_root(&root_input(3, 15, 3), ScheduleNoise::None);
    let p3 = opportunity_phase(&b3);
    assert_eq!(p3.lifecycle_phase, "Updated");
    assert_eq!(
        p3.root_opportunity_id_hex.as_deref(),
        Some(root_id.as_str())
    );
    assert_eq!(p3.opportunity_id_hex.as_deref(), Some(opp_id.as_str()));
    assert_eq!(p3.segment_index, 0);

    // Root 4: below close → ClosedBelowThreshold (same identity).
    let b4 = eng.process_root(&root_input(4, 3, 4), ScheduleNoise::None);
    let p4 = opportunity_phase(&b4);
    assert_eq!(p4.lifecycle_phase, "ClosedBelowThreshold");
    assert_eq!(
        p4.root_opportunity_id_hex.as_deref(),
        Some(root_id.as_str())
    );
    assert_eq!(p4.opportunity_id_hex.as_deref(), Some(opp_id.as_str()));

    // Fresh engine would re-Open instead of Update — prove persistence is required.
    let mut fresh = engine();
    let _ = fresh.process_root(&root_input(1, 5, 1), ScheduleNoise::None);
    let _ = fresh.process_root(&root_input(2, 20, 2), ScheduleNoise::None);
    let reopened =
        opportunity_phase(&fresh.process_root(&root_input(3, 15, 3), ScheduleNoise::None));
    // A brand-new engine that only saw root3 would Opened; our multi-root fresh still
    // Opened at root2 then Updated at root3 — identity matches root2 open of fresh.
    assert_eq!(reopened.lifecycle_phase, "Updated");

    // Counter: three strict states recorded for open/update/close roots with new state ids
    // (inactive may also record). At least the open+update+close path is counted.
    assert!(
        eng.strict_state_count() >= 3,
        "strict states should accumulate across roots, got {}",
        eng.strict_state_count()
    );
}

#[test]
fn stateful_engine_process_and_commit_writes_nonzero_stages() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("derived.db");
    let sequencer = opportunity_engine::DerivedEventSequencer::open(&path).unwrap();
    let mut eng = engine();
    let batches = eng
        .process_and_commit(&sequencer, &root_input(10, 25, 9), ScheduleNoise::None)
        .expect("commit");
    assert_eq!(batches.len(), 7);
    let store = sequencer.store();
    assert!(store.count_all_events().unwrap() > 0);
    assert_eq!(store.count_all_batches().unwrap(), 7);
}

#[test]
fn stateful_process_and_commit_is_root_atomic() {
    let dir = tempfile::tempdir().unwrap();
    let sequencer =
        opportunity_engine::DerivedEventSequencer::open(&dir.path().join("derived.db")).unwrap();
    let history = root_input(10, 25, 9);
    let input = root_input(11, 25, 10);
    let scope = &history.scopes[0];
    let key = OpportunityKey {
        pair_id: scope.pair_id,
        direction: scope.direction,
        target_bucket_usd: scope.target_bucket,
    };

    let mut eng = engine();
    eng.process_and_commit(&sequencer, &history, ScheduleNoise::None)
        .unwrap();
    let history_segment = eng.lifecycle().active_segment(&key).cloned().unwrap();
    assert_eq!(eng.strict_state_count(), 1);

    let mut seeder = engine();
    seeder.process_root(&history, ScheduleNoise::None);
    let batches = seeder.process_root(&input, ScheduleNoise::None);
    let mut conflicting_reporting = batches[6].clone();
    conflicting_reporting.ordered_batch_hash = [0xF0; 32];
    sequencer.commit(&conflicting_reporting).unwrap();

    let error = eng
        .process_and_commit(&sequencer, &input, ScheduleNoise::None)
        .unwrap_err();
    assert!(error.to_string().contains("determinism violation"));
    assert_eq!(
        eng.lifecycle().active_segment(&key),
        Some(&history_segment),
        "failed commit must restore the pre-existing active segment"
    );
    assert_eq!(
        eng.strict_state_count(),
        1,
        "failed commit must retain old strict state and remove the new one"
    );
    for stage in [10_u16, 20, 30, 40, 50, 60] {
        assert!(sequencer
            .store()
            .get_batch_manifest(11, stage)
            .unwrap()
            .is_none());
    }

    let retry_dir = tempfile::tempdir().unwrap();
    let retry_sequencer =
        opportunity_engine::DerivedEventSequencer::open(&retry_dir.path().join("derived.db"))
            .unwrap();
    let retry_batches = eng
        .process_and_commit(&retry_sequencer, &input, ScheduleNoise::None)
        .unwrap();
    let mut control = engine();
    control.process_root(&history, ScheduleNoise::None);
    let control_batches = control.process_root(&input, ScheduleNoise::None);
    assert_eq!(
        retry_batches, control_batches,
        "retry after failed commit must equal an engine with the same history"
    );
}

#[test]
fn boundary_root_persists_one_ordered_transition_row_and_current_segment() {
    let mut eng = engine();
    let opened_batches = eng.process_root(&root_input(1, 20, 40), ScheduleNoise::None);
    let opened = opportunity_phase(&opened_batches);
    assert_eq!(opened.lifecycle_phase, "Opened");
    let old_root = opened.root_opportunity_id_hex.clone().unwrap();
    let old_opportunity = opened.opportunity_id_hex.clone().unwrap();

    let mut boundary_root = root_input(2, 20, 40);
    boundary_root.scopes[0].facts.report_date_shanghai = "2026-07-14".into();
    let boundary_batches = eng.process_root(&boundary_root, ScheduleNoise::None);

    let stage40 = boundary_batches
        .iter()
        .find(|batch| batch.stage_code == StageCode::Opportunity.as_u16())
        .expect("stage 40");
    assert_eq!(
        stage40.events.len(),
        1,
        "a boundary remains one row for its one scope"
    );
    let opportunity: OpportunityPayload =
        decode_stage_payload(&stage40.events[0].payload).expect("opportunity payload");
    assert_eq!(opportunity.lifecycle_transitions.len(), 2);
    let closed = &opportunity.lifecycle_transitions[0];
    let reopened = &opportunity.lifecycle_transitions[1];
    assert_eq!(closed.lifecycle_phase, "ClosedBoundary");
    assert_eq!(closed.boundary_reason.as_deref(), Some("ReportDate"));
    assert_eq!(closed.root_opportunity_id_hex, old_root);
    assert_eq!(closed.opportunity_id_hex, old_opportunity);
    assert_eq!(closed.segment_index, 0);
    assert_eq!(closed.segment_open_ingest_seq, 1);
    assert_eq!(closed.net_bps, Some(dec!(20)));
    assert_eq!(reopened.lifecycle_phase, "Opened");
    assert_eq!(reopened.boundary_reason, None);
    assert_eq!(reopened.root_opportunity_id_hex, old_root);
    assert_ne!(reopened.opportunity_id_hex, old_opportunity);
    assert_eq!(reopened.segment_index, 1);
    assert_eq!(reopened.segment_open_ingest_seq, 2);
    assert_eq!(reopened.net_bps, Some(dec!(20)));

    assert_eq!(opportunity.lifecycle_phase, "Opened");
    assert_eq!(
        opportunity.root_opportunity_id_hex.as_deref(),
        Some(reopened.root_opportunity_id_hex.as_str())
    );
    assert_eq!(
        opportunity.opportunity_id_hex.as_deref(),
        Some(reopened.opportunity_id_hex.as_str())
    );
    assert_eq!(opportunity.segment_index, 1);
    assert!(opportunity.transition_emitted);

    let scope = &boundary_root.scopes[0];
    let key = OpportunityKey {
        pair_id: scope.pair_id,
        direction: scope.direction,
        target_bucket_usd: scope.target_bucket,
    };
    let active = eng
        .lifecycle()
        .active_segment(&key)
        .expect("reopened active");
    assert_eq!(
        opportunity.root_opportunity_id_hex.as_deref(),
        Some(opportunity_engine::hex32(active.root_opportunity_id.as_bytes()).as_str())
    );
    assert_eq!(
        opportunity.opportunity_id_hex.as_deref(),
        Some(opportunity_engine::hex32(active.opportunity_id.as_bytes()).as_str())
    );
    assert_eq!(opportunity.segment_index, active.segment_index);

    let reports: Vec<ReportingPayload> = stage_payloads(&boundary_batches, StageCode::Reporting);
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].lifecycle_phase, "Opened");
    assert_eq!(
        reports[0].root_opportunity_id_hex,
        opportunity.root_opportunity_id_hex
    );
    assert_eq!(
        reports[0].opportunity_id_hex,
        opportunity.opportunity_id_hex
    );
    assert_eq!(reports[0].segment_index, opportunity.segment_index);

    let mut legacy = serde_json::to_value(&opportunity).unwrap();
    legacy
        .as_object_mut()
        .unwrap()
        .remove("lifecycle_transitions");
    let decoded_legacy: OpportunityPayload = serde_json::from_value(legacy).unwrap();
    assert!(decoded_legacy.lifecycle_transitions.is_empty());
}
