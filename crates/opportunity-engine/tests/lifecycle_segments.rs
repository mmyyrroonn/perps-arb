//! Segment uniqueness across Shanghai date / session; structural root termination.
//!
//! Also covers: 25ms timer does not inflate strict state count;
//! stable book does not auto-close without real stale/threshold/boundary.

use core_domain::{Direction, PairId, SessionClass, StateId, TargetBucketUsd};
use opportunity_engine::{
    evaluate_lifecycle, BoundaryReason, LifecycleEngine, LifecyclePhase, LifecycleThresholds,
    MarketObservation, OpportunityKey, StrictStateCounter, VersionField,
};
use rust_decimal_macros::dec;

fn key() -> OpportunityKey {
    OpportunityKey {
        pair_id: PairId::from_bytes([0xAB; 32]),
        direction: Direction::SellABuyB,
        target_bucket_usd: TargetBucketUsd::U5k,
    }
}

fn state(n: u8) -> StateId {
    StateId::from_bytes([n; 32])
}

#[allow(clippy::too_many_arguments)]
fn open_obs<'a>(
    k: OpportunityKey,
    net: rust_decimal::Decimal,
    seq: u64,
    date: &'a str,
    session: SessionClass,
    structural: &'a str,
    cost: &'a str,
    sid: StateId,
) -> MarketObservation<'a> {
    MarketObservation {
        key: k,
        net_bps: net,
        state_id: sid,
        ingest_seq: seq,
        report_date_shanghai: date,
        session_class: session,
        cost_model_version: cost,
        structural_config_version: structural,
        is_new_strict_state: true,
        data_valid: true,
    }
}

#[test]
fn same_book_new_shanghai_date_new_opportunity_id_same_root() {
    let mut eng = LifecycleEngine::new(LifecycleThresholds::from_open(dec!(10), dec!(1)), false);
    let k = key();
    let sid = state(1);

    let open = eng.on_observation(&open_obs(
        k,
        dec!(20),
        100,
        "2026-07-13",
        SessionClass::Regular,
        "struct-v1",
        "cost-v1",
        sid,
    ));
    assert_eq!(open.len(), 1);
    assert_eq!(open[0].phase, LifecyclePhase::Opened);
    let root = open[0].root_opportunity_id;
    let opp_day1 = open[0].opportunity_id;
    assert_eq!(open[0].segment_index, 0);

    // Same book / same StateId, new Shanghai report date → ClosedBoundary + reopen.
    let boundary = eng.on_boundary(
        k,
        BoundaryReason::ReportDate,
        200, // boundary_ingest_seq
        "2026-07-14",
        SessionClass::Regular,
        "cost-v1",
        true, // still open eligible
        dec!(20),
        sid, // same state id (stable book)
    );
    assert_eq!(boundary.len(), 2);
    assert_eq!(boundary[0].phase, LifecyclePhase::ClosedBoundary);
    assert_eq!(
        boundary[0].boundary_reason,
        Some(BoundaryReason::ReportDate)
    );
    assert_eq!(boundary[0].root_opportunity_id, root);
    assert_eq!(boundary[0].opportunity_id, opp_day1);

    assert_eq!(boundary[1].phase, LifecyclePhase::Opened);
    assert_eq!(boundary[1].root_opportunity_id, root); // same root
    assert_ne!(boundary[1].opportunity_id, opp_day1); // new opportunity_id
    assert_eq!(boundary[1].segment_index, 1);
    assert_eq!(boundary[1].segment_open_ingest_seq, 200);

    let active = eng.active_segment(&k).expect("reopened");
    assert_eq!(active.root_opportunity_id, root);
    assert_eq!(active.opportunity_id, boundary[1].opportunity_id);
    assert_eq!(active.report_date_shanghai, "2026-07-14");
}

#[test]
fn session_class_boundary_new_segment_same_root() {
    let mut eng = LifecycleEngine::new(LifecycleThresholds::from_open(dec!(5), dec!(1)), false);
    let k = key();
    let open = eng.on_observation(&open_obs(
        k,
        dec!(12),
        1,
        "2026-07-13",
        SessionClass::PreMarket,
        "struct-v1",
        "cost-v1",
        state(2),
    ));
    let root = open[0].root_opportunity_id;
    let first_opp = open[0].opportunity_id;

    let ev = eng.on_version_field_change(
        k,
        VersionField::SessionClass,
        50,
        "2026-07-13",
        SessionClass::Regular,
        "cost-v1",
        true,
        dec!(12),
        state(2),
    );
    assert_eq!(ev[0].phase, LifecyclePhase::ClosedBoundary);
    assert_eq!(ev[0].boundary_reason, Some(BoundaryReason::SessionClass));
    assert_eq!(ev[1].root_opportunity_id, root);
    assert_ne!(ev[1].opportunity_id, first_opp);
}

#[test]
fn structural_config_change_closes_root() {
    let mut eng = LifecycleEngine::new(LifecycleThresholds::from_open(dec!(10), dec!(1)), false);
    let k = key();
    let open = eng.on_observation(&open_obs(
        k,
        dec!(25),
        10,
        "2026-07-13",
        SessionClass::Regular,
        "struct-v1",
        "cost-v1",
        state(3),
    ));
    assert_eq!(open[0].phase, LifecyclePhase::Opened);
    let old_root = open[0].root_opportunity_id;

    let closed = eng.on_version_field_change(
        k,
        VersionField::StructuralConfig,
        99,
        "2026-07-13",
        SessionClass::Regular,
        "cost-v1",
        true, // eligibility irrelevant — root must die
        dec!(25),
        state(3),
    );
    assert_eq!(closed.len(), 1);
    assert_eq!(closed[0].phase, LifecyclePhase::ClosedConfigChanged);
    assert_eq!(closed[0].root_opportunity_id, old_root);
    assert!(eng.active_segment(&k).is_none());

    // New open under new structural config creates a **new** root.
    let reopen = eng.on_observation(&open_obs(
        k,
        dec!(25),
        100,
        "2026-07-13",
        SessionClass::Regular,
        "struct-v2",
        "cost-v1",
        state(4), // new original_open_state_id
    ));
    assert_eq!(reopen[0].phase, LifecyclePhase::Opened);
    assert_ne!(reopen[0].root_opportunity_id, old_root);
    assert_eq!(reopen[0].segment_index, 0);
}

#[test]
fn fee_version_change_is_structural() {
    assert!(VersionField::FeeVersion.terminates_root());
    let mut eng = LifecycleEngine::new(LifecycleThresholds::from_open(dec!(1), dec!(1)), false);
    let k = key();
    eng.on_observation(&open_obs(
        k,
        dec!(10),
        1,
        "2026-07-13",
        SessionClass::Regular,
        "s",
        "c",
        state(1),
    ));
    let ev = eng.on_structural_config_changed(k, dec!(10));
    assert_eq!(ev[0].phase, LifecyclePhase::ClosedConfigChanged);
}

#[test]
fn timer_does_not_inflate_strict_state_count() {
    let mut eng = LifecycleEngine::new(LifecycleThresholds::from_open(dec!(10), dec!(1)), false);
    let mut counter = StrictStateCounter::new();
    let k = key();
    let sid = state(7);

    let mut obs = open_obs(
        k,
        dec!(15),
        1,
        "2026-07-13",
        SessionClass::Regular,
        "s",
        "c",
        sid,
    );
    let _ = evaluate_lifecycle(&mut eng, &mut counter, &obs);
    assert_eq!(counter.unique_strict_count(), 1);

    // Many 25ms timer ticks with same StateId — count stays 1.
    obs.is_new_strict_state = false;
    for seq in 2..42 {
        obs.ingest_seq = seq;
        let ev = evaluate_lifecycle(&mut eng, &mut counter, &obs);
        assert!(
            ev.iter()
                .all(|e| e.phase != LifecyclePhase::ClosedDataInvalid
                    && e.phase != LifecyclePhase::ClosedBelowThreshold),
            "timer must not force-close on stable valid data"
        );
    }
    assert_eq!(counter.unique_strict_count(), 1);
    assert_eq!(counter.timer_tick_count(), 40);
    assert!(eng.active_segment(&k).is_some());
}

#[test]
fn stable_book_does_not_auto_close_without_stale_or_threshold() {
    let mut eng = LifecycleEngine::new(LifecycleThresholds::from_open(dec!(10), dec!(1)), false);
    let k = key();
    let obs = open_obs(
        k,
        dec!(11),
        1,
        "2026-07-13",
        SessionClass::Regular,
        "s",
        "c",
        state(8),
    );
    eng.on_observation(&obs);

    // Re-eval at the same net remains active but is not a semantic update.
    let mut again = obs;
    again.ingest_seq = 2;
    again.is_new_strict_state = false;
    let ev = eng.on_observation(&again);
    assert!(ev.is_empty());
    assert_eq!(
        eng.active_segment(&k).map(|segment| segment.phase),
        Some(LifecyclePhase::Opened)
    );
}

#[test]
fn data_invalid_closes_active() {
    let mut eng = LifecycleEngine::new(LifecycleThresholds::from_open(dec!(10), dec!(1)), false);
    let k = key();
    eng.on_observation(&open_obs(
        k,
        dec!(20),
        1,
        "2026-07-13",
        SessionClass::Regular,
        "s",
        "c",
        state(9),
    ));
    let mut bad = open_obs(
        k,
        dec!(20),
        2,
        "2026-07-13",
        SessionClass::Regular,
        "s",
        "c",
        state(9),
    );
    bad.data_valid = false;
    let ev = eng.on_observation(&bad);
    assert_eq!(ev[0].phase, LifecyclePhase::ClosedDataInvalid);
    assert!(eng.active_segment(&k).is_none());
}

#[test]
fn below_close_threshold_closes() {
    let mut eng = LifecycleEngine::new(LifecycleThresholds::from_open(dec!(10), dec!(1)), false);
    let k = key();
    eng.on_observation(&open_obs(
        k,
        dec!(20),
        1,
        "2026-07-13",
        SessionClass::Regular,
        "s",
        "c",
        state(10),
    ));
    // close_threshold = 9; net 8 ≤ ClosedBelowThreshold
    let low = open_obs(
        k,
        dec!(8),
        2,
        "2026-07-13",
        SessionClass::Regular,
        "s",
        "c",
        state(11),
    );
    let ev = eng.on_observation(&low);
    assert_eq!(ev[0].phase, LifecyclePhase::ClosedBelowThreshold);
}

#[test]
fn cold_start_emits_observed_not_opened() {
    let mut eng = LifecycleEngine::new(LifecycleThresholds::from_open(dec!(10), dec!(1)), true);
    let k = key();
    let ev = eng.on_observation(&open_obs(
        k,
        dec!(50),
        1,
        "2026-07-13",
        SessionClass::Regular,
        "s",
        "c",
        state(12),
    ));
    assert_eq!(ev[0].phase, LifecyclePhase::Observed);
    assert!(eng.active_segment(&k).is_none());
}

#[test]
fn inactive_below_open_many_timer_ticks_emit_nothing() {
    // Warm engine (!cold_start), net below open: many timer ticks -> empty events;
    // strict StateId count stays correct (timer never inflates it).
    let mut eng = LifecycleEngine::new(LifecycleThresholds::from_open(dec!(10), dec!(1)), false);
    let mut counter = StrictStateCounter::new();
    let k = key();
    let sid = state(20);

    let mut obs = open_obs(
        k,
        dec!(5), // below open_threshold=10
        1,
        "2026-07-13",
        SessionClass::Regular,
        "s",
        "c",
        sid,
    );
    let ev = evaluate_lifecycle(&mut eng, &mut counter, &obs);
    assert!(
        ev.is_empty(),
        "first below-open observation must emit nothing"
    );
    assert_eq!(counter.unique_strict_count(), 1);
    assert!(eng.active_segment(&k).is_none());

    obs.is_new_strict_state = false;
    for seq in 2..62 {
        obs.ingest_seq = seq;
        let ev = evaluate_lifecycle(&mut eng, &mut counter, &obs);
        assert!(
            ev.is_empty(),
            "timer tick seq={seq} must emit nothing when inactive below open"
        );
    }
    assert_eq!(counter.unique_strict_count(), 1);
    assert_eq!(counter.timer_tick_count(), 60);
    assert!(eng.active_segment(&k).is_none());
}

fn assert_automatic_boundary(
    reason: BoundaryReason,
    next_date: &str,
    next_session: SessionClass,
    next_cost_model: &str,
) {
    let mut eng = LifecycleEngine::new(LifecycleThresholds::from_open(dec!(10), dec!(1)), false);
    let k = key();
    let stable_state = state(30);
    let opened = eng.on_observation(&open_obs(
        k,
        dec!(20),
        100,
        "2026-07-13",
        SessionClass::PreMarket,
        "struct-v1",
        "cost-v1",
        stable_state,
    ));
    assert_eq!(opened.len(), 1);
    let old = &opened[0];

    let mut boundary = open_obs(
        k,
        dec!(20),
        200,
        next_date,
        next_session,
        "struct-v1",
        next_cost_model,
        stable_state,
    );
    boundary.is_new_strict_state = false;
    let events = eng.on_observation(&boundary);

    assert_eq!(
        events.iter().map(|event| event.phase).collect::<Vec<_>>(),
        vec![LifecyclePhase::ClosedBoundary, LifecyclePhase::Opened]
    );
    assert_eq!(events[0].boundary_reason, Some(reason));
    assert_eq!(events[0].root_opportunity_id, old.root_opportunity_id);
    assert_eq!(events[0].opportunity_id, old.opportunity_id);
    assert_eq!(events[0].segment_index, 0);
    assert_eq!(events[0].segment_open_ingest_seq, 100);
    assert_eq!(events[1].boundary_reason, None);
    assert_eq!(events[1].root_opportunity_id, old.root_opportunity_id);
    assert_ne!(events[1].opportunity_id, old.opportunity_id);
    assert_eq!(events[1].segment_index, 1);
    assert_eq!(events[1].segment_open_ingest_seq, 200);

    let active = eng.active_segment(&k).expect("boundary must reopen");
    assert_eq!(active.root_opportunity_id, old.root_opportunity_id);
    assert_eq!(active.opportunity_id, events[1].opportunity_id);
    assert_eq!(active.segment_index, 1);
    assert_eq!(active.segment_open_ingest_seq, 200);
    assert_eq!(active.report_date_shanghai, next_date);
    assert_eq!(active.session_class, next_session);
    assert_eq!(active.cost_model_version, next_cost_model);
}

#[test]
fn on_observation_automatically_segments_report_date() {
    assert_automatic_boundary(
        BoundaryReason::ReportDate,
        "2026-07-14",
        SessionClass::PreMarket,
        "cost-v1",
    );
}

#[test]
fn on_observation_automatically_segments_session_class() {
    assert_automatic_boundary(
        BoundaryReason::SessionClass,
        "2026-07-13",
        SessionClass::Regular,
        "cost-v1",
    );
}

#[test]
fn on_observation_automatically_segments_cost_model() {
    assert_automatic_boundary(
        BoundaryReason::CostModel,
        "2026-07-13",
        SessionClass::PreMarket,
        "cost-v2",
    );
}

#[test]
fn automatic_boundary_below_new_open_threshold_closes_without_reopening() {
    let mut eng = LifecycleEngine::new(LifecycleThresholds::from_open(dec!(10), dec!(1)), false);
    let k = key();
    let stable_state = state(31);
    let opened = eng.on_observation(&open_obs(
        k,
        dec!(20),
        1,
        "2026-07-13",
        SessionClass::Regular,
        "struct-v1",
        "cost-v1",
        stable_state,
    ));
    let old_root = opened[0].root_opportunity_id;
    let old_opportunity = opened[0].opportunity_id;

    // Nine bps still meets the old segment's close threshold, but a new segment
    // must satisfy the ten-bps open threshold.
    let mut boundary = open_obs(
        k,
        dec!(9),
        2,
        "2026-07-14",
        SessionClass::Regular,
        "struct-v1",
        "cost-v1",
        stable_state,
    );
    boundary.is_new_strict_state = false;
    let events = eng.on_observation(&boundary);

    assert_eq!(events.len(), 1);
    assert_eq!(events[0].phase, LifecyclePhase::ClosedBoundary);
    assert_eq!(events[0].boundary_reason, Some(BoundaryReason::ReportDate));
    assert_eq!(events[0].root_opportunity_id, old_root);
    assert_eq!(events[0].opportunity_id, old_opportunity);
    assert!(eng.active_segment(&k).is_none());
}

#[test]
fn boundary_priority_closes_invalid_new_observation_without_reopening() {
    for (new_date, new_session, expected_reason) in [
        (
            "2026-07-14",
            SessionClass::AfterHours,
            BoundaryReason::ReportDate,
        ),
        (
            "2026-07-13",
            SessionClass::AfterHours,
            BoundaryReason::SessionClass,
        ),
    ] {
        let mut eng =
            LifecycleEngine::new(LifecycleThresholds::from_open(dec!(10), dec!(1)), false);
        let k = key();
        let opened = eng.on_observation(&open_obs(
            k,
            dec!(20),
            100,
            "2026-07-13",
            SessionClass::Regular,
            "struct-v1",
            "cost-v1",
            state(1),
        ));
        assert_eq!(opened.len(), 1);
        assert_eq!(opened[0].phase, LifecyclePhase::Opened);

        let mut invalid_boundary = open_obs(
            k,
            dec!(20),
            200,
            new_date,
            new_session,
            "struct-v1",
            "cost-v1",
            state(2),
        );
        invalid_boundary.data_valid = false;
        let events = eng.on_observation(&invalid_boundary);

        assert_eq!(
            events.len(),
            1,
            "boundary must emit one close and no reopen"
        );
        assert_eq!(events[0].phase, LifecyclePhase::ClosedBoundary);
        assert_eq!(events[0].boundary_reason, Some(expected_reason));
        assert_eq!(events[0].root_opportunity_id, opened[0].root_opportunity_id);
        assert_eq!(events[0].opportunity_id, opened[0].opportunity_id);
        assert_eq!(events[0].segment_index, opened[0].segment_index);
        assert_eq!(
            events[0].segment_open_ingest_seq,
            opened[0].segment_open_ingest_seq
        );
        assert!(eng.active_segment(&k).is_none());
    }
}
