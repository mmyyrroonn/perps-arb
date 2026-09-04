//! Cross-run UTC half-open coverage unions — no double count (Task 13 / v4 §5).

use chrono::{TimeZone, Utc};
use opportunity_engine::{
    aggregate_run_coverage, run_effective_end_utc, split_run_coverage, total_union_duration_ms,
    union_intervals, unions_overlap, CoverageRatio, HalfOpenInterval, MonitorWindow,
    RunCoverageInput,
};

fn t(h: u32, m: u32, s: u32) -> chrono::DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 7, 13, h, m, s).unwrap()
}

#[test]
fn half_open_interval_excludes_end() {
    let i = HalfOpenInterval::new(t(10, 0, 0), t(11, 0, 0)).unwrap();
    assert!(i.contains(t(10, 0, 0)));
    assert!(i.contains(t(10, 59, 59)));
    assert!(!i.contains(t(11, 0, 0)));
    assert_eq!(i.duration_ms(), 3_600_000);
    assert!(HalfOpenInterval::new(t(10, 0, 0), t(10, 0, 0)).is_none());
}

#[test]
fn union_merges_overlap_and_adjacent_no_double_count() {
    let a = HalfOpenInterval::new(t(10, 0, 0), t(11, 0, 0)).unwrap();
    let b = HalfOpenInterval::new(t(10, 30, 0), t(11, 30, 0)).unwrap(); // overlap 30m
    let c = HalfOpenInterval::new(t(11, 30, 0), t(12, 0, 0)).unwrap(); // adjacent to merged

    let u = union_intervals(&[a, b, c]);
    assert_eq!(u.len(), 1);
    assert_eq!(u[0].start, t(10, 0, 0));
    assert_eq!(u[0].end, t(12, 0, 0));
    // Naive sum would be 1h + 1h + 0.5h = 2.5h; union is 2h.
    assert_eq!(total_union_duration_ms(&[a, b, c]), 2 * 3_600_000);
    assert_eq!(
        a.duration_ms() + b.duration_ms() + c.duration_ms(),
        2 * 3_600_000 + 1_800_000
    );
}

#[test]
fn run_effective_end_is_earliest_of_stop_next_window() {
    let end = run_effective_end_utc(Some(t(15, 0, 0)), Some(t(14, 0, 0)), t(20, 0, 0));
    assert_eq!(end, t(14, 0, 0));

    let end2 = run_effective_end_utc(None, None, t(20, 0, 0));
    assert_eq!(end2, t(20, 0, 0));
}

#[test]
fn crash_then_restart_truncates_invalid_tail_no_overlap() {
    // Monitor window [10:00, 18:00).
    let window = MonitorWindow {
        start_utc: t(10, 0, 0),
        end_utc: t(18, 0, 0),
    };

    // Run1 starts 10:00, last healthy heartbeat 11:00, then crashes.
    // Without next run, invalid would extend to window end — but run2 starts 12:00.
    let run1 = RunCoverageInput {
        start_utc: t(10, 0, 0),
        last_valid_heartbeat_utc: t(11, 0, 0),
        planned_stop: false,
        planned_stop_utc: None,
    };
    let run2 = RunCoverageInput {
        start_utc: t(12, 0, 0),
        last_valid_heartbeat_utc: t(17, 0, 0),
        planned_stop: true,
        planned_stop_utc: Some(t(17, 0, 0)),
    };

    let (h1, inv1) = split_run_coverage(&run1, Some(run2.start_utc), window.end_utc);
    let h1 = h1.expect("run1 healthy");
    let inv1 = inv1.expect("run1 invalid tail");
    assert_eq!(h1.start, t(10, 0, 0));
    assert_eq!(h1.end, t(11, 0, 0));
    // Invalid truncated at next run start — not extended to window end.
    assert_eq!(inv1.start, t(11, 0, 0));
    assert_eq!(inv1.end, t(12, 0, 0));
    assert!(!inv1.contains(t(12, 0, 0)));

    let (h2, inv2) = split_run_coverage(&run2, None, window.end_utc);
    let h2 = h2.expect("run2 healthy");
    assert!(inv2.is_none());
    assert_eq!(h2.start, t(12, 0, 0));
    assert_eq!(h2.end, t(17, 0, 0));

    // Aggregate: healthy unions do not overlap invalid; no double count at 12:00.
    let (healthy, invalid) = aggregate_run_coverage(&[run1, run2], &window);
    assert!(!unions_overlap(&healthy, &invalid));
    assert_eq!(total_union_duration_ms(&healthy), 6 * 3_600_000); // 10-11 + 12-17 = 6h
    assert_eq!(total_union_duration_ms(&invalid), 3_600_000); // 11-12 only
}

#[test]
fn without_truncation_invalid_would_reach_window_end() {
    let run = RunCoverageInput {
        start_utc: t(10, 0, 0),
        last_valid_heartbeat_utc: t(11, 0, 0),
        planned_stop: false,
        planned_stop_utc: None,
    };
    // No next run → invalid extends to monitor window end.
    let (_h, inv) = split_run_coverage(&run, None, t(18, 0, 0));
    let inv = inv.unwrap();
    assert_eq!(inv.end, t(18, 0, 0));
}

#[test]
fn two_runs_mid_window_crash_restart_coverage_ratio() {
    let window = MonitorWindow {
        start_utc: t(10, 0, 0),
        end_utc: t(14, 0, 0),
    };
    // Eligible = full 4h monitor window for this simplified test.
    let eligible = vec![HalfOpenInterval::new(window.start_utc, window.end_utc).unwrap()];

    let runs = [
        RunCoverageInput {
            start_utc: t(10, 0, 0),
            last_valid_heartbeat_utc: t(11, 0, 0),
            planned_stop: false,
            planned_stop_utc: None,
        },
        RunCoverageInput {
            start_utc: t(11, 30, 0),
            last_valid_heartbeat_utc: t(13, 30, 0),
            planned_stop: true,
            planned_stop_utc: Some(t(13, 30, 0)),
        },
    ];

    let (healthy, invalid) = aggregate_run_coverage(&runs, &window);
    // healthy: [10,11) U [11:30, 13:30) = 1h + 2h = 3h
    // invalid: [11, 11:30) = 0.5h
    assert_eq!(total_union_duration_ms(&healthy), 3 * 3_600_000);
    assert_eq!(total_union_duration_ms(&invalid), 1_800_000);
    assert!(!unions_overlap(&healthy, &invalid));

    // If we naively extended run1 invalid to window end, it would overlap run2.
    let naive_invalid = HalfOpenInterval::new(t(11, 0, 0), t(14, 0, 0)).unwrap();
    assert!(unions_overlap(&healthy, &[naive_invalid]));

    let ratio = CoverageRatio::from_intervals(&healthy, &eligible);
    assert_eq!(ratio.numerator_ms, 3 * 3_600_000);
    assert_eq!(ratio.denominator_ms, 4 * 3_600_000);
    // 3/4 = 0.75 < 99.9%
    assert!(!ratio.meets_fraction(999, 1000));
    assert!(ratio.meets_fraction(3, 4));
}

#[test]
fn planned_stop_has_no_invalid_tail() {
    let run = RunCoverageInput {
        start_utc: t(10, 0, 0),
        last_valid_heartbeat_utc: t(12, 0, 0),
        planned_stop: true,
        planned_stop_utc: Some(t(12, 0, 0)),
    };
    let (h, inv) = split_run_coverage(&run, Some(t(13, 0, 0)), t(18, 0, 0));
    assert_eq!(h.unwrap().end, t(12, 0, 0));
    assert!(inv.is_none());
}

#[test]
fn union_disjoint_preserves_gaps() {
    let a = HalfOpenInterval::new(t(10, 0, 0), t(11, 0, 0)).unwrap();
    let b = HalfOpenInterval::new(t(12, 0, 0), t(13, 0, 0)).unwrap();
    let u = union_intervals(&[b, a]);
    assert_eq!(u.len(), 2);
    assert_eq!(u[0].start, t(10, 0, 0));
    assert_eq!(u[1].start, t(12, 0, 0));
    assert_eq!(total_union_duration_ms(&[a, b]), 2 * 3_600_000);
}
