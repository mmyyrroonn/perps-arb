//! Cross-run UTC half-open coverage unions (v4 §5).
//!
//! - Intervals are half-open `[start, end)`.
//! - Cross-run aggregation never compares run-relative monotonic clocks.
//! - Each run ends at the earliest of: planned stop, next run start, MonitorWindow.end.
//! - Crash: from last valid heartbeat to that cutoff is invalid; the next run start
//!   truncates any previous invalid tail so unions never double-count.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// Half-open UTC interval `[start, end)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct HalfOpenInterval {
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
}

impl HalfOpenInterval {
    /// Returns `None` when the interval is empty or inverted (`end <= start`).
    pub fn new(start: DateTime<Utc>, end: DateTime<Utc>) -> Option<Self> {
        if end <= start {
            None
        } else {
            Some(Self { start, end })
        }
    }

    pub fn contains(&self, t: DateTime<Utc>) -> bool {
        t >= self.start && t < self.end
    }

    pub fn duration_ms(&self) -> u64 {
        let d = self.end.signed_duration_since(self.start);
        d.num_milliseconds().max(0) as u64
    }

    pub fn intersect(&self, other: &Self) -> Option<Self> {
        let start = self.start.max(other.start);
        let end = self.end.min(other.end);
        Self::new(start, end)
    }
}

/// External monitor window declared by supervisor / report config.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MonitorWindow {
    pub start_utc: DateTime<Utc>,
    pub end_utc: DateTime<Utc>,
}

impl MonitorWindow {
    pub fn as_interval(&self) -> Option<HalfOpenInterval> {
        HalfOpenInterval::new(self.start_utc, self.end_utc)
    }
}

/// One process run's coverage contribution inputs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunCoverageInput {
    pub start_utc: DateTime<Utc>,
    /// Last heartbeated wall time that was still healthy / valid.
    pub last_valid_heartbeat_utc: DateTime<Utc>,
    /// True when the process ended via planned stop (not crash).
    pub planned_stop: bool,
    /// Explicit planned stop UTC when known; ignored when `planned_stop` is false.
    pub planned_stop_utc: Option<DateTime<Utc>>,
}

/// Effective UTC end for a run: earliest of planned stop, next run start, window end.
pub fn run_effective_end_utc(
    planned_stop_utc: Option<DateTime<Utc>>,
    next_run_start_utc: Option<DateTime<Utc>>,
    monitor_window_end_utc: DateTime<Utc>,
) -> DateTime<Utc> {
    let mut end = monitor_window_end_utc;
    if let Some(ps) = planned_stop_utc {
        end = end.min(ps);
    }
    if let Some(next) = next_run_start_utc {
        end = end.min(next);
    }
    end
}

/// Split a run into healthy vs invalid half-open intervals.
///
/// - Clean planned stop: healthy `[start, effective_end)`, invalid empty.
/// - Crash / unexpected exit: healthy `[start, last_valid_heartbeat)`,
///   invalid `[last_valid_heartbeat, effective_end)` (after next-run truncation).
pub fn split_run_coverage(
    run: &RunCoverageInput,
    next_run_start_utc: Option<DateTime<Utc>>,
    monitor_window_end_utc: DateTime<Utc>,
) -> (Option<HalfOpenInterval>, Option<HalfOpenInterval>) {
    let planned = if run.planned_stop {
        run.planned_stop_utc
    } else {
        None
    };
    let effective_end = run_effective_end_utc(planned, next_run_start_utc, monitor_window_end_utc);

    if run.planned_stop {
        return (HalfOpenInterval::new(run.start_utc, effective_end), None);
    }

    // Crash path: next run start truncates invalid tail so it cannot extend past next start.
    let healthy_end = run
        .last_valid_heartbeat_utc
        .min(effective_end)
        .max(run.start_utc);
    let healthy = HalfOpenInterval::new(run.start_utc, healthy_end);
    let invalid = HalfOpenInterval::new(healthy_end, effective_end);
    (healthy, invalid)
}

/// Merge half-open intervals into a sorted, non-overlapping union.
pub fn union_intervals(intervals: &[HalfOpenInterval]) -> Vec<HalfOpenInterval> {
    let mut sorted: Vec<HalfOpenInterval> = intervals
        .iter()
        .copied()
        .filter(|i| i.end > i.start)
        .collect();
    if sorted.is_empty() {
        return Vec::new();
    }
    sorted.sort_by_key(|i| (i.start, i.end));

    let mut out: Vec<HalfOpenInterval> = Vec::with_capacity(sorted.len());
    let mut cur = sorted[0];
    for next in sorted.into_iter().skip(1) {
        if next.start <= cur.end {
            // Adjacent or overlapping: extend.
            if next.end > cur.end {
                cur.end = next.end;
            }
        } else {
            out.push(cur);
            cur = next;
        }
    }
    out.push(cur);
    out
}

/// Total duration of (already-unioned or raw) intervals after normalizing via union.
pub fn total_union_duration_ms(intervals: &[HalfOpenInterval]) -> u64 {
    union_intervals(intervals)
        .iter()
        .map(HalfOpenInterval::duration_ms)
        .sum()
}

/// Whether two interval sets have any overlapping UTC range (after union).
pub fn unions_overlap(a: &[HalfOpenInterval], b: &[HalfOpenInterval]) -> bool {
    let ua = union_intervals(a);
    let ub = union_intervals(b);
    for x in &ua {
        for y in &ub {
            if x.intersect(y).is_some() {
                return true;
            }
        }
    }
    false
}

/// Pair valid-time coverage ratio from healthy (numerator) and eligible (denominator) intervals.
///
/// Both sides are union-normalized first. Denominator 0 → ratio treated as failing (0/0).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CoverageRatio {
    pub numerator_ms: u64,
    pub denominator_ms: u64,
}

impl CoverageRatio {
    pub fn from_intervals(healthy: &[HalfOpenInterval], eligible: &[HalfOpenInterval]) -> Self {
        Self {
            numerator_ms: total_union_duration_ms(healthy),
            denominator_ms: total_union_duration_ms(eligible),
        }
    }

    /// `num/den` as f64; 0 when denominator is 0.
    pub fn as_f64(self) -> f64 {
        if self.denominator_ms == 0 {
            0.0
        } else {
            self.numerator_ms as f64 / self.denominator_ms as f64
        }
    }

    /// True iff `num/den >= required` using integer cross-multiply.
    ///
    /// `required_numer / required_denom` e.g. 999/1000 for 99.9%.
    pub fn meets_fraction(self, required_numer: u64, required_denom: u64) -> bool {
        if self.denominator_ms == 0 || required_denom == 0 {
            return false;
        }
        // num/den >= rn/rd  <=>  num * rd >= den * rn  (all non-negative)
        let left = (self.numerator_ms as u128).saturating_mul(required_denom as u128);
        let right = (self.denominator_ms as u128).saturating_mul(required_numer as u128);
        left >= right
    }
}

/// Build cross-run healthy + invalid unions from ordered runs (by start_utc).
///
/// `next_run_start` for run i is `runs[i+1].start_utc` when present, else `None`.
pub fn aggregate_run_coverage(
    runs: &[RunCoverageInput],
    monitor_window: &MonitorWindow,
) -> (Vec<HalfOpenInterval>, Vec<HalfOpenInterval>) {
    let mut healthy = Vec::new();
    let mut invalid = Vec::new();
    for (i, run) in runs.iter().enumerate() {
        let next = runs.get(i + 1).map(|r| r.start_utc);
        let (h, inv) = split_run_coverage(run, next, monitor_window.end_utc);
        if let Some(h) = h {
            // Clip to monitor window.
            if let Some(w) = monitor_window.as_interval() {
                if let Some(clipped) = h.intersect(&w) {
                    healthy.push(clipped);
                }
            }
        }
        if let Some(inv) = inv {
            if let Some(w) = monitor_window.as_interval() {
                if let Some(clipped) = inv.intersect(&w) {
                    invalid.push(clipped);
                }
            }
        }
    }
    (union_intervals(&healthy), union_intervals(&invalid))
}
