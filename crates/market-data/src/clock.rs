//! Wall UTC and run-relative monotonic clocks for ingress assignment.

use std::sync::Mutex;
use std::time::Instant;

use chrono::Utc;

/// Wall-clock UTC time in nanoseconds since Unix epoch (signed for pre-epoch safety).
pub trait WallClock: Send + Sync {
    fn wall_time_utc_ns(&self) -> i128;
}

/// Run-relative monotonic nanoseconds (not wall clock; not comparable across runs).
pub trait MonotonicClock: Send + Sync {
    fn monotonic_ns(&self) -> u128;
}

/// System wall clock via `chrono::Utc`.
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemWallClock;

impl WallClock for SystemWallClock {
    fn wall_time_utc_ns(&self) -> i128 {
        match Utc::now().timestamp_nanos_opt() {
            Some(ns) => ns as i128,
            None => Utc::now().timestamp() as i128 * 1_000_000_000,
        }
    }
}

/// Monotonic clock relative to construction (run start).
#[derive(Debug, Clone)]
pub struct RunMonotonicClock {
    start: Instant,
}

impl RunMonotonicClock {
    pub fn new() -> Self {
        Self {
            start: Instant::now(),
        }
    }
}

impl Default for RunMonotonicClock {
    fn default() -> Self {
        Self::new()
    }
}

impl MonotonicClock for RunMonotonicClock {
    fn monotonic_ns(&self) -> u128 {
        self.start.elapsed().as_nanos()
    }
}

/// Fixed/injectable clocks for tests.
#[derive(Debug)]
pub struct FixedClocks {
    wall_ns: Mutex<i128>,
    mono_ns: Mutex<u128>,
}

impl FixedClocks {
    pub fn new(wall_ns: i128, mono_ns: u128) -> Self {
        Self {
            wall_ns: Mutex::new(wall_ns),
            mono_ns: Mutex::new(mono_ns),
        }
    }

    pub fn set_wall(&self, wall_ns: i128) {
        *self.wall_ns.lock().expect("fixed wall clock lock") = wall_ns;
    }

    pub fn set_mono(&self, mono_ns: u128) {
        *self.mono_ns.lock().expect("fixed mono clock lock") = mono_ns;
    }
}

impl WallClock for FixedClocks {
    fn wall_time_utc_ns(&self) -> i128 {
        *self.wall_ns.lock().expect("fixed wall clock lock")
    }
}

impl MonotonicClock for FixedClocks {
    fn monotonic_ns(&self) -> u128 {
        *self.mono_ns.lock().expect("fixed mono clock lock")
    }
}
