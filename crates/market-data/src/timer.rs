//! 25ms run-relative timer ticks (stale / lifecycle maintenance; no strict state inflation).

use std::time::Duration;

use tokio::sync::mpsc;
use tokio::time::{interval, MissedTickBehavior};

/// Default timer period for health / stale maintenance (spec: 25ms).
pub const TIMER_INTERVAL: Duration = Duration::from_millis(25);

/// One timer tick payload (no book content; maintenance only).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimerTick {
    /// Run-relative monotonic time at tick fire.
    pub receive_monotonic_ns: u128,
}

/// Spawn a background 25ms ticker. Dropping the returned handle aborts the task.
pub fn spawn_timer_ticks(
    mut mono_ns: impl FnMut() -> u128 + Send + 'static,
) -> (mpsc::Receiver<TimerTick>, tokio::task::JoinHandle<()>) {
    let (tx, rx) = mpsc::channel(64);
    let handle = tokio::spawn(async move {
        let mut tick = interval(TIMER_INTERVAL);
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        // First interval tick is immediate; skip it so first fire is after 25ms.
        tick.tick().await;
        loop {
            tick.tick().await;
            let msg = TimerTick {
                receive_monotonic_ns: mono_ns(),
            };
            if tx.send(msg).await.is_err() {
                break;
            }
        }
    });
    (rx, handle)
}
