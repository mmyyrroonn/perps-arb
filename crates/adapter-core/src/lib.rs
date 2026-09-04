//! Venue-agnostic building blocks shared by the public WS adapters (T9).
//!
//! Everything here was previously copy-pasted per adapter (hyperliquid /
//! lighter / grvt / extended) and had to be patched in lockstep. Venue
//! specifics — URLs, subscribe payloads, frame parsing, continuity policy —
//! stay in the per-venue crates.
//!
//! **No auth. No private channels. Public market data only.**

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use venue_api::{
    BookAction, ConnectionRole, FanoutUnavailable, SocketReceiveStamp, TransportEventKind,
    TransportObservation,
};

// ---------------------------------------------------------------------------
// Generation epoch (reconnect staleness fencing)
// ---------------------------------------------------------------------------

/// Generation counter used to discard in-flight messages after reconnect.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct BookGenerationEpoch(pub u64);

impl BookGenerationEpoch {
    pub fn next(self) -> Self {
        Self(self.0.saturating_add(1))
    }
}

/// True when a wire message's generation still matches the active subscription.
pub fn accept_generation(active: BookGenerationEpoch, message: BookGenerationEpoch) -> bool {
    active == message
}

// ---------------------------------------------------------------------------
// Reconnect backoff (V8 policy)
// ---------------------------------------------------------------------------

/// Seconds of healthy session after which reconnect backoff resets to initial (V8).
pub const BACKOFF_HEALTHY_RESET_SECS: u64 = 10;

/// Effective delay for the just-ended session and state retained for the next one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReconnectBackoffStep {
    pub delay_ms: u64,
    pub next_backoff_ms: u64,
}

/// Compute one reconnect delay/state transition without skipping the initial delay.
pub fn reconnect_backoff_step(
    healthy_duration: Duration,
    current_backoff_ms: u64,
    base_backoff_ms: u64,
    max_backoff_ms: u64,
) -> ReconnectBackoffStep {
    let delay_ms = if healthy_duration >= Duration::from_secs(BACKOFF_HEALTHY_RESET_SECS) {
        base_backoff_ms
    } else {
        current_backoff_ms
    };
    ReconnectBackoffStep {
        delay_ms,
        next_backoff_ms: delay_ms.saturating_mul(2).min(max_backoff_ms),
    }
}

/// Pure V8 reconnect-backoff policy.
pub fn reconnect_backoff_after_disconnect(
    healthy_duration: Duration,
    current_backoff_ms: u64,
    base_backoff_ms: u64,
    max_backoff_ms: u64,
) -> u64 {
    if healthy_duration >= Duration::from_secs(BACKOFF_HEALTHY_RESET_SECS) {
        base_backoff_ms
    } else {
        current_backoff_ms.saturating_mul(2).min(max_backoff_ms)
    }
}

/// True when a healthy period is long enough to reset reconnect backoff (V8).
pub fn backoff_resets_after_healthy(healthy_secs: u64) -> bool {
    healthy_secs >= BACKOFF_HEALTHY_RESET_SECS
}

// ---------------------------------------------------------------------------
// Session outcome + audit sink plumbing
// ---------------------------------------------------------------------------

/// Outcome of a single WS connection attempt.
#[derive(Debug)]
pub enum SessionEnd {
    Transport,
    Forced,
    Protocol(String),
    /// Sequence gap observed; reconnect/rebuild.
    Gap,
    /// Subscriber fanout was unavailable; reconnect under a new generation.
    Backpressure(FanoutUnavailable),
}

/// Optional transport audit sink.
pub type AuditFn = Arc<dyn Fn(TransportObservation) + Send + Sync>;

/// Wall clock in UTC nanoseconds (0 when the platform clock is unavailable).
pub fn wall_utc_ns() -> i128 {
    chrono::Utc::now()
        .timestamp_nanos_opt()
        .map(|n| n as i128)
        .unwrap_or(0)
}

/// Monotonic nanoseconds elapsed since `base`.
pub fn mono_ns(base: Instant) -> u128 {
    base.elapsed().as_nanos()
}

/// Emit a lifecycle/control transport observation to the audit sink, if any.
#[allow(clippy::too_many_arguments)]
pub fn emit_audit(
    audit: &Option<AuditFn>,
    venue: &str,
    connection_id: &str,
    role: ConnectionRole,
    generation: u64,
    kind: TransportEventKind,
    instrument: Option<String>,
    receive: Option<SocketReceiveStamp>,
    detail: Option<String>,
) {
    let Some(f) = audit else { return };
    f(TransportObservation {
        venue_code: venue.into(),
        instrument,
        connection_id: connection_id.into(),
        role,
        generation,
        kind,
        source_event_time_ns: None,
        cursor: None,
        receive,
        parse_done_monotonic_ns: None,
        raw_len: None,
        raw_blake3: None,
        detail_code: detail,
    });
}

/// Emit the parsed-canonical-book data-frame observation for one instrument.
#[allow(clippy::too_many_arguments)]
pub fn emit_parsed_data_audit(
    audit: &Option<AuditFn>,
    venue: &str,
    connection_id: &str,
    role: ConnectionRole,
    generation: u64,
    instrument: &str,
    source_event_time_ns: Option<i128>,
    receive: SocketReceiveStamp,
    parse_done_monotonic_ns: u128,
    raw_len: u64,
) {
    let Some(sink) = audit else { return };
    sink(TransportObservation {
        venue_code: venue.into(),
        instrument: Some(instrument.into()),
        connection_id: connection_id.into(),
        role,
        generation,
        kind: TransportEventKind::DataFrameReceived,
        source_event_time_ns,
        cursor: None,
        receive: Some(receive),
        parse_done_monotonic_ns: Some(parse_done_monotonic_ns),
        raw_len: Some(raw_len),
        raw_blake3: None,
        detail_code: Some("parsed_canonical_book".into()),
    });
}

/// Map a book callback action to audit emission plus an optional session end.
#[allow(clippy::too_many_arguments)]
pub fn finish_book_action_with_audit(
    audit: &Option<AuditFn>,
    venue: &str,
    connection_id: &str,
    role: ConnectionRole,
    generation: u64,
    instrument: &str,
    source_event_time_ns: Option<i128>,
    receive: SocketReceiveStamp,
    parse_done_monotonic_ns: u128,
    raw_len: u64,
    action: BookAction,
) -> Option<SessionEnd> {
    match action {
        BookAction::Publish => {
            emit_parsed_data_audit(
                audit,
                venue,
                connection_id,
                role,
                generation,
                instrument,
                source_event_time_ns,
                receive,
                parse_done_monotonic_ns,
                raw_len,
            );
            None
        }
        BookAction::Drop => None,
        BookAction::SequenceGap => {
            emit_audit(
                audit,
                venue,
                connection_id,
                role,
                generation,
                TransportEventKind::SequenceGap,
                Some(instrument.into()),
                Some(receive),
                Some("book_action_sequence_gap".into()),
            );
            Some(SessionEnd::Gap)
        }
        BookAction::FanoutUnavailable(reason) => {
            emit_audit(
                audit,
                venue,
                connection_id,
                role,
                generation,
                TransportEventKind::QueueBlocked,
                Some(instrument.into()),
                Some(receive),
                Some(reason.audit_detail().into()),
            );
            Some(SessionEnd::Backpressure(reason))
        }
    }
}

/// Diff desired instrument set vs already-subscribed; return symbols to add.
pub fn pending_subscribes(
    desired: &Mutex<HashSet<String>>,
    already: &HashSet<String>,
) -> Vec<String> {
    let guard = desired.lock().unwrap_or_else(|e| e.into_inner());
    guard
        .iter()
        .filter(|c| !already.contains(*c))
        .cloned()
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_doubles_until_healthy_reset() {
        assert_eq!(
            reconnect_backoff_after_disconnect(Duration::from_secs(1), 400, 100, 5_000),
            800
        );
        assert_eq!(
            reconnect_backoff_after_disconnect(Duration::from_secs(3), 4_000, 100, 5_000),
            5_000
        );
        assert_eq!(
            reconnect_backoff_after_disconnect(
                Duration::from_secs(BACKOFF_HEALTHY_RESET_SECS),
                4_000,
                100,
                5_000
            ),
            100
        );
        assert!(backoff_resets_after_healthy(BACKOFF_HEALTHY_RESET_SECS));
        assert!(!backoff_resets_after_healthy(
            BACKOFF_HEALTHY_RESET_SECS - 1
        ));
    }

    #[test]
    fn reconnect_backoff_step_uses_exact_healthy_reset_boundary() {
        assert_eq!(
            reconnect_backoff_step(Duration::from_secs(10), 5_000, 100, 5_000),
            ReconnectBackoffStep {
                delay_ms: 100,
                next_backoff_ms: 200,
            }
        );
        assert_eq!(
            reconnect_backoff_step(
                Duration::from_secs(10) - Duration::from_nanos(1),
                5_000,
                100,
                5_000,
            ),
            ReconnectBackoffStep {
                delay_ms: 5_000,
                next_backoff_ms: 5_000,
            }
        );
    }

    #[test]
    fn reconnect_backoff_step_preserves_initial_delay_and_advances_state() {
        let first = reconnect_backoff_step(Duration::from_secs(1), 100, 100, 5_000);
        assert_eq!(
            first,
            ReconnectBackoffStep {
                delay_ms: 100,
                next_backoff_ms: 200,
            }
        );

        let second =
            reconnect_backoff_step(Duration::from_secs(1), first.next_backoff_ms, 100, 5_000);
        assert_eq!(
            second,
            ReconnectBackoffStep {
                delay_ms: 200,
                next_backoff_ms: 400,
            }
        );

        let reset =
            reconnect_backoff_step(Duration::from_secs(10), second.next_backoff_ms, 100, 5_000);
        assert_eq!(
            reset,
            ReconnectBackoffStep {
                delay_ms: 100,
                next_backoff_ms: 200,
            }
        );
        assert_eq!(
            reconnect_backoff_step(Duration::from_secs(1), reset.next_backoff_ms, 100, 5_000,),
            ReconnectBackoffStep {
                delay_ms: 200,
                next_backoff_ms: 400,
            }
        );
    }

    #[test]
    fn reconnect_backoff_step_saturates_before_applying_maximum() {
        assert_eq!(
            reconnect_backoff_step(Duration::ZERO, u64::MAX, 100, u64::MAX),
            ReconnectBackoffStep {
                delay_ms: u64::MAX,
                next_backoff_ms: u64::MAX,
            }
        );
        assert_eq!(
            reconnect_backoff_step(Duration::ZERO, 4_000, 100, 5_000),
            ReconnectBackoffStep {
                delay_ms: 4_000,
                next_backoff_ms: 5_000,
            }
        );
    }

    #[test]
    fn generation_epoch_fences_stale_messages() {
        let active = BookGenerationEpoch(3);
        assert!(accept_generation(active, BookGenerationEpoch(3)));
        assert!(!accept_generation(active, BookGenerationEpoch(2)));
        assert_eq!(
            BookGenerationEpoch(u64::MAX).next(),
            BookGenerationEpoch(u64::MAX)
        );
    }

    #[test]
    fn pending_subscribes_returns_only_missing_symbols() {
        let desired = Mutex::new(HashSet::from(["a".to_string(), "b".to_string()]));
        let mut already = HashSet::new();
        already.insert("a".to_string());
        let mut pending = pending_subscribes(&desired, &already);
        pending.sort();
        assert_eq!(pending, vec!["b".to_string()]);
    }
}
