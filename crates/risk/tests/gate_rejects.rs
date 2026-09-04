//! RiskGate rejection matrix (M0): allowlist, health, depth, notional, exposure.

use risk::{
    BookHealth, GateDecision, LegSide, RejectReason, RiskCheckInput, RiskGate, RiskLimits,
    DEFAULT_MAX_RISK_NOTIONAL_USD,
};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

fn gate() -> RiskGate {
    RiskGate::with_production_limits()
}

fn base() -> RiskCheckInput {
    RiskCheckInput::healthy_allowlisted_baseline()
}

fn assert_reject(decision: GateDecision, pred: impl FnOnce(&RejectReason) -> bool) {
    match decision {
        GateDecision::Reject { reason } => assert!(pred(&reason), "unexpected reason: {reason:?}"),
        GateDecision::Allow => panic!("expected reject, got Allow"),
    }
}

// ---------------------------------------------------------------------------
// Allowlist
// ---------------------------------------------------------------------------

#[test]
fn rejects_non_allowlist_venue_a() {
    let mut input = base();
    input.venue_a = "binance".into();
    input.venue_a_allowed = false;
    assert_reject(
        gate().check(&input),
        |r| matches!(r, RejectReason::NonAllowlistVenue { venue } if venue == "binance"),
    );
}

#[test]
fn rejects_non_allowlist_venue_b() {
    let mut input = base();
    input.venue_b = "unknown_venue".into();
    input.venue_b_allowed = false;
    assert_reject(
        gate().check(&input),
        |r| matches!(r, RejectReason::NonAllowlistVenue { venue } if venue == "unknown_venue"),
    );
}

#[test]
fn rejects_non_allowlist_ticker() {
    let mut input = base();
    input.ticker = "FAKE".into();
    input.ticker_allowed = false;
    assert_reject(
        gate().check(&input),
        |r| matches!(r, RejectReason::NonAllowlistTicker { ticker } if ticker == "FAKE"),
    );
}

#[test]
fn rejects_non_allowlist_pair() {
    let mut input = base();
    input.pair_allowed = false;
    assert_reject(gate().check(&input), |r| {
        matches!(r, RejectReason::NonAllowlistPair)
    });
}

// ---------------------------------------------------------------------------
// Stale / gap / unknown source time / unhealthy FX
// ---------------------------------------------------------------------------

#[test]
fn rejects_stale_book() {
    let mut input = base();
    input.book_a_health = BookHealth::Stale;
    assert_reject(gate().check(&input), |r| {
        matches!(r, RejectReason::StaleBook { side: LegSide::A })
    });
}

#[test]
fn rejects_sequence_gap() {
    let mut input = base();
    input.has_sequence_gap_b = true;
    assert_reject(gate().check(&input), |r| {
        matches!(r, RejectReason::SequenceGap { side: LegSide::B })
    });
}

#[test]
fn rejects_unknown_source_time() {
    let mut input = base();
    input.source_time_known_a = false;
    assert_reject(gate().check(&input), |r| {
        matches!(r, RejectReason::UnknownSourceTime { side: LegSide::A })
    });
}

#[test]
fn rejects_unhealthy_fx() {
    let mut input = base();
    input.fx_healthy = false;
    assert_reject(gate().check(&input), |r| {
        matches!(r, RejectReason::UnhealthyFx)
    });
}

#[test]
fn rejects_venue_down() {
    let mut input = base();
    input.book_b_health = BookHealth::Down;
    assert_reject(gate().check(&input), |r| {
        matches!(r, RejectReason::VenueDown { side: LegSide::B })
    });
}

// ---------------------------------------------------------------------------
// Below threshold / insufficient depth
// ---------------------------------------------------------------------------

#[test]
fn rejects_below_threshold() {
    let limits = RiskLimits {
        min_net_edge_bps: dec!(5),
        ..RiskLimits::production()
    };
    let gate = RiskGate::new(limits);
    let mut input = base();
    input.net_edge_bps = dec!(4);
    assert_reject(gate.check(&input), |r| {
        matches!(
            r,
            RejectReason::BelowThreshold {
                net_edge_bps,
                min_net_edge_bps
            } if *net_edge_bps == dec!(4) && *min_net_edge_bps == dec!(5)
        )
    });
}

#[test]
fn rejects_insufficient_depth() {
    let mut input = base();
    input.insufficient_depth = true;
    assert_reject(gate().check(&input), |r| {
        matches!(r, RejectReason::InsufficientDepth)
    });
}

// ---------------------------------------------------------------------------
// > $50k notional
// ---------------------------------------------------------------------------

#[test]
fn rejects_notional_above_50k() {
    let mut input = base();
    input.risk_notional_usd = dec!(50000.01);
    assert_reject(gate().check(&input), |r| {
        matches!(
            r,
            RejectReason::NotionalExceedsCap {
                risk_notional_usd,
                max_usd
            } if *risk_notional_usd == dec!(50000.01)
                && *max_usd == Decimal::from(DEFAULT_MAX_RISK_NOTIONAL_USD)
        )
    });
}

#[test]
fn rejects_notional_far_above_50k() {
    let mut input = base();
    input.risk_notional_usd = dec!(100_000);
    assert_reject(gate().check(&input), |r| {
        matches!(r, RejectReason::NotionalExceedsCap { .. })
    });
}

#[test]
fn allows_notional_at_exactly_50k() {
    let mut input = base();
    input.risk_notional_usd = dec!(50_000);
    assert!(gate().check(&input).is_allow());
}

// ---------------------------------------------------------------------------
// Exposure limits
// ---------------------------------------------------------------------------

#[test]
fn rejects_exposure_notional_exceeded() {
    let mut input = base();
    input.current_leg_exposure_usd = dec!(50_000.01);
    assert_reject(gate().check(&input), |r| {
        matches!(r, RejectReason::ExposureNotionalExceeded { .. })
    });
}

#[test]
fn rejects_exposure_time_exceeded() {
    let mut input = base();
    input.current_leg_exposure_ms = 5_001;
    assert_reject(gate().check(&input), |r| {
        matches!(
            r,
            RejectReason::ExposureTimeExceeded {
                exposure_ms: 5001,
                max_ms: 5000
            }
        )
    });
}

// ---------------------------------------------------------------------------
// RiskEvent on reject
// ---------------------------------------------------------------------------

#[test]
fn reject_emits_replayable_risk_event() {
    let mut input = base();
    input.pair_allowed = false;
    let (decision, event) = gate().check_with_event(&input);
    assert!(decision.is_reject());
    let event = event.expect("RiskEvent required on reject");
    assert!(matches!(event.reason, RejectReason::NonAllowlistPair));
    assert_ne!(event.event_hash, [0u8; 32]);

    let (_, event2) = gate().check_with_event(&input);
    assert_eq!(event.event_hash, event2.expect("event").event_hash);
}

#[test]
fn allow_emits_no_risk_event() {
    let input = base();
    let (decision, event) = gate().check_with_event(&input);
    assert!(decision.is_allow());
    assert!(event.is_none());
}
