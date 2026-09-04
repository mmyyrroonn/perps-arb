//! RiskGate: fail-closed pre-trade checks for simulated OrderIntents.
//!
//! All rejects produce a replayable [`RiskEvent`]. No live trading.

use core_domain::domain_hash;
use core_domain::ids::{DomainOrder, PairId};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use venue_api::BookHealth;

use crate::limits::RiskLimits;

/// Why RiskGate refused an intent (M0 rejection matrix).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RejectReason {
    /// Venue code not on the configured allowlist.
    NonAllowlistVenue { venue: String },
    /// Ticker / instrument not on the configured allowlist.
    NonAllowlistTicker { ticker: String },
    /// Venue pair not on the configured pair allowlist.
    NonAllowlistPair,
    /// Book is stale (no-message age / health).
    StaleBook { side: LegSide },
    /// Sequence gap / continuity break on a book.
    SequenceGap { side: LegSide },
    /// Source time missing — cannot enter strict pricing.
    UnknownSourceTime { side: LegSide },
    /// FX mark unhealthy / Unpriced.
    UnhealthyFx,
    /// Net edge below configured minimum threshold.
    BelowThreshold {
        net_edge_bps: Decimal,
        min_net_edge_bps: Decimal,
    },
    /// Cumulative L2 depth insufficient for target bucket.
    InsufficientDepth,
    /// `risk_notional_usd` exceeds hard cap (M0: $50k).
    NotionalExceedsCap {
        risk_notional_usd: Decimal,
        max_usd: Decimal,
    },
    /// Current single-leg naked notional exceeds limit.
    ExposureNotionalExceeded {
        exposure_usd: Decimal,
        max_usd: Decimal,
    },
    /// Current single-leg naked age exceeds limit.
    ExposureTimeExceeded { exposure_ms: u64, max_ms: u64 },
    /// Lot / hedge sizing failed (unhedgeable).
    UnhedgeableLot,
    /// Unit / Decimal / lot normalization invariant broken.
    NormalizationInvariantViolation,
    /// Second leg rejected (in-flight / sim fault).
    SecondLegReject,
    /// Price protection band failed.
    PriceProtectionFailed,
    /// Venue connectivity down.
    VenueDown { side: LegSide },
}

/// Which leg of a two-venue pair triggered a health reject.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum LegSide {
    A,
    B,
    Both,
}

/// Gate outcome: allow through to ExecutionPort, or reject with reason.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum GateDecision {
    Allow,
    Reject { reason: RejectReason },
}

impl GateDecision {
    pub fn is_allow(&self) -> bool {
        matches!(self, GateDecision::Allow)
    }

    pub fn is_reject(&self) -> bool {
        matches!(self, GateDecision::Reject { .. })
    }

    pub fn reject_reason(&self) -> Option<&RejectReason> {
        match self {
            GateDecision::Reject { reason } => Some(reason),
            GateDecision::Allow => None,
        }
    }
}

/// Replayable risk reject event (stage 60).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RiskEvent {
    pub domain_order: DomainOrder,
    pub pair_id: Option<PairId>,
    pub reason: RejectReason,
    /// Blake3 domain hash of the stable reject payload for determinism checks.
    pub event_hash: [u8; 32],
}

impl RiskEvent {
    pub fn new(domain_order: DomainOrder, pair_id: Option<PairId>, reason: RejectReason) -> Self {
        let reason_tag = reason_stable_tag(&reason);
        let root_le = domain_order.root_ingest_seq.to_le_bytes();
        let pair_bytes = pair_id.map(|p| p.to_bytes());
        let mut parts: Vec<&[u8]> = vec![b"risk_event", &root_le, reason_tag.as_bytes()];
        if let Some(ref pb) = pair_bytes {
            parts.push(pb.as_slice());
        }
        let event_hash = domain_hash(&parts);
        Self {
            domain_order,
            pair_id,
            reason,
            event_hash,
        }
    }
}

fn reason_stable_tag(r: &RejectReason) -> &'static str {
    match r {
        RejectReason::NonAllowlistVenue { .. } => "non_allowlist_venue",
        RejectReason::NonAllowlistTicker { .. } => "non_allowlist_ticker",
        RejectReason::NonAllowlistPair => "non_allowlist_pair",
        RejectReason::StaleBook { .. } => "stale_book",
        RejectReason::SequenceGap { .. } => "sequence_gap",
        RejectReason::UnknownSourceTime { .. } => "unknown_source_time",
        RejectReason::UnhealthyFx => "unhealthy_fx",
        RejectReason::BelowThreshold { .. } => "below_threshold",
        RejectReason::InsufficientDepth => "insufficient_depth",
        RejectReason::NotionalExceedsCap { .. } => "notional_exceeds_cap",
        RejectReason::ExposureNotionalExceeded { .. } => "exposure_notional_exceeded",
        RejectReason::ExposureTimeExceeded { .. } => "exposure_time_exceeded",
        RejectReason::UnhedgeableLot => "unhedgeable_lot",
        RejectReason::NormalizationInvariantViolation => "normalization_invariant",
        RejectReason::SecondLegReject => "second_leg_reject",
        RejectReason::PriceProtectionFailed => "price_protection_failed",
        RejectReason::VenueDown { .. } => "venue_down",
    }
}

/// Facts presented to RiskGate for a single intent check.
///
/// Callers pre-resolve allowlist and health; the gate does not load config itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RiskCheckInput {
    pub domain_order: DomainOrder,
    pub pair_id: Option<PairId>,

    // --- allowlist ---
    pub venue_a: String,
    pub venue_b: String,
    pub ticker: String,
    pub venue_a_allowed: bool,
    pub venue_b_allowed: bool,
    pub ticker_allowed: bool,
    pub pair_allowed: bool,

    // --- book / FX health ---
    pub book_a_health: BookHealth,
    pub book_b_health: BookHealth,
    pub has_sequence_gap_a: bool,
    pub has_sequence_gap_b: bool,
    pub source_time_known_a: bool,
    pub source_time_known_b: bool,
    pub fx_healthy: bool,

    // --- sizing / threshold ---
    pub risk_notional_usd: Decimal,
    pub insufficient_depth: bool,
    pub net_edge_bps: Decimal,
    pub unhedgeable_lot: bool,
    pub normalization_invariant_violation: bool,

    // --- current exposure (in-flight) ---
    pub current_leg_exposure_usd: Decimal,
    pub current_leg_exposure_ms: u64,

    // --- optional sim fault flags (execution-time) ---
    pub second_leg_reject: bool,
    pub price_protection_failed: bool,
}

impl RiskCheckInput {
    /// Healthy, allowlisted baseline for tests (must still set notional/edge).
    pub fn healthy_allowlisted_baseline() -> Self {
        Self {
            domain_order: DomainOrder::new(core_domain::IngestSeq(1), 60, 0),
            pair_id: None,
            venue_a: "hyperliquid_xyz".into(),
            venue_b: "lighter_standard".into(),
            ticker: "NVDA".into(),
            venue_a_allowed: true,
            venue_b_allowed: true,
            ticker_allowed: true,
            pair_allowed: true,
            book_a_health: BookHealth::Healthy,
            book_b_health: BookHealth::Healthy,
            has_sequence_gap_a: false,
            has_sequence_gap_b: false,
            source_time_known_a: true,
            source_time_known_b: true,
            fx_healthy: true,
            risk_notional_usd: Decimal::from(1_000u32),
            insufficient_depth: false,
            net_edge_bps: Decimal::from(10u32),
            unhedgeable_lot: false,
            normalization_invariant_violation: false,
            current_leg_exposure_usd: Decimal::ZERO,
            current_leg_exposure_ms: 0,
            second_leg_reject: false,
            price_protection_failed: false,
        }
    }
}

/// Fail-closed risk gate for simulated order intents.
#[derive(Clone, Debug)]
pub struct RiskGate {
    limits: RiskLimits,
}

impl RiskGate {
    pub fn new(limits: RiskLimits) -> Self {
        Self { limits }
    }

    pub fn with_production_limits() -> Self {
        Self::new(RiskLimits::production())
    }

    pub fn limits(&self) -> &RiskLimits {
        &self.limits
    }

    /// Run all M0 reject checks in priority order. First failure wins.
    pub fn check(&self, input: &RiskCheckInput) -> GateDecision {
        // Allowlist
        if !input.venue_a_allowed {
            return GateDecision::Reject {
                reason: RejectReason::NonAllowlistVenue {
                    venue: input.venue_a.clone(),
                },
            };
        }
        if !input.venue_b_allowed {
            return GateDecision::Reject {
                reason: RejectReason::NonAllowlistVenue {
                    venue: input.venue_b.clone(),
                },
            };
        }
        if !input.ticker_allowed {
            return GateDecision::Reject {
                reason: RejectReason::NonAllowlistTicker {
                    ticker: input.ticker.clone(),
                },
            };
        }
        if !input.pair_allowed {
            return GateDecision::Reject {
                reason: RejectReason::NonAllowlistPair,
            };
        }

        // Book health / sequence / source time / venue down
        if let Some(d) = check_book_side(
            input.book_a_health,
            input.has_sequence_gap_a,
            input.source_time_known_a,
            LegSide::A,
        ) {
            return d;
        }
        if let Some(d) = check_book_side(
            input.book_b_health,
            input.has_sequence_gap_b,
            input.source_time_known_b,
            LegSide::B,
        ) {
            return d;
        }

        if !input.fx_healthy {
            return GateDecision::Reject {
                reason: RejectReason::UnhealthyFx,
            };
        }

        if input.normalization_invariant_violation {
            return GateDecision::Reject {
                reason: RejectReason::NormalizationInvariantViolation,
            };
        }
        if input.unhedgeable_lot {
            return GateDecision::Reject {
                reason: RejectReason::UnhedgeableLot,
            };
        }
        if input.insufficient_depth {
            return GateDecision::Reject {
                reason: RejectReason::InsufficientDepth,
            };
        }

        if input.net_edge_bps < self.limits.min_net_edge_bps {
            return GateDecision::Reject {
                reason: RejectReason::BelowThreshold {
                    net_edge_bps: input.net_edge_bps,
                    min_net_edge_bps: self.limits.min_net_edge_bps,
                },
            };
        }

        // Hard notional cap (M0: $50k); allow equality, reject strictly greater.
        if input.risk_notional_usd > self.limits.max_risk_notional_usd {
            return GateDecision::Reject {
                reason: RejectReason::NotionalExceedsCap {
                    risk_notional_usd: input.risk_notional_usd,
                    max_usd: self.limits.max_risk_notional_usd,
                },
            };
        }

        // Exposure limits
        if input.current_leg_exposure_usd > self.limits.max_leg_exposure_usd {
            return GateDecision::Reject {
                reason: RejectReason::ExposureNotionalExceeded {
                    exposure_usd: input.current_leg_exposure_usd,
                    max_usd: self.limits.max_leg_exposure_usd,
                },
            };
        }
        if input.current_leg_exposure_ms > self.limits.max_leg_exposure_ms {
            return GateDecision::Reject {
                reason: RejectReason::ExposureTimeExceeded {
                    exposure_ms: input.current_leg_exposure_ms,
                    max_ms: self.limits.max_leg_exposure_ms,
                },
            };
        }

        // In-flight / sim fault flags
        if input.price_protection_failed {
            return GateDecision::Reject {
                reason: RejectReason::PriceProtectionFailed,
            };
        }
        if input.second_leg_reject {
            return GateDecision::Reject {
                reason: RejectReason::SecondLegReject,
            };
        }

        GateDecision::Allow
    }

    /// Check and, on reject, build a replayable [`RiskEvent`].
    pub fn check_with_event(&self, input: &RiskCheckInput) -> (GateDecision, Option<RiskEvent>) {
        let decision = self.check(input);
        let event = match &decision {
            GateDecision::Reject { reason } => Some(RiskEvent::new(
                input.domain_order,
                input.pair_id,
                reason.clone(),
            )),
            GateDecision::Allow => None,
        };
        (decision, event)
    }
}

fn check_book_side(
    health: BookHealth,
    has_gap: bool,
    source_time_known: bool,
    side: LegSide,
) -> Option<GateDecision> {
    if matches!(health, BookHealth::Down) {
        return Some(GateDecision::Reject {
            reason: RejectReason::VenueDown { side },
        });
    }
    if has_gap || matches!(health, BookHealth::Invalid | BookHealth::Rebuilding) {
        return Some(GateDecision::Reject {
            reason: RejectReason::SequenceGap { side },
        });
    }
    if matches!(health, BookHealth::Stale) {
        return Some(GateDecision::Reject {
            reason: RejectReason::StaleBook { side },
        });
    }
    if !health.is_strict_usable() {
        // Initializing / Buffering / Snapshotting / ReplayingBuffered → recovery
        return Some(GateDecision::Reject {
            reason: RejectReason::SequenceGap { side },
        });
    }
    if !source_time_known {
        return Some(GateDecision::Reject {
            reason: RejectReason::UnknownSourceTime { side },
        });
    }
    None
}

#[cfg(test)]
mod unit_tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn production_allows_healthy_1k() {
        let gate = RiskGate::with_production_limits();
        let input = RiskCheckInput::healthy_allowlisted_baseline();
        assert!(gate.check(&input).is_allow());
    }

    #[test]
    fn equal_50k_notional_is_allowed() {
        let gate = RiskGate::with_production_limits();
        let mut input = RiskCheckInput::healthy_allowlisted_baseline();
        input.risk_notional_usd = dec!(50000);
        assert!(gate.check(&input).is_allow());
    }
}
