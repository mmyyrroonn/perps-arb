//! Risk domain model and RiskGate for M0 simulation.
//!
//! Fail-closed pre-trade checks for allowlist, book/FX health, depth, notional
//! caps, and exposure limits. All rejects emit replayable [`RiskEvent`]s.
//!
//! No live trading, signing, or private venue endpoints.

pub mod gate;
pub mod limits;

pub use gate::{GateDecision, LegSide, RejectReason, RiskCheckInput, RiskEvent, RiskGate};
pub use venue_api::BookHealth;

pub use limits::{
    RiskLimits, DEFAULT_MAX_LEG_EXPOSURE_MS, DEFAULT_MAX_LEG_EXPOSURE_USD,
    DEFAULT_MAX_RISK_NOTIONAL_USD,
};
