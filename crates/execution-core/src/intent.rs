//! Order intent domain model (M0: no live credentials).
//!
//! Intents are produced by strategy/simulation and must pass [`risk::RiskGate`]
//! before any [`crate::port::ExecutionPort`] call.

use core_domain::ids::{DomainOrder, OpportunityId, PairId, StateId};
use core_domain::Direction;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// Stable intent identity (blake3 digest).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct IntentId(pub [u8; 32]);

impl IntentId {
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    pub fn to_bytes(self) -> [u8; 32] {
        self.0
    }

    /// Deterministic id from domain parts.
    pub fn compute(
        pair_id: &PairId,
        state_id: &StateId,
        direction: Direction,
        risk_notional_usd_le: &[u8],
    ) -> Self {
        Self(core_domain::domain_hash(&[
            b"order_intent_id",
            pair_id.as_bytes().as_slice(),
            state_id.as_bytes().as_slice(),
            &[direction.sort_key()],
            risk_notional_usd_le,
        ]))
    }
}

/// Dual-leg order intent after risk gate (domain model only — not live auth).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderIntent {
    pub intent_id: IntentId,
    pub domain_order: DomainOrder,
    pub pair_id: PairId,
    pub state_id: StateId,
    pub opportunity_id: Option<OpportunityId>,
    pub direction: Direction,
    /// Actual risk notional from cumulative L2 (feeds RiskGate).
    pub risk_notional_usd: Decimal,
    pub common_canonical_qty: Decimal,
    /// True when this intent already passed RiskGate::check → Allow.
    pub risk_approved: bool,
}

/// Acknowledgement returned by an ExecutionPort (never a live exchange ack).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionAck {
    pub intent_id: IntentId,
    pub status: AckStatus,
    /// Simulated or wall clock at ack (ns); Null uses 0.
    pub ack_time_ns: i128,
}

/// Port-level outcome. No live order IDs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum AckStatus {
    /// Intent recorded / accepted by the port (Null: noop log; Sim: queued).
    Accepted,
    /// Port refused (e.g. not risk-approved, or sim fault).
    Rejected { message: String },
    /// Explicit no-op (monitor NullExecution path).
    Noop,
}

/// Execution port errors (transport / internal — not venue auth).
#[derive(Debug, thiserror::Error, Clone, PartialEq, Eq)]
pub enum ExecutionError {
    #[error("intent not risk-approved")]
    NotRiskApproved,
    #[error("execution disabled: {0}")]
    Disabled(&'static str),
    #[error("simulation fault: {0}")]
    SimFault(String),
}

pub type ExecutionResult<T> = Result<T, ExecutionError>;
