//! NullExecution — the only port constructible by app-monitor.

use async_trait::async_trait;

use crate::intent::{AckStatus, ExecutionAck, ExecutionError, ExecutionResult, OrderIntent};
use crate::port::ExecutionPort;

/// Monitor-safe execution port: accepts risk-approved intents as `Noop`.
///
/// Never contacts venues, never signs, never holds credentials.
#[derive(Clone, Copy, Debug, Default)]
pub struct NullExecution;

impl NullExecution {
    pub fn new() -> Self {
        Self
    }
}

#[async_trait]
impl ExecutionPort for NullExecution {
    async fn execute(&self, intent: OrderIntent) -> ExecutionResult<ExecutionAck> {
        if !intent.risk_approved {
            return Err(ExecutionError::NotRiskApproved);
        }
        Ok(ExecutionAck {
            intent_id: intent.intent_id,
            status: AckStatus::Noop,
            ack_time_ns: 0,
        })
    }
}
