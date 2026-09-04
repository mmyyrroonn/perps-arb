//! ExecutionPort trait — M0 concrete ports are Null and Sim only.

use async_trait::async_trait;

use crate::intent::{ExecutionAck, ExecutionResult, OrderIntent};

/// Port for post-RiskGate order intents.
///
/// M0 implementations:
/// - [`crate::null::NullExecution`] — monitor default; records nothing live
/// - [`crate::sim::SimExecution`] — simulation / replay only
///
/// No live, signing, or private-endpoint implementations exist in this crate.
#[async_trait]
pub trait ExecutionPort: Send + Sync {
    async fn execute(&self, intent: OrderIntent) -> ExecutionResult<ExecutionAck>;
}
