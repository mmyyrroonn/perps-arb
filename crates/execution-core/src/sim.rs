//! SimExecution — simulation / replay clock only (no live venue).

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Mutex;

use async_trait::async_trait;

use crate::intent::{
    AckStatus, ExecutionAck, ExecutionError, ExecutionResult, IntentId, OrderIntent,
};
use crate::port::ExecutionPort;

/// Simulated execution port with a controllable monotonic clock (ns).
///
/// Used by replay / paper-simulation paths. Not linked as monitor default.
#[derive(Debug)]
pub struct SimExecution {
    /// Simulated time in nanoseconds (monotonic for determinism).
    clock_ns: AtomicI64,
    /// Last accepted intent ids (for simple idempotency in tests).
    accepted: Mutex<Vec<IntentId>>,
}

impl SimExecution {
    pub fn new(initial_clock_ns: i64) -> Self {
        Self {
            clock_ns: AtomicI64::new(initial_clock_ns),
            accepted: Mutex::new(Vec::new()),
        }
    }

    /// Current simulated clock (ns).
    pub fn now_ns(&self) -> i64 {
        self.clock_ns.load(Ordering::SeqCst)
    }

    /// Advance simulated clock by `delta_ns` (must be non-negative).
    pub fn advance_ns(&self, delta_ns: i64) {
        if delta_ns > 0 {
            self.clock_ns.fetch_add(delta_ns, Ordering::SeqCst);
        }
    }

    /// Set absolute simulated time.
    pub fn set_clock_ns(&self, t: i64) {
        self.clock_ns.store(t, Ordering::SeqCst);
    }

    pub fn accepted_count(&self) -> usize {
        self.accepted.lock().expect("accepted lock").len()
    }
}

impl Default for SimExecution {
    fn default() -> Self {
        Self::new(0)
    }
}

#[async_trait]
impl ExecutionPort for SimExecution {
    async fn execute(&self, intent: OrderIntent) -> ExecutionResult<ExecutionAck> {
        if !intent.risk_approved {
            return Err(ExecutionError::NotRiskApproved);
        }
        let t = self.now_ns() as i128;
        self.accepted
            .lock()
            .map_err(|_| ExecutionError::SimFault("accepted lock poisoned".into()))?
            .push(intent.intent_id);
        Ok(ExecutionAck {
            intent_id: intent.intent_id,
            status: AckStatus::Accepted,
            ack_time_ns: t,
        })
    }
}
