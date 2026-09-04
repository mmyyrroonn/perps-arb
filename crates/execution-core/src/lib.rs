//! Execution domain: OrderIntent + ExecutionPort (Null / Sim only).
//!
//! M0 boundary:
//! - Concrete ports: [`NullExecution`], [`SimExecution`]
//! - `app-monitor` must construct only [`NullExecution`] via its
//!   `execution::default_port()` module boundary
//! - No live adapters, signing, private streams, or API keys

pub mod intent;
pub mod null;
pub mod port;
pub mod sim;

pub use intent::{AckStatus, ExecutionAck, ExecutionError, ExecutionResult, IntentId, OrderIntent};
pub use null::NullExecution;
pub use port::ExecutionPort;
pub use sim::SimExecution;

/// Compile-time inventory of M0 execution port types (no live variants).
pub const M0_PORT_KINDS: &[&str] = &["NullExecution", "SimExecution"];
