//! Monitor execution wiring — type-system boundary: NullExecution only.
//!
//! `SimExecution` is available in `execution-core` for replay/simulation apps
//! but must not be constructed here.

use execution_core::NullExecution;

/// Default execution port for the monitor binary.
///
/// Return type is concrete `NullExecution` (not a trait object) so the type
/// system prevents constructing `SimExecution` or any future live port on
/// this path.
pub fn default_port() -> NullExecution {
    NullExecution::new()
}
