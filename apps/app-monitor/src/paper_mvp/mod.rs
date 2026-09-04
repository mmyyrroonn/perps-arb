use crate::paper_clock::{bootstrap_clock, ClockStatus, ClockSupervisor};
use crate::paper_engine::{EnginePulse, PaperStrategyEngine};
use crate::paper_public::{PaperBookEvent, PaperBookRole, PaperPublicSources};
use crate::public_path::load_transport_audit_runtime_config;
use anyhow::{Context, Result};
use paper_mvp::{
    AcceptanceState, BookIngress, ClockAcceptanceEvidence, ClockCalibrationRecord, EffectiveConfig,
    FxIngress, HealthRollupRecord, MonotonicNs, PaperExecutionPort, PaperLedger, PaperMvpConfig,
    PaperMvpService, PaperReportBuilder, RunSpec, ScopeKey, Ticker, TimerEvent, TrustIngress,
    Venue,
};
use paper_mvp::{BookRebuildIngress, BookUpdate, FxBbo, FxPair, StateVersion, TrustKey};
use rust_decimal::Decimal;
use std::collections::{BTreeMap, BTreeSet};
use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::time::MissedTickBehavior;
use venue_api::{ConnectionRole, TransportEventKind, TransportObservation};

// ---------------------------------------------------------------------------
// Module layout (T18 split of the former monolith; pure moves). Submodules
// inherit this import block via `use super::*;`, and glob re-exports keep
// every public item at its original `app_monitor::paper_mvp::X` path.
// ---------------------------------------------------------------------------

mod coordinator_worker;
mod fx;
mod helpers;
mod ingress;
mod run_loop;
mod runtime;
mod shadow_trust;
mod ws_continuity;

pub use self::fx::*;
pub use self::helpers::*;
pub use self::ingress::*;
pub use self::run_loop::*;
pub use self::runtime::*;
pub use self::shadow_trust::*;
pub use self::ws_continuity::*;

#[cfg(test)]
mod tests_loop_lag;

#[cfg(test)]
mod tests_shutdown;
