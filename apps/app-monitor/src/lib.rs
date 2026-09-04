//! perps-monitor library surface (monitor-only process helpers).
//!
//! Execution module boundary: only [`execution::default_port`] is allowed,
//! and it returns [`execution_core::NullExecution`].

pub mod derived_dispatch;
pub mod derived_worker;
pub mod execution;
pub mod fixture;
pub mod instrument_identity;
pub mod live_fx;
pub mod paper_clock;
pub mod paper_engine;
pub mod paper_mvp;
pub mod paper_public;
pub mod public_path;
pub mod run_manifest;
pub mod venue_endpoints;

pub use execution::default_port;
pub use fixture::{
    evaluation_config_hash, load_structural_config_parts, production_evaluation_policy,
    structural_config_hash, structural_config_hash_from_dir, synthetic_root_input,
    validate_runtime_simulation_policy, StructuralConfigParts, STRUCTURAL_CONFIG_DOMAIN,
};
pub use public_path::{
    load_transport_audit_runtime_config, parse_duration_arg, ContinuousReadyTracker,
    FreshnessConfig, FreshnessSupervisor, PublicConstructionGraph, ReadinessConfig,
    TransportAuditRuntimeConfig, CORE_PAIRS, CORE_VENUE_CODES, M0_TICKERS,
};
pub use run_manifest::{write_run_manifest, MonitorRunManifest};
