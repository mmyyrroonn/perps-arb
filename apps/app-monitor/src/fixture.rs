//! Synthetic/fixture pipeline inputs + structural / evaluation config hashes.
//!
//! Structural hash (V7 Phase 8) covers instrument metadata, pair allowlist, fees,
//! venue endpoint/schema/sequence, runtime listing metadata (via metadata version),
//! FX, simulation horizon/exit tolerance/latency/fill/failure/recovery/price
//! protection/seed/cost formula.
//!
//! Evaluation-only fields use an independent hash and never enter DataCohort.

use core_domain::hash::domain_hash;
use core_domain::ids::{CanonicalInstrumentId, PairId, VenueId};
use core_domain::{Direction, TargetBucketUsd};
use instrument_registry::InstrumentRegistry;
use opportunity_engine::{
    BookStateFact, OpportunityScopeFact, RootPipelineInput, ScopeDomainFacts, VenueHealthFact,
};
use reference_fx::ReferenceFxConfig;
use simulation::{EvaluationPolicy, StructuralSimulationPolicy};
use std::path::Path;

/// Domain tag for structural config composition (bump when field set changes).
pub const STRUCTURAL_CONFIG_DOMAIN: &[u8] = b"structural_config_v2";

/// Fail closed unless the runtime simulation policy is the exact supported production contract.
pub fn validate_runtime_simulation_policy(
    policy: &StructuralSimulationPolicy,
) -> Result<(), String> {
    let expected = StructuralSimulationPolicy::production();
    macro_rules! require_field {
        ($field:ident) => {
            if policy.$field != expected.$field {
                return Err(format!(
                    "runtime simulation policy mismatch: {} expected {:?}, got {:?}",
                    stringify!($field),
                    expected.$field,
                    policy.$field
                ));
            }
        };
    }

    require_field!(simulation_horizon_ms);
    require_field!(exit_lookup_tolerance_ms);
    require_field!(venue_latency_model_versions);
    require_field!(venue_taker_latency_ms);
    require_field!(fill_model_version);
    require_field!(failure_scenario_set_version);
    require_field!(recovery_policy_version);
    require_field!(price_protection_rules);
    require_field!(seed_derivation_version);
    require_field!(cost_observation_formula_version);
    Ok(())
}

/// Inputs that compose the run-level structural config hash.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StructuralConfigParts {
    pub instrument_metadata_version: String,
    pub fee_version: String,
    pub venue_structural_version: String,
    pub fx_structural_hash: [u8; 32],
    pub simulation_policy_hash: [u8; 32],
}

impl StructuralConfigParts {
    /// Build from live registry + FX + simulation policy objects.
    pub fn from_components(
        registry: &InstrumentRegistry,
        fx: &ReferenceFxConfig,
        sim: &StructuralSimulationPolicy,
    ) -> Self {
        Self {
            instrument_metadata_version: registry.metadata_version().to_string(),
            fee_version: registry.fee_version().to_string(),
            venue_structural_version: registry.venue_structural_version(),
            fx_structural_hash: fx.structural_hash(),
            simulation_policy_hash: sim.policy_hash(),
        }
    }

    /// Blake3 domain hash of all structural parts.
    pub fn hash(&self) -> [u8; 32] {
        domain_hash(&[
            STRUCTURAL_CONFIG_DOMAIN,
            self.instrument_metadata_version.as_bytes(),
            self.fee_version.as_bytes(),
            self.venue_structural_version.as_bytes(),
            &self.fx_structural_hash,
            &self.simulation_policy_hash,
        ])
    }
}

/// Load structural inputs from a config directory and return the structural hash.
pub fn load_structural_config_parts(config_dir: &Path) -> Result<StructuralConfigParts, String> {
    let registry = instrument_registry::load_registry_from_dir(config_dir)
        .map_err(|e| format!("load registry: {e}"))?;
    let fx_path = config_dir.join("reference_fx.toml");
    let fx = ReferenceFxConfig::load_from_path(&fx_path)
        .map_err(|e| format!("load reference_fx: {e}"))?;
    let sim_path = config_dir.join("simulation.toml");
    let sim = StructuralSimulationPolicy::load_from_path(&sim_path)
        .map_err(|e| format!("load simulation: {e}"))?;
    Ok(StructuralConfigParts::from_components(&registry, &fx, &sim))
}

/// Structural config hash from registry + FX + simulation policy.
pub fn structural_config_hash(
    registry: &InstrumentRegistry,
    fx: &ReferenceFxConfig,
    sim: &StructuralSimulationPolicy,
) -> [u8; 32] {
    StructuralConfigParts::from_components(registry, fx, sim).hash()
}

/// Convenience: load full structural hash from config directory.
pub fn structural_config_hash_from_dir(config_dir: &Path) -> Result<[u8; 32], String> {
    Ok(load_structural_config_parts(config_dir)?.hash())
}

/// Evaluation-only config hash (independent of structural / DataCohort).
pub fn evaluation_config_hash(policy: &EvaluationPolicy) -> [u8; 32] {
    policy.policy_hash()
}

/// Production evaluation policy (M0/M1 defaults).
pub fn production_evaluation_policy() -> EvaluationPolicy {
    EvaluationPolicy::production()
}

/// Deterministic synthetic root facts for fixture / dry pipeline paths.
///
/// Semantic content only: venues, books, scopes — no run_id / event_id / process times.
pub fn synthetic_root_input(
    root_ingest_seq: u64,
    structural_config_hash: [u8; 32],
    root_raw_segment_hash: [u8; 32],
) -> RootPipelineInput {
    let nvda = CanonicalInstrumentId::from_str("equity:US:NVDA");
    let mut input = RootPipelineInput::new(root_ingest_seq);
    input.structural_config_hash = structural_config_hash;
    input.root_raw_segment_hash = root_raw_segment_hash;

    input.venues = vec![
        VenueHealthFact::connected("hyperliquid_xyz"),
        VenueHealthFact::connected("lighter_standard"),
        VenueHealthFact::connected("grvt"),
        VenueHealthFact::connected("extended_direct"),
    ];

    input.books = vec![
        BookStateFact::healthy(nvda, "hyperliquid_xyz", 1, 1),
        BookStateFact::healthy(nvda, "lighter_standard", 1, 1),
        BookStateFact::healthy(nvda, "grvt", 1, 1),
        BookStateFact::healthy(nvda, "extended_direct", 1, 1),
    ];

    let pair = PairId::new(
        nvda,
        VenueId::from_str("hyperliquid_xyz"),
        VenueId::from_str("lighter_standard"),
    );
    input.scopes = vec![
        OpportunityScopeFact {
            instrument: nvda,
            pair_id: pair,
            direction: Direction::SellABuyB,
            target_bucket: TargetBucketUsd::U1k,
            facts: ScopeDomainFacts::synthetic("hyperliquid_xyz", "lighter_standard", "NVDA", 8),
        },
        OpportunityScopeFact {
            instrument: nvda,
            pair_id: pair,
            direction: Direction::SellBBuyA,
            target_bucket: TargetBucketUsd::U1k,
            facts: ScopeDomainFacts::synthetic("hyperliquid_xyz", "lighter_standard", "NVDA", 6),
        },
    ];

    input
}

#[cfg(test)]
mod tests {
    use super::*;
    use core_domain::{
        DataCohortId, DataCohortParts, EvaluationCohortId, EvaluationCohortParts, PairId,
        SessionClass, TargetBucketUsd,
    };
    use opportunity_engine::{compute_data_cohort, compute_evaluation_cohort, VersionField};
    use rust_decimal_macros::dec;
    use simulation::StructuralSimulationPolicy;

    type StructuralPartsMut = Box<dyn Fn(&mut StructuralConfigParts)>;
    type EvaluationMut = Box<dyn Fn(&mut EvaluationPolicy)>;
    type StructuralSimMut = Box<dyn Fn(&mut StructuralSimulationPolicy)>;

    fn workspace_config() -> std::path::PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config")
    }

    fn data_cohort_for(structural_hex: &str) -> DataCohortId {
        compute_data_cohort(&DataCohortParts {
            code_version: "0.1.0",
            structural_config_version: structural_hex,
            instrument_metadata_version: "meta-v1",
            fx_provider_version: "fx-v1",
            fee_version: "fee-v1",
            adapter_schema_versions: "adapter-v1",
            pair_id: PairId::from_bytes([1; 32]),
            direction: Direction::SellABuyB,
            target_bucket_usd: TargetBucketUsd::U1k,
            session_class: SessionClass::Regular,
        })
    }

    fn eval_cohort_for(data: DataCohortId, eval_hex: &str) -> EvaluationCohortId {
        compute_evaluation_cohort(&EvaluationCohortParts {
            data_cohort_id: data,
            cost_model_version: "cm-v1",
            evaluation_policy_version: eval_hex,
        })
    }

    #[test]
    fn load_workspace_config_structural_hash_is_stable() {
        let dir = workspace_config();
        let a = structural_config_hash_from_dir(&dir).expect("load a");
        let b = structural_config_hash_from_dir(&dir).expect("load b");
        assert_eq!(a, b);
        // Must not be the thin metadata+fee-only v1 domain tag.
        let registry = instrument_registry::load_registry_from_dir(&dir).unwrap();
        let thin = domain_hash(&[
            b"structural_config_v1",
            registry.metadata_version().as_bytes(),
            registry.fee_version().as_bytes(),
        ]);
        assert_ne!(
            a, thin,
            "v2 structural hash must expand beyond metadata+fee"
        );
    }

    #[test]
    fn production_sim_matches_workspace_toml() {
        let path = workspace_config().join("simulation.toml");
        let loaded = StructuralSimulationPolicy::load_from_path(&path).expect("sim toml");
        let prod = StructuralSimulationPolicy::production();
        assert_eq!(loaded.policy_hash(), prod.policy_hash());
    }

    #[test]
    fn table_structural_field_flips_change_structural_hash_and_data_cohort() {
        let base = StructuralConfigParts {
            instrument_metadata_version: "meta-v1".into(),
            fee_version: "fee-v1".into(),
            venue_structural_version: "venue-v1".into(),
            fx_structural_hash: [0x11; 32],
            simulation_policy_hash: [0x22; 32],
        };
        let base_h = base.hash();
        let base_hex = hex::encode(base_h);
        let base_data = data_cohort_for(&base_hex);
        let base_eval_h = evaluation_config_hash(&EvaluationPolicy::production());
        let base_eval_hex = hex::encode(base_eval_h);
        let base_eval_cohort = eval_cohort_for(base_data, &base_eval_hex);

        let cases: [(&str, StructuralPartsMut); 5] = [
            (
                "instrument_metadata_version",
                Box::new(|p| p.instrument_metadata_version = "meta-v2".into()),
            ),
            ("fee_version", Box::new(|p| p.fee_version = "fee-v2".into())),
            (
                "venue_structural_version",
                Box::new(|p| p.venue_structural_version = "venue-v2".into()),
            ),
            (
                "fx_structural_hash",
                Box::new(|p| p.fx_structural_hash = [0x33; 32]),
            ),
            (
                "simulation_policy_hash",
                Box::new(|p| p.simulation_policy_hash = [0x44; 32]),
            ),
        ];

        for (name, mutate) in cases {
            let mut flipped = base.clone();
            mutate(&mut flipped);
            let h = flipped.hash();
            assert_ne!(
                h, base_h,
                "structural field {name} must change structural hash"
            );
            let hex = hex::encode(h);
            let data = data_cohort_for(&hex);
            assert_ne!(
                data, base_data,
                "structural field {name} must change DataCohort"
            );
            // Evaluation policy unchanged → evaluation hash same, but cohort id
            // still changes because it embeds data_cohort_id.
            let eval_h = evaluation_config_hash(&EvaluationPolicy::production());
            assert_eq!(
                eval_h, base_eval_h,
                "eval policy hash independent of structural"
            );
            let eval_cohort = eval_cohort_for(data, &base_eval_hex);
            assert_ne!(
                eval_cohort, base_eval_cohort,
                "new data cohort implies new evaluation cohort embedding"
            );
            assert!(
                VersionField::StructuralConfig.terminates_root(),
                "structural flips terminate root"
            );
        }
    }

    #[test]
    fn table_evaluation_field_flips_only_change_evaluation_hash() {
        let structural = StructuralConfigParts {
            instrument_metadata_version: "meta-v1".into(),
            fee_version: "fee-v1".into(),
            venue_structural_version: "venue-v1".into(),
            fx_structural_hash: [0x11; 32],
            simulation_policy_hash: [0x22; 32],
        };
        let structural_h = structural.hash();
        let structural_hex = hex::encode(structural_h);
        let data = data_cohort_for(&structural_hex);

        let base_eval = EvaluationPolicy::production();
        let base_eval_h = evaluation_config_hash(&base_eval);
        let base_eval_cohort = eval_cohort_for(data, &hex::encode(base_eval_h));

        let cases: [(&str, EvaluationMut); 8] = [
            (
                "open_threshold_bps",
                Box::new(|p| p.open_threshold_bps = dec!(99)),
            ),
            (
                "close_hysteresis_bps",
                Box::new(|p| p.close_hysteresis_bps = dec!(7)),
            ),
            (
                "candidate_min_margin_bps",
                Box::new(|p| p.candidate_min_margin_bps = dec!(12)),
            ),
            (
                "open_threshold_formula_version",
                Box::new(|p| p.open_threshold_formula_version = "alt_formula_v2".into()),
            ),
            (
                "required_state_count",
                Box::new(|p| p.required_state_count = 50_000),
            ),
            (
                "required_valid_time_numer",
                Box::new(|p| p.required_valid_time_numer = 990),
            ),
            (
                "rebuild_acceptance_rules_version",
                Box::new(|p| p.rebuild_acceptance_rules_version = "rebuild_v2".into()),
            ),
            (
                "survivorship_thresholds_version",
                Box::new(|p| {
                    p.survivorship_thresholds_version = "surv_v2".into();
                    p.minimum_closed_segments = 10;
                }),
            ),
        ];

        for (name, mutate) in cases {
            let mut flipped = base_eval.clone();
            mutate(&mut flipped);
            let eval_h = evaluation_config_hash(&flipped);
            assert_ne!(
                eval_h, base_eval_h,
                "evaluation field {name} must change evaluation hash"
            );
            // Structural unchanged.
            assert_eq!(
                structural.hash(),
                structural_h,
                "evaluation field {name} must not touch structural hash"
            );
            let data2 = data_cohort_for(&structural_hex);
            assert_eq!(data2, data, "evaluation field {name} keeps DataCohort");
            let eval_cohort = eval_cohort_for(data2, &hex::encode(eval_h));
            assert_ne!(
                eval_cohort, base_eval_cohort,
                "evaluation field {name} must change EvaluationCohort"
            );
            assert!(
                VersionField::EvaluationPolicy.continues_root(),
                "eval-only flips continue root / segment split only"
            );
        }
    }

    #[test]
    fn sim_policy_field_table_changes_structural_composition() {
        let registry =
            instrument_registry::load_registry_from_dir(&workspace_config()).expect("registry");
        let fx = ReferenceFxConfig::load_from_path(workspace_config().join("reference_fx.toml"))
            .expect("fx");
        let base_sim = StructuralSimulationPolicy::production();
        let base_h = structural_config_hash(&registry, &fx, &base_sim);

        let cases: [(&str, StructuralSimMut); 8] = [
            (
                "simulation_horizon_ms",
                Box::new(|p| p.simulation_horizon_ms = 9_000),
            ),
            (
                "exit_lookup_tolerance_ms",
                Box::new(|p| p.exit_lookup_tolerance_ms = 2_000),
            ),
            (
                "venue_latency_model_versions",
                Box::new(|p| {
                    p.venue_latency_model_versions = "hyperliquid_xyz=hl_latency_v2".into()
                }),
            ),
            (
                "venue_taker_latency_ms",
                Box::new(|p| p.venue_taker_latency_ms = "hyperliquid_xyz=99".into()),
            ),
            (
                "fill_model_version",
                Box::new(|p| p.fill_model_version = "taker_taker_l2_v2".into()),
            ),
            (
                "failure_scenario_set_version",
                Box::new(|p| p.failure_scenario_set_version = "m0_v2".into()),
            ),
            (
                "recovery_policy_version",
                Box::new(|p| p.recovery_policy_version = "force_flat_v2".into()),
            ),
            (
                "seed_derivation_version",
                Box::new(|p| p.seed_derivation_version = "sample_id_blake3_v2".into()),
            ),
        ];

        for (name, mutate) in cases {
            let mut sim = base_sim.clone();
            mutate(&mut sim);
            let h = structural_config_hash(&registry, &fx, &sim);
            assert_ne!(
                h, base_h,
                "sim structural field {name} must change structural hash"
            );
            // Evaluation hash stays put.
            assert_eq!(
                evaluation_config_hash(&EvaluationPolicy::production()),
                evaluation_config_hash(&EvaluationPolicy::production())
            );
        }
    }

    #[test]
    fn fx_provider_flip_changes_structural_hash() {
        let registry =
            instrument_registry::load_registry_from_dir(&workspace_config()).expect("registry");
        let mut fx =
            ReferenceFxConfig::load_from_path(workspace_config().join("reference_fx.toml"))
                .expect("fx");
        let sim = StructuralSimulationPolicy::production();
        let base = structural_config_hash(&registry, &fx, &sim);
        fx.provider_version = "alt-provider-v2".into();
        fx.max_source_age_ms = 500;
        let flipped = structural_config_hash(&registry, &fx, &sim);
        assert_ne!(base, flipped);
    }

    #[test]
    fn venue_endpoint_flip_changes_structural_hash() {
        use instrument_registry::{
            compute_venue_structural_version, load_registry_from_dir, FeeTable, InstrumentRegistry,
        };

        let reg = load_registry_from_dir(&workspace_config()).expect("registry");
        let v1 = reg.venue_structural_version();
        let mut venues = reg.venues().to_vec();
        venues[0].ws_url = "wss://example.invalid/ws".into();
        let v2 = compute_venue_structural_version(&venues);
        assert_ne!(v1, v2);

        // Rebuild registry parts with flipped venue and compare composed hash.
        let fx = ReferenceFxConfig::load_from_path(workspace_config().join("reference_fx.toml"))
            .expect("fx");
        let sim = StructuralSimulationPolicy::production();
        let base = structural_config_hash(&reg, &fx, &sim);

        let flipped_reg = InstrumentRegistry::from_parts(
            reg.instruments().to_vec(),
            reg.listings().to_vec(),
            reg.pairs().to_vec(),
            FeeTable {
                fee_version: reg.fee_version().into(),
                venues: reg.fees().venues.clone(),
            },
            venues,
        )
        .expect("flipped registry");
        let flipped = structural_config_hash(&flipped_reg, &fx, &sim);
        assert_ne!(base, flipped);
    }

    #[test]
    fn runtime_simulation_policy_accepts_only_the_exact_production_contract() {
        validate_runtime_simulation_policy(&StructuralSimulationPolicy::production())
            .expect("exact production policy");

        let cases: [(&str, StructuralSimMut); 10] = [
            (
                "simulation_horizon_ms",
                Box::new(|p| p.simulation_horizon_ms += 1),
            ),
            (
                "exit_lookup_tolerance_ms",
                Box::new(|p| p.exit_lookup_tolerance_ms += 1),
            ),
            (
                "venue_latency_model_versions",
                Box::new(|p| p.venue_latency_model_versions.push_str(";test=v2")),
            ),
            (
                "venue_taker_latency_ms",
                Box::new(|p| p.venue_taker_latency_ms.push_str(";test=99")),
            ),
            (
                "fill_model_version",
                Box::new(|p| p.fill_model_version.push_str("-mutated")),
            ),
            (
                "failure_scenario_set_version",
                Box::new(|p| p.failure_scenario_set_version.push_str("-mutated")),
            ),
            (
                "recovery_policy_version",
                Box::new(|p| p.recovery_policy_version.push_str("-mutated")),
            ),
            (
                "price_protection_rules",
                Box::new(|p| p.price_protection_rules.push_str("-mutated")),
            ),
            (
                "seed_derivation_version",
                Box::new(|p| p.seed_derivation_version.push_str("-mutated")),
            ),
            (
                "cost_observation_formula_version",
                Box::new(|p| p.cost_observation_formula_version.push_str("-mutated")),
            ),
        ];

        for (field, mutate) in cases {
            let mut policy = StructuralSimulationPolicy::production();
            mutate(&mut policy);
            let error = validate_runtime_simulation_policy(&policy)
                .expect_err("mutated runtime policy must fail closed");
            assert!(
                error.to_string().contains(field),
                "error must identify {field}: {error}"
            );
        }
    }
}
