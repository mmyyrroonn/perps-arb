//! Table-driven structural vs evaluation cohort/root switch tests (V7 Phase 8).

use core_domain::{
    DataCohortParts, Direction, EvaluationCohortParts, PairId, SessionClass, TargetBucketUsd,
};
use opportunity_engine::{
    cohort_transition_on_change, compute_data_cohort, compute_evaluation_cohort, CohortTransition,
    ConfigChangeKind, VersionField,
};
use simulation::{EvaluationPolicy, StructuralSimulationPolicy};

fn data_parts<'a>(
    structural: &'a str,
    fee: &'a str,
    fx: &'a str,
    meta: &'a str,
) -> DataCohortParts<'a> {
    DataCohortParts {
        code_version: "0.1.0",
        structural_config_version: structural,
        instrument_metadata_version: meta,
        fx_provider_version: fx,
        fee_version: fee,
        adapter_schema_versions: "adapter-v1",
        pair_id: PairId::from_bytes([7; 32]),
        direction: Direction::SellABuyB,
        target_bucket_usd: TargetBucketUsd::U1k,
        session_class: SessionClass::Regular,
    }
}

fn hex32(bytes: &[u8; 32]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[test]
fn table_structural_version_fields_terminate_root_and_new_data_cohort() {
    let base_struct = hex32(&StructuralSimulationPolicy::production().policy_hash());
    let base = data_parts(&base_struct, "fee-v1", "fx-v1", "meta-v1");
    let base_data = compute_data_cohort(&base);
    let base_eval = compute_evaluation_cohort(&EvaluationCohortParts {
        data_cohort_id: base_data,
        cost_model_version: "cm-v1",
        evaluation_policy_version: &hex32(&EvaluationPolicy::production().policy_hash()),
    });

    // Each structural VersionField change uses a distinct structural_config_version
    // (or related part) and must open a new DataCohort + terminate root.
    let structural_fields = [
        VersionField::StructuralConfig,
        VersionField::InstrumentMetadata,
        VersionField::FxProvider,
        VersionField::FeeVersion,
        VersionField::AdapterSchema,
    ];

    for field in structural_fields {
        assert_eq!(field.change_kind(), ConfigChangeKind::Structural);
        assert!(field.terminates_root(), "{field:?} must terminate root");

        let structural = format!("{base_struct}-via-{field:?}");
        let mut parts = data_parts(&structural, "fee-v1", "fx-v1", "meta-v1");
        match field {
            VersionField::InstrumentMetadata => {
                parts = data_parts(&base_struct, "fee-v1", "fx-v1", "meta-v2");
            }
            VersionField::FxProvider => {
                parts = data_parts(&base_struct, "fee-v1", "fx-v2", "meta-v1");
            }
            VersionField::FeeVersion => {
                parts = data_parts(&base_struct, "fee-v2", "fx-v1", "meta-v1");
            }
            VersionField::AdapterSchema => {
                parts.adapter_schema_versions = "adapter-v2";
            }
            VersionField::StructuralConfig => {}
            _ => unreachable!(),
        }

        let transition = cohort_transition_on_change(field, &parts, "cm-v1", "ep-unchanged");
        match transition {
            CohortTransition::NewDataCohort {
                data_cohort_id,
                evaluation_cohort_id,
            } => {
                assert_ne!(
                    data_cohort_id, base_data,
                    "{field:?} must change DataCohort"
                );
                assert_ne!(
                    evaluation_cohort_id, base_eval,
                    "{field:?} embeds new data cohort into evaluation cohort"
                );
            }
            other => panic!("expected NewDataCohort for {field:?}, got {other:?}"),
        }
    }
}

#[test]
fn table_evaluation_only_fields_keep_data_cohort_and_continue_root() {
    let structural = hex32(&StructuralSimulationPolicy::production().policy_hash());
    let parts = data_parts(&structural, "fee-v1", "fx-v1", "meta-v1");
    let data_id = compute_data_cohort(&parts);
    let eval_v1 = compute_evaluation_cohort(&EvaluationCohortParts {
        data_cohort_id: data_id,
        cost_model_version: "cm-v1",
        evaluation_policy_version: "ep-v1",
    });

    let eval_only = [
        (VersionField::EvaluationPolicy, "cm-v1", "ep-v2"),
        (VersionField::CostModel, "cm-v2", "ep-v1"),
        (VersionField::ReportDateShanghai, "cm-v1", "ep-v1"),
        (VersionField::SessionClass, "cm-v1", "ep-v1"),
    ];

    for (field, cm, ep) in eval_only {
        assert_eq!(field.change_kind(), ConfigChangeKind::EvaluationOnly);
        assert!(field.continues_root(), "{field:?} must continue root");

        let transition = cohort_transition_on_change(field, &parts, cm, ep);
        match transition {
            CohortTransition::NewEvaluationCohort {
                data_cohort_id,
                evaluation_cohort_id,
            } => {
                assert_eq!(data_cohort_id, data_id, "{field:?} must keep DataCohort");
                // Evaluation policy / cost model version change → new eval cohort.
                // Date/session continue root but cohort id may stay if ep/cm unchanged.
                if matches!(
                    field,
                    VersionField::EvaluationPolicy | VersionField::CostModel
                ) {
                    assert_ne!(
                        evaluation_cohort_id, eval_v1,
                        "{field:?} must change EvaluationCohort"
                    );
                }
            }
            other => panic!("expected NewEvaluationCohort for {field:?}, got {other:?}"),
        }
    }
}

#[test]
fn evaluation_policy_hash_flip_changes_evaluation_cohort_only() {
    let structural = hex32(&StructuralSimulationPolicy::production().policy_hash());
    let parts = data_parts(&structural, "fee-v1", "fx-v1", "meta-v1");
    let data_id = compute_data_cohort(&parts);

    let mut eval = EvaluationPolicy::production();
    let ep1 = hex32(&eval.policy_hash());
    let c1 = compute_evaluation_cohort(&EvaluationCohortParts {
        data_cohort_id: data_id,
        cost_model_version: "cm-v1",
        evaluation_policy_version: &ep1,
    });

    eval.required_state_count = 50_000;
    eval.candidate_min_margin_bps = rust_decimal_macros::dec!(20);
    let ep2 = hex32(&eval.policy_hash());
    assert_ne!(ep1, ep2);

    let c2 = compute_evaluation_cohort(&EvaluationCohortParts {
        data_cohort_id: data_id,
        cost_model_version: "cm-v1",
        evaluation_policy_version: &ep2,
    });
    assert_ne!(c1, c2);
    // Data cohort identity is structural-only.
    assert_eq!(compute_data_cohort(&parts), data_id);
}

#[test]
fn structural_sim_policy_hash_flip_changes_data_cohort() {
    let mut sim = StructuralSimulationPolicy::production();
    let s1 = hex32(&sim.policy_hash());
    let d1 = compute_data_cohort(&data_parts(&s1, "fee-v1", "fx-v1", "meta-v1"));

    sim.simulation_horizon_ms = 12_000;
    let s2 = hex32(&sim.policy_hash());
    assert_ne!(s1, s2);
    let d2 = compute_data_cohort(&data_parts(&s2, "fee-v1", "fx-v1", "meta-v1"));
    assert_ne!(d1, d2);
    assert!(VersionField::StructuralConfig.terminates_root());
}
