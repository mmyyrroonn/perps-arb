//! Cohort helpers for data / evaluation identity and structural vs eval policy splits (v5/v6).

use core_domain::{DataCohortId, DataCohortParts, EvaluationCohortId, EvaluationCohortParts};

/// Thin wrapper: compute DataCohortId (direction-aware since v5).
pub fn compute_data_cohort(parts: &DataCohortParts<'_>) -> DataCohortId {
    DataCohortId::compute(parts)
}

/// Thin wrapper: compute EvaluationCohortId.
pub fn compute_evaluation_cohort(parts: &EvaluationCohortParts<'_>) -> EvaluationCohortId {
    EvaluationCohortId::compute(parts)
}

/// Classification of a config / version change for lifecycle routing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConfigChangeKind {
    /// Ends root permanently (`ClosedConfigChanged`); new root on next open.
    Structural,
    /// Closes segment with boundary / eval split; root may continue under new segment.
    EvaluationOnly,
}

/// Inputs that can change and how they affect root vs segment (v5 §5).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VersionField {
    StructuralConfig,
    InstrumentMetadata,
    FxProvider,
    FeeVersion,
    AdapterSchema,
    CostModel,
    EvaluationPolicy,
    ReportDateShanghai,
    SessionClass,
}

impl VersionField {
    /// Map a version field change to lifecycle routing.
    pub fn change_kind(self) -> ConfigChangeKind {
        match self {
            VersionField::StructuralConfig
            | VersionField::InstrumentMetadata
            | VersionField::FxProvider
            | VersionField::FeeVersion
            | VersionField::AdapterSchema => ConfigChangeKind::Structural,
            VersionField::CostModel
            | VersionField::EvaluationPolicy
            | VersionField::ReportDateShanghai
            | VersionField::SessionClass => ConfigChangeKind::EvaluationOnly,
        }
    }

    /// Structural changes permanently kill the root chain.
    pub fn terminates_root(self) -> bool {
        matches!(self.change_kind(), ConfigChangeKind::Structural)
    }

    /// Evaluation-only / date / session boundaries keep root and bump segment.
    pub fn continues_root(self) -> bool {
        !self.terminates_root()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use core_domain::{Direction, PairId, SessionClass, TargetBucketUsd};

    #[test]
    fn structural_fields_terminate_root() {
        assert!(VersionField::StructuralConfig.terminates_root());
        assert!(VersionField::FeeVersion.terminates_root());
        assert!(VersionField::FxProvider.terminates_root());
    }

    #[test]
    fn date_and_session_continue_root() {
        assert!(VersionField::ReportDateShanghai.continues_root());
        assert!(VersionField::SessionClass.continues_root());
        assert!(VersionField::CostModel.continues_root());
    }

    #[test]
    fn data_cohort_wrapper_matches_core() {
        let parts = DataCohortParts {
            code_version: "0.1.0",
            structural_config_version: "s1",
            instrument_metadata_version: "i1",
            fx_provider_version: "f1",
            fee_version: "fee1",
            adapter_schema_versions: "a1",
            pair_id: PairId::from_bytes([2; 32]),
            direction: Direction::SellABuyB,
            target_bucket_usd: TargetBucketUsd::U1k,
            session_class: SessionClass::Regular,
        };
        assert_eq!(compute_data_cohort(&parts), DataCohortId::compute(&parts));
    }
}
