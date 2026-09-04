//! CostModel activation: stable request ID, payload, and idempotent reducer (v6).
//!
//! ```text
//! activation_request_id = hash(
//!   data_cohort_id,
//!   calibration_cycle_id,
//!   calibration_cutoff_domain_order,
//!   ordered_sample_id_hash,
//!   cost_model_payload_hash
//! )
//! ```
//!
//! Stage-70 of the cutoff root commits `activation_outbox(Pending)` in the same
//! SQLite TX as the DerivedBatch. The outbox dispatcher delivers through a single
//! ingress coordinator; the CostModel reducer is idempotent by `request_id`.

use std::collections::HashMap;

use core_domain::{domain_hash, stable_payload_hash, DataCohortId, DomainOrder, IngestSeq};
use rust_decimal::Decimal;
use thiserror::Error;

use crate::calibration::{CalibrationCycle, CalibrationCycleState};
use crate::cost::open_threshold_bps;
use crate::sample::SampleId;

/// Schema version embedded in the activation raw payload envelope body.
pub const COST_MODEL_PAYLOAD_SCHEMA: u16 = 1;

/// Stable calibration-cycle identity within a DataCohort.
///
/// ```text
/// calibration_cycle_id = hash("calibration_cycle_id", data_cohort_id, cycle_ordinal)
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CalibrationCycleId(pub [u8; 32]);

impl CalibrationCycleId {
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    pub fn to_bytes(self) -> [u8; 32] {
        self.0
    }

    /// `cycle_ordinal` starts at 0 for the first cycle of a cohort.
    pub fn compute(data_cohort_id: &DataCohortId, cycle_ordinal: u64) -> Self {
        Self(domain_hash(&[
            b"calibration_cycle_id",
            data_cohort_id.as_bytes().as_slice(),
            &cycle_ordinal.to_le_bytes(),
        ]))
    }
}

/// Hash of the ordered calibration-set sample ids (sample_order).
///
/// ```text
/// ordered_sample_id_hash = domain_hash("ordered_sample_id_hash" || id0 || id1 || …)
/// ```
pub fn ordered_sample_id_hash(sample_ids: &[SampleId]) -> [u8; 32] {
    let mut parts: Vec<&[u8]> = Vec::with_capacity(1 + sample_ids.len());
    parts.push(b"ordered_sample_id_hash");
    for id in sample_ids {
        parts.push(id.as_bytes().as_slice());
    }
    domain_hash(&parts)
}

/// Frozen cost model fields activated after calibration Ready.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CostModelPayload {
    pub data_cohort_id: DataCohortId,
    pub calibration_cycle_id: CalibrationCycleId,
    pub calibration_cutoff_domain_order: DomainOrder,
    pub p95_cost_observation_bps: Decimal,
    pub open_threshold_bps: Decimal,
    pub structural_simulation_policy_hash: [u8; 32],
}

impl CostModelPayload {
    /// Stable binary encoding (length-prefixed variable fields).
    pub fn encode(&self) -> Vec<u8> {
        let p95 = self.p95_cost_observation_bps.to_string();
        let open = self.open_threshold_bps.to_string();
        let mut out = Vec::with_capacity(128 + p95.len() + open.len());
        out.extend_from_slice(&COST_MODEL_PAYLOAD_SCHEMA.to_le_bytes());
        out.extend_from_slice(self.data_cohort_id.as_bytes());
        out.extend_from_slice(self.calibration_cycle_id.as_bytes());
        out.extend_from_slice(
            &self
                .calibration_cutoff_domain_order
                .root_ingest_seq
                .to_le_bytes(),
        );
        out.extend_from_slice(
            &self
                .calibration_cutoff_domain_order
                .stage_code
                .to_le_bytes(),
        );
        out.extend_from_slice(
            &self
                .calibration_cutoff_domain_order
                .derived_subseq
                .to_le_bytes(),
        );
        out.extend_from_slice(&(p95.len() as u32).to_le_bytes());
        out.extend_from_slice(p95.as_bytes());
        out.extend_from_slice(&(open.len() as u32).to_le_bytes());
        out.extend_from_slice(open.as_bytes());
        out.extend_from_slice(&self.structural_simulation_policy_hash);
        out
    }

    pub fn payload_hash(&self) -> [u8; 32] {
        stable_payload_hash(&self.encode())
    }

    /// Decode a payload produced by [`Self::encode`].
    pub fn decode(bytes: &[u8]) -> Result<Self, ActivationError> {
        let mut i = 0usize;
        let take = |i: &mut usize, n: usize| -> Result<&[u8], ActivationError> {
            if *i + n > bytes.len() {
                return Err(ActivationError::InvalidPayload("short payload"));
            }
            let s = &bytes[*i..*i + n];
            *i += n;
            Ok(s)
        };
        let schema = u16::from_le_bytes(
            take(&mut i, 2)?
                .try_into()
                .map_err(|_| ActivationError::InvalidPayload("schema"))?,
        );
        if schema != COST_MODEL_PAYLOAD_SCHEMA {
            return Err(ActivationError::InvalidPayload("unsupported schema"));
        }
        let mut cohort = [0u8; 32];
        cohort.copy_from_slice(take(&mut i, 32)?);
        let mut cycle = [0u8; 32];
        cycle.copy_from_slice(take(&mut i, 32)?);
        let root = u64::from_le_bytes(
            take(&mut i, 8)?
                .try_into()
                .map_err(|_| ActivationError::InvalidPayload("root"))?,
        );
        let stage = u16::from_le_bytes(
            take(&mut i, 2)?
                .try_into()
                .map_err(|_| ActivationError::InvalidPayload("stage"))?,
        );
        let subseq = u32::from_le_bytes(
            take(&mut i, 4)?
                .try_into()
                .map_err(|_| ActivationError::InvalidPayload("subseq"))?,
        );
        let p95_len = u32::from_le_bytes(
            take(&mut i, 4)?
                .try_into()
                .map_err(|_| ActivationError::InvalidPayload("p95_len"))?,
        ) as usize;
        let p95_s = std::str::from_utf8(take(&mut i, p95_len)?)
            .map_err(|_| ActivationError::InvalidPayload("p95 utf8"))?;
        let p95: Decimal = p95_s
            .parse()
            .map_err(|_| ActivationError::InvalidPayload("p95 parse"))?;
        let open_len = u32::from_le_bytes(
            take(&mut i, 4)?
                .try_into()
                .map_err(|_| ActivationError::InvalidPayload("open_len"))?,
        ) as usize;
        let open_s = std::str::from_utf8(take(&mut i, open_len)?)
            .map_err(|_| ActivationError::InvalidPayload("open utf8"))?;
        let open: Decimal = open_s
            .parse()
            .map_err(|_| ActivationError::InvalidPayload("open parse"))?;
        let mut policy = [0u8; 32];
        policy.copy_from_slice(take(&mut i, 32)?);
        if i != bytes.len() {
            return Err(ActivationError::InvalidPayload("trailing bytes"));
        }
        Ok(Self {
            data_cohort_id: DataCohortId::from_bytes(cohort),
            calibration_cycle_id: CalibrationCycleId::from_bytes(cycle),
            calibration_cutoff_domain_order: DomainOrder {
                root_ingest_seq: root,
                stage_code: stage,
                derived_subseq: subseq,
            },
            p95_cost_observation_bps: p95,
            open_threshold_bps: open,
            structural_simulation_policy_hash: policy,
        })
    }
}

/// v6 stable activation request id (32 bytes).
pub fn activation_request_id(
    data_cohort_id: &DataCohortId,
    calibration_cycle_id: &CalibrationCycleId,
    calibration_cutoff_domain_order: &DomainOrder,
    ordered_sample_id_hash: &[u8; 32],
    cost_model_payload_hash: &[u8; 32],
) -> [u8; 32] {
    domain_hash(&[
        b"activation_request_id",
        data_cohort_id.as_bytes().as_slice(),
        calibration_cycle_id.as_bytes().as_slice(),
        &calibration_cutoff_domain_order
            .root_ingest_seq
            .to_le_bytes(),
        &calibration_cutoff_domain_order.stage_code.to_le_bytes(),
        &calibration_cutoff_domain_order.derived_subseq.to_le_bytes(),
        ordered_sample_id_hash.as_slice(),
        cost_model_payload_hash.as_slice(),
    ])
}

/// Fully built activation request ready for outbox insert / ingress.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActivationRequest {
    pub request_id: [u8; 32],
    pub payload: CostModelPayload,
    pub payload_bytes: Vec<u8>,
    pub payload_hash: [u8; 32],
    pub ordered_sample_ids: Vec<SampleId>,
}

impl ActivationRequest {
    /// Build from a Ready calibration cycle, or `None` if not Ready / incomplete.
    pub fn from_ready_cycle(
        data_cohort_id: &DataCohortId,
        calibration_cycle_id: &CalibrationCycleId,
        cycle: &CalibrationCycle,
        structural_simulation_policy_hash: [u8; 32],
    ) -> Option<Self> {
        if cycle.state() != CalibrationCycleState::Ready {
            return None;
        }
        let sample_ids = cycle.ordered_sample_ids()?;
        let cutoff = cycle.calibration_cutoff_domain_order()?;
        let p95 = cycle.p95_cost_observation_bps()?;
        let open = open_threshold_bps(p95);
        let payload = CostModelPayload {
            data_cohort_id: *data_cohort_id,
            calibration_cycle_id: *calibration_cycle_id,
            calibration_cutoff_domain_order: cutoff,
            p95_cost_observation_bps: p95,
            open_threshold_bps: open,
            structural_simulation_policy_hash,
        };
        let payload_bytes = payload.encode();
        let payload_hash = stable_payload_hash(&payload_bytes);
        let sample_hash = ordered_sample_id_hash(&sample_ids);
        let request_id = activation_request_id(
            data_cohort_id,
            calibration_cycle_id,
            &cutoff,
            &sample_hash,
            &payload_hash,
        );
        Some(Self {
            request_id,
            payload,
            payload_bytes,
            payload_hash,
            ordered_sample_ids: sample_ids,
        })
    }

    pub fn request_id_bytes(&self) -> Vec<u8> {
        self.request_id.to_vec()
    }
}

/// Result of applying an activation to the CostModel reducer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ApplyResult {
    /// First time this request_id is applied.
    Applied { activation_ingest_seq: IngestSeq },
    /// Same request_id seen again — no state change.
    Idempotent { activation_ingest_seq: IngestSeq },
}

/// Active CostModel boundary after a successful activation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActiveCostModel {
    pub request_id: [u8; 32],
    pub activation_ingest_seq: IngestSeq,
    pub payload: CostModelPayload,
}

/// CostModel reducer: idempotent by `request_id`; at most one boundary per cycle.
#[derive(Clone, Debug, Default)]
pub struct CostModelReducer {
    /// request_id → first applied ingest_seq
    by_request: HashMap<[u8; 32], IngestSeq>,
    /// calibration_cycle_id → active model
    by_cycle: HashMap<[u8; 32], ActiveCostModel>,
}

impl CostModelReducer {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn active_for_cycle(&self, cycle_id: &CalibrationCycleId) -> Option<&ActiveCostModel> {
        self.by_cycle.get(cycle_id.as_bytes())
    }

    pub fn lookup_request(&self, request_id: &[u8; 32]) -> Option<IngestSeq> {
        self.by_request.get(request_id).copied()
    }

    /// Apply activation. Same `request_id` is always idempotent.
    ///
    /// A different `request_id` for a cycle that already has an active model is
    /// a determinism / protocol violation (at most one valid boundary per cycle).
    pub fn apply(
        &mut self,
        request_id: [u8; 32],
        activation_ingest_seq: IngestSeq,
        payload: CostModelPayload,
    ) -> Result<ApplyResult, ActivationError> {
        if let Some(existing_seq) = self.by_request.get(&request_id) {
            if *existing_seq != activation_ingest_seq {
                return Err(ActivationError::IngestSeqMismatch {
                    request_id,
                    expected: *existing_seq,
                    got: activation_ingest_seq,
                });
            }
            // Payload must match the frozen active model for this request.
            if let Some(active) = self.by_cycle.get(payload.calibration_cycle_id.as_bytes()) {
                if active.request_id == request_id && active.payload != payload {
                    return Err(ActivationError::DeterminismViolation);
                }
            }
            return Ok(ApplyResult::Idempotent {
                activation_ingest_seq: *existing_seq,
            });
        }

        let cycle_key = *payload.calibration_cycle_id.as_bytes();
        if let Some(active) = self.by_cycle.get(&cycle_key) {
            if active.request_id != request_id {
                return Err(ActivationError::DuplicateCycleBoundary {
                    cycle_id: payload.calibration_cycle_id,
                    existing_request_id: active.request_id,
                    new_request_id: request_id,
                });
            }
        }

        self.by_request.insert(request_id, activation_ingest_seq);
        self.by_cycle.insert(
            cycle_key,
            ActiveCostModel {
                request_id,
                activation_ingest_seq,
                payload,
            },
        );
        Ok(ApplyResult::Applied {
            activation_ingest_seq,
        })
    }

    /// Convenience: decode payload bytes then apply.
    pub fn apply_encoded(
        &mut self,
        request_id: [u8; 32],
        activation_ingest_seq: IngestSeq,
        payload_bytes: &[u8],
    ) -> Result<ApplyResult, ActivationError> {
        let payload = CostModelPayload::decode(payload_bytes)?;
        self.apply(request_id, activation_ingest_seq, payload)
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ActivationError {
    #[error("invalid cost model payload: {0}")]
    InvalidPayload(&'static str),

    #[error("determinism violation: same request_id, different payload")]
    DeterminismViolation,

    #[error("ingest seq mismatch for request")]
    IngestSeqMismatch {
        request_id: [u8; 32],
        expected: IngestSeq,
        got: IngestSeq,
    },

    #[error("calibration cycle already has an activation boundary")]
    DuplicateCycleBoundary {
        cycle_id: CalibrationCycleId,
        existing_request_id: [u8; 32],
        new_request_id: [u8; 32],
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cost::{CostComponents, SimulationOutcome};
    use crate::sample::SimulationSampleIntent;
    use core_domain::{Direction, DomainOrder, IngestSeq, StateId, TargetBucketUsd};
    use rust_decimal_macros::dec;

    use crate::calibration::CalibrationConfig;

    fn intent(i: u64) -> SimulationSampleIntent {
        let mut bytes = [0u8; 32];
        bytes[0..8].copy_from_slice(&i.to_le_bytes());
        SimulationSampleIntent {
            sample_id: SampleId::from_bytes(bytes),
            sample_order: DomainOrder::new(IngestSeq(i), 50, 0),
            state_id: StateId::from_bytes([i as u8; 32]),
            direction: Direction::SellABuyB,
            target_bucket_usd: TargetBucketUsd::U1k,
            common_canonical_qty: dec!(1),
        }
    }

    fn completed(cost: Decimal) -> SimulationOutcome {
        SimulationOutcome::Completed {
            cost_observation_bps: cost,
            components: CostComponents {
                zero_latency_execution_cost_bps: cost,
                latency_adverse_bps: Decimal::ZERO,
                failure_recovery_bps: Decimal::ZERO,
            },
        }
    }

    fn ready_cycle() -> (DataCohortId, CalibrationCycleId, CalibrationCycle) {
        let cohort = DataCohortId::from_bytes([0xC0; 32]);
        let cycle_id = CalibrationCycleId::compute(&cohort, 0);
        let mut cycle = CalibrationCycle::new(CalibrationConfig::for_tests(2));
        let a = intent(10);
        let b = intent(11);
        cycle.register_eligible(&a);
        cycle.register_eligible(&b);
        cycle.record_outcome(a.sample_id, completed(dec!(10)));
        cycle.record_outcome(b.sample_id, completed(dec!(20)));
        assert_eq!(cycle.state(), CalibrationCycleState::Ready);
        (cohort, cycle_id, cycle)
    }

    #[test]
    fn request_id_is_stable_and_formula_sensitive() {
        let (cohort, cycle_id, cycle) = ready_cycle();
        let policy = [0x11u8; 32];
        let req1 = ActivationRequest::from_ready_cycle(&cohort, &cycle_id, &cycle, policy).unwrap();
        let req2 = ActivationRequest::from_ready_cycle(&cohort, &cycle_id, &cycle, policy).unwrap();
        assert_eq!(req1.request_id, req2.request_id);
        assert_eq!(req1.payload_hash, req2.payload_hash);

        let other_cycle = CalibrationCycleId::compute(&cohort, 1);
        let req3 =
            ActivationRequest::from_ready_cycle(&cohort, &other_cycle, &cycle, policy).unwrap();
        assert_ne!(req1.request_id, req3.request_id);
    }

    #[test]
    fn payload_roundtrip() {
        let (cohort, cycle_id, cycle) = ready_cycle();
        let req =
            ActivationRequest::from_ready_cycle(&cohort, &cycle_id, &cycle, [3u8; 32]).unwrap();
        let decoded = CostModelPayload::decode(&req.payload_bytes).unwrap();
        assert_eq!(decoded, req.payload);
        assert_eq!(stable_payload_hash(&decoded.encode()), req.payload_hash);
    }

    #[test]
    fn reducer_idempotent_by_request_id() {
        let (cohort, cycle_id, cycle) = ready_cycle();
        let req =
            ActivationRequest::from_ready_cycle(&cohort, &cycle_id, &cycle, [4u8; 32]).unwrap();
        let mut reducer = CostModelReducer::new();
        let r1 = reducer
            .apply(req.request_id, IngestSeq(7), req.payload.clone())
            .unwrap();
        assert_eq!(
            r1,
            ApplyResult::Applied {
                activation_ingest_seq: IngestSeq(7)
            }
        );
        let r2 = reducer
            .apply(req.request_id, IngestSeq(7), req.payload.clone())
            .unwrap();
        assert_eq!(
            r2,
            ApplyResult::Idempotent {
                activation_ingest_seq: IngestSeq(7)
            }
        );
        assert_eq!(
            reducer
                .active_for_cycle(&cycle_id)
                .unwrap()
                .activation_ingest_seq,
            IngestSeq(7)
        );
    }

    #[test]
    fn reducer_rejects_second_boundary_for_same_cycle() {
        let (cohort, cycle_id, cycle) = ready_cycle();
        let req =
            ActivationRequest::from_ready_cycle(&cohort, &cycle_id, &cycle, [5u8; 32]).unwrap();
        let mut reducer = CostModelReducer::new();
        reducer
            .apply(req.request_id, IngestSeq(1), req.payload.clone())
            .unwrap();

        let mut other_id = req.request_id;
        other_id[0] ^= 0xFF;
        let err = reducer
            .apply(other_id, IngestSeq(2), req.payload.clone())
            .unwrap_err();
        assert!(matches!(
            err,
            ActivationError::DuplicateCycleBoundary { .. }
        ));
    }
}
