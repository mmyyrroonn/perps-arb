//! Stateful derived engine shared by live and replay (V8 Task 6).
//!
//! Owns one [`LifecycleEngine`] and [`StrictStateCounter`] for the entire run so
//! opportunity identity persists across roots. Stage reducers still live in
//! [`crate::stages`]; this module is the sole multi-root lifecycle owner.

use crate::lifecycle::{LifecycleEngine, LifecycleThresholds, OpportunityKey, StrictStateCounter};
use crate::stages::{
    process_root_with_lifecycle, DerivedEventSequencer, FinalizedStageBatch, RootPipelineInput,
    ScheduleNoise, StagesResult,
};
use core_domain::StateId;
use simulation::StructuralSimulationPolicy;

/// Run-level configuration for the stateful derived engine.
#[derive(Clone, Debug)]
pub struct EngineConfig {
    pub structural_config_hash: [u8; 32],
    pub evaluation_config_hash: [u8; 32],
    pub lifecycle_thresholds: LifecycleThresholds,
    pub simulation_policy: StructuralSimulationPolicy,
}

/// Owns lifecycle + strict-state counters for the entire run.
pub struct StatefulDerivedEngine {
    config: EngineConfig,
    lifecycle: LifecycleEngine,
    strict_states: StrictStateCounter,
}

impl StatefulDerivedEngine {
    /// Construct with persistent lifecycle (cold_start = false for production).
    pub fn new(config: EngineConfig) -> Self {
        let lifecycle = LifecycleEngine::new(config.lifecycle_thresholds.clone(), false);
        Self {
            config,
            lifecycle,
            strict_states: StrictStateCounter::new(),
        }
    }

    pub fn config(&self) -> &EngineConfig {
        &self.config
    }

    pub fn strict_state_count(&self) -> usize {
        self.strict_states.unique_strict_count()
    }

    pub fn lifecycle(&self) -> &LifecycleEngine {
        &self.lifecycle
    }

    /// Run stages 10–70 for one root, mutating persistent lifecycle state.
    pub fn process_root(
        &mut self,
        input: &RootPipelineInput,
        noise: ScheduleNoise,
    ) -> Vec<FinalizedStageBatch> {
        process_root_with_lifecycle(
            input,
            noise,
            &self.config.simulation_policy,
            &mut self.lifecycle,
            &mut self.strict_states,
        )
    }

    /// Process root then commit every stage batch via the sequencer only.
    pub fn process_and_commit(
        &mut self,
        sequencer: &DerivedEventSequencer,
        input: &RootPipelineInput,
        noise: ScheduleNoise,
    ) -> StagesResult<Vec<FinalizedStageBatch>> {
        let lifecycle_undo = self
            .lifecycle
            .snapshot_for_keys(input.scopes.iter().map(|scope| OpportunityKey {
                pair_id: scope.pair_id,
                direction: scope.direction,
                target_bucket_usd: scope.target_bucket,
            }));
        let strict_undo = self.strict_states.snapshot_for_states(
            input
                .scopes
                .iter()
                .map(|scope| StateId::from_bytes(scope.facts.state_id)),
        );
        let batches = self.process_root(input, noise);
        match sequencer.commit_pipeline(&batches) {
            Ok(_) => Ok(batches),
            Err(error) => {
                self.lifecycle.restore_snapshot(lifecycle_undo);
                self.strict_states.restore_snapshot(strict_undo);
                Err(error)
            }
        }
    }
}
