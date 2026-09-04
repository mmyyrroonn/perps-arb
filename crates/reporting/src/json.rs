//! JSON renderers for simulation, run manifest, and cross-boundary chains.

use crate::daily::{CrossBoundaryChain, RunManifest, SimulationSummary};
use serde::Serialize;

pub fn render_simulation_json(sim: &SimulationSummary) -> Result<String, serde_json::Error> {
    to_pretty(sim)
}

pub fn render_run_manifest_json(manifest: &RunManifest) -> Result<String, serde_json::Error> {
    to_pretty(manifest)
}

pub fn render_cross_boundary_chains_json(
    chains: &[CrossBoundaryChain],
) -> Result<String, serde_json::Error> {
    #[derive(Serialize)]
    struct Wrapper<'a> {
        chains: &'a [CrossBoundaryChain],
    }
    to_pretty(&Wrapper { chains })
}

fn to_pretty<T: Serialize>(v: &T) -> Result<String, serde_json::Error> {
    let mut s = serde_json::to_string_pretty(v)?;
    s.push('\n');
    Ok(s)
}
