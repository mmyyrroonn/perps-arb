use crate::{ReferenceMode, Venue, VenuePricingTerms};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use thiserror::Error;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StablecoinUsdMode {
    Parity,
    #[default]
    PublicFx,
}

impl StablecoinUsdMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Parity => "parity",
            Self::PublicFx => "public_fx",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PaperMvpConfig {
    pub model_version: String,
    #[serde(default)]
    pub stablecoin_usd_mode: StablecoinUsdMode,
    pub fee_version: String,
    pub latency_model_version: String,
    pub latency_failure_reserve_bps: Decimal,
    pub max_hold_ms: u64,
    pub venues: VenueConfigs,
    pub gates: GateConfig,
    pub reference: ReferenceModelConfig,
    pub clock: ClockConfig,
    pub capacities: CapacityConfig,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VenueConfigs {
    pub hyperliquid_xyz: VenueConfig,
    pub lighter_standard: VenueConfig,
    pub grvt: VenueConfig,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VenueConfig {
    pub taker_fee_bps: Decimal,
    pub latency_ms: u64,
    pub funding_interval_ms: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GateConfig {
    pub hyperliquid_source_age_ms: u64,
    pub fast_source_age_ms: u64,
    pub hyperliquid_pair_skew_ms: u64,
    pub grvt_lighter_skew_ms: u64,
    pub fx_freshness_ms: u64,
    pub strict_feed_trust: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReferenceModelConfig {
    pub mode: ReferenceMode,
    pub sample_interval_ms: u64,
    pub bootstrap_samples: u64,
    pub full_transition_samples: u64,
    pub rolling_window_ms: u64,
    pub max_move_bps_per_minute: Decimal,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClockConfig {
    pub ntp_hosts: [String; 3],
    pub source_timeout_ms: u64,
    pub refresh_interval_ms: u64,
    pub healthy_ttl_ms: u64,
    pub min_consensus_sources: usize,
    pub max_offset_disagreement_ms: u64,
    pub max_round_trip_ms: u64,
    pub max_uncertainty_ms: u64,
    pub max_anchor_drift_ms: u64,
    pub max_oscillator_drift_ppm: u64,
    pub future_tolerance_ms: u64,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapacityConfig {
    pub usd_1k: Decimal,
    pub usd_5k: Decimal,
    pub usd_10k: Decimal,
    pub usd_20k: Decimal,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EffectiveConfig {
    pub config: PaperMvpConfig,
    pub hash_hex: String,
}

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("paper MVP TOML is invalid: {0}")]
    Toml(#[from] toml::de::Error),
    #[error("paper MVP effective config cannot be serialized: {0}")]
    CanonicalSerialization(#[from] serde_json::Error),
    #[error("paper MVP config violates a required invariant: {0}")]
    Invalid(&'static str),
}

impl PaperMvpConfig {
    pub fn from_toml_str(source: &str) -> Result<EffectiveConfig, ConfigError> {
        let config: Self = toml::from_str(source)?;
        config.validate()?;
        let canonical = serde_json::to_vec(&config)?;
        let hash_hex = hex::encode(Sha256::digest(canonical));
        Ok(EffectiveConfig { config, hash_hex })
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.model_version.trim().is_empty()
            || self.fee_version.trim().is_empty()
            || self.latency_model_version.trim().is_empty()
        {
            return Err(ConfigError::Invalid("version strings must be non-empty"));
        }
        if self.max_hold_ms == 0 || self.latency_failure_reserve_bps < Decimal::ZERO {
            return Err(ConfigError::Invalid(
                "max hold must be positive and latency reserve non-negative",
            ));
        }
        for venue in [
            self.venues.hyperliquid_xyz,
            self.venues.lighter_standard,
            self.venues.grvt,
        ] {
            if venue.taker_fee_bps < Decimal::ZERO
                || venue.latency_ms == 0
                || venue.funding_interval_ms == 0
            {
                return Err(ConfigError::Invalid(
                    "venue fee must be non-negative and latency/funding intervals positive",
                ));
            }
        }
        if self.gates.hyperliquid_source_age_ms == 0
            || self.gates.fast_source_age_ms == 0
            || self.gates.hyperliquid_pair_skew_ms == 0
            || self.gates.grvt_lighter_skew_ms == 0
            || self.gates.fx_freshness_ms == 0
            || !self.gates.strict_feed_trust
        {
            return Err(ConfigError::Invalid(
                "source-age/skew diagnostics, FX diagnostic threshold, and strict feed trust must be positive",
            ));
        }
        if self.reference.sample_interval_ms != 1_000
            || self.reference.bootstrap_samples == 0
            || self.reference.full_transition_samples < self.reference.bootstrap_samples
            || self.reference.rolling_window_ms == 0
            || self.reference.max_move_bps_per_minute <= Decimal::ZERO
        {
            return Err(ConfigError::Invalid(
                "reference model parameters are invalid",
            ));
        }
        let clock = &self.clock;
        let unique_hosts: BTreeSet<_> = clock.ntp_hosts.iter().map(|host| host.trim()).collect();
        if unique_hosts.len() != clock.ntp_hosts.len()
            || unique_hosts.iter().any(|host| host.is_empty())
            || clock.source_timeout_ms == 0
            || clock.refresh_interval_ms == 0
            || clock.healthy_ttl_ms < clock.refresh_interval_ms.saturating_mul(3)
            || clock.min_consensus_sources != 2
            || clock.max_offset_disagreement_ms == 0
            || clock.max_offset_disagreement_ms > 50
            || clock.max_round_trip_ms == 0
            || clock.max_round_trip_ms > 500
            || clock.max_uncertainty_ms == 0
            || clock.max_uncertainty_ms > 100
            || clock.max_anchor_drift_ms == 0
            || clock.max_anchor_drift_ms > 100
            || clock.max_oscillator_drift_ppm == 0
            || clock.future_tolerance_ms > 10
        {
            return Err(ConfigError::Invalid(
                "clock consensus configuration is unsafe",
            ));
        }
        if self.capacities.usd_1k != Decimal::from(1_000)
            || self.capacities.usd_5k != Decimal::from(5_000)
            || self.capacities.usd_10k != Decimal::from(10_000)
            || self.capacities.usd_20k != Decimal::from(20_000)
        {
            return Err(ConfigError::Invalid(
                "capacity buckets must be exactly 1k/5k/10k/20k USD",
            ));
        }
        Ok(())
    }

    pub const fn venue(&self, venue: Venue) -> VenueConfig {
        match venue {
            Venue::HyperliquidXyz => self.venues.hyperliquid_xyz,
            Venue::LighterStandard => self.venues.lighter_standard,
            Venue::Grvt => self.venues.grvt,
        }
    }

    pub fn effective_model_label(&self) -> String {
        let mode = self.stablecoin_usd_mode;
        format!("{}+stablecoin:{}", self.model_version, mode.as_str())
    }
}

impl EffectiveConfig {
    pub fn venue_terms(&self, venue: Venue) -> VenuePricingTerms {
        let config = self.config.venue(venue);
        VenuePricingTerms::new(config.taker_fee_bps, config.latency_ms)
    }
}
