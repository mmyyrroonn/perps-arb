//! Load versioned TOML instrument / pair / venue / fee config.

use crate::validate::{validate_registry, RegistryError, RegistryResult};
use crate::version::compute_instrument_metadata_version;
use crate::{PairListingStatus, UnsupportedReason};
use core_domain::{CanonicalInstrumentId, VenueId};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::path::Path;

// ---------------------------------------------------------------------------
// Public domain rows
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanonicalInstrument {
    pub canonical_id: String,
    pub canonical_ticker: String,
    pub issuer_or_underlier: String,
    pub share_class: String,
    pub instrument_type: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VenueListing {
    pub canonical_ticker: String,
    pub venue: String,
    pub venue_symbol: String,
    pub listed: bool,
    pub instrument_type: String,
    pub share_class: String,
    pub contract_multiplier: Decimal,
    pub quote_asset: String,
    pub collateral_asset: String,
    pub tick_size: Decimal,
    pub lot_size: Decimal,
    pub min_notional: Option<Decimal>,
    pub trading_hours: String,
    pub oracle_provider: String,
    pub funding_interval: String,
    pub corporate_action_policy: String,
    /// When true, tick/lot/oracle/hours/symbol must be confirmed by runtime discovery.
    pub require_runtime_discover: bool,
    pub source_verified_at_utc: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PairAllow {
    pub venue_a: String,
    pub venue_b: String,
    pub enabled: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FeeSchedule {
    pub venue: String,
    pub maker_bps: Decimal,
    pub taker_bps: Decimal,
    #[serde(default)]
    pub notes: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FeeTable {
    pub fee_version: String,
    #[serde(default)]
    pub venues: Vec<FeeSchedule>,
}

impl Default for FeeTable {
    fn default() -> Self {
        Self {
            fee_version: "unset".into(),
            venues: vec![],
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VenueConfig {
    pub venue_code: String,
    pub display_name: String,
    #[serde(default)]
    pub product_submarket: String,
    #[serde(default)]
    pub rest_base_url: String,
    #[serde(default)]
    pub ws_url: String,
    #[serde(default)]
    pub sequence_mode: String,
    #[serde(default)]
    pub collateral: String,
    #[serde(default)]
    pub notes: String,
}

// ---------------------------------------------------------------------------
// TOML file shapes
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct InstrumentsFile {
    #[serde(default)]
    instruments: Vec<CanonicalInstrument>,
    #[serde(default)]
    listings: Vec<VenueListing>,
}

#[derive(Debug, Deserialize)]
struct PairsFile {
    #[serde(default)]
    pairs: Vec<PairAllow>,
}

// ---------------------------------------------------------------------------
// Registry
// ---------------------------------------------------------------------------

/// Fully validated, versioned instrument registry.
#[derive(Clone, Debug)]
pub struct InstrumentRegistry {
    instruments: Vec<CanonicalInstrument>,
    listings: Vec<VenueListing>,
    pairs: Vec<PairAllow>,
    fees: FeeTable,
    venues: Vec<VenueConfig>,
    /// blake3 hex — use as `instrument_metadata_version` in DataCohort.
    metadata_version: String,
    listing_index: HashMap<(String, String), usize>,
    ticker_to_canonical: HashMap<String, String>,
}

impl InstrumentRegistry {
    /// Build from in-memory parts (tests + programmatic assembly).
    pub fn from_parts(
        instruments: Vec<CanonicalInstrument>,
        listings: Vec<VenueListing>,
        pairs: Vec<PairAllow>,
        fees: FeeTable,
        venues: Vec<VenueConfig>,
    ) -> RegistryResult<Self> {
        validate_registry(&instruments, &listings, &pairs, &fees)?;
        let metadata_version =
            compute_instrument_metadata_version(&instruments, &listings, &pairs, &fees);
        Ok(Self::assemble(
            instruments,
            listings,
            pairs,
            fees,
            venues,
            metadata_version,
        ))
    }

    fn assemble(
        instruments: Vec<CanonicalInstrument>,
        listings: Vec<VenueListing>,
        pairs: Vec<PairAllow>,
        fees: FeeTable,
        venues: Vec<VenueConfig>,
        metadata_version: String,
    ) -> Self {
        let mut listing_index = HashMap::new();
        for (i, l) in listings.iter().enumerate() {
            listing_index.insert((l.venue.clone(), l.canonical_ticker.clone()), i);
        }
        let mut ticker_to_canonical = HashMap::new();
        for inst in &instruments {
            ticker_to_canonical.insert(inst.canonical_ticker.clone(), inst.canonical_id.clone());
        }
        Self {
            instruments,
            listings,
            pairs,
            fees,
            venues,
            metadata_version,
            listing_index,
            ticker_to_canonical,
        }
    }

    pub fn metadata_version(&self) -> &str {
        &self.metadata_version
    }

    pub fn fee_version(&self) -> &str {
        &self.fees.fee_version
    }

    pub fn instruments(&self) -> &[CanonicalInstrument] {
        &self.instruments
    }

    pub fn listings(&self) -> &[VenueListing] {
        &self.listings
    }

    pub fn pairs(&self) -> &[PairAllow] {
        &self.pairs
    }

    pub fn fees(&self) -> &FeeTable {
        &self.fees
    }

    pub fn venues(&self) -> &[VenueConfig] {
        &self.venues
    }

    /// Blake3 hex of venue endpoint / schema / sequence fields (structural).
    pub fn venue_structural_version(&self) -> String {
        crate::version::compute_venue_structural_version(&self.venues)
    }

    pub fn canonical_id(&self, ticker: &str) -> Option<&str> {
        self.ticker_to_canonical.get(ticker).map(|s| s.as_str())
    }

    pub fn canonical_instrument_id(&self, ticker: &str) -> Option<CanonicalInstrumentId> {
        self.canonical_id(ticker)
            .map(CanonicalInstrumentId::from_str)
    }

    pub fn venue_id(venue_code: &str) -> VenueId {
        VenueId::from_str(venue_code)
    }

    pub fn listing(&self, venue: &str, ticker: &str) -> Option<&VenueListing> {
        self.listing_index
            .get(&(venue.to_string(), ticker.to_string()))
            .map(|&i| &self.listings[i])
    }

    pub fn pair_enabled(&self, venue_a: &str, venue_b: &str) -> bool {
        self.pairs.iter().any(|p| {
            p.enabled
                && ((p.venue_a == venue_a && p.venue_b == venue_b)
                    || (p.venue_a == venue_b && p.venue_b == venue_a))
        })
    }

    /// Resolve pair×ticker support. Unsupported combos are out of denominator.
    pub fn pair_status(&self, venue_a: &str, venue_b: &str, ticker: &str) -> PairListingStatus {
        if !self.ticker_to_canonical.contains_key(ticker) {
            return PairListingStatus::Unsupported {
                venue_a: venue_a.into(),
                venue_b: venue_b.into(),
                ticker: ticker.into(),
                reason: UnsupportedReason::UnknownTicker,
            };
        }
        if !self.pair_enabled(venue_a, venue_b) {
            return PairListingStatus::Unsupported {
                venue_a: venue_a.into(),
                venue_b: venue_b.into(),
                ticker: ticker.into(),
                reason: UnsupportedReason::NotInAllowlist,
            };
        }
        match self.listing(venue_a, ticker) {
            None => {
                return PairListingStatus::Unsupported {
                    venue_a: venue_a.into(),
                    venue_b: venue_b.into(),
                    ticker: ticker.into(),
                    reason: UnsupportedReason::MissingListing {
                        venue: venue_a.into(),
                    },
                };
            }
            Some(l) if !l.listed => {
                return PairListingStatus::Unsupported {
                    venue_a: venue_a.into(),
                    venue_b: venue_b.into(),
                    ticker: ticker.into(),
                    reason: UnsupportedReason::ListingNotActive {
                        venue: venue_a.into(),
                    },
                };
            }
            Some(_) => {}
        }
        match self.listing(venue_b, ticker) {
            None => {
                return PairListingStatus::Unsupported {
                    venue_a: venue_a.into(),
                    venue_b: venue_b.into(),
                    ticker: ticker.into(),
                    reason: UnsupportedReason::MissingListing {
                        venue: venue_b.into(),
                    },
                };
            }
            Some(l) if !l.listed => {
                return PairListingStatus::Unsupported {
                    venue_a: venue_a.into(),
                    venue_b: venue_b.into(),
                    ticker: ticker.into(),
                    reason: UnsupportedReason::ListingNotActive {
                        venue: venue_b.into(),
                    },
                };
            }
            Some(_) => {}
        }
        PairListingStatus::Supported {
            venue_a: venue_a.into(),
            venue_b: venue_b.into(),
            ticker: ticker.into(),
        }
    }
}

/// Load `instruments.toml`, `pairs.toml`, `fees.toml`, and `venues/*.toml` from `config_dir`.
pub fn load_registry_from_dir(config_dir: &Path) -> RegistryResult<InstrumentRegistry> {
    let instruments_path = config_dir.join("instruments.toml");
    let pairs_path = config_dir.join("pairs.toml");
    let fees_path = config_dir.join("fees.toml");
    let venues_dir = config_dir.join("venues");

    let instruments_raw = fs::read_to_string(&instruments_path).map_err(|e| {
        RegistryError::Validation(format!("read {}: {e}", instruments_path.display()))
    })?;
    let pairs_raw = fs::read_to_string(&pairs_path)
        .map_err(|e| RegistryError::Validation(format!("read {}: {e}", pairs_path.display())))?;
    let fees_raw = fs::read_to_string(&fees_path)
        .map_err(|e| RegistryError::Validation(format!("read {}: {e}", fees_path.display())))?;

    let inst_file: InstrumentsFile = toml::from_str(&instruments_raw)?;
    let pairs_file: PairsFile = toml::from_str(&pairs_raw)?;
    let fees: FeeTable = toml::from_str(&fees_raw)?;

    let mut venues = Vec::new();
    if venues_dir.is_dir() {
        let mut entries: Vec<_> = fs::read_dir(&venues_dir)?
            .filter_map(|e| e.ok())
            .filter(|e| {
                e.path()
                    .extension()
                    .and_then(|x| x.to_str())
                    .map(|x| x == "toml")
                    .unwrap_or(false)
            })
            .collect();
        entries.sort_by_key(|e| e.file_name());
        for ent in entries {
            let raw = fs::read_to_string(ent.path())?;
            let v: VenueConfig = toml::from_str(&raw)?;
            venues.push(v);
        }
    }

    InstrumentRegistry::from_parts(
        inst_file.instruments,
        inst_file.listings,
        pairs_file.pairs,
        fees,
        venues,
    )
}
