//! Fail-closed validation of instrument registry payloads.

use crate::load::{CanonicalInstrument, FeeTable, PairAllow, VenueListing};
use std::collections::{HashMap, HashSet};
use thiserror::Error;

/// Registry load / validation errors.
#[derive(Debug, Error)]
pub enum RegistryError {
    #[error("io: {0}")]
    Io(#[from] std::io::Error),

    #[error("toml parse: {0}")]
    Toml(#[from] toml::de::Error),

    #[error("validation: {0}")]
    Validation(String),
}

pub type RegistryResult<T> = Result<T, RegistryError>;

/// Share-class tickers that must never be cross-mapped.
const FORBIDDEN_CROSS_MAPS: &[(&str, &str)] = &[("GOOG", "GOOGL"), ("GOOGL", "GOOG")];

/// Validate instruments, listings, pairs and fees. Fail closed on ambiguity.
pub fn validate_registry(
    instruments: &[CanonicalInstrument],
    listings: &[VenueListing],
    pairs: &[PairAllow],
    fees: &FeeTable,
) -> RegistryResult<()> {
    if instruments.is_empty() {
        return Err(RegistryError::Validation(
            "instruments list must not be empty".into(),
        ));
    }

    let mut ticker_to_id: HashMap<&str, &str> = HashMap::new();
    let mut ids: HashSet<&str> = HashSet::new();
    for inst in instruments {
        if inst.canonical_ticker.is_empty() || inst.canonical_id.is_empty() {
            return Err(RegistryError::Validation(
                "canonical_ticker and canonical_id required".into(),
            ));
        }
        if !ids.insert(inst.canonical_id.as_str()) {
            return Err(RegistryError::Validation(format!(
                "duplicate canonical_id {}",
                inst.canonical_id
            )));
        }
        if let Some(prev) = ticker_to_id.insert(&inst.canonical_ticker, &inst.canonical_id) {
            if prev != inst.canonical_id.as_str() {
                return Err(RegistryError::Validation(format!(
                    "ticker {} maps to multiple canonical ids",
                    inst.canonical_ticker
                )));
            }
        }
    }

    // GOOG and GOOGL must be distinct instruments when both present.
    if let (Some(g), Some(gl)) = (ticker_to_id.get("GOOG"), ticker_to_id.get("GOOGL")) {
        if g == gl {
            return Err(RegistryError::Validation(
                "GOOG and GOOGL must not share a canonical_id".into(),
            ));
        }
    }

    let mut listing_keys: HashSet<(String, String)> = HashSet::new();
    for l in listings {
        if !ticker_to_id.contains_key(l.canonical_ticker.as_str()) {
            return Err(RegistryError::Validation(format!(
                "listing for unknown ticker {}",
                l.canonical_ticker
            )));
        }
        if l.venue.is_empty() || l.venue_symbol.is_empty() {
            return Err(RegistryError::Validation(
                "listing venue and venue_symbol required".into(),
            ));
        }
        if l.contract_multiplier.is_sign_negative() || l.contract_multiplier.is_zero() {
            return Err(RegistryError::Validation(format!(
                "contract_multiplier must be > 0 for {}/{}",
                l.venue, l.canonical_ticker
            )));
        }
        if !listing_keys.insert((l.venue.clone(), l.canonical_ticker.clone())) {
            return Err(RegistryError::Validation(format!(
                "duplicate listing {}/{}",
                l.venue, l.canonical_ticker
            )));
        }

        // Reject GOOG↔GOOGL symbol/ticker cross maps forever.
        for (ticker, forbidden_symbol_token) in FORBIDDEN_CROSS_MAPS {
            if l.canonical_ticker == *ticker {
                let sym = l.venue_symbol.to_ascii_uppercase();
                // Symbol contains the *other* share class as a token (not as substring of self).
                if symbol_has_exact_ticker_token(&sym, forbidden_symbol_token)
                    && !symbol_has_exact_ticker_token(&sym, ticker)
                {
                    return Err(RegistryError::Validation(format!(
                        "forbidden share-class cross-map: ticker {} with venue_symbol {}",
                        l.canonical_ticker, l.venue_symbol
                    )));
                }
                // Explicit wrong-class symbols like xyz:GOOG under GOOGL.
                let other = forbidden_symbol_token;
                if sym.ends_with(&format!(":{other}"))
                    || sym == *other
                    || sym.starts_with(&format!("{other}-"))
                    || sym.starts_with(&format!("{other}_"))
                {
                    return Err(RegistryError::Validation(format!(
                        "forbidden share-class cross-map: ticker {} with venue_symbol {}",
                        l.canonical_ticker, l.venue_symbol
                    )));
                }
            }
        }
    }

    let mut pair_keys: HashSet<(String, String)> = HashSet::new();
    for p in pairs {
        if p.venue_a == p.venue_b {
            return Err(RegistryError::Validation(
                "pair venues must be distinct".into(),
            ));
        }
        let (a, b) = if p.venue_a <= p.venue_b {
            (p.venue_a.clone(), p.venue_b.clone())
        } else {
            (p.venue_b.clone(), p.venue_a.clone())
        };
        if !pair_keys.insert((a.clone(), b.clone())) {
            return Err(RegistryError::Validation(format!(
                "duplicate pair allowlist entry {a}↔{b}"
            )));
        }
    }

    if fees.fee_version.is_empty() {
        return Err(RegistryError::Validation(
            "fees.fee_version required".into(),
        ));
    }

    Ok(())
}

/// True if `symbol` contains `ticker` as a path/token segment (not mere substring).
fn symbol_has_exact_ticker_token(symbol_upper: &str, ticker: &str) -> bool {
    let t = ticker.to_ascii_uppercase();
    for part in symbol_upper.split(|c: char| !c.is_ascii_alphanumeric()) {
        if part == t {
            return true;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn rejects_goog_symbol_on_googl_ticker() {
        let instruments = vec![CanonicalInstrument {
            canonical_id: "equity:US:GOOGL".into(),
            canonical_ticker: "GOOGL".into(),
            issuer_or_underlier: "GOOGL".into(),
            share_class: "class_a".into(),
            instrument_type: "equity_perp".into(),
        }];
        let listings = vec![VenueListing {
            canonical_ticker: "GOOGL".into(),
            venue: "hyperliquid_xyz".into(),
            venue_symbol: "xyz:GOOG".into(),
            listed: true,
            instrument_type: "equity_perp".into(),
            share_class: "common".into(),
            contract_multiplier: dec!(1),
            quote_asset: "USDC".into(),
            collateral_asset: "USDC".into(),
            tick_size: dec!(0.01),
            lot_size: dec!(0.001),
            min_notional: None,
            trading_hours: "24/7".into(),
            oracle_provider: "x".into(),
            funding_interval: "1h".into(),
            corporate_action_policy: "exact".into(),
            require_runtime_discover: false,
            source_verified_at_utc: None,
        }];
        let err =
            validate_registry(&instruments, &listings, &[], &FeeTable::default()).unwrap_err();
        assert!(err.to_string().contains("share-class"));
    }
}
