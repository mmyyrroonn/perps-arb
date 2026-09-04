//! Mapping rules for instrument-registry (Task 8).
//!
//! - GOOG ≠ GOOGL forever (share class isolation).
//! - Exact ticker only; missing listing on either leg → Unsupported
//!   and excluded from coverage denominator.
//! - Versioned metadata hash is stable and enters DataCohort.

use instrument_registry::{
    load_registry_from_dir, CanonicalInstrument, InstrumentRegistry, ListingStatus, PairAllow,
    PairListingStatus, UnsupportedReason, VenueListing,
};
use rust_decimal_macros::dec;
use std::path::PathBuf;

fn workspace_config_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../config")
}

fn base_listing(venue: &str, ticker: &str, symbol: &str) -> VenueListing {
    VenueListing {
        canonical_ticker: ticker.into(),
        venue: venue.into(),
        venue_symbol: symbol.into(),
        listed: true,
        instrument_type: "equity_perp".into(),
        share_class: "common".into(),
        contract_multiplier: dec!(1),
        quote_asset: "USDC".into(),
        collateral_asset: "USDC".into(),
        tick_size: dec!(0.01),
        lot_size: dec!(0.001),
        min_notional: None,
        trading_hours: "24/7_subject_to_oracle".into(),
        oracle_provider: "unknown".into(),
        funding_interval: "1h".into(),
        corporate_action_policy: "exact_ticker_no_auto_merge".into(),
        require_runtime_discover: false,
        source_verified_at_utc: None,
    }
}

fn registry_with(
    instruments: Vec<CanonicalInstrument>,
    listings: Vec<VenueListing>,
    pairs: Vec<PairAllow>,
) -> InstrumentRegistry {
    InstrumentRegistry::from_parts(instruments, listings, pairs, Default::default(), vec![])
        .expect("test registry should validate")
}

#[test]
fn goog_googl_not_merged() {
    let instruments = vec![
        CanonicalInstrument {
            canonical_id: "equity:US:GOOG".into(),
            canonical_ticker: "GOOG".into(),
            issuer_or_underlier: "GOOG".into(),
            share_class: "class_c_no_vote".into(),
            instrument_type: "equity_perp".into(),
        },
        CanonicalInstrument {
            canonical_id: "equity:US:GOOGL".into(),
            canonical_ticker: "GOOGL".into(),
            issuer_or_underlier: "GOOGL".into(),
            share_class: "class_a_voting".into(),
            instrument_type: "equity_perp".into(),
        },
    ];
    let listings = vec![
        base_listing("hyperliquid_xyz", "GOOG", "xyz:GOOG"),
        base_listing("hyperliquid_xyz", "GOOGL", "xyz:GOOGL"),
    ];
    let reg = registry_with(instruments, listings, vec![]);

    let goog = reg
        .listing("hyperliquid_xyz", "GOOG")
        .expect("GOOG listing");
    let googl = reg
        .listing("hyperliquid_xyz", "GOOGL")
        .expect("GOOGL listing");

    assert_ne!(goog.canonical_ticker, googl.canonical_ticker);
    assert_ne!(goog.venue_symbol, googl.venue_symbol);
    assert_eq!(reg.canonical_id("GOOG"), Some("equity:US:GOOG"));
    assert_eq!(reg.canonical_id("GOOGL"), Some("equity:US:GOOGL"));
    assert_ne!(
        reg.canonical_instrument_id("GOOG"),
        reg.canonical_instrument_id("GOOGL")
    );

    // Cross-map is rejected at validation time.
    let bad = InstrumentRegistry::from_parts(
        vec![CanonicalInstrument {
            canonical_id: "equity:US:GOOGL".into(),
            canonical_ticker: "GOOGL".into(),
            issuer_or_underlier: "GOOGL".into(),
            share_class: "class_a_voting".into(),
            instrument_type: "equity_perp".into(),
        }],
        vec![VenueListing {
            // Illegal: GOOGL ticker bound to GOOG venue symbol without dual identity.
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
        }],
        vec![],
        Default::default(),
        vec![],
    );
    assert!(
        bad.is_err(),
        "GOOG symbol must not map onto GOOGL canonical"
    );
}

#[test]
fn unsupported_pair_ticker_excluded_from_denominator_flag() {
    let instruments = vec![CanonicalInstrument {
        canonical_id: "equity:US:NVDA".into(),
        canonical_ticker: "NVDA".into(),
        issuer_or_underlier: "NVDA".into(),
        share_class: "common".into(),
        instrument_type: "equity_perp".into(),
    }];
    // Listed only on HL — missing on Lighter → Unsupported for HL↔Lighter.
    let listings = vec![base_listing("hyperliquid_xyz", "NVDA", "xyz:NVDA")];
    let pairs = vec![PairAllow {
        venue_a: "hyperliquid_xyz".into(),
        venue_b: "lighter_standard".into(),
        enabled: true,
    }];
    let reg = registry_with(instruments, listings, pairs);

    let status = reg.pair_status("hyperliquid_xyz", "lighter_standard", "NVDA");
    match &status {
        PairListingStatus::Unsupported { reason, .. } => match reason {
            UnsupportedReason::MissingListing { venue } => {
                assert_eq!(venue, "lighter_standard");
            }
            other => panic!("expected MissingListing, got {other:?}"),
        },
        PairListingStatus::Supported { .. } => panic!("expected Unsupported"),
    }
    assert!(!status.counts_in_coverage_denominator());
    assert_eq!(status.listing_status(), ListingStatus::Unsupported);
}

#[test]
fn supported_pair_counts_in_denominator() {
    let instruments = vec![CanonicalInstrument {
        canonical_id: "equity:US:NVDA".into(),
        canonical_ticker: "NVDA".into(),
        issuer_or_underlier: "NVDA".into(),
        share_class: "common".into(),
        instrument_type: "equity_perp".into(),
    }];
    let listings = vec![
        base_listing("hyperliquid_xyz", "NVDA", "xyz:NVDA"),
        base_listing("lighter_standard", "NVDA", "PLACEHOLDER:NVDA"),
    ];
    let pairs = vec![PairAllow {
        venue_a: "hyperliquid_xyz".into(),
        venue_b: "lighter_standard".into(),
        enabled: true,
    }];
    let reg = registry_with(instruments, listings, pairs);
    let status = reg.pair_status("hyperliquid_xyz", "lighter_standard", "NVDA");
    assert!(matches!(status, PairListingStatus::Supported { .. }));
    assert!(status.counts_in_coverage_denominator());
}

#[test]
fn m0_config_loads_six_tickers_four_venues_and_core_pair_allowlist() {
    let reg = load_registry_from_dir(&workspace_config_dir()).expect("load M0 config");

    let tickers = ["NVDA", "TSLA", "CRCL", "HOOD", "MU", "SNDK"];
    let core_venues = ["hyperliquid_xyz", "lighter_standard", "grvt"];
    let candidate_venues = ["extended_direct"];
    for t in tickers {
        assert!(reg.canonical_id(t).is_some(), "missing canonical for {t}");
        for v in core_venues.iter().chain(candidate_venues.iter()) {
            let listing = reg
                .listing(v, t)
                .unwrap_or_else(|| panic!("missing {v}/{t}"));
            assert!(listing.listed, "{v}/{t} should be listed");
        }
    }

    assert_eq!(
        reg.canonical_id("MSFT"),
        Some("equity:US:MSFT"),
        "leaving M0 must not delete the generic MSFT registry entry"
    );
    for venue in core_venues.iter().chain(candidate_venues.iter()) {
        assert!(
            reg.listing(venue, "MSFT").is_some(),
            "leaving M0 must not delete the generic {venue}/MSFT listing"
        );
    }
    let expected_hood = [
        (
            "hyperliquid_xyz",
            "xyz:HOOD",
            false,
            dec!(0.01),
            dec!(0.001),
            None,
        ),
        (
            "lighter_standard",
            "108",
            true,
            dec!(0.001),
            dec!(0.001),
            Some(dec!(10)),
        ),
        (
            "grvt",
            "HOOD_USDT_Perp",
            true,
            dec!(0.01),
            dec!(0.01),
            Some(dec!(5)),
        ),
    ];
    for (venue, native_symbol, require_runtime_discover, tick_size, lot_size, min_notional) in
        expected_hood
    {
        let listing = reg
            .listing(venue, "HOOD")
            .unwrap_or_else(|| panic!("missing {venue}/HOOD"));
        assert!(listing.listed, "{venue}/HOOD must be active");
        assert_eq!(listing.venue_symbol, native_symbol);
        assert_eq!(
            listing.require_runtime_discover, require_runtime_discover,
            "{venue}/HOOD discovery contract"
        );
        assert_eq!(listing.contract_multiplier, dec!(1));
        assert_eq!(listing.tick_size, tick_size, "{venue}/HOOD tick size");
        assert_eq!(listing.lot_size, lot_size, "{venue}/HOOD lot size");
        assert_eq!(
            listing.min_notional, min_notional,
            "{venue}/HOOD minimum notional"
        );
        assert_eq!(
            listing.corporate_action_policy,
            "exact_ticker_no_auto_merge"
        );
    }

    // GOOG and GOOGL ship as distinct instruments even outside M0 pair matrix.
    assert_ne!(reg.canonical_id("GOOG"), reg.canonical_id("GOOGL"));
    assert_eq!(reg.canonical_id("GOOG"), Some("equity:US:GOOG"));
    assert_eq!(reg.canonical_id("GOOGL"), Some("equity:US:GOOGL"));

    // V7: three core pairs only (Extended is candidate, not forced core).
    let expected_core_pairs = [
        ("hyperliquid_xyz", "lighter_standard"),
        ("hyperliquid_xyz", "grvt"),
        ("grvt", "lighter_standard"),
    ];
    assert_eq!(
        reg.pairs().iter().filter(|p| p.enabled).count(),
        expected_core_pairs.len(),
        "enabled pair count must match M0 core allowlist"
    );
    for (a, b) in expected_core_pairs {
        assert!(reg.pair_enabled(a, b), "pair {a}↔{b} must be allowlisted");
        for t in tickers {
            let st = reg.pair_status(a, b, t);
            assert!(
                st.counts_in_coverage_denominator(),
                "{a}↔{b} {t} should be Supported for M0 core"
            );
        }
    }

    // Extended remains listed but is not an enabled core pair (candidate semantics).
    assert!(
        !reg.pair_enabled("hyperliquid_xyz", "extended_direct"),
        "HL↔Extended must not be an enabled core pair"
    );
    let ext_pair = reg.pair_status("hyperliquid_xyz", "extended_direct", "NVDA");
    assert!(!ext_pair.counts_in_coverage_denominator());
    match &ext_pair {
        PairListingStatus::Unsupported { reason, .. } => {
            assert!(
                matches!(reason, UnsupportedReason::NotInAllowlist),
                "expected NotInAllowlist for candidate Extended pair, got {reason:?}"
            );
        }
        PairListingStatus::Supported { .. } => {
            panic!("HL↔Extended must be Unsupported/candidate, not Supported core")
        }
    }

    // Other non-allowlisted pairs stay out of denominator.
    let not_allow = reg.pair_status("grvt", "extended_direct", "NVDA");
    assert!(!not_allow.counts_in_coverage_denominator());
}

#[test]
fn instrument_metadata_version_is_stable_and_changes_with_listing() {
    let instruments = vec![CanonicalInstrument {
        canonical_id: "equity:US:NVDA".into(),
        canonical_ticker: "NVDA".into(),
        issuer_or_underlier: "NVDA".into(),
        share_class: "common".into(),
        instrument_type: "equity_perp".into(),
    }];
    let listings = vec![base_listing("hyperliquid_xyz", "NVDA", "xyz:NVDA")];
    let reg1 = registry_with(instruments.clone(), listings.clone(), vec![]);
    let reg2 = registry_with(instruments.clone(), listings, vec![]);
    assert_eq!(reg1.metadata_version(), reg2.metadata_version());
    assert!(!reg1.metadata_version().is_empty());
    assert_eq!(reg1.metadata_version().len(), 64); // blake3 hex

    let mut listings_changed = vec![base_listing("hyperliquid_xyz", "NVDA", "xyz:NVDA")];
    listings_changed[0].contract_multiplier = dec!(2);
    let reg3 = registry_with(instruments, listings_changed, vec![]);
    assert_ne!(reg1.metadata_version(), reg3.metadata_version());
}

#[test]
fn metadata_version_feeds_data_cohort_parts() {
    use core_domain::{
        DataCohortId, DataCohortParts, Direction, PairId, SessionClass, TargetBucketUsd,
    };

    let reg = load_registry_from_dir(&workspace_config_dir()).expect("load");
    let base = DataCohortParts {
        code_version: "0.1.0",
        structural_config_version: "s1",
        instrument_metadata_version: reg.metadata_version(),
        fx_provider_version: "f1",
        fee_version: reg.fee_version(),
        adapter_schema_versions: "a1",
        pair_id: PairId::from_bytes([9; 32]),
        direction: Direction::SellABuyB,
        target_bucket_usd: TargetBucketUsd::U1k,
        session_class: SessionClass::Regular,
    };
    let mut other = base.clone();
    other.instrument_metadata_version = "mutated";
    assert_ne!(DataCohortId::compute(&base), DataCohortId::compute(&other));
}
