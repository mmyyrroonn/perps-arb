//! Deterministic instrument metadata / venue structural versions (blake3 hex).

use crate::load::{CanonicalInstrument, FeeTable, PairAllow, VenueConfig, VenueListing};
use core_domain::domain_hash;
use hex::encode as hex_encode;

/// Stable multi-part hash of instruments + listings + pairs + fee version.
///
/// Field order is fixed; listings/instruments are sorted so map iteration
/// order cannot change the version.
pub fn compute_instrument_metadata_version(
    instruments: &[CanonicalInstrument],
    listings: &[VenueListing],
    pairs: &[PairAllow],
    fees: &FeeTable,
) -> String {
    let mut inst = instruments.to_vec();
    inst.sort_by(|a, b| a.canonical_ticker.cmp(&b.canonical_ticker));

    let mut list = listings.to_vec();
    list.sort_by(|a, b| (&a.venue, &a.canonical_ticker).cmp(&(&b.venue, &b.canonical_ticker)));

    let mut prs = pairs.to_vec();
    prs.sort_by(|a, b| {
        let (a0, a1) = ordered_pair(&a.venue_a, &a.venue_b);
        let (b0, b1) = ordered_pair(&b.venue_a, &b.venue_b);
        (a0, a1, a.enabled).cmp(&(b0, b1, b.enabled))
    });

    let mut parts: Vec<Vec<u8>> = Vec::new();
    parts.push(b"instrument_metadata_v1".to_vec());

    for i in &inst {
        parts.push(b"instrument".to_vec());
        parts.push(i.canonical_id.as_bytes().to_vec());
        parts.push(i.canonical_ticker.as_bytes().to_vec());
        parts.push(i.issuer_or_underlier.as_bytes().to_vec());
        parts.push(i.share_class.as_bytes().to_vec());
        parts.push(i.instrument_type.as_bytes().to_vec());
    }

    for l in &list {
        parts.push(b"listing".to_vec());
        parts.push(l.canonical_ticker.as_bytes().to_vec());
        parts.push(l.venue.as_bytes().to_vec());
        parts.push(l.venue_symbol.as_bytes().to_vec());
        parts.push([u8::from(l.listed)].to_vec());
        parts.push(l.instrument_type.as_bytes().to_vec());
        parts.push(l.share_class.as_bytes().to_vec());
        parts.push(l.contract_multiplier.normalize().to_string().into_bytes());
        parts.push(l.quote_asset.as_bytes().to_vec());
        parts.push(l.collateral_asset.as_bytes().to_vec());
        parts.push(l.tick_size.normalize().to_string().into_bytes());
        parts.push(l.lot_size.normalize().to_string().into_bytes());
        if let Some(mn) = l.min_notional {
            parts.push(mn.normalize().to_string().into_bytes());
        } else {
            parts.push(b"-".to_vec());
        }
        parts.push(l.trading_hours.as_bytes().to_vec());
        parts.push(l.oracle_provider.as_bytes().to_vec());
        parts.push(l.funding_interval.as_bytes().to_vec());
        parts.push(l.corporate_action_policy.as_bytes().to_vec());
        parts.push([u8::from(l.require_runtime_discover)].to_vec());
    }

    for p in &prs {
        let (a, b) = ordered_pair(&p.venue_a, &p.venue_b);
        parts.push(b"pair".to_vec());
        parts.push(a.as_bytes().to_vec());
        parts.push(b.as_bytes().to_vec());
        parts.push([u8::from(p.enabled)].to_vec());
    }

    parts.push(b"fee_version".to_vec());
    parts.push(fees.fee_version.as_bytes().to_vec());
    for f in &fees.venues {
        parts.push(b"fee".to_vec());
        parts.push(f.venue.as_bytes().to_vec());
        parts.push(f.maker_bps.normalize().to_string().into_bytes());
        parts.push(f.taker_bps.normalize().to_string().into_bytes());
    }

    let refs: Vec<&[u8]> = parts.iter().map(|p| p.as_slice()).collect();
    hex_encode(domain_hash(&refs))
}

fn ordered_pair<'a>(a: &'a str, b: &'a str) -> (&'a str, &'a str) {
    if a <= b {
        (a, b)
    } else {
        (b, a)
    }
}

/// Stable hash of venue endpoint / schema / sequence policy (structural).
///
/// Covers public REST/WS endpoints, sequence mode, product submarket, and
/// collateral. Display name and free-form notes are excluded (non-semantic).
pub fn compute_venue_structural_version(venues: &[VenueConfig]) -> String {
    let mut vs = venues.to_vec();
    vs.sort_by(|a, b| a.venue_code.cmp(&b.venue_code));

    let mut parts: Vec<Vec<u8>> = Vec::new();
    parts.push(b"venue_structural_v1".to_vec());
    for v in &vs {
        parts.push(b"venue".to_vec());
        parts.push(v.venue_code.as_bytes().to_vec());
        parts.push(v.rest_base_url.as_bytes().to_vec());
        parts.push(v.ws_url.as_bytes().to_vec());
        parts.push(v.sequence_mode.as_bytes().to_vec());
        parts.push(v.product_submarket.as_bytes().to_vec());
        parts.push(v.collateral.as_bytes().to_vec());
    }
    let refs: Vec<&[u8]> = parts.iter().map(|p| p.as_slice()).collect();
    hex_encode(domain_hash(&refs))
}
