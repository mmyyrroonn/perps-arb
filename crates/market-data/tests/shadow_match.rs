//! Primary/Shadow book matching: identity, hash, expiry, generation isolation, NotComparable.

use core_domain::BookSideLevel;
use market_data::{
    canonical_book_hash, MatchKind, ShadowMatcher, ShadowObservation, MATCH_WINDOW_NS,
};
use rust_decimal::Decimal;
use venue_api::ConnectionRole;

fn level(px: &str, qty: &str) -> BookSideLevel {
    BookSideLevel {
        unit_price_usd: Decimal::from_str_exact(px).unwrap(),
        canonical_qty: Decimal::from_str_exact(qty).unwrap(),
    }
}

fn hash_ab() -> [u8; 32] {
    canonical_book_hash(&[level("100", "1")], &[level("101", "1")])
}

fn hash_cd() -> [u8; 32] {
    canonical_book_hash(&[level("200", "2")], &[level("201", "2")])
}

fn obs(
    role: ConnectionRole,
    generation: u64,
    source_event_time_ns: Option<i128>,
    hash: [u8; 32],
    mono_ns: u128,
) -> ShadowObservation {
    ShadowObservation {
        venue_code: "hyperliquid_xyz".into(),
        instrument: "xyz:NVDA".into(),
        role,
        generation,
        source_event_time_ns,
        book_hash: hash,
        cursor: Some(format!("{role:?}:{generation}")),
        mono_ns,
    }
}

#[test]
fn matched_when_same_identity_and_same_hash() {
    let mut m = ShadowMatcher::new();
    let h = hash_ab();
    let t = 1_700_000_000_000_000_000i128;

    let out = m.observe(obs(ConnectionRole::Primary, 1, Some(t), h, 1_000));
    assert!(
        out.is_empty(),
        "primary alone is pending, not expired: {out:?}"
    );

    let out = m.observe(obs(ConnectionRole::Shadow, 2, Some(t), h, 2_000));
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].match_kind, MatchKind::Matched);
    assert_eq!(out[0].primary_hash, Some(h));
    assert_eq!(out[0].shadow_hash, Some(h));
    // Generations need not equal each other.
    assert_eq!(out[0].primary_generation, 1);
    assert_eq!(out[0].shadow_generation, 2);
    assert_ne!(out[0].primary_generation, out[0].shadow_generation);
}

#[test]
fn hash_conflict_when_same_identity_different_hash() {
    let mut m = ShadowMatcher::new();
    let t = 42i128;
    let _ = m.observe(obs(ConnectionRole::Primary, 1, Some(t), hash_ab(), 10));
    let out = m.observe(obs(ConnectionRole::Shadow, 1, Some(t), hash_cd(), 20));
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].match_kind, MatchKind::HashConflict);
    assert_eq!(out[0].primary_hash, Some(hash_ab()));
    assert_eq!(out[0].shadow_hash, Some(hash_cd()));
}

#[test]
fn primary_only_on_match_window_expiry() {
    let mut m = ShadowMatcher::new();
    let t = 100i128;
    let _ = m.observe(obs(ConnectionRole::Primary, 1, Some(t), hash_ab(), 0));
    let out = m.expire_before(MATCH_WINDOW_NS);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].match_kind, MatchKind::PrimaryOnly);
    assert_eq!(out[0].primary_hash, Some(hash_ab()));
    assert_eq!(out[0].shadow_hash, None);
}

#[test]
fn shadow_only_on_match_window_expiry() {
    let mut m = ShadowMatcher::new();
    let t = 100i128;
    let _ = m.observe(obs(ConnectionRole::Shadow, 3, Some(t), hash_cd(), 5));
    let out = m.expire_before(5 + MATCH_WINDOW_NS);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].match_kind, MatchKind::ShadowOnly);
    assert_eq!(out[0].shadow_hash, Some(hash_cd()));
    assert_eq!(out[0].primary_hash, None);
}

#[test]
fn not_expired_before_five_second_window() {
    let mut m = ShadowMatcher::new();
    let t = 7i128;
    let _ = m.observe(obs(ConnectionRole::Primary, 1, Some(t), hash_ab(), 100));
    let out = m.expire_before(100 + MATCH_WINDOW_NS - 1);
    assert!(out.is_empty());
    let out = m.expire_before(100 + MATCH_WINDOW_NS);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].match_kind, MatchKind::PrimaryOnly);
}

#[test]
fn generation_change_isolates_stale_pending_without_requiring_equal_gens() {
    let mut m = ShadowMatcher::new();
    let t = 55i128;
    // Primary gen 1 pending at identity t.
    let _ = m.observe(obs(ConnectionRole::Primary, 1, Some(t), hash_ab(), 0));
    // Primary reconnects (gen 2): stale gen-1 pending for this instrument is dropped.
    let out = m.observe(obs(ConnectionRole::Primary, 2, Some(t + 1), hash_ab(), 10));
    assert!(
        out.iter().all(|o| o.match_kind != MatchKind::Matched),
        "stale primary must not silently match: {out:?}"
    );
    // Shadow gen 9 (≠ primary gen) arrives for the *new* identity t+1 → match allowed.
    let out = m.observe(obs(ConnectionRole::Shadow, 9, Some(t + 1), hash_ab(), 20));
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].match_kind, MatchKind::Matched);
    assert_eq!(out[0].primary_generation, 2);
    assert_eq!(out[0].shadow_generation, 9);

    // Old identity t has no partner and is gone (isolated), not still pending.
    let expired = m.expire_before(MATCH_WINDOW_NS * 2);
    assert!(
        !expired
            .iter()
            .any(|o| o.source_event_time_ns == Some(t) && o.match_kind == MatchKind::PrimaryOnly),
        "gen-1 pending at t must have been isolated/dropped: {expired:?}"
    );
}

#[test]
fn missing_source_event_time_is_not_comparable() {
    let mut m = ShadowMatcher::new();
    let out = m.observe(obs(ConnectionRole::Primary, 1, None, hash_ab(), 1));
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].match_kind, MatchKind::NotComparable);
    assert_eq!(out[0].primary_hash, Some(hash_ab()));

    let out = m.observe(obs(ConnectionRole::Shadow, 1, None, hash_cd(), 2));
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].match_kind, MatchKind::NotComparable);
}

#[test]
fn not_comparable_never_coerced_to_matched_even_if_hashes_equal() {
    let mut m = ShadowMatcher::new();
    let h = hash_ab();
    // REST/WS style: both sides present without alignable source times.
    let out_p = m.observe(obs(ConnectionRole::Primary, 1, None, h, 1));
    let out_s = m.observe(obs(ConnectionRole::Shadow, 1, None, h, 2));
    assert_eq!(out_p[0].match_kind, MatchKind::NotComparable);
    assert_eq!(out_s[0].match_kind, MatchKind::NotComparable);
    assert_ne!(out_p[0].match_kind, MatchKind::Matched);
    assert_ne!(out_s[0].match_kind, MatchKind::Matched);

    // Explicit helper used by REST audit path.
    let kind = market_data::classify_time_aligned_hashes(None, None, h, h);
    assert_eq!(kind, MatchKind::NotComparable);
    assert_ne!(kind, MatchKind::Matched);

    let kind = market_data::classify_time_aligned_hashes(Some(1), Some(2), h, h);
    assert_eq!(
        kind,
        MatchKind::NotComparable,
        "different source times are not time-aligned"
    );
    assert_ne!(kind, MatchKind::Matched);
}

#[test]
fn classify_time_aligned_same_time_compares_hash() {
    let h = hash_ab();
    let other = hash_cd();
    assert_eq!(
        market_data::classify_time_aligned_hashes(Some(9), Some(9), h, h),
        MatchKind::Matched
    );
    assert_eq!(
        market_data::classify_time_aligned_hashes(Some(9), Some(9), h, other),
        MatchKind::HashConflict
    );
}

#[test]
fn canonical_book_hash_is_order_insensitive_within_side() {
    let a = canonical_book_hash(
        &[level("99", "1"), level("100", "2")],
        &[level("101", "1"), level("102", "3")],
    );
    let b = canonical_book_hash(
        &[level("100", "2"), level("99", "1")],
        &[level("102", "3"), level("101", "1")],
    );
    assert_eq!(a, b);
    assert_ne!(a, hash_cd());
}

#[test]
fn match_kind_wire_tags_are_stable() {
    assert_eq!(MatchKind::Matched.as_str(), "Matched");
    assert_eq!(MatchKind::HashConflict.as_str(), "HashConflict");
    assert_eq!(MatchKind::PrimaryOnly.as_str(), "PrimaryOnly");
    assert_eq!(MatchKind::ShadowOnly.as_str(), "ShadowOnly");
    assert_eq!(MatchKind::NotComparable.as_str(), "NotComparable");
}

#[test]
fn match_kind_audit_tags_match_transport_audit_check() {
    // Domain → 002_transport_audit.sql CHECK set (write-boundary mapping).
    assert_eq!(MatchKind::Matched.as_audit_str(), "Matched");
    assert_eq!(MatchKind::HashConflict.as_audit_str(), "Conflict");
    assert_eq!(MatchKind::PrimaryOnly.as_audit_str(), "OnlyPrimary");
    assert_eq!(MatchKind::ShadowOnly.as_audit_str(), "OnlyShadow");
    assert_eq!(MatchKind::NotComparable.as_audit_str(), "Unavailable");
}

#[test]
fn inserted_match_kind_audit_values_pass_sqlite_check() {
    use storage::{paths, ShadowMatchRow, TransportAuditStore};

    let dir = tempfile::tempdir().unwrap();
    let store = TransportAuditStore::open(&paths::transport_audit_db(dir.path())).unwrap();

    let kinds = [
        MatchKind::Matched,
        MatchKind::HashConflict,
        MatchKind::PrimaryOnly,
        MatchKind::ShadowOnly,
        MatchKind::NotComparable,
    ];
    for (i, kind) in kinds.iter().enumerate() {
        let row = ShadowMatchRow {
            venue_code: "hyperliquid_xyz".into(),
            instrument: format!("xyz:TEST{i}"),
            primary_generation: 1,
            shadow_generation: 1,
            match_kind: kind.as_audit_str().into(),
            primary_hash: None,
            shadow_hash: None,
            primary_cursor: None,
            shadow_cursor: None,
            window_start_mono_ns: None,
            window_end_mono_ns: None,
            semantic_ingest_seq: None,
            recorded_wall_utc_ns: 1_700_000_000_000_000_000,
            recorded_mono_ns: 1000 + i as u128,
        };
        store
            .insert_shadow_match(&row)
            .unwrap_or_else(|e| panic!("CHECK failed for {}: {e}", kind.as_audit_str()));
    }
    assert_eq!(store.count_shadow_matches().unwrap(), kinds.len() as u64);

    // Wire/domain names that are NOT in the CHECK set must still be rejected.
    for bad in ["HashConflict", "PrimaryOnly", "ShadowOnly", "NotComparable"] {
        let row = ShadowMatchRow {
            venue_code: "hyperliquid_xyz".into(),
            instrument: "xyz:BAD".into(),
            primary_generation: 0,
            shadow_generation: 0,
            match_kind: bad.into(),
            primary_hash: None,
            shadow_hash: None,
            primary_cursor: None,
            shadow_cursor: None,
            window_start_mono_ns: None,
            window_end_mono_ns: None,
            semantic_ingest_seq: None,
            recorded_wall_utc_ns: 1_700_000_000_000_000_001,
            recorded_mono_ns: 9999,
        };
        assert!(
            store.insert_shadow_match(&row).is_err(),
            "expected CHECK reject for wire name {bad}"
        );
    }
}
