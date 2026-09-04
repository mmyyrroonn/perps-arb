//! Primary / Shadow book matching (V8 Task 5).
//!
//! Identity key: `(venue, instrument, source_event_time_ns)`.
//! Pending observations wait up to [`MATCH_WINDOW_NS`] (five seconds of
//! monotonic time) for a counterpart, then expire as `PrimaryOnly` /
//! `ShadowOnly`. When both sides share an identity, compare
//! [`canonical_book_hash`]: equal → `Matched`, else → `HashConflict`.
//!
//! Connection generations isolate stale pending entries for that role; Primary
//! and Shadow generation numbers are **not** required to equal each other.
//!
//! [`MatchKind::NotComparable`] is used when source times are missing or not
//! time-aligned (e.g. REST vs WS). It is never coerced to `Matched`.

use std::collections::HashMap;

use core_domain::{domain_hash, BookSideLevel};
use serde::{Deserialize, Serialize};
use venue_api::ConnectionRole;

/// Five-second matching window (nanoseconds of monotonic clock).
pub const MATCH_WINDOW_NS: u128 = 5_000_000_000;

/// Classification of a primary/shadow (or REST/WS) book comparison.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum MatchKind {
    Matched,
    HashConflict,
    PrimaryOnly,
    ShadowOnly,
    NotComparable,
}

impl MatchKind {
    /// Stable domain / wire tag (tests and logs assert these names).
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Matched => "Matched",
            Self::HashConflict => "HashConflict",
            Self::PrimaryOnly => "PrimaryOnly",
            Self::ShadowOnly => "ShadowOnly",
            Self::NotComparable => "NotComparable",
        }
    }

    /// SQLite `shadow_matches.match_kind` values allowed by
    /// `002_transport_audit.sql` CHECK:
    /// `('Matched', 'Conflict', 'Unavailable', 'OnlyPrimary', 'OnlyShadow')`.
    ///
    /// Domain names map as: HashConflict→Conflict, PrimaryOnly→OnlyPrimary,
    /// ShadowOnly→OnlyShadow, NotComparable→Unavailable.
    pub const fn as_audit_str(self) -> &'static str {
        match self {
            Self::Matched => "Matched",
            Self::HashConflict => "Conflict",
            Self::PrimaryOnly => "OnlyPrimary",
            Self::ShadowOnly => "OnlyShadow",
            Self::NotComparable => "Unavailable",
        }
    }
}

impl std::fmt::Display for MatchKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// One side's book observation fed into the matcher.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShadowObservation {
    pub venue_code: String,
    pub instrument: String,
    pub role: ConnectionRole,
    pub generation: u64,
    pub source_event_time_ns: Option<i128>,
    pub book_hash: [u8; 32],
    pub cursor: Option<String>,
    /// Monotonic receive time for the matching window.
    pub mono_ns: u128,
}

/// Result of a match attempt or expiry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MatchOutcome {
    pub venue_code: String,
    pub instrument: String,
    pub match_kind: MatchKind,
    pub primary_generation: u64,
    pub shadow_generation: u64,
    pub primary_hash: Option<[u8; 32]>,
    pub shadow_hash: Option<[u8; 32]>,
    pub primary_cursor: Option<String>,
    pub shadow_cursor: Option<String>,
    pub window_start_mono_ns: Option<u128>,
    pub window_end_mono_ns: Option<u128>,
    pub source_event_time_ns: Option<i128>,
}

#[derive(Clone, Debug)]
struct PendingEntry {
    generation: u64,
    hash: [u8; 32],
    cursor: Option<String>,
    received_mono_ns: u128,
}

type IdentityKey = (String, String, i128); // venue, instrument, source_event_time_ns
type InstrKey = (String, String); // venue, instrument

/// In-memory primary/shadow matcher.
#[derive(Debug)]
pub struct ShadowMatcher {
    match_window_ns: u128,
    primary_pending: HashMap<IdentityKey, PendingEntry>,
    shadow_pending: HashMap<IdentityKey, PendingEntry>,
    /// Last observed connection generation per (venue, instrument) for Primary.
    primary_generation: HashMap<InstrKey, u64>,
    /// Last observed connection generation per (venue, instrument) for Shadow.
    shadow_generation: HashMap<InstrKey, u64>,
}

impl Default for ShadowMatcher {
    fn default() -> Self {
        Self::new()
    }
}

impl ShadowMatcher {
    pub fn new() -> Self {
        Self {
            match_window_ns: MATCH_WINDOW_NS,
            primary_pending: HashMap::new(),
            shadow_pending: HashMap::new(),
            primary_generation: HashMap::new(),
            shadow_generation: HashMap::new(),
        }
    }

    pub fn with_window_ns(match_window_ns: u128) -> Self {
        Self {
            match_window_ns,
            primary_pending: HashMap::new(),
            shadow_pending: HashMap::new(),
            primary_generation: HashMap::new(),
            shadow_generation: HashMap::new(),
        }
    }

    pub fn match_window_ns(&self) -> u128 {
        self.match_window_ns
    }

    /// Ingest one observation; may return zero or more outcomes (expiry + match).
    pub fn observe(&mut self, obs: ShadowObservation) -> Vec<MatchOutcome> {
        let mut out = self.expire_before(obs.mono_ns);

        // Missing source event time → cannot form identity → NotComparable.
        let Some(source_t) = obs.source_event_time_ns else {
            out.push(not_comparable_outcome(&obs));
            return out;
        };

        let instr = (obs.venue_code.clone(), obs.instrument.clone());
        let identity: IdentityKey = (obs.venue_code.clone(), obs.instrument.clone(), source_t);

        match obs.role {
            ConnectionRole::Primary => {
                self.isolate_if_generation_changed(ConnectionRole::Primary, &instr, obs.generation);
                self.primary_generation.insert(instr, obs.generation);
                if let Some(shadow) = self.shadow_pending.remove(&identity) {
                    out.push(compare_pair(
                        &obs.venue_code,
                        &obs.instrument,
                        source_t,
                        obs.generation,
                        obs.book_hash,
                        obs.cursor.clone(),
                        obs.mono_ns,
                        shadow.generation,
                        shadow.hash,
                        shadow.cursor,
                        shadow.received_mono_ns,
                    ));
                } else {
                    self.primary_pending.insert(
                        identity,
                        PendingEntry {
                            generation: obs.generation,
                            hash: obs.book_hash,
                            cursor: obs.cursor,
                            received_mono_ns: obs.mono_ns,
                        },
                    );
                }
            }
            ConnectionRole::Shadow => {
                self.isolate_if_generation_changed(ConnectionRole::Shadow, &instr, obs.generation);
                self.shadow_generation.insert(instr, obs.generation);
                if let Some(primary) = self.primary_pending.remove(&identity) {
                    out.push(compare_pair(
                        &obs.venue_code,
                        &obs.instrument,
                        source_t,
                        primary.generation,
                        primary.hash,
                        primary.cursor,
                        primary.received_mono_ns,
                        obs.generation,
                        obs.book_hash,
                        obs.cursor.clone(),
                        obs.mono_ns,
                    ));
                } else {
                    self.shadow_pending.insert(
                        identity,
                        PendingEntry {
                            generation: obs.generation,
                            hash: obs.book_hash,
                            cursor: obs.cursor,
                            received_mono_ns: obs.mono_ns,
                        },
                    );
                }
            }
        }

        out
    }

    /// Expire pending entries whose receive mono is strictly older than
    /// `now_mono_ns - match_window` (i.e. age >= window).
    pub fn expire_before(&mut self, now_mono_ns: u128) -> Vec<MatchOutcome> {
        let window = self.match_window_ns;
        let mut out = Vec::new();

        let primary_expired: Vec<IdentityKey> = self
            .primary_pending
            .iter()
            .filter(|(_, e)| now_mono_ns.saturating_sub(e.received_mono_ns) >= window)
            .map(|(k, _)| k.clone())
            .collect();
        for key in primary_expired {
            if let Some(e) = self.primary_pending.remove(&key) {
                out.push(MatchOutcome {
                    venue_code: key.0,
                    instrument: key.1,
                    match_kind: MatchKind::PrimaryOnly,
                    primary_generation: e.generation,
                    shadow_generation: 0,
                    primary_hash: Some(e.hash),
                    shadow_hash: None,
                    primary_cursor: e.cursor,
                    shadow_cursor: None,
                    window_start_mono_ns: Some(e.received_mono_ns),
                    window_end_mono_ns: Some(e.received_mono_ns.saturating_add(window)),
                    source_event_time_ns: Some(key.2),
                });
            }
        }

        let shadow_expired: Vec<IdentityKey> = self
            .shadow_pending
            .iter()
            .filter(|(_, e)| now_mono_ns.saturating_sub(e.received_mono_ns) >= window)
            .map(|(k, _)| k.clone())
            .collect();
        for key in shadow_expired {
            if let Some(e) = self.shadow_pending.remove(&key) {
                out.push(MatchOutcome {
                    venue_code: key.0,
                    instrument: key.1,
                    match_kind: MatchKind::ShadowOnly,
                    primary_generation: 0,
                    shadow_generation: e.generation,
                    primary_hash: None,
                    shadow_hash: Some(e.hash),
                    primary_cursor: None,
                    shadow_cursor: e.cursor,
                    window_start_mono_ns: Some(e.received_mono_ns),
                    window_end_mono_ns: Some(e.received_mono_ns.saturating_add(window)),
                    source_event_time_ns: Some(key.2),
                });
            }
        }

        out
    }

    /// Drop pending entries for `role` on this instrument when generation advances.
    fn isolate_if_generation_changed(
        &mut self,
        role: ConnectionRole,
        instr: &InstrKey,
        new_gen: u64,
    ) {
        let prev = match role {
            ConnectionRole::Primary => self.primary_generation.get(instr).copied(),
            ConnectionRole::Shadow => self.shadow_generation.get(instr).copied(),
        };
        let Some(prev_gen) = prev else {
            return;
        };
        if prev_gen == new_gen {
            return;
        }
        // Drop all pending for this venue+instrument on this role (stale generation).
        let map = match role {
            ConnectionRole::Primary => &mut self.primary_pending,
            ConnectionRole::Shadow => &mut self.shadow_pending,
        };
        map.retain(|k, _| !(k.0 == instr.0 && k.1 == instr.1));
    }
}

#[allow(clippy::too_many_arguments)]
fn compare_pair(
    venue: &str,
    instrument: &str,
    source_t: i128,
    primary_generation: u64,
    primary_hash: [u8; 32],
    primary_cursor: Option<String>,
    primary_mono: u128,
    shadow_generation: u64,
    shadow_hash: [u8; 32],
    shadow_cursor: Option<String>,
    shadow_mono: u128,
) -> MatchOutcome {
    let kind = if primary_hash == shadow_hash {
        MatchKind::Matched
    } else {
        MatchKind::HashConflict
    };
    let start = primary_mono.min(shadow_mono);
    let end = primary_mono.max(shadow_mono);
    MatchOutcome {
        venue_code: venue.into(),
        instrument: instrument.into(),
        match_kind: kind,
        primary_generation,
        shadow_generation,
        primary_hash: Some(primary_hash),
        shadow_hash: Some(shadow_hash),
        primary_cursor,
        shadow_cursor,
        window_start_mono_ns: Some(start),
        window_end_mono_ns: Some(end),
        source_event_time_ns: Some(source_t),
    }
}

fn not_comparable_outcome(obs: &ShadowObservation) -> MatchOutcome {
    let (
        primary_hash,
        shadow_hash,
        primary_generation,
        shadow_generation,
        primary_cursor,
        shadow_cursor,
    ) = match obs.role {
        ConnectionRole::Primary => (
            Some(obs.book_hash),
            None,
            obs.generation,
            0,
            obs.cursor.clone(),
            None,
        ),
        ConnectionRole::Shadow => (
            None,
            Some(obs.book_hash),
            0,
            obs.generation,
            None,
            obs.cursor.clone(),
        ),
    };
    MatchOutcome {
        venue_code: obs.venue_code.clone(),
        instrument: obs.instrument.clone(),
        match_kind: MatchKind::NotComparable,
        primary_generation,
        shadow_generation,
        primary_hash,
        shadow_hash,
        primary_cursor,
        shadow_cursor,
        window_start_mono_ns: Some(obs.mono_ns),
        window_end_mono_ns: Some(obs.mono_ns),
        source_event_time_ns: obs.source_event_time_ns,
    }
}

/// Deterministic hash of a full L2 book for primary/shadow comparison.
///
/// Bids are ordered best-first (price descending), asks best-first (price
/// ascending). Zero-qty levels are omitted. Decimal values use `to_string()`.
pub fn canonical_book_hash(bids: &[BookSideLevel], asks: &[BookSideLevel]) -> [u8; 32] {
    let mut bid_lvls: Vec<&BookSideLevel> =
        bids.iter().filter(|l| !l.canonical_qty.is_zero()).collect();
    let mut ask_lvls: Vec<&BookSideLevel> =
        asks.iter().filter(|l| !l.canonical_qty.is_zero()).collect();
    bid_lvls.sort_by(|a, b| {
        b.unit_price_usd
            .cmp(&a.unit_price_usd)
            .then_with(|| a.canonical_qty.cmp(&b.canonical_qty))
    });
    ask_lvls.sort_by(|a, b| {
        a.unit_price_usd
            .cmp(&b.unit_price_usd)
            .then_with(|| a.canonical_qty.cmp(&b.canonical_qty))
    });

    // Collect owned byte buffers so we can pass &[&[u8]] into domain_hash.
    let mut owned: Vec<Vec<u8>> = Vec::with_capacity(2 + (bid_lvls.len() + ask_lvls.len()) * 2);
    owned.push(b"canonical_book_v1".to_vec());
    owned.push(b"bids".to_vec());
    for l in &bid_lvls {
        owned.push(l.unit_price_usd.normalize().to_string().into_bytes());
        owned.push(l.canonical_qty.normalize().to_string().into_bytes());
    }
    owned.push(b"asks".to_vec());
    for l in &ask_lvls {
        owned.push(l.unit_price_usd.normalize().to_string().into_bytes());
        owned.push(l.canonical_qty.normalize().to_string().into_bytes());
    }
    let refs: Vec<&[u8]> = owned.iter().map(|v| v.as_slice()).collect();
    domain_hash(&refs)
}

/// Classify REST vs WS (or any dual-source) books by time alignment then hash.
///
/// - Both source times present and **equal** → hash compare (`Matched` / `HashConflict`)
/// - Otherwise → [`MatchKind::NotComparable`] (never coerced to `Matched`)
pub fn classify_time_aligned_hashes(
    primary_or_rest_time_ns: Option<i128>,
    shadow_or_ws_time_ns: Option<i128>,
    primary_or_rest_hash: [u8; 32],
    shadow_or_ws_hash: [u8; 32],
) -> MatchKind {
    match (primary_or_rest_time_ns, shadow_or_ws_time_ns) {
        (Some(a), Some(b)) if a == b => {
            if primary_or_rest_hash == shadow_or_ws_hash {
                MatchKind::Matched
            } else {
                MatchKind::HashConflict
            }
        }
        _ => MatchKind::NotComparable,
    }
}

#[cfg(test)]
mod unit_tests {
    use super::*;
    use rust_decimal::Decimal;

    #[test]
    fn not_comparable_with_equal_hashes_stays_not_comparable() {
        let h = [7u8; 32];
        assert_eq!(
            classify_time_aligned_hashes(None, Some(1), h, h),
            MatchKind::NotComparable
        );
        assert_ne!(
            classify_time_aligned_hashes(None, Some(1), h, h),
            MatchKind::Matched
        );
    }

    #[test]
    fn zero_qty_levels_omitted_from_hash() {
        let live = [BookSideLevel {
            unit_price_usd: Decimal::from(1),
            canonical_qty: Decimal::from(1),
        }];
        let with_zero = [
            BookSideLevel {
                unit_price_usd: Decimal::from(1),
                canonical_qty: Decimal::from(1),
            },
            BookSideLevel {
                unit_price_usd: Decimal::from(2),
                canonical_qty: Decimal::ZERO,
            },
        ];
        let empty_asks: [BookSideLevel; 0] = [];
        assert_eq!(
            canonical_book_hash(&live, &empty_asks),
            canonical_book_hash(&with_zero, &empty_asks)
        );
    }
}
