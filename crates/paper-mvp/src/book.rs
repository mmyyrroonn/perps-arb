use crate::{
    BookKey, BookUpdate, BookVersion, Health, Level, MonotonicNs, StateVersion, MIN_BOOK_RETENTION,
};
use rust_decimal::Decimal;
use std::collections::{BTreeMap, BTreeSet};
use thiserror::Error;

/// Undo record for one in-place level upsert: side, price, displaced value.
type UndoEntry = (bool, Decimal, Option<Decimal>);

/// Order sentinels for version types keyed in as-of maps, so lookups can use
/// `BTreeMap::range` end bounds instead of reverse linear scans.
pub trait VersionSentinels: Copy {
    const MIN_SENTINEL: Self;
    const MAX_SENTINEL: Self;
}

impl VersionSentinels for StateVersion {
    const MIN_SENTINEL: Self = StateVersion(0);
    const MAX_SENTINEL: Self = StateVersion(u64::MAX);
}

impl VersionSentinels for BookVersion {
    const MIN_SENTINEL: Self = BookVersion(0);
    const MAX_SENTINEL: Self = BookVersion(u64::MAX);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BookApplyOutcome {
    Applied(BookVersion),
    GapDetected(BookVersion),
    IgnoredDuplicate(BookVersion),
}

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum BookError {
    #[error("received snapshot generation {incoming} behind active generation {current}")]
    StaleSnapshotGeneration { current: u64, incoming: u64 },
    #[error("received snapshot cursor {incoming} behind active cursor {current}")]
    SnapshotCursorRegression { current: u64, incoming: u64 },
    #[error("rebuild generation {expected} requires a matching snapshot, received {incoming}")]
    RebuildGenerationMismatch { expected: u64, incoming: u64 },
    #[error("a gap requires an explicit rebuild before another snapshot")]
    SnapshotRequiresRebuild,
    #[error("book view has no authoritative admission time")]
    MissingAdmissionTime,
    #[error("L2 level has non-positive price or negative quantity")]
    InvalidLevel,
    #[error("L2 invariant violated: best bid is greater than or equal to best ask")]
    CrossedBook,
}

/// Immutable-on-record, authoritative L2 state for one venue/ticker book.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BookState {
    key: BookKey,
    bids: BTreeMap<Decimal, Decimal>,
    asks: BTreeMap<Decimal, Decimal>,
    bid_levels: Vec<Level>,
    ask_levels: Vec<Level>,
    generation: Option<u64>,
    cursor: Option<u64>,
    health: Health,
    source_time: Option<MonotonicNs>,
    source_utc_ns: Option<i128>,
    admission_time: Option<MonotonicNs>,
    version: BookVersion,
}

impl BookState {
    pub fn new(key: BookKey) -> Self {
        Self {
            key,
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
            bid_levels: Vec::new(),
            ask_levels: Vec::new(),
            generation: None,
            cursor: None,
            health: Health::NoSnapshot,
            source_time: None,
            source_utc_ns: None,
            admission_time: None,
            version: BookVersion::ZERO,
        }
    }

    /// A snapshot atomically replaces both sides and establishes a usable generation/cursor.
    pub fn apply_snapshot(
        &mut self,
        update: BookUpdate,
        admission_time: MonotonicNs,
    ) -> Result<BookApplyOutcome, BookError> {
        match (self.generation, self.health) {
            (Some(expected), Health::Rebuilding) if update.generation != expected => {
                return Err(BookError::RebuildGenerationMismatch {
                    expected,
                    incoming: update.generation,
                });
            }
            (Some(_), Health::Gap) => return Err(BookError::SnapshotRequiresRebuild),
            (Some(current_generation), Health::Healthy)
                if update.generation == current_generation
                    && self.cursor == Some(update.cursor) =>
            {
                return Ok(BookApplyOutcome::IgnoredDuplicate(self.version));
            }
            (Some(current), _) if update.generation < current => {
                return Err(BookError::StaleSnapshotGeneration {
                    current,
                    incoming: update.generation,
                });
            }
            (Some(current_generation), Health::Healthy)
                if update.generation == current_generation
                    && self.cursor.is_some_and(|current| update.cursor < current) =>
            {
                return Err(BookError::SnapshotCursorRegression {
                    current: self.cursor.expect("checked above"),
                    incoming: update.cursor,
                });
            }
            _ => {}
        }

        let bids = Self::levels_to_map(update.bids)?;
        let asks = Self::levels_to_map(update.asks)?;
        Self::validate_book(&bids, &asks)?;
        self.bids = bids;
        self.asks = asks;
        self.generation = Some(update.generation);
        self.cursor = Some(update.cursor);
        self.health = Health::Healthy;
        self.source_time = update.source_time;
        self.source_utc_ns = update.source_utc_ns;
        self.admission_time = Some(admission_time);
        self.bump_version_and_refresh_levels();
        Ok(BookApplyOutcome::Applied(self.version))
    }

    /// Deltas are absolute quantity upserts; quantity zero deletes the price level.
    pub fn apply_delta(
        &mut self,
        update: BookUpdate,
        admission_time: MonotonicNs,
    ) -> Result<BookApplyOutcome, BookError> {
        if self.health == Health::Healthy
            && self.generation == Some(update.generation)
            && self.cursor.is_some_and(|cursor| update.cursor <= cursor)
        {
            return Ok(BookApplyOutcome::IgnoredDuplicate(self.version));
        }

        let expected_cursor = self.cursor.and_then(|cursor| cursor.checked_add(1));
        let continuous = self.health == Health::Healthy
            && self.generation == Some(update.generation)
            && expected_cursor == Some(update.cursor);
        if !continuous {
            if self.health == Health::Gap {
                return Ok(BookApplyOutcome::GapDetected(self.version));
            }
            self.health = Health::Gap;
            self.source_time = update.source_time;
            self.admission_time = Some(admission_time);
            self.bump_version_and_refresh_levels();
            return Ok(BookApplyOutcome::GapDetected(self.version));
        }

        let bids_touched = !update.bids.is_empty();
        let asks_touched = !update.asks.is_empty();
        let mut undo: Vec<UndoEntry> = Vec::with_capacity(update.bids.len() + update.asks.len());
        let applied = Self::apply_levels_with_undo(&mut self.bids, update.bids, true, &mut undo)
            .and_then(|()| {
                Self::apply_levels_with_undo(&mut self.asks, update.asks, false, &mut undo)
            })
            .and_then(|()| Self::validate_book(&self.bids, &self.asks));
        if let Err(error) = applied {
            // Restore the exact pre-delta book. Applying in place with an undo
            // log replaces the previous clone-both-sides-per-delta approach;
            // rejection semantics are unchanged (no field is touched on error).
            for (is_bid, price, previous) in undo.into_iter().rev() {
                let side = if is_bid {
                    &mut self.bids
                } else {
                    &mut self.asks
                };
                match previous {
                    Some(quantity) => side.insert(price, quantity),
                    None => side.remove(&price),
                };
            }
            return Err(error);
        }
        self.cursor = Some(update.cursor);
        self.source_time = update.source_time;
        self.source_utc_ns = update.source_utc_ns;
        self.admission_time = Some(admission_time);
        self.version = BookVersion(self.version.0.saturating_add(1));
        if bids_touched {
            self.refresh_bid_levels();
        }
        if asks_touched {
            self.refresh_ask_levels();
        }
        Ok(BookApplyOutcome::Applied(self.version))
    }

    /// A rebuild invalidates all old depth until a matching replacement snapshot arrives.
    pub fn begin_rebuild(&mut self, generation: u64, admission_time: MonotonicNs) {
        self.generation = Some(generation);
        self.cursor = None;
        self.health = Health::Rebuilding;
        self.source_time = None;
        self.source_utc_ns = None;
        self.admission_time = Some(admission_time);
        self.bids.clear();
        self.asks.clear();
        self.bump_version_and_refresh_levels();
    }

    pub fn key(&self) -> BookKey {
        self.key
    }

    pub fn bids(&self) -> &[Level] {
        &self.bid_levels
    }

    pub fn asks(&self) -> &[Level] {
        &self.ask_levels
    }

    pub fn health(&self) -> Health {
        self.health
    }

    pub fn generation(&self) -> Option<u64> {
        self.generation
    }

    pub fn cursor(&self) -> Option<u64> {
        self.cursor
    }

    pub fn source_time(&self) -> Option<MonotonicNs> {
        self.source_time
    }

    pub fn source_utc_ns(&self) -> Option<i128> {
        self.source_utc_ns
    }

    pub fn admission_time(&self) -> Option<MonotonicNs> {
        self.admission_time
    }

    pub fn version(&self) -> BookVersion {
        self.version
    }

    pub fn with_source_utc_ns(mut self, source_utc_ns: i128) -> Self {
        self.source_utc_ns = Some(source_utc_ns);
        self
    }

    pub fn is_source_fresh_at(&self, at: MonotonicNs, max_age: MonotonicNs) -> bool {
        self.health == Health::Healthy
            && self.source_time.is_some_and(|source_time| {
                at.0 >= source_time.0 && at.saturating_elapsed_since(source_time).0 <= max_age.0
            })
    }

    pub fn is_source_synchronized_with(&self, other: &Self, max_skew: MonotonicNs) -> bool {
        self.health == Health::Healthy
            && other.health == Health::Healthy
            && self
                .source_utc_ns
                .zip(other.source_utc_ns)
                .is_some_and(|(left, right)| left.abs_diff(right) <= u128::from(max_skew.0))
    }

    pub fn is_admitted_at_or_before(&self, at: MonotonicNs) -> bool {
        self.admission_time.is_some_and(|admission| admission <= at)
    }

    fn levels_to_map(levels: Vec<Level>) -> Result<BTreeMap<Decimal, Decimal>, BookError> {
        let mut side = BTreeMap::new();
        Self::apply_absolute_levels(&mut side, levels)?;
        Ok(side)
    }

    fn apply_absolute_levels(
        side: &mut BTreeMap<Decimal, Decimal>,
        levels: Vec<Level>,
    ) -> Result<(), BookError> {
        for level in levels {
            if level.price <= Decimal::ZERO || level.quantity < Decimal::ZERO {
                return Err(BookError::InvalidLevel);
            }
            if level.quantity.is_zero() {
                side.remove(&level.price);
            } else {
                side.insert(level.price, level.quantity);
            }
        }
        Ok(())
    }

    /// In-place absolute upserts recording each displaced value so a failed
    /// delta can be rolled back exactly (newest-first replay).
    fn apply_levels_with_undo(
        side: &mut BTreeMap<Decimal, Decimal>,
        levels: Vec<Level>,
        is_bid: bool,
        undo: &mut Vec<UndoEntry>,
    ) -> Result<(), BookError> {
        for level in levels {
            if level.price <= Decimal::ZERO || level.quantity < Decimal::ZERO {
                return Err(BookError::InvalidLevel);
            }
            let previous = if level.quantity.is_zero() {
                side.remove(&level.price)
            } else {
                side.insert(level.price, level.quantity)
            };
            undo.push((is_bid, level.price, previous));
        }
        Ok(())
    }

    fn validate_book(
        bids: &BTreeMap<Decimal, Decimal>,
        asks: &BTreeMap<Decimal, Decimal>,
    ) -> Result<(), BookError> {
        if bids
            .keys()
            .next_back()
            .zip(asks.keys().next())
            .is_some_and(|(bid, ask)| bid >= ask)
        {
            return Err(BookError::CrossedBook);
        }
        Ok(())
    }

    fn bump_version_and_refresh_levels(&mut self) {
        self.version = BookVersion(self.version.0.saturating_add(1));
        self.refresh_bid_levels();
        self.refresh_ask_levels();
    }

    fn refresh_bid_levels(&mut self) {
        self.bid_levels = self
            .bids
            .iter()
            .rev()
            .map(|(price, quantity)| Level::new(*price, *quantity))
            .collect();
    }

    fn refresh_ask_levels(&mut self) {
        self.ask_levels = self
            .asks
            .iter()
            .map(|(price, quantity)| Level::new(*price, *quantity))
            .collect();
    }
}

/// Stable deadline-aware retention request for one pending execution intent.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct PendingBookPin {
    pub intent_id: String,
    pub key: BookKey,
    pub deadline: MonotonicNs,
}

/// Versioned immutable views used by deadline/as-of readers, never a mutable book pointer.
#[derive(Clone, Debug)]
pub struct AsOfBooks {
    retention: MonotonicNs,
    views: BTreeMap<BookKey, BTreeMap<(MonotonicNs, BookVersion), BookState>>,
    pin_counts: BTreeMap<(BookKey, BookVersion), u32>,
    pending_deadline_pins: BTreeMap<String, (BookKey, MonotonicNs)>,
}

impl AsOfBooks {
    pub fn new(requested_retention: MonotonicNs) -> Self {
        Self {
            retention: MonotonicNs(requested_retention.0.max(MIN_BOOK_RETENTION.0)),
            views: BTreeMap::new(),
            pin_counts: BTreeMap::new(),
            pending_deadline_pins: BTreeMap::new(),
        }
    }

    pub fn retention(&self) -> MonotonicNs {
        self.retention
    }

    pub fn record_state(&mut self, state: BookState) -> Result<(), BookError> {
        let admission_time = state
            .admission_time()
            .ok_or(BookError::MissingAdmissionTime)?;
        self.record_validated_state(state, admission_time);
        Ok(())
    }

    pub(crate) fn record_validated_state(&mut self, state: BookState, admission_time: MonotonicNs) {
        let key = state.key();
        let version = state.version();
        self.views
            .entry(key)
            .or_default()
            .insert((admission_time, version), state);
    }

    pub fn strict_before(&self, key: &BookKey, at: MonotonicNs) -> Option<&BookState> {
        // Everything strictly below (at, MIN) has admission_time < at.
        self.views
            .get(key)?
            .range(..(at, BookVersion::MIN_SENTINEL))
            .next_back()
            .map(|(_, state)| state)
    }

    pub fn at_or_before(&self, key: &BookKey, at: MonotonicNs) -> Option<&BookState> {
        self.views
            .get(key)?
            .range(..=(at, BookVersion::MAX_SENTINEL))
            .next_back()
            .map(|(_, state)| state)
    }

    /// Deterministic diagnostic used by retention regressions and benchmarks.
    pub fn retained_versions(&self, key: &BookKey) -> Vec<BookVersion> {
        self.views
            .get(key)
            .into_iter()
            .flat_map(|views| views.values().map(BookState::version))
            .collect()
    }

    pub fn as_of(&self, key: &BookKey, at: MonotonicNs) -> Option<BookVersion> {
        self.at_or_before(key, at).map(BookState::version)
    }

    pub fn pin(&mut self, key: BookKey, version: BookVersion) {
        let count = self.pin_counts.entry((key, version)).or_default();
        *count = count.saturating_add(1);
    }

    pub fn pin_at_or_before(&mut self, key: BookKey, at: MonotonicNs) -> Option<BookVersion> {
        let version = self.at_or_before(&key, at)?.version();
        self.pin(key, version);
        Some(version)
    }

    pub fn unpin(&mut self, key: BookKey, version: BookVersion) {
        let pin_key = (key, version);
        match self.pin_counts.get_mut(&pin_key) {
            Some(count) if *count > 1 => *count -= 1,
            Some(_) => {
                self.pin_counts.remove(&pin_key);
            }
            None => {}
        }
    }

    pub fn pin_count(&self, key: BookKey, version: BookVersion) -> u32 {
        self.pin_counts.get(&(key, version)).copied().unwrap_or(0)
    }

    pub fn is_pinned(&self, key: BookKey, version: BookVersion) -> bool {
        self.pin_count(key, version) > 0
    }

    pub fn reconcile_pending_book_pins(&mut self, pins: &[PendingBookPin]) {
        self.pending_deadline_pins.clear();
        self.pending_deadline_pins.extend(
            pins.iter()
                .map(|pin| (pin.intent_id.clone(), (pin.key, pin.deadline))),
        );
    }

    pub fn prune(&mut self, now: MonotonicNs) {
        if now.0 <= self.retention.0 {
            return;
        }
        let cutoff = MonotonicNs(now.0 - self.retention.0);
        let pin_counts = &self.pin_counts;
        let pending_deadline_pins = &self.pending_deadline_pins;
        for (key, views) in &mut self.views {
            let mut protected = BTreeSet::new();
            if let Some(latest) = views.keys().next_back().copied() {
                protected.insert(latest);
            }
            protected.extend(
                pending_deadline_pins
                    .values()
                    .filter(|(pinned_key, _)| pinned_key == key)
                    .filter_map(|(_, deadline)| {
                        views
                            .range(..=(*deadline, BookVersion::MAX_SENTINEL))
                            .next_back()
                            .map(|(identity, _)| *identity)
                    }),
            );

            let explicitly_pinned: BTreeSet<_> = pin_counts
                .iter()
                .filter(|((pinned_key, _), count)| pinned_key == key && **count > 0)
                .map(|((_, version), _)| *version)
                .collect();
            if !explicitly_pinned.is_empty() {
                protected.extend(
                    views
                        .keys()
                        .filter(|(_, version)| explicitly_pinned.contains(version))
                        .copied(),
                );
            }

            let mut retained = views.split_off(&(cutoff, BookVersion::MIN_SENTINEL));
            for identity in protected {
                if let Some(state) = views.remove(&identity) {
                    retained.insert(identity, state);
                }
            }
            *views = retained;
        }
    }
}

/// A version identity plus source/admission timestamps for FX (and later trust) as-of reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VersionedState<V> {
    pub version: V,
    pub source_time: Option<MonotonicNs>,
    pub source_utc_ns: Option<i128>,
    pub admission_time: MonotonicNs,
}

impl<V> VersionedState<V> {
    pub const fn new(
        version: V,
        source_time: Option<MonotonicNs>,
        admission_time: MonotonicNs,
    ) -> Self {
        Self {
            version,
            source_time,
            source_utc_ns: None,
            admission_time,
        }
    }

    pub fn with_source_utc_ns(mut self, source_utc_ns: i128) -> Self {
        self.source_utc_ns = Some(source_utc_ns);
        self
    }

    pub fn is_source_fresh_at(&self, at: MonotonicNs, max_age: MonotonicNs) -> bool {
        self.source_time.is_some_and(|source_time| {
            at.0 >= source_time.0 && at.saturating_elapsed_since(source_time).0 <= max_age.0
        })
    }
}

/// Generic immutable, reference-counted as-of retention for FX/trust versioned state.
#[derive(Clone, Debug)]
pub struct AsOfVersions<K, V> {
    retention: MonotonicNs,
    views: BTreeMap<K, BTreeMap<(MonotonicNs, V), VersionedState<V>>>,
    pin_counts: BTreeMap<(K, V), u32>,
}

impl<K, V> AsOfVersions<K, V>
where
    K: Ord + Copy,
    V: Ord + Copy + VersionSentinels,
{
    pub fn new(requested_retention: MonotonicNs) -> Self {
        Self {
            retention: MonotonicNs(requested_retention.0.max(MIN_BOOK_RETENTION.0)),
            views: BTreeMap::new(),
            pin_counts: BTreeMap::new(),
        }
    }

    pub fn retention(&self) -> MonotonicNs {
        self.retention
    }

    pub fn record(&mut self, key: K, state: VersionedState<V>) {
        self.views
            .entry(key)
            .or_default()
            .insert((state.admission_time, state.version), state);
    }

    pub fn strict_before(&self, key: &K, at: MonotonicNs) -> Option<&VersionedState<V>> {
        // Everything strictly below (at, MIN) has admission_time < at.
        self.views
            .get(key)?
            .range(..(at, V::MIN_SENTINEL))
            .next_back()
            .map(|(_, state)| state)
    }

    pub fn at_or_before(&self, key: &K, at: MonotonicNs) -> Option<&VersionedState<V>> {
        self.views
            .get(key)?
            .range(..=(at, V::MAX_SENTINEL))
            .next_back()
            .map(|(_, state)| state)
    }

    pub fn pin_at_or_before(&mut self, key: K, at: MonotonicNs) -> Option<V> {
        let version = self.at_or_before(&key, at)?.version;
        self.pin(key, version);
        Some(version)
    }

    pub fn pin(&mut self, key: K, version: V) {
        let count = self.pin_counts.entry((key, version)).or_default();
        *count = count.saturating_add(1);
    }

    pub fn unpin(&mut self, key: K, version: V) {
        let pin_key = (key, version);
        match self.pin_counts.get_mut(&pin_key) {
            Some(count) if *count > 1 => *count -= 1,
            Some(_) => {
                self.pin_counts.remove(&pin_key);
            }
            None => {}
        }
    }

    pub fn pin_count(&self, key: K, version: V) -> u32 {
        self.pin_counts.get(&(key, version)).copied().unwrap_or(0)
    }

    pub fn prune(&mut self, now: MonotonicNs) {
        let pin_counts = &self.pin_counts;
        for (key, views) in &mut self.views {
            views.retain(|(admission_time, version), _| {
                now.saturating_elapsed_since(*admission_time).0 <= self.retention.0
                    || pin_counts.get(&(*key, *version)).copied().unwrap_or(0) > 0
            });
        }
    }
}

pub type AsOfFx = AsOfVersions<crate::FxPair, StateVersion>;
