//! Online derived worker: assigned semantic event → as-of books → real scopes → commit.
//!
//! Closes V7 defects #4 (discarded pipeline/sequencer) and #5 (empty scopes) for the
//! live public path. One [`StatefulDerivedEngine`] owns lifecycle for the whole run.
//!
//! Book wire handling mirrors market-data `LocalBook`: snapshots replace the full book;
//! deltas merge into the prior as-of book (qty 0 = delete).

use std::collections::HashMap;

use anyhow::{Context, Result};
use chrono::{DateTime, Datelike, Utc};
use core_domain::hash::{domain_hash, stable_payload_hash};
use core_domain::ids::{CanonicalInstrumentId, PairId, StateId, StateIdParts, VenueId};
use core_domain::{BookSideLevel, Direction, IngestSeq, SessionClass, TargetBucketUsd};
use market_data::{
    asof::AsOfKeyedStore, decode_semantic_decision, AssignedMeta, ClockQuality, FeedKey,
    RequiredFeedTrustRegistry, SemanticTrustDecision,
};
use opportunity_engine::{
    BookStateFact, DerivedEventSequencer, EngineConfig, FinalizedStageBatch, LifecycleThresholds,
    OpportunityScopeFact, RootPipelineInput, ScheduleNoise, ScopeDomainFacts, ScopeLevelFact,
    StatefulDerivedEngine, VenueHealthFact,
};
use reference_fx::{KrakenFxAuditMark, KrakenFxAuditSnapshot};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::Deserialize;
use simulation::StructuralSimulationPolicy;
use venue_api::{BookHealth, BookWireMsg, ConnectionRole, DeltaMsg, SnapshotMsg};

use crate::public_path::{CORE_PAIRS, CORE_VENUE_CODES, M0_TICKERS};

/// Soft skew gate (ms) between leg source event times when both are known.
/// Section 8.4: 250 ms without Hyperliquid, 750 ms with Hyperliquid.
const MAX_SOURCE_SKEW_MS_NO_HL: i64 = 250;
const MAX_SOURCE_SKEW_MS_WITH_HL: i64 = 750;

/// Hard per-feed bound for legacy as-of snapshots retained across committed roots.
/// Matches the existing per-pair FX history bound in the paper runtime.
const MAX_BOOK_VERSIONS_PER_KEY: usize = 4_096;

/// Book snapshot retained for as-of joins (ingest_seq ≠root only).
#[derive(Clone, Debug)]
pub struct BookSnapshot {
    pub venue_code: String,
    pub instrument: String,
    pub generation: u64,
    pub local_version: u64,
    pub cursor: u64,
    pub bids: Vec<BookSideLevel>,
    pub asks: Vec<BookSideLevel>,
    pub health: String,
    pub has_gap: bool,
    pub is_rebuild: bool,
    pub source_event_time_ns: Option<i128>,
    pub client_receive_time_ns: Option<i128>,
}

impl BookSnapshot {
    /// Full replace from a snapshot wire (qty 0 levels are dropped).
    pub fn from_snapshot(venue_code: &str, s: &SnapshotMsg) -> Self {
        Self {
            venue_code: venue_code.into(),
            instrument: s.instrument.native_symbol.clone(),
            generation: s.transport.generation.unwrap_or(1),
            local_version: 1,
            cursor: cursor_u64(&s.cursor),
            bids: filter_nonzero(&s.bids),
            asks: filter_nonzero(&s.asks),
            health: "Healthy".into(),
            has_gap: false,
            is_rebuild: false,
            source_event_time_ns: s.source_event_time_ns,
            client_receive_time_ns: Some(s.client_receive_time_ns),
        }
    }

    /// Merge a delta into `prior` when present (qty 0 = delete at that price).
    ///
    /// Without a prior as-of book the merge starts empty and is marked non-Healthy
    /// (fail closed — do not invent a full book from touched levels alone).
    pub fn merge_delta(
        venue_code: &str,
        d: &DeltaMsg,
        prior: Option<&BookSnapshot>,
    ) -> Result<Self> {
        let (mut bids, mut asks, local_version, base_health) = match prior {
            Some(p) => (
                p.bids.clone(),
                p.asks.clone(),
                p.local_version.saturating_add(1),
                p.health.clone(),
            ),
            None => (Vec::new(), Vec::new(), 1, "Initializing".into()),
        };
        apply_level_updates(&mut bids, &d.bids);
        apply_level_updates(&mut asks, &d.asks);

        let next_generation = d
            .transport
            .generation
            .unwrap_or_else(|| prior.map(|p| p.generation).unwrap_or(1));
        if let Some(p) = prior {
            if next_generation < p.generation {
                anyhow::bail!(
                    "stale delta generation venue={} instrument={} prior={} received={}",
                    venue_code,
                    d.instrument.native_symbol,
                    p.generation,
                    next_generation
                );
            }
            if next_generation == p.generation && cursor_u64(&d.cursor) <= p.cursor {
                anyhow::bail!(
                    "stale delta cursor venue={} instrument={} prior={} received={}",
                    venue_code,
                    d.instrument.native_symbol,
                    p.cursor,
                    cursor_u64(&d.cursor)
                );
            }
        }

        let source_event_time_ns = d
            .source_event_time_ns
            .or_else(|| prior.and_then(|p| p.source_event_time_ns));

        if let (Some(bid), Some(ask)) = (Self::best_bid_level(&bids), Self::best_ask_level(&asks)) {
            if bid >= ask {
                anyhow::bail!(
                    "crossed book venue={} instrument={} best_bid={} best_ask={}",
                    venue_code,
                    d.instrument.native_symbol,
                    bid,
                    ask
                );
            }
        }

        // Preserve non-healthy prior states; healthy prior stays healthy after clean merge.
        let health = if prior.is_none() {
            "Initializing".into()
        } else if base_health.eq_ignore_ascii_case("Healthy") {
            "Healthy".into()
        } else {
            base_health
        };

        Ok(Self {
            venue_code: venue_code.into(),
            instrument: d.instrument.native_symbol.clone(),
            generation: next_generation,
            local_version,
            cursor: cursor_u64(&d.cursor),
            bids,
            asks,
            health,
            has_gap: prior.map(|p| p.has_gap).unwrap_or(false),
            is_rebuild: false,
            source_event_time_ns,
            client_receive_time_ns: Some(d.client_receive_time_ns),
        })
    }

    fn best_bid(&self) -> Option<Decimal> {
        self.bids.iter().map(|l| l.unit_price_usd).max()
    }

    fn best_ask(&self) -> Option<Decimal> {
        self.asks.iter().map(|l| l.unit_price_usd).min()
    }

    fn best_bid_level(levels: &[BookSideLevel]) -> Option<Decimal> {
        levels.iter().map(|l| l.unit_price_usd).max()
    }

    fn best_ask_level(levels: &[BookSideLevel]) -> Option<Decimal> {
        levels.iter().map(|l| l.unit_price_usd).min()
    }

    fn book_health_enum(&self) -> BookHealth {
        match self.health.as_str() {
            "Healthy" => BookHealth::Healthy,
            "Stale" => BookHealth::Stale,
            "Rebuilding" => BookHealth::Rebuilding,
            "Invalid" => BookHealth::Invalid,
            "Down" => BookHealth::Down,
            "Buffering" => BookHealth::Buffering,
            "Snapshotting" => BookHealth::Snapshotting,
            "ReplayingBuffered" => BookHealth::ReplayingBuffered,
            _ => BookHealth::Initializing,
        }
    }
}

/// Apply absolute level updates: qty 0 deletes the price; otherwise upsert.
fn apply_level_updates(levels: &mut Vec<BookSideLevel>, updates: &[BookSideLevel]) {
    for u in updates {
        if u.canonical_qty.is_zero() {
            levels.retain(|l| l.unit_price_usd != u.unit_price_usd);
        } else if let Some(existing) = levels
            .iter_mut()
            .find(|l| l.unit_price_usd == u.unit_price_usd)
        {
            existing.canonical_qty = u.canonical_qty;
        } else {
            levels.push(u.clone());
        }
    }
}

fn filter_nonzero(levels: &[BookSideLevel]) -> Vec<BookSideLevel> {
    levels
        .iter()
        .filter(|l| !l.canonical_qty.is_zero())
        .cloned()
        .collect()
}

fn cursor_u64(c: &venue_api::SequenceCursor) -> u64 {
    use venue_api::SequenceCursor;
    match c {
        SequenceCursor::FullSnapshotNoSequence => 0,
        SequenceCursor::Single { current } => *current,
        SequenceCursor::Range { last, .. } => *last,
        SequenceCursor::PreviousCurrent { current, .. } => *current,
    }
}

/// Key for as-of book store: venue + instrument symbol.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct BookKey {
    pub venue_code: String,
    pub instrument: String,
}

#[derive(Clone, Debug)]
struct StateIdentity {
    run_id: String,
    fee_version: String,
    structural_config_version: String,
    fx_version_set: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct FxSemanticState {
    priced: bool,
    version_set: String,
}

#[derive(Deserialize)]
struct FxStatusWire {
    priced: bool,
    audit: KrakenFxAuditSnapshot,
}

/// Lifecycle clock identity derived only from durable ingress-assigned metadata.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LifecycleClockFacts {
    pub report_date_shanghai: String,
    pub session_class: SessionClass,
    pub entry_asof_mono_ms: u64,
    pub remaining_to_boundary_ms: u64,
}

impl LifecycleClockFacts {
    pub fn from_assigned(meta: &AssignedMeta, calendar: &reporting::NyseCalendar) -> Result<Self> {
        if meta.receive_wall_time_utc_ns == 0 || meta.receive_monotonic_ns == 0 {
            anyhow::bail!("assigned wall and monotonic timestamps must be non-zero");
        }
        let seconds = meta.receive_wall_time_utc_ns.div_euclid(1_000_000_000);
        let nanos = meta.receive_wall_time_utc_ns.rem_euclid(1_000_000_000);
        let seconds = i64::try_from(seconds).context("assigned wall seconds overflow i64")?;
        let nanos = u32::try_from(nanos).context("assigned wall nanoseconds overflow u32")?;
        let utc = DateTime::<Utc>::from_timestamp(seconds, nanos)
            .context("assigned wall timestamp is outside chrono range")?;
        let session_date = reporting::ny_session_date(utc);
        if session_date.year() != calendar.year() {
            anyhow::bail!(
                "assigned NY session year {} does not match pinned calendar year {}",
                session_date.year(),
                calendar.year()
            );
        }
        let entry_asof_mono_ms = u64::try_from(meta.receive_monotonic_ns / 1_000_000)
            .context("assigned monotonic milliseconds overflow u64")?;
        let shanghai_boundary = reporting::next_shanghai_date_boundary_utc(utc)?;
        let session_boundary = reporting::next_session_class_boundary_utc(utc, calendar)?;
        let boundary = session_boundary
            .map(|candidate| candidate.min(shanghai_boundary))
            .unwrap_or(shanghai_boundary);
        let remaining_ns = (boundary - utc)
            .num_nanoseconds()
            .context("lifecycle boundary distance overflow")?;
        if remaining_ns <= 0 {
            anyhow::bail!("lifecycle boundary must be after assigned wall time");
        }
        let remaining_to_boundary_ms =
            u64::try_from((i128::from(remaining_ns) + 999_999).div_euclid(1_000_000))
                .context("lifecycle boundary milliseconds overflow u64")?;

        Ok(Self {
            report_date_shanghai: reporting::format_date(reporting::shanghai_date(utc)),
            session_class: reporting::classify_session(utc, calendar).to_session_class(),
            entry_asof_mono_ms,
            remaining_to_boundary_ms,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LifecycleClockMode {
    ProductionRequired,
    FixtureBestEffort,
}

/// Online derived worker owning as-of state + stateful engine + sequencer.
///
/// Shared by live (`on_assigned` post-fsync) and replay (same order over raw log).
pub struct DerivedWorker {
    engine: StatefulDerivedEngine,
    sequencer: DerivedEventSequencer,
    books: AsOfKeyedStore<BookKey, BookSnapshot>,
    book_versions_per_key_limit: usize,
    /// Latest venue health labels (not versioned — diagnostic for stage 10).
    venues: HashMap<String, VenueHealthFact>,
    structural_config_hash: [u8; 32],
    state_identity: StateIdentity,
    /// Pairs and tickers to expand into scopes.
    pairs: Vec<(String, String)>,
    tickers: Vec<String>,
    /// Last known FX priced status. `None` = unknown → fail closed (`fx_healthy=false`).
    fx_healthy: Option<bool>,
    /// Exact registry exists from cold start; missing decisions remain unready.
    trust: RequiredFeedTrustRegistry,
    calendar: reporting::NyseCalendar,
    lifecycle_clock: Option<LifecycleClockFacts>,
    lifecycle_clock_mode: LifecycleClockMode,
    roots_committed: u64,
    stages_committed: u64,
}

/// Run/config identity consumed together when constructing the stateful worker.
/// Keeping these fields grouped prevents constructor call sites from accidentally
/// swapping the two hashes or the two durable identity strings.
struct WorkerConstructionIdentity {
    run_id: String,
    fee_version: String,
    structural_config_hash: [u8; 32],
    evaluation_config_hash: [u8; 32],
}

impl WorkerConstructionIdentity {
    fn new(
        run_id: impl Into<String>,
        fee_version: impl Into<String>,
        structural_config_hash: [u8; 32],
        evaluation_config_hash: [u8; 32],
    ) -> Self {
        Self {
            run_id: run_id.into(),
            fee_version: fee_version.into(),
            structural_config_hash,
            evaluation_config_hash,
        }
    }
}

impl DerivedWorker {
    /// Explicit fixture constructor using the repository-bundled calendar fallback.
    pub fn new_fixture(
        sequencer: DerivedEventSequencer,
        run_id: impl Into<String>,
        fee_version: impl Into<String>,
        structural_config_hash: [u8; 32],
        evaluation_config_hash: [u8; 32],
    ) -> Self {
        let calendar = reporting::parse_nyse_calendar_json(include_str!(
            "../../../config/calendars/nyse_2026.json"
        ))
        .expect("bundled fixture NYSE calendar must validate");
        Self::new_inner(
            sequencer,
            WorkerConstructionIdentity::new(
                run_id,
                fee_version,
                structural_config_hash,
                evaluation_config_hash,
            ),
            calendar,
            StructuralSimulationPolicy::production(),
            LifecycleClockMode::FixtureBestEffort,
        )
    }

    /// Runtime constructor bound to an already validated calendar snapshot.
    pub fn new_with_calendar(
        sequencer: DerivedEventSequencer,
        run_id: impl Into<String>,
        fee_version: impl Into<String>,
        structural_config_hash: [u8; 32],
        evaluation_config_hash: [u8; 32],
        calendar: reporting::NyseCalendar,
        simulation_policy: StructuralSimulationPolicy,
    ) -> Self {
        Self::new_inner(
            sequencer,
            WorkerConstructionIdentity::new(
                run_id,
                fee_version,
                structural_config_hash,
                evaluation_config_hash,
            ),
            calendar,
            simulation_policy,
            LifecycleClockMode::ProductionRequired,
        )
    }

    fn new_inner(
        sequencer: DerivedEventSequencer,
        identity: WorkerConstructionIdentity,
        calendar: reporting::NyseCalendar,
        simulation_policy: StructuralSimulationPolicy,
        lifecycle_clock_mode: LifecycleClockMode,
    ) -> Self {
        let WorkerConstructionIdentity {
            run_id,
            fee_version,
            structural_config_hash,
            evaluation_config_hash,
        } = identity;
        let engine = StatefulDerivedEngine::new(EngineConfig {
            structural_config_hash,
            evaluation_config_hash,
            lifecycle_thresholds: LifecycleThresholds::from_open(dec!(5), dec!(1)),
            simulation_policy,
        });
        let pairs = CORE_PAIRS
            .iter()
            .map(|(a, b)| ((*a).to_string(), (*b).to_string()))
            .collect();
        let tickers = M0_TICKERS.iter().map(|t| (*t).to_string()).collect();
        Self {
            engine,
            sequencer,
            books: AsOfKeyedStore::new(),
            book_versions_per_key_limit: MAX_BOOK_VERSIONS_PER_KEY,
            venues: HashMap::new(),
            structural_config_hash,
            state_identity: StateIdentity {
                run_id,
                fee_version,
                structural_config_version: hex::encode(structural_config_hash),
                fx_version_set: "fx-unavailable".into(),
            },
            pairs,
            tickers,
            // Fail closed: do not invent green FX until a real sample is observed.
            fx_healthy: None,
            trust: RequiredFeedTrustRegistry::new(
                &CORE_VENUE_CODES,
                &M0_TICKERS,
                &[ConnectionRole::Primary, ConnectionRole::Shadow],
            ),
            calendar,
            lifecycle_clock: None,
            lifecycle_clock_mode,
            roots_committed: 0,
            stages_committed: 0,
        }
    }

    pub fn roots_committed(&self) -> u64 {
        self.roots_committed
    }

    pub fn stages_committed(&self) -> u64 {
        self.stages_committed
    }

    pub fn sequencer(&self) -> &DerivedEventSequencer {
        &self.sequencer
    }

    pub fn engine(&self) -> &StatefulDerivedEngine {
        &self.engine
    }

    #[cfg(test)]
    fn set_book_versions_per_key_limit_for_test(&mut self, limit: usize) {
        assert!(
            limit > 0,
            "as-of retention must keep at least one version per key"
        );
        self.book_versions_per_key_limit = limit;
    }

    /// Latest known FX health (`None` = unknown).
    pub fn fx_healthy(&self) -> Option<bool> {
        self.fx_healthy
    }

    /// Exact required-feed trust after durable semantic decisions.
    pub fn trust_registry(&self) -> &RequiredFeedTrustRegistry {
        &self.trust
    }

    pub fn all_required_strict_usable(&self) -> bool {
        self.trust.all_required_strict_usable()
    }

    /// Process one assigned semantic payload (post-ingress fsync / replay wire).
    pub fn on_assigned(
        &mut self,
        meta: AssignedMeta,
        payload: &[u8],
    ) -> Result<Vec<FinalizedStageBatch>> {
        self.lifecycle_clock = match LifecycleClockFacts::from_assigned(&meta, &self.calendar) {
            Ok(clock) => Some(clock),
            Err(_) if self.lifecycle_clock_mode == LifecycleClockMode::FixtureBestEffort => None,
            Err(error) => {
                return Err(error).with_context(|| {
                    format!("assigned lifecycle clock ingest_seq={}", meta.ingest_seq.0)
                });
            }
        };
        // Prefer JSON BookWireMsg (bridge path).
        if let Ok(msg) = serde_json::from_slice::<BookWireMsg>(payload) {
            let venue_id = match &msg {
                BookWireMsg::Snapshot(s) => s.instrument.venue_id,
                BookWireMsg::Delta(d) => d.instrument.venue_id,
            };
            let venue = venue_code_from_id(venue_id)
                .unwrap_or("unknown_venue")
                .to_string();
            return self.on_book_wire(meta.ingest_seq.0, &venue, &msg);
        }
        // Section-4 semantic trust decisions (binary wire).
        if let Ok(decision) = decode_semantic_decision(payload) {
            return self.on_trust_decision(meta.ingest_seq.0, &decision, payload);
        }
        // FX / timer / other semantic facts — update worker facts when recognizable.
        self.note_semantic_payload(payload)?;
        // Fold opaque wire identity into stage-10 so payload mutations change the
        // semantic hash (pipeline_domain_order_hash only folds event payloads).
        self.commit_opaque_root(meta.ingest_seq.0, payload)
    }

    /// Commit a non-book/non-trust root with a per-root wire observation venue.
    fn commit_opaque_root(
        &mut self,
        root_seq: u64,
        payload: &[u8],
    ) -> Result<Vec<FinalizedStageBatch>> {
        let wire_hash = stable_payload_hash(payload);
        let mut input = self.build_root(root_seq, wire_hash, None);
        let tag = hex::encode(&wire_hash[..8]);
        input.venues.insert(
            0,
            VenueHealthFact {
                venue_code: format!("raw_obs:{tag}"),
                adapter_health: "raw".into(),
                fx_healthy: self.fx_healthy.unwrap_or(false),
                clock_skew_ms: 0,
                storage_writable: true,
            },
        );
        self.process_input(&input)
    }

    /// Apply a durable Section-4 trust decision then commit stages for this root.
    pub fn on_trust_decision(
        &mut self,
        root_seq: u64,
        decision: &SemanticTrustDecision,
        wire: &[u8],
    ) -> Result<Vec<FinalizedStageBatch>> {
        self.trust.apply_durable(decision);
        // Venue health diagnostic from trust venue.
        if !decision.venue.is_empty() {
            let t = if decision.instrument.is_empty() {
                None
            } else {
                self.trust.feed_lifecycle(&FeedKey::new(
                    &decision.venue,
                    &decision.instrument,
                    decision.role,
                ))
            };
            let adapter = match t {
                Some(state) if state.trust.websocket_connected => "Connected",
                Some(_) => "Degraded",
                None => "Unknown",
            };
            self.venues.insert(
                decision.venue.clone(),
                VenueHealthFact {
                    venue_code: decision.venue.clone(),
                    adapter_health: adapter.into(),
                    fx_healthy: self.fx_healthy.unwrap_or(false),
                    clock_skew_ms: 0,
                    storage_writable: true,
                },
            );
        }
        self.commit_root(root_seq, stable_payload_hash(wire), None)
    }

    /// Commit an externally built root through the same stateful engine (fixture path).
    pub fn process_input(&mut self, input: &RootPipelineInput) -> Result<Vec<FinalizedStageBatch>> {
        let batches = self
            .engine
            .process_and_commit(&self.sequencer, input, ScheduleNoise::None)
            .context("derived process_input")?;
        self.roots_committed = self.roots_committed.saturating_add(1);
        self.stages_committed = self.stages_committed.saturating_add(batches.len() as u64);
        Ok(batches)
    }

    /// Update as-of book and commit stages for this root (test + live path).
    pub fn on_book_wire(
        &mut self,
        root_seq: u64,
        venue_code: &str,
        msg: &BookWireMsg,
    ) -> Result<Vec<FinalizedStageBatch>> {
        let instrument = match msg {
            BookWireMsg::Snapshot(s) => s.instrument.native_symbol.clone(),
            BookWireMsg::Delta(d) => d.instrument.native_symbol.clone(),
        };
        let wire = serde_json::to_vec(msg).unwrap_or_default();
        if !M0_TICKERS.contains(&instrument.as_str()) {
            // Durable/replay payloads at this boundary must already carry an
            // exact M0 ticker. Retain unknown payloads as opaque diagnostics,
            // but never let them create book keys or opportunity scopes.
            return self.commit_opaque_root(root_seq, &wire);
        }
        let key = BookKey {
            venue_code: venue_code.to_string(),
            instrument,
        };
        let prior = root_seq
            .checked_sub(1)
            .and_then(|s| self.books.get_as_of(&key, IngestSeq(s)).cloned());
        let snap = match msg {
            BookWireMsg::Snapshot(s) => {
                let mut next = BookSnapshot::from_snapshot(venue_code, s);
                if let Some(previous) = prior.as_ref() {
                    if next.generation < previous.generation {
                        anyhow::bail!(
                            "stale snapshot generation venue={} instrument={} current={} received={}",
                            venue_code,
                            next.instrument,
                            previous.generation,
                            next.generation
                        );
                    }
                    // local_version is monotonic within one transport generation and
                    // resets to one when a strictly newer generation starts.
                    next.local_version = if next.generation == previous.generation {
                        previous.local_version.saturating_add(1)
                    } else {
                        1
                    };
                }
                next
            }
            BookWireMsg::Delta(d) => BookSnapshot::merge_delta(venue_code, d, prior.as_ref())?,
        };
        let seq = IngestSeq(root_seq);
        let venue_key = venue_code.to_string();
        let prior_book_same_seq = self.books.remove(&key, seq);
        let prior_venue = self.venues.remove(&venue_key);
        self.books.insert(key.clone(), seq, snap.clone());
        self.venues.insert(
            venue_key.clone(),
            self.venue_fact_for(venue_code, Some(&snap)),
        );

        let raw_hash = stable_payload_hash(&wire);
        let commit = self.commit_root(root_seq, raw_hash, Some((venue_code, &snap)));
        if commit.is_err() {
            self.books.remove(&key, seq);
            if let Some(prev) = prior_book_same_seq {
                self.books.insert(key, seq, prev);
            }
            match prior_venue {
                Some(prev) => {
                    self.venues.insert(venue_key, prev);
                }
                None => {
                    self.venues.remove(venue_code);
                }
            }
        } else {
            self.books
                .retain_latest_per_key(self.book_versions_per_key_limit);
        }
        commit
    }

    /// Build root input from as-of books with `ingest_seq <= root` only.
    pub fn build_root(
        &self,
        root_seq: u64,
        root_raw_segment_hash: [u8; 32],
        trigger: Option<(&str, &BookSnapshot)>,
    ) -> RootPipelineInput {
        let decision = IngestSeq(root_seq);
        let mut input = RootPipelineInput::new(root_seq);
        input.structural_config_hash = self.structural_config_hash;
        input.root_raw_segment_hash = root_raw_segment_hash;

        let fx_ok = self.fx_healthy.unwrap_or(false);

        // Stage 10: known venues + any from books — refresh FX flag from latest known.
        let mut venue_codes: Vec<String> = self.venues.keys().cloned().collect();
        venue_codes.sort();
        for v in &venue_codes {
            let mut fact = self
                .venues
                .get(v)
                .cloned()
                .unwrap_or_else(|| self.venue_fact_for(v, None));
            fact.fx_healthy = fx_ok;
            input.venues.push(fact);
        }
        if input.venues.is_empty() {
            if let Some((v, snap)) = trigger {
                let mut fact = self.venue_fact_for(v, Some(snap));
                fact.fx_healthy = fx_ok;
                input.venues.push(fact);
            }
        }

        // Collect latest as-of books for known keys by scanning pairs/tickers.
        let mut book_facts = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for (va, vb) in &self.pairs {
            for ticker in &self.tickers {
                for venue in [va.as_str(), vb.as_str()] {
                    let key = BookKey {
                        venue_code: venue.to_string(),
                        instrument: ticker.clone(),
                    };
                    if let Some(snap) = self.books.get_as_of(&key, decision) {
                        let sk = (venue.to_string(), ticker.clone());
                        if seen.insert(sk) {
                            book_facts.push(book_state_fact(snap));
                        }
                    }
                }
            }
        }
        // Also include trigger instrument if not in M0 list (tests).
        if let Some((v, snap)) = trigger {
            let sk = (v.to_string(), snap.instrument.clone());
            if seen.insert(sk) {
                book_facts.push(book_state_fact(snap));
            }
        }
        input.books = book_facts;

        // Real scopes: every pair × ticker × direction × bucket with both books as-of.
        input.scopes = self.build_scopes(decision);
        input
    }

    fn build_scopes(&self, decision: IngestSeq) -> Vec<OpportunityScopeFact> {
        let fx_ok = self.fx_healthy.unwrap_or(false);
        let trust = &self.trust;
        let mut scopes = Vec::new();
        for (va, vb) in &self.pairs {
            for ticker in &self.tickers {
                let key_a = BookKey {
                    venue_code: va.clone(),
                    instrument: ticker.clone(),
                };
                let key_b = BookKey {
                    venue_code: vb.clone(),
                    instrument: ticker.clone(),
                };
                let Some(book_a) = self.books.get_as_of(&key_a, decision) else {
                    continue;
                };
                let Some(book_b) = self.books.get_as_of(&key_b, decision) else {
                    continue;
                };
                if book_a.bids.is_empty() || book_a.asks.is_empty() {
                    continue;
                }
                if book_b.bids.is_empty() || book_b.asks.is_empty() {
                    continue;
                }
                let instrument = CanonicalInstrumentId::from_str(&format!("equity:US:{ticker}"));
                let pair_id = PairId::new(instrument, VenueId::from_str(va), VenueId::from_str(vb));
                for direction in [Direction::SellABuyB, Direction::SellBBuyA] {
                    for bucket in TargetBucketUsd::all() {
                        if let Some(scope) = scope_from_books(
                            &self.state_identity,
                            instrument,
                            pair_id,
                            direction,
                            bucket,
                            va,
                            vb,
                            ticker,
                            book_a,
                            book_b,
                            fx_ok,
                            trust,
                            self.lifecycle_clock.as_ref(),
                        ) {
                            scopes.push(scope);
                        }
                    }
                }
            }
        }
        scopes
    }

    fn commit_root(
        &mut self,
        root_seq: u64,
        root_raw_segment_hash: [u8; 32],
        trigger: Option<(&str, &BookSnapshot)>,
    ) -> Result<Vec<FinalizedStageBatch>> {
        let input = self.build_root(root_seq, root_raw_segment_hash, trigger);
        let batches = self
            .engine
            .process_and_commit(&self.sequencer, &input, ScheduleNoise::None)
            .context("derived process_and_commit")?;
        self.roots_committed = self.roots_committed.saturating_add(1);
        self.stages_committed = self.stages_committed.saturating_add(batches.len() as u64);
        Ok(batches)
    }

    /// Barrier for planned-stop flush: ensures no concurrent on_assigned holds state.
    pub fn flush(&mut self) {
        // As-of + engine state already committed per event; this is an explicit sync point.
        let _ = self.roots_committed;
    }

    /// Peek as-of book (tests / diagnostics).
    pub fn book_as_of(&self, venue_code: &str, instrument: &str, seq: u64) -> Option<BookSnapshot> {
        let key = BookKey {
            venue_code: venue_code.to_string(),
            instrument: instrument.to_string(),
        };
        self.books.get_as_of(&key, IngestSeq(seq)).cloned()
    }

    fn venue_fact_for(&self, venue_code: &str, snap: Option<&BookSnapshot>) -> VenueHealthFact {
        // Fail closed: unknown FX is not healthy; clock skew 0 only when unknown (and
        // scopes will still fail data_valid when source times missing).
        VenueHealthFact {
            venue_code: venue_code.into(),
            adapter_health: if snap.is_some() {
                "Connected".into()
            } else {
                "Unknown".into()
            },
            fx_healthy: self.fx_healthy.unwrap_or(false),
            clock_skew_ms: 0,
            storage_writable: true,
        }
    }

    fn note_semantic_payload(&mut self, payload: &[u8]) -> Result<()> {
        match fx_semantic_state(payload) {
            Ok(None) => Ok(()),
            Ok(Some(fx)) => {
                self.fx_healthy = Some(fx.priced);
                self.state_identity.fx_version_set = fx.version_set;
                for fact in self.venues.values_mut() {
                    fact.fx_healthy = fx.priced;
                }
                Ok(())
            }
            Err(error) => {
                self.fx_healthy = Some(false);
                self.state_identity.fx_version_set = "fx-invalid".into();
                for fact in self.venues.values_mut() {
                    fact.fx_healthy = false;
                }
                Err(error)
            }
        }
    }
}

fn book_state_fact(snap: &BookSnapshot) -> BookStateFact {
    let instrument = CanonicalInstrumentId::from_str(&format!("equity:US:{}", snap.instrument));
    BookStateFact {
        instrument,
        venue_code: snap.venue_code.clone(),
        book_generation: snap.generation,
        local_version: snap.local_version,
        health: snap.health.clone(),
        cursor: snap.cursor,
        has_gap: snap.has_gap,
        is_rebuild: snap.is_rebuild,
        bid_levels: snap.bids.len() as u32,
        ask_levels: snap.asks.len() as u32,
        best_bid_usd: snap.best_bid(),
        best_ask_usd: snap.best_ask(),
    }
}

#[allow(clippy::too_many_arguments)]
fn scope_from_books(
    identity: &StateIdentity,
    instrument: CanonicalInstrumentId,
    pair_id: PairId,
    direction: Direction,
    bucket: TargetBucketUsd,
    venue_a: &str,
    venue_b: &str,
    ticker: &str,
    book_a: &BookSnapshot,
    book_b: &BookSnapshot,
    fx_healthy: bool,
    trust: &RequiredFeedTrustRegistry,
    lifecycle_clock: Option<&LifecycleClockFacts>,
) -> Option<OpportunityScopeFact> {
    // SellA_BuyB: sell bids from A, buy asks from B.
    let (sell_levels, buy_levels) = match direction {
        Direction::SellABuyB => (levels_to_scope(&book_a.bids), levels_to_scope(&book_b.asks)),
        Direction::SellBBuyA => (levels_to_scope(&book_b.bids), levels_to_scope(&book_a.asks)),
    };
    if sell_levels.is_empty() || buy_levels.is_empty() {
        return None;
    }

    let source_time_known_a = book_a.source_event_time_ns.is_some();
    let source_time_known_b = book_b.source_event_time_ns.is_some();
    let involves_hl = venue_a == "hyperliquid_xyz" || venue_b == "hyperliquid_xyz";
    let max_skew_ms = if involves_hl {
        MAX_SOURCE_SKEW_MS_WITH_HL
    } else {
        MAX_SOURCE_SKEW_MS_NO_HL
    };
    let skew_ok = match (book_a.source_event_time_ns, book_b.source_event_time_ns) {
        (Some(ta), Some(tb)) => {
            let skew_ms = ((ta - tb).unsigned_abs() / 1_000_000) as i64;
            skew_ms <= max_skew_ms
        }
        // Missing source times → fail closed (unknown freshness/skew).
        _ => false,
    };
    let book_a_healthy =
        book_a.health.eq_ignore_ascii_case("Healthy") && !book_a.has_gap && !book_a.is_rebuild;
    let book_b_healthy =
        book_b.health.eq_ignore_ascii_case("Healthy") && !book_b.has_gap && !book_b.is_rebuild;
    let books_healthy = book_a_healthy && book_b_healthy;

    let shadow_a = trust.shadow_healthy(venue_a, ticker);
    let shadow_b = trust.shadow_healthy(venue_b, ticker);
    let fresh_a = trust.leg_fresh(venue_a, ticker);
    let fresh_b = trust.leg_fresh(venue_b, ticker);
    let leg_a_ready = trust.leg_strict_usable(venue_a, ticker);
    let leg_b_ready = trust.leg_strict_usable(venue_b, ticker);
    let clock_ok = trust.clock_quality() != ClockQuality::Invalid;

    let data_valid = books_healthy
        && source_time_known_a
        && source_time_known_b
        && skew_ok
        && fx_healthy
        && leg_a_ready
        && leg_b_ready
        && lifecycle_clock.is_some();

    // Live: never inject net_bps. Stages compute
    // executable_net_edge = filled VWAP gross −one cost_observation_bps.
    let mut facts = ScopeDomainFacts::live(
        venue_a,
        venue_b,
        ticker,
        lifecycle_clock
            .map(|clock| clock.report_date_shanghai.as_str())
            .unwrap_or(""),
        lifecycle_clock
            .map(|clock| clock.session_class)
            .unwrap_or(SessionClass::Overnight),
        &format!("UnavailablePublicDataOnly:{}", identity.fee_version),
        &identity.structural_config_version,
        lifecycle_clock
            .map(|clock| clock.entry_asof_mono_ms)
            .unwrap_or(0),
        lifecycle_clock
            .map(|clock| clock.remaining_to_boundary_ms)
            .unwrap_or(0),
    );
    facts.sell_levels = sell_levels;
    facts.buy_levels = buy_levels;
    // One synchronized market state fans out to both directions and all buckets.
    facts.state_id = *strict_state_id(
        identity, instrument, pair_id, venue_a, book_a, venue_b, book_b,
    )
    .as_bytes();
    facts.structural_config_version = identity.structural_config_version.clone();
    facts.data_valid = data_valid;
    facts.fx_healthy = fx_healthy;
    facts.book_a_health = book_a.book_health_enum();
    facts.book_b_health = book_b.book_health_enum();
    facts.has_sequence_gap_a = book_a.has_gap;
    facts.has_sequence_gap_b = book_b.has_gap;
    facts.source_time_known_a = source_time_known_a;
    facts.source_time_known_b = source_time_known_b;
    // Edge gates (Task 7): both legs supported/strict/fresh/shadow/clock/gap/FX/skew.
    facts.leg_a_supported = true;
    facts.leg_b_supported = true;
    facts.leg_a_fresh = source_time_known_a && book_a_healthy && fresh_a;
    facts.leg_b_fresh = source_time_known_b && book_b_healthy && fresh_b;
    facts.shadow_healthy_a = book_a_healthy && shadow_a;
    facts.shadow_healthy_b = book_b_healthy && shadow_b;
    facts.clock_not_invalid = source_time_known_a && source_time_known_b && clock_ok;
    facts.source_skew_ok = skew_ok;

    Some(OpportunityScopeFact {
        instrument,
        pair_id,
        direction,
        target_bucket: bucket,
        facts,
    })
}

fn levels_to_scope(levels: &[BookSideLevel]) -> Vec<ScopeLevelFact> {
    levels
        .iter()
        .map(|l| ScopeLevelFact {
            venue_price: l.unit_price_usd,
            venue_qty: l.canonical_qty,
        })
        .collect()
}

fn strict_state_id(
    identity: &StateIdentity,
    instrument: CanonicalInstrumentId,
    pair_id: PairId,
    venue_a: &str,
    book_a: &BookSnapshot,
    venue_b: &str,
    book_b: &BookSnapshot,
) -> StateId {
    let venue_id_a = VenueId::from_str(venue_a);
    let venue_id_b = VenueId::from_str(venue_b);
    let (canonical_a, canonical_b) = if venue_id_a.as_bytes() <= venue_id_b.as_bytes() {
        (book_a, book_b)
    } else {
        (book_b, book_a)
    };
    StateId::compute(&StateIdParts {
        run_id: &identity.run_id,
        instrument,
        pair_id,
        book_generation_a: canonical_a.generation,
        local_version_a: canonical_a.local_version,
        book_generation_b: canonical_b.generation,
        local_version_b: canonical_b.local_version,
        fx_version_set: &identity.fx_version_set,
        fee_version: &identity.fee_version,
        config_version: &identity.structural_config_version,
    })
}

fn fx_semantic_state(payload: &[u8]) -> Result<Option<FxSemanticState>> {
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(payload) else {
        return Ok(None);
    };
    if value.get("kind").and_then(serde_json::Value::as_str) != Some("fx_status") {
        return Ok(None);
    }
    let wire: FxStatusWire = serde_json::from_value(value).context("decode fx_status audit")?;
    if wire.priced != wire.audit.priced {
        anyhow::bail!("fx_status top-level priced disagrees with audit.priced");
    }
    if wire.audit.provider.trim().is_empty() {
        anyhow::bail!("fx_status audit provider must be non-empty");
    }
    if wire.priced
        && (!wire.audit.ready || wire.audit.usdt_usd.is_none() || wire.audit.usdc_usd.is_none())
    {
        anyhow::bail!("fx_status priced=true requires ready audit with both FX marks");
    }
    Ok(Some(FxSemanticState {
        priced: wire.priced,
        version_set: fx_version_set(&wire.audit),
    }))
}

fn fx_version_set(audit: &KrakenFxAuditSnapshot) -> String {
    fn mark_parts(mark: Option<&KrakenFxAuditMark>) -> [String; 4] {
        match mark {
            Some(mark) => [
                mark.source_time_utc_ns
                    .map_or_else(|| "none".into(), |value| value.to_string()),
                mark.receive_time_utc_ns.to_string(),
                mark.bid.normalize().to_string(),
                mark.ask.normalize().to_string(),
            ],
            None => ["none".into(), "none".into(), "none".into(), "none".into()],
        }
    }
    let usdt = mark_parts(audit.usdt_usd.as_ref());
    let usdc = mark_parts(audit.usdc_usd.as_ref());
    let generation = audit.generation.to_le_bytes();
    hex::encode(domain_hash(&[
        b"fx_version_set_v1",
        audit.provider.as_bytes(),
        &generation,
        b"USDT/USD",
        usdt[0].as_bytes(),
        usdt[1].as_bytes(),
        usdt[2].as_bytes(),
        usdt[3].as_bytes(),
        b"USDC/USD",
        usdc[0].as_bytes(),
        usdc[1].as_bytes(),
        usdc[2].as_bytes(),
        usdc[3].as_bytes(),
    ]))
}

/// Reverse-map known venue hashes (BookWireMsg only carries VenueId digest).
fn venue_code_from_id(id: VenueId) -> Option<&'static str> {
    const CODES: &[&str] = &[
        "hyperliquid_xyz",
        "lighter_standard",
        "grvt",
        "extended_direct",
    ];
    CODES.iter().copied().find(|c| VenueId::from_str(c) == id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use core_domain::VenueId;
    use market_data::SemanticTrustDecisionKind;
    use opportunity_engine::{
        decode_stage_payload, DerivedPipeline, NormalizationPayload, OpportunityPayload,
        RiskPayload, SimulationPayload,
    };
    use rust_decimal_macros::dec;
    use venue_api::{BookTransportMeta, ConnectionRole, SequenceCursor, VenueInstrumentId};

    fn snap_msg(venue: &str, symbol: &str, bid: Decimal, ask: Decimal) -> SnapshotMsg {
        SnapshotMsg {
            instrument: VenueInstrumentId::new(VenueId::from_str(venue), symbol),
            ingest_seq: IngestSeq(0),
            cursor: SequenceCursor::Single { current: 1 },
            bids: vec![
                BookSideLevel {
                    unit_price_usd: bid,
                    canonical_qty: dec!(10),
                },
                BookSideLevel {
                    unit_price_usd: bid - dec!(1),
                    canonical_qty: dec!(20),
                },
            ],
            asks: vec![
                BookSideLevel {
                    unit_price_usd: ask,
                    canonical_qty: dec!(10),
                },
                BookSideLevel {
                    unit_price_usd: ask + dec!(1),
                    canonical_qty: dec!(20),
                },
            ],
            source_event_time_ns: Some(1_000),
            client_receive_time_ns: 1_100,
            schema_version: 3,
            transport: BookTransportMeta {
                generation: Some(1),
                ..Default::default()
            },
        }
    }

    fn delta_msg(
        venue: &str,
        symbol: &str,
        bids: Vec<BookSideLevel>,
        asks: Vec<BookSideLevel>,
        cursor: u64,
    ) -> DeltaMsg {
        DeltaMsg {
            instrument: VenueInstrumentId::new(VenueId::from_str(venue), symbol),
            ingest_seq: IngestSeq(0),
            cursor: SequenceCursor::Single { current: cursor },
            bids,
            asks,
            source_event_time_ns: Some(2_000),
            client_receive_time_ns: 2_100,
            schema_version: 3,
            transport: BookTransportMeta {
                generation: Some(1),
                ..Default::default()
            },
        }
    }

    #[test]
    fn delta_merges_into_prior_and_qty_zero_deletes() {
        let prior = BookSnapshot::from_snapshot(
            "lighter_standard",
            &snap_msg("lighter_standard", "NVDA", dec!(100), dec!(101)),
        );
        assert_eq!(prior.bids.len(), 2);
        assert_eq!(prior.asks.len(), 2);

        // Update top bid qty, delete second bid (qty 0), add new ask.
        let d = delta_msg(
            "lighter_standard",
            "NVDA",
            vec![
                BookSideLevel {
                    unit_price_usd: dec!(100),
                    canonical_qty: dec!(5),
                },
                BookSideLevel {
                    unit_price_usd: dec!(99),
                    canonical_qty: Decimal::ZERO,
                },
            ],
            vec![BookSideLevel {
                unit_price_usd: dec!(102),
                canonical_qty: dec!(7),
            }],
            2,
        );
        let merged = BookSnapshot::merge_delta("lighter_standard", &d, Some(&prior)).unwrap();
        assert_eq!(merged.bids.len(), 1);
        assert_eq!(merged.bids[0].unit_price_usd, dec!(100));
        assert_eq!(merged.bids[0].canonical_qty, dec!(5));
        // Prior asks were 101@10 and 102@20; upsert 102@7 → still two levels.
        assert_eq!(merged.asks.len(), 2);
        assert!(merged
            .asks
            .iter()
            .any(|l| l.unit_price_usd == dec!(102) && l.canonical_qty == dec!(7)));
        assert!(merged
            .asks
            .iter()
            .any(|l| l.unit_price_usd == dec!(101) && l.canonical_qty == dec!(10)));
        assert_eq!(merged.local_version, 2);
        assert_eq!(merged.health, "Healthy");
        assert_eq!(merged.source_event_time_ns, Some(2_000));
    }

    #[test]
    fn delta_without_prior_is_not_healthy_full_book() {
        let d = delta_msg(
            "grvt",
            "NVDA",
            vec![BookSideLevel {
                unit_price_usd: dec!(50),
                canonical_qty: dec!(1),
            }],
            vec![BookSideLevel {
                unit_price_usd: dec!(51),
                canonical_qty: dec!(1),
            }],
            1,
        );
        let partial = BookSnapshot::merge_delta("grvt", &d, None).unwrap();
        assert_eq!(partial.bids.len(), 1);
        assert_eq!(partial.asks.len(), 1);
        assert_ne!(partial.health, "Healthy");
    }

    #[test]
    fn snapshot_replaces_full_book() {
        let s = BookSnapshot::from_snapshot(
            "hyperliquid_xyz",
            &snap_msg("hyperliquid_xyz", "NVDA", dec!(200), dec!(201)),
        );
        assert_eq!(s.bids.len(), 2);
        assert_eq!(s.asks.len(), 2);
        assert_eq!(s.health, "Healthy");
    }

    fn trust_decision(
        kind: SemanticTrustDecisionKind,
        venue: &str,
        instrument: &str,
        role: ConnectionRole,
        generation: u64,
        peer_generation: Option<u64>,
    ) -> SemanticTrustDecision {
        SemanticTrustDecision {
            kind,
            venue: venue.into(),
            instrument: instrument.into(),
            role,
            generation,
            peer_generation,
            clock_quality: (kind == SemanticTrustDecisionKind::ClockQualityChanged)
                .then_some(ClockQuality::Valid),
            evidence_hash: [0xA5; 32],
        }
    }

    fn ready_live_trust() -> RequiredFeedTrustRegistry {
        let venues = ["hyperliquid_xyz", "lighter_standard"];
        let tickers = ["NVDA"];
        let roles = [ConnectionRole::Primary, ConnectionRole::Shadow];
        let mut trust = RequiredFeedTrustRegistry::new(&venues, &tickers, &roles);
        trust.apply_durable(&trust_decision(
            SemanticTrustDecisionKind::AuditBackpressureCleared,
            "monitor",
            "",
            ConnectionRole::Primary,
            0,
            None,
        ));
        trust.apply_durable(&trust_decision(
            SemanticTrustDecisionKind::ClockQualityChanged,
            "monitor",
            "",
            ConnectionRole::Primary,
            0,
            None,
        ));
        for venue in venues {
            trust.apply_durable(&trust_decision(
                SemanticTrustDecisionKind::DiscoverySucceeded,
                venue,
                "",
                ConnectionRole::Primary,
                0,
                None,
            ));
            for role in roles {
                for kind in [
                    SemanticTrustDecisionKind::ConnectionRestored,
                    SemanticTrustDecisionKind::SubscriptionAccepted,
                    SemanticTrustDecisionKind::FirstSnapshotAccepted,
                    SemanticTrustDecisionKind::FeedBecameFresh,
                ] {
                    trust.apply_durable(&trust_decision(kind, venue, "NVDA", role, 1, None));
                }
            }
            trust.apply_durable(&trust_decision(
                SemanticTrustDecisionKind::ShadowMatched,
                venue,
                "NVDA",
                ConnectionRole::Shadow,
                1,
                Some(1),
            ));
        }
        assert!(trust.leg_strict_usable("hyperliquid_xyz", "NVDA"));
        assert!(trust.leg_strict_usable("lighter_standard", "NVDA"));
        trust
    }

    fn real_l2_live_scope() -> OpportunityScopeFact {
        let instrument = CanonicalInstrumentId::from_str("equity:US:NVDA");
        let (venue_a, venue_b) = ("hyperliquid_xyz", "lighter_standard");
        let pair_id = PairId::new(
            instrument,
            VenueId::from_str(venue_a),
            VenueId::from_str(venue_b),
        );
        let identity = test_identity("run-live", "fee-live", "struct-live");
        let book_a = identity_book(venue_a, 1, 1, dec!(210));
        let book_b = identity_book(venue_b, 1, 1, dec!(208));
        let trust = ready_live_trust();
        let lifecycle_clock = LifecycleClockFacts::from_assigned(
            &assigned_at("2026-07-27T13:30:00Z", 42_000_000_000),
            &fixed_calendar(),
        )
        .unwrap();

        scope_from_books(
            &identity,
            instrument,
            pair_id,
            Direction::SellABuyB,
            TargetBucketUsd::U1k,
            venue_a,
            venue_b,
            "NVDA",
            &book_a,
            &book_b,
            true,
            &trust,
            Some(&lifecycle_clock),
        )
        .expect("real L2 scope")
    }

    #[test]
    fn scope_from_real_books_does_not_copy_synthetic_identity_constants() {
        let scope = real_l2_live_scope();

        assert_eq!(
            scope.facts.cost_model_version,
            "UnavailablePublicDataOnly:fee-live"
        );
        assert_eq!(scope.facts.structural_config_version, "struct-live");
        assert_eq!(scope.facts.report_date_shanghai, "2026-07-27");
        assert_eq!(
            scope.facts.session_class,
            core_domain::SessionClass::Regular
        );
        assert_eq!(scope.facts.entry_asof_mono_ms, 42_000);
        assert_eq!(scope.facts.remaining_to_boundary_ms, 9_000_000);
        assert_ne!(scope.facts.exit_asof_mono_ms, 3_000);
    }

    #[test]
    fn real_l2_live_scope_fails_closed_without_exit_simulation_paths() {
        let scope = real_l2_live_scope();
        assert!(
            scope.facts.data_valid,
            "pre-cost live facts should be healthy"
        );
        assert!(opportunity_engine::edge_gates_ok(&scope.facts));

        let mut root = RootPipelineInput::new(77);
        root.scopes = vec![scope];
        let batches = DerivedPipeline::new().process_root(&root, ScheduleNoise::None);

        let norm: NormalizationPayload =
            decode_stage_payload(&batches[2].events[0].payload).unwrap();
        assert_eq!(norm.sizing_status, "Filled");
        assert!(norm.levels_used);
        assert!(norm.gross_entry_bps.is_some());
        assert!(norm
            .risk_notional_usd
            .is_some_and(|risk| risk > Decimal::ZERO));

        let simulation: SimulationPayload =
            decode_stage_payload(&batches[4].events[0].payload).unwrap();
        assert!(simulation.sample_eligible);
        assert_eq!(
            simulation.outcome, "Incomplete",
            "real L2 must not be combined with the synthetic $2.75 fixture paths; cost={:?}",
            simulation.cost_observation_bps
        );
        assert_eq!(
            simulation.incomplete_reason.as_deref(),
            Some("MissingExitState")
        );
        assert_eq!(simulation.cost_observation_bps, None);
        assert_eq!(simulation.zero_latency_exec_bps, None);
        assert_eq!(simulation.latency_adverse_bps, None);
        assert_eq!(simulation.failure_recovery_bps, None);

        let opportunity: OpportunityPayload =
            decode_stage_payload(&batches[3].events[0].payload).unwrap();
        assert_eq!(opportunity.gross_entry_bps, norm.gross_entry_bps);
        assert_eq!(opportunity.net_bps, Decimal::ZERO);
        assert!(!opportunity.data_valid);
        assert_eq!(opportunity.lifecycle_phase, "Inactive");

        let risk: RiskPayload = decode_stage_payload(&batches[5].events[0].payload).unwrap();
        assert_eq!(risk.net_edge_bps, Decimal::ZERO);
        assert_eq!(risk.decision, "Reject");
        assert_eq!(
            risk.reject_reason.as_deref(),
            Some("ExecutableEdgeUnavailable")
        );
    }

    #[test]
    fn unknown_fx_fails_closed_on_scopes() {
        let dir = tempfile::tempdir().unwrap();
        let seq = DerivedEventSequencer::open(&dir.path().join("d.db")).unwrap();
        let mut w = DerivedWorker::new_fixture(seq, "test-run", "test-fee", [1u8; 32], [2u8; 32]);
        assert_eq!(w.fx_healthy(), None);

        let a = BookWireMsg::Snapshot(snap_msg("hyperliquid_xyz", "NVDA", dec!(210), dec!(210.2)));
        let b = BookWireMsg::Snapshot(snap_msg("lighter_standard", "NVDA", dec!(208), dec!(208.2)));
        w.on_book_wire(1, "hyperliquid_xyz", &a).unwrap();
        w.on_book_wire(2, "lighter_standard", &b).unwrap();
        let root = w.build_root(2, [0u8; 32], None);
        assert!(!root.scopes.is_empty());
        assert!(root.scopes.iter().all(|s| !s.facts.data_valid));
        assert!(root.scopes.iter().all(|s| !s.facts.fx_healthy));
        assert!(root.venues.iter().all(|v| !v.fx_healthy));
    }

    fn test_identity(run: &str, fee: &str, config: &str) -> StateIdentity {
        StateIdentity {
            run_id: run.into(),
            fee_version: fee.into(),
            structural_config_version: config.into(),
            fx_version_set: "fx-base".into(),
        }
    }

    fn identity_book(
        venue: &str,
        generation: u64,
        local_version: u64,
        bid: Decimal,
    ) -> BookSnapshot {
        let mut book =
            BookSnapshot::from_snapshot(venue, &snap_msg(venue, "NVDA", bid, bid + dec!(0.2)));
        book.generation = generation;
        book.local_version = local_version;
        book
    }

    #[test]
    fn strict_state_id_uses_stable_runtime_and_canonical_book_versions() {
        let instrument = CanonicalInstrumentId::from_str("equity:US:NVDA");
        let (va, vb) = ("hyperliquid_xyz", "lighter_standard");
        let pair = PairId::new(instrument, VenueId::from_str(va), VenueId::from_str(vb));
        let (a, b) = (
            identity_book(va, 3, 7, dec!(210)),
            identity_book(vb, 5, 11, dec!(208)),
        );
        let identity = test_identity("run-a", "fee-a", "config-a");
        let base = strict_state_id(&identity, instrument, pair, va, &a, vb, &b);
        assert_eq!(
            base,
            strict_state_id(&identity, instrument, pair, vb, &b, va, &a)
        );
        let mut price_only = a.clone();
        price_only.bids[0].unit_price_usd += dec!(1);
        assert_eq!(
            base,
            strict_state_id(&identity, instrument, pair, va, &price_only, vb, &b)
        );
        let mut book_changed = a.clone();
        book_changed.local_version += 1;
        assert_ne!(
            base,
            strict_state_id(&identity, instrument, pair, va, &book_changed, vb, &b)
        );
        for changed in [
            test_identity("run-b", "fee-a", "config-a"),
            test_identity("run-a", "fee-b", "config-a"),
            test_identity("run-a", "fee-a", "config-b"),
        ] {
            assert_ne!(
                base,
                strict_state_id(&changed, instrument, pair, va, &a, vb, &b)
            );
        }
    }

    fn fx_payload(revision: u64, observed: i128, usdt_bid: Decimal) -> Vec<u8> {
        let mark = |bid| reference_fx::KrakenFxAuditMark {
            source_time_utc_ns: Some(100),
            receive_time_utc_ns: 110,
            bid,
            ask: bid + dec!(0.001),
        };
        let audit = reference_fx::KrakenFxAuditSnapshot {
            provider: "kraken-spot-ws-v2-ticker-bbo".into(),
            endpoint: "wss://ws.kraken.com/v2".into(),
            transport: "connected".into(),
            system: Some("online".into()),
            generation: 9,
            last_inbound_receive_time_utc_ns: None,
            frame_diagnostics: reference_fx::KrakenFrameDiagnostics::default(),
            subscribed: vec!["USDC/USD".into(), "USDT/USD".into()],
            required: vec!["USDT/USD".into(), "USDC/USD".into()],
            ready: true,
            priced: true,
            reason: None,
            last_error: None,
            usdt_usd: Some(mark(usdt_bid)),
            usdc_usd: Some(mark(dec!(0.999))),
        };
        serde_json::to_vec(&serde_json::json!({"kind":"fx_status", "observed_at_utc_ns":observed, "revision":revision, "priced":true, "audit":audit})).unwrap()
    }

    #[test]
    fn historical_schema2_fx_payload_defaults_missing_frame_diagnostics() {
        let mut payload: serde_json::Value =
            serde_json::from_slice(&fx_payload(1, 1_000, dec!(1.000))).unwrap();
        payload["schema"] = serde_json::json!(2);
        payload["audit"]
            .as_object_mut()
            .unwrap()
            .remove("frame_diagnostics");

        let state = fx_semantic_state(&serde_json::to_vec(&payload).unwrap())
            .unwrap()
            .expect("historical schema-2 FX payload");
        assert!(state.priced);
    }

    #[test]
    fn fx_version_tracks_marks_not_revision_or_observed_time() {
        let base = fx_semantic_state(&fx_payload(1, 1_000, dec!(1.000)))
            .unwrap()
            .unwrap();
        let heartbeat = fx_semantic_state(&fx_payload(2, 2_000, dec!(1.000)))
            .unwrap()
            .unwrap();
        let changed = fx_semantic_state(&fx_payload(3, 3_000, dec!(1.001)))
            .unwrap()
            .unwrap();
        let mut generation_payload: serde_json::Value =
            serde_json::from_slice(&fx_payload(4, 4_000, dec!(1.000))).unwrap();
        generation_payload["audit"]["generation"] = serde_json::json!(10);
        let changed_generation =
            fx_semantic_state(&serde_json::to_vec(&generation_payload).unwrap())
                .unwrap()
                .unwrap();
        assert_eq!(base.version_set, heartbeat.version_set);
        assert_ne!(base.version_set, changed.version_set);
        assert_ne!(base.version_set, changed_generation.version_set);
        assert!(base.priced);
    }

    #[test]
    fn fx_version_hash_covers_all_stable_mark_fields_canonically() {
        let base_payload = fx_payload(1, 1_000, dec!(1.000));
        let base = fx_semantic_state(&base_payload)
            .unwrap()
            .unwrap()
            .version_set;
        type FxMutation = (&'static str, fn(&mut serde_json::Value));
        let mutations: [FxMutation; 6] = [
            ("provider", |v| {
                v["audit"]["provider"] = serde_json::json!("kraken-v-next")
            }),
            ("generation", |v| {
                v["audit"]["generation"] = serde_json::json!(10)
            }),
            ("usdc_bid", |v| {
                v["audit"]["usdc_usd"]["bid"] = serde_json::json!("0.998")
            }),
            ("usdc_ask", |v| {
                v["audit"]["usdc_usd"]["ask"] = serde_json::json!("1.001")
            }),
            ("usdc_source", |v| {
                v["audit"]["usdc_usd"]["source_time_utc_ns"] = serde_json::json!(101)
            }),
            ("usdc_receive", |v| {
                v["audit"]["usdc_usd"]["receive_time_utc_ns"] = serde_json::json!(111)
            }),
        ];
        for (name, mutate) in mutations {
            let mut value: serde_json::Value = serde_json::from_slice(&base_payload).unwrap();
            mutate(&mut value);
            let changed = fx_semantic_state(&serde_json::to_vec(&value).unwrap())
                .unwrap()
                .unwrap()
                .version_set;
            assert_ne!(base, changed, "{name} must change FX version hash");
        }

        let mut decimal_scale: serde_json::Value = serde_json::from_slice(&base_payload).unwrap();
        decimal_scale["audit"]["usdt_usd"]["bid"] = serde_json::json!("1.0");
        let scaled = fx_semantic_state(&serde_json::to_vec(&decimal_scale).unwrap())
            .unwrap()
            .unwrap()
            .version_set;
        assert_eq!(base, scaled, "Decimal scale alone must be canonical");

        let heartbeat = fx_semantic_state(&fx_payload(99, 99_000, dec!(1.000)))
            .unwrap()
            .unwrap()
            .version_set;
        assert_eq!(base, heartbeat, "revision/observed_at are not FX identity");
    }
    #[test]
    fn roots_directions_and_buckets_share_state_until_fx_changes() {
        let dir = tempfile::tempdir().unwrap();
        let seq = DerivedEventSequencer::open(&dir.path().join("d.db")).unwrap();
        let mut worker = DerivedWorker::new_fixture(seq, "run-live", "fee-live", [1; 32], [2; 32]);
        for (venue, book) in [
            (
                "hyperliquid_xyz",
                identity_book("hyperliquid_xyz", 1, 1, dec!(210)),
            ),
            (
                "lighter_standard",
                identity_book("lighter_standard", 1, 1, dec!(208)),
            ),
        ] {
            worker.books.insert(
                BookKey {
                    venue_code: venue.into(),
                    instrument: "NVDA".into(),
                },
                IngestSeq(1),
                book,
            );
        }
        worker
            .note_semantic_payload(&fx_payload(1, 1_000, dec!(1.000)))
            .unwrap();
        let first = worker.build_root(10, [3; 32], None);
        worker
            .note_semantic_payload(&fx_payload(2, 2_000, dec!(1.000)))
            .unwrap();
        let next = worker.build_root(11, [4; 32], None);
        let nvda: Vec<_> = first
            .scopes
            .iter()
            .filter(|s| s.facts.ticker == "NVDA")
            .collect();
        let ids: std::collections::HashSet<_> = nvda.iter().map(|s| s.facts.state_id).collect();
        assert_eq!(nvda.len(), 8);
        assert_eq!(ids.len(), 1);
        assert_eq!(
            first.scopes[0].facts.state_id,
            next.scopes[0].facts.state_id
        );
        assert_eq!(
            first.scopes[0].facts.structural_config_version,
            hex::encode([1u8; 32])
        );
        worker
            .note_semantic_payload(&fx_payload(3, 3_000, dec!(1.001)))
            .unwrap();
        let changed = worker.build_root(12, [5; 32], None);
        assert_ne!(
            first.scopes[0].facts.state_id,
            changed.scopes[0].facts.state_id
        );
    }

    #[test]
    fn consecutive_snapshots_advance_version_and_change_state_id() {
        let dir = tempfile::tempdir().unwrap();
        let seq = DerivedEventSequencer::open(&dir.path().join("snapshot-version.db")).unwrap();
        let mut worker = DerivedWorker::new_fixture(seq, "run-live", "fee-live", [1; 32], [2; 32]);
        let a1 = BookWireMsg::Snapshot(snap_msg("hyperliquid_xyz", "NVDA", dec!(210), dec!(210.2)));
        let b = BookWireMsg::Snapshot(snap_msg("lighter_standard", "NVDA", dec!(208), dec!(208.2)));
        worker.on_book_wire(1, "hyperliquid_xyz", &a1).unwrap();
        worker.on_book_wire(2, "lighter_standard", &b).unwrap();
        let before = worker.build_root(2, [3; 32], None).scopes[0].facts.state_id;

        let a2 = BookWireMsg::Snapshot(snap_msg("hyperliquid_xyz", "NVDA", dec!(211), dec!(211.2)));
        worker.on_book_wire(3, "hyperliquid_xyz", &a2).unwrap();
        let updated = worker.book_as_of("hyperliquid_xyz", "NVDA", 3).unwrap();
        assert_eq!(updated.generation, 1);
        assert_eq!(updated.local_version, 2);
        let after = worker.build_root(3, [4; 32], None).scopes[0].facts.state_id;
        assert_ne!(before, after);
        assert_eq!(
            after,
            worker.build_root(4, [5; 32], None).scopes[0].facts.state_id,
            "timer/root without a new book must retain StateId"
        );

        let mut generation_two = snap_msg("hyperliquid_xyz", "NVDA", dec!(212), dec!(212.2));
        generation_two.transport.generation = Some(2);
        worker
            .on_book_wire(5, "hyperliquid_xyz", &BookWireMsg::Snapshot(generation_two))
            .unwrap();
        let reset = worker.book_as_of("hyperliquid_xyz", "NVDA", 5).unwrap();
        assert_eq!((reset.generation, reset.local_version), (2, 1));

        let stale =
            BookWireMsg::Snapshot(snap_msg("hyperliquid_xyz", "NVDA", dec!(213), dec!(213.2)));
        assert!(worker.on_book_wire(6, "hyperliquid_xyz", &stale).is_err());
        assert_eq!(
            worker
                .book_as_of("hyperliquid_xyz", "NVDA", 6)
                .unwrap()
                .generation,
            2,
            "stale generation must not overwrite the current book"
        );
    }

    #[test]
    fn derived_book_history_is_bounded_per_key_after_successful_commit() {
        let dir = tempfile::tempdir().unwrap();
        let seq = DerivedEventSequencer::open(&dir.path().join("bounded-books.db")).unwrap();
        let mut worker = DerivedWorker::new_fixture(seq, "run-live", "fee-live", [1; 32], [2; 32]);
        worker.set_book_versions_per_key_limit_for_test(2);

        let quiet = BookWireMsg::Snapshot(snap_msg("grvt", "NVDA", dec!(100), dec!(101)));
        worker.on_book_wire(1, "grvt", &quiet).unwrap();
        for (root, bid) in [
            (2, dec!(200)),
            (3, dec!(201)),
            (4, dec!(202)),
            (5, dec!(203)),
        ] {
            let hot =
                BookWireMsg::Snapshot(snap_msg("hyperliquid_xyz", "NVDA", bid, bid + dec!(0.2)));
            worker.on_book_wire(root, "hyperliquid_xyz", &hot).unwrap();
        }

        let hot_key = BookKey {
            venue_code: "hyperliquid_xyz".into(),
            instrument: "NVDA".into(),
        };
        let quiet_key = BookKey {
            venue_code: "grvt".into(),
            instrument: "NVDA".into(),
        };
        assert_eq!(worker.books.retained_version_count(&hot_key), 2);
        assert!(worker.book_as_of("hyperliquid_xyz", "NVDA", 3).is_none());
        assert_eq!(
            worker
                .book_as_of("hyperliquid_xyz", "NVDA", 5)
                .unwrap()
                .best_bid(),
            Some(dec!(203))
        );
        assert_eq!(worker.books.retained_version_count(&quiet_key), 1);
        assert!(worker.book_as_of("grvt", "NVDA", 5).is_some());
    }

    #[test]
    fn failed_commit_rolls_back_without_pruning_preexisting_history() {
        let dir = tempfile::tempdir().unwrap();
        let seq = DerivedEventSequencer::open(&dir.path().join("failed-book-root.db")).unwrap();
        let mut worker = DerivedWorker::new_fixture(seq, "run-live", "fee-live", [1; 32], [2; 32]);
        worker.set_book_versions_per_key_limit_for_test(2);
        let key = BookKey {
            venue_code: "hyperliquid_xyz".into(),
            instrument: "NVDA".into(),
        };

        for (root, bid) in [(1, dec!(200)), (2, dec!(201))] {
            let msg =
                BookWireMsg::Snapshot(snap_msg("hyperliquid_xyz", "NVDA", bid, bid + dec!(0.2)));
            worker.on_book_wire(root, "hyperliquid_xyz", &msg).unwrap();
        }
        let extra = worker.book_as_of("hyperliquid_xyz", "NVDA", 2).unwrap();
        worker.books.insert(key.clone(), IngestSeq(0), extra);
        assert_eq!(worker.books.retained_version_count(&key), 3);

        let conflicting =
            BookWireMsg::Snapshot(snap_msg("hyperliquid_xyz", "NVDA", dec!(999), dec!(999.2)));
        assert!(worker
            .on_book_wire(2, "hyperliquid_xyz", &conflicting)
            .is_err());
        assert_eq!(worker.books.retained_version_count(&key), 3);
        assert!(worker.books.get_exact(&key, IngestSeq(0)).is_some());
    }

    #[test]
    fn invalid_fx_status_clears_green_and_fails_the_root() {
        let cases = [
            serde_json::json!({"kind":"fx_status", "priced":true}),
            {
                let mut value: serde_json::Value =
                    serde_json::from_slice(&fx_payload(2, 2_000, dec!(1))).unwrap();
                value["priced"] = serde_json::json!(false);
                value
            },
            {
                let mut value: serde_json::Value =
                    serde_json::from_slice(&fx_payload(2, 2_000, dec!(1))).unwrap();
                value["audit"]["ready"] = serde_json::json!(false);
                value
            },
            {
                let mut value: serde_json::Value =
                    serde_json::from_slice(&fx_payload(2, 2_000, dec!(1))).unwrap();
                value["audit"]["usdc_usd"] = serde_json::Value::Null;
                value
            },
        ];
        for (index, invalid) in cases.into_iter().enumerate() {
            let dir = tempfile::tempdir().unwrap();
            let seq = DerivedEventSequencer::open(&dir.path().join("invalid-fx.db")).unwrap();
            let mut worker =
                DerivedWorker::new_fixture(seq, "run-live", "fee-live", [1; 32], [2; 32]);
            worker
                .on_assigned(
                    AssignedMeta {
                        ingest_seq: IngestSeq(1),
                        receive_wall_time_utc_ns: 1,
                        receive_monotonic_ns: 1,
                    },
                    &fx_payload(1, 1_000, dec!(1)),
                )
                .unwrap();
            assert_eq!(worker.fx_healthy(), Some(true));

            let error = worker
                .on_assigned(
                    AssignedMeta {
                        ingest_seq: IngestSeq(2),
                        receive_wall_time_utc_ns: 2,
                        receive_monotonic_ns: 2,
                    },
                    &serde_json::to_vec(&invalid).unwrap(),
                )
                .unwrap_err();
            assert!(
                error.to_string().contains("fx_status"),
                "case {index}: {error:#}"
            );
            assert_eq!(worker.fx_healthy(), Some(false), "case {index}");
        }
    }

    #[test]
    fn non_fx_payload_does_not_clear_a_valid_fx_state() {
        let dir = tempfile::tempdir().unwrap();
        let seq = DerivedEventSequencer::open(&dir.path().join("non-fx.db")).unwrap();
        let mut worker = DerivedWorker::new_fixture(seq, "run-live", "fee-live", [1; 32], [2; 32]);
        worker
            .on_assigned(
                AssignedMeta {
                    ingest_seq: IngestSeq(1),
                    receive_wall_time_utc_ns: 1,
                    receive_monotonic_ns: 1,
                },
                &fx_payload(1, 1_000, dec!(1)),
            )
            .unwrap();
        worker
            .on_assigned(
                AssignedMeta {
                    ingest_seq: IngestSeq(2),
                    receive_wall_time_utc_ns: 2,
                    receive_monotonic_ns: 2,
                },
                br#"{"kind":"timer","observed_at_utc_ns":2}"#,
            )
            .unwrap();
        assert_eq!(worker.fx_healthy(), Some(true));
    }

    fn assigned_at(utc: &str, mono_ns: u128) -> AssignedMeta {
        let wall = chrono::DateTime::parse_from_rfc3339(utc)
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap();
        AssignedMeta {
            ingest_seq: IngestSeq(1),
            receive_wall_time_utc_ns: i128::from(wall),
            receive_monotonic_ns: mono_ns,
        }
    }

    fn fixed_calendar() -> reporting::NyseCalendar {
        reporting::parse_nyse_calendar_json(include_str!(
            "../../../config/calendars/nyse_2026.json"
        ))
        .expect("fixed NYSE calendar")
    }

    #[test]
    fn lifecycle_clock_facts_follow_shanghai_date_and_nyse_session_boundaries() {
        let calendar = fixed_calendar();
        let before_midnight = LifecycleClockFacts::from_assigned(
            &assigned_at("2026-07-13T15:59:59Z", 1_234_567_890),
            &calendar,
        )
        .unwrap();
        let after_midnight = LifecycleClockFacts::from_assigned(
            &assigned_at("2026-07-13T16:00:00Z", 2_000_000_000),
            &calendar,
        )
        .unwrap();

        assert_eq!(before_midnight.report_date_shanghai, "2026-07-13");
        assert_eq!(before_midnight.entry_asof_mono_ms, 1_234);
        assert_eq!(before_midnight.remaining_to_boundary_ms, 1_000);
        assert_eq!(after_midnight.report_date_shanghai, "2026-07-14");

        for (utc, expected) in [
            ("2026-07-13T08:00:00Z", core_domain::SessionClass::PreMarket),
            ("2026-07-13T13:30:00Z", core_domain::SessionClass::Regular),
            (
                "2026-07-13T20:00:00Z",
                core_domain::SessionClass::AfterHours,
            ),
        ] {
            let facts =
                LifecycleClockFacts::from_assigned(&assigned_at(utc, 3_000_000_000), &calendar)
                    .unwrap();
            assert_eq!(facts.session_class, expected, "{utc}");
        }

        let before_regular = LifecycleClockFacts::from_assigned(
            &assigned_at("2026-07-13T13:29:59Z", 4_000_000_000),
            &calendar,
        )
        .unwrap();
        assert_eq!(before_regular.remaining_to_boundary_ms, 1_000);
    }

    #[test]
    fn lifecycle_clock_facts_fail_closed_on_zero_or_overflowing_assigned_time() {
        let calendar = fixed_calendar();
        let zero = AssignedMeta {
            ingest_seq: IngestSeq(1),
            receive_wall_time_utc_ns: 0,
            receive_monotonic_ns: 0,
        };
        let wall_overflow = AssignedMeta {
            ingest_seq: IngestSeq(1),
            receive_wall_time_utc_ns: i128::MAX,
            receive_monotonic_ns: 1,
        };
        let mono_overflow = AssignedMeta {
            ingest_seq: IngestSeq(1),
            receive_wall_time_utc_ns: assigned_at("2026-07-13T13:30:00Z", 1)
                .receive_wall_time_utc_ns,
            receive_monotonic_ns: u128::MAX,
        };

        assert!(LifecycleClockFacts::from_assigned(&zero, &calendar).is_err());
        assert!(LifecycleClockFacts::from_assigned(&wall_overflow, &calendar).is_err());
        assert!(LifecycleClockFacts::from_assigned(&mono_overflow, &calendar).is_err());
    }
}
