use crate::{
    all_core_scopes, BookKey, FxPair, MonotonicNs, ScopeKey, StablecoinUsdMode, Ticker, Venue,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

const FEED_FRESH_NS: u64 = 2_000_000_000;
const SCOPE_FRESH_NS: u64 = 1_500_000_000;
const FX_FRESH_NS: u64 = 5_000_000_000;
const HEARTBEAT_FRESH_NS: u64 = 2_000_000_000;

#[derive(Clone, Debug)]
pub struct QualifiedReadyGate {
    target: Duration,
    elapsed: Duration,
    last_at: Option<MonotonicNs>,
    last_qualified: bool,
}

impl QualifiedReadyGate {
    pub fn new(target: Duration) -> Self {
        Self {
            target,
            elapsed: Duration::ZERO,
            last_at: None,
            last_qualified: false,
        }
    }

    pub fn observe(&mut self, at: MonotonicNs, qualified: bool) {
        if let Some(last_at) = self.last_at {
            if at < last_at {
                self.last_qualified = false;
                return;
            }
            if self.last_qualified && at >= last_at && !self.complete() {
                let interval = Duration::from_nanos(at.0.saturating_sub(last_at.0));
                self.elapsed = self.elapsed.saturating_add(interval).min(self.target);
            }
        }
        self.last_at = Some(at);
        self.last_qualified = qualified;
    }

    pub fn elapsed(&self) -> Duration {
        self.elapsed
    }

    pub fn complete(&self) -> bool {
        self.elapsed >= self.target
    }

    pub fn remaining(&self) -> Duration {
        self.target.saturating_sub(self.elapsed)
    }

    pub fn invalidate_current_interval(&mut self) {
        self.last_qualified = false;
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClockAcceptanceEvidence {
    pub healthy: bool,
    pub source_count: usize,
    pub local_minus_utc_ns: Option<i128>,
    pub uncertainty_ns: Option<u64>,
    pub last_refresh_age_ms: u64,
    pub refresh_failures: u64,
    pub discontinuity_count: u64,
}

impl ClockAcceptanceEvidence {
    fn qualified(&self) -> bool {
        self.healthy
            && self.source_count >= 2
            && self.local_minus_utc_ns.is_some()
            && self.uncertainty_ns.is_some()
            && self.discontinuity_count == 0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReadinessReason {
    MissingBook,
    BookNoSnapshot,
    BookGap,
    BookRebuilding,
    MissingSourceTime,
    ClockUnhealthy,
    SourceTimeRejected,
    SourceStale,
    EmptyBook,
    TrustUnusable,
    WsPrimaryLaneUnhealthy,
    WsShadowLaneUnhealthy,
    WsPrimaryGenerationMismatch,
    WsShadowGenerationMismatch,
    FxUnpriced,
    FxStale,
    FxWsTransportUnhealthy,
    FxWsInboundActivityTimedOut,
    FxWsBboMissingForGeneration,
    FxWsGenerationMismatch,
    PairSkew,
    ReferenceNotReady,
    Unspecified,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FeedReadinessDiagnostic {
    pub key: BookKey,
    pub reason: ReadinessReason,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FxReadinessDiagnostic {
    pub pair: FxPair,
    pub reason: ReadinessReason,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FxGatingRole {
    Blocking,
    DiagnosticOnly,
}

impl FxGatingRole {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Blocking => "blocking",
            Self::DiagnosticOnly => "diagnostic_only",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScopeReadinessDiagnostic {
    pub scope: ScopeKey,
    pub reason: ReadinessReason,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AcceptanceReport {
    pub stablecoin_usd_mode: StablecoinUsdMode,
    pub fx_gating_role: FxGatingRole,
    pub ready_feed_count: usize,
    pub expected_feed_count: usize,
    pub ready_scope_count: usize,
    pub expected_scope_count: usize,
    pub ready_fx_count: usize,
    pub feed_blocking_reasons: Vec<FeedReadinessDiagnostic>,
    pub fx_blocking_reasons: Vec<FxReadinessDiagnostic>,
    pub diagnostic_only_fx: Vec<FxReadinessDiagnostic>,
    pub scope_blocking_reasons: Vec<ScopeReadinessDiagnostic>,
    pub expected_fx_count: usize,
    pub reference_heartbeat: bool,
    pub opportunity_heartbeat: bool,
    pub ledger_healthy: bool,
    pub interruptions: usize,
    pub time_regressions: usize,
    pub database_bytes: u64,
    pub wal_bytes: u64,
    pub database_rows: u64,
    pub entry_decision_count: u64,
    pub entry_decision_leg_count: u64,
    pub entry_evidence_integrity_ok: bool,
    pub qualified_ready: bool,
    pub qualified_ready_elapsed_ms: u64,
    pub qualified_ready_complete: bool,
    pub no_synthetic_facts: bool,
    pub no_real_execution: bool,
    pub synthetic_fact_count: u64,
    pub real_execution_attempt_count: u64,
    pub funding_calendar_healthy: bool,
    pub funding_unavailable_count: u64,
    pub queue_overflow_count: u64,
    pub l2_invariant_violation_count: u64,
    pub reconciliation_failure_count: u64,
    pub first_all_ready_ms: Option<u64>,
    pub qualified_target_reached_ms: Option<u64>,
    pub maximum_feed_outage_ms: u64,
    pub maximum_fx_outage_ms: u64,
    pub coverage_elapsed_ms: u64,
    pub minimum_feed_coverage_bps: u64,
    pub minimum_scope_coverage_bps: u64,
    pub minimum_fx_coverage_bps: u64,
    pub reference_heartbeat_coverage_bps: u64,
    pub opportunity_heartbeat_coverage_bps: u64,
    pub clock_healthy: bool,
    pub clock_source_count: usize,
    pub clock_local_minus_utc_ns: Option<i128>,
    pub clock_uncertainty_ns: Option<u64>,
    pub clock_last_refresh_age_ms: u64,
    pub clock_refresh_failures: u64,
    pub clock_discontinuity_count: u64,
}

#[derive(Clone, Debug)]
pub struct AcceptanceState {
    stablecoin_usd_mode: StablecoinUsdMode,
    expected_feeds: BTreeSet<BookKey>,
    expected_scopes: BTreeSet<ScopeKey>,
    expected_fx: BTreeSet<FxPair>,
    ready_feeds: BTreeMap<BookKey, MonotonicNs>,
    ready_scopes: BTreeMap<ScopeKey, MonotonicNs>,
    ready_fx: BTreeMap<FxPair, MonotonicNs>,
    feed_blocking_reasons: BTreeMap<BookKey, ReadinessReason>,
    fx_blocking_reasons: BTreeMap<FxPair, ReadinessReason>,
    scope_blocking_reasons: BTreeMap<ScopeKey, ReadinessReason>,
    reference_heartbeat: Option<MonotonicNs>,
    opportunity_heartbeat: Option<MonotonicNs>,
    ledger_healthy: bool,
    funding_calendar_healthy: bool,
    interruptions: Vec<String>,
    active_interruption: bool,
    database_bytes: u64,
    wal_bytes: u64,
    database_rows: u64,
    entry_decision_count: u64,
    entry_decision_leg_count: u64,
    entry_evidence_integrity_ok: bool,
    gate: QualifiedReadyGate,
    last_observed_at: Option<MonotonicNs>,
    time_regressions: usize,
    synthetic_fact_count: u64,
    real_execution_attempt_count: u64,
    funding_unavailable_count: u64,
    queue_overflow_count: u64,
    l2_invariant_violation_count: u64,
    reconciliation_failure_count: u64,
    coverage_elapsed_ns: u64,
    first_all_ready_at: Option<MonotonicNs>,
    qualified_target_reached_at: Option<MonotonicNs>,
    feed_outage_started_at: BTreeMap<BookKey, MonotonicNs>,
    fx_outage_started_at: BTreeMap<FxPair, MonotonicNs>,
    maximum_feed_outage_ns: u64,
    maximum_fx_outage_ns: u64,
    feed_ready_ns: BTreeMap<BookKey, u64>,
    scope_ready_ns: BTreeMap<ScopeKey, u64>,
    fx_ready_ns: BTreeMap<FxPair, u64>,
    reference_heartbeat_ready_ns: u64,
    opportunity_heartbeat_ready_ns: u64,
    clock: Option<ClockAcceptanceEvidence>,
}

impl AcceptanceState {
    pub fn one_hour() -> Self {
        Self::with_target(Duration::from_secs(3_600))
    }

    pub fn with_target(target: Duration) -> Self {
        Self::with_target_and_mode(target, StablecoinUsdMode::PublicFx)
    }

    pub fn with_target_and_mode(target: Duration, stablecoin_usd_mode: StablecoinUsdMode) -> Self {
        let expected_feeds: BTreeSet<_> = Venue::ALL
            .into_iter()
            .flat_map(|venue| {
                Ticker::ALL
                    .into_iter()
                    .map(move |ticker| BookKey::new(venue, ticker))
            })
            .collect();
        let expected_scopes: BTreeSet<_> = all_core_scopes().into_iter().collect();
        let expected_fx: BTreeSet<_> = [FxPair::UsdtUsd, FxPair::UsdcUsd].into_iter().collect();
        let feed_ready_ns = expected_feeds.iter().map(|key| (*key, 0)).collect();
        let scope_ready_ns = expected_scopes.iter().map(|key| (*key, 0)).collect();
        let fx_ready_ns = expected_fx.iter().map(|key| (*key, 0)).collect();

        Self {
            stablecoin_usd_mode,
            expected_feeds,
            expected_scopes,
            expected_fx,
            ready_feeds: BTreeMap::new(),
            ready_scopes: BTreeMap::new(),
            feed_blocking_reasons: BTreeMap::new(),
            fx_blocking_reasons: BTreeMap::new(),
            scope_blocking_reasons: BTreeMap::new(),
            ready_fx: BTreeMap::new(),
            reference_heartbeat: None,
            opportunity_heartbeat: None,
            ledger_healthy: false,
            funding_calendar_healthy: false,
            interruptions: Vec::new(),
            active_interruption: false,
            database_bytes: 0,
            wal_bytes: 0,
            database_rows: 0,
            entry_decision_count: 0,
            entry_decision_leg_count: 0,
            entry_evidence_integrity_ok: true,
            last_observed_at: None,
            time_regressions: 0,
            synthetic_fact_count: 0,
            real_execution_attempt_count: 0,
            funding_unavailable_count: 0,
            queue_overflow_count: 0,
            l2_invariant_violation_count: 0,
            reconciliation_failure_count: 0,
            coverage_elapsed_ns: 0,
            first_all_ready_at: None,
            qualified_target_reached_at: None,
            feed_outage_started_at: BTreeMap::new(),
            fx_outage_started_at: BTreeMap::new(),
            maximum_feed_outage_ns: 0,
            maximum_fx_outage_ns: 0,
            feed_ready_ns,
            scope_ready_ns,
            fx_ready_ns,
            reference_heartbeat_ready_ns: 0,
            opportunity_heartbeat_ready_ns: 0,
            clock: None,

            gate: QualifiedReadyGate::new(target),
        }
    }

    pub fn mark_feed_ready(&mut self, key: BookKey) {
        self.mark_feed_ready_at(key, self.time_hint());
    }
    pub fn mark_feed_ready_at(&mut self, key: BookKey, at: MonotonicNs) {
        if self.expected_feeds.contains(&key) {
            self.ready_feeds.insert(key, at);
            self.feed_blocking_reasons.remove(&key);
        }
    }
    pub fn mark_feed_unready(&mut self, key: BookKey, reason: impl Into<String>) {
        if self.ready_feeds.remove(&key).is_some() {
            self.record_interruption(reason);
        }
        self.feed_blocking_reasons
            .insert(key, ReadinessReason::Unspecified);
    }
    pub fn mark_feed_unready_with_reason(&mut self, key: BookKey, reason: ReadinessReason) {
        if self.ready_feeds.remove(&key).is_some() {
            self.record_interruption(format!("feed_unready:{reason:?}"));
        }
        self.feed_blocking_reasons.insert(key, reason);
    }

    pub fn mark_scope_ready(&mut self, scope: ScopeKey) {
        self.mark_scope_ready_at(scope, self.time_hint());
    }
    pub fn mark_scope_ready_at(&mut self, scope: ScopeKey, at: MonotonicNs) {
        if self.expected_scopes.contains(&scope) {
            self.ready_scopes.insert(scope, at);
            self.scope_blocking_reasons.remove(&scope);
        }
    }
    pub fn mark_scope_unready(&mut self, scope: ScopeKey) {
        self.ready_scopes.remove(&scope);
        self.gate.invalidate_current_interval();
        self.scope_blocking_reasons
            .insert(scope, ReadinessReason::Unspecified);
    }
    pub fn mark_scope_unready_with_reason(&mut self, scope: ScopeKey, reason: ReadinessReason) {
        self.ready_scopes.remove(&scope);
        self.scope_blocking_reasons.insert(scope, reason);
        self.gate.invalidate_current_interval();
    }

    pub fn mark_fx_ready(&mut self, pair: FxPair) {
        self.mark_fx_ready_at(pair, self.time_hint());
    }
    pub fn mark_fx_ready_at(&mut self, pair: FxPair, at: MonotonicNs) {
        if self.expected_fx.contains(&pair) {
            self.ready_fx.insert(pair, at);
            self.fx_blocking_reasons.remove(&pair);
        }
    }
    pub fn mark_fx_unready(&mut self, pair: FxPair, reason: impl Into<String>) {
        if self.ready_fx.remove(&pair).is_some()
            && self.stablecoin_usd_mode == StablecoinUsdMode::PublicFx
        {
            self.record_interruption(reason);
        }
        self.fx_blocking_reasons
            .insert(pair, ReadinessReason::Unspecified);
    }
    pub fn mark_fx_unready_with_reason(&mut self, pair: FxPair, reason: ReadinessReason) {
        if self.ready_fx.remove(&pair).is_some()
            && self.stablecoin_usd_mode == StablecoinUsdMode::PublicFx
        {
            self.record_interruption(format!("fx_unready:{reason:?}"));
        }
        self.fx_blocking_reasons.insert(pair, reason);
    }

    fn time_hint(&self) -> MonotonicNs {
        self.last_observed_at
            .into_iter()
            .chain(self.reference_heartbeat)
            .chain(self.opportunity_heartbeat)
            .max()
            .unwrap_or(MonotonicNs::ZERO)
    }

    pub fn mark_reference_heartbeat(&mut self, at: MonotonicNs) {
        self.reference_heartbeat = Some(at);
    }

    pub fn mark_opportunity_heartbeat(&mut self, at: MonotonicNs) {
        self.opportunity_heartbeat = Some(at);
    }

    pub fn set_ledger_healthy(&mut self, healthy: bool) {
        self.ledger_healthy = healthy;
        if !healthy {
            self.gate.invalidate_current_interval();
        }
    }
    pub fn set_clock_evidence(&mut self, evidence: ClockAcceptanceEvidence) {
        if !evidence.qualified() {
            self.ready_feeds.clear();
            self.ready_scopes.clear();
            self.ready_fx.clear();
            self.reference_heartbeat = None;
            self.opportunity_heartbeat = None;
            self.gate.invalidate_current_interval();
        }
        self.clock = Some(evidence);
    }

    pub fn set_funding_calendar_healthy(&mut self, healthy: bool) {
        self.funding_calendar_healthy = healthy;
        if !healthy {
            self.gate.invalidate_current_interval();
        }
    }

    pub fn record_synthetic_fact(&mut self) {
        self.synthetic_fact_count = self.synthetic_fact_count.saturating_add(1);
        self.gate.invalidate_current_interval();
    }

    pub fn record_real_execution_attempt(&mut self) {
        self.real_execution_attempt_count = self.real_execution_attempt_count.saturating_add(1);
        self.gate.invalidate_current_interval();
    }

    pub fn record_interruption(&mut self, reason: impl Into<String>) {
        self.interruptions.push(reason.into());
        self.active_interruption = true;
        self.gate.invalidate_current_interval();
    }

    pub fn record_funding_unavailable(&mut self) {
        self.funding_unavailable_count = self.funding_unavailable_count.saturating_add(1);
        self.gate.invalidate_current_interval();
    }

    pub fn record_queue_overflow(&mut self) {
        self.queue_overflow_count = self.queue_overflow_count.saturating_add(1);
        self.gate.invalidate_current_interval();
    }

    pub fn record_l2_invariant_violation(&mut self) {
        self.l2_invariant_violation_count = self.l2_invariant_violation_count.saturating_add(1);
        self.gate.invalidate_current_interval();
    }

    pub fn record_reconciliation_failure(&mut self) {
        self.reconciliation_failure_count = self.reconciliation_failure_count.saturating_add(1);
        self.gate.invalidate_current_interval();
    }

    pub fn clear_interruptions(&mut self) {
        self.interruptions.clear();
        self.active_interruption = false;
    }

    pub fn clear_active_interruption(&mut self) {
        self.active_interruption = false;
    }

    pub fn set_database_metrics(&mut self, database_bytes: u64, wal_bytes: u64, rows: u64) {
        self.database_bytes = database_bytes;
        self.wal_bytes = wal_bytes;
        self.database_rows = rows;
    }

    pub fn set_entry_evidence_metrics(&mut self, decisions: u64, legs: u64, integrity_ok: bool) {
        self.entry_decision_count = decisions;
        self.entry_decision_leg_count = legs;
        self.entry_evidence_integrity_ok = integrity_ok;
    }

    pub fn qualified_ready(&self) -> bool {
        self.qualified_at(self.time_hint())
    }

    fn qualified_at(&self, at: MonotonicNs) -> bool {
        self.expected_feeds.iter().all(|key| {
            self.ready_feeds
                .get(key)
                .is_some_and(|seen| fresh(*seen, at, FEED_FRESH_NS))
        }) && self.expected_scopes.iter().all(|scope| {
            self.ready_scopes
                .get(scope)
                .is_some_and(|seen| fresh(*seen, at, SCOPE_FRESH_NS))
        }) && (self.stablecoin_usd_mode == StablecoinUsdMode::Parity
            || self.expected_fx.iter().all(|pair| {
                self.ready_fx
                    .get(pair)
                    .is_some_and(|seen| fresh(*seen, at, FX_FRESH_NS))
            }))
            && self
                .reference_heartbeat
                .is_some_and(|seen| fresh(seen, at, HEARTBEAT_FRESH_NS))
            && self
                .opportunity_heartbeat
                .is_some_and(|seen| fresh(seen, at, HEARTBEAT_FRESH_NS))
            && self.ledger_healthy
            && self.funding_calendar_healthy
            && self
                .clock
                .as_ref()
                .is_some_and(ClockAcceptanceEvidence::qualified)
            && !self.active_interruption
            && self.synthetic_fact_count == 0
            && self.real_execution_attempt_count == 0
            && self.funding_unavailable_count == 0
            && self.queue_overflow_count == 0
            && self.l2_invariant_violation_count == 0
            && self.reconciliation_failure_count == 0
            && self.entry_evidence_integrity_ok
    }

    pub fn observe(&mut self, at: MonotonicNs) {
        if self.last_observed_at.is_some_and(|previous| at < previous) {
            self.time_regressions = self.time_regressions.saturating_add(1);
            self.gate.invalidate_current_interval();
            return;
        }
        let qualified = self.qualified_at(at);
        if self.first_all_ready_at.is_none() && qualified {
            self.first_all_ready_at = Some(at);
        }
        let was_complete = self.gate.complete();
        let remaining_before = self.gate.remaining();
        if !qualified {
            self.gate.invalidate_current_interval();
        }
        self.gate.observe(at, qualified);
        if !was_complete && self.gate.complete() {
            let previous = self.last_observed_at.unwrap_or(at);
            let remaining_ns = u64::try_from(remaining_before.as_nanos()).unwrap_or(u64::MAX);
            self.qualified_target_reached_at = Some(MonotonicNs(
                previous.0.saturating_add(remaining_ns).min(at.0),
            ));
        }

        if let (Some(previous), Some(first_ready)) =
            (self.last_observed_at, self.first_all_ready_at)
        {
            let interval_start = MonotonicNs(previous.0.max(first_ready.0));
            let interval_end = MonotonicNs(
                self.qualified_target_reached_at
                    .map_or(at.0, |target| target.0.min(at.0)),
            );
            let elapsed = interval_end.0.saturating_sub(interval_start.0);
            if elapsed == 0 {
                self.last_observed_at = Some(at);
                return;
            }
            self.coverage_elapsed_ns = self.coverage_elapsed_ns.saturating_add(elapsed);
            for key in &self.expected_feeds {
                let ready = self
                    .ready_feeds
                    .get(key)
                    .is_some_and(|seen| fresh(*seen, at, FEED_FRESH_NS));
                if ready {
                    *self.feed_ready_ns.entry(*key).or_default() = self
                        .feed_ready_ns
                        .get(key)
                        .copied()
                        .unwrap_or_default()
                        .saturating_add(elapsed);
                    if let Some(started) = self.feed_outage_started_at.remove(key) {
                        self.maximum_feed_outage_ns = self
                            .maximum_feed_outage_ns
                            .max(interval_end.0.saturating_sub(started.0));
                    }
                } else {
                    self.feed_outage_started_at
                        .entry(*key)
                        .or_insert(interval_start);
                }
            }
            for scope in &self.expected_scopes {
                if self
                    .ready_scopes
                    .get(scope)
                    .is_some_and(|seen| fresh(*seen, at, SCOPE_FRESH_NS))
                {
                    *self.scope_ready_ns.entry(*scope).or_default() = self
                        .scope_ready_ns
                        .get(scope)
                        .copied()
                        .unwrap_or_default()
                        .saturating_add(elapsed);
                }
            }
            for pair in &self.expected_fx {
                let ready = self
                    .ready_fx
                    .get(pair)
                    .is_some_and(|seen| fresh(*seen, at, FX_FRESH_NS));
                if ready {
                    *self.fx_ready_ns.entry(*pair).or_default() = self
                        .fx_ready_ns
                        .get(pair)
                        .copied()
                        .unwrap_or_default()
                        .saturating_add(elapsed);
                    if let Some(started) = self.fx_outage_started_at.remove(pair) {
                        self.maximum_fx_outage_ns = self
                            .maximum_fx_outage_ns
                            .max(interval_end.0.saturating_sub(started.0));
                    }
                } else {
                    self.fx_outage_started_at
                        .entry(*pair)
                        .or_insert(interval_start);
                }
            }
            if self
                .reference_heartbeat
                .is_some_and(|seen| fresh(seen, at, HEARTBEAT_FRESH_NS))
            {
                self.reference_heartbeat_ready_ns =
                    self.reference_heartbeat_ready_ns.saturating_add(elapsed);
            }
            if self
                .opportunity_heartbeat
                .is_some_and(|seen| fresh(seen, at, HEARTBEAT_FRESH_NS))
            {
                self.opportunity_heartbeat_ready_ns =
                    self.opportunity_heartbeat_ready_ns.saturating_add(elapsed);
            }
        }
        self.last_observed_at = Some(at);
    }

    pub fn report(&self) -> AcceptanceReport {
        let at = self.time_hint();
        let ready_feed_count = self
            .expected_feeds
            .iter()
            .filter(|key| {
                self.ready_feeds
                    .get(key)
                    .is_some_and(|seen| fresh(*seen, at, FEED_FRESH_NS))
            })
            .count();
        let ready_scope_count = self
            .expected_scopes
            .iter()
            .filter(|scope| {
                self.ready_scopes
                    .get(scope)
                    .is_some_and(|seen| fresh(*seen, at, SCOPE_FRESH_NS))
            })
            .count();
        let ready_fx_count = self
            .expected_fx
            .iter()
            .filter(|pair| {
                self.ready_fx
                    .get(pair)
                    .is_some_and(|seen| fresh(*seen, at, FX_FRESH_NS))
            })
            .count();
        let coverage_end = self.qualified_target_reached_at.unwrap_or(at);
        let maximum_feed_outage_ns = self
            .feed_outage_started_at
            .values()
            .fold(self.maximum_feed_outage_ns, |maximum, started| {
                maximum.max(coverage_end.0.saturating_sub(started.0))
            });
        let maximum_fx_outage_ns = self
            .fx_outage_started_at
            .values()
            .fold(self.maximum_fx_outage_ns, |maximum, started| {
                maximum.max(coverage_end.0.saturating_sub(started.0))
            });
        let clock = self.clock.as_ref();
        let fx_diagnostics: Vec<_> = self
            .fx_blocking_reasons
            .iter()
            .map(|(pair, reason)| FxReadinessDiagnostic {
                pair: *pair,
                reason: *reason,
            })
            .collect();
        AcceptanceReport {
            stablecoin_usd_mode: self.stablecoin_usd_mode,
            fx_gating_role: if self.stablecoin_usd_mode == StablecoinUsdMode::Parity {
                FxGatingRole::DiagnosticOnly
            } else {
                FxGatingRole::Blocking
            },
            ready_feed_count,
            expected_feed_count: self.expected_feeds.len(),
            ready_scope_count,
            expected_scope_count: self.expected_scopes.len(),
            ready_fx_count,
            feed_blocking_reasons: self
                .feed_blocking_reasons
                .iter()
                .map(|(key, reason)| FeedReadinessDiagnostic {
                    key: *key,
                    reason: *reason,
                })
                .collect(),
            fx_blocking_reasons: if self.stablecoin_usd_mode == StablecoinUsdMode::PublicFx {
                fx_diagnostics.clone()
            } else {
                Vec::new()
            },
            diagnostic_only_fx: if self.stablecoin_usd_mode == StablecoinUsdMode::Parity {
                fx_diagnostics
            } else {
                Vec::new()
            },
            scope_blocking_reasons: self
                .scope_blocking_reasons
                .iter()
                .map(|(scope, reason)| ScopeReadinessDiagnostic {
                    scope: *scope,
                    reason: *reason,
                })
                .collect(),
            expected_fx_count: self.expected_fx.len(),
            reference_heartbeat: self
                .reference_heartbeat
                .is_some_and(|seen| fresh(seen, at, HEARTBEAT_FRESH_NS)),
            opportunity_heartbeat: self
                .opportunity_heartbeat
                .is_some_and(|seen| fresh(seen, at, HEARTBEAT_FRESH_NS)),
            ledger_healthy: self.ledger_healthy,
            interruptions: self.interruptions.len(),
            database_bytes: self.database_bytes,
            wal_bytes: self.wal_bytes,
            database_rows: self.database_rows,
            entry_decision_count: self.entry_decision_count,
            entry_decision_leg_count: self.entry_decision_leg_count,
            entry_evidence_integrity_ok: self.entry_evidence_integrity_ok,
            qualified_ready: self.qualified_ready(),
            qualified_ready_elapsed_ms: u64::try_from(self.gate.elapsed().as_millis())
                .unwrap_or(u64::MAX),
            qualified_ready_complete: self.gate.complete(),
            time_regressions: self.time_regressions,
            no_synthetic_facts: self.synthetic_fact_count == 0,
            no_real_execution: self.real_execution_attempt_count == 0,
            synthetic_fact_count: self.synthetic_fact_count,
            real_execution_attempt_count: self.real_execution_attempt_count,
            funding_calendar_healthy: self.funding_calendar_healthy,
            funding_unavailable_count: self.funding_unavailable_count,
            queue_overflow_count: self.queue_overflow_count,
            l2_invariant_violation_count: self.l2_invariant_violation_count,
            reconciliation_failure_count: self.reconciliation_failure_count,
            first_all_ready_ms: self.first_all_ready_at.map(|value| value.0 / 1_000_000),
            qualified_target_reached_ms: self
                .qualified_target_reached_at
                .map(|value| value.0 / 1_000_000),
            maximum_feed_outage_ms: maximum_feed_outage_ns / 1_000_000,
            maximum_fx_outage_ms: maximum_fx_outage_ns / 1_000_000,
            coverage_elapsed_ms: self.coverage_elapsed_ns / 1_000_000,
            minimum_feed_coverage_bps: minimum_coverage_bps(
                self.feed_ready_ns.values().copied(),
                self.coverage_elapsed_ns,
            ),
            minimum_scope_coverage_bps: minimum_coverage_bps(
                self.scope_ready_ns.values().copied(),
                self.coverage_elapsed_ns,
            ),
            minimum_fx_coverage_bps: minimum_coverage_bps(
                self.fx_ready_ns.values().copied(),
                self.coverage_elapsed_ns,
            ),
            reference_heartbeat_coverage_bps: coverage_bps(
                self.reference_heartbeat_ready_ns,
                self.coverage_elapsed_ns,
            ),
            opportunity_heartbeat_coverage_bps: coverage_bps(
                self.opportunity_heartbeat_ready_ns,
                self.coverage_elapsed_ns,
            ),
            clock_healthy: clock.is_some_and(ClockAcceptanceEvidence::qualified),
            clock_source_count: clock.map_or(0, |evidence| evidence.source_count),
            clock_local_minus_utc_ns: clock.and_then(|evidence| evidence.local_minus_utc_ns),
            clock_uncertainty_ns: clock.and_then(|evidence| evidence.uncertainty_ns),
            clock_last_refresh_age_ms: clock
                .map_or(u64::MAX, |evidence| evidence.last_refresh_age_ms),
            clock_refresh_failures: clock.map_or(0, |evidence| evidence.refresh_failures),
            clock_discontinuity_count: clock.map_or(0, |evidence| evidence.discontinuity_count),
        }
    }
}
fn coverage_bps(ready_ns: u64, total_ns: u64) -> u64 {
    if total_ns == 0 {
        return 0;
    }
    u64::try_from(
        u128::from(ready_ns)
            .saturating_mul(10_000)
            .checked_div(u128::from(total_ns))
            .unwrap_or_default(),
    )
    .unwrap_or(10_000)
    .min(10_000)
}

fn minimum_coverage_bps(values: impl Iterator<Item = u64>, total_ns: u64) -> u64 {
    values
        .map(|ready| coverage_bps(ready, total_ns))
        .min()
        .unwrap_or_default()
}

fn fresh(seen: MonotonicNs, at: MonotonicNs, max_age_ns: u64) -> bool {
    at >= seen && at.0.saturating_sub(seen.0) <= max_age_ns
}
