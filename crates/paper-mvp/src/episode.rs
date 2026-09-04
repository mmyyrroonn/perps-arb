use crate::{
    Candidate, CanonicalPair, Capacity, CapacityQuote, Direction, EvaluationBatchId, MarketSession,
    MonotonicNs, ScopeKey, Ticker, Venue,
};
use rust_decimal::Decimal;
use sha2::{Digest, Sha256};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

const MAX_DURATION_STEP_NS: u64 = 2_000_000_000;

#[derive(Clone, Debug)]
pub struct EpisodeObservation {
    pub scope: ScopeKey,
    pub session: MarketSession,
    pub candidate: Candidate,
    pub reference_basis_bps: Decimal,
    pub signed_mid_basis_bps: Option<Decimal>,
    pub account_available: bool,
    pub mutex_available: bool,
    pub survived_execution_latency: Option<bool>,
}

#[derive(Clone, Debug)]
pub struct EpisodeBatch {
    pub batch_id: EvaluationBatchId,
    pub observations: Vec<EpisodeObservation>,
    pub run_stopping: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct EpisodeKey {
    pub run_id: String,
    pub session: MarketSession,
    pub ticker: Ticker,
    pub pair: CanonicalPair,
    pub direction: Direction,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReasonCode {
    PairDirectionConflict,
    MutexConflict,
    InsufficientCapital,
    CandidateIneligible,
    NonPositiveEdge,
    RunStopping,
    AttemptAlreadyConsumed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EpisodeTransitionKind {
    Created,
    Updated,
    Ended,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EpisodeTransition {
    pub episode_id: String,
    pub kind: EpisodeTransitionKind,
    pub at: MonotonicNs,
    pub reason: Option<ReasonCode>,
}

#[derive(Clone, Debug)]
pub struct OpportunityEpisode {
    pub id: String,
    pub key: EpisodeKey,
    pub first_seen_at: MonotonicNs,
    pub last_seen_at: MonotonicNs,
    pub reference_basis_at_start_bps: Decimal,
    pub start_edge_bps: Decimal,
    pub max_edge_bps: Decimal,
    pub end_edge_bps: Option<Decimal>,
    pub profitable_duration_ms: u64,
    pub executable_duration_ms: u64,
    pub time_to_half_reversion_ms: Option<u64>,
    pub time_to_reference_ms: Option<u64>,
    pub survived_execution_latency: Option<bool>,
    pub censored_reason: Option<ReasonCode>,
    pub attempt_consumed: bool,
    pub produced_trade: bool,
    pub not_traded_reason: Option<ReasonCode>,
    pub start_capacity: BTreeMap<Capacity, CapacityQuote>,
    pub max_capacity: BTreeMap<Capacity, CapacityQuote>,
    pub end_capacity: Option<BTreeMap<Capacity, CapacityQuote>>,
    previous_signed_basis_bps: Option<Decimal>,
    last_executable: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EntryCandidate {
    pub episode_id: String,
    pub scope: ScopeKey,
    pub session: MarketSession,
    pub direction: Direction,
    pub candidate_net_bps: Decimal,
    pub quantity: Decimal,
    pub venues: (Venue, Venue),
}

#[derive(Clone, Debug, Default)]
pub struct ArbitrationResult {
    pub transitions: Vec<EpisodeTransition>,
    pub entry_attempts: Vec<EntryCandidate>,
    pub rejections: BTreeMap<String, ReasonCode>,
    direction_rejections: BTreeMap<Direction, ReasonCode>,
}

impl ArbitrationResult {
    pub fn episodes_created(&self) -> usize {
        self.transitions
            .iter()
            .filter(|transition| transition.kind == EpisodeTransitionKind::Created)
            .count()
    }

    pub fn not_traded_reason(&self, direction: Direction) -> Option<ReasonCode> {
        self.direction_rejections.get(&direction).copied()
    }
}

#[derive(Clone)]
struct ProposedEntry {
    entry: EntryCandidate,
    account_available: bool,
    mutex_available: bool,
}

pub struct OpportunityEpisodeEngine {
    run_id: String,
    active: BTreeMap<EpisodeKey, OpportunityEpisode>,
    completed: Vec<OpportunityEpisode>,
    armed: BTreeMap<EpisodeKey, bool>,
}

impl OpportunityEpisodeEngine {
    pub fn new(run_id: impl Into<String>) -> Self {
        Self {
            run_id: run_id.into(),
            active: BTreeMap::new(),
            completed: Vec::new(),
            armed: BTreeMap::new(),
        }
    }

    pub fn active_episodes(&self) -> impl Iterator<Item = &OpportunityEpisode> {
        self.active.values()
    }

    pub fn completed_episodes(&self) -> impl Iterator<Item = &OpportunityEpisode> {
        self.completed.iter()
    }

    pub fn evaluate_batch(&mut self, batch: EpisodeBatch) -> ArbitrationResult {
        let at = batch.batch_id.economic_time;
        let mut result = ArbitrationResult::default();
        let mut proposals = Vec::new();

        for observation in batch.observations {
            let key = EpisodeKey {
                run_id: self.run_id.clone(),
                session: observation.session,
                ticker: observation.scope.ticker,
                pair: observation.scope.pair,
                direction: observation.candidate.direction,
            };
            let edge = edge_10k(&observation.candidate);
            let eligible = observation.candidate.market_eligible_10k
                && edge.is_some_and(|value| value > Decimal::ZERO)
                && !batch.run_stopping;

            if self.active.contains_key(&key) {
                if eligible {
                    let episode = self.active.get_mut(&key).expect("checked above");
                    update_episode(episode, &observation, at, edge.expect("eligible edge"));
                    result.transitions.push(EpisodeTransition {
                        episode_id: episode.id.clone(),
                        kind: EpisodeTransitionKind::Updated,
                        at,
                        reason: None,
                    });
                } else {
                    let mut episode = self.active.remove(&key).expect("checked above");
                    let reason = if batch.run_stopping {
                        ReasonCode::RunStopping
                    } else if edge.is_some_and(|value| value <= Decimal::ZERO) {
                        ReasonCode::NonPositiveEdge
                    } else {
                        ReasonCode::CandidateIneligible
                    };
                    end_episode(&mut episode, &observation, at, edge, reason);
                    result.transitions.push(EpisodeTransition {
                        episode_id: episode.id.clone(),
                        kind: EpisodeTransitionKind::Ended,
                        at,
                        reason: Some(reason),
                    });
                    self.completed.push(episode);
                    self.armed.insert(key, true);
                }
                continue;
            }

            if !eligible {
                self.armed.insert(key, true);
                continue;
            }
            if !self.armed.get(&key).copied().unwrap_or(true) {
                continue;
            }
            let edge = edge.expect("eligible edge");
            let id = episode_id(&key, &batch.batch_id);
            let quantity = observation.candidate.buckets[&Capacity::Usd10k].quantity;
            let episode = OpportunityEpisode {
                id: id.clone(),
                key: key.clone(),
                first_seen_at: at,
                last_seen_at: at,
                reference_basis_at_start_bps: observation.reference_basis_bps,
                start_edge_bps: edge,
                max_edge_bps: edge,
                end_edge_bps: None,
                profitable_duration_ms: 0,
                executable_duration_ms: 0,
                time_to_half_reversion_ms: None,
                time_to_reference_ms: reference_hit(
                    observation.signed_mid_basis_bps,
                    observation.reference_basis_bps,
                )
                .then_some(0),
                survived_execution_latency: observation.survived_execution_latency,
                censored_reason: None,
                attempt_consumed: true,
                produced_trade: false,
                not_traded_reason: None,
                start_capacity: observation.candidate.buckets.clone(),
                max_capacity: observation.candidate.buckets.clone(),
                end_capacity: None,
                previous_signed_basis_bps: observation.signed_mid_basis_bps,
                last_executable: observation.account_available && observation.mutex_available,
            };
            proposals.push(ProposedEntry {
                entry: EntryCandidate {
                    episode_id: id.clone(),
                    scope: observation.scope,
                    session: observation.session,
                    direction: observation.candidate.direction,
                    candidate_net_bps: edge,
                    quantity,
                    venues: observation.scope.pair.venues(),
                },
                account_available: observation.account_available,
                mutex_available: observation.mutex_available,
            });
            result.transitions.push(EpisodeTransition {
                episode_id: id,
                kind: EpisodeTransitionKind::Created,
                at,
                reason: None,
            });
            self.active.insert(key.clone(), episode);
            self.armed.insert(key, false);
        }

        self.arbitrate(proposals, &mut result);
        result
    }

    fn arbitrate(&mut self, proposals: Vec<ProposedEntry>, result: &mut ArbitrationResult) {
        let mut best_by_scope: BTreeMap<ScopeKey, ProposedEntry> = BTreeMap::new();
        for proposal in proposals {
            match best_by_scope.get(&proposal.entry.scope) {
                Some(current) if proposal_order(&proposal, current) != Ordering::Less => {
                    self.reject(&proposal.entry, ReasonCode::PairDirectionConflict, result);
                }
                Some(_) => {
                    let displaced = best_by_scope
                        .insert(proposal.entry.scope, proposal)
                        .expect("existing value");
                    self.reject(&displaced.entry, ReasonCode::PairDirectionConflict, result);
                }
                None => {
                    best_by_scope.insert(proposal.entry.scope, proposal);
                }
            }
        }
        let mut winners: Vec<_> = best_by_scope.into_values().collect();
        winners.sort_by(proposal_order);
        let mut occupied = BTreeSet::new();
        for proposal in winners {
            let reason = if !proposal.account_available {
                Some(ReasonCode::InsufficientCapital)
            } else if !proposal.mutex_available
                || occupied.contains(&(proposal.entry.scope.ticker, proposal.entry.venues.0))
                || occupied.contains(&(proposal.entry.scope.ticker, proposal.entry.venues.1))
            {
                Some(ReasonCode::MutexConflict)
            } else {
                None
            };
            if let Some(reason) = reason {
                self.reject(&proposal.entry, reason, result);
                continue;
            }
            occupied.insert((proposal.entry.scope.ticker, proposal.entry.venues.0));
            occupied.insert((proposal.entry.scope.ticker, proposal.entry.venues.1));
            if let Some(episode) = self
                .active
                .values_mut()
                .find(|episode| episode.id == proposal.entry.episode_id)
            {
                episode.produced_trade = true;
            }
            result.entry_attempts.push(proposal.entry);
        }
    }

    fn reject(
        &mut self,
        entry: &EntryCandidate,
        reason: ReasonCode,
        result: &mut ArbitrationResult,
    ) {
        if let Some(episode) = self
            .active
            .values_mut()
            .find(|episode| episode.id == entry.episode_id)
        {
            episode.not_traded_reason = Some(reason);
        }
        result.rejections.insert(entry.episode_id.clone(), reason);
        result.direction_rejections.insert(entry.direction, reason);
    }
}

fn update_episode(
    episode: &mut OpportunityEpisode,
    observation: &EpisodeObservation,
    at: MonotonicNs,
    edge: Decimal,
) {
    let elapsed_ns =
        at.0.saturating_sub(episode.last_seen_at.0)
            .min(MAX_DURATION_STEP_NS);
    let elapsed_ms = elapsed_ns / 1_000_000;
    episode.profitable_duration_ms = episode.profitable_duration_ms.saturating_add(elapsed_ms);
    if episode.last_executable {
        episode.executable_duration_ms = episode.executable_duration_ms.saturating_add(elapsed_ms);
    }
    if edge > episode.max_edge_bps {
        episode.max_edge_bps = edge;
        episode.max_capacity = observation.candidate.buckets.clone();
    }
    if episode.time_to_half_reversion_ms.is_none() && edge <= episode.start_edge_bps / Decimal::TWO
    {
        episode.time_to_half_reversion_ms =
            Some(at.0.saturating_sub(episode.first_seen_at.0) / 1_000_000);
    }
    if episode.time_to_reference_ms.is_none()
        && (reference_hit(
            observation.signed_mid_basis_bps,
            episode.reference_basis_at_start_bps,
        ) || crossed_reference(
            episode.previous_signed_basis_bps,
            observation.signed_mid_basis_bps,
            episode.reference_basis_at_start_bps,
        ))
    {
        episode.time_to_reference_ms =
            Some(at.0.saturating_sub(episode.first_seen_at.0) / 1_000_000);
    }
    if episode.survived_execution_latency.is_none() {
        episode.survived_execution_latency = observation.survived_execution_latency;
    }
    episode.previous_signed_basis_bps = observation.signed_mid_basis_bps;
    episode.last_executable = observation.account_available && observation.mutex_available;
    episode.last_seen_at = at;
}

fn end_episode(
    episode: &mut OpportunityEpisode,
    observation: &EpisodeObservation,
    at: MonotonicNs,
    edge: Option<Decimal>,
    reason: ReasonCode,
) {
    episode.end_edge_bps = edge;
    episode.end_capacity = Some(observation.candidate.buckets.clone());
    episode.last_seen_at = at;
    if episode.time_to_half_reversion_ms.is_none() || episode.time_to_reference_ms.is_none() {
        episode.censored_reason = Some(reason);
    }
}

fn edge_10k(candidate: &Candidate) -> Option<Decimal> {
    candidate
        .buckets
        .get(&Capacity::Usd10k)
        .and_then(|bucket| bucket.candidate_net_bps)
}

fn reference_hit(basis: Option<Decimal>, reference: Decimal) -> bool {
    basis.is_some_and(|basis| (basis - reference).abs() <= crate::REFERENCE_EXIT_TOLERANCE_BPS)
}

fn crossed_reference(
    previous: Option<Decimal>,
    current: Option<Decimal>,
    reference: Decimal,
) -> bool {
    previous.zip(current).is_some_and(|(previous, current)| {
        (previous < reference && current > reference)
            || (previous > reference && current < reference)
            || current == reference
    })
}

fn proposal_order(left: &ProposedEntry, right: &ProposedEntry) -> Ordering {
    right
        .entry
        .candidate_net_bps
        .cmp(&left.entry.candidate_net_bps)
        .then_with(|| left.entry.scope.ticker.cmp(&right.entry.scope.ticker))
        .then_with(|| left.entry.scope.pair.cmp(&right.entry.scope.pair))
        .then_with(|| left.entry.direction.cmp(&right.entry.direction))
        .then_with(|| left.entry.episode_id.cmp(&right.entry.episode_id))
}

fn episode_id(key: &EpisodeKey, batch_id: &EvaluationBatchId) -> String {
    let source = format!(
        "{}|{:?}|{:?}|{:?}|{:?}|{}|{:?}",
        key.run_id,
        key.session,
        key.ticker,
        key.pair,
        key.direction,
        batch_id.economic_time.0,
        batch_id.origins
    );
    format!("ep-{}", hex::encode(Sha256::digest(source.as_bytes())))
}
