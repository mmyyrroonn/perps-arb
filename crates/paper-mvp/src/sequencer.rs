use crate::{
    all_core_scopes, AsOfBooks, AsOfFx, BookError, BookKey, BookState, BookUpdate, BookUpdateKind,
    BookVersion, FxPair, MonotonicNs, PendingBookPin, ScopeKey, StateVersion, TrustKey,
    VersionedState, MIN_BOOK_RETENTION,
};
use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeMap, BTreeSet, BinaryHeap};
use thiserror::Error;

/// Fixed all-run fail-closed capacity for stable non-ingress origin identities.
pub const NON_INGRESS_ORIGIN_DEDUP_CAPACITY: usize = 1_048_576;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum PhasePriority {
    CalendarCutoff = 0,
    Ingress = 1,
    SessionReferenceFundingCheckpoint = 2,
    Recovery = 3,
    Exit = 4,
    Entry = 5,
    Evaluation = 6,
}

impl PhasePriority {
    pub const fn as_u8(self) -> u8 {
        self as u8
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ActionPriority {
    CalendarCutoff,
    Ingress,
    SessionTransition,
    FundingSettlement,
    ReferenceTick,
    Checkpoint,
    Recovery,
    Exit,
    Entry,
    Evaluation,
}

impl ActionPriority {
    pub const fn as_u8(self) -> u8 {
        match self {
            Self::CalendarCutoff
            | Self::Ingress
            | Self::SessionTransition
            | Self::Recovery
            | Self::Evaluation => 0,
            Self::FundingSettlement | Self::Exit => 1,
            Self::ReferenceTick | Self::Entry => 2,
            Self::Checkpoint => 3,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum BoundaryKind {
    CalendarDay = 0,
    RunEnd = 1,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum ScheduledActionKind {
    SessionTransition = 0,
    FundingSettlement = 1,
    ReferenceTick = 2,
    Checkpoint = 3,
    Recovery = 4,
    Exit = 5,
    Entry = 6,
}

/// Stable, persisted identity of the origin which admitted an item into the sequencer.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum OriginSequencerItemKey {
    Ingress {
        global_seq: u64,
    },
    Scheduled {
        action_kind: ScheduledActionKind,
        stable_action_id: String,
        leg_id: Option<String>,
    },
    Cutoff {
        boundary_kind: BoundaryKind,
        boundary_id: String,
    },
    Evaluation {
        batch_id: EvaluationBatchId,
    },
}

/// The sole total-order key used by all business-state mutation.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SequencerItemKey {
    economic_time: MonotonicNs,
    phase: PhasePriority,
    action_priority: ActionPriority,
    class_tie_key: OriginSequencerItemKey,
}

impl SequencerItemKey {
    pub fn economic_time(&self) -> MonotonicNs {
        self.economic_time
    }

    pub fn phase(&self) -> PhasePriority {
        self.phase
    }

    pub fn action_priority(&self) -> ActionPriority {
        self.action_priority
    }

    pub fn class_tie_key(&self) -> &OriginSequencerItemKey {
        &self.class_tie_key
    }
}

#[derive(Clone, Debug)]
pub enum AuthoritativeEvent {
    CalendarCutoff {
        time: MonotonicNs,
        boundary_kind: BoundaryKind,
        boundary_id: String,
    },
    /// Compatibility-only synthetic version event for deterministic unit-level ordering tests.
    BookVersionIngress {
        time: MonotonicNs,
        key: BookKey,
        version: BookVersion,
    },
    /// Production book ingress; the sequencer owns the only mutation of the BookState.
    BookUpdateIngress {
        time: MonotonicNs,
        key: BookKey,
        update: BookUpdate,
    },
    BookRebuild {
        time: MonotonicNs,
        key: BookKey,
        generation: u64,
    },
    FxIngress {
        time: MonotonicNs,
        pair: FxPair,
        version: StateVersion,
        source_time: Option<MonotonicNs>,
        source_utc_ns: Option<i128>,
    },
    TrustIngress {
        time: MonotonicNs,
        key: TrustKey,
        state: crate::TrustState,
    },
    SessionTransition {
        time: MonotonicNs,
        id: String,
        scopes: Vec<ScopeKey>,
    },
    FundingSettlement {
        time: MonotonicNs,
        id: String,
        scopes: Vec<ScopeKey>,
    },
    ReferenceTick {
        time: MonotonicNs,
        id: String,
        scopes: Vec<ScopeKey>,
    },
    Checkpoint {
        time: MonotonicNs,
        id: String,
    },
    RecoveryDue {
        time: MonotonicNs,
        id: String,
        leg_id: Option<String>,
        scopes: Vec<ScopeKey>,
    },
    ExitDue {
        time: MonotonicNs,
        id: String,
        leg_id: Option<String>,
        scopes: Vec<ScopeKey>,
    },
    EntryDue {
        time: MonotonicNs,
        id: String,
        leg_id: Option<String>,
        scopes: Vec<ScopeKey>,
    },
}

impl AuthoritativeEvent {
    /// A small fixture convenience. Live callers must use `book_update_ingress`.
    pub fn book_ingress(time: MonotonicNs, key: BookKey, version: u64) -> Self {
        Self::BookVersionIngress {
            time,
            key,
            version: BookVersion(version),
        }
    }

    pub fn book_update_ingress(time: MonotonicNs, key: BookKey, update: BookUpdate) -> Self {
        Self::BookUpdateIngress { time, key, update }
    }

    pub fn book_rebuild(time: MonotonicNs, key: BookKey, generation: u64) -> Self {
        Self::BookRebuild {
            time,
            key,
            generation,
        }
    }

    pub fn fx_ingress(time: MonotonicNs, pair: FxPair, version: StateVersion) -> Self {
        Self::fx_ingress_with_source(time, pair, version, None)
    }

    pub fn fx_ingress_with_source(
        time: MonotonicNs,
        pair: FxPair,
        version: StateVersion,
        source_time: Option<MonotonicNs>,
    ) -> Self {
        Self::fx_ingress_with_source_utc(time, pair, version, source_time, None)
    }

    pub fn fx_ingress_with_source_utc(
        time: MonotonicNs,
        pair: FxPair,
        version: StateVersion,
        source_time: Option<MonotonicNs>,
        source_utc_ns: Option<i128>,
    ) -> Self {
        Self::FxIngress {
            time,
            pair,
            version,
            source_time,
            source_utc_ns,
        }
    }

    pub fn trust_ingress(time: MonotonicNs, key: TrustKey, state: crate::TrustState) -> Self {
        Self::TrustIngress { time, key, state }
    }

    pub fn calendar_cutoff(time: MonotonicNs, boundary_id: impl Into<String>) -> Self {
        Self::CalendarCutoff {
            time,
            boundary_kind: BoundaryKind::CalendarDay,
            boundary_id: boundary_id.into(),
        }
    }

    pub fn run_end_cutoff(time: MonotonicNs, boundary_id: impl Into<String>) -> Self {
        Self::CalendarCutoff {
            time,
            boundary_kind: BoundaryKind::RunEnd,
            boundary_id: boundary_id.into(),
        }
    }

    pub fn session_transition(
        time: MonotonicNs,
        id: impl Into<String>,
        scopes: Vec<ScopeKey>,
    ) -> Self {
        Self::SessionTransition {
            time,
            id: id.into(),
            scopes,
        }
    }

    pub fn funding_settlement(
        time: MonotonicNs,
        id: impl Into<String>,
        scopes: Vec<ScopeKey>,
    ) -> Self {
        Self::FundingSettlement {
            time,
            id: id.into(),
            scopes,
        }
    }

    pub fn reference_tick(time: MonotonicNs, id: impl Into<String>) -> Self {
        Self::reference_tick_for_scopes(time, id, Vec::new())
    }

    pub fn reference_tick_for_scopes(
        time: MonotonicNs,
        id: impl Into<String>,
        scopes: Vec<ScopeKey>,
    ) -> Self {
        Self::ReferenceTick {
            time,
            id: id.into(),
            scopes,
        }
    }

    pub fn checkpoint(time: MonotonicNs, id: impl Into<String>) -> Self {
        Self::Checkpoint {
            time,
            id: id.into(),
        }
    }

    pub fn recovery_due(
        time: MonotonicNs,
        id: impl Into<String>,
        leg_id: Option<impl Into<String>>,
        scopes: Vec<ScopeKey>,
    ) -> Self {
        Self::RecoveryDue {
            time,
            id: id.into(),
            leg_id: leg_id.map(Into::into),
            scopes,
        }
    }

    pub fn exit_due(
        time: MonotonicNs,
        id: impl Into<String>,
        leg_id: Option<impl Into<String>>,
        scopes: Vec<ScopeKey>,
    ) -> Self {
        Self::ExitDue {
            time,
            id: id.into(),
            leg_id: leg_id.map(Into::into),
            scopes,
        }
    }

    pub fn entry_due(time: MonotonicNs, id: impl Into<String>) -> Self {
        Self::entry_due_for_scopes(time, id, Vec::new())
    }

    pub fn entry_due_for_scopes(
        time: MonotonicNs,
        id: impl Into<String>,
        scopes: Vec<ScopeKey>,
    ) -> Self {
        Self::EntryDue {
            time,
            id: id.into(),
            leg_id: None,
            scopes,
        }
    }

    fn time(&self) -> MonotonicNs {
        match self {
            Self::CalendarCutoff { time, .. }
            | Self::BookVersionIngress { time, .. }
            | Self::BookUpdateIngress { time, .. }
            | Self::BookRebuild { time, .. }
            | Self::FxIngress { time, .. }
            | Self::TrustIngress { time, .. }
            | Self::SessionTransition { time, .. }
            | Self::FundingSettlement { time, .. }
            | Self::ReferenceTick { time, .. }
            | Self::Checkpoint { time, .. }
            | Self::RecoveryDue { time, .. }
            | Self::ExitDue { time, .. }
            | Self::EntryDue { time, .. } => *time,
        }
    }

    fn with_time(mut self, time: MonotonicNs) -> Self {
        match &mut self {
            Self::CalendarCutoff {
                time: event_time, ..
            }
            | Self::BookVersionIngress {
                time: event_time, ..
            }
            | Self::BookUpdateIngress {
                time: event_time, ..
            }
            | Self::BookRebuild {
                time: event_time, ..
            }
            | Self::FxIngress {
                time: event_time, ..
            }
            | Self::TrustIngress {
                time: event_time, ..
            }
            | Self::SessionTransition {
                time: event_time, ..
            }
            | Self::FundingSettlement {
                time: event_time, ..
            }
            | Self::ReferenceTick {
                time: event_time, ..
            }
            | Self::Checkpoint {
                time: event_time, ..
            }
            | Self::RecoveryDue {
                time: event_time, ..
            }
            | Self::ExitDue {
                time: event_time, ..
            }
            | Self::EntryDue {
                time: event_time, ..
            } => *event_time = time,
        }
        self
    }

    fn phase(&self) -> PhasePriority {
        match self {
            Self::CalendarCutoff { .. } => PhasePriority::CalendarCutoff,
            Self::BookVersionIngress { .. }
            | Self::BookUpdateIngress { .. }
            | Self::BookRebuild { .. }
            | Self::FxIngress { .. }
            | Self::TrustIngress { .. } => PhasePriority::Ingress,
            Self::SessionTransition { .. }
            | Self::FundingSettlement { .. }
            | Self::ReferenceTick { .. }
            | Self::Checkpoint { .. } => PhasePriority::SessionReferenceFundingCheckpoint,
            Self::RecoveryDue { .. } => PhasePriority::Recovery,
            Self::ExitDue { .. } => PhasePriority::Exit,
            Self::EntryDue { .. } => PhasePriority::Entry,
        }
    }

    fn action_priority(&self) -> ActionPriority {
        match self {
            Self::CalendarCutoff { .. } => ActionPriority::CalendarCutoff,
            Self::BookVersionIngress { .. }
            | Self::BookUpdateIngress { .. }
            | Self::BookRebuild { .. }
            | Self::FxIngress { .. }
            | Self::TrustIngress { .. } => ActionPriority::Ingress,
            Self::SessionTransition { .. } => ActionPriority::SessionTransition,
            Self::FundingSettlement { .. } => ActionPriority::FundingSettlement,
            Self::ReferenceTick { .. } => ActionPriority::ReferenceTick,
            Self::Checkpoint { .. } => ActionPriority::Checkpoint,
            Self::RecoveryDue { .. } => ActionPriority::Recovery,
            Self::ExitDue { .. } => ActionPriority::Exit,
            Self::EntryDue { .. } => ActionPriority::Entry,
        }
    }

    fn origin_request(&self) -> OriginRequest<'_> {
        match self {
            Self::CalendarCutoff {
                boundary_kind,
                boundary_id,
                ..
            } => OriginRequest::Cutoff {
                boundary_kind: *boundary_kind,
                boundary_id,
            },
            Self::BookVersionIngress { .. }
            | Self::BookUpdateIngress { .. }
            | Self::BookRebuild { .. }
            | Self::FxIngress { .. }
            | Self::TrustIngress { .. } => OriginRequest::Ingress,
            Self::SessionTransition { id, .. } => OriginRequest::Scheduled {
                action_kind: ScheduledActionKind::SessionTransition,
                stable_action_id: id,
                leg_id: None,
            },
            Self::FundingSettlement { id, .. } => OriginRequest::Scheduled {
                action_kind: ScheduledActionKind::FundingSettlement,
                stable_action_id: id,
                leg_id: None,
            },
            Self::ReferenceTick { id, .. } => OriginRequest::Scheduled {
                action_kind: ScheduledActionKind::ReferenceTick,
                stable_action_id: id,
                leg_id: None,
            },
            Self::Checkpoint { id, .. } => OriginRequest::Scheduled {
                action_kind: ScheduledActionKind::Checkpoint,
                stable_action_id: id,
                leg_id: None,
            },
            Self::RecoveryDue { id, leg_id, .. } => OriginRequest::Scheduled {
                action_kind: ScheduledActionKind::Recovery,
                stable_action_id: id,
                leg_id: leg_id.as_deref(),
            },
            Self::ExitDue { id, leg_id, .. } => OriginRequest::Scheduled {
                action_kind: ScheduledActionKind::Exit,
                stable_action_id: id,
                leg_id: leg_id.as_deref(),
            },
            Self::EntryDue { id, leg_id, .. } => OriginRequest::Scheduled {
                action_kind: ScheduledActionKind::Entry,
                stable_action_id: id,
                leg_id: leg_id.as_deref(),
            },
        }
    }

    fn affected_scopes(&self) -> BTreeSet<ScopeKey> {
        let mut scopes = BTreeSet::new();
        match self {
            Self::BookVersionIngress { key, .. }
            | Self::BookUpdateIngress { key, .. }
            | Self::BookRebuild { key, .. } => {
                for pair in crate::CanonicalPair::affected_by(key.venue) {
                    scopes.insert(ScopeKey::new(*pair, key.ticker));
                }
            }
            Self::FxIngress { .. }
            | Self::TrustIngress {
                key: TrustKey::Fx(_),
                ..
            } => {
                scopes.extend(all_core_scopes());
            }
            Self::TrustIngress {
                key: TrustKey::Book(book),
                ..
            } => {
                for pair in crate::CanonicalPair::affected_by(book.venue) {
                    scopes.insert(ScopeKey::new(*pair, book.ticker));
                }
            }
            Self::SessionTransition {
                scopes: event_scopes,
                ..
            }
            | Self::FundingSettlement {
                scopes: event_scopes,
                ..
            }
            | Self::ReferenceTick {
                scopes: event_scopes,
                ..
            }
            | Self::RecoveryDue {
                scopes: event_scopes,
                ..
            }
            | Self::ExitDue {
                scopes: event_scopes,
                ..
            }
            | Self::EntryDue {
                scopes: event_scopes,
                ..
            } => {
                scopes.extend(event_scopes.iter().copied());
            }
            Self::CalendarCutoff { .. } | Self::Checkpoint { .. } => {}
        }
        scopes
    }

    fn uses_strict_predecessor(&self) -> bool {
        matches!(
            self,
            Self::CalendarCutoff { .. } | Self::ReferenceTick { .. }
        )
    }
}

enum OriginRequest<'a> {
    Ingress,
    Scheduled {
        action_kind: ScheduledActionKind,
        stable_action_id: &'a str,
        leg_id: Option<&'a str>,
    },
    Cutoff {
        boundary_kind: BoundaryKind,
        boundary_id: &'a str,
    },
}

#[derive(Clone, Debug)]
struct QueuedEvent {
    key: SequencerItemKey,
    event: AuthoritativeEvent,
}

impl PartialEq for QueuedEvent {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key
    }
}

impl Eq for QueuedEvent {}

impl PartialOrd for QueuedEvent {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for QueuedEvent {
    fn cmp(&self, other: &Self) -> Ordering {
        self.key.cmp(&other.key)
    }
}

#[derive(Clone, Debug)]
pub struct BeforeTimeBundle {
    economic_time: MonotonicNs,
    books: BTreeMap<BookKey, BookState>,
    version_only_books: BTreeMap<BookKey, BookVersion>,
    fx_states: BTreeMap<FxPair, VersionedState<StateVersion>>,
    trust_states: BTreeMap<TrustKey, crate::TrustState>,
    account_version: Option<StateVersion>,
}

impl BeforeTimeBundle {
    pub fn economic_time(&self) -> MonotonicNs {
        self.economic_time
    }

    pub fn book(&self, key: &BookKey) -> Option<&BookState> {
        self.books.get(key)
    }

    pub fn book_version(&self, key: &BookKey) -> Option<BookVersion> {
        self.book(key)
            .map(BookState::version)
            .or_else(|| self.version_only_books.get(key).copied())
    }

    pub fn fx_version(&self, pair: FxPair) -> Option<StateVersion> {
        self.fx_state(pair).map(|state| state.version)
    }

    pub fn fx_state(&self, pair: FxPair) -> Option<&VersionedState<StateVersion>> {
        self.fx_states.get(&pair)
    }

    pub fn trust_state(&self, key: TrustKey) -> Option<crate::TrustState> {
        self.trust_states.get(&key).copied()
    }

    pub fn trust_version(&self, key: TrustKey) -> Option<StateVersion> {
        self.trust_state(key)
            .filter(|state| state.usable)
            .map(|state| state.version)
    }

    pub fn account_version(&self) -> Option<StateVersion> {
        self.account_version
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EvaluationBatchId {
    pub economic_time: MonotonicNs,
    pub origins: Vec<OriginSequencerItemKey>,
}

#[derive(Clone, Debug)]
pub struct EvaluationBatch {
    pub time: MonotonicNs,
    key: SequencerItemKey,
    id: EvaluationBatchId,
    scopes: Vec<ScopeKey>,
}

impl EvaluationBatch {
    pub fn key(&self) -> &SequencerItemKey {
        &self.key
    }

    pub fn id(&self) -> &EvaluationBatchId {
        &self.id
    }

    pub fn scopes(&self) -> &[ScopeKey] {
        &self.scopes
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScheduledActionTrace {
    pub key: SequencerItemKey,
    pub kind: ScheduledActionKind,
    pub intent_id: String,
    pub leg_id: Option<String>,
}

#[derive(Clone, Debug, Default)]
pub struct SequencerTrace {
    before: BTreeMap<MonotonicNs, BeforeTimeBundle>,
    ordered_keys: Vec<SequencerItemKey>,
    scheduled_actions: Vec<ScheduledActionTrace>,
    batches: Vec<EvaluationBatch>,
}

impl SequencerTrace {
    pub fn before_time(&self, time: MonotonicNs) -> &BeforeTimeBundle {
        &self.before[&time]
    }

    pub fn ordered_keys(&self) -> &[SequencerItemKey] {
        &self.ordered_keys
    }

    pub fn scheduled_actions(&self) -> &[ScheduledActionTrace] {
        &self.scheduled_actions
    }

    pub fn ordered_phases(&self) -> Vec<u8> {
        self.ordered_keys
            .iter()
            .map(|key| key.phase().as_u8())
            .collect()
    }

    pub fn batches(&self) -> &[EvaluationBatch] {
        &self.batches
    }
}

#[derive(Default)]
struct PreparedBookSlice {
    final_states: BTreeMap<BookKey, BookState>,
    retained_states: Vec<(MonotonicNs, BookState)>,
    changed: Vec<bool>,
}

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum SequencerError {
    #[error("monotonic economic time cannot be advanced past u64::MAX")]
    TimeExhausted,
    #[error("a duplicate sequencer item key was admitted")]
    DuplicateItem,
    #[error("non-ingress origin dedup capacity {capacity} is exhausted")]
    OriginDedupCapacityExceeded { capacity: usize },
    #[error(
        "strict event admission at {requested:?} is not after processed watermark {processed:?}"
    )]
    LateAdmission {
        requested: MonotonicNs,
        processed: MonotonicNs,
    },
    #[error(transparent)]
    Book(#[from] BookError),
    #[error("strict predecessor observer rejected the time slice: {0}")]
    ObserverRejected(String),
}

#[derive(Clone)]
pub struct AuthoritativeEventSequencer {
    queue: BinaryHeap<Reverse<QueuedEvent>>,
    queued_keys: BTreeSet<SequencerItemKey>,
    seen_non_ingress_origins: BTreeSet<OriginSequencerItemKey>,
    last_processed_time: Option<MonotonicNs>,
    next_global_seq: u64,
    books: BTreeMap<BookKey, BookState>,
    version_only_books: BTreeMap<BookKey, BookVersion>,
    as_of_books: AsOfBooks,
    fx_states: BTreeMap<FxPair, VersionedState<StateVersion>>,
    as_of_fx: AsOfFx,
    trust_states: BTreeMap<TrustKey, crate::TrustState>,
    account_version: Option<StateVersion>,
    #[cfg(test)]
    origin_dedup_capacity_override: Option<usize>,
}

impl Default for AuthoritativeEventSequencer {
    fn default() -> Self {
        Self::new()
    }
}

impl AuthoritativeEventSequencer {
    pub fn new() -> Self {
        Self::with_book_retention(MIN_BOOK_RETENTION)
    }

    pub fn with_book_retention(retention: MonotonicNs) -> Self {
        Self {
            queue: BinaryHeap::new(),
            queued_keys: BTreeSet::new(),
            seen_non_ingress_origins: BTreeSet::new(),
            last_processed_time: None,
            next_global_seq: 0,
            books: BTreeMap::new(),
            version_only_books: BTreeMap::new(),
            as_of_books: AsOfBooks::new(retention),
            fx_states: BTreeMap::new(),
            as_of_fx: AsOfFx::new(retention),
            trust_states: BTreeMap::new(),
            account_version: None,
            #[cfg(test)]
            origin_dedup_capacity_override: None,
        }
    }

    pub fn try_push(
        &mut self,
        event: AuthoritativeEvent,
    ) -> Result<SequencerItemKey, SequencerError> {
        self.try_push_admitted(self.clamp_late_event(event)?)
    }

    pub fn try_push_strict(
        &mut self,
        event: AuthoritativeEvent,
    ) -> Result<SequencerItemKey, SequencerError> {
        if let Some(processed) = self.last_processed_time {
            if event.time() <= processed {
                return Err(SequencerError::LateAdmission {
                    requested: event.time(),
                    processed,
                });
            }
        }
        self.try_push_admitted(event)
    }

    fn try_push_admitted(
        &mut self,
        event: AuthoritativeEvent,
    ) -> Result<SequencerItemKey, SequencerError> {
        let origin = self.assign_origin(&event)?;
        if !matches!(&origin, OriginSequencerItemKey::Ingress { .. }) {
            if self.seen_non_ingress_origins.contains(&origin) {
                return Err(SequencerError::DuplicateItem);
            }
            let capacity = self.origin_dedup_capacity();
            if self.seen_non_ingress_origins.len() >= capacity {
                return Err(SequencerError::OriginDedupCapacityExceeded { capacity });
            }
            self.seen_non_ingress_origins.insert(origin.clone());
        }
        let key = SequencerItemKey {
            economic_time: event.time(),
            phase: event.phase(),
            action_priority: event.action_priority(),
            class_tie_key: origin,
        };
        if !self.queued_keys.insert(key.clone()) {
            return Err(SequencerError::DuplicateItem);
        }
        self.queue.push(Reverse(QueuedEvent {
            key: key.clone(),
            event,
        }));
        Ok(key)
    }

    fn origin_dedup_capacity(&self) -> usize {
        #[cfg(test)]
        if let Some(capacity) = self.origin_dedup_capacity_override {
            return capacity;
        }
        NON_INGRESS_ORIGIN_DEDUP_CAPACITY
    }

    pub fn push(&mut self, event: AuthoritativeEvent) -> SequencerItemKey {
        self.try_push(event)
            .expect("authoritative event admission must have a unique stable key")
    }

    pub fn next_economic_time(&self) -> Option<MonotonicNs> {
        self.queue.peek().map(|queued| queued.0.key.economic_time())
    }

    pub fn last_processed_time(&self) -> Option<MonotonicNs> {
        self.last_processed_time
    }

    pub fn book_state(&self, key: &BookKey) -> Option<&BookState> {
        self.books.get(key)
    }

    pub fn fx_state(&self, pair: FxPair) -> Option<&VersionedState<StateVersion>> {
        self.fx_states.get(&pair)
    }

    pub fn trust_state(&self, key: TrustKey) -> Option<crate::TrustState> {
        self.trust_states.get(&key).copied()
    }

    pub fn as_of_books(&self) -> &AsOfBooks {
        &self.as_of_books
    }

    pub fn pin_book_at_or_before(&mut self, key: BookKey, at: MonotonicNs) -> Option<BookVersion> {
        self.as_of_books.pin_at_or_before(key, at)
    }

    pub fn unpin_book(&mut self, key: BookKey, version: BookVersion) {
        self.as_of_books.unpin(key, version);
    }

    pub fn reconcile_pending_book_pins(&mut self, pins: &[PendingBookPin]) {
        self.as_of_books.reconcile_pending_book_pins(pins);
    }

    pub fn as_of_fx(&self) -> &AsOfFx {
        &self.as_of_fx
    }

    pub fn pin_fx_at_or_before(&mut self, pair: FxPair, at: MonotonicNs) -> Option<StateVersion> {
        self.as_of_fx.pin_at_or_before(pair, at)
    }

    pub fn unpin_fx(&mut self, pair: FxPair, version: StateVersion) {
        self.as_of_fx.unpin(pair, version);
    }

    pub fn try_drain(&mut self) -> Result<SequencerTrace, SequencerError> {
        self.try_drain_through_with(MonotonicNs(u64::MAX), |_, _, _| Ok(()))
    }

    pub fn try_drain_through(
        &mut self,
        watermark: MonotonicNs,
    ) -> Result<SequencerTrace, SequencerError> {
        self.try_drain_through_with(watermark, |_, _, _| Ok(()))
    }

    pub fn try_drain_next_through(
        &mut self,
        watermark: MonotonicNs,
    ) -> Result<Option<SequencerTrace>, SequencerError> {
        let Some(next) = self.next_economic_time() else {
            return Ok(None);
        };
        if next > watermark {
            return Ok(None);
        }
        self.try_drain_through(next).map(Some)
    }

    /// Observers for cutoff/reference phase items receive only the immutable strict t- bundle.
    pub fn try_drain_with<F>(&mut self, observe: F) -> Result<SequencerTrace, SequencerError>
    where
        F: FnMut(
            &SequencerItemKey,
            &AuthoritativeEvent,
            &BeforeTimeBundle,
        ) -> Result<(), SequencerError>,
    {
        self.try_drain_through_with(MonotonicNs(u64::MAX), observe)
    }

    pub fn try_drain_through_with<F>(
        &mut self,
        watermark: MonotonicNs,
        mut observe: F,
    ) -> Result<SequencerTrace, SequencerError>
    where
        F: FnMut(
            &SequencerItemKey,
            &AuthoritativeEvent,
            &BeforeTimeBundle,
        ) -> Result<(), SequencerError>,
    {
        let mut trace = SequencerTrace::default();
        while self
            .next_economic_time()
            .is_some_and(|time| time <= watermark)
        {
            let Reverse(first) = self.queue.pop().expect("peeked queue item must exist");
            self.queued_keys.remove(&first.key);
            let time = first.key.economic_time();
            let mut slice = vec![first];
            while self
                .queue
                .peek()
                .is_some_and(|queued| queued.0.key.economic_time() == time)
            {
                let Reverse(next) = self.queue.pop().expect("peeked queue item must exist");
                self.queued_keys.remove(&next.key);
                slice.push(next);
            }

            let needs_strict_observer = slice
                .iter()
                .any(|queued| queued.event.uses_strict_predecessor());
            let needs_evaluation_predecessor = slice
                .iter()
                .any(|queued| !queued.event.affected_scopes().is_empty());
            let before = (needs_strict_observer || needs_evaluation_predecessor)
                .then(|| self.capture_before(time));
            if let Some(bundle) = before.as_ref() {
                for queued in &slice {
                    if queued.event.uses_strict_predecessor() {
                        if let Err(error) = observe(&queued.key, &queued.event, bundle) {
                            self.requeue_slice(slice);
                            return Err(error);
                        }
                    }
                }
            }

            let prepared = match self.prepare_book_slice(&slice, time) {
                Ok(prepared) => prepared,
                Err(error) => {
                    self.requeue_slice(slice);
                    return Err(error);
                }
            };
            if let Some(bundle) = before {
                trace.before.insert(time, bundle);
            }

            let changed = self.commit_prepared_book_slice(prepared);
            let mut affected_scopes = BTreeSet::new();
            let mut origins = Vec::with_capacity(slice.len());
            for (queued, changed) in slice.iter().zip(changed) {
                self.commit_non_book_event(&queued.event, time);
                origins.push(queued.key.class_tie_key.clone());
                if let Some(action) = Self::scheduled_action_trace(&queued.key, &queued.event) {
                    trace.scheduled_actions.push(action);
                }
                if changed {
                    affected_scopes.extend(queued.event.affected_scopes());
                }
                trace.ordered_keys.push(queued.key.clone());
            }

            if !affected_scopes.is_empty() {
                let id = EvaluationBatchId {
                    economic_time: time,
                    origins,
                };
                let key = SequencerItemKey {
                    economic_time: time,
                    phase: PhasePriority::Evaluation,
                    action_priority: ActionPriority::Evaluation,
                    class_tie_key: OriginSequencerItemKey::Evaluation {
                        batch_id: id.clone(),
                    },
                };
                trace.ordered_keys.push(key.clone());
                trace.batches.push(EvaluationBatch {
                    time,
                    key,
                    id,
                    scopes: affected_scopes.into_iter().collect(),
                });
            }
            self.as_of_books.prune(time);
            self.as_of_fx.prune(time);
            self.last_processed_time = Some(time);
        }
        Ok(trace)
    }

    fn scheduled_action_trace(
        key: &SequencerItemKey,
        event: &AuthoritativeEvent,
    ) -> Option<ScheduledActionTrace> {
        let (kind, intent_id, leg_id) = match event {
            AuthoritativeEvent::RecoveryDue { id, leg_id, .. } => {
                (ScheduledActionKind::Recovery, id, leg_id)
            }
            AuthoritativeEvent::ExitDue { id, leg_id, .. } => {
                (ScheduledActionKind::Exit, id, leg_id)
            }
            AuthoritativeEvent::EntryDue { id, leg_id, .. } => {
                (ScheduledActionKind::Entry, id, leg_id)
            }
            _ => return None,
        };
        Some(ScheduledActionTrace {
            key: key.clone(),
            kind,
            intent_id: intent_id.clone(),
            leg_id: leg_id.clone(),
        })
    }

    fn requeue_slice(&mut self, slice: Vec<QueuedEvent>) {
        for queued in slice {
            self.queued_keys.insert(queued.key.clone());
            self.queue.push(Reverse(queued));
        }
    }

    pub fn drain(&mut self) -> SequencerTrace {
        self.try_drain()
            .expect("authoritative event application must not fail")
    }

    fn clamp_late_event(
        &self,
        event: AuthoritativeEvent,
    ) -> Result<AuthoritativeEvent, SequencerError> {
        let Some(last) = self.last_processed_time else {
            return Ok(event);
        };
        if event.time() > last {
            return Ok(event);
        }
        if last.0 == u64::MAX {
            return Err(SequencerError::TimeExhausted);
        }
        Ok(event.with_time(last.saturating_next()))
    }

    fn assign_origin(
        &mut self,
        event: &AuthoritativeEvent,
    ) -> Result<OriginSequencerItemKey, SequencerError> {
        match event.origin_request() {
            OriginRequest::Ingress => {
                self.next_global_seq = self
                    .next_global_seq
                    .checked_add(1)
                    .ok_or(SequencerError::TimeExhausted)?;
                Ok(OriginSequencerItemKey::Ingress {
                    global_seq: self.next_global_seq,
                })
            }
            OriginRequest::Scheduled {
                action_kind,
                stable_action_id,
                leg_id,
            } => Ok(OriginSequencerItemKey::Scheduled {
                action_kind,
                stable_action_id: stable_action_id.to_owned(),
                leg_id: leg_id.map(str::to_owned),
            }),
            OriginRequest::Cutoff {
                boundary_kind,
                boundary_id,
            } => Ok(OriginSequencerItemKey::Cutoff {
                boundary_kind,
                boundary_id: boundary_id.to_owned(),
            }),
        }
    }

    fn capture_before(&self, time: MonotonicNs) -> BeforeTimeBundle {
        BeforeTimeBundle {
            economic_time: time,
            books: self.books.clone(),
            version_only_books: self.version_only_books.clone(),
            fx_states: self.fx_states.clone(),
            trust_states: self.trust_states.clone(),
            account_version: self.account_version,
        }
    }

    fn prepare_book_slice(
        &self,
        slice: &[QueuedEvent],
        time: MonotonicNs,
    ) -> Result<PreparedBookSlice, SequencerError> {
        let mut prepared = PreparedBookSlice::default();
        prepared.changed.reserve(slice.len());
        for queued in slice {
            let changed = match &queued.event {
                AuthoritativeEvent::BookUpdateIngress { key, update, .. } => {
                    let state = prepared.final_states.entry(*key).or_insert_with(|| {
                        self.books
                            .get(key)
                            .cloned()
                            .unwrap_or_else(|| BookState::new(*key))
                    });
                    let before_version = state.version();
                    let outcome = match update.kind() {
                        BookUpdateKind::Snapshot => state.apply_snapshot(update.clone(), time)?,
                        BookUpdateKind::Delta => state.apply_delta(update.clone(), time)?,
                    };
                    let changed = !matches!(outcome, crate::BookApplyOutcome::IgnoredDuplicate(_))
                        && state.version() != before_version;
                    if changed {
                        prepared.retained_states.push((time, state.clone()));
                    }
                    changed
                }
                AuthoritativeEvent::BookRebuild {
                    key, generation, ..
                } => {
                    let state = prepared.final_states.entry(*key).or_insert_with(|| {
                        self.books
                            .get(key)
                            .cloned()
                            .unwrap_or_else(|| BookState::new(*key))
                    });
                    state.begin_rebuild(*generation, time);
                    prepared.retained_states.push((time, state.clone()));
                    true
                }
                _ => true,
            };
            prepared.changed.push(changed);
        }
        Ok(prepared)
    }

    fn commit_prepared_book_slice(&mut self, prepared: PreparedBookSlice) -> Vec<bool> {
        for (key, state) in prepared.final_states {
            self.books.insert(key, state);
        }
        for (admission_time, state) in prepared.retained_states {
            self.as_of_books
                .record_validated_state(state, admission_time);
        }
        prepared.changed
    }

    fn commit_non_book_event(&mut self, event: &AuthoritativeEvent, time: MonotonicNs) {
        match event {
            AuthoritativeEvent::BookVersionIngress { key, version, .. } => {
                self.version_only_books.insert(*key, *version);
            }
            AuthoritativeEvent::FxIngress {
                pair,
                version,
                source_time,
                source_utc_ns,
                ..
            } => {
                let state = VersionedState::new(*version, *source_time, time);
                let state = source_utc_ns.map_or(state, |value| state.with_source_utc_ns(value));
                self.fx_states.insert(*pair, state);
                self.as_of_fx.record(*pair, state);
            }
            AuthoritativeEvent::TrustIngress { key, state, .. } => {
                self.trust_states.insert(*key, *state);
            }
            AuthoritativeEvent::BookUpdateIngress { .. }
            | AuthoritativeEvent::BookRebuild { .. }
            | AuthoritativeEvent::CalendarCutoff { .. }
            | AuthoritativeEvent::SessionTransition { .. }
            | AuthoritativeEvent::FundingSettlement { .. }
            | AuthoritativeEvent::ReferenceTick { .. }
            | AuthoritativeEvent::Checkpoint { .. }
            | AuthoritativeEvent::RecoveryDue { .. }
            | AuthoritativeEvent::ExitDue { .. }
            | AuthoritativeEvent::EntryDue { .. } => {}
        }
    }
}

#[cfg(test)]
mod n15_tests {
    use super::*;

    #[test]
    fn origin_capacity_is_fail_closed_and_never_readmits_an_old_id() {
        let mut sequencer = AuthoritativeEventSequencer::new();
        sequencer.origin_dedup_capacity_override = Some(2);

        sequencer
            .try_push(AuthoritativeEvent::checkpoint(MonotonicNs(1), "one"))
            .unwrap();
        sequencer.try_drain().unwrap();
        sequencer
            .try_push(AuthoritativeEvent::checkpoint(MonotonicNs(2), "two"))
            .unwrap();
        sequencer.try_drain().unwrap();

        assert_eq!(
            sequencer
                .try_push(AuthoritativeEvent::checkpoint(MonotonicNs(3), "three"))
                .unwrap_err(),
            SequencerError::OriginDedupCapacityExceeded { capacity: 2 }
        );
        assert_eq!(
            sequencer
                .try_push(AuthoritativeEvent::checkpoint(MonotonicNs(4), "one"))
                .unwrap_err(),
            SequencerError::DuplicateItem
        );
    }

    #[test]
    fn non_strict_slice_builds_no_before_bundle_and_strict_slice_builds_exactly_one() {
        let mut sequencer = AuthoritativeEventSequencer::new();
        sequencer.push(AuthoritativeEvent::checkpoint(MonotonicNs(10), "plain"));
        let trace = sequencer.try_drain().unwrap();
        assert_eq!(trace.before.len(), 0);

        sequencer.push(AuthoritativeEvent::calendar_cutoff(
            MonotonicNs(20),
            "cutoff",
        ));
        sequencer.push(AuthoritativeEvent::reference_tick(
            MonotonicNs(20),
            "reference",
        ));
        let trace = sequencer.try_drain().unwrap();
        assert_eq!(trace.before.len(), 1);
    }

    #[test]
    fn mixed_multi_key_slice_is_atomic_and_fully_requeued_after_late_book_failure() {
        use crate::{Level, TrustState};
        use rust_decimal_macros::dec;

        let mut sequencer = AuthoritativeEventSequencer::new();
        let at = MonotonicNs(10);
        let a = BookKey::new(crate::Venue::HyperliquidXyz, crate::Ticker::Nvda);
        let b = BookKey::new(crate::Venue::LighterStandard, crate::Ticker::Nvda);
        let events = [
            AuthoritativeEvent::book_update_ingress(
                at,
                a,
                BookUpdate::snapshot(
                    1,
                    1,
                    vec![Level::new(dec!(100), dec!(1))],
                    vec![Level::new(dec!(101), dec!(1))],
                ),
            ),
            AuthoritativeEvent::book_update_ingress(
                at,
                b,
                BookUpdate::snapshot(
                    1,
                    1,
                    vec![Level::new(dec!(200), dec!(1))],
                    vec![Level::new(dec!(201), dec!(1))],
                ),
            ),
            AuthoritativeEvent::book_update_ingress(
                at,
                b,
                BookUpdate::delta(1, 2, vec![Level::new(dec!(202), dec!(1))], vec![]),
            ),
            AuthoritativeEvent::fx_ingress(at, FxPair::UsdcUsd, StateVersion(7)),
            AuthoritativeEvent::trust_ingress(
                at,
                TrustKey::Book(a),
                TrustState::usable(StateVersion(9)),
            ),
            AuthoritativeEvent::checkpoint(at, "atomic-slice"),
        ];
        for event in events {
            sequencer.try_push(event).unwrap();
        }

        assert_eq!(
            sequencer.try_drain().unwrap_err(),
            SequencerError::Book(BookError::CrossedBook)
        );
        assert!(sequencer.book_state(&a).is_none());
        assert!(sequencer.book_state(&b).is_none());
        assert!(sequencer.as_of_books().retained_versions(&a).is_empty());
        assert!(sequencer.as_of_books().retained_versions(&b).is_empty());
        assert!(sequencer.fx_state(FxPair::UsdcUsd).is_none());
        assert!(sequencer.trust_state(TrustKey::Book(a)).is_none());
        assert_eq!(sequencer.queue.len(), 6);
        assert_eq!(sequencer.queued_keys.len(), 6);
        assert_eq!(sequencer.next_economic_time(), Some(at));

        let queued: Vec<_> = sequencer.queue.drain().collect();
        sequencer.queued_keys.clear();
        for Reverse(mut queued) in queued {
            if matches!(
                &queued.event,
                AuthoritativeEvent::BookUpdateIngress { key, update, .. }
                    if *key == b && update.cursor == 2
            ) {
                queued.event = AuthoritativeEvent::book_update_ingress(
                    at,
                    b,
                    BookUpdate::delta(1, 2, vec![Level::new(dec!(200), dec!(1))], vec![]),
                );
            }
            sequencer.queued_keys.insert(queued.key.clone());
            sequencer.queue.push(Reverse(queued));
        }

        let trace = sequencer.try_drain().unwrap();
        assert_eq!(trace.ordered_keys.len(), 7);
        assert_eq!(sequencer.book_state(&a).unwrap().version(), BookVersion(1));
        assert_eq!(sequencer.book_state(&b).unwrap().version(), BookVersion(2));
        assert_eq!(
            sequencer.as_of_books().retained_versions(&a),
            vec![BookVersion(1)]
        );
        assert_eq!(
            sequencer.as_of_books().retained_versions(&b),
            vec![BookVersion(1), BookVersion(2)]
        );
        assert_eq!(
            sequencer.fx_state(FxPair::UsdcUsd).unwrap().version,
            StateVersion(7)
        );
        assert_eq!(
            sequencer.trust_state(TrustKey::Book(a)).unwrap().version,
            StateVersion(9)
        );
        assert!(sequencer.queue.is_empty());
        assert!(sequencer.queued_keys.is_empty());
    }
}
