//! Supervised book actor: exclusive mutator of `LocalBook`.
//!
//! Network / snapshot tasks only enqueue mailbox messages. Gap, buffer overflow,
//! or schema failure → Invalid → Rebuilding with `book_generation += 1`.

use std::collections::VecDeque;
use std::sync::Arc;

use core_domain::{BookGeneration, IngestSeq, LocalBookVersion};
use tokio::sync::{mpsc, oneshot, watch};
use venue_api::{
    delta_not_after_snapshot, BookHealth, BookWireMsg, Continuity, DeltaMsg, SequenceContinuity,
    SequenceCursor, SequenceMode, SnapshotMsg, VenueInstrumentId,
};

use crate::book::LocalBook;
use crate::state_machine::BookStateMachine;

/// Why the actor entered Invalid / rebuild.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RebuildReason {
    SequenceGap,
    BufferOverflow,
    SchemaFail,
    CursorMisaligned,
    ExplicitRebuild,
}

/// Public snapshot of actor state for tests and supervision.
#[derive(Clone, Debug)]
pub struct BookActorView {
    pub health: BookHealth,
    pub generation: BookGeneration,
    pub local_version: LocalBookVersion,
    pub cursor: Option<SequenceCursor>,
    pub last_ingest_seq: Option<IngestSeq>,
    pub applied_delta_count: u64,
    pub last_rebuild_reason: Option<RebuildReason>,
    pub bid_count: usize,
    pub ask_count: usize,
    pub best_bid: Option<rust_decimal::Decimal>,
    pub best_ask: Option<rust_decimal::Decimal>,
}

/// Control / domain messages (in addition to wire book messages).
#[derive(Debug)]
#[allow(clippy::large_enum_variant)]
pub enum BookActorCommand {
    /// Inject a wire message (tests / ingress bridge).
    Wire(BookWireMsg),
    /// Force schema failure path.
    SchemaFail,
    /// Explicit rebuild request (reconnect supervision).
    Rebuild,
    /// Request a view of current state.
    Query(oneshot::Sender<BookActorView>),
    /// Graceful stop.
    Shutdown,
}

/// Configuration for buffer limits and sequence mode.
#[derive(Clone, Debug)]
pub struct BookActorConfig {
    pub sequence_mode: SequenceMode,
    pub max_buffer_msgs: usize,
    pub expected_schema_version: u16,
}

impl Default for BookActorConfig {
    fn default() -> Self {
        Self {
            sequence_mode: SequenceMode::Single,
            max_buffer_msgs: 10_000,
            expected_schema_version: 1,
        }
    }
}

/// Continuity checker as a function object for the actor loop.
type ContinuityFn = Arc<dyn Fn(&SequenceCursor, &SequenceCursor) -> Continuity + Send + Sync>;

/// Handle to a running book actor.
#[derive(Clone)]
pub struct BookActorHandle {
    cmd_tx: mpsc::Sender<BookActorCommand>,
    health_rx: watch::Receiver<BookHealth>,
}

impl BookActorHandle {
    pub async fn send_wire(&self, msg: BookWireMsg) -> Result<(), ActorSendError> {
        self.cmd_tx
            .send(BookActorCommand::Wire(msg))
            .await
            .map_err(|_| ActorSendError::Closed)
    }

    pub async fn schema_fail(&self) -> Result<(), ActorSendError> {
        self.cmd_tx
            .send(BookActorCommand::SchemaFail)
            .await
            .map_err(|_| ActorSendError::Closed)
    }

    pub async fn rebuild(&self) -> Result<(), ActorSendError> {
        self.cmd_tx
            .send(BookActorCommand::Rebuild)
            .await
            .map_err(|_| ActorSendError::Closed)
    }

    pub async fn query(&self) -> Result<BookActorView, ActorSendError> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(BookActorCommand::Query(tx))
            .await
            .map_err(|_| ActorSendError::Closed)?;
        rx.await.map_err(|_| ActorSendError::Closed)
    }

    pub fn health(&self) -> BookHealth {
        *self.health_rx.borrow()
    }

    /// Request shutdown without blocking. When the bounded mailbox is full the
    /// signal is retried on a spawned task; if no runtime is available the
    /// actor still terminates once every handle is dropped (channel close).
    pub fn shutdown(&self) {
        match self.cmd_tx.try_send(BookActorCommand::Shutdown) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Closed(_)) => {}
            Err(mpsc::error::TrySendError::Full(cmd)) => {
                if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                    let tx = self.cmd_tx.clone();
                    runtime.spawn(async move {
                        let _ = tx.send(cmd).await;
                    });
                }
            }
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ActorSendError {
    #[error("book actor mailbox closed")]
    Closed,
}

struct ActorInner {
    book: LocalBook,
    sm: BookStateMachine,
    cfg: BookActorConfig,
    continuity: ContinuityFn,
    /// Deltas buffered by ingest_seq order during Buffering / Snapshotting / Replaying.
    buffer: VecDeque<DeltaMsg>,
    /// Highest ingest_seq observed on the mailbox (for catch-up).
    max_seen_ingest: Option<IngestSeq>,
    applied_delta_count: u64,
    last_rebuild_reason: Option<RebuildReason>,
    health_tx: watch::Sender<BookHealth>,
}

impl ActorInner {
    fn publish_health(&self) {
        let _ = self.health_tx.send(self.sm.health());
    }

    fn view(&self) -> BookActorView {
        let (best_bid, best_ask) = self.book.top();
        BookActorView {
            health: self.sm.health(),
            generation: self.book.generation(),
            local_version: self.book.local_version(),
            cursor: self.book.cursor(),
            last_ingest_seq: self.book.last_ingest_seq,
            applied_delta_count: self.applied_delta_count,
            last_rebuild_reason: self.last_rebuild_reason.clone(),
            bid_count: self.book.bid_levels().len(),
            ask_count: self.book.ask_levels().len(),
            best_bid,
            best_ask,
        }
    }

    fn note_ingest(&mut self, seq: IngestSeq) {
        self.max_seen_ingest = Some(match self.max_seen_ingest {
            Some(m) if m.0 >= seq.0 => m,
            _ => seq,
        });
    }

    fn begin_rebuild(&mut self, reason: RebuildReason) {
        self.last_rebuild_reason = Some(reason);
        self.sm.begin_rebuild();
        self.book.bump_generation_and_clear();
        self.buffer.clear();
        self.applied_delta_count = 0;
        self.max_seen_ingest = None;
        self.publish_health();
        // Immediately re-enter buffering for the new generation.
        self.sm.enter_buffering();
        self.publish_health();
    }

    fn check_schema(&self, version: u16) -> bool {
        version == self.cfg.expected_schema_version
    }

    fn check_mode(&self, cursor: &SequenceCursor) -> bool {
        self.cfg.sequence_mode.matches_cursor(cursor)
    }

    fn on_snapshot(&mut self, snap: SnapshotMsg) {
        self.note_ingest(snap.ingest_seq);

        if !self.check_schema(snap.schema_version) {
            self.begin_rebuild(RebuildReason::SchemaFail);
            return;
        }
        if !self.check_mode(&snap.cursor) {
            self.begin_rebuild(RebuildReason::SchemaFail);
            return;
        }

        match self.cfg.sequence_mode {
            SequenceMode::FullSnapshotNoSequence => {
                // Atomic replace; no delta buffer. Generation already set for this life.
                self.sm.enter_snapshotting();
                self.publish_health();
                self.book.apply_snapshot(
                    snap.cursor,
                    &snap.bids,
                    &snap.asks,
                    snap.ingest_seq,
                    snap.source_event_time_ns,
                    snap.client_receive_time_ns,
                );
                self.sm.enter_healthy();
                self.publish_health();
            }
            SequenceMode::Single | SequenceMode::Range | SequenceMode::PreviousCurrent => {
                // Apply snapshot then replay buffered deltas.
                self.sm.enter_snapshotting();
                self.publish_health();
                self.book.apply_snapshot(
                    snap.cursor,
                    &snap.bids,
                    &snap.asks,
                    snap.ingest_seq,
                    snap.source_event_time_ns,
                    snap.client_receive_time_ns,
                );
                self.sm.enter_replaying();
                self.publish_health();
                if !self.replay_buffer() {
                    return; // rebuild already started
                }
                self.try_become_healthy();
            }
        }
    }

    fn on_delta(&mut self, delta: DeltaMsg) {
        self.note_ingest(delta.ingest_seq);

        if !self.check_schema(delta.schema_version) {
            self.begin_rebuild(RebuildReason::SchemaFail);
            return;
        }
        if !self.check_mode(&delta.cursor) {
            self.begin_rebuild(RebuildReason::SchemaFail);
            return;
        }

        // Full-snapshot venues do not apply deltas.
        if self.cfg.sequence_mode == SequenceMode::FullSnapshotNoSequence {
            // Ignore delta path; not applicable.
            return;
        }

        match self.sm.health() {
            BookHealth::Initializing => {
                self.sm.enter_buffering();
                self.publish_health();
                self.buffer_delta(delta);
            }
            BookHealth::Buffering | BookHealth::Snapshotting | BookHealth::ReplayingBuffered => {
                self.buffer_delta(delta);
                if self.sm.health() == BookHealth::ReplayingBuffered {
                    if !self.replay_buffer() {
                        return;
                    }
                    self.try_become_healthy();
                }
            }
            BookHealth::Healthy => {
                self.apply_live_delta(delta);
            }
            BookHealth::Stale => {
                // Still apply if continuous; staleness is timer-driven elsewhere.
                self.apply_live_delta(delta);
            }
            BookHealth::Invalid | BookHealth::Rebuilding | BookHealth::Down => {
                // Buffer while rebuilding so we do not lose messages after restart.
                if self.sm.health() == BookHealth::Rebuilding {
                    self.sm.enter_buffering();
                    self.publish_health();
                }
                self.buffer_delta(delta);
            }
        }
    }

    fn buffer_delta(&mut self, delta: DeltaMsg) {
        if self.cfg.max_buffer_msgs == 0 {
            self.begin_rebuild(RebuildReason::BufferOverflow);
            return;
        }
        if self.buffer.len() >= self.cfg.max_buffer_msgs {
            self.begin_rebuild(RebuildReason::BufferOverflow);
            return;
        }
        // Keep ordered by ingest_seq (insertion generally ordered; sort on replay).
        self.buffer.push_back(delta);
    }

    /// Replay buffer after snapshot. Returns false if rebuild was triggered.
    fn replay_buffer(&mut self) -> bool {
        // Sort by ingest_seq for deterministic apply.
        let mut pending: Vec<DeltaMsg> = self.buffer.drain(..).collect();
        pending.sort_by_key(|d| d.ingest_seq.0);

        let snap_cursor = match self.book.cursor() {
            Some(c) => c,
            None => {
                self.begin_rebuild(RebuildReason::CursorMisaligned);
                return false;
            }
        };

        let mut kept = VecDeque::new();
        for d in pending {
            if delta_not_after_snapshot(&snap_cursor, &d.cursor) {
                continue; // drop ≤ snapshot
            }
            kept.push_back(d);
        }

        while let Some(d) = kept.pop_front() {
            let prev = match self.book.cursor() {
                Some(c) => c,
                None => {
                    self.begin_rebuild(RebuildReason::CursorMisaligned);
                    return false;
                }
            };
            match (self.continuity)(&prev, &d.cursor) {
                Continuity::Continuous => {
                    self.book.apply_delta(
                        d.cursor,
                        &d.bids,
                        &d.asks,
                        d.ingest_seq,
                        d.source_event_time_ns,
                        d.client_receive_time_ns,
                    );
                    self.applied_delta_count = self.applied_delta_count.saturating_add(1);
                }
                Continuity::StaleOrDuplicate => {
                    // skip
                }
                Continuity::Gap | Continuity::Inapplicable => {
                    // Put remaining back is unnecessary; rebuild clears.
                    self.begin_rebuild(RebuildReason::SequenceGap);
                    return false;
                }
            }
        }
        true
    }

    fn apply_live_delta(&mut self, d: DeltaMsg) {
        let prev = match self.book.cursor() {
            Some(c) => c,
            None => {
                self.begin_rebuild(RebuildReason::CursorMisaligned);
                return;
            }
        };
        match (self.continuity)(&prev, &d.cursor) {
            Continuity::Continuous => {
                self.book.apply_delta(
                    d.cursor,
                    &d.bids,
                    &d.asks,
                    d.ingest_seq,
                    d.source_event_time_ns,
                    d.client_receive_time_ns,
                );
                self.applied_delta_count = self.applied_delta_count.saturating_add(1);
            }
            Continuity::StaleOrDuplicate => {}
            Continuity::Gap | Continuity::Inapplicable => {
                self.begin_rebuild(RebuildReason::SequenceGap);
            }
        }
    }

    fn try_become_healthy(&mut self) {
        // Healthy only when buffer empty and applied up to max seen ingest.
        if !self.buffer.is_empty() {
            return;
        }
        let last = self.book.last_ingest_seq;
        let max = self.max_seen_ingest;
        if last.is_some() && last == max {
            self.sm.enter_healthy();
            self.publish_health();
        } else if last.is_some() && max.is_some() {
            // Still catching up — wait for more mailbox messages.
            // If last > max (shouldn't), treat as misaligned.
            if last.unwrap().0 > max.unwrap().0 {
                self.begin_rebuild(RebuildReason::CursorMisaligned);
            }
        } else if last.is_some() && max.is_none() {
            self.sm.enter_healthy();
            self.publish_health();
        }
    }

    fn handle_cmd(&mut self, cmd: BookActorCommand) -> bool {
        match cmd {
            BookActorCommand::Wire(BookWireMsg::Snapshot(s)) => self.on_snapshot(s),
            BookActorCommand::Wire(BookWireMsg::Delta(d)) => self.on_delta(d),
            BookActorCommand::SchemaFail => {
                self.begin_rebuild(RebuildReason::SchemaFail);
            }
            BookActorCommand::Rebuild => {
                self.begin_rebuild(RebuildReason::ExplicitRebuild);
            }
            BookActorCommand::Query(tx) => {
                let _ = tx.send(self.view());
            }
            BookActorCommand::Shutdown => return false,
        }
        true
    }
}

/// Spawn a book actor task. Continuity is provided by the venue adapter.
pub fn spawn_book_actor<C>(
    instrument: VenueInstrumentId,
    cfg: BookActorConfig,
    _continuity: C,
) -> BookActorHandle
where
    C: SequenceContinuity + 'static,
{
    let continuity: ContinuityFn = Arc::new(|prev, next| C::is_continuous(prev, next));
    spawn_book_actor_with_fn(instrument, cfg, continuity)
}

/// Spawn with an explicit continuity function (tests / dynamic adapters).
pub fn spawn_book_actor_with_fn(
    instrument: VenueInstrumentId,
    cfg: BookActorConfig,
    continuity: ContinuityFn,
) -> BookActorHandle {
    // Bounded mailbox: senders are async and simply backpressure when the
    // actor lags (the bridge upstream is fsync-throttled anyway); capacity
    // follows the configured buffering budget.
    let (cmd_tx, mut cmd_rx) = mpsc::channel::<BookActorCommand>(cfg.max_buffer_msgs.max(1));
    let (health_tx, health_rx) = watch::channel(BookHealth::Initializing);

    let mut inner = ActorInner {
        book: LocalBook::new(instrument),
        sm: BookStateMachine::new(),
        cfg,
        continuity,
        buffer: VecDeque::new(),
        max_seen_ingest: None,
        applied_delta_count: 0,
        last_rebuild_reason: None,
        health_tx,
    };
    // Start in Buffering so early deltas are retained.
    inner.sm.enter_buffering();
    inner.publish_health();

    tokio::spawn(async move {
        while let Some(cmd) = cmd_rx.recv().await {
            if !inner.handle_cmd(cmd) {
                break;
            }
        }
    });

    BookActorHandle { cmd_tx, health_rx }
}

/// Run actor to quiescence for a batch of commands (deterministic tests, no spawn race).
///
/// Processes commands synchronously on the caller; still enforces actor-only mutation.
pub struct SyncBookActor {
    inner: ActorInner,
    _health_rx: watch::Receiver<BookHealth>,
}

impl SyncBookActor {
    pub fn new<C>(instrument: VenueInstrumentId, cfg: BookActorConfig, _continuity: C) -> Self
    where
        C: SequenceContinuity + 'static,
    {
        let continuity: ContinuityFn = Arc::new(|prev, next| C::is_continuous(prev, next));
        Self::with_fn(instrument, cfg, continuity)
    }

    pub fn with_fn(
        instrument: VenueInstrumentId,
        cfg: BookActorConfig,
        continuity: ContinuityFn,
    ) -> Self {
        let (health_tx, health_rx) = watch::channel(BookHealth::Initializing);
        let mut inner = ActorInner {
            book: LocalBook::new(instrument),
            sm: BookStateMachine::new(),
            cfg,
            continuity,
            buffer: VecDeque::new(),
            max_seen_ingest: None,
            applied_delta_count: 0,
            last_rebuild_reason: None,
            health_tx,
        };
        inner.sm.enter_buffering();
        inner.publish_health();
        Self {
            inner,
            _health_rx: health_rx,
        }
    }

    pub fn handle(&mut self, cmd: BookActorCommand) {
        let _ = self.inner.handle_cmd(cmd);
    }

    pub fn wire(&mut self, msg: BookWireMsg) {
        self.handle(BookActorCommand::Wire(msg));
    }

    pub fn view(&self) -> BookActorView {
        self.inner.view()
    }

    pub fn health(&self) -> BookHealth {
        self.inner.sm.health()
    }

    pub fn generation(&self) -> BookGeneration {
        self.inner.book.generation()
    }
}
