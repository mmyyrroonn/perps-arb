use crate::paper_public::PaperBookEvent;
use paper_mvp::{BookKey, MonotonicNs};
use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::mem::size_of;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use venue_api::{SocketReceiveStamp, TransportObservation};

pub const CRITICAL_INGRESS_CAPACITY: usize = 4_096;
pub const TRANSPORT_INGRESS_CAPACITY: usize = 65_536;
pub const TRANSPORT_INGRESS_BYTES: usize = 64 * 1024 * 1024;
pub const TRANSPORT_BATCH_MAX: usize = 1_024;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct IngressStamp {
    pub admission_time: MonotonicNs,
    pub ingress_sequence: u64,
}

#[derive(Clone, Debug)]
pub struct IngressEnvelope<T> {
    pub stamp: IngressStamp,
    pub socket_receive: Option<SocketReceiveStamp>,
    pub payload_bytes: usize,
    pub payload: T,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StopRequest {
    pub reason: String,
}

impl StopRequest {
    pub fn new(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
        }
    }
}

#[derive(Clone, Debug)]
pub enum CriticalIngress {
    Book(PaperBookEvent),
    Rebuild { key: BookKey, generation: u64 },
    Fatal(String),
    Tick,
    Stop(StopRequest),
}

pub trait RetainedBytes {
    fn retained_bytes(&self) -> usize;
}

impl RetainedBytes for TransportObservation {
    fn retained_bytes(&self) -> usize {
        size_of::<Self>()
            .saturating_add(self.venue_code.capacity())
            .saturating_add(
                self.instrument
                    .as_ref()
                    .map(String::capacity)
                    .unwrap_or_default(),
            )
            .saturating_add(self.connection_id.capacity())
            .saturating_add(
                self.detail_code
                    .as_ref()
                    .map(String::capacity)
                    .unwrap_or_default(),
            )
    }
}

impl RetainedBytes for CriticalIngress {
    fn retained_bytes(&self) -> usize {
        let owned = match self {
            Self::Book(event) => event
                .bids
                .capacity()
                .saturating_mul(size_of::<paper_mvp::Level>())
                .saturating_add(
                    event
                        .asks
                        .capacity()
                        .saturating_mul(size_of::<paper_mvp::Level>()),
                )
                .saturating_add(event.canonical_identity.capacity()),
            Self::Fatal(reason) => reason.capacity(),
            Self::Stop(request) => request.reason.capacity(),
            Self::Rebuild { .. } | Self::Tick => 0,
        };
        size_of::<Self>().saturating_add(owned)
    }
}

#[derive(Clone)]
pub struct IngressClock {
    state: Arc<Mutex<IngressClockState>>,
}

struct IngressClockState {
    started: Instant,
    next_sequence: u64,
    last_ns: u64,
}

impl IngressClock {
    pub fn new(started: Instant) -> Self {
        Self {
            state: Arc::new(Mutex::new(IngressClockState {
                started,
                next_sequence: 1,
                last_ns: 0,
            })),
        }
    }

    pub fn stamp(&self) -> IngressStamp {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let elapsed = u64::try_from(state.started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        let admission_time = MonotonicNs(elapsed.max(state.last_ns));
        let ingress_sequence = state.next_sequence;
        state.next_sequence = state.next_sequence.saturating_add(1);
        state.last_ns = admission_time.0;
        IngressStamp {
            admission_time,
            ingress_sequence,
        }
    }

    pub fn now(&self) -> MonotonicNs {
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        MonotonicNs(
            u64::try_from(state.started.elapsed().as_nanos())
                .unwrap_or(u64::MAX)
                .max(state.last_ns),
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IngressLimits {
    pub critical_items: usize,
    pub transport_items: usize,
    pub transport_bytes: usize,
    pub transport_batch_max: usize,
}

impl Default for IngressLimits {
    fn default() -> Self {
        Self {
            critical_items: CRITICAL_INGRESS_CAPACITY,
            transport_items: TRANSPORT_INGRESS_CAPACITY,
            transport_bytes: TRANSPORT_INGRESS_BYTES,
            transport_batch_max: TRANSPORT_BATCH_MAX,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IngressLane {
    Critical,
    Transport,
    Coordinator,
}

impl IngressLane {
    fn as_str(self) -> &'static str {
        match self {
            Self::Critical => "critical",
            Self::Transport => "transport",
            Self::Coordinator => "coordinator",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IngressFailureReason {
    ItemCapacity,
    ByteCapacity,
    ChannelClosed,
    DuplicateSequence,
    MissingSequence,
    TimeRegression,
}

impl IngressFailureReason {
    fn as_str(self) -> &'static str {
        match self {
            Self::ItemCapacity => "item_capacity",
            Self::ByteCapacity => "byte_capacity",
            Self::ChannelClosed => "channel_closed",
            Self::DuplicateSequence => "duplicate_sequence",
            Self::MissingSequence => "missing_sequence",
            Self::TimeRegression => "time_regression",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IngressFailure {
    pub lane: IngressLane,
    pub reason: IngressFailureReason,
    pub depth_items: usize,
    pub depth_bytes: usize,
    pub high_water_items: usize,
    pub high_water_bytes: usize,
    pub enqueued_total: u64,
    pub drained_total: u64,
    pub rejected_total: u64,
    pub producer_rate_1s: u64,
    pub producer_rate_1m: u64,
    pub drain_rate_1s: u64,
    pub drain_rate_1m: u64,
    pub oldest_age_ns: Option<u64>,
    pub expected_sequence: Option<u64>,
    pub observed_sequence: Option<u64>,
}

impl fmt::Display for IngressFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "paper ingress fatal lane={} reason={} depth_items={} depth_bytes={} high_water_items={} high_water_bytes={} enqueued_total={} drained_total={} rejected_total={} producer_rate_1s={} producer_rate_1m={} drain_rate_1s={} drain_rate_1m={} oldest_age_ns={} expected_sequence={} observed_sequence={}",
            self.lane.as_str(),
            self.reason.as_str(),
            self.depth_items,
            self.depth_bytes,
            self.high_water_items,
            self.high_water_bytes,
            self.enqueued_total,
            self.drained_total,
            self.rejected_total,
            self.producer_rate_1s,
            self.producer_rate_1m,
            self.drain_rate_1s,
            self.drain_rate_1m,
            self.oldest_age_ns
                .map(|value| value.to_string())
                .unwrap_or_else(|| "none".to_owned()),
            self.expected_sequence
                .map(|value| value.to_string())
                .unwrap_or_else(|| "none".to_owned()),
            self.observed_sequence
                .map(|value| value.to_string())
                .unwrap_or_else(|| "none".to_owned()),
        )
    }
}

impl std::error::Error for IngressFailure {}

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct IngressLaneSnapshot {
    pub current_items: usize,
    pub current_bytes: usize,
    pub high_water_items: usize,
    pub high_water_bytes: usize,
    pub enqueued_total: u64,
    pub drained_total: u64,
    pub rejected_total: u64,
    pub producer_rate_1s: u64,
    pub producer_rate_1m: u64,
    pub drain_rate_1s: u64,
    pub drain_rate_1m: u64,
    pub oldest_age_ns: Option<u64>,
    pub by_event_kind: BTreeMap<String, u64>,
    pub by_venue: BTreeMap<String, u64>,
    pub last_batch_size: usize,
    pub max_batch_size: usize,
    pub last_drain_duration_ns: u64,
    pub max_drain_duration_ns: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct IngressHealthSnapshot {
    pub critical: IngressLaneSnapshot,
    pub transport: IngressLaneSnapshot,
}

#[derive(Clone)]
pub struct IngressHealth {
    state: Arc<Mutex<IngressHealthState>>,
}

#[derive(Default)]
struct IngressHealthState {
    critical: LaneHealthState,
    transport: LaneHealthState,
    fatal: Option<String>,
}

#[derive(Default)]
struct LaneHealthState {
    current_items: usize,
    current_bytes: usize,
    high_water_items: usize,
    high_water_bytes: usize,
    enqueued_total: u64,
    drained_total: u64,
    rejected_total: u64,
    queued: VecDeque<QueuedHealth>,
    producer_samples: VecDeque<(u64, MonotonicNs)>,
    drain_samples: VecDeque<(u64, MonotonicNs)>,
    by_event_kind: BTreeMap<String, u64>,
    by_venue: BTreeMap<String, u64>,
    last_batch_size: usize,
    max_batch_size: usize,
    last_drain_duration_ns: u64,
    max_drain_duration_ns: u64,
}

struct QueuedHealth {
    sequence: u64,
    admission_time: MonotonicNs,
    bytes: usize,
}

impl IngressHealth {
    fn new() -> Self {
        Self {
            state: Arc::new(Mutex::new(IngressHealthState::default())),
        }
    }

    pub fn snapshot(&self, now: MonotonicNs) -> IngressHealthSnapshot {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        IngressHealthSnapshot {
            critical: lane_snapshot(&mut state.critical, now),
            transport: lane_snapshot(&mut state.transport, now),
        }
    }

    pub fn fatal_diagnostic(&self) -> Option<String> {
        self.state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .fatal
            .clone()
    }

    fn latch_failure(&self, failure: &IngressFailure) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if state.fatal.is_none() {
            state.fatal = Some(failure.to_string());
        }
    }

    fn record_enqueue(
        &self,
        lane: IngressLane,
        envelope: &IngressEnvelope<impl Sized>,
        kind: String,
        venue: String,
    ) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let lane = lane_state(&mut state, lane);
        record_lane_enqueue(lane, envelope, kind, venue);
    }

    fn reserve_transport(
        &self,
        envelope: &IngressEnvelope<TransportObservation>,
        kind: String,
        venue: String,
        limits: IngressLimits,
    ) -> Result<(), Box<IngressFailure>> {
        let result = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            let lane = &mut state.transport;
            let reason = if lane.current_items >= limits.transport_items {
                Some(IngressFailureReason::ItemCapacity)
            } else if lane.current_bytes.saturating_add(envelope.payload_bytes)
                > limits.transport_bytes
            {
                Some(IngressFailureReason::ByteCapacity)
            } else {
                None
            };
            if let Some(reason) = reason {
                lane.rejected_total = lane.rejected_total.saturating_add(1);
                Err(Box::new(failure_from_lane(
                    IngressLane::Transport,
                    reason,
                    lane,
                    envelope.stamp.admission_time,
                )))
            } else {
                record_lane_enqueue(lane, envelope, kind, venue);
                Ok(())
            }
        };
        if let Err(failure) = &result {
            self.latch_failure(failure);
        }
        result
    }

    fn rollback_enqueue(&self, lane: IngressLane, sequence: u64, kind: &str, venue: &str) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let lane = lane_state(&mut state, lane);
        if let Some(index) = lane
            .queued
            .iter()
            .position(|queued| queued.sequence == sequence)
        {
            let queued = lane.queued.remove(index).expect("located queued health");
            lane.current_items = lane.current_items.saturating_sub(1);
            lane.current_bytes = lane.current_bytes.saturating_sub(queued.bytes);
            lane.enqueued_total = lane.enqueued_total.saturating_sub(1);
            decrement_count(&mut lane.by_event_kind, kind);
            decrement_count(&mut lane.by_venue, venue);
        }
        if let Some(index) = lane
            .producer_samples
            .iter()
            .position(|sample| sample.0 == sequence)
        {
            lane.producer_samples.remove(index);
        }
    }

    fn reject(
        &self,
        lane: IngressLane,
        reason: IngressFailureReason,
        now: MonotonicNs,
    ) -> IngressFailure {
        let failure = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            let lane_state = lane_state(&mut state, lane);
            lane_state.rejected_total = lane_state.rejected_total.saturating_add(1);
            failure_from_lane(lane, reason, lane_state, now)
        };
        self.latch_failure(&failure);
        failure
    }

    fn record_drain<T>(
        &self,
        lane: IngressLane,
        envelopes: &[IngressEnvelope<T>],
        now: MonotonicNs,
        duration: Duration,
    ) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let lane = lane_state(&mut state, lane);
        for envelope in envelopes {
            if let Some(index) = lane
                .queued
                .iter()
                .position(|queued| queued.sequence == envelope.stamp.ingress_sequence)
            {
                let queued = lane.queued.remove(index).expect("located queued health");
                lane.current_items = lane.current_items.saturating_sub(1);
                lane.current_bytes = lane.current_bytes.saturating_sub(queued.bytes);
            }
            lane.drained_total = lane.drained_total.saturating_add(1);
            lane.drain_samples
                .push_back((envelope.stamp.ingress_sequence, now));
        }
        let batch_size = envelopes.len();
        lane.last_batch_size = batch_size;
        lane.max_batch_size = lane.max_batch_size.max(batch_size);
        let duration_ns = u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX);
        lane.last_drain_duration_ns = duration_ns;
        lane.max_drain_duration_ns = lane.max_drain_duration_ns.max(duration_ns);
    }
}

fn decrement_count(counts: &mut BTreeMap<String, u64>, key: &str) {
    let remove = if let Some(count) = counts.get_mut(key) {
        *count = count.saturating_sub(1);
        *count == 0
    } else {
        false
    };
    if remove {
        counts.remove(key);
    }
}

fn record_lane_enqueue<T>(
    lane: &mut LaneHealthState,
    envelope: &IngressEnvelope<T>,
    kind: String,
    venue: String,
) {
    lane.current_items = lane.current_items.saturating_add(1);
    lane.current_bytes = lane.current_bytes.saturating_add(envelope.payload_bytes);
    lane.high_water_items = lane.high_water_items.max(lane.current_items);
    lane.high_water_bytes = lane.high_water_bytes.max(lane.current_bytes);
    lane.enqueued_total = lane.enqueued_total.saturating_add(1);
    lane.queued.push_back(QueuedHealth {
        sequence: envelope.stamp.ingress_sequence,
        admission_time: envelope.stamp.admission_time,
        bytes: envelope.payload_bytes,
    });
    lane.producer_samples.push_back((
        envelope.stamp.ingress_sequence,
        envelope.stamp.admission_time,
    ));
    *lane.by_event_kind.entry(kind).or_default() += 1;
    *lane.by_venue.entry(venue).or_default() += 1;
}

fn lane_state(state: &mut IngressHealthState, lane: IngressLane) -> &mut LaneHealthState {
    match lane {
        IngressLane::Critical => &mut state.critical,
        IngressLane::Transport => &mut state.transport,
        IngressLane::Coordinator => unreachable!("coordinator has no physical queue health"),
    }
}

fn prune_samples(samples: &mut VecDeque<(u64, MonotonicNs)>, now: MonotonicNs) {
    let minute_ago = now.0.saturating_sub(60_000_000_000);
    samples.retain(|sample| sample.1 .0 >= minute_ago);
}

fn rolling_counts(samples: &VecDeque<(u64, MonotonicNs)>, now: MonotonicNs) -> (u64, u64) {
    let second_ago = now.0.saturating_sub(1_000_000_000);
    let one_second = samples
        .iter()
        .filter(|sample| sample.1 .0 >= second_ago)
        .count();
    (
        u64::try_from(one_second).unwrap_or(u64::MAX),
        u64::try_from(samples.len()).unwrap_or(u64::MAX),
    )
}

fn lane_snapshot(lane: &mut LaneHealthState, now: MonotonicNs) -> IngressLaneSnapshot {
    prune_samples(&mut lane.producer_samples, now);
    prune_samples(&mut lane.drain_samples, now);
    let (producer_rate_1s, producer_rate_1m) = rolling_counts(&lane.producer_samples, now);
    let (drain_rate_1s, drain_rate_1m) = rolling_counts(&lane.drain_samples, now);
    IngressLaneSnapshot {
        current_items: lane.current_items,
        current_bytes: lane.current_bytes,
        high_water_items: lane.high_water_items,
        high_water_bytes: lane.high_water_bytes,
        enqueued_total: lane.enqueued_total,
        drained_total: lane.drained_total,
        rejected_total: lane.rejected_total,
        producer_rate_1s,
        producer_rate_1m,
        drain_rate_1s,
        drain_rate_1m,
        oldest_age_ns: lane
            .queued
            .iter()
            .map(|queued| queued.admission_time)
            .min()
            .map(|oldest| now.saturating_elapsed_since(oldest).0),
        by_event_kind: lane.by_event_kind.clone(),
        by_venue: lane.by_venue.clone(),
        last_batch_size: lane.last_batch_size,
        max_batch_size: lane.max_batch_size,
        last_drain_duration_ns: lane.last_drain_duration_ns,
        max_drain_duration_ns: lane.max_drain_duration_ns,
    }
}

fn failure_from_lane(
    lane: IngressLane,
    reason: IngressFailureReason,
    health: &mut LaneHealthState,
    now: MonotonicNs,
) -> IngressFailure {
    let snapshot = lane_snapshot(health, now);
    IngressFailure {
        lane,
        reason,
        depth_items: snapshot.current_items,
        depth_bytes: snapshot.current_bytes,
        high_water_items: snapshot.high_water_items,
        high_water_bytes: snapshot.high_water_bytes,
        enqueued_total: snapshot.enqueued_total,
        drained_total: snapshot.drained_total,
        rejected_total: snapshot.rejected_total,
        producer_rate_1s: snapshot.producer_rate_1s,
        producer_rate_1m: snapshot.producer_rate_1m,
        drain_rate_1s: snapshot.drain_rate_1s,
        drain_rate_1m: snapshot.drain_rate_1m,
        oldest_age_ns: snapshot.oldest_age_ns,
        expected_sequence: None,
        observed_sequence: None,
    }
}

#[derive(Clone)]
pub struct IngressSenders {
    pub clock: IngressClock,
    pub critical: CriticalIngressSender,
    pub transport: TransportIngressSender,
}

pub struct IngressReceivers {
    pub critical: CriticalIngressReceiver,
    pub transport: TransportIngressReceiver,
}

#[derive(Clone)]
pub struct CriticalIngressSender {
    sender: mpsc::Sender<IngressEnvelope<CriticalIngress>>,
    clock: IngressClock,
    health: IngressHealth,
}

struct CriticalSendGuard {
    health: IngressHealth,
    admission_time: MonotonicNs,
    armed: bool,
}

impl Drop for CriticalSendGuard {
    fn drop(&mut self) {
        if self.armed {
            self.health.reject(
                IngressLane::Critical,
                IngressFailureReason::MissingSequence,
                self.admission_time,
            );
        }
    }
}

impl CriticalIngressSender {
    pub async fn send(
        &self,
        payload: CriticalIngress,
    ) -> Result<IngressStamp, Box<IngressFailure>> {
        self.send_with_socket(payload, None).await
    }

    pub async fn send_with_socket(
        &self,
        payload: CriticalIngress,
        socket_receive: Option<SocketReceiveStamp>,
    ) -> Result<IngressStamp, Box<IngressFailure>> {
        let stamp = self.clock.stamp();
        let mut pending = CriticalSendGuard {
            health: self.health.clone(),
            admission_time: stamp.admission_time,
            armed: true,
        };
        let envelope = IngressEnvelope {
            stamp,
            socket_receive,
            payload_bytes: payload.retained_bytes(),
            payload,
        };
        let permit = match self.sender.reserve().await {
            Ok(permit) => permit,
            Err(_) => {
                pending.armed = false;
                return Err(Box::new(self.health.reject(
                    IngressLane::Critical,
                    IngressFailureReason::ChannelClosed,
                    stamp.admission_time,
                )));
            }
        };
        let (kind, venue) = critical_labels(&envelope.payload);
        self.health
            .record_enqueue(IngressLane::Critical, &envelope, kind, venue);
        permit.send(envelope);
        pending.armed = false;
        Ok(stamp)
    }
}

#[derive(Clone)]
pub struct TransportIngressSender {
    sender: mpsc::Sender<IngressEnvelope<TransportObservation>>,
    clock: IngressClock,
    health: IngressHealth,
    limits: IngressLimits,
}

impl TransportIngressSender {
    pub fn try_send(
        &self,
        payload: TransportObservation,
    ) -> Result<IngressStamp, Box<IngressFailure>> {
        let stamp = self.clock.stamp();
        let payload_bytes = payload.retained_bytes();
        let socket_receive = payload.receive;
        let kind = format!("{:?}", payload.kind);
        let venue = payload.venue_code.clone();
        let envelope = IngressEnvelope {
            stamp,
            socket_receive,
            payload_bytes,
            payload,
        };
        self.health
            .reserve_transport(&envelope, kind, venue, self.limits)?;
        match self.sender.try_send(envelope) {
            Ok(()) => Ok(stamp),
            Err(error) => {
                let (reason, envelope) = match error {
                    mpsc::error::TrySendError::Full(envelope) => {
                        (IngressFailureReason::ItemCapacity, envelope)
                    }
                    mpsc::error::TrySendError::Closed(envelope) => {
                        (IngressFailureReason::ChannelClosed, envelope)
                    }
                };
                let kind = format!("{:?}", envelope.payload.kind);
                let venue = envelope.payload.venue_code.clone();
                self.health.rollback_enqueue(
                    IngressLane::Transport,
                    envelope.stamp.ingress_sequence,
                    &kind,
                    &venue,
                );
                Err(Box::new(self.health.reject(
                    IngressLane::Transport,
                    reason,
                    stamp.admission_time,
                )))
            }
        }
    }
}

pub struct CriticalIngressReceiver {
    receiver: mpsc::Receiver<IngressEnvelope<CriticalIngress>>,
    health: IngressHealth,
    clock: IngressClock,
}

impl CriticalIngressReceiver {
    pub async fn recv(&mut self) -> Option<IngressEnvelope<CriticalIngress>> {
        let envelope = self.receiver.recv().await?;
        let started = Instant::now();
        self.health.record_drain(
            IngressLane::Critical,
            std::slice::from_ref(&envelope),
            self.clock.now(),
            started.elapsed(),
        );
        Some(envelope)
    }

    pub fn try_recv(
        &mut self,
    ) -> Result<IngressEnvelope<CriticalIngress>, mpsc::error::TryRecvError> {
        let started = Instant::now();
        let envelope = self.receiver.try_recv()?;
        self.health.record_drain(
            IngressLane::Critical,
            std::slice::from_ref(&envelope),
            self.clock.now(),
            started.elapsed(),
        );
        Ok(envelope)
    }
}

pub struct TransportIngressReceiver {
    receiver: mpsc::Receiver<IngressEnvelope<TransportObservation>>,
    health: IngressHealth,
    clock: IngressClock,
    batch_max: usize,
}

pub struct TransportBatchReceiver {
    receiver: mpsc::Receiver<BufferedTransportBatch>,
    health: IngressHealth,
    clock: IngressClock,
}

struct BufferedTransportBatch {
    envelopes: Vec<IngressEnvelope<TransportObservation>>,
    drain_duration: Duration,
}

impl TransportBatchReceiver {
    pub async fn recv_batch(&mut self) -> Option<Vec<IngressEnvelope<TransportObservation>>> {
        let batch = self.receiver.recv().await?;
        self.health.record_drain(
            IngressLane::Transport,
            &batch.envelopes,
            self.clock.now(),
            batch.drain_duration,
        );
        Some(batch.envelopes)
    }
}

pub fn spawn_transport_batch_drainer(
    mut receiver: TransportIngressReceiver,
) -> (TransportBatchReceiver, tokio::task::JoinHandle<()>) {
    let health = receiver.health.clone();
    let clock = receiver.clock.clone();
    let (sender, batches) = mpsc::channel(1);
    let task = tokio::spawn(async move {
        while let Some(batch) = receiver.recv_batch_unaccounted().await {
            if sender.send(batch).await.is_err() {
                break;
            }
        }
    });
    (
        TransportBatchReceiver {
            receiver: batches,
            health,
            clock,
        },
        task,
    )
}

impl TransportIngressReceiver {
    pub async fn recv_batch(&mut self) -> Option<Vec<IngressEnvelope<TransportObservation>>> {
        let batch = self.recv_batch_unaccounted().await?;
        self.health.record_drain(
            IngressLane::Transport,
            &batch.envelopes,
            self.clock.now(),
            batch.drain_duration,
        );
        Some(batch.envelopes)
    }

    async fn recv_batch_unaccounted(&mut self) -> Option<BufferedTransportBatch> {
        let first = self.receiver.recv().await?;
        let started = Instant::now();
        let mut batch = Vec::with_capacity(self.batch_max.min(16));
        batch.push(first);
        while batch.len() < self.batch_max {
            match self.receiver.try_recv() {
                Ok(envelope) => batch.push(envelope),
                Err(mpsc::error::TryRecvError::Empty | mpsc::error::TryRecvError::Disconnected) => {
                    break;
                }
            }
        }
        Some(BufferedTransportBatch {
            envelopes: batch,
            drain_duration: started.elapsed(),
        })
    }

    pub fn try_recv_batch(
        &mut self,
    ) -> Result<Vec<IngressEnvelope<TransportObservation>>, mpsc::error::TryRecvError> {
        let batch = self.try_recv_batch_unaccounted()?;
        self.health.record_drain(
            IngressLane::Transport,
            &batch.envelopes,
            self.clock.now(),
            batch.drain_duration,
        );
        Ok(batch.envelopes)
    }

    fn try_recv_batch_unaccounted(
        &mut self,
    ) -> Result<BufferedTransportBatch, mpsc::error::TryRecvError> {
        let first = self.receiver.try_recv()?;
        let started = Instant::now();
        let mut batch = Vec::with_capacity(self.batch_max.min(16));
        batch.push(first);
        while batch.len() < self.batch_max {
            match self.receiver.try_recv() {
                Ok(envelope) => batch.push(envelope),
                Err(mpsc::error::TryRecvError::Empty | mpsc::error::TryRecvError::Disconnected) => {
                    break;
                }
            }
        }
        Ok(BufferedTransportBatch {
            envelopes: batch,
            drain_duration: started.elapsed(),
        })
    }
}

pub fn ingress_lanes(clock: IngressClock) -> (IngressSenders, IngressReceivers, IngressHealth) {
    ingress_lanes_with_limits(clock, IngressLimits::default())
}

pub fn stamped_critical(
    clock: &IngressClock,
    payload: CriticalIngress,
) -> IngressEnvelope<CriticalIngress> {
    let stamp = clock.stamp();
    IngressEnvelope {
        stamp,
        socket_receive: None,
        payload_bytes: payload.retained_bytes(),
        payload,
    }
}

pub fn ingress_lanes_with_limits(
    clock: IngressClock,
    limits: IngressLimits,
) -> (IngressSenders, IngressReceivers, IngressHealth) {
    assert!(limits.critical_items > 0);
    assert!(limits.transport_items > 0);
    assert!(limits.transport_bytes > 0);
    assert!(limits.transport_batch_max > 0);
    let health = IngressHealth::new();
    let (critical_tx, critical_rx) = mpsc::channel(limits.critical_items);
    let (transport_tx, transport_rx) = mpsc::channel(limits.transport_items);
    (
        IngressSenders {
            clock: clock.clone(),
            critical: CriticalIngressSender {
                sender: critical_tx,
                clock: clock.clone(),
                health: health.clone(),
            },
            transport: TransportIngressSender {
                sender: transport_tx,
                clock: clock.clone(),
                health: health.clone(),
                limits,
            },
        },
        IngressReceivers {
            critical: CriticalIngressReceiver {
                receiver: critical_rx,
                health: health.clone(),
                clock: clock.clone(),
            },
            transport: TransportIngressReceiver {
                receiver: transport_rx,
                health: health.clone(),
                clock,
                batch_max: limits.transport_batch_max,
            },
        },
        health,
    )
}

fn critical_labels(payload: &CriticalIngress) -> (String, String) {
    match payload {
        CriticalIngress::Book(event) => ("book".to_owned(), format!("{:?}", event.key.venue)),
        CriticalIngress::Rebuild { key, .. } => ("rebuild".to_owned(), format!("{:?}", key.venue)),
        CriticalIngress::Fatal(_) => ("fatal".to_owned(), "system".to_owned()),
        CriticalIngress::Tick => ("tick".to_owned(), "system".to_owned()),
        CriticalIngress::Stop(_) => ("stop".to_owned(), "system".to_owned()),
    }
}

#[derive(Clone, Debug)]
pub enum IngressPayload {
    Critical(CriticalIngress),
    Transport(TransportObservation),
}

#[derive(Clone, Debug)]
pub struct OrderedIngress {
    pub stamp: IngressStamp,
    pub socket_receive: Option<SocketReceiveStamp>,
    pub payload_bytes: usize,
    pub payload: IngressPayload,
}

#[derive(Default)]
pub struct IngressCoordinator {
    pending: BTreeMap<u64, OrderedIngress>,
    next_sequence: u64,
    last_admission_time: Option<MonotonicNs>,
}

impl IngressCoordinator {
    pub fn new() -> Self {
        Self {
            pending: BTreeMap::new(),
            next_sequence: 1,
            last_admission_time: None,
        }
    }

    pub fn push_critical(
        &mut self,
        envelope: IngressEnvelope<CriticalIngress>,
    ) -> Result<Vec<OrderedIngress>, Box<IngressFailure>> {
        self.push(OrderedIngress {
            stamp: envelope.stamp,
            socket_receive: envelope.socket_receive,
            payload_bytes: envelope.payload_bytes,
            payload: IngressPayload::Critical(envelope.payload),
        })
    }

    pub fn push_transport_batch(
        &mut self,
        batch: Vec<IngressEnvelope<TransportObservation>>,
    ) -> Result<Vec<OrderedIngress>, Box<IngressFailure>> {
        let mut ready = Vec::new();
        for envelope in batch {
            ready.extend(self.push(OrderedIngress {
                stamp: envelope.stamp,
                socket_receive: envelope.socket_receive,
                payload_bytes: envelope.payload_bytes,
                payload: IngressPayload::Transport(envelope.payload),
            })?);
        }
        Ok(ready)
    }

    pub fn finish_through(&self, stop_sequence: u64) -> Result<(), Box<IngressFailure>> {
        if self.next_sequence <= stop_sequence {
            return Err(Box::new(coordinator_failure(
                IngressFailureReason::MissingSequence,
                Some(self.next_sequence),
                self.pending
                    .range(self.next_sequence..=stop_sequence)
                    .next()
                    .map(|(sequence, _)| *sequence)
                    .or(Some(stop_sequence)),
            )));
        }
        Ok(())
    }

    fn push(&mut self, event: OrderedIngress) -> Result<Vec<OrderedIngress>, Box<IngressFailure>> {
        let sequence = event.stamp.ingress_sequence;
        if sequence < self.next_sequence || self.pending.contains_key(&sequence) {
            return Err(Box::new(coordinator_failure(
                IngressFailureReason::DuplicateSequence,
                Some(self.next_sequence),
                Some(sequence),
            )));
        }
        self.pending.insert(sequence, event);
        let mut ready = Vec::new();
        while let Some(event) = self.pending.remove(&self.next_sequence) {
            if self
                .last_admission_time
                .is_some_and(|last| event.stamp.admission_time < last)
            {
                return Err(Box::new(coordinator_failure(
                    IngressFailureReason::TimeRegression,
                    Some(self.next_sequence),
                    Some(event.stamp.ingress_sequence),
                )));
            }
            self.last_admission_time = Some(event.stamp.admission_time);
            self.next_sequence = self.next_sequence.saturating_add(1);
            ready.push(event);
        }
        Ok(ready)
    }
}

fn coordinator_failure(
    reason: IngressFailureReason,
    expected_sequence: Option<u64>,
    observed_sequence: Option<u64>,
) -> IngressFailure {
    IngressFailure {
        lane: IngressLane::Coordinator,
        reason,
        depth_items: 0,
        depth_bytes: 0,
        high_water_items: 0,
        high_water_bytes: 0,
        enqueued_total: 0,
        drained_total: 0,
        rejected_total: 0,
        producer_rate_1s: 0,
        producer_rate_1m: 0,
        drain_rate_1s: 0,
        drain_rate_1m: 0,
        oldest_age_ns: None,
        expected_sequence,
        observed_sequence,
    }
}
