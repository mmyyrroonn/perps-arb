//! Single ingress coordinator: total-orders inputs, fsyncs RawEventLog, then publishes.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use core_domain::{stable_payload_hash, IngestSeq};
use storage::sqlite::{idempotency, outbox};
use storage::{DerivedStore, IngressIdempotencyRow, RawEventLog, StorageError};

use crate::clock::{MonotonicClock, RunMonotonicClock, SystemWallClock, WallClock};
use crate::envelope::{
    decode_activation, encode_activation, encode_generic_v3, validate_stage_mono_order,
    EnvelopeError, EventSourceMeta, KIND_ACTIVATION, RAW_ENVELOPE_SCHEMA as ENVELOPE_SCHEMA,
};

/// Schema version for the market-data raw payload envelope (v3 transport evidence).
pub const RAW_ENVELOPE_SCHEMA: u16 = ENVELOPE_SCHEMA;

/// Assigned timing / sequence metadata for a durable ingress.
///
/// `receive_*` fields are **ingress publish** times (assigned under the single-writer
/// lock immediately before RawEventLog fsync). They are distinct from
/// [`EventSourceMeta::socket_receive`] (pre-parse socket stamp).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AssignedMeta {
    pub ingest_seq: IngestSeq,
    /// Ingress publish wall UTC ns (not socket receive).
    pub receive_wall_time_utc_ns: i128,
    /// Ingress publish monotonic ns (not socket receive).
    pub receive_monotonic_ns: u128,
}

/// Generic external raw input (book tick, FX, health, config, timer, …).
///
/// Adapters/FX/timer never assign global `ingest_seq`; only this coordinator does.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RawInput {
    pub schema_version: u16,
    pub payload: Vec<u8>,
    /// Optional source identity persisted in the durable envelope.
    pub source: EventSourceMeta,
}

impl RawInput {
    /// Construct a payload-only input (empty source meta).
    pub fn new(schema_version: u16, payload: impl Into<Vec<u8>>) -> Self {
        Self {
            schema_version,
            payload: payload.into(),
            source: EventSourceMeta::default(),
        }
    }
}

/// Activation raw input carrying an idempotency `request_id`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActivationRawInput {
    pub request_id: Vec<u8>,
    pub schema_version: u16,
    pub payload: Vec<u8>,
}

/// Crash-injection points for the activation delivery matrix (v6).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActivationCrashPoint {
    /// Full durable path (no injection).
    None,
    /// After outbox commit, before RawEventLog append/fsync.
    BeforeFsync,
    /// After raw fsync, before `ingress_idempotency` mapping.
    AfterFsyncBeforeMapping,
    /// After mapping row is durable, before outbox `Delivered`.
    AfterMappingBeforeDelivered,
}

/// Ingress coordinator errors (fail closed).
#[derive(Debug, thiserror::Error)]
pub enum IngressError {
    #[error("determinism violation: same request_id, different payload")]
    DeterminismViolation,

    #[error("storage error: {0}")]
    Storage(#[from] StorageError),

    #[error("ingress mutex poisoned")]
    Poisoned,

    #[error("invalid activation envelope: {0}")]
    InvalidEnvelope(&'static str),

    #[error("transport evidence invalid: {0}")]
    TransportEvidence(#[from] EnvelopeError),

    #[error("injected crash at {0:?}")]
    CrashInjected(ActivationCrashPoint),

    /// The shared group-commit append failed before durability; every waiter
    /// in the batch receives this with the underlying storage error text.
    #[error("group-commit append failed: {0}")]
    BatchStorage(String),
}

pub type IngressResult<T> = Result<T, IngressError>;

type PublishFn = Arc<dyn Fn(AssignedMeta, &[u8]) + Send + Sync>;

struct Inner {
    log: RawEventLog,
    derived: DerivedStore,
    data_dir: PathBuf,
    wall: Arc<dyn WallClock>,
    mono: Arc<dyn MonotonicClock>,
    subscribers: Vec<PublishFn>,
}

/// One queued generic ingest awaiting the group-commit flush.
struct PendingIngest {
    input: RawInput,
    ack: tokio::sync::oneshot::Sender<IngressResult<AssignedMeta>>,
}

/// Single-writer ingress: serializes seq + clocks, fsyncs, then publishes.
///
/// Uses `std::sync::Mutex` so assignment is strictly single-threaded; fsync is
/// blocking I/O and must not be interleaved with other assigns.
///
/// Generic ingests group-commit: concurrent callers enqueue, one leader drains
/// the queue and persists the whole batch with a single fsync
/// ([`RawEventLog::append_batch_fsync`]), then publishes and acks in sequence
/// order. Under no contention a batch is a single event, identical to the old
/// per-event path.
pub struct IngressCoordinator {
    inner: Mutex<Inner>,
    pending: Mutex<Vec<PendingIngest>>,
    /// Leader election for batch flushes (fair async queueing).
    flush: tokio::sync::Mutex<()>,
}

impl IngressCoordinator {
    /// Open raw log + derived store under `data_dir`, rebuild idempotency from raw.
    pub fn open(data_dir: &Path) -> IngressResult<Self> {
        Self::open_with_clocks(
            data_dir,
            Arc::new(SystemWallClock),
            Arc::new(RunMonotonicClock::new()),
        )
    }

    /// Open with injectable clocks (tests).
    pub fn open_with_clocks(
        data_dir: &Path,
        wall: Arc<dyn WallClock>,
        mono: Arc<dyn MonotonicClock>,
    ) -> IngressResult<Self> {
        // RawEventLog owns durable creation of a missing data-dir chain under
        // its cross-process bootstrap lock. Pre-creating it here would turn an
        // unsynced directory into the bootstrap authority boundary.
        let log = RawEventLog::open(data_dir)?;
        let derived_path = data_dir.join("derived.db");
        let derived = DerivedStore::open(&derived_path)?;

        let mut inner = Inner {
            log,
            derived,
            data_dir: data_dir.to_path_buf(),
            wall,
            mono,
            subscribers: Vec::new(),
        };
        rebuild_idempotency_from_raw(&mut inner)?;

        Ok(Self {
            inner: Mutex::new(inner),
            pending: Mutex::new(Vec::new()),
            flush: tokio::sync::Mutex::new(()),
        })
    }

    /// Register a subscriber invoked only after durable RawEventLog fsync.
    pub fn with_subscriber<F>(self, f: F) -> Self
    where
        F: Fn(AssignedMeta, &[u8]) + Send + Sync + 'static,
    {
        {
            let mut g = self.inner.lock().expect("ingress mutex");
            g.subscribers.push(Arc::new(f));
        }
        self
    }

    /// Highest durable ingest seq (0 if empty).
    pub fn last_valid_seq(&self) -> IngestSeq {
        let g = self.inner.lock().expect("ingress mutex");
        g.log.last_valid_seq()
    }

    fn lock(&self) -> IngressResult<std::sync::MutexGuard<'_, Inner>> {
        self.inner.lock().map_err(|_| IngressError::Poisoned)
    }

    /// Ingest a generic external input: assign meta → fsync raw → publish.
    ///
    /// Clocks are assigned under the single-writer lock and persisted inside the
    /// durable envelope before subscribers observe the event.
    ///
    /// Transport evidence on [`RawInput::source`] (socket stamp, parse_done mono,
    /// generation, raw hash) is carried through unchanged. Ingress assigns only
    /// publish wall/mono. Monotonic stage order is enforced:
    /// `socket_receive_mono <= parse_done_mono <= ingress_publish_mono`.
    ///
    /// Group commit: concurrent callers are drained by one leader and made
    /// durable with a single batched fsync; assignment, publish, and ack all
    /// follow enqueue order. A caller cancelled after enqueueing may still
    /// have its event durably logged and published (previously a caller
    /// cancelled while waiting on the writer lock was simply never logged).
    pub async fn ingest(&self, input: RawInput) -> IngressResult<AssignedMeta> {
        let (ack, done) = tokio::sync::oneshot::channel();
        match self.pending.lock() {
            Ok(mut queue) => queue.push(PendingIngest { input, ack }),
            Err(_) => return Err(IngressError::Poisoned),
        }
        {
            // Become (or wait for) the flush leader. A previous leader may
            // already have flushed this request; flushing an empty queue is a
            // no-op. Blocking fsync happens under both locks, matching the
            // pre-batching blocking profile.
            let _leader = self.flush.lock().await;
            self.flush_pending();
        }
        done.await.unwrap_or(Err(IngressError::Poisoned))
    }

    /// Drain and durably commit every queued generic ingest as one batch.
    fn flush_pending(&self) {
        let batch = match self.pending.lock() {
            Ok(mut queue) => std::mem::take(&mut *queue),
            Err(_) => return,
        };
        if batch.is_empty() {
            return;
        }
        let mut g = match self.lock() {
            Ok(g) => g,
            Err(_) => {
                for request in batch {
                    let _ = request.ack.send(Err(IngressError::Poisoned));
                }
                return;
            }
        };
        // Stage 1: assign clocks in enqueue order; validate + encode. Requests
        // that fail validation ack their error and drop out of the batch.
        struct Staged {
            ack: tokio::sync::oneshot::Sender<IngressResult<AssignedMeta>>,
            payload: Vec<u8>,
            wall: i128,
            mono: u128,
            schema: u16,
            envelope: Vec<u8>,
        }
        let mut staged: Vec<Staged> = Vec::with_capacity(batch.len());
        for request in batch {
            let wall = g.wall.wall_time_utc_ns();
            let mono = g.mono.monotonic_ns();
            // Fail closed on inverted transport stage mono before durable append.
            if let Err(error) = validate_stage_mono_order(&request.input.source, mono) {
                let _ = request.ack.send(Err(error.into()));
                continue;
            }
            let envelope = match encode_generic_v3(
                wall,
                mono,
                &request.input.source,
                &request.input.payload,
            ) {
                Ok(envelope) => envelope,
                Err(error) => {
                    let _ = request.ack.send(Err(error.into()));
                    continue;
                }
            };
            let schema = if request.input.schema_version == 0 {
                RAW_ENVELOPE_SCHEMA
            } else {
                request.input.schema_version.max(RAW_ENVELOPE_SCHEMA)
            };
            staged.push(Staged {
                ack: request.ack,
                payload: request.input.payload,
                wall,
                mono,
                schema,
                envelope,
            });
        }
        if staged.is_empty() {
            return;
        }
        // Stage 2: one write + one fsync for the whole batch.
        let frames: Vec<(u16, &[u8])> = staged
            .iter()
            .map(|entry| (entry.schema, entry.envelope.as_slice()))
            .collect();
        match g.log.append_batch_fsync(&frames) {
            Ok(seqs) => {
                for (entry, seq) in staged.into_iter().zip(seqs) {
                    let meta = AssignedMeta {
                        ingest_seq: seq,
                        receive_wall_time_utc_ns: entry.wall,
                        receive_monotonic_ns: entry.mono,
                    };
                    publish(&g.subscribers, meta, &entry.payload);
                    let _ = entry.ack.send(Ok(meta));
                }
            }
            Err(error) => {
                // Nothing was acknowledged durable; the log did not advance.
                let diagnostic = error.to_string();
                for entry in staged {
                    let _ = entry
                        .ack
                        .send(Err(IngressError::BatchStorage(diagnostic.clone())));
                }
            }
        }
    }

    /// Activation path: honor `ingress_idempotency` (reuse seq or append once + map).
    ///
    /// Marks outbox Delivered when an outbox row exists (dispatcher also marks; both idempotent).
    pub async fn ingest_activation(&self, req: ActivationRawInput) -> IngressResult<AssignedMeta> {
        let request_id = req.request_id.clone();
        let meta = self
            .ingest_activation_with_crash(req, ActivationCrashPoint::None)
            .await?;
        let _ = self.mark_outbox_delivered(&request_id)?;
        Ok(meta)
    }

    /// Activation path with optional crash injection (crash-matrix tests).
    ///
    /// Does **not** mark the outbox Delivered; the outbox dispatcher owns that step so
    /// "after mapping, before Delivered" is a distinct recovery point.
    pub async fn ingest_activation_with_crash(
        &self,
        req: ActivationRawInput,
        crash: ActivationCrashPoint,
    ) -> IngressResult<AssignedMeta> {
        let mut g = self.lock()?;
        let payload_hash = stable_payload_hash(&req.payload);

        // 1. Lookup existing mapping (post-rebuild recovery path).
        if let Some(row) = g
            .derived
            .with_conn(|conn| idempotency::get(conn, &req.request_id))?
        {
            if row.payload_hash != payload_hash {
                return Err(IngressError::DeterminismViolation);
            }
            let wall = g.wall.wall_time_utc_ns();
            let mono = g.mono.monotonic_ns();
            return Ok(AssignedMeta {
                ingest_seq: IngestSeq(row.activation_ingest_seq),
                receive_wall_time_utc_ns: wall,
                receive_monotonic_ns: mono,
            });
        }

        if crash == ActivationCrashPoint::BeforeFsync {
            return Err(IngressError::CrashInjected(
                ActivationCrashPoint::BeforeFsync,
            ));
        }

        // 2. No mapping: assign clocks, append activation frame + fsync.
        let wall = g.wall.wall_time_utc_ns();
        let mono = g.mono.monotonic_ns();
        let envelope = encode_activation(wall, mono, &req.request_id, &req.payload);
        let schema = req.schema_version.max(RAW_ENVELOPE_SCHEMA);
        let seq = g.log.append_fsync(&envelope, schema)?;

        if crash == ActivationCrashPoint::AfterFsyncBeforeMapping {
            return Err(IngressError::CrashInjected(
                ActivationCrashPoint::AfterFsyncBeforeMapping,
            ));
        }

        // 3. Persist idempotency mapping (Delivered is dispatcher-owned).
        let raw_location = raw_location_for(&g.data_dir, seq);
        let row = IngressIdempotencyRow {
            request_id: req.request_id.clone(),
            activation_ingest_seq: seq.0,
            raw_location,
            payload_hash,
        };
        g.derived.with_conn(|conn| {
            if let Some(existing) = idempotency::get(conn, &req.request_id)? {
                if existing.payload_hash != payload_hash {
                    return Err(StorageError::Path(
                        "idempotency race: payload hash mismatch".into(),
                    ));
                }
                return Ok(());
            }
            idempotency::insert(conn, &row)?;
            Ok(())
        })?;

        let meta = AssignedMeta {
            ingest_seq: seq,
            receive_wall_time_utc_ns: wall,
            receive_monotonic_ns: mono,
        };
        publish(&g.subscribers, meta, &req.payload);
        Ok(meta)
    }

    /// Mark activation outbox Delivered (idempotent). Used by the outbox dispatcher.
    pub fn mark_outbox_delivered(&self, request_id: &[u8]) -> IngressResult<bool> {
        let g = self.lock()?;
        Ok(g.derived
            .with_conn(|conn| outbox::mark_delivered(conn, request_id))?)
    }

    /// List Pending activation request ids (dispatcher scan).
    pub fn list_pending_outbox_ids(&self) -> IngressResult<Vec<Vec<u8>>> {
        let g = self.lock()?;
        Ok(g.derived.with_conn(outbox::list_pending_ids)?)
    }
}

fn publish(subscribers: &[PublishFn], meta: AssignedMeta, payload: &[u8]) {
    for s in subscribers {
        s(meta, payload);
    }
}

fn raw_location_for(data_dir: &Path, seq: IngestSeq) -> String {
    let seg = storage::paths::active_segment_path(data_dir);
    format!("{}#seq={}", seg.display(), seq.0)
}

/// Scan raw log for activation frames and ensure `ingress_idempotency` is populated.
fn rebuild_idempotency_from_raw(inner: &mut Inner) -> IngressResult<()> {
    let records: Vec<_> = inner
        .log
        .scan_from(IngestSeq::ZERO)
        .collect::<Result<Vec<_>, _>>()?;

    for rec in records {
        if rec.payload.first().copied() != Some(KIND_ACTIVATION) {
            continue;
        }
        let act = decode_activation(&rec.payload)
            .map_err(|_| IngressError::InvalidEnvelope("invalid activation envelope"))?;
        let request_id = act.request_id;
        let body = act.payload;
        let payload_hash = stable_payload_hash(&body);
        let raw_location = raw_location_for(&inner.data_dir, rec.ingest_seq);

        inner.derived.with_conn(|conn| {
            if let Some(existing) = idempotency::get(conn, &request_id)? {
                if existing.payload_hash != payload_hash {
                    return Err(StorageError::Path(
                        "determinism violation during idempotency rebuild".into(),
                    ));
                }
                if rec.ingest_seq.0 < existing.activation_ingest_seq {
                    let row = IngressIdempotencyRow {
                        request_id: request_id.clone(),
                        activation_ingest_seq: rec.ingest_seq.0,
                        raw_location: raw_location.clone(),
                        payload_hash,
                    };
                    idempotency::put(conn, &row)?;
                }
                return Ok(());
            }
            let row = IngressIdempotencyRow {
                request_id: request_id.clone(),
                activation_ingest_seq: rec.ingest_seq.0,
                raw_location,
                payload_hash,
            };
            idempotency::insert(conn, &row)?;
            Ok(())
        })?;
    }
    Ok(())
}
