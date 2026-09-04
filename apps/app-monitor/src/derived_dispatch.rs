//! Bounded ordered handoff from durable ingress to the online derived pipeline.

use std::any::Any;
use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Mutex};

use anyhow::{anyhow, bail, Result};
use core_domain::IngestSeq;
use market_data::{AssignedMeta, IngressCoordinator, OutboxDispatcher};
use storage::DerivedStore;
use tokio::sync::{mpsc, watch};

/// Bounded burst headroom for the live derived worker. The failed public run
/// exposed roughly 4.4k queued roots; 8192 is finite headroom for that transient,
/// not permission to hide sustained overload.
pub const LIVE_DERIVED_QUEUE_CAPACITY: usize = 8_192;

#[derive(Debug, PartialEq, Eq)]
pub enum FatalRace<T> {
    Completed(T),
    Fatal(String),
}

pub fn ensure_empty_live_ingress(last_seq: IngestSeq) -> Result<()> {
    if last_seq != IngestSeq::ZERO {
        bail!(
            "live-public online derived requires an empty run data dir; found durable last_seq={}",
            last_seq.0
        );
    }
    Ok(())
}

pub async fn race_with_fatal<F>(
    fatal: &mut watch::Receiver<Option<String>>,
    future: F,
) -> FatalRace<F::Output>
where
    F: Future,
{
    tokio::pin!(future);
    loop {
        if let Some(diagnostic) = fatal.borrow().clone() {
            return FatalRace::Fatal(diagnostic);
        }
        tokio::select! {
            biased;
            changed = fatal.changed() => {
                if changed.is_err() {
                    return FatalRace::Fatal("derived fatal signal closed".into());
                }
            }
            output = &mut future => return FatalRace::Completed(output),
        }
    }
}

pub async fn complete_cleanup_with_fatal<F, N>(
    mut fatal: watch::Receiver<Option<String>>,
    cleanup: F,
    on_fatal: N,
) -> F::Output
where
    F: Future,
    N: FnOnce(String),
{
    tokio::pin!(cleanup);
    let initial_fatal = { fatal.borrow().clone() };
    if let Some(diagnostic) = initial_fatal {
        on_fatal(diagnostic);
        return cleanup.await;
    }
    loop {
        tokio::select! {
            biased;
            changed = fatal.changed() => {
                let diagnostic = if changed.is_err() {
                    "derived fatal signal closed during cleanup".to_string()
                } else if let Some(diagnostic) = fatal.borrow().clone() {
                    diagnostic
                } else {
                    continue;
                };
                on_fatal(diagnostic);
                return cleanup.await;
            }
            output = &mut cleanup => return output,
        }
    }
}

pub fn final_derived_stop_reason(current: &'static str) -> &'static str {
    if current == "fatal-outbox" {
        current
    } else {
        "fatal-derived-pipeline"
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DerivedProgress {
    pub committed_ingest_seq: IngestSeq,
    pub roots_committed: u64,
    pub stages_committed: u64,
    pub all_required_strict_usable: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DerivedDrainReport {
    pub committed_ingest_seq: IngestSeq,
    pub roots_committed: u64,
    pub stages_committed: u64,
    pub all_required_strict_usable: bool,
}

struct DerivedJob {
    meta: AssignedMeta,
    payload: Vec<u8>,
}

struct DispatchState {
    fatal: Mutex<Option<String>>,
    fatal_tx: watch::Sender<Option<String>>,
    progress_tx: watch::Sender<DerivedDrainReport>,
}

impl DispatchState {
    fn with_initial(initial: IngestSeq) -> Self {
        let (fatal_tx, _) = watch::channel(None);
        let (progress_tx, _) = watch::channel(DerivedDrainReport {
            committed_ingest_seq: initial,
            roots_committed: 0,
            stages_committed: 0,
            all_required_strict_usable: false,
        });
        Self {
            fatal: Mutex::new(None),
            fatal_tx,
            progress_tx,
        }
    }

    fn fail(&self, diagnostic: impl Into<String>) {
        let mut guard = self.fatal.lock().unwrap_or_else(|e| e.into_inner());
        if guard.is_none() {
            let diagnostic = diagnostic.into();
            *guard = Some(diagnostic.clone());
            self.fatal_tx.send_replace(Some(diagnostic));
        }
    }

    fn fatal_diagnostic(&self) -> Option<String> {
        self.fatal.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    fn commit(&self, progress: DerivedProgress) {
        self.progress_tx.send_replace(DerivedDrainReport {
            committed_ingest_seq: progress.committed_ingest_seq,
            roots_committed: progress.roots_committed,
            stages_committed: progress.stages_committed,
            all_required_strict_usable: progress.all_required_strict_usable,
        });
    }

    fn report(&self) -> DerivedDrainReport {
        *self.progress_tx.borrow()
    }
}

#[derive(Clone)]
pub struct DerivedSubscriber {
    sender: Arc<Mutex<Option<mpsc::Sender<DerivedJob>>>>,
    state: Arc<DispatchState>,
    capacity: usize,
}

impl DerivedSubscriber {
    /// Called by IngressCoordinator only after append_fsync assigned meta.
    pub fn enqueue(&self, meta: AssignedMeta, payload: &[u8]) -> Result<()> {
        if let Some(diagnostic) = self.state.fatal_diagnostic() {
            bail!("derived dispatch already failed: {diagnostic}");
        }
        let sender = match self.sender.lock() {
            Ok(guard) => guard.as_ref().cloned(),
            Err(_) => {
                self.state.fail(format!(
                    "derived queue sender mutex poisoned at durable ingest_seq={}",
                    meta.ingest_seq.0
                ));
                let diagnostic = self
                    .state
                    .fatal_diagnostic()
                    .unwrap_or_else(|| "derived queue sender mutex poisoned".into());
                return Err(anyhow!("{diagnostic}"));
            }
        };
        let Some(sender) = sender else {
            let diagnostic = format!(
                "derived queue closed at durable ingest_seq={}; fail closed",
                meta.ingest_seq.0
            );
            self.state.fail(diagnostic.clone());
            bail!(diagnostic);
        };
        match sender.try_send(DerivedJob {
            meta,
            payload: payload.to_vec(),
        }) {
            Ok(()) => Ok(()),
            Err(mpsc::error::TrySendError::Full(_)) => {
                let diagnostic = format!(
                    "derived queue full at durable ingest_seq={} capacity={}; fail closed",
                    meta.ingest_seq.0, self.capacity
                );
                self.state.fail(diagnostic.clone());
                bail!(diagnostic)
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                let diagnostic = format!(
                    "derived queue closed at durable ingest_seq={}; fail closed",
                    meta.ingest_seq.0
                );
                self.state.fail(diagnostic.clone());
                bail!(diagnostic)
            }
        }
    }
}

pub struct DerivedDispatch {
    sender: Arc<Mutex<Option<mpsc::Sender<DerivedJob>>>>,
    state: Arc<DispatchState>,
    worker: Option<tokio::task::JoinHandle<()>>,
    capacity: usize,
}

impl DerivedDispatch {
    pub fn spawn<F>(capacity: usize, initial: IngestSeq, mut processor: F) -> Result<Self>
    where
        F: FnMut(AssignedMeta, &[u8]) -> Result<DerivedProgress> + Send + 'static,
    {
        if capacity == 0 {
            bail!("derived queue capacity must be > 0");
        }
        let (tx, mut rx) = mpsc::channel::<DerivedJob>(capacity);
        let sender = Arc::new(Mutex::new(Some(tx)));
        let state = Arc::new(DispatchState::with_initial(initial));
        let worker_state = Arc::clone(&state);
        let worker = tokio::task::spawn_blocking(move || {
            let mut last = initial;
            while let Some(job) = rx.blocking_recv() {
                let Some(expected) = last.0.checked_add(1) else {
                    worker_state.fail("derived ingest_seq overflow; fail closed");
                    return;
                };
                if job.meta.ingest_seq.0 != expected {
                    worker_state.fail(format!(
                        "derived queue out of order: expected ingest_seq={} got={}",
                        expected, job.meta.ingest_seq.0
                    ));
                    return;
                }
                let processed =
                    catch_unwind(AssertUnwindSafe(|| processor(job.meta, &job.payload)));
                let progress = match processed {
                    Ok(Ok(progress)) => progress,
                    Ok(Err(error)) => {
                        worker_state.fail(format!(
                            "derived processor failed at ingest_seq={}: {error:#}",
                            job.meta.ingest_seq.0
                        ));
                        return;
                    }
                    Err(payload) => {
                        worker_state.fail(format!(
                            "derived processor panic at ingest_seq={}: {}",
                            job.meta.ingest_seq.0,
                            panic_message(payload.as_ref())
                        ));
                        return;
                    }
                };
                if progress.committed_ingest_seq != job.meta.ingest_seq {
                    worker_state.fail(format!(
                        "derived processor reported watermark={} for ingest_seq={}",
                        progress.committed_ingest_seq.0, job.meta.ingest_seq.0
                    ));
                    return;
                }
                worker_state.commit(progress);
                last = job.meta.ingest_seq;
            }
        });
        Ok(Self {
            sender,
            state,
            worker: Some(worker),
            capacity,
        })
    }

    pub fn subscriber(&self) -> DerivedSubscriber {
        DerivedSubscriber {
            sender: Arc::clone(&self.sender),
            state: Arc::clone(&self.state),
            capacity: self.capacity,
        }
    }

    pub fn fatal_diagnostic(&self) -> Option<String> {
        self.state.fatal_diagnostic()
    }

    pub fn latch_fatal(&self, diagnostic: impl Into<String>) {
        self.state.fail(diagnostic);
    }

    pub fn fatal_receiver(&self) -> watch::Receiver<Option<String>> {
        self.state.fatal_tx.subscribe()
    }

    pub fn progress(&self) -> DerivedDrainReport {
        self.state.report()
    }

    pub async fn wait_for_watermark(&self, expected: IngestSeq) -> Result<DerivedDrainReport> {
        let mut progress = self.state.progress_tx.subscribe();
        let mut fatal = self.fatal_receiver();
        loop {
            if let Some(diagnostic) = self.fatal_diagnostic() {
                bail!(diagnostic);
            }
            let report = *progress.borrow();
            if report.committed_ingest_seq == expected {
                return Ok(report);
            }
            if report.committed_ingest_seq.0 > expected.0 {
                let diagnostic = format!(
                    "derived watermark advanced past barrier: expected={} committed={}",
                    expected.0, report.committed_ingest_seq.0
                );
                self.latch_fatal(diagnostic.clone());
                bail!(diagnostic);
            }
            match race_with_fatal(&mut fatal, progress.changed()).await {
                FatalRace::Completed(Ok(())) => {}
                FatalRace::Completed(Err(_)) => {
                    let diagnostic = "derived progress signal closed before barrier".to_string();
                    self.latch_fatal(diagnostic.clone());
                    bail!(diagnostic);
                }
                FatalRace::Fatal(diagnostic) => bail!(diagnostic),
            }
        }
    }

    pub async fn finalize_through_outbox(
        &mut self,
        dispatcher: &OutboxDispatcher,
        derived: &DerivedStore,
        ingress: &IngressCoordinator,
    ) -> Result<DerivedDrainReport> {
        let pre_outbox_seq = ingress.last_valid_seq();
        if let Err(error) = self.wait_for_watermark(pre_outbox_seq).await {
            let diagnostic = format!("derived pre-outbox barrier failed: {error:#}");
            self.latch_fatal(diagnostic.clone());
            let _ = self.close_and_drain(pre_outbox_seq).await;
            bail!(diagnostic);
        }

        if let Err(error) = dispatcher.drain_pending(derived, ingress).await {
            let diagnostic = format!("derived finalization outbox drain failed: {error:#}");
            self.latch_fatal(diagnostic.clone());
            let final_seq = ingress.last_valid_seq();
            let _ = self.close_and_drain(final_seq).await;
            bail!(diagnostic);
        }

        let final_seq = ingress.last_valid_seq();
        self.close_and_drain(final_seq).await
    }

    pub fn committed_ingest_seq(&self) -> IngestSeq {
        self.state.report().committed_ingest_seq
    }

    pub fn roots_committed(&self) -> u64 {
        self.state.report().roots_committed
    }

    pub fn stages_committed(&self) -> u64 {
        self.state.report().stages_committed
    }

    pub fn all_required_strict_usable(&self) -> bool {
        self.state.report().all_required_strict_usable
    }

    pub async fn close_and_drain(&mut self, expected: IngestSeq) -> Result<DerivedDrainReport> {
        {
            let mut sender = match self.sender.lock() {
                Ok(guard) => guard,
                Err(poisoned) => {
                    self.state
                        .fail("derived queue sender mutex poisoned during drain");
                    poisoned.into_inner()
                }
            };
            sender.take();
        }
        let Some(worker) = self.worker.take() else {
            self.state.fail("derived worker join handle missing");
            bail!(self.state.fatal_diagnostic().unwrap());
        };
        if let Err(error) = worker.await {
            self.state
                .fail(format!("derived worker join failed: {error}"));
        }
        let report = self.state.report();
        if let Some(diagnostic) = self.state.fatal_diagnostic() {
            bail!(diagnostic);
        }
        if report.committed_ingest_seq != expected {
            let diagnostic = format!(
                "derived watermark mismatch after drain: expected={} committed={}",
                expected.0, report.committed_ingest_seq.0
            );
            self.state.fail(diagnostic.clone());
            bail!(diagnostic);
        }
        Ok(report)
    }
}

fn panic_message(payload: &(dyn Any + Send)) -> &str {
    payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("non-string panic payload")
}
