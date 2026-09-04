//! Supervised, public-only Kraken FX runtime.
//!
//! The network runner is the sole writer. Consumers only clone the latest
//! capacity-one `watch` value and therefore never await network work.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use market_data::{EventSourceMeta, RawInput, RAW_ENVELOPE_SCHEMA};
use reference_fx::{
    KrakenFxAuditSnapshot, KrakenFxState, KrakenLiveConfig, KrakenWsRunner, TokioKrakenConnector,
    TokioKrakenSleeper,
};
use serde::Serialize;
use tokio::sync::watch;
use tokio::task::JoinHandle;

const LIVE_FX_PAYLOAD_SCHEMA: u16 = 3;
const DEFAULT_JOIN_TIMEOUT: Duration = Duration::from_secs(5);

type DriverFuture =
    Pin<Box<dyn Future<Output = std::result::Result<LiveFxDriverExit, String>> + Send>>;
type DriverFn = Box<dyn FnOnce(LiveFxPublisher, watch::Receiver<bool>) -> DriverFuture + Send>;
type FatalSink = Arc<dyn Fn(String) + Send + Sync>;

struct AbortOnDropJoin<T> {
    handle: JoinHandle<T>,
}

impl<T> AbortOnDropJoin<T> {
    fn new(handle: JoinHandle<T>) -> Self {
        Self { handle }
    }

    async fn join(&mut self) -> std::result::Result<T, tokio::task::JoinError> {
        (&mut self.handle).await
    }
}

impl<T> Drop for AbortOnDropJoin<T> {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

#[derive(Clone, Debug, Default)]
struct PublishedFxState {
    state: KrakenFxState,
    revision: u64,
    sticky_error: Option<String>,
}

#[derive(Clone, Debug)]
struct ConsistentFxSnapshot {
    audit: KrakenFxAuditSnapshot,
    revision: u64,
}

/// The one writer handed to the runner driver.
struct LiveFxPublisher {
    tx: watch::Sender<PublishedFxState>,
}

impl LiveFxPublisher {
    fn publish(&self, state: KrakenFxState) {
        let previous = self.tx.borrow().clone();
        let sticky_error = state
            .last_error()
            .map(str::to_owned)
            .or(previous.sticky_error);
        self.tx.send_replace(PublishedFxState {
            state,
            revision: previous.revision.saturating_add(1),
            sticky_error,
        });
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LiveFxDriverExit {
    Shutdown,
    UnexpectedReturn,
}

/// Injectable driver boundary. Production constructs the public Kraken runner;
/// tests use scripted drivers to prove supervisor lifecycle behavior.
struct LiveFxDriver {
    run: DriverFn,
}

impl LiveFxDriver {
    fn scripted<F, Fut>(run: F) -> Self
    where
        F: FnOnce(LiveFxPublisher, watch::Receiver<bool>) -> Fut + Send + 'static,
        Fut: Future<Output = std::result::Result<LiveFxDriverExit, String>> + Send + 'static,
    {
        Self {
            run: Box::new(move |publisher, shutdown| Box::pin(run(publisher, shutdown))),
        }
    }

    fn production(config: &KrakenLiveConfig) -> Self {
        let endpoint = config.endpoint.clone();
        let policy = config.reconnect_policy();
        Self::scripted(move |publisher, mut shutdown| async move {
            let runner = KrakenWsRunner::new(TokioKrakenConnector, TokioKrakenSleeper, policy)
                .with_url(endpoint);
            let mut state = KrakenFxState::default();
            runner
                .run_attempts(&mut state, usize::MAX, &mut shutdown, |next| {
                    publisher.publish(next.clone());
                })
                .await;
            if *shutdown.borrow() {
                Ok(LiveFxDriverExit::Shutdown)
            } else if shutdown.has_changed().is_err() {
                Err("Kraken FX shutdown watch closed unexpectedly".into())
            } else {
                Ok(LiveFxDriverExit::UnexpectedReturn)
            }
        })
    }
}

#[derive(Serialize)]
struct RawFxPayload<'a> {
    schema: u16,
    kind: &'static str,
    observed_at_utc_ns: i128,
    revision: u64,
    provider: &'a str,
    priced: bool,
    audit: &'a KrakenFxAuditSnapshot,
}

/// Live public Kraken handle. Snapshot reads are synchronous and network-free.
pub struct LiveKrakenFx {
    config: KrakenLiveConfig,
    latest: watch::Receiver<PublishedFxState>,
    terminal_tx: watch::Sender<PublishedFxState>,
    shutdown_tx: Mutex<Option<watch::Sender<bool>>>,
    supervisor: Option<JoinHandle<()>>,
    intended_shutdown: Arc<AtomicBool>,
    failure: Arc<Mutex<Option<String>>>,
    fatal: FatalSink,
    join_timeout: Duration,
}

impl LiveKrakenFx {
    pub fn spawn(
        config: KrakenLiveConfig,
        fatal: Arc<dyn Fn(String) + Send + Sync>,
    ) -> Result<Self> {
        let driver = LiveFxDriver::production(&config);
        Self::spawn_with_driver(config, fatal, driver)
    }

    #[cfg(test)]
    pub(crate) fn spawn_cooperative_test(
        config: KrakenLiveConfig,
        fatal: Arc<dyn Fn(String) + Send + Sync>,
        shutdown_observed: Option<Arc<AtomicBool>>,
    ) -> Result<Self> {
        let driver = LiveFxDriver::scripted(move |_, mut shutdown| async move {
            while !*shutdown.borrow() {
                shutdown
                    .changed()
                    .await
                    .map_err(|_| "test Kraken FX shutdown watch closed".to_string())?;
            }
            if let Some(observed) = shutdown_observed {
                observed.store(true, Ordering::SeqCst);
            }
            Ok(LiveFxDriverExit::Shutdown)
        });
        Self::spawn_with_driver(config, fatal, driver)
    }

    fn spawn_with_driver(
        config: KrakenLiveConfig,
        fatal: FatalSink,
        driver: LiveFxDriver,
    ) -> Result<Self> {
        Self::spawn_with_driver_and_timeout(config, fatal, driver, DEFAULT_JOIN_TIMEOUT)
    }

    fn spawn_with_driver_and_timeout(
        config: KrakenLiveConfig,
        fatal: FatalSink,
        driver: LiveFxDriver,
        join_timeout: Duration,
    ) -> Result<Self> {
        config
            .validate()
            .context("validate live Kraken FX config")?;
        if join_timeout.is_zero() {
            return Err(anyhow!("Kraken FX join timeout must be non-zero"));
        }
        let (latest_tx, latest) = watch::channel(PublishedFxState::default());
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let intended_shutdown = Arc::new(AtomicBool::new(false));
        let intended_for_task = Arc::clone(&intended_shutdown);
        let failure = Arc::new(Mutex::new(None));
        let failure_for_task = Arc::clone(&failure);
        let fatal_for_task = Arc::clone(&fatal);
        let supervisor_tx = latest_tx.clone();
        let terminal_tx = supervisor_tx.clone();
        let supervisor = tokio::spawn(async move {
            let publisher = LiveFxPublisher { tx: latest_tx };
            let mut worker =
                AbortOnDropJoin::new(tokio::spawn((driver.run)(publisher, shutdown_rx)));
            let outcome = worker.join().await;
            let planned = intended_for_task.load(Ordering::SeqCst);
            let diagnostic = match outcome {
                Ok(Ok(LiveFxDriverExit::Shutdown)) if planned => None,
                Ok(Ok(LiveFxDriverExit::Shutdown)) => {
                    Some("Kraken FX runner returned shutdown without planned signal".to_string())
                }
                Ok(Ok(LiveFxDriverExit::UnexpectedReturn)) => {
                    Some("Kraken FX runner returned unexpectedly".to_string())
                }
                Ok(Err(error)) => Some(format!("Kraken FX runner failed: {error}")),
                Err(error) => Some(format!("Kraken FX runner join failed: {error}")),
            };
            let mut cleared = KrakenFxState::default();
            cleared.disconnected(
                diagnostic
                    .as_deref()
                    .unwrap_or("planned Kraken FX shutdown"),
            );
            let previous = supervisor_tx.borrow().clone();
            supervisor_tx.send_replace(PublishedFxState {
                state: cleared,
                revision: previous.revision.saturating_add(1),
                sticky_error: diagnostic.clone().or(previous.sticky_error),
            });
            if let Some(diagnostic) = diagnostic {
                store_first_failure(&failure_for_task, diagnostic.clone());
                fatal_for_task(diagnostic);
            }
        });
        Ok(Self {
            config,
            latest,
            terminal_tx,
            shutdown_tx: Mutex::new(Some(shutdown_tx)),
            supervisor: Some(supervisor),
            intended_shutdown,
            failure,
            fatal,
            join_timeout,
        })
    }

    pub fn audit_snapshot(&self, now_utc_ns: i128) -> KrakenFxAuditSnapshot {
        self.consistent_snapshot(now_utc_ns).audit
    }

    pub fn raw_input(&self, now_utc_ns: i128) -> Result<RawInput> {
        let snapshot = self.consistent_snapshot(now_utc_ns);
        let audit = &snapshot.audit;
        let payload = serde_json::to_vec(&RawFxPayload {
            schema: LIVE_FX_PAYLOAD_SCHEMA,
            kind: "fx_status",
            observed_at_utc_ns: now_utc_ns,
            revision: snapshot.revision,
            provider: &audit.provider,
            priced: audit.priced,
            audit,
        })
        .context("serialize Kraken FX raw snapshot")?;
        Ok(RawInput {
            schema_version: RAW_ENVELOPE_SCHEMA,
            payload,
            source: EventSourceMeta {
                venue: "kraken_spot".into(),
                instrument: "USDT/USD+USDC/USD".into(),
                stream: "ticker_bbo_fx".into(),
                source_event_time_ns: None,
                venue_cursor: format!(
                    "generation:{}/revision:{}",
                    audit.generation, snapshot.revision
                ),
                adapter_schema_version: LIVE_FX_PAYLOAD_SCHEMA,
                generation: Some(audit.generation),
                ..Default::default()
            },
        })
    }

    pub fn manifest_note(&self) -> String {
        let snapshot = self.consistent_snapshot(wall_now_utc_ns());
        let audit = &snapshot.audit;
        format!(
            "kraken_fx provider={} endpoint={} channel={} trigger={} symbols={} reconnect_initial_backoff_ms={} reconnect_max_backoff_ms={} read_timeout_ms={} transport={} system={} generation={} revision={} ready={} priced={} last_error={}",
            self.config.provider,
            self.config.endpoint,
            self.config.channel,
            self.config.event_trigger,
            self.config.symbols.join(","),
            self.config.reconnect_initial_backoff_ms,
            self.config.reconnect_max_backoff_ms,
            self.config.read_timeout_ms,
            audit.transport,
            audit.system.as_deref().unwrap_or("unknown"),
            audit.generation,
            snapshot.revision,
            audit.ready,
            audit.priced,
            audit.last_error.as_deref().unwrap_or("none"),
        )
    }

    fn consistent_snapshot(&self, now_utc_ns: i128) -> ConsistentFxSnapshot {
        let published = self.latest.borrow().clone();
        let mut audit = published.state.audit_snapshot(&self.config, now_utc_ns);
        if published.sticky_error.is_some() {
            audit.last_error = published.sticky_error;
        }
        ConsistentFxSnapshot {
            audit,
            revision: published.revision,
        }
    }

    pub async fn shutdown_and_join(&mut self) -> Result<()> {
        self.intended_shutdown.store(true, Ordering::SeqCst);
        let shutdown = self
            .shutdown_tx
            .lock()
            .map_err(|_| anyhow!("Kraken FX shutdown mutex poisoned"))?
            .take();
        if let Some(tx) = shutdown {
            if tx.send(true).is_err() && !self.supervisor.as_ref().is_some_and(|h| h.is_finished())
            {
                self.record_failure("Kraken FX shutdown watch closed before signal".into());
            }
        }
        let Some(mut supervisor) = self.supervisor.take() else {
            return self.failure_result();
        };
        match tokio::time::timeout(self.join_timeout, &mut supervisor).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                let diagnostic = format!("Kraken FX supervisor join failed: {error}");
                self.record_failure(diagnostic.clone());
                self.clear_terminal(&diagnostic);
            }
            Err(_) => {
                supervisor.abort();
                let _ = supervisor.await;
                let diagnostic = format!(
                    "Kraken FX supervisor join timed out after {}ms",
                    self.join_timeout.as_millis()
                );
                self.record_failure(diagnostic.clone());
                self.clear_terminal(&diagnostic);
            }
        }
        self.failure_result()
    }

    #[cfg(test)]
    fn close_shutdown_watch_for_test(&self) {
        if let Ok(mut slot) = self.shutdown_tx.lock() {
            slot.take();
        }
    }

    fn failure_result(&self) -> Result<()> {
        match self.failure.lock() {
            Ok(slot) => match slot.as_ref() {
                Some(diagnostic) => Err(anyhow!(diagnostic.clone())),
                None => Ok(()),
            },
            Err(_) => Err(anyhow!("Kraken FX failure mutex poisoned")),
        }
    }

    fn clear_terminal(&self, diagnostic: &str) {
        let previous = self.terminal_tx.borrow().clone();
        let mut state = KrakenFxState::default();
        state.disconnected(diagnostic);
        self.terminal_tx.send_replace(PublishedFxState {
            state,
            revision: previous.revision.saturating_add(1),
            sticky_error: Some(diagnostic.to_string()),
        });
    }

    fn record_failure(&self, diagnostic: String) {
        store_first_failure(&self.failure, diagnostic.clone());
        (self.fatal)(diagnostic);
    }
}

impl Drop for LiveKrakenFx {
    fn drop(&mut self) {
        if self.supervisor.is_some() && !self.intended_shutdown.load(Ordering::SeqCst) {
            self.record_failure("Kraken FX handle dropped without cooperative shutdown".into());
            if let Ok(mut slot) = self.shutdown_tx.lock() {
                slot.take();
            }
        }
    }
}

fn store_first_failure(slot: &Mutex<Option<String>>, diagnostic: String) {
    if let Ok(mut current) = slot.lock() {
        if current.is_none() {
            *current = Some(diagnostic);
        }
    }
}

fn wall_now_utc_ns() -> i128 {
    chrono::Utc::now()
        .timestamp_nanos_opt()
        .map(i128::from)
        .unwrap_or_else(|| i128::from(chrono::Utc::now().timestamp()) * 1_000_000_000)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use super::*;
    use crate::derived_worker::DerivedWorker;
    use crate::public_path::{ingest_fx_sample, resolve_final_planned_stop};
    use opportunity_engine::DerivedEventSequencer;
    use reference_fx::{
        FxPair, KrakenFxState, KrakenLiveConfig, KrakenSystemStatus, KrakenWsEvent, QuoteFxSnapshot,
    };
    use rust_decimal_macros::dec;

    type FatalLog = Arc<Mutex<Vec<String>>>;
    type FatalSink = Arc<dyn Fn(String) + Send + Sync>;

    fn fatal_log() -> (FatalLog, FatalSink) {
        let log = Arc::new(Mutex::new(Vec::new()));
        let sink_log = Arc::clone(&log);
        let sink = Arc::new(move |diagnostic: String| sink_log.lock().unwrap().push(diagnostic));
        (log, sink)
    }

    struct DropFlag(Arc<AtomicBool>);

    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    fn ready_state(generation: u64, receive_ns: i128) -> KrakenFxState {
        let mut state = KrakenFxState::default();
        state.connected(generation);
        state
            .apply(KrakenWsEvent::Status(KrakenSystemStatus::Online))
            .unwrap();
        for pair in FxPair::ALL {
            state
                .apply(KrakenWsEvent::SubscriptionAck { pair })
                .unwrap();
            state
                .apply(KrakenWsEvent::Ticker(QuoteFxSnapshot {
                    pair,
                    bid: dec!(0.9999),
                    ask: dec!(1.0001),
                    source: "test".into(),
                    source_time_utc_ns: Some(receive_ns),
                    receive_time_utc_ns: receive_ns,
                    provider_version: "test".into(),
                }))
                .unwrap();
        }
        state
    }

    #[tokio::test]
    async fn watch_is_latest_only_and_snapshot_read_is_synchronous() {
        let (fatal, sink) = fatal_log();
        let driver = LiveFxDriver::scripted(|publisher, mut shutdown| async move {
            for generation in 1..=10_000 {
                publisher.publish(ready_state(generation, generation as i128));
            }
            while !*shutdown.borrow() {
                shutdown
                    .changed()
                    .await
                    .map_err(|_| "shutdown watch closed".to_string())?;
            }
            Ok(LiveFxDriverExit::Shutdown)
        });
        let mut live = LiveKrakenFx::spawn_with_driver(KrakenLiveConfig::default(), sink, driver)
            .expect("spawn live FX");

        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if live.audit_snapshot(10_000).generation == 10_000 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("latest snapshot published without queue drain");
        assert!(fatal.lock().unwrap().is_empty());
        live.shutdown_and_join().await.expect("cooperative join");
    }

    #[tokio::test]
    async fn transient_error_is_sticky_across_reconnecting_state() {
        let (_fatal, sink) = fatal_log();
        let driver = LiveFxDriver::scripted(|publisher, mut shutdown| async move {
            let mut state = KrakenFxState::default();
            state.disconnected("transient read error");
            publisher.publish(state.clone());
            state.begin_connecting();
            publisher.publish(state);
            while !*shutdown.borrow() {
                shutdown
                    .changed()
                    .await
                    .map_err(|_| "shutdown watch closed".to_string())?;
            }
            Ok(LiveFxDriverExit::Shutdown)
        });
        let mut live = LiveKrakenFx::spawn_with_driver(KrakenLiveConfig::default(), sink, driver)
            .expect("spawn live FX");
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let audit = live.audit_snapshot(1);
                if audit.transport == "connecting" {
                    assert_eq!(audit.last_error.as_deref(), Some("transient read error"));
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        live.shutdown_and_join().await.unwrap();
    }

    #[tokio::test]
    async fn raw_payload_schema_and_cursor_are_stable_and_have_no_source_event_time() {
        let (_fatal, sink) = fatal_log();
        let driver = LiveFxDriver::scripted(|publisher, mut shutdown| async move {
            publisher.publish(ready_state(7, 1_000));
            while !*shutdown.borrow() {
                shutdown
                    .changed()
                    .await
                    .map_err(|_| "shutdown watch closed".to_string())?;
            }
            Ok(LiveFxDriverExit::Shutdown)
        });
        let mut live = LiveKrakenFx::spawn_with_driver(KrakenLiveConfig::default(), sink, driver)
            .expect("spawn live FX");
        tokio::time::timeout(Duration::from_secs(1), async {
            while live.audit_snapshot(1_100).generation != 7 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let input = live.raw_input(1_100).expect("network-free raw input");
        assert_eq!(input.source.source_event_time_ns, None);
        assert_eq!(input.source.adapter_schema_version, LIVE_FX_PAYLOAD_SCHEMA);
        assert_eq!(input.source.generation, Some(7));
        assert!(input
            .source
            .venue_cursor
            .starts_with("generation:7/revision:"));
        let value: serde_json::Value = serde_json::from_slice(&input.payload).unwrap();
        assert_eq!(value["schema"], 3);
        assert_eq!(value["kind"], "fx_status");
        assert_eq!(value["priced"], true);
        assert_eq!(value["observed_at_utc_ns"], 1_100);
        assert_eq!(value["audit"]["provider"], "kraken-spot-ws-v2-ticker-bbo");
        assert_eq!(
            value["audit"]["frame_diagnostics"],
            serde_json::json!({
                "cumulative_frame_drops": 0,
                "consecutive_frame_drops": 0,
                "last_soft_drop_receive_time_utc_ns": null,
                "last_frame_error": null
            })
        );
        live.shutdown_and_join().await.unwrap();
    }

    #[tokio::test]
    async fn unexpected_driver_return_is_runtime_fatal() {
        let (fatal, sink) = fatal_log();
        let driver =
            LiveFxDriver::scripted(|_, _| async { Ok(LiveFxDriverExit::UnexpectedReturn) });
        let mut live = LiveKrakenFx::spawn_with_driver(KrakenLiveConfig::default(), sink, driver)
            .expect("spawn live FX");
        tokio::time::timeout(Duration::from_secs(1), async {
            while fatal.lock().unwrap().is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(fatal.lock().unwrap()[0].contains("unexpected"));
        let runtime_fatal = fatal.lock().unwrap()[0].clone();
        let mut diagnostic = None;
        let mut stop_reason = "duration";
        assert!(!resolve_final_planned_stop(
            true,
            &mut diagnostic,
            Some(runtime_fatal),
            &mut stop_reason,
        ));
        assert_eq!(stop_reason, "fatal-semantic-trust");
        assert!(live.shutdown_and_join().await.is_err());
    }

    #[tokio::test]
    async fn driver_panic_is_runtime_fatal() {
        let (fatal, sink) = fatal_log();
        let driver = LiveFxDriver::scripted(|_, _| async move { panic!("driver panic") });
        let mut live = LiveKrakenFx::spawn_with_driver(KrakenLiveConfig::default(), sink, driver)
            .expect("spawn live FX");
        tokio::time::timeout(Duration::from_secs(1), async {
            while fatal.lock().unwrap().is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(fatal.lock().unwrap()[0].contains("join"));
        assert!(live.shutdown_and_join().await.is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_timeout_is_fatal_and_aborts_driver() {
        let (fatal, sink) = fatal_log();
        let dropped = Arc::new(AtomicBool::new(false));
        let dropped_by_driver = Arc::clone(&dropped);
        let driver = LiveFxDriver::scripted(move |publisher, _| async move {
            let _drop = DropFlag(dropped_by_driver);
            publisher.publish(ready_state(99, 1_000));
            std::future::pending::<Result<LiveFxDriverExit, String>>().await
        });
        let mut live = LiveKrakenFx::spawn_with_driver_and_timeout(
            KrakenLiveConfig::default(),
            sink,
            driver,
            Duration::from_millis(10),
        )
        .expect("spawn live FX");
        let result = {
            let join = live.shutdown_and_join();
            tokio::pin!(join);
            tokio::time::advance(Duration::from_millis(11)).await;
            join.await
        };
        assert!(result.is_err());
        assert!(fatal
            .lock()
            .unwrap()
            .iter()
            .any(|diagnostic| diagnostic.contains("timed out")));
        assert!(
            dropped.load(Ordering::SeqCst),
            "timed-out driver must be aborted"
        );
        assert!(live.audit_snapshot(1_100).usdt_usd.is_none());
        assert!(!live.audit_snapshot(1_100).ready);
    }

    #[tokio::test]
    async fn planned_shutdown_clears_marks_and_does_not_report_fatal() {
        let (fatal, sink) = fatal_log();
        let driver = LiveFxDriver::scripted(|publisher, mut shutdown| async move {
            publisher.publish(ready_state(3, 10));
            while !*shutdown.borrow() {
                shutdown
                    .changed()
                    .await
                    .map_err(|_| "shutdown watch closed".to_string())?;
            }
            Ok(LiveFxDriverExit::Shutdown)
        });
        let mut live = LiveKrakenFx::spawn_with_driver(KrakenLiveConfig::default(), sink, driver)
            .expect("spawn live FX");
        live.shutdown_and_join().await.expect("cooperative join");
        let audit = live.audit_snapshot(20);
        assert!(!audit.ready);
        assert!(audit.usdt_usd.is_none());
        assert!(fatal.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn closed_shutdown_watch_without_planned_signal_is_fatal() {
        let (fatal, sink) = fatal_log();
        let driver = LiveFxDriver::scripted(|_, mut shutdown| async move {
            shutdown
                .changed()
                .await
                .map_err(|_| "shutdown watch closed".to_string())?;
            Ok(LiveFxDriverExit::UnexpectedReturn)
        });
        let live = LiveKrakenFx::spawn_with_driver(KrakenLiveConfig::default(), sink, driver)
            .expect("spawn live FX");
        live.close_shutdown_watch_for_test();
        tokio::time::timeout(Duration::from_secs(1), async {
            while fatal.lock().unwrap().is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(fatal.lock().unwrap()[0].contains("watch"));
    }

    #[tokio::test]
    async fn durable_sampler_accepts_live_snapshot_without_rest_adapter() {
        let (_fatal, sink) = fatal_log();
        let driver = LiveFxDriver::scripted(|publisher, mut shutdown| async move {
            publisher.publish(ready_state(11, 1_000));
            while !*shutdown.borrow() {
                shutdown
                    .changed()
                    .await
                    .map_err(|_| "shutdown watch closed".to_string())?;
            }
            Ok(LiveFxDriverExit::Shutdown)
        });
        let mut live = LiveKrakenFx::spawn_with_driver(KrakenLiveConfig::default(), sink, driver)
            .expect("spawn live FX");
        tokio::time::timeout(Duration::from_secs(1), async {
            while live.audit_snapshot(1_100).generation != 11 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let ingress = market_data::IngressCoordinator::open(tmp.path()).unwrap();
        let expected_payload = live.raw_input(1_100).unwrap().payload;
        let assigned = ingest_fx_sample(&ingress, &live, 1_100).await.unwrap();
        assert_eq!(assigned.ingest_seq.0, 1);
        let sequencer = DerivedEventSequencer::open(&tmp.path().join("derived.db")).unwrap();
        let mut worker =
            DerivedWorker::new_fixture(sequencer, "test-run", "test-fee", [1; 32], [2; 32]);
        worker.on_assigned(assigned, &expected_payload).unwrap();
        assert_eq!(worker.fx_healthy(), Some(true));
        live.shutdown_and_join().await.unwrap();
    }

    #[tokio::test]
    async fn manifest_note_includes_exact_reconnect_and_timeout_policy() {
        let (_fatal, sink) = fatal_log();
        let driver = LiveFxDriver::scripted(|_, mut shutdown| async move {
            while !*shutdown.borrow() {
                shutdown
                    .changed()
                    .await
                    .map_err(|_| "shutdown watch closed".to_string())?;
            }
            Ok(LiveFxDriverExit::Shutdown)
        });
        let mut live =
            LiveKrakenFx::spawn_with_driver(KrakenLiveConfig::default(), sink, driver).unwrap();
        let note = live.manifest_note();
        assert!(note.contains("reconnect_initial_backoff_ms=100"));
        assert!(note.contains("reconnect_max_backoff_ms=5000"));
        assert!(note.contains("read_timeout_ms=30000"));
        live.shutdown_and_join().await.unwrap();
    }

    #[tokio::test]
    async fn consistent_snapshot_never_tears_generation_from_revision() {
        let (_fatal, sink) = fatal_log();
        let driver = LiveFxDriver::scripted(|publisher, mut shutdown| async move {
            for generation in 1..=10_000 {
                publisher.publish(ready_state(generation, generation as i128));
                if generation % 8 == 0 {
                    tokio::task::yield_now().await;
                }
            }
            while !*shutdown.borrow() {
                shutdown
                    .changed()
                    .await
                    .map_err(|_| "shutdown watch closed".to_string())?;
            }
            Ok(LiveFxDriverExit::Shutdown)
        });
        let mut live =
            LiveKrakenFx::spawn_with_driver(KrakenLiveConfig::default(), sink, driver).unwrap();
        for _ in 0..20_000 {
            let snapshot = live.consistent_snapshot(20_000);
            assert_eq!(snapshot.audit.generation, snapshot.revision);
            tokio::task::yield_now().await;
        }
        live.shutdown_and_join().await.unwrap();
    }
}
