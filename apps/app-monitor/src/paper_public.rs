use crate::live_fx::LiveKrakenFx;
use crate::paper_mvp::{
    ingress_lanes, spawn_transport_batch_drainer, CriticalIngress, CriticalIngressReceiver,
    CriticalIngressSender, IngressClock, IngressCoordinator, IngressHealth, IngressPayload,
    OrderedIngress, TransportBatchReceiver,
};
use crate::public_path::{load_live_fx_config, resolve_native_symbol};
use anyhow::{bail, Context, Result};
use instrument_registry::{load_registry_from_dir, InstrumentRegistry};
use paper_mvp::{BookKey, Level, Ticker, Venue};
use serde::Serialize;
use std::collections::HashMap;
use std::future::Future;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Instant;
use tokio::sync::{mpsc, watch};
use venue_api::{
    BookWireMsg, ConnectionRole, MarketDataAdapter, MultiplexBookRequest, SequenceCursor,
    TransportObservation, VenueInstrumentId,
};

const ADAPTER_FANOUT_CAPACITY: usize = 512;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BridgeShutdownPhase {
    Running,
    ShutdownIntent,
    ProducersStopped,
}

// Six instruments × two independent l2Book requests × 48 cycles/min × weight two =
// 1,152 weight/min, below Hyperliquid's public 1,200 weight/min limit.

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PaperBookRole {
    Primary,
    Shadow,
}

#[derive(Clone, Debug)]
pub struct PaperBookEvent {
    pub key: BookKey,
    pub role: PaperBookRole,
    pub generation: u64,
    pub cursor: u64,
    pub source_cursor: SequenceCursor,
    pub snapshot: bool,
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
    pub source_event_time_ns: Option<i128>,
    pub canonical_identity: Vec<u8>,
}

#[derive(Clone, Debug)]
pub enum PaperAdapterEvent {
    Book(PaperBookEvent),
    Rebuild { key: BookKey, generation: u64 },
    Fatal(String),
    Transport(TransportObservation),
}

pub struct PaperPublicSources {
    pub receiver: mpsc::Receiver<PaperAdapterEvent>,
    pub critical_receiver: CriticalIngressReceiver,
    pub transport_receiver: TransportBatchReceiver,
    pub ingress_health: IngressHealth,
    pub ingress_clock: IngressClock,
    pub fx: LiveKrakenFx,
    hl: Arc<adapter_hyperliquid::HyperliquidAdapter>,
    lighter: Arc<adapter_lighter::LighterAdapter>,
    grvt: Arc<adapter_grvt::GrvtAdapter>,
    book_bridges: Vec<tokio::task::JoinHandle<()>>,
    transport_drainer: Option<tokio::task::JoinHandle<()>>,
    bridge_shutdown: watch::Sender<BridgeShutdownPhase>,
    adapters_stopped: bool,
    legacy_facade: Option<tokio::task::JoinHandle<()>>,
    fx_fatal: Arc<Mutex<Option<String>>>,
}

impl PaperPublicSources {
    pub async fn start(config_dir: &Path) -> Result<Self> {
        Self::start_internal(config_dir, IngressClock::new(Instant::now()), true).await
    }

    pub async fn start_with_ingress_clock(
        config_dir: &Path,
        ingress_clock: IngressClock,
    ) -> Result<Self> {
        Self::start_internal(config_dir, ingress_clock, false).await
    }

    async fn start_internal(
        config_dir: &Path,
        ingress_clock: IngressClock,
        legacy_compatibility: bool,
    ) -> Result<Self> {
        let registry = load_registry_from_dir(config_dir)
            .with_context(|| format!("load instrument registry from {}", config_dir.display()))?;
        let (ingress_senders, receivers, ingress_health) = ingress_lanes(ingress_clock.clone());
        let mut book_bridges = Vec::new();
        let (transport_receiver, transport_drainer) =
            spawn_transport_batch_drainer(receivers.transport);
        let (bridge_shutdown, bridge_shutdown_rx) = watch::channel(BridgeShutdownPhase::Running);
        let fx_fatal = Arc::new(Mutex::new(None));
        let audit_event_tx = ingress_senders.transport.clone();
        let audit_sink: Arc<dyn Fn(TransportObservation) + Send + Sync> = Arc::new(move |event| {
            let _ = audit_event_tx.try_send(event);
        });

        // Endpoints come from config/venues/*.toml via the registry; adapter
        // defaults apply when a field is blank (crate::venue_endpoints).
        let hl = Arc::new(
            crate::venue_endpoints::live_hyperliquid(&registry)
                .with_audit_sink(Arc::clone(&audit_sink)),
        );
        let lighter = Arc::new(
            crate::venue_endpoints::live_lighter(&registry)
                .with_audit_sink(Arc::clone(&audit_sink)),
        );
        let grvt = Arc::new(
            crate::venue_endpoints::live_grvt(&registry).with_audit_sink(Arc::clone(&audit_sink)),
        );

        wire_venue(
            adapter_hyperliquid::VENUE_CODE,
            Venue::HyperliquidXyz,
            Arc::clone(&hl),
            &registry,
            &ingress_senders.critical,
            WireVenueOptions {
                bridges: &mut book_bridges,
                shutdown: bridge_shutdown_rx.clone(),
            },
        )
        .await?;
        wire_venue(
            adapter_lighter::VENUE_CODE,
            Venue::LighterStandard,
            Arc::clone(&lighter),
            &registry,
            &ingress_senders.critical,
            WireVenueOptions {
                bridges: &mut book_bridges,
                shutdown: bridge_shutdown_rx.clone(),
            },
        )
        .await?;
        wire_venue(
            adapter_grvt::VENUE_CODE,
            Venue::Grvt,
            Arc::clone(&grvt),
            &registry,
            &ingress_senders.critical,
            WireVenueOptions {
                bridges: &mut book_bridges,
                shutdown: bridge_shutdown_rx,
            },
        )
        .await?;

        let fatal_sink = Arc::clone(&fx_fatal);
        let fx = LiveKrakenFx::spawn(
            load_live_fx_config(config_dir)?,
            Arc::new(move |reason| {
                if let Ok(mut state) = fatal_sink.lock() {
                    if state.is_none() {
                        *state = Some(reason);
                    }
                }
            }),
        )?;

        let (critical_receiver, transport_receiver, receiver, legacy_facade) =
            if legacy_compatibility {
                let (legacy_tx, legacy_rx) = mpsc::channel(ADAPTER_FANOUT_CAPACITY);
                let legacy_facade =
                    spawn_legacy_facade(receivers.critical, transport_receiver, legacy_tx);
                let (dummy_senders, dummy_receivers, _dummy_health) =
                    ingress_lanes(ingress_clock.clone());
                drop(dummy_senders);
                let (dummy_transport, dummy_drainer) =
                    spawn_transport_batch_drainer(dummy_receivers.transport);
                dummy_drainer.abort();
                (
                    dummy_receivers.critical,
                    dummy_transport,
                    legacy_rx,
                    Some(legacy_facade),
                )
            } else {
                let (legacy_tx, legacy_rx) = mpsc::channel(1);
                drop(legacy_tx);
                (receivers.critical, transport_receiver, legacy_rx, None)
            };

        Ok(Self {
            receiver,
            critical_receiver,
            transport_receiver,
            ingress_health,
            ingress_clock,
            fx,
            hl,
            lighter,
            grvt,
            book_bridges,
            transport_drainer: Some(transport_drainer),
            bridge_shutdown,
            adapters_stopped: false,
            legacy_facade,
            fx_fatal,
        })
    }

    pub fn fatal_diagnostic(&self) -> Option<String> {
        self.ingress_health.fatal_diagnostic()
    }

    pub fn fx_fatal_diagnostic(&self) -> Option<String> {
        self.fx_fatal.lock().ok().and_then(|value| value.clone())
    }

    pub async fn stop_ingress_producers(&mut self) -> Result<()> {
        if self.adapters_stopped {
            return Ok(());
        }
        let _ = self
            .bridge_shutdown
            .send(BridgeShutdownPhase::ShutdownIntent);
        let hl = self.hl.shutdown_role_sessions().await;
        let lighter = self.lighter.shutdown_role_sessions().await;
        let grvt = self.grvt.shutdown_role_sessions().await;
        let _ = self
            .bridge_shutdown
            .send(BridgeShutdownPhase::ProducersStopped);
        self.adapters_stopped = true;

        let mut errors = Vec::new();
        if let Err(error) = hl {
            errors.push(format!("shutdown Hyperliquid sessions: {error}"));
        }
        if let Err(error) = lighter {
            errors.push(format!("shutdown Lighter sessions: {error}"));
        }
        if let Err(error) = grvt {
            errors.push(format!("shutdown GRVT sessions: {error}"));
        }
        if errors.is_empty() {
            Ok(())
        } else {
            bail!(errors.join("; "))
        }
    }

    pub fn book_bridges_finished(&self) -> bool {
        self.book_bridges
            .iter()
            .all(tokio::task::JoinHandle::is_finished)
    }

    pub async fn join_book_bridges(&mut self) -> Result<()> {
        let mut errors = Vec::new();
        for bridge in self.book_bridges.drain(..) {
            if let Err(error) = bridge.await {
                errors.push(error.to_string());
            }
        }
        if let Some(facade) = self.legacy_facade.take() {
            facade.abort();
            let _ = facade.await;
        }
        if errors.is_empty() {
            Ok(())
        } else {
            bail!("book bridge join failed: {}", errors.join("; "))
        }
    }

    pub async fn shutdown(&mut self, fx_diagnostic_only: bool) -> Result<()> {
        let ingress_shutdown = self.stop_ingress_producers().await;
        let fx_shutdown = self
            .fx
            .shutdown_and_join()
            .await
            .context("shutdown Kraken FX");
        for bridge in self.book_bridges.drain(..) {
            bridge.abort();
            let _ = bridge.await;
        }
        if let Some(drainer) = self.transport_drainer.take() {
            drainer.abort();
            let _ = drainer.await;
        }
        ingress_shutdown?;
        if let Err(error) = fx_shutdown {
            if fx_diagnostic_only {
                eprintln!("diagnostic_only_fx shutdown error: {error:#}");
            } else {
                return Err(error);
            }
        }
        Ok(())
    }
}

struct WireVenueOptions<'a> {
    bridges: &'a mut Vec<tokio::task::JoinHandle<()>>,
    shutdown: watch::Receiver<BridgeShutdownPhase>,
}

async fn wire_venue<A: MarketDataAdapter + 'static>(
    venue_code: &str,
    venue: Venue,
    adapter: Arc<A>,
    registry: &InstrumentRegistry,
    event_tx: &CriticalIngressSender,
    options: WireVenueOptions<'_>,
) -> Result<()> {
    let discovered = adapter
        .discover_instruments()
        .await
        .with_context(|| format!("{venue_code} public discovery"))?;
    let mut instruments = Vec::new();
    let mut primary_channels = HashMap::new();
    let mut shadow_channels = HashMap::new();

    for ticker in Ticker::ALL {
        let ticker_text = ticker_text(ticker);
        let listing = registry
            .listing(venue_code, ticker_text)
            .with_context(|| format!("{venue_code}/{ticker_text} missing registry listing"))?;
        if !listing.listed {
            bail!("{venue_code}/{ticker_text} is not an active core listing");
        }
        let native = resolve_native_symbol(
            &listing.venue_symbol,
            ticker_text,
            listing.require_runtime_discover,
            &discovered,
        )
        .with_context(|| format!("{venue_code}/{ticker_text} unresolved after discovery"))?;
        let instrument = VenueInstrumentId::new(InstrumentRegistry::venue_id(venue_code), &native);
        instruments.push(instrument);

        let (primary_tx, primary_rx) = mpsc::channel(ADAPTER_FANOUT_CAPACITY);
        let (shadow_tx, shadow_rx) = mpsc::channel(ADAPTER_FANOUT_CAPACITY);
        primary_channels.insert(native.clone(), primary_tx);
        shadow_channels.insert(native, shadow_tx);
        options.bridges.push(spawn_bridge(
            BookKey::new(venue, ticker),
            PaperBookRole::Primary,
            primary_rx,
            event_tx.clone(),
            options.shutdown.clone(),
        ));
        options.bridges.push(spawn_bridge(
            BookKey::new(venue, ticker),
            PaperBookRole::Shadow,
            shadow_rx,
            event_tx.clone(),
            options.shutdown.clone(),
        ));
    }

    if instruments.len() != Ticker::ALL.len() {
        bail!(
            "{venue_code} resolved {} of 6 core tickers",
            instruments.len()
        );
    }
    let primary_instruments = instruments.clone();
    let primary_adapter = Arc::clone(&adapter);
    let shadow_adapter = Arc::clone(&adapter);
    subscribe_roles_concurrently(
        async move {
            primary_adapter
                .subscribe_books_multiplex(
                    MultiplexBookRequest {
                        role: ConnectionRole::Primary,
                        instruments: primary_instruments,
                    },
                    primary_channels,
                )
                .await
                .with_context(|| format!("{venue_code} primary multiplex subscription"))
                .map(|_| ())
        },
        async move {
            shadow_adapter
                .subscribe_books_multiplex(
                    MultiplexBookRequest {
                        role: ConnectionRole::Shadow,
                        instruments,
                    },
                    shadow_channels,
                )
                .await
                .with_context(|| format!("{venue_code} shadow multiplex subscription"))
                .map(|_| ())
        },
    )
    .await?;
    Ok(())
}

async fn subscribe_roles_concurrently<Primary, Shadow>(
    primary: Primary,
    shadow: Shadow,
) -> Result<()>
where
    Primary: Future<Output = Result<()>>,
    Shadow: Future<Output = Result<()>>,
{
    tokio::try_join!(primary, shadow)?;
    Ok(())
}

fn spawn_legacy_facade(
    mut critical: CriticalIngressReceiver,
    mut transport: TransportBatchReceiver,
    sender: mpsc::Sender<PaperAdapterEvent>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut coordinator = IngressCoordinator::new();
        let mut critical_open = true;
        let mut transport_open = true;
        while critical_open || transport_open {
            tokio::select! {
                event = critical.recv(), if critical_open => {
                    let Some(event) = event else {
                        critical_open = false;
                        continue;
                    };
                    if !forward_legacy_ingress(coordinator.push_critical(event), &sender).await {
                        return;
                    }
                }
                batch = transport.recv_batch(), if transport_open => {
                    let Some(batch) = batch else {
                        transport_open = false;
                        continue;
                    };
                    if !forward_legacy_ingress(
                        coordinator.push_transport_batch(batch),
                        &sender,
                    )
                    .await
                    {
                        return;
                    }
                }
            }
        }
    })
}

async fn forward_legacy_ingress(
    ready: std::result::Result<Vec<OrderedIngress>, Box<crate::paper_mvp::IngressFailure>>,
    sender: &mpsc::Sender<PaperAdapterEvent>,
) -> bool {
    let ready = match ready {
        Ok(ready) => ready,
        Err(error) => {
            let _ = sender
                .send(PaperAdapterEvent::Fatal(error.to_string()))
                .await;
            return false;
        }
    };
    for event in ready {
        let legacy = match event.payload {
            IngressPayload::Critical(CriticalIngress::Book(book)) => {
                Some(PaperAdapterEvent::Book(book))
            }
            IngressPayload::Critical(CriticalIngress::Rebuild { key, generation }) => {
                Some(PaperAdapterEvent::Rebuild { key, generation })
            }
            IngressPayload::Critical(CriticalIngress::Fatal(reason)) => {
                Some(PaperAdapterEvent::Fatal(reason))
            }
            IngressPayload::Transport(observation) => {
                Some(PaperAdapterEvent::Transport(observation))
            }
            IngressPayload::Critical(CriticalIngress::Tick | CriticalIngress::Stop(_)) => None,
        };
        if let Some(legacy) = legacy {
            if sender.send(legacy).await.is_err() {
                return false;
            }
        }
    }
    true
}

fn wire_transport_generation(wire: &BookWireMsg) -> Option<u64> {
    match wire {
        BookWireMsg::Snapshot(value) => value.transport.generation,
        BookWireMsg::Delta(value) => value.transport.generation,
    }
}

fn accepts_wire_generation(
    active_generation: Option<u64>,
    transport_generation: Option<u64>,
) -> bool {
    transport_generation.is_some() || active_generation.is_none_or(|generation| generation == 0)
}

fn spawn_bridge(
    key: BookKey,
    role: PaperBookRole,
    mut receiver: mpsc::Receiver<BookWireMsg>,
    sender: CriticalIngressSender,
    mut shutdown: watch::Receiver<BridgeShutdownPhase>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut fallback_cursor = 0_u64;
        let mut active_generation = None;
        let mut receiver_open = true;
        let mut shutdown_open = true;
        let mut shutdown_phase = *shutdown.borrow_and_update();
        let planned = loop {
            if shutdown_phase == BridgeShutdownPhase::ProducersStopped {
                while let Ok(wire) = receiver.try_recv() {
                    if !forward_wire(
                        key,
                        role,
                        wire,
                        &mut fallback_cursor,
                        &mut active_generation,
                        &sender,
                    )
                    .await
                    {
                        return;
                    }
                }
                break true;
            }
            tokio::select! {
                changed = shutdown.changed(), if shutdown_open => {
                    match changed {
                        Ok(()) => {
                            shutdown_phase = *shutdown.borrow_and_update();
                        }
                        Err(_) => {
                            shutdown_phase = *shutdown.borrow();
                            shutdown_open = false;
                            if shutdown_phase != BridgeShutdownPhase::ProducersStopped
                                && !receiver_open
                            {
                                break false;
                            }
                        }
                    }
                }
                wire = receiver.recv(), if receiver_open => {
                    match wire {
                        Some(wire) => {
                            if !forward_wire(
                                key,
                                role,
                                wire,
                                &mut fallback_cursor,
                                &mut active_generation,
                                &sender,
                            )
                            .await
                            {
                                return;
                            }
                        }
                        None => {
                            receiver_open = false;
                            shutdown_phase = *shutdown.borrow();
                            if shutdown_phase == BridgeShutdownPhase::Running {
                                break false;
                            }
                            if !shutdown_open
                                && shutdown_phase != BridgeShutdownPhase::ProducersStopped
                            {
                                break false;
                            }
                        }
                    }
                }
            }
            if !receiver_open && !shutdown_open {
                break false;
            }
        };
        if !planned {
            let _ = sender
                .send(CriticalIngress::Fatal(format!(
                    "book bridge closed: {key:?}/{role:?}"
                )))
                .await;
        }
    })
}

async fn forward_wire(
    key: BookKey,
    role: PaperBookRole,
    wire: BookWireMsg,
    fallback_cursor: &mut u64,
    active_generation: &mut Option<u64>,
    sender: &CriticalIngressSender,
) -> bool {
    let transport_generation = wire_transport_generation(&wire);
    if !accepts_wire_generation(*active_generation, transport_generation) {
        tracing::warn!(
            ?key,
            ?role,
            ?active_generation,
            "dropping untagged book wire after generation advance"
        );
        return true;
    }
    let normalized = normalize_wire(key, role, wire, fallback_cursor);
    let event = normalized.event;
    if role == PaperBookRole::Primary
        && active_generation.is_some_and(|generation| generation != event.generation)
        && sender
            .send(CriticalIngress::Rebuild {
                key,
                generation: event.generation,
            })
            .await
            .is_err()
    {
        return false;
    }
    *active_generation = Some(event.generation);
    sender
        .send_with_socket(CriticalIngress::Book(event), normalized.socket_receive)
        .await
        .is_ok()
}

#[derive(Serialize)]
struct CanonicalWireIdentity<'a> {
    bids: &'a [Level],
    asks: &'a [Level],
    source_event_time_ns: Option<i128>,
}

fn normalize_wire(
    key: BookKey,
    role: PaperBookRole,
    wire: BookWireMsg,
    fallback_cursor: &mut u64,
) -> NormalizedBookEvent {
    let (
        snapshot,
        source_cursor,
        cursor,
        bids,
        asks,
        source_event_time_ns,
        generation,
        socket_receive,
    ) = match wire {
        BookWireMsg::Snapshot(value) => (
            true,
            value.cursor,
            cursor_value(value.cursor, fallback_cursor),
            value.bids,
            value.asks,
            value.source_event_time_ns,
            value.transport.generation.unwrap_or_default(),
            value.transport.socket_receive,
        ),
        BookWireMsg::Delta(value) => (
            false,
            value.cursor,
            cursor_value(value.cursor, fallback_cursor),
            value.bids,
            value.asks,
            value.source_event_time_ns,
            value.transport.generation.unwrap_or_default(),
            value.transport.socket_receive,
        ),
    };
    let bids: Vec<_> = bids
        .into_iter()
        .map(|level| Level::new(level.unit_price_usd, level.canonical_qty))
        .collect();
    let asks: Vec<_> = asks
        .into_iter()
        .map(|level| Level::new(level.unit_price_usd, level.canonical_qty))
        .collect();
    let canonical_identity = canonical_identity(&bids, &asks, source_event_time_ns);
    NormalizedBookEvent {
        event: PaperBookEvent {
            key,
            role,
            generation,
            cursor,
            source_cursor,
            snapshot,
            bids,
            asks,
            source_event_time_ns,
            canonical_identity,
        },
        socket_receive,
    }
}

struct NormalizedBookEvent {
    event: PaperBookEvent,
    socket_receive: Option<venue_api::SocketReceiveStamp>,
}

fn canonical_identity(
    bids: &[Level],
    asks: &[Level],
    source_event_time_ns: Option<i128>,
) -> Vec<u8> {
    serde_json::to_vec(&CanonicalWireIdentity {
        bids,
        asks,
        source_event_time_ns,
    })
    .unwrap_or_default()
}

fn cursor_value(_cursor: SequenceCursor, fallback: &mut u64) -> u64 {
    *fallback = fallback.saturating_add(1);
    *fallback
}

pub const fn ticker_text(ticker: Ticker) -> &'static str {
    match ticker {
        Ticker::Nvda => "NVDA",
        Ticker::Tsla => "TSLA",
        Ticker::Msft => "MSFT",
        Ticker::Mu => "MU",
        Ticker::Sndk => "SNDK",
        Ticker::Crcl => "CRCL",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::Decimal;
    use std::{
        sync::Arc,
        time::{Duration, Instant},
    };

    #[test]
    fn shadow_identity_ignores_connection_local_generation_cursor_and_frame_kind() {
        let bids = vec![Level::new(Decimal::from(100), Decimal::ONE)];
        let asks = vec![Level::new(Decimal::from(101), Decimal::ONE)];
        let primary = canonical_identity(&bids, &asks, Some(42));
        let shadow = canonical_identity(&bids, &asks, Some(42));
        assert_eq!(primary, shadow);
        assert_ne!(
            primary,
            canonical_identity(&bids, &asks, Some(43)),
            "source event time remains part of cross-session identity"
        );
    }

    #[test]
    fn legacy_public_api_surface_still_compiles() {
        async fn start_with_legacy_arity(config_dir: &Path) -> Result<()> {
            let _sources = PaperPublicSources::start(config_dir).await?;
            Ok(())
        }
        fn take_legacy_receiver(sources: PaperPublicSources) {
            let _: mpsc::Receiver<PaperAdapterEvent> = sources.receiver;
        }

        let book = PaperBookEvent {
            key: BookKey::new(Venue::HyperliquidXyz, Ticker::Nvda),
            role: PaperBookRole::Primary,
            generation: 1,
            cursor: 1,
            source_cursor: SequenceCursor::Single { current: 1 },
            snapshot: true,
            bids: Vec::new(),
            asks: Vec::new(),
            source_event_time_ns: None,
            canonical_identity: Vec::new(),
        };
        let _: [PaperAdapterEvent; 4] = [
            PaperAdapterEvent::Book(book),
            PaperAdapterEvent::Rebuild {
                key: BookKey::new(Venue::HyperliquidXyz, Ticker::Nvda),
                generation: 2,
            },
            PaperAdapterEvent::Fatal("fatal".into()),
            PaperAdapterEvent::Transport(TransportObservation {
                venue_code: adapter_hyperliquid::VENUE_CODE.into(),
                instrument: None,
                role: ConnectionRole::Primary,
                connection_id: "legacy-api".into(),
                generation: 1,
                kind: venue_api::TransportEventKind::Connected,
                source_event_time_ns: None,
                receive: None,
                parse_done_monotonic_ns: None,
                raw_len: None,
                raw_blake3: None,
                cursor: None,
                detail_code: None,
            }),
        ];
        let _ = start_with_legacy_arity;
        let _ = take_legacy_receiver as fn(PaperPublicSources);
    }

    #[test]
    fn bridge_cursor_is_local_for_lighter_nonce_chain() {
        let mut cursor = 0;

        assert_eq!(
            cursor_value(
                SequenceCursor::PreviousCurrent {
                    previous: 1_000,
                    current: 1_001,
                },
                &mut cursor,
            ),
            1
        );
        assert_eq!(
            cursor_value(
                SequenceCursor::PreviousCurrent {
                    previous: 1_001,
                    current: 1_250,
                },
                &mut cursor,
            ),
            2
        );
    }
    fn refresh_snapshot(
        coin: &str,
        source_event_time_ns: i128,
        bid: Decimal,
        ask: Decimal,
    ) -> venue_api::SnapshotMsg {
        venue_api::SnapshotMsg {
            instrument: VenueInstrumentId::new(
                InstrumentRegistry::venue_id("hyperliquid_xyz"),
                coin,
            ),
            ingest_seq: core_domain::IngestSeq::ZERO,
            cursor: SequenceCursor::Single { current: 1 },
            bids: vec![core_domain::BookSideLevel {
                unit_price_usd: bid,
                canonical_qty: Decimal::ONE,
            }],
            asks: vec![core_domain::BookSideLevel {
                unit_price_usd: ask,
                canonical_qty: Decimal::ONE,
            }],
            source_event_time_ns: Some(source_event_time_ns),
            client_receive_time_ns: 1,
            schema_version: 1,
            transport: venue_api::BookTransportMeta::default(),
        }
    }

    #[tokio::test]
    async fn untagged_snapshot_cannot_reset_a_reconnected_bridge_to_generation_zero() {
        let (wire_tx, wire_rx) = mpsc::channel(4);
        let (senders, mut receivers, _health) = crate::paper_mvp::ingress_lanes_with_limits(
            crate::paper_mvp::IngressClock::new(Instant::now()),
            crate::paper_mvp::IngressLimits {
                critical_items: 4,
                ..crate::paper_mvp::IngressLimits::default()
            },
        );
        let bridge = spawn_bridge(
            BookKey::new(Venue::HyperliquidXyz, Ticker::Nvda),
            PaperBookRole::Primary,
            wire_rx,
            senders.critical,
            tokio::sync::watch::channel(BridgeShutdownPhase::Running).1,
        );

        let mut tagged =
            refresh_snapshot("xyz:NVDA", 1_000, Decimal::from(100), Decimal::from(101));
        tagged.transport.generation = Some(1);
        wire_tx.send(BookWireMsg::Snapshot(tagged)).await.unwrap();
        assert!(
            matches!(receivers.critical.recv().await.map(|value| value.payload), Some(CriticalIngress::Book(event)) if event.generation == 1)
        );

        wire_tx
            .send(BookWireMsg::Snapshot(refresh_snapshot(
                "xyz:NVDA",
                1_001,
                Decimal::from(100),
                Decimal::from(101),
            )))
            .await
            .unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(30), receivers.critical.recv())
                .await
                .is_err()
        );

        bridge.abort();
    }

    #[tokio::test]
    async fn two_phase_quiesce_handles_shadow_close_and_retained_primary_sender() {
        let (primary_wire_tx, primary_wire_rx) = mpsc::channel(4);
        let (shadow_wire_tx, shadow_wire_rx) = mpsc::channel(4);
        let (senders, mut receivers, _health) = crate::paper_mvp::ingress_lanes_with_limits(
            crate::paper_mvp::IngressClock::new(Instant::now()),
            crate::paper_mvp::IngressLimits {
                critical_items: 8,
                ..crate::paper_mvp::IngressLimits::default()
            },
        );
        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(BridgeShutdownPhase::Running);
        let primary_bridge = spawn_bridge(
            BookKey::new(Venue::HyperliquidXyz, Ticker::Nvda),
            PaperBookRole::Primary,
            primary_wire_rx,
            senders.critical.clone(),
            shutdown_rx.clone(),
        );
        let mut shadow_bridge = spawn_bridge(
            BookKey::new(Venue::HyperliquidXyz, Ticker::Nvda),
            PaperBookRole::Shadow,
            shadow_wire_rx,
            senders.critical.clone(),
            shutdown_rx,
        );
        primary_wire_tx
            .send(BookWireMsg::Snapshot(refresh_snapshot(
                "xyz:NVDA",
                1_000,
                Decimal::from(100),
                Decimal::from(101),
            )))
            .await
            .unwrap();
        shadow_wire_tx
            .send(BookWireMsg::Snapshot(refresh_snapshot(
                "xyz:NVDA",
                1_001,
                Decimal::from(100),
                Decimal::from(101),
            )))
            .await
            .unwrap();
        let retained_primary_sender = primary_wire_tx.clone();

        shutdown_tx
            .send(BridgeShutdownPhase::ShutdownIntent)
            .unwrap();
        drop(shadow_wire_tx);
        assert!(
            tokio::time::timeout(Duration::from_millis(30), &mut shadow_bridge)
                .await
                .is_err(),
            "a bridge whose sender closes during shutdown intent must await producers-stopped"
        );

        shutdown_tx
            .send(BridgeShutdownPhase::ProducersStopped)
            .unwrap();
        tokio::time::timeout(Duration::from_millis(100), primary_bridge)
            .await
            .expect("producers-stopped must release a bridge with a retained sender clone")
            .unwrap();
        tokio::time::timeout(Duration::from_millis(100), shadow_bridge)
            .await
            .expect("producers-stopped must release a bridge whose sender closed during intent")
            .unwrap();

        let first = receivers.critical.recv().await.unwrap();
        let second = receivers.critical.recv().await.unwrap();
        let roles = [&first, &second]
            .into_iter()
            .map(|event| match &event.payload {
                CriticalIngress::Book(book) => book.role,
                other => panic!("planned shutdown emitted non-book ingress: {other:?}"),
            })
            .collect::<Vec<_>>();
        assert!(roles.contains(&PaperBookRole::Primary));
        assert!(roles.contains(&PaperBookRole::Shadow));
        assert!(
            matches!(
                receivers.critical.try_recv(),
                Err(mpsc::error::TryRecvError::Empty)
            ),
            "two-phase producer quiesce must not synthesize a fatal"
        );

        let mut coordinator = crate::paper_mvp::IngressCoordinator::new();
        coordinator.push_critical(first).unwrap();
        coordinator.push_critical(second).unwrap();
        let stop = crate::paper_mvp::stamped_critical(
            &senders.clock,
            CriticalIngress::Stop(crate::paper_mvp::StopRequest::new(
                "ingress-producers-quiesced",
            )),
        );
        let stop_sequence = stop.stamp.ingress_sequence;
        coordinator.push_critical(stop).unwrap();
        coordinator.finish_through(stop_sequence).unwrap();

        drop(retained_primary_sender);
        drop(primary_wire_tx);
    }

    #[tokio::test]
    async fn bridge_sender_close_without_shutdown_intent_is_fatal() {
        let (wire_tx, wire_rx) = mpsc::channel(1);
        let (senders, mut receivers, _health) = crate::paper_mvp::ingress_lanes_with_limits(
            crate::paper_mvp::IngressClock::new(Instant::now()),
            crate::paper_mvp::IngressLimits {
                critical_items: 2,
                ..crate::paper_mvp::IngressLimits::default()
            },
        );
        let (_shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(BridgeShutdownPhase::Running);
        let bridge = spawn_bridge(
            BookKey::new(Venue::HyperliquidXyz, Ticker::Nvda),
            PaperBookRole::Shadow,
            wire_rx,
            senders.critical,
            shutdown_rx,
        );

        drop(wire_tx);
        let fatal = tokio::time::timeout(Duration::from_millis(100), receivers.critical.recv())
            .await
            .expect("unplanned sender close must emit a fatal")
            .expect("critical ingress must remain open for the fatal");
        assert!(
            matches!(fatal.payload, CriticalIngress::Fatal(reason) if reason.contains("book bridge closed"))
        );
        tokio::time::timeout(Duration::from_millis(100), bridge)
            .await
            .expect("bridge must exit after reporting an unplanned close")
            .unwrap();
    }

    #[tokio::test]
    async fn role_subscriptions_are_polled_concurrently() {
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let primary_barrier = Arc::clone(&barrier);
        let primary = async move {
            primary_barrier.wait().await;
            Ok::<(), anyhow::Error>(())
        };
        let shadow = async move {
            barrier.wait().await;
            Ok::<(), anyhow::Error>(())
        };

        tokio::time::timeout(
            Duration::from_millis(100),
            subscribe_roles_concurrently(primary, shadow),
        )
        .await
        .expect("both subscriptions must be polled before either can complete")
        .unwrap();
    }
}
