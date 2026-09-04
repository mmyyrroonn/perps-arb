//! Wire helpers, book bridge, timer/FX ingest, and FX/actor config.
//! Extracted verbatim from the former monolithic public_path.rs (T7).

use super::*;

// ---------------------------------------------------------------------------
// Wire helpers
// ---------------------------------------------------------------------------

pub fn cursor_token(cursor: &SequenceCursor) -> String {
    match cursor {
        SequenceCursor::FullSnapshotNoSequence => "full".into(),
        SequenceCursor::Single { current } => format!("s:{current}"),
        SequenceCursor::Range { first, last } => format!("r:{first}:{last}"),
        SequenceCursor::PreviousCurrent { previous, current } => {
            format!("pc:{previous}:{current}")
        }
    }
}

pub fn source_meta_for_wire(venue_code: &str, msg: &BookWireMsg) -> EventSourceMeta {
    match msg {
        BookWireMsg::Snapshot(s) => EventSourceMeta {
            venue: venue_code.into(),
            instrument: s.instrument.native_symbol.clone(),
            stream: "book_snapshot".into(),
            source_event_time_ns: s.source_event_time_ns,
            venue_cursor: cursor_token(&s.cursor),
            adapter_schema_version: s.schema_version,
            socket_receive: s.transport.socket_receive,
            parse_done_monotonic_ns: s.transport.parse_done_monotonic_ns,
            generation: s.transport.generation,
            raw_blake3: s.transport.raw_blake3,
        },
        BookWireMsg::Delta(d) => EventSourceMeta {
            venue: venue_code.into(),
            instrument: d.instrument.native_symbol.clone(),
            stream: "book_delta".into(),
            source_event_time_ns: d.source_event_time_ns,
            venue_cursor: cursor_token(&d.cursor),
            adapter_schema_version: d.schema_version,
            socket_receive: d.transport.socket_receive,
            parse_done_monotonic_ns: d.transport.parse_done_monotonic_ns,
            generation: d.transport.generation,
            raw_blake3: d.transport.raw_blake3,
        },
    }
}

pub fn assign_ingest_seq(msg: BookWireMsg, seq: IngestSeq) -> BookWireMsg {
    match msg {
        BookWireMsg::Snapshot(mut s) => {
            s.ingest_seq = seq;
            BookWireMsg::Snapshot(s)
        }
        BookWireMsg::Delta(mut d) => {
            d.ingest_seq = seq;
            BookWireMsg::Delta(d)
        }
    }
}

pub fn actor_key(venue_code: &str, native_symbol: &str) -> String {
    format!("{venue_code}|{native_symbol}")
}

/// Resolve registry listing to a native symbol via discovery (fail closed on PLACEHOLDER).
pub fn resolve_native_symbol(
    listing_symbol: &str,
    ticker: &str,
    require_runtime_discover: bool,
    discovered: &[VenueInstrumentMeta],
) -> Option<String> {
    let is_placeholder = listing_symbol.to_ascii_uppercase().contains("PLACEHOLDER");
    if !is_placeholder && !require_runtime_discover {
        return Some(listing_symbol.to_string());
    }
    let mut exact = discovered
        .iter()
        .filter(|meta| meta.base.eq_ignore_ascii_case(ticker));
    let resolved = exact.next()?;
    if exact.next().is_some() {
        return None;
    }
    Some(resolved.id.native_symbol.clone())
}
// ---------------------------------------------------------------------------
// Book bridge: unassigned adapter wire → ingress → assigned → actor
// ---------------------------------------------------------------------------

/// Spawn a bridge that durable-logs every book wire message then publishes to the actor.
#[allow(clippy::too_many_arguments)]
pub fn spawn_book_bridge(
    venue_code: String,
    native_symbol: String,
    canonical_ticker: String,
    aliases: Arc<Mutex<CanonicalInstrumentAliases>>,
    mut rx: mpsc::Receiver<BookWireMsg>,
    ingress: Arc<IngressCoordinator>,
    actor: BookActorHandle,
    shadow_hub: Option<ShadowMatchHub>,
    fatal: Arc<PublicFatalState>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            let semantic_msg = match aliases.lock() {
                Ok(registry) => registry.canonicalize_book_wire(&venue_code, &msg),
                Err(_) => None,
            };
            let Some(semantic_msg) = semantic_msg else {
                warn!(
                    venue = %venue_code,
                    symbol = %native_symbol,
                    "unknown or ambiguous book alias; semantic update dropped"
                );
                continue;
            };
            let semantic_ticker = match &semantic_msg {
                BookWireMsg::Snapshot(s) => s.instrument.native_symbol.as_str(),
                BookWireMsg::Delta(d) => d.instrument.native_symbol.as_str(),
            };
            if semantic_ticker != canonical_ticker {
                warn!(
                    venue = %venue_code,
                    symbol = %native_symbol,
                    expected = %canonical_ticker,
                    resolved = %semantic_ticker,
                    "book alias changed after wiring; semantic update dropped"
                );
                continue;
            }
            let source = source_meta_for_wire(&venue_code, &semantic_msg);
            let payload = match serde_json::to_vec(&semantic_msg) {
                Ok(p) => p,
                Err(e) => {
                    warn!(
                        venue = %venue_code,
                        symbol = %native_symbol,
                        error = %e,
                        "book wire serialize failed; fail closed"
                    );
                    fatal.fail(format!("book wire serialize failed: {e}"));
                    break;
                }
            };
            let input = RawInput {
                schema_version: RAW_ENVELOPE_SCHEMA,
                payload,
                source,
            };
            match ingress.ingest(input).await {
                Ok(meta) => {
                    if let Some(hub) = shadow_hub.as_ref() {
                        hub.observe_wire(
                            &venue_code,
                            &canonical_ticker,
                            ConnectionRole::Primary,
                            &msg,
                        );
                    }
                    let assigned = assign_ingest_seq(msg, meta.ingest_seq);
                    if let Err(e) = actor.send_wire(assigned).await {
                        warn!(
                            venue = %venue_code,
                            symbol = %native_symbol,
                            error = %e,
                            "actor mailbox closed; fail closed"
                        );
                        fatal.fail(format!("actor mailbox closed: {e}"));
                        break;
                    }
                }
                Err(e) => {
                    warn!(
                        venue = %venue_code,
                        symbol = %native_symbol,
                        error = %e,
                        "ingress book wire failed; fail closed"
                    );
                    fatal.fail(format!("ingress book wire failed: {e}"));
                    break;
                }
            }
        }
    })
}

// ---------------------------------------------------------------------------
// FX / timer durable samples
// ---------------------------------------------------------------------------

/// Ingest a timer heartbeat sample (not every 25ms tick — sampled ~1s).
pub async fn ingest_timer_sample(
    ingress: &IngressCoordinator,
    mono_ns: u128,
    tick_n: u64,
) -> Result<AssignedMeta> {
    let payload = serde_json::to_vec(&serde_json::json!({
        "kind": "timer_heartbeat",
        "tick": tick_n,
        "mono_ns": mono_ns,
    }))
    .context("serialize timer sample")?;
    let input = RawInput {
        schema_version: RAW_ENVELOPE_SCHEMA,
        payload,
        source: EventSourceMeta {
            venue: "timer".into(),
            instrument: String::new(),
            stream: "heartbeat".into(),
            source_event_time_ns: None,
            venue_cursor: format!("tick:{tick_n}"),
            adapter_schema_version: 1,
            ..Default::default()
        },
    };
    Ok(ingress.ingest(input).await?)
}

/// Ingest FX evaluate snapshot (fail-closed status is part of payload).
pub async fn ingest_fx_sample(
    ingress: &IngressCoordinator,
    fx: &LiveKrakenFx,
    now_utc_ns: i128,
) -> Result<AssignedMeta> {
    let input = fx.raw_input(now_utc_ns)?;
    Ok(ingress.ingest(input).await?)
}

// ---------------------------------------------------------------------------
// Live public wiring
// ---------------------------------------------------------------------------

/// Book actor handle registry for bridges and shutdown.
pub type ActorMap = HashMap<String, BookActorHandle>;

/// Construct live FX from `config/reference_fx.toml`.
pub fn load_live_fx_config(config_dir: &Path) -> Result<reference_fx::KrakenLiveConfig> {
    let path = config_dir.join("reference_fx.toml");
    let cfg = ReferenceFxConfig::load_from_path(&path)
        .with_context(|| format!("load {}", path.display()))?;
    Ok(cfg
        .kraken_live_config()
        .context("validate live Kraken FX policy")?
        .clone())
}

/// Fixture FX for offline construction tests (no network).
pub fn load_fixture_fx(config_dir: &Path) -> Result<ReferenceFxAdapter> {
    use reference_fx::{FixtureTick, FxPair};
    use rust_decimal_macros::dec;
    use std::collections::HashMap as Map;

    let path = config_dir.join("reference_fx.toml");
    let cfg = if path.exists() {
        ReferenceFxConfig::load_from_path(&path)
            .with_context(|| format!("load {}", path.display()))?
    } else {
        ReferenceFxConfig::default()
    };
    let mut ticks = Map::new();
    ticks.insert(
        FxPair::UsdtUsd,
        FixtureTick {
            pair: FxPair::UsdtUsd,
            bid: dec!(0.9999),
            ask: dec!(1.0001),
            source_time_utc_ns: Some(1_700_000_000_000_000_000),
            receive_time_utc_ns: 1_700_000_000_000_000_000,
        },
    );
    ticks.insert(
        FxPair::UsdcUsd,
        FixtureTick {
            pair: FxPair::UsdcUsd,
            bid: dec!(0.9998),
            ask: dec!(1.0002),
            source_time_utc_ns: Some(1_700_000_000_000_000_000),
            receive_time_utc_ns: 1_700_000_000_000_000_000,
        },
    );
    Ok(ReferenceFxAdapter::fixture(cfg, ticks))
}

pub(super) fn book_actor_config(mode: SequenceMode, schema: u16) -> BookActorConfig {
    BookActorConfig {
        sequence_mode: mode,
        max_buffer_msgs: 10_000,
        expected_schema_version: schema,
    }
}
