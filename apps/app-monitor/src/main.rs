//! perps-monitor - public market-data monitor (NullExecution only).
//!
//! ```text
//! perps-monitor --config config --data data/run-<id>
//! perps-monitor --config config --data data/run-x --dry-run
//! perps-monitor --config config --data data/run-x --fixture
//! perps-monitor --config config --data data/run-x --duration 10m --planned-stop
//! ```

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{bail, Context, Result};
use app_monitor::derived_dispatch::{
    complete_cleanup_with_fatal, ensure_empty_live_ingress, final_derived_stop_reason,
    race_with_fatal, DerivedDispatch, DerivedProgress, FatalRace, LIVE_DERIVED_QUEUE_CAPACITY,
};
use app_monitor::derived_worker::DerivedWorker;
use app_monitor::execution;
use app_monitor::fixture::{
    evaluation_config_hash, production_evaluation_policy, structural_config_hash,
    synthetic_root_input, validate_runtime_simulation_policy,
};
use app_monitor::public_path::{
    ingest_fx_sample, ingest_timer_sample, load_transport_audit_runtime_config, parse_duration_arg,
    resolve_final_planned_stop, start_live_public_path, ContinuousReadyTracker,
    PublicConstructionGraph, PublicRuntime,
};
use app_monitor::run_manifest::{
    write_run_manifest, MonitorRunManifest, NYSE_CALENDAR_SNAPSHOT_FILENAME,
    SIMULATION_POLICY_SNAPSHOT_FILENAME,
};
use chrono::Datelike;
use clap::Parser;
use core_domain::hash::stable_payload_hash;
use instrument_registry::load_registry_from_dir;
use market_data::timer::{spawn_timer_ticks, TIMER_INTERVAL};
use market_data::{AssignedMeta, IngressCoordinator, OutboxDispatcher};
use opportunity_engine::{
    pipeline_domain_order_hash, DerivedEventSequencer, EngineConfig, LifecycleThresholds,
    ScheduleNoise, StatefulDerivedEngine,
};
use reference_fx::ReferenceFxConfig;
use rust_decimal_macros::dec;
use simulation::StructuralSimulationPolicy;
use storage::{DerivedStore, RawEventLog};
use tracing::{info, warn};

/// Public-only perps arb monitor (M0). No live trading / auth.
#[derive(Debug, Parser)]
#[command(
    name = "perps-monitor",
    about = "US equities perps arb monitor - public market data, NullExecution only"
)]
struct Cli {
    /// Config directory (instruments.toml, pairs.toml, fees.toml, venues/).
    #[arg(long, default_value = "config")]
    config: PathBuf,

    /// Run data directory (raw log + derived.db + run_manifest.json).
    #[arg(long, default_value = "data/paper-mvp")]
    data: PathBuf,

    /// Run the compact 100k public-data paper simulation path.
    #[arg(long, default_value_t = false)]
    paper_mvp: bool,

    /// Use the legacy raw/derived monitor path. The compact paper MVP is the default.
    #[arg(long, default_value_t = false, conflicts_with = "paper_mvp")]
    legacy_monitor: bool,

    /// Load config + open storage, then exit (no event loop).
    #[arg(long, default_value_t = false)]
    dry_run: bool,

    /// Process one synthetic fixture root through the 10-70 pipeline and exit.
    /// Isolated from public mode — public path never falls back to fixture.
    #[arg(long, default_value_t = false)]
    fixture: bool,

    /// Auto-stop after duration (e.g. `10m`, `30s`, `1h`). Implies graceful stop.
    #[arg(long, value_name = "DUR")]
    duration: Option<String>,

    /// Record planned stop in the run manifest on graceful shutdown.
    #[arg(long, default_value_t = false)]
    planned_stop: bool,
}

struct PublicCleanupOutcome {
    observed_derived_fatal: Option<String>,
    derived_finalization_error: Option<String>,
    runtime_fatal: Option<String>,
}

impl PublicCleanupOutcome {
    fn diagnostic(&self) -> Option<&str> {
        self.observed_derived_fatal
            .as_deref()
            .or(self.derived_finalization_error.as_deref())
            .or(self.runtime_fatal.as_deref())
    }
}

async fn cleanup_public_run(
    runtime: Option<&mut PublicRuntime>,
    derived_dispatch: &mut DerivedDispatch,
    dispatcher: &OutboxDispatcher,
    derived: &DerivedStore,
    ingress: &IngressCoordinator,
) -> PublicCleanupOutcome {
    let mut observed_derived_fatal = None;
    let mut runtime_fatal = None;
    if let Some(runtime) = runtime {
        complete_cleanup_with_fatal(
            derived_dispatch.fatal_receiver(),
            runtime.shutdown_semantic_producers(),
            |diagnostic| {
                warn!(error = %diagnostic, "derived fatal observed during semantic shutdown; completing safe cleanup");
                observed_derived_fatal = Some(diagnostic);
            },
        )
        .await;
        if observed_derived_fatal.is_none() {
            complete_cleanup_with_fatal(
                derived_dispatch.fatal_receiver(),
                runtime.flush_audit(),
                |diagnostic| {
                    warn!(error = %diagnostic, "derived fatal observed during audit flush; completing safe cleanup");
                    observed_derived_fatal = Some(diagnostic);
                },
            )
            .await;
        } else {
            runtime.flush_audit().await;
        }
        runtime_fatal = runtime.fatal_diagnostic();
    }

    let derived_finalization_error = derived_dispatch
        .finalize_through_outbox(dispatcher, derived, ingress)
        .await
        .err()
        .map(|error| format!("{error:#}"));
    PublicCleanupOutcome {
        observed_derived_fatal,
        derived_finalization_error,
        runtime_fatal,
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    init_tracing();
    let cli = Cli::parse();
    run(cli).await
}

fn preflight_pristine_live_data(data: &std::path::Path) -> Result<core_domain::IngestSeq> {
    let last_seq = RawEventLog::open_reader(data)
        .with_context(|| format!("read-only raw preflight {}", data.display()))?
        .last_valid_seq();
    ensure_empty_live_ingress(last_seq)?;
    if data.exists() {
        if !data.is_dir() {
            bail!("live data path is not a directory: {}", data.display());
        }
        if std::fs::read_dir(data)
            .with_context(|| format!("read live data directory {}", data.display()))?
            .next()
            .transpose()
            .with_context(|| format!("inspect live data directory {}", data.display()))?
            .is_some()
        {
            bail!(
                "live data directory must be pristine before startup: {}",
                data.display()
            );
        }
    }
    Ok(last_seq)
}

fn nyse_calendar_year_for_started_at(started_at_utc: &str) -> Result<i32> {
    let started_utc = chrono::DateTime::parse_from_rfc3339(started_at_utc)
        .context("parse monitor start time")?
        .with_timezone(&chrono::Utc);
    Ok(reporting::ny_session_date(started_utc).year())
}

async fn run(cli: Cli) -> Result<()> {
    if cli.paper_mvp && cli.fixture {
        bail!("--paper-mvp and --fixture are mutually exclusive");
    }
    let compact_paper_route = cli.paper_mvp || (!cli.legacy_monitor && !cli.fixture);
    if compact_paper_route {
        let duration = cli
            .duration
            .as_deref()
            .map(parse_duration_arg)
            .transpose()
            .context("parse --duration for paper MVP")?;
        return app_monitor::paper_mvp::run(
            &cli.config,
            &cli.data,
            cli.dry_run,
            duration,
            cli.planned_stop,
        )
        .await;
    }
    if cli.dry_run && cli.fixture {
        bail!("--dry-run and --fixture are mutually exclusive");
    }
    if cli.fixture && cli.duration.is_some() {
        bail!("--fixture and --duration are mutually exclusive");
    }
    if cli.dry_run && cli.duration.is_some() {
        bail!("--dry-run and --duration are mutually exclusive");
    }

    let run_duration: Option<Duration> = match &cli.duration {
        Some(s) => Some(parse_duration_arg(s).with_context(|| format!("--duration {s}"))?),
        None => None,
    };

    let started = utc_now_rfc3339();
    let run_year = nyse_calendar_year_for_started_at(&started)?;

    // 1. Execution port boundary: NullExecution only (type-system enforced).
    let _port = execution::default_port();
    info!(execution = "NullExecution", "execution port bound");
    let transport_config = load_transport_audit_runtime_config(&cli.config)?;

    // 2. Load config snapshot -> full structural + evaluation hashes + construction graph.
    let registry = load_registry_from_dir(&cli.config)
        .with_context(|| format!("load registry from {}", cli.config.display()))?;
    let fx_path = cli.config.join("reference_fx.toml");
    let fx_cfg = ReferenceFxConfig::load_from_path(&fx_path)
        .with_context(|| format!("load FX config from {}", fx_path.display()))?;
    let sim_path = cli.config.join("simulation.toml");
    let sim_body = std::fs::read(&sim_path)
        .with_context(|| format!("read simulation config {}", sim_path.display()))?;
    let sim_text = std::str::from_utf8(&sim_body)
        .with_context(|| format!("simulation config is not UTF-8: {}", sim_path.display()))?;
    let sim_policy = StructuralSimulationPolicy::parse_toml(sim_text)
        .map_err(|e| anyhow::anyhow!("parse simulation config from {}: {e}", sim_path.display()))?;
    validate_runtime_simulation_policy(&sim_policy).map_err(anyhow::Error::msg)?;
    let calendar_path = cli
        .config
        .join("calendars")
        .join(format!("nyse_{run_year}.json"));
    let calendar_body = std::fs::read(&calendar_path)
        .with_context(|| format!("read NYSE calendar {}", calendar_path.display()))?;
    let calendar_text = std::str::from_utf8(&calendar_body)
        .with_context(|| format!("NYSE calendar is not UTF-8: {}", calendar_path.display()))?;
    let nyse_calendar = reporting::parse_nyse_calendar_json(calendar_text)
        .with_context(|| format!("validate NYSE calendar {}", calendar_path.display()))?;
    if nyse_calendar.file.content_hash == "PLACEHOLDER" {
        bail!(
            "production/monitor NYSE calendar content_hash must not be PLACEHOLDER: {}",
            calendar_path.display()
        );
    }
    let cfg_hash = structural_config_hash(&registry, &fx_cfg, &sim_policy);
    let cfg_hash_hex = hex::encode(cfg_hash);
    let eval_policy = production_evaluation_policy();
    let eval_hash = evaluation_config_hash(&eval_policy);
    let eval_hash_hex = hex::encode(eval_hash);
    let fx_cfg_present = fx_path.exists();
    let graph = PublicConstructionGraph::from_registry(&registry, fx_cfg_present);
    if !cli.fixture && !cli.dry_run {
        graph
            .assert_public_invariants()
            .context("public construction graph invariants")?;
    }
    let preflight_last_seq = if cli.fixture {
        core_domain::IngestSeq::ZERO
    } else {
        preflight_pristine_live_data(&cli.data)?
    };

    info!(
        metadata_version = %registry.metadata_version(),
        fee_version = %registry.fee_version(),
        venue_structural_version = %registry.venue_structural_version(),
        fx_provider_version = %fx_cfg.provider_version,
        structural_config_hash = %cfg_hash_hex,
        evaluation_config_hash = %eval_hash_hex,
        venues = registry.venues().len(),
        core_adapters = ?graph.core_adapters,
        enabled_pairs = graph.enabled_pair_count,
        extended_is_core_pair = graph.extended_is_core_pair,
        "config snapshot loaded"
    );

    let run_id = cli
        .data
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("run")
        .to_string();
    if cli.dry_run {
        info!("dry-run complete; exiting without data-directory writes");
        println!(
            "perps-monitor dry-run ok run_id={run_id} structural_config_hash={cfg_hash_hex} evaluation_config_hash={eval_hash_hex} last_seq={} core_adapters={} fx={}",
            preflight_last_seq.0,
            graph.core_adapters.len(),
            graph.fx_configured
        );
        return Ok(());
    }

    // Open storage before the first data-directory write. RawEventLog's
    // cross-process bootstrap lock must own creation and durability of a
    // missing run-directory chain; pre-creating it would weaken the raw ack
    // boundary on a later power loss.
    let derived_path = cli.data.join("derived.db");
    let ingress = IngressCoordinator::open(&cli.data).context("open ingress (raw + sqlite)")?;
    let last_seq = ingress.last_valid_seq();
    info!(
        last_valid_seq = last_seq.0,
        data = %cli.data.display(),
        "storage opened"
    );

    std::fs::write(
        cli.data.join(NYSE_CALENDAR_SNAPSHOT_FILENAME),
        &calendar_body,
    )
    .context("write exact NYSE calendar snapshot")?;

    std::fs::write(
        cli.data.join(SIMULATION_POLICY_SNAPSHOT_FILENAME),
        &sim_body,
    )
    .context("write exact simulation policy snapshot")?;

    let mode = if cli.fixture {
        "fixture"
    } else {
        "live-public"
    };

    let mut manifest = MonitorRunManifest {
        run_id: run_id.clone(),
        started_at_utc: started,
        config_dir: cli.config.display().to_string(),
        data_dir: cli.data.display().to_string(),
        structural_config_hash: cfg_hash_hex.clone(),
        instrument_metadata_version: registry.metadata_version().to_string(),
        fee_version: registry.fee_version().to_string(),
        execution_port: "NullExecution".into(),
        mode: mode.into(),
        nyse_calendar_snapshot_filename: NYSE_CALENDAR_SNAPSHOT_FILENAME.into(),
        nyse_calendar_version: nyse_calendar.file.calendar_version.clone(),
        nyse_calendar_content_hash: nyse_calendar.computed_content_hash.clone(),
        simulation_policy_snapshot_filename: SIMULATION_POLICY_SNAPSHOT_FILENAME.into(),
        simulation_policy_hash: hex::encode(sim_policy.policy_hash()),
        planned_stop: false,
        notes: if mode == "live-public" {
            "M0 public monitor: three core adapters + FX + actors + ingress (Extended candidate)"
                .into()
        } else {
            format!("M0 monitor mode={mode}")
        },
    };
    write_run_manifest(&cli.data, &manifest).context("write run_manifest.json")?;

    // V7: IngressCoordinator owns the sole production RawEventLog writer.
    let derived = DerivedStore::open(&derived_path).context("open DerivedStore")?;
    info!(
        raw_last_seq = last_seq.0,
        derived = %derived.path().display(),
        "raw log (via ingress) + derived store ready"
    );

    std::fs::write(
        cli.data.join("structural_config_hash.hex"),
        format!("{cfg_hash_hex}\n"),
    )
    .context("write structural_config_hash.hex")?;
    std::fs::write(
        cli.data.join("evaluation_config_hash.hex"),
        format!("{eval_hash_hex}\n"),
    )
    .context("write evaluation_config_hash.hex")?;

    // 4. Outbox (public path; NullExecution only).
    let dispatcher = OutboxDispatcher::new();

    if cli.fixture {
        // Isolated fixture path — never used as fallback from public mode.
        // No online worker subscriber (avoids empty-scope collision on same root).
        use market_data::RawInput;
        let payload = b"fixture_root_v1";
        let meta = ingress
            .ingest(RawInput::new(2, payload.to_vec()))
            .await
            .context("ingress fixture raw frame")?;
        let root_raw_hash = stable_payload_hash(payload);
        let input = synthetic_root_input(meta.ingest_seq.0, cfg_hash, root_raw_hash);
        let mut engine = StatefulDerivedEngine::new(EngineConfig {
            structural_config_hash: cfg_hash,
            evaluation_config_hash: eval_hash,
            lifecycle_thresholds: LifecycleThresholds::from_open(dec!(5), dec!(1)),
            simulation_policy: sim_policy.clone(),
        });
        let fixture_seq =
            DerivedEventSequencer::open(&derived_path).context("open sequencer for fixture")?;
        let batches = engine
            .process_and_commit(&fixture_seq, &input, ScheduleNoise::None)
            .context("fixture pipeline process_and_commit")?;
        let semantic = pipeline_domain_order_hash(&batches);
        let semantic_hex = hex::encode(semantic);
        std::fs::write(
            cli.data.join("semantic_hash.hex"),
            format!("{semantic_hex}\n"),
        )
        .context("write semantic_hash.hex")?;
        info!(
            root_ingest_seq = meta.ingest_seq.0,
            stages = batches.len(),
            semantic_hash = %semantic_hex,
            "fixture pipeline complete"
        );
        let _ = dispatcher
            .drain_pending(fixture_seq.store(), &ingress)
            .await;
        println!("perps-monitor fixture ok semantic_hash={semantic_hex}");
        return Ok(());
    }

    // 5. Live-public: attach online derived worker (post-fsync subscriber), then
    // start adapters + FX + BookActors + ingress bridges. No fixture fallback.
    ensure_empty_live_ingress(last_seq)?;
    let sequencer =
        DerivedEventSequencer::open(&derived_path).context("open DerivedEventSequencer")?;
    let mut derived_worker = DerivedWorker::new_with_calendar(
        sequencer,
        run_id.clone(),
        registry.fee_version(),
        cfg_hash,
        eval_hash,
        nyse_calendar,
        sim_policy,
    );
    let mut derived_dispatch = DerivedDispatch::spawn(
        LIVE_DERIVED_QUEUE_CAPACITY,
        last_seq,
        move |meta, payload| {
            derived_worker.on_assigned(meta, payload)?;
            Ok(DerivedProgress {
                committed_ingest_seq: meta.ingest_seq,
                roots_committed: derived_worker.roots_committed(),
                stages_committed: derived_worker.stages_committed(),
                all_required_strict_usable: derived_worker.all_required_strict_usable(),
            })
        },
    )
    .context("spawn bounded online derived dispatcher")?;
    let mut derived_fatal = derived_dispatch.fatal_receiver();
    let derived_subscriber = derived_dispatch.subscriber();
    let ingress = ingress.with_subscriber(move |meta: AssignedMeta, payload: &[u8]| {
        if let Err(error) = derived_subscriber.enqueue(meta, payload) {
            tracing::warn!(
                error = %error,
                seq = meta.ingest_seq.0,
                "bounded online derived enqueue failed closed"
            );
        }
    });
    let ingress = Arc::new(ingress);
    let mut runtime = match start_live_public_path(
        &cli.config,
        &cli.data,
        &registry,
        Arc::clone(&ingress),
        &transport_config,
    )
    .await
    {
        Ok(runtime) => runtime,
        Err(error) => {
            let cleanup =
                cleanup_public_run(None, &mut derived_dispatch, &dispatcher, &derived, &ingress)
                    .await;
            let cleanup_note = cleanup.diagnostic().unwrap_or("cleanup completed");
            bail!("start live public path (no fixture fallback): {error:#}; {cleanup_note}");
        }
    };

    manifest.notes = runtime.summary.notes_line();
    if let Err(error) = write_run_manifest(&cli.data, &manifest) {
        let cleanup = cleanup_public_run(
            Some(&mut runtime),
            &mut derived_dispatch,
            &dispatcher,
            &derived,
            &ingress,
        )
        .await;
        let cleanup_note = cleanup.diagnostic().unwrap_or("cleanup completed");
        bail!("update run_manifest after public init: {error:#}; {cleanup_note}");
    }

    let tick_count = Arc::new(AtomicU64::new(0));
    let start_mono = std::time::Instant::now();
    let (mut timer_rx, timer_handle) = spawn_timer_ticks(move || start_mono.elapsed().as_nanos());

    // Section 8.1: functional --duration starts only after FeedTrust::strict_usable;
    // unready > unready_reset_timer_ms resets the continuous-ready timer.
    let mut continuous = ContinuousReadyTracker::new(transport_config.readiness);
    // Functional deadline is armed only after continuous-ready; not at process start.
    let mut functional_deadline: Option<tokio::time::Instant> = None;
    // Bound how long we wait for *first* readiness when --duration is set (construction alone is not enough).
    // Cleared once continuous-ready has been observed so post-reset waits are not killed by a stale cap.
    let mut wait_cap = run_duration
        .map(|d| tokio::time::Instant::now() + d.saturating_mul(2).max(Duration::from_secs(120)));

    info!(
        timer_ms = TIMER_INTERVAL.as_millis(),
        duration = ?run_duration,
        construction_core_ready = runtime.summary.core_venues_ready,
        actors = runtime.summary.actors_spawned,
        unready_reset_ms = continuous.unready_reset_timer().as_millis() as u64,
        "event loop starting (public path; continuous-ready gates --duration; ctrl-c to stop)"
    );
    println!(
        "perps-monitor running run_id={run_id} data={} structural_config_hash={cfg_hash_hex} construction_core_ready={}/3 actors={} (duration waits for FeedTrust::strict_usable)",
        cli.data.display(),
        runtime.summary.core_venues_ready,
        runtime.summary.actors_spawned
    );

    let mut heartbeat_ticks: u64 = 0;
    let mut stop_reason;
    let mut fatal_diagnostic: Option<String> = None;
    let mut derived_failed = false;
    'event_loop: loop {
        if let Some(diagnostic) = runtime.fatal_diagnostic() {
            warn!(error = %diagnostic, "public runtime fatal; stopping fail-closed");
            fatal_diagnostic = Some(diagnostic);
            stop_reason = "fatal-semantic-trust";
            break;
        }
        if let Some(diagnostic) = derived_dispatch.fatal_diagnostic() {
            warn!(error = %diagnostic, "derived pipeline fatal; stopping fail-closed");
            fatal_diagnostic = Some(diagnostic);
            derived_failed = true;
            stop_reason = "fatal-derived-pipeline";
            break;
        }
        let hit_deadline = async {
            // Prefer armed functional deadline; else optional wait-cap so we don't hang forever.
            if let Some(dl) = functional_deadline {
                tokio::time::sleep_until(dl).await;
            } else if let Some(cap) = wait_cap {
                tokio::time::sleep_until(cap).await;
            } else {
                std::future::pending::<()>().await;
            }
        };

        tokio::select! {
            biased;
            changed = derived_fatal.changed() => {
                let diagnostic = if changed.is_err() {
                    "derived fatal signal closed during public run".to_string()
                } else {
                    derived_fatal
                        .borrow()
                        .clone()
                        .unwrap_or_else(|| {
                            "derived fatal signal changed without diagnostic".into()
                        })
                };
                warn!(error = %diagnostic, "derived pipeline fatal signal; stopping fail-closed");
                fatal_diagnostic = Some(diagnostic);
                derived_failed = true;
                stop_reason = "fatal-derived-pipeline";
                break;
            }
            _ = tokio::signal::ctrl_c() => {
                info!("ctrl-c received; graceful stop");
                stop_reason = "ctrl-c";
                break;
            }
            _ = hit_deadline => {
                if continuous.is_functional_timer_running() {
                    info!(
                        ?run_duration,
                        ready_elapsed = ?continuous.ready_elapsed(),
                        "continuous-ready duration elapsed; graceful stop"
                    );
                    stop_reason = "duration";
                } else {
                    warn!(
                        construction_core_ready = runtime.summary.core_venues_ready,
                        "wait-cap elapsed without continuous-ready (FeedTrust not strict_usable)"
                    );
                    stop_reason = "wait-cap-no-continuous-ready";
                }
                break;
            }
            tick = timer_rx.recv() => {
                match tick {
                    Some(t) => {
                        if let Some(diagnostic) = runtime.fatal_diagnostic() {
                            warn!(error = %diagnostic, "public runtime fatal; stopping fail-closed");
                            fatal_diagnostic = Some(diagnostic);
                            stop_reason = "fatal-semantic-trust";
                            break;
                        }
                        let n = tick_count.fetch_add(1, Ordering::Relaxed) + 1;
                        // Coverage heartbeat + durable timer/FX sample every ~1s (40 * 25ms).
                        if n.is_multiple_of(40) {
                            heartbeat_ticks += 1;
                            // C3: poll derived FeedTrust for continuous-ready.
                            let strict = derived_dispatch.all_required_strict_usable();
                            let was_running = continuous.is_functional_timer_running();
                            let now_running = continuous.observe(strict);
                            if now_running && !was_running {
                                wait_cap = None; // first (or re-)ready: drop initial wait-cap
                                if let Some(d) = run_duration {
                                    functional_deadline = Some(tokio::time::Instant::now() + d);
                                    info!(
                                        duration = ?d,
                                        "continuous-ready: armed functional --duration deadline"
                                    );
                                }
                            } else if was_running && !now_running {
                                // Timer reset: clear functional deadline so duration restarts after re-ready.
                                // Re-arm wait_cap so we never hang with both deadline and wait_cap unset
                                // when --duration was requested (brief ready then unready reset).
                                functional_deadline = None;
                                wait_cap = run_duration.map(|d| {
                                    tokio::time::Instant::now()
                                        + d.saturating_mul(2).max(Duration::from_secs(120))
                                });
                                info!("continuous-ready: cleared functional deadline after unready reset; re-armed wait_cap");
                            }
                            info!(
                                heartbeat = heartbeat_ticks,
                                ticks = n,
                                mono_ns = t.receive_monotonic_ns,
                                last_seq = ingress.last_valid_seq().0,
                                feed_trust_strict_usable = strict,
                                continuous_ready = now_running,
                                continuous_resets = continuous.resets(),
                                "coverage heartbeat"
                            );
                            match race_with_fatal(
                                &mut derived_fatal,
                                ingest_timer_sample(&ingress, t.receive_monotonic_ns, n),
                            )
                            .await
                            {
                                FatalRace::Completed(Ok(_)) => {}
                                FatalRace::Completed(Err(error)) => {
                                    let diagnostic = runtime.latch_ingress_failure("timer", error);
                                    warn!(error = %diagnostic, "timer sample ingress failed closed");
                                    fatal_diagnostic = Some(diagnostic);
                                    stop_reason = "fatal-raw-ingress";
                                    break 'event_loop;
                                }
                                FatalRace::Fatal(diagnostic) => {
                                    warn!(error = %diagnostic, "derived fatal interrupted timer ingress");
                                    fatal_diagnostic = Some(diagnostic);
                                    derived_failed = true;
                                    stop_reason = "fatal-derived-pipeline";
                                    break 'event_loop;
                                }
                            }
                            let now_ns = wall_now_utc_ns();
                            match race_with_fatal(
                                &mut derived_fatal,
                                ingest_fx_sample(&ingress, &runtime.fx, now_ns),
                            )
                            .await
                            {
                                FatalRace::Completed(Ok(_)) => {}
                                FatalRace::Completed(Err(error)) => {
                                    let diagnostic = runtime.latch_ingress_failure("fx", error);
                                    warn!(error = %diagnostic, "fx sample ingress failed closed");
                                    fatal_diagnostic = Some(diagnostic);
                                    stop_reason = "fatal-raw-ingress";
                                    break 'event_loop;
                                }
                                FatalRace::Fatal(diagnostic) => {
                                    warn!(error = %diagnostic, "derived fatal interrupted FX ingress");
                                    fatal_diagnostic = Some(diagnostic);
                                    derived_failed = true;
                                    stop_reason = "fatal-derived-pipeline";
                                    break 'event_loop;
                                }
                            }
                            match race_with_fatal(
                                &mut derived_fatal,
                                dispatcher.drain_pending(&derived, &ingress),
                            )
                            .await
                            {
                                FatalRace::Completed(Ok(_)) => {}
                                FatalRace::Completed(Err(error)) => {
                                    let diagnostic =
                                        format!("periodic activation outbox drain failed: {error}");
                                    derived_dispatch.latch_fatal(diagnostic.clone());
                                    warn!(error = %diagnostic, "outbox drain failed closed");
                                    fatal_diagnostic = Some(diagnostic);
                                    derived_failed = true;
                                    stop_reason = "fatal-outbox";
                                    break 'event_loop;
                                }
                                FatalRace::Fatal(diagnostic) => {
                                    warn!(error = %diagnostic, "derived fatal interrupted outbox drain");
                                    fatal_diagnostic = Some(diagnostic);
                                    derived_failed = true;
                                    stop_reason = "fatal-derived-pipeline";
                                    break 'event_loop;
                                }
                            }
                        }
                    }
                    None => {
                        warn!("timer channel closed");
                        stop_reason = "timer-closed";
                        break;
                    }
                }
            }
        }
    }

    // Ordered cleanup remains owned even if derived fatal arrives while a
    // shutdown await is pending: stop producers, flush audit, then reach the
    // outbox/derived fixed point before deciding the final status.
    timer_handle.abort();
    let cleanup = cleanup_public_run(
        Some(&mut runtime),
        &mut derived_dispatch,
        &dispatcher,
        &derived,
        &ingress,
    )
    .await;
    if let Some(diagnostic) = cleanup.observed_derived_fatal {
        derived_failed = true;
        if fatal_diagnostic.is_none() {
            fatal_diagnostic = Some(diagnostic);
        }
    }
    if let Some(error) = cleanup.derived_finalization_error {
        warn!(error = %error, "derived/outbox fixed-point finalization failed closed");
        derived_failed = true;
        if fatal_diagnostic.is_none() {
            fatal_diagnostic = Some(format!(
                "derived/outbox fixed-point finalization failed: {error}"
            ));
        }
    }
    if fatal_diagnostic.is_none() {
        if let Some(diagnostic) = cleanup.runtime_fatal {
            warn!(error = %diagnostic, "public runtime became fatal during ordered shutdown");
            fatal_diagnostic = Some(diagnostic);
            stop_reason = "fatal-semantic-trust";
        }
    }
    let final_progress = derived_dispatch.progress();
    let last_seq_stop = ingress.last_valid_seq().0;
    let roots = final_progress.roots_committed;
    let stages = final_progress.stages_committed;

    let derived_stop_reason = derived_failed.then(|| final_derived_stop_reason(stop_reason));
    let mut planned = resolve_final_planned_stop(
        cli.planned_stop || run_duration.is_some(),
        &mut fatal_diagnostic,
        runtime.fatal_diagnostic(),
        &mut stop_reason,
    );
    if let Some(reason) = derived_stop_reason {
        planned = false;
        stop_reason = reason;
    }
    if planned {
        manifest.planned_stop = true;
    }
    let end = utc_now_rfc3339();
    let continuous_note = format!(
        "continuous_ready_ever={} resets={} ready_elapsed_ms={}",
        continuous.ever_ready(),
        continuous.resets(),
        continuous
            .ready_elapsed()
            .map(|d| d.as_millis())
            .unwrap_or(0)
    );
    let fx_final_note = runtime.fx.manifest_note();
    manifest.notes = format!(
        "{}; {fx_final_note}; {continuous_note}; stop_reason={stop_reason} at {end}; last_seq={last_seq_stop}; \
         online_derived_roots={roots} stages={stages}",
        runtime.summary.notes_line(),
    );
    write_run_manifest(&cli.data, &manifest).context("finalize run_manifest.json")?;
    info!(
        ticks = tick_count.load(Ordering::Relaxed),
        planned_stop = planned,
        stop_reason,
        last_seq = last_seq_stop,
        online_derived_roots = roots,
        online_derived_stages = stages,
        "perps-monitor stopped"
    );
    println!(
        "perps-monitor stopped ticks={} last_seq={} stop_reason={stop_reason} derived_roots={roots}",
        tick_count.load(Ordering::Relaxed),
        last_seq_stop
    );
    if derived_failed {
        let diagnostic = fatal_diagnostic
            .as_deref()
            .unwrap_or("unspecified derived failure");
        bail!("derived pipeline stopped fail-closed: {diagnostic}");
    }
    if let Some(diagnostic) = fatal_diagnostic {
        bail!("public runtime stopped fail-closed: {diagnostic}");
    }
    Ok(())
}

fn init_tracing() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_target(false)
        .try_init();
}

fn utc_now_rfc3339() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    chrono::DateTime::from_timestamp(secs, 0)
        .map(|dt| dt.to_rfc3339())
        .unwrap_or_else(|| "1970-01-01T00:00:00Z".into())
}

fn wall_now_utc_ns() -> i128 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(d) => d.as_nanos() as i128,
        Err(_) => 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use storage::RawEventLog;

    fn copy_tree(source: &std::path::Path, destination: &std::path::Path) {
        std::fs::create_dir_all(destination).unwrap();
        for entry in std::fs::read_dir(source).unwrap() {
            let entry = entry.unwrap();
            let target = destination.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                copy_tree(&entry.path(), &target);
            } else {
                std::fs::copy(entry.path(), target).unwrap();
            }
        }
    }

    async fn assert_existing_run_is_unchanged(dry_run: bool) {
        let temp = tempfile::tempdir().unwrap();
        let data = temp.path().join("existing-run");
        let mut raw = RawEventLog::open(&data).unwrap();
        raw.append_fsync(b"existing", 1).unwrap();
        drop(raw);

        let sentinel = data.join("sentinel.bin");
        let manifest = data.join("run_manifest.json");
        let structural = data.join("structural_config_hash.hex");
        let evaluation = data.join("evaluation_config_hash.hex");
        std::fs::write(&sentinel, b"sentinel-before").unwrap();
        std::fs::write(&manifest, b"manifest-before").unwrap();
        std::fs::write(&structural, b"structural-before").unwrap();
        std::fs::write(&evaluation, b"evaluation-before").unwrap();

        let result = run(Cli {
            legacy_monitor: true,
            config: PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../config"),
            data: data.clone(),
            dry_run,
            paper_mvp: false,
            fixture: false,
            duration: None,
            planned_stop: false,
        })
        .await;
        assert!(result.is_err());
        assert_eq!(std::fs::read(sentinel).unwrap(), b"sentinel-before");
        assert_eq!(std::fs::read(manifest).unwrap(), b"manifest-before");
        assert_eq!(std::fs::read(structural).unwrap(), b"structural-before");
        assert_eq!(std::fs::read(evaluation).unwrap(), b"evaluation-before");
        assert!(!data.join("derived.db").exists());
    }

    #[tokio::test]
    async fn normal_live_preflight_never_overwrites_existing_run() {
        assert_existing_run_is_unchanged(false).await;
    }

    #[tokio::test]
    async fn dry_run_preflight_never_overwrites_existing_run() {
        assert_existing_run_is_unchanged(true).await;
    }

    #[test]
    fn calendar_year_uses_new_york_session_date_at_utc_year_boundary() {
        assert_eq!(
            nyse_calendar_year_for_started_at("2027-01-01T01:00:00Z").unwrap(),
            2026
        );
    }

    #[tokio::test]
    async fn legacy_monitor_rejects_policy_mismatch_before_creating_data_artifacts() {
        let temp = tempfile::tempdir().unwrap();
        let config = temp.path().join("config");
        let workspace_config = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../config");
        copy_tree(&workspace_config, &config);

        let simulation_path = config.join("simulation.toml");
        let original = std::fs::read_to_string(&simulation_path).unwrap();
        let mutated = original.replacen(
            "simulation_horizon_ms = 5_000",
            "simulation_horizon_ms = 5_001",
            1,
        );
        assert_ne!(mutated, original, "test must mutate the configured policy");
        std::fs::write(&simulation_path, mutated).unwrap();

        let data = temp.path().join("must-not-exist");
        let error = run(Cli {
            legacy_monitor: true,
            config,
            data: data.clone(),
            dry_run: true,
            paper_mvp: false,
            fixture: false,
            duration: None,
            planned_stop: false,
        })
        .await
        .expect_err("runtime policy mismatch must fail preflight");

        assert!(error.to_string().contains("simulation_horizon_ms"));
        assert!(
            !data.exists(),
            "preflight must not create the data directory"
        );
        assert!(!data.join("run_manifest.json").exists());
        assert!(!data.join("raw.000001.log").exists());
    }
}
