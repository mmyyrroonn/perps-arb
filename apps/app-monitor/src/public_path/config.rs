//! Public-path config loading, construction graph, and readiness tracking.
//! Extracted verbatim from the former monolithic public_path.rs (T7).

use super::*;

// ---------------------------------------------------------------------------
// Duration CLI parse
// ---------------------------------------------------------------------------

/// Parse a human duration: `30s`, `10m`, `1h`, or plain seconds integer.
pub fn parse_duration_arg(s: &str) -> Result<Duration> {
    let s = s.trim();
    if s.is_empty() {
        bail!("empty duration");
    }
    let (num, unit) = if let Some(stripped) = s.strip_suffix(['s', 'S']) {
        (stripped, "s")
    } else if let Some(stripped) = s.strip_suffix(['m', 'M']) {
        (stripped, "m")
    } else if let Some(stripped) = s.strip_suffix(['h', 'H']) {
        (stripped, "h")
    } else {
        (s, "s")
    };
    let n: u64 = num
        .trim()
        .parse()
        .with_context(|| format!("invalid duration number in '{s}'"))?;
    if n == 0 {
        bail!("duration must be > 0");
    }
    Ok(match unit {
        "s" => Duration::from_secs(n),
        "m" => Duration::from_secs(n.saturating_mul(60)),
        "h" => Duration::from_secs(n.saturating_mul(3600)),
        _ => unreachable!(),
    })
}

// ---------------------------------------------------------------------------
// Construction graph (pure; no network)
// ---------------------------------------------------------------------------

/// One planned book actor / subscription slot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlannedInstrument {
    pub venue_code: String,
    pub canonical_ticker: String,
    pub venue_symbol: String,
    pub require_runtime_discover: bool,
}

/// Static construction plan proving public mode includes three adapters + FX.
#[derive(Clone, Debug)]
pub struct PublicConstructionGraph {
    pub execution_port: &'static str,
    pub core_adapters: Vec<&'static str>,
    pub candidate_venues: Vec<&'static str>,
    pub fx_provider: &'static str,
    pub fx_configured: bool,
    pub core_pairs: Vec<(String, String)>,
    pub enabled_pair_count: usize,
    pub planned_instruments: Vec<PlannedInstrument>,
    pub has_ingress: bool,
    pub has_pipeline: bool,
    pub has_outbox: bool,
    pub has_timer: bool,
    pub extended_is_core_pair: bool,
}

impl PublicConstructionGraph {
    /// Build the graph from a loaded registry (config snapshot).
    pub fn from_registry(registry: &InstrumentRegistry, fx_config_present: bool) -> Self {
        let enabled: Vec<(String, String)> = registry
            .pairs()
            .iter()
            .filter(|p| p.enabled)
            .map(|p| (p.venue_a.clone(), p.venue_b.clone()))
            .collect();

        let extended_is_core_pair = enabled.iter().any(|(a, b)| {
            (a == "extended_direct" || b == "extended_direct")
                && CORE_VENUE_CODES.iter().any(|c| a == c || b == c)
        });

        let mut planned = Vec::new();
        for venue in CORE_VENUE_CODES {
            for ticker in M0_TICKERS {
                if let Some(listing) = registry.listing(venue, ticker) {
                    if listing.listed {
                        planned.push(PlannedInstrument {
                            venue_code: venue.to_string(),
                            canonical_ticker: ticker.to_string(),
                            venue_symbol: listing.venue_symbol.clone(),
                            require_runtime_discover: listing.require_runtime_discover,
                        });
                    }
                }
            }
        }

        Self {
            execution_port: "NullExecution",
            core_adapters: CORE_VENUE_CODES.to_vec(),
            candidate_venues: CANDIDATE_VENUE_CODES.to_vec(),
            fx_provider: reference_fx::KRAKEN_PROVIDER_VERSION,
            fx_configured: fx_config_present,
            core_pairs: enabled,
            enabled_pair_count: registry.pairs().iter().filter(|p| p.enabled).count(),
            planned_instruments: planned,
            has_ingress: true,
            has_pipeline: true,
            has_outbox: true,
            has_timer: true,
            extended_is_core_pair,
        }
    }

    /// Invariant checks for public construction (used by unit tests + startup).
    pub fn assert_public_invariants(&self) -> Result<()> {
        if self.execution_port != "NullExecution" {
            bail!("public mode must bind NullExecution");
        }
        if self.core_adapters.len() != 3 {
            bail!(
                "public mode requires exactly 3 core adapters, got {}",
                self.core_adapters.len()
            );
        }
        for v in CORE_VENUE_CODES {
            if !self.core_adapters.contains(&v) {
                bail!("missing core adapter {v}");
            }
        }
        if !self.fx_configured {
            bail!("reference FX config missing");
        }
        if self.enabled_pair_count != CORE_PAIRS.len() {
            bail!(
                "enabled pairs must be {} core pairs, got {}",
                CORE_PAIRS.len(),
                self.enabled_pair_count
            );
        }
        if self.extended_is_core_pair {
            bail!("Extended must not be an enabled core pair");
        }
        if !self.has_ingress || !self.has_pipeline || !self.has_outbox || !self.has_timer {
            bail!("public path missing ingress/pipeline/outbox/timer");
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Venue init status (fail-closed pairs, continue healthy)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub enum VenueInitStatus {
    Ready {
        subscribed: usize,
        discovered: usize,
        /// Shadow multiplex open success (required for strict readiness).
        shadow_ok: bool,
    },
    Failed {
        reason: String,
    },
    /// Candidate venue intentionally not started as core.
    CandidateSkipped {
        reason: String,
    },
}

impl VenueInitStatus {
    pub fn is_ready(&self) -> bool {
        matches!(self, Self::Ready { .. })
    }
}

/// Summary written into run manifest notes.
#[derive(Clone, Debug, Default)]
pub struct PublicInitSummary {
    pub venue_status: HashMap<String, VenueInitStatus>,
    pub actors_spawned: usize,
    pub bridges_started: usize,
    pub core_venues_ready: usize,
    pub three_venue_acceptance_eligible: bool,
    pub notes: Vec<String>,
}

impl PublicInitSummary {
    pub fn finalize(&mut self) {
        // Construction readiness only: multiplex Primary+Shadow sessions open.
        // Continuous-ready / opportunity eligibility require FeedTrust::strict_usable
        // (Section 8.1) — see ContinuousReadyTracker in main.
        self.core_venues_ready = CORE_VENUE_CODES
            .iter()
            .filter(|v| {
                self.venue_status
                    .get(**v)
                    .map(VenueInitStatus::is_ready)
                    .unwrap_or(false)
            })
            .count();
        self.three_venue_acceptance_eligible = self.core_venues_ready == CORE_VENUE_CODES.len();
        self.notes.push(format!(
            "construction_core_ready={}/{} (multiplex only; continuous-ready needs FeedTrust::strict_usable)",
            self.core_venues_ready,
            CORE_VENUE_CODES.len()
        ));
        if !self.three_venue_acceptance_eligible {
            self.notes.push(format!(
                "three-venue acceptance cannot PASS: construction core ready {}/{}",
                self.core_venues_ready,
                CORE_VENUE_CODES.len()
            ));
        }
    }

    pub fn notes_line(&self) -> String {
        let mut parts = vec![format!(
            "public wiring: construction_adapters={}/{} actors={} bridges={} fx=on extended=candidate",
            self.core_venues_ready,
            CORE_VENUE_CODES.len(),
            self.actors_spawned,
            self.bridges_started
        )];
        parts.extend(self.notes.iter().cloned());
        parts.join("; ")
    }
}

// ---------------------------------------------------------------------------
// Strict runtime transport-audit configuration
// ---------------------------------------------------------------------------

/// Readiness thresholds loaded from `config/transport_audit.toml`.
#[derive(Clone, Debug)]
pub struct ReadinessConfig {
    /// Opportunities require FeedTrust::strict_usable.
    pub strict_usable_required: bool,
    /// Reset continuous-ready timer if any required feed unready longer than this.
    pub unready_reset_timer: Duration,
}

impl Default for ReadinessConfig {
    fn default() -> Self {
        Self {
            strict_usable_required: true,
            unready_reset_timer: Duration::from_millis(5_000),
        }
    }
}

/// Maximum duration without qualifying inbound WebSocket activity on a lane.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FreshnessConfig {
    inbound_activity_timeout: Duration,
}

impl Default for FreshnessConfig {
    fn default() -> Self {
        Self {
            inbound_activity_timeout: Duration::from_secs(10),
        }
    }
}

impl FreshnessConfig {
    pub fn inbound_activity_timeout(&self) -> Duration {
        self.inbound_activity_timeout
    }
}

/// The one validated interpretation of `transport_audit.toml` used by every
/// monitor route. A missing file retains fail-closed defaults; a present file
/// must satisfy this exact schema.
#[derive(Clone, Debug, Default)]
pub struct TransportAuditRuntimeConfig {
    pub freshness: FreshnessConfig,
    pub accumulator: AuditAccumulatorConfig,
    pub readiness: ReadinessConfig,
}

#[derive(Debug, Default, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
struct TransportAuditTomlFile {
    ws_continuity: WsContinuitySection,
    skew: SkewSection,
    readiness: ReadinessSection,
}

#[derive(Debug, Default, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
struct WsContinuitySection {
    inbound_activity_timeout_ms: Option<u64>,
}

#[derive(Debug, Default, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
struct SkewSection {
    max_exchange_offset_ms: Option<u64>,
}

#[derive(Debug, Default, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
struct ReadinessSection {
    strict_usable_required: Option<bool>,
    unready_reset_timer_ms: Option<u64>,
}

/// Load and validate the complete runtime transport-audit contract once.
pub fn load_transport_audit_runtime_config(
    config_dir: &Path,
) -> Result<TransportAuditRuntimeConfig> {
    let defaults = TransportAuditRuntimeConfig::default();
    let path = config_dir.join("transport_audit.toml");
    let raw = match std::fs::read_to_string(&path) {
        Ok(raw) => raw,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(defaults),
        Err(error) => {
            return Err(error)
                .with_context(|| format!("read transport_audit.toml at {}", path.display()));
        }
    };
    let parsed: TransportAuditTomlFile = toml::from_str(&raw)
        .with_context(|| format!("parse transport_audit.toml at {}", path.display()))?;

    let freshness = FreshnessConfig {
        inbound_activity_timeout: parsed
            .ws_continuity
            .inbound_activity_timeout_ms
            .filter(|value| *value > 0)
            .map(Duration::from_millis)
            .unwrap_or(defaults.freshness.inbound_activity_timeout),
    };
    let accumulator = parsed
        .skew
        .max_exchange_offset_ms
        .filter(|value| *value > 0)
        .map(|milliseconds| AuditAccumulatorConfig {
            max_exchange_offset_ns: i128::from(milliseconds).saturating_mul(1_000_000),
        })
        .unwrap_or(defaults.accumulator);
    let readiness = ReadinessConfig {
        strict_usable_required: parsed
            .readiness
            .strict_usable_required
            .unwrap_or(defaults.readiness.strict_usable_required),
        unready_reset_timer: Duration::from_millis(
            parsed
                .readiness
                .unready_reset_timer_ms
                .unwrap_or(5_000)
                .max(1),
        ),
    };

    Ok(TransportAuditRuntimeConfig {
        freshness,
        accumulator,
        readiness,
    })
}

/// Section 8.1 continuous-ready tracker: functional duration starts only after
/// `FeedTrust::strict_usable`; unready > threshold resets the timer to zero.
#[derive(Debug)]
pub struct ContinuousReadyTracker {
    cfg: ReadinessConfig,
    /// Wall clock when continuous-ready first held (functional period origin).
    ready_since: Option<Instant>,
    /// When the current unready interval began (while previously ready).
    unready_since: Option<Instant>,
    /// True after at least one continuous-ready period has started this run.
    ever_ready: bool,
    resets: u64,
}

impl ContinuousReadyTracker {
    pub fn new(cfg: ReadinessConfig) -> Self {
        Self {
            cfg,
            ready_since: None,
            unready_since: None,
            ever_ready: false,
            resets: 0,
        }
    }

    /// Observe current aggregate strict usability. Returns true if functional timer is active.
    pub fn observe(&mut self, strict_usable: bool) -> bool {
        if !self.cfg.strict_usable_required {
            // Config opt-out still requires an explicit green signal once observed.
            if strict_usable {
                if self.ready_since.is_none() {
                    self.ready_since = Some(Instant::now());
                    self.ever_ready = true;
                }
                self.unready_since = None;
            }
            return self.ready_since.is_some();
        }
        if strict_usable {
            self.unready_since = None;
            if self.ready_since.is_none() {
                self.ready_since = Some(Instant::now());
                self.ever_ready = true;
                info!("continuous-ready: functional timer started (FeedTrust::strict_usable)");
            }
            true
        } else if self.ready_since.is_some() {
            let unready_for = self
                .unready_since
                .get_or_insert_with(Instant::now)
                .elapsed();
            if unready_for >= self.cfg.unready_reset_timer {
                warn!(
                    unready_ms = unready_for.as_millis() as u64,
                    reset_ms = self.cfg.unready_reset_timer.as_millis() as u64,
                    "continuous-ready: timer reset (required feed unready too long)"
                );
                self.ready_since = None;
                self.unready_since = None;
                self.resets = self.resets.saturating_add(1);
            }
            self.ready_since.is_some()
        } else {
            false
        }
    }

    pub fn is_functional_timer_running(&self) -> bool {
        self.ready_since.is_some()
    }

    pub fn ever_ready(&self) -> bool {
        self.ever_ready
    }

    pub fn resets(&self) -> u64 {
        self.resets
    }

    pub fn ready_elapsed(&self) -> Option<Duration> {
        self.ready_since.map(|t| t.elapsed())
    }

    pub fn unready_reset_timer(&self) -> Duration {
        self.cfg.unready_reset_timer
    }
}
