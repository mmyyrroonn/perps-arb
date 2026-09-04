//! Pure helpers: boundaries, wall clocks, readiness reasons.
//! Extracted verbatim from the former monolithic paper_mvp.rs (T18).

use super::*;

pub(super) fn next_funding_boundary(utc_ms: i64, interval_ms: i64) -> i64 {
    utc_ms
        .div_euclid(interval_ms)
        .saturating_add(1)
        .saturating_mul(interval_ms)
}
pub(super) fn wall_now_utc_ns() -> i128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| i128::try_from(duration.as_nanos()).unwrap_or(i128::MAX))
        .unwrap_or_default()
}

pub(super) fn next_shanghai_midnight(utc_ms: i64) -> i64 {
    const DAY_MS: i64 = 86_400_000;
    const SHANGHAI_OFFSET_MS: i64 = 28_800_000;
    utc_ms
        .saturating_add(SHANGHAI_OFFSET_MS)
        .div_euclid(DAY_MS)
        .saturating_add(1)
        .saturating_mul(DAY_MS)
        .saturating_sub(SHANGHAI_OFFSET_MS)
}

pub(super) fn wall_now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| i64::try_from(duration.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or_default()
}

pub(super) fn load_effective_config(config_dir: &Path) -> Result<EffectiveConfig> {
    let path = config_dir.join("paper_mvp.toml");
    let source = std::fs::read_to_string(&path)
        .with_context(|| format!("read paper MVP config {}", path.display()))?;
    PaperMvpConfig::from_toml_str(&source).context("validate versioned paper MVP config")
}

pub(super) const fn fx_is_diagnostic_only(mode: paper_mvp::StablecoinUsdMode) -> bool {
    matches!(mode, paper_mvp::StablecoinUsdMode::Parity)
}

pub fn feed_readiness_reason(
    book: Option<&paper_mvp::BookState>,
    trust: Option<paper_mvp::TrustState>,
    ws_status: WsContinuityStatus,
) -> Option<paper_mvp::ReadinessReason> {
    let Some(book) = book else {
        return Some(paper_mvp::ReadinessReason::MissingBook);
    };
    match book.health() {
        paper_mvp::Health::NoSnapshot => return Some(paper_mvp::ReadinessReason::BookNoSnapshot),
        paper_mvp::Health::Gap => return Some(paper_mvp::ReadinessReason::BookGap),
        paper_mvp::Health::Rebuilding => return Some(paper_mvp::ReadinessReason::BookRebuilding),
        paper_mvp::Health::Healthy => {}
    }
    if book.bids().is_empty() || book.asks().is_empty() {
        return Some(paper_mvp::ReadinessReason::EmptyBook);
    }
    if !trust.is_some_and(|state| state.usable) {
        return Some(paper_mvp::ReadinessReason::TrustUnusable);
    }
    match ws_status {
        WsContinuityStatus::Usable => None,
        WsContinuityStatus::ShadowTrustUnusable => Some(paper_mvp::ReadinessReason::TrustUnusable),
        WsContinuityStatus::PrimaryLaneUnhealthy => {
            Some(paper_mvp::ReadinessReason::WsPrimaryLaneUnhealthy)
        }
        WsContinuityStatus::ShadowLaneUnhealthy => {
            Some(paper_mvp::ReadinessReason::WsShadowLaneUnhealthy)
        }
        WsContinuityStatus::PrimaryGenerationMismatch => {
            Some(paper_mvp::ReadinessReason::WsPrimaryGenerationMismatch)
        }
        WsContinuityStatus::ShadowGenerationMismatch => {
            Some(paper_mvp::ReadinessReason::WsShadowGenerationMismatch)
        }
    }
}

pub(super) fn fx_readiness_reason(
    fx: Option<&paper_mvp::VersionedState<StateVersion>>,
    trust: Option<paper_mvp::TrustState>,
    ws_status: FxWsContinuityStatus,
) -> Option<paper_mvp::ReadinessReason> {
    if fx.is_none() {
        return Some(paper_mvp::ReadinessReason::FxUnpriced);
    }
    if !trust.is_some_and(|state| state.usable) {
        return Some(paper_mvp::ReadinessReason::TrustUnusable);
    }
    match ws_status {
        FxWsContinuityStatus::Usable => None,
        FxWsContinuityStatus::TransportUnhealthy => {
            Some(paper_mvp::ReadinessReason::FxWsTransportUnhealthy)
        }
        FxWsContinuityStatus::InboundActivityTimedOut => {
            Some(paper_mvp::ReadinessReason::FxWsInboundActivityTimedOut)
        }
        FxWsContinuityStatus::BboMissingForGeneration => {
            Some(paper_mvp::ReadinessReason::FxWsBboMissingForGeneration)
        }
        FxWsContinuityStatus::GenerationMismatch => {
            Some(paper_mvp::ReadinessReason::FxWsGenerationMismatch)
        }
    }
}

pub(super) fn scope_readiness_reason(
    left_reason: Option<paper_mvp::ReadinessReason>,
    right_reason: Option<paper_mvp::ReadinessReason>,
    fx_reason: Option<paper_mvp::ReadinessReason>,
    reference_ready: bool,
) -> Option<paper_mvp::ReadinessReason> {
    if let Some(reason) = left_reason.or(right_reason).or(fx_reason) {
        return Some(reason);
    }
    if !reference_ready {
        return Some(paper_mvp::ReadinessReason::ReferenceNotReady);
    }
    None
}

pub(super) fn ms(value: u64) -> MonotonicNs {
    MonotonicNs(value.saturating_mul(1_000_000))
}

pub(super) fn monotonic_age_ms(at: MonotonicNs, timestamp: Option<MonotonicNs>) -> Option<u64> {
    timestamp
        .filter(|timestamp| *timestamp <= at)
        .map(|timestamp| at.saturating_elapsed_since(timestamp).0 / 1_000_000)
}

pub(super) fn source_skew_ms(left: Option<MonotonicNs>, right: Option<MonotonicNs>) -> Option<u64> {
    left.zip(right)
        .map(|(left, right)| left.0.abs_diff(right.0) / 1_000_000)
}

pub(super) fn file_size(path: &Path) -> u64 {
    std::fs::metadata(path)
        .map(|metadata| metadata.len())
        .unwrap_or(0)
}
