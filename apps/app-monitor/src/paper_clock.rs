use paper_mvp::{ClockConfig, MonotonicNs};
use std::{
    cmp::Ordering,
    fmt,
    net::SocketAddr,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{
    net::{lookup_host, UdpSocket},
    task::JoinSet,
    time::timeout,
};

const NANOS_PER_MILLISECOND: u64 = 1_000_000;
const NANOS_PER_SECOND: i128 = 1_000_000_000;
const NTP_UNIX_EPOCH_SECONDS: u64 = 2_208_988_800;
pub const NTP_PACKET_BYTES: usize = 48;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SntpExchange {
    pub host: String,
    pub resolved_ip: String,
    pub request_transmit_utc_ns: i128,
    pub response_receive_utc_ns: i128,
    pub response_transmit_utc_ns: i128,
    pub local_receive_utc_ns: i128,
    pub root_dispersion_ns: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SntpSample {
    pub host: String,
    pub resolved_ip: String,
    pub local_minus_utc_ns: i128,
    pub round_trip_ns: u64,
    pub uncertainty_ns: u64,
    pub observed_at: Instant,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClockConsensus {
    pub local_minus_utc_ns: i128,
    pub uncertainty_ns: u64,
    pub source_count: usize,
    pub max_round_trip_ns: u64,
    pub observed_at: Instant,
}

#[derive(Clone, Debug)]
pub struct RunClockAnchor {
    local_minus_utc_ns: i128,
    bootstrap_uncertainty_ns: u64,
    started_at: Instant,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NtpResponse {
    pub receive_utc_ns: i128,
    pub transmit_utc_ns: i128,
    pub root_dispersion_ns: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClockStatus {
    Bootstrapping,
    Healthy,
    Degraded,
    Invalid,
    FatalDiscontinuity,
}

#[derive(Clone, Debug)]
pub struct ClockSupervisor {
    config: ClockConfig,
    anchor: RunClockAnchor,
    last_consensus: ClockConsensus,
    last_success_at: Instant,
    last_refresh_attempt_at: Instant,
    refresh_failures: u64,
    discontinuity_count: u64,
    fatal_discontinuity: bool,
    last_error: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClockError {
    InsufficientConsensus {
        eligible_sources: usize,
        required_sources: usize,
    },
    FutureSource {
        source_utc_ns: i128,
        calibrated_receive_utc_ns: i128,
        tolerance_ns: u64,
    },
    InvalidPacket(&'static str),
    OriginMismatch {
        expected: u64,
        actual: u64,
    },
    InvalidTimestamp(&'static str),
    NegativeRoundTrip {
        round_trip_ns: i128,
    },
    Overflow(&'static str),
    Transport(String),
}

impl fmt::Display for ClockError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InsufficientConsensus {
                eligible_sources,
                required_sources,
            } => write!(
                f,
                "clock consensus needs {required_sources} sources but has {eligible_sources}"
            ),
            Self::FutureSource {
                source_utc_ns,
                calibrated_receive_utc_ns,
                tolerance_ns,
            } => write!(
                f,
                "source timestamp {source_utc_ns} exceeds calibrated receive time {calibrated_receive_utc_ns} plus tolerance {tolerance_ns}"
            ),
            Self::InvalidPacket(reason) => write!(f, "invalid NTP response: {reason}"),
            Self::OriginMismatch { expected, actual } => write!(
                f,
                "NTP response originate timestamp {actual} does not match request {expected}"
            ),
            Self::InvalidTimestamp(reason) => write!(f, "invalid NTP timestamp: {reason}"),
            Self::NegativeRoundTrip { round_trip_ns } => {
                write!(f, "NTP round trip is negative: {round_trip_ns}ns")
            }
            Self::Overflow(reason) => write!(f, "clock calculation overflow: {reason}"),
            Self::Transport(reason) => write!(f, "clock transport error: {reason}"),
        }
    }
}

impl std::error::Error for ClockError {}

impl ClockConsensus {
    pub fn from_samples(
        config: &ClockConfig,
        mut samples: Vec<SntpSample>,
    ) -> Result<Self, ClockError> {
        let max_round_trip_ns = milliseconds_to_ns(config.max_round_trip_ms);
        let max_uncertainty_ns = milliseconds_to_ns(config.max_uncertainty_ms);
        let max_disagreement_ns = milliseconds_to_ns(config.max_offset_disagreement_ms) as i128;
        samples.retain(|sample| {
            sample.round_trip_ns <= max_round_trip_ns && sample.uncertainty_ns <= max_uncertainty_ns
        });
        samples.sort_by(|left, right| {
            left.local_minus_utc_ns
                .cmp(&right.local_minus_utc_ns)
                .then_with(|| left.host.cmp(&right.host))
                .then_with(|| left.resolved_ip.cmp(&right.resolved_ip))
        });

        let mut best: Option<(usize, usize, i128)> = None;
        for start in 0..samples.len() {
            for end in (start + config.min_consensus_sources)..=samples.len() {
                let span = samples[end - 1]
                    .local_minus_utc_ns
                    .saturating_sub(samples[start].local_minus_utc_ns);
                if span > max_disagreement_ns {
                    break;
                }
                let candidate = (start, end, span);
                if best
                    .as_ref()
                    .is_none_or(|current| prefer_candidate(candidate, *current))
                {
                    best = Some(candidate);
                }
            }
        }

        let Some((start, end, span)) = best else {
            return Err(ClockError::InsufficientConsensus {
                eligible_sources: samples.len(),
                required_sources: config.min_consensus_sources,
            });
        };
        let accepted = &samples[start..end];
        let middle = accepted.len() / 2;
        let local_minus_utc_ns = if accepted.len() % 2 == 1 {
            accepted[middle].local_minus_utc_ns
        } else {
            signed_floor_midpoint(
                accepted[middle - 1].local_minus_utc_ns,
                accepted[middle].local_minus_utc_ns,
            )
        };
        let source_uncertainty_ns = accepted
            .iter()
            .map(|sample| sample.uncertainty_ns)
            .max()
            .unwrap_or(0);
        let span_ns = u64::try_from(span).unwrap_or(u64::MAX);
        let spread_uncertainty_ns = span_ns / 2 + span_ns % 2;
        let uncertainty_ns = source_uncertainty_ns.saturating_add(spread_uncertainty_ns);
        let max_round_trip_ns = accepted
            .iter()
            .map(|sample| sample.round_trip_ns)
            .max()
            .unwrap_or(0);
        let observed_at = accepted
            .iter()
            .map(|sample| sample.observed_at)
            .max()
            .expect("accepted consensus must be nonempty");

        Ok(Self {
            local_minus_utc_ns,
            uncertainty_ns,
            source_count: accepted.len(),
            max_round_trip_ns,
            observed_at,
        })
    }
}

impl RunClockAnchor {
    pub fn new(
        local_minus_utc_ns: i128,
        bootstrap_uncertainty_ns: u64,
        started_at: Instant,
    ) -> Self {
        Self {
            local_minus_utc_ns,
            bootstrap_uncertainty_ns,
            started_at,
        }
    }

    pub fn local_minus_utc_ns(&self) -> i128 {
        self.local_minus_utc_ns
    }

    pub fn bootstrap_uncertainty_ns(&self) -> u64 {
        self.bootstrap_uncertainty_ns
    }

    pub fn started_at(&self) -> Instant {
        self.started_at
    }

    pub fn calibrated_utc_ns(&self, local_wall_utc_ns: i128) -> Result<i128, ClockError> {
        local_wall_utc_ns
            .checked_sub(self.local_minus_utc_ns)
            .ok_or(ClockError::Overflow("calibrated UTC"))
    }

    pub fn conservative_source_time(
        &self,
        receive_wall_utc_ns: i128,
        receive_monotonic: MonotonicNs,
        source_utc_ns: i128,
        drift_bound_ns: u64,
        future_tolerance_ns: u64,
    ) -> Result<MonotonicNs, ClockError> {
        let calibrated_receive_utc_ns = self.calibrated_utc_ns(receive_wall_utc_ns)?;
        let permitted_future_utc_ns = calibrated_receive_utc_ns
            .checked_add(i128::from(future_tolerance_ns))
            .ok_or(ClockError::Overflow("future tolerance"))?;
        if source_utc_ns > permitted_future_utc_ns {
            return Err(ClockError::FutureSource {
                source_utc_ns,
                calibrated_receive_utc_ns,
                tolerance_ns: future_tolerance_ns,
            });
        }
        let raw_age_ns = calibrated_receive_utc_ns
            .saturating_sub(source_utc_ns)
            .max(0);
        let raw_age_ns = u64::try_from(raw_age_ns).unwrap_or(u64::MAX);
        let conservative_age_ns = raw_age_ns
            .saturating_add(self.bootstrap_uncertainty_ns)
            .saturating_add(drift_bound_ns);
        Ok(MonotonicNs(
            receive_monotonic.0.saturating_sub(conservative_age_ns),
        ))
    }
}

impl ClockSupervisor {
    pub fn new(config: ClockConfig, anchor: RunClockAnchor, consensus: ClockConsensus) -> Self {
        let started_at = anchor.started_at();
        Self {
            config,
            anchor,
            last_consensus: consensus,
            last_success_at: started_at,
            last_refresh_attempt_at: started_at,
            refresh_failures: 0,
            discontinuity_count: 0,
            fatal_discontinuity: false,
            last_error: None,
        }
    }

    pub fn anchor(&self) -> &RunClockAnchor {
        &self.anchor
    }

    pub fn last_consensus(&self) -> &ClockConsensus {
        &self.last_consensus
    }

    pub fn refresh_failures(&self) -> u64 {
        self.refresh_failures
    }

    pub fn discontinuity_count(&self) -> u64 {
        self.discontinuity_count
    }

    pub fn last_error(&self) -> Option<&str> {
        self.last_error.as_deref()
    }

    pub fn last_success_at(&self) -> Instant {
        self.last_success_at
    }

    pub fn last_refresh_attempt_at(&self) -> Instant {
        self.last_refresh_attempt_at
    }

    pub fn status_at(&self, at: Instant) -> ClockStatus {
        if self.fatal_discontinuity {
            return ClockStatus::FatalDiscontinuity;
        }
        let ttl = Duration::from_millis(self.config.healthy_ttl_ms);
        if at.saturating_duration_since(self.last_success_at) > ttl {
            return ClockStatus::Invalid;
        }
        if self.refresh_failures > 0 {
            return ClockStatus::Degraded;
        }
        ClockStatus::Healthy
    }

    pub fn drift_bound_ns(&self, at: Instant) -> u64 {
        let elapsed_ns = u64::try_from(
            at.saturating_duration_since(self.anchor.started_at())
                .as_nanos(),
        )
        .unwrap_or(u64::MAX);
        let oscillator_ns =
            ceil_mul_div(elapsed_ns, self.config.max_oscillator_drift_ppm, 1_000_000);
        let offset_delta_ns = absolute_offset_delta_ns(
            self.last_consensus.local_minus_utc_ns,
            self.anchor.local_minus_utc_ns(),
        );
        offset_delta_ns
            .saturating_add(self.last_consensus.uncertainty_ns)
            .saturating_add(oscillator_ns)
    }

    pub fn record_refresh_failure(&mut self, at: Instant) {
        self.refresh_failures = self.refresh_failures.saturating_add(1);
        self.last_refresh_attempt_at = at;
    }

    pub fn record_consensus(&mut self, consensus: ClockConsensus, at: Instant) {
        self.last_refresh_attempt_at = at;
        self.last_consensus = consensus;
        let max_anchor_drift_ns = milliseconds_to_ns(self.config.max_anchor_drift_ms);
        let offset_delta_ns = absolute_offset_delta_ns(
            self.last_consensus.local_minus_utc_ns,
            self.anchor.local_minus_utc_ns(),
        );
        if offset_delta_ns > max_anchor_drift_ns {
            self.fatal_discontinuity = true;
            self.discontinuity_count = self.discontinuity_count.saturating_add(1);
            self.last_error = Some("clock anchor discontinuity".into());
            return;
        }
        self.last_success_at = at;
        self.refresh_failures = 0;
        self.last_error = None;
    }

    pub async fn refresh(&mut self) -> Result<(), ClockError> {
        let attempted_at = Instant::now();
        let samples = sample_all_hosts(&self.config).await;
        let successful_samples: Vec<_> = samples
            .iter()
            .filter_map(|sample| sample.as_ref().ok().cloned())
            .collect();
        let result = ClockConsensus::from_samples(&self.config, successful_samples);
        match result {
            Ok(consensus) => {
                self.record_consensus(consensus, attempted_at);
                if self.fatal_discontinuity {
                    Err(ClockError::Transport("clock anchor discontinuity".into()))
                } else {
                    Ok(())
                }
            }
            Err(error) => {
                self.record_refresh_failure(attempted_at);
                self.last_error = Some(error.to_string());
                Err(error)
            }
        }
    }
}

pub async fn bootstrap_clock(config: &ClockConfig) -> Result<ClockSupervisor, ClockError> {
    let started_at = Instant::now();
    let samples = sample_all_hosts(config).await;
    let successful_samples: Vec<_> = samples.into_iter().filter_map(Result::ok).collect();
    let consensus = ClockConsensus::from_samples(config, successful_samples)?;
    let anchor = RunClockAnchor::new(
        consensus.local_minus_utc_ns,
        consensus.uncertainty_ns,
        started_at,
    );
    Ok(ClockSupervisor::new(config.clone(), anchor, consensus))
}

pub fn make_ntp_request(transmit_timestamp: u64) -> [u8; NTP_PACKET_BYTES] {
    let mut request = [0_u8; NTP_PACKET_BYTES];
    request[0] = 0b00_100_011;
    request[40..48].copy_from_slice(&transmit_timestamp.to_be_bytes());
    request
}

pub fn parse_ntp_response(
    packet: &[u8],
    expected_originate_timestamp: u64,
) -> Result<NtpResponse, ClockError> {
    if packet.len() != NTP_PACKET_BYTES {
        return Err(ClockError::InvalidPacket(
            "response must be exactly 48 bytes",
        ));
    }
    let leap_indicator = packet[0] >> 6;
    let version = (packet[0] >> 3) & 0b111;
    let mode = packet[0] & 0b111;
    let stratum = packet[1];
    if leap_indicator == 3 {
        return Err(ClockError::InvalidPacket("server is unsynchronized"));
    }
    if !(3..=4).contains(&version) {
        return Err(ClockError::InvalidPacket("response version must be 3 or 4"));
    }
    if mode != 4 {
        return Err(ClockError::InvalidPacket("response mode must be server"));
    }
    if !(1..=15).contains(&stratum) {
        return Err(ClockError::InvalidPacket(
            "stratum must be between 1 and 15",
        ));
    }
    let originate = u64::from_be_bytes(
        packet[24..32]
            .try_into()
            .expect("fixed NTP response field length"),
    );
    if originate != expected_originate_timestamp {
        return Err(ClockError::OriginMismatch {
            expected: expected_originate_timestamp,
            actual: originate,
        });
    }
    let receive_timestamp = u64::from_be_bytes(
        packet[32..40]
            .try_into()
            .expect("fixed NTP response field length"),
    );
    let transmit_timestamp = u64::from_be_bytes(
        packet[40..48]
            .try_into()
            .expect("fixed NTP response field length"),
    );
    let root_dispersion = u32::from_be_bytes(
        packet[8..12]
            .try_into()
            .expect("fixed NTP response field length"),
    );

    Ok(NtpResponse {
        receive_utc_ns: ntp_timestamp_to_unix_ns(receive_timestamp)?,
        transmit_utc_ns: ntp_timestamp_to_unix_ns(transmit_timestamp)?,
        root_dispersion_ns: fixed_16_16_seconds_to_ns(root_dispersion),
    })
}

pub fn ntp_timestamp_from_unix_ns(unix_ns: i128) -> Result<u64, ClockError> {
    if unix_ns < 0 {
        return Err(ClockError::InvalidTimestamp(
            "timestamp predates Unix epoch",
        ));
    }
    let seconds = u64::try_from(unix_ns / NANOS_PER_SECOND)
        .map_err(|_| ClockError::Overflow("NTP seconds"))?
        .checked_add(NTP_UNIX_EPOCH_SECONDS)
        .ok_or(ClockError::Overflow("NTP epoch"))?;
    let nanos = u64::try_from(unix_ns % NANOS_PER_SECOND)
        .map_err(|_| ClockError::Overflow("NTP nanoseconds"))?;
    let fractional = ((u128::from(nanos)) << 32) / (NANOS_PER_SECOND as u128);
    let fractional = u64::try_from(fractional).map_err(|_| ClockError::Overflow("NTP fraction"))?;
    Ok((seconds << 32) | fractional)
}

pub fn sample_from_response(
    exchange: SntpExchange,
    observed_at: Instant,
) -> Result<SntpSample, ClockError> {
    let server_processing_ns = exchange
        .response_transmit_utc_ns
        .saturating_sub(exchange.response_receive_utc_ns);
    let round_trip_ns = exchange
        .local_receive_utc_ns
        .saturating_sub(exchange.request_transmit_utc_ns)
        .saturating_sub(server_processing_ns);
    if round_trip_ns < 0 {
        return Err(ClockError::NegativeRoundTrip { round_trip_ns });
    }
    let local_minus_utc_ns = exchange
        .request_transmit_utc_ns
        .saturating_sub(exchange.response_receive_utc_ns)
        .saturating_add(
            exchange
                .local_receive_utc_ns
                .saturating_sub(exchange.response_transmit_utc_ns),
        )
        / 2;
    let round_trip_ns =
        u64::try_from(round_trip_ns).map_err(|_| ClockError::Overflow("round trip"))?;
    Ok(SntpSample {
        host: exchange.host,
        resolved_ip: exchange.resolved_ip,
        local_minus_utc_ns,
        round_trip_ns,
        uncertainty_ns: round_trip_ns
            .saturating_div(2)
            .saturating_add(exchange.root_dispersion_ns),
        observed_at,
    })
}

async fn sample_all_hosts(config: &ClockConfig) -> Vec<Result<SntpSample, ClockError>> {
    let mut tasks = JoinSet::new();
    for configured_host in &config.ntp_hosts {
        let host = configured_host.clone();
        let timeout_duration = Duration::from_millis(config.source_timeout_ms);
        tasks.spawn(async move {
            match timeout(timeout_duration, sample_ntp_host(host.clone())).await {
                Ok(result) => result,
                Err(_) => Err(ClockError::Transport(format!(
                    "NTP request to {host} timed out after {}ms",
                    timeout_duration.as_millis()
                ))),
            }
        });
    }

    let mut samples = Vec::with_capacity(config.ntp_hosts.len());
    while let Some(result) = tasks.join_next().await {
        match result {
            Ok(sample) => samples.push(sample),
            Err(error) => samples.push(Err(ClockError::Transport(format!(
                "NTP task join failure: {error}"
            )))),
        }
    }
    samples
}

async fn sample_ntp_host(host: String) -> Result<SntpSample, ClockError> {
    let address = lookup_host((host.as_str(), 123))
        .await
        .map_err(|error| ClockError::Transport(format!("DNS lookup for {host}: {error}")))?
        .next()
        .ok_or_else(|| {
            ClockError::Transport(format!("DNS lookup for {host} returned no addresses"))
        })?;
    let socket = UdpSocket::bind(bind_address_for(address))
        .await
        .map_err(|error| ClockError::Transport(format!("UDP bind for {host}: {error}")))?;
    socket
        .connect(address)
        .await
        .map_err(|error| ClockError::Transport(format!("UDP connect for {host}: {error}")))?;

    let request_transmit_utc_ns = unix_now_utc_ns();
    let request_timestamp = ntp_timestamp_from_unix_ns(request_transmit_utc_ns)?;
    let request = make_ntp_request(request_timestamp);
    socket
        .send(&request)
        .await
        .map_err(|error| ClockError::Transport(format!("NTP send to {host}: {error}")))?;
    let mut response = [0_u8; NTP_PACKET_BYTES];
    let response_len = socket
        .recv(&mut response)
        .await
        .map_err(|error| ClockError::Transport(format!("NTP receive from {host}: {error}")))?;
    let local_receive_utc_ns = unix_now_utc_ns();
    let response = parse_ntp_response(&response[..response_len], request_timestamp)?;
    sample_from_response(
        SntpExchange {
            host,
            resolved_ip: address.ip().to_string(),
            request_transmit_utc_ns,
            response_receive_utc_ns: response.receive_utc_ns,
            response_transmit_utc_ns: response.transmit_utc_ns,
            local_receive_utc_ns,
            root_dispersion_ns: response.root_dispersion_ns,
        },
        Instant::now(),
    )
}

fn bind_address_for(address: SocketAddr) -> SocketAddr {
    if address.is_ipv4() {
        "0.0.0.0:0".parse().expect("valid IPv4 wildcard address")
    } else {
        "[::]:0".parse().expect("valid IPv6 wildcard address")
    }
}

fn unix_now_utc_ns() -> i128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| i128::try_from(duration.as_nanos()).unwrap_or(i128::MAX))
        .unwrap_or_default()
}

fn absolute_offset_delta_ns(left: i128, right: i128) -> u64 {
    u64::try_from(left.saturating_sub(right).unsigned_abs()).unwrap_or(u64::MAX)
}

fn ceil_mul_div(value: u64, multiplier: u64, divisor: u64) -> u64 {
    if value == 0 || multiplier == 0 {
        return 0;
    }
    let product = u128::from(value) * u128::from(multiplier);
    let quotient =
        product.saturating_add(u128::from(divisor.saturating_sub(1))) / u128::from(divisor);
    u64::try_from(quotient).unwrap_or(u64::MAX)
}

fn ntp_timestamp_to_unix_ns(timestamp: u64) -> Result<i128, ClockError> {
    if timestamp == 0 {
        return Err(ClockError::InvalidTimestamp("zero timestamp"));
    }
    let seconds = timestamp >> 32;
    if seconds < NTP_UNIX_EPOCH_SECONDS {
        return Err(ClockError::InvalidTimestamp(
            "timestamp predates Unix epoch",
        ));
    }
    let fractional = timestamp & 0xffff_ffff;
    let nanos = ((u128::from(fractional)) * (NANOS_PER_SECOND as u128)) >> 32;
    let unix_seconds = seconds - NTP_UNIX_EPOCH_SECONDS;
    Ok(i128::from(unix_seconds) * NANOS_PER_SECOND + i128::try_from(nanos).unwrap_or(i128::MAX))
}

fn fixed_16_16_seconds_to_ns(value: u32) -> u64 {
    let whole_seconds = value >> 16;
    let fractional = value & 0xffff;
    u64::from(whole_seconds)
        .saturating_mul(NANOS_PER_SECOND as u64)
        .saturating_add((u64::from(fractional) * NANOS_PER_SECOND as u64) >> 16)
}

fn milliseconds_to_ns(value: u64) -> u64 {
    value.saturating_mul(NANOS_PER_MILLISECOND)
}

fn signed_floor_midpoint(low: i128, high: i128) -> i128 {
    debug_assert!(low <= high);
    let half_sum = low.div_euclid(2) + high.div_euclid(2);
    let remainder_sum = low.rem_euclid(2) + high.rem_euclid(2);
    half_sum + remainder_sum / 2
}

fn prefer_candidate(candidate: (usize, usize, i128), current: (usize, usize, i128)) -> bool {
    let candidate_len = candidate.1 - candidate.0;
    let current_len = current.1 - current.0;
    match candidate_len.cmp(&current_len) {
        Ordering::Greater => true,
        Ordering::Less => false,
        Ordering::Equal => match candidate.2.cmp(&current.2) {
            Ordering::Less => true,
            Ordering::Greater => false,
            Ordering::Equal => candidate.0 < current.0,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use paper_mvp::ns;
    use std::time::{Duration, Instant};

    #[test]
    fn consensus_uses_two_agreeing_sources_and_rejects_outlier() {
        let samples = vec![
            sample("a", 1_300_000_000, 10_000_000),
            sample("b", 1_310_000_000, 12_000_000),
            sample("c", 9_000_000_000, 1_000_000),
        ];
        let value = ClockConsensus::from_samples(&config(), samples).expect("two sources agree");
        assert_eq!(value.source_count, 2);
        assert_eq!(value.local_minus_utc_ns, 1_305_000_000);
    }

    #[test]
    fn consensus_uses_median_and_includes_in_window_spread() {
        for (name, offsets) in [
            ("positive biased source", [0, 0, 45_000_000]),
            ("negative biased source", [-45_000_000, 0, 0]),
        ] {
            let samples = offsets
                .into_iter()
                .enumerate()
                .map(|(index, offset)| sample(&format!("source-{index}"), offset, 1_000_000))
                .collect();

            let value = ClockConsensus::from_samples(&config(), samples).expect(name);

            assert_eq!(value.source_count, 3, "{name}");
            assert_eq!(value.local_minus_utc_ns, 0, "{name}");
            assert_eq!(value.uncertainty_ns, 23_500_000, "{name}");
        }
    }

    #[test]
    fn consensus_even_median_and_spread_rounding_are_conservative() {
        let even = ClockConsensus::from_samples(
            &config(),
            vec![
                sample("a", -10_000_000, 2_000_000),
                sample("b", 10_000_000, 3_000_000),
            ],
        )
        .expect("two-source consensus");
        assert_eq!(even.local_minus_utc_ns, 0);
        assert_eq!(even.uncertainty_ns, 13_000_000);

        let odd_span =
            ClockConsensus::from_samples(&config(), vec![sample("a", 0, 0), sample("b", 1, 0)])
                .expect("one-nanosecond consensus spread");
        assert_eq!(odd_span.local_minus_utc_ns, 0);
        assert_eq!(odd_span.uncertainty_ns, 1);
    }

    #[test]
    fn consensus_preserves_exact_disagreement_boundary_and_rejects_beyond_it() {
        let at_boundary = ClockConsensus::from_samples(
            &config(),
            vec![
                sample("a", 0, 0),
                sample("b", 0, 0),
                sample("c", 50_000_000, 0),
            ],
        )
        .expect("exact disagreement boundary");
        assert_eq!(at_boundary.source_count, 3);
        assert_eq!(at_boundary.local_minus_utc_ns, 0);
        assert_eq!(at_boundary.uncertainty_ns, 25_000_000);

        let beyond_boundary = ClockConsensus::from_samples(
            &config(),
            vec![
                sample("a", 0, 0),
                sample("b", 0, 0),
                sample("c", 50_000_001, 0),
            ],
        )
        .expect("two agreeing sources remain eligible");
        assert_eq!(beyond_boundary.source_count, 2);
        assert_eq!(beyond_boundary.local_minus_utc_ns, 0);
        assert_eq!(beyond_boundary.uncertainty_ns, 0);
    }

    #[test]
    fn consensus_filters_ineligible_sources_before_aggregation() {
        let value = ClockConsensus::from_samples(
            &config(),
            vec![
                sample("a", 0, 1_000_000),
                sample("b", 10_000_000, 1_000_000),
                sample("ineligible", 5_000_000, 100_000_001),
            ],
        )
        .expect("eligible pair remains");

        assert_eq!(value.source_count, 2);
        assert_eq!(value.local_minus_utc_ns, 5_000_000);
        assert_eq!(value.uncertainty_ns, 6_000_000);
    }

    #[test]
    fn consensus_midpoint_and_uncertainty_arithmetic_fail_safe_at_numeric_limits() {
        assert_eq!(signed_floor_midpoint(i128::MIN, i128::MAX), -1);
        assert_eq!(signed_floor_midpoint(i128::MIN, i128::MIN), i128::MIN);
        assert_eq!(signed_floor_midpoint(i128::MAX, i128::MAX), i128::MAX);

        let near_max = ClockConsensus::from_samples(
            &config(),
            vec![sample("a", i128::MAX - 2, 0), sample("b", i128::MAX, 0)],
        )
        .expect("near-maximum offsets remain representable");
        assert_eq!(near_max.local_minus_utc_ns, i128::MAX - 1);
        assert_eq!(near_max.uncertainty_ns, 1);

        let mut unbounded_uncertainty = config();
        unbounded_uncertainty.max_uncertainty_ms = u64::MAX;
        let saturated = ClockConsensus::from_samples(
            &unbounded_uncertainty,
            vec![sample("a", 0, u64::MAX), sample("b", 1, u64::MAX)],
        )
        .expect("eligible uncertainty saturates when spread is added");
        assert_eq!(saturated.uncertainty_ns, u64::MAX);
    }

    #[test]
    fn consensus_is_permutation_invariant_for_an_in_window_biased_source() {
        for offsets in [[0, 0, 45_000_000], [0, 45_000_000, 0], [45_000_000, 0, 0]] {
            let samples = offsets
                .into_iter()
                .enumerate()
                .map(|(index, offset)| sample(&format!("source-{index}"), offset, 1_000_000))
                .collect();
            let value =
                ClockConsensus::from_samples(&config(), samples).expect("permuted consensus");
            assert_eq!(value.local_minus_utc_ns, 0);
            assert_eq!(value.uncertainty_ns, 23_500_000);
        }
    }

    #[test]
    fn corrected_consensus_flows_into_anchor_admission_and_refresh_drift() {
        let started_at = Instant::now();
        let consensus = ClockConsensus::from_samples(
            &config(),
            vec![
                sample("a", 0, 1_000_000),
                sample("b", 0, 1_000_000),
                sample("c", 45_000_000, 1_000_000),
            ],
        )
        .expect("biased source cannot move consensus median");
        let anchor = RunClockAnchor::new(
            consensus.local_minus_utc_ns,
            consensus.uncertainty_ns,
            started_at,
        );
        assert!(anchor
            .conservative_source_time(
                1_000_000_000,
                ns(1_000_000_000),
                1_000_000_000,
                0,
                10_000_000,
            )
            .is_ok());

        let refresh = ClockConsensus::from_samples(
            &config(),
            vec![
                sample("a", -20_000_000, 0),
                sample("b", 0, 0),
                sample("c", 20_000_000, 0),
            ],
        )
        .expect("symmetric refresh consensus");
        let supervisor =
            ClockSupervisor::new(config(), RunClockAnchor::new(0, 0, started_at), refresh);
        assert_eq!(supervisor.drift_bound_ns(started_at), 20_000_000);
    }

    #[test]
    fn calibrated_age_keeps_uncertainty_and_rejects_future_source() {
        let anchor = RunClockAnchor::new(1_300_000_000, 100_000_000, Instant::now());
        assert_eq!(
            anchor
                .conservative_source_time(
                    10_000_000_000,
                    ns(1_000_000_000),
                    8_600_000_000,
                    20_000_000,
                    10_000_000,
                )
                .expect("conservative source time"),
            ns(780_000_000),
        );
        assert!(matches!(
            anchor.conservative_source_time(
                10_000_000_000,
                ns(1_000_000_000),
                8_711_000_000,
                0,
                10_000_000,
            ),
            Err(ClockError::FutureSource { .. }),
        ));
    }

    #[test]
    fn tolerated_future_source_age_is_clamped_to_zero() {
        let anchor = RunClockAnchor::new(1_300_000_000, 0, Instant::now());

        assert_eq!(
            anchor
                .conservative_source_time(
                    10_000_000_000,
                    ns(1_000_000_000),
                    8_705_000_000,
                    0,
                    10_000_000,
                )
                .expect("source is within future tolerance"),
            ns(1_000_000_000),
        );
    }

    #[test]
    fn parser_rejects_malformed_and_adversarial_ntp_response_table() {
        let request =
            ntp_timestamp_from_unix_ns(1_700_000_000_000_000_000).expect("request timestamp");
        let valid = valid_response(request);
        let mut cases = Vec::new();
        cases.push((
            "short packet",
            valid[..NTP_PACKET_BYTES - 1].to_vec(),
            ClockError::InvalidPacket("response must be exactly 48 bytes"),
        ));

        let mut unsynchronized = valid;
        unsynchronized[0] = 0b11_100_100;
        cases.push((
            "unsynchronized leap indicator",
            unsynchronized.to_vec(),
            ClockError::InvalidPacket("server is unsynchronized"),
        ));

        let mut old_version = valid;
        old_version[0] = 0b00_010_100;
        cases.push((
            "unsupported version",
            old_version.to_vec(),
            ClockError::InvalidPacket("response version must be 3 or 4"),
        ));

        let mut client_mode = valid;
        client_mode[0] = 0b00_100_011;
        cases.push((
            "non-server mode",
            client_mode.to_vec(),
            ClockError::InvalidPacket("response mode must be server"),
        ));

        for stratum in [0_u8, 16] {
            let mut packet = valid;
            packet[1] = stratum;
            cases.push((
                if stratum == 0 {
                    "zero stratum"
                } else {
                    "excessive stratum"
                },
                packet.to_vec(),
                ClockError::InvalidPacket("stratum must be between 1 and 15"),
            ));
        }

        let mut wrong_origin = valid;
        wrong_origin[24..32].copy_from_slice(&request.saturating_add(1).to_be_bytes());
        cases.push((
            "originate mismatch",
            wrong_origin.to_vec(),
            ClockError::OriginMismatch {
                expected: request,
                actual: request + 1,
            },
        ));

        let mut zero_receive = valid;
        zero_receive[32..40].fill(0);
        cases.push((
            "zero receive timestamp",
            zero_receive.to_vec(),
            ClockError::InvalidTimestamp("zero timestamp"),
        ));
        let mut zero_transmit = valid;
        zero_transmit[40..48].fill(0);
        cases.push((
            "zero transmit timestamp",
            zero_transmit.to_vec(),
            ClockError::InvalidTimestamp("zero timestamp"),
        ));

        for (name, packet, expected) in cases {
            assert_eq!(
                parse_ntp_response(&packet, request),
                Err(expected),
                "{name}"
            );
        }
    }

    #[test]
    fn parser_accepts_fractional_timestamps_and_root_dispersion() {
        let request =
            ntp_timestamp_from_unix_ns(1_700_000_000_000_000_000).expect("request timestamp");
        let receive_utc_ns = 1_700_000_000_500_000_000_i128;
        let transmit_utc_ns = 1_700_000_000_750_000_000_i128;
        let mut response = valid_response(request);
        response[8..12].copy_from_slice(&((2_u32 << 16) | 0x8000).to_be_bytes());
        response[32..40].copy_from_slice(
            &ntp_timestamp_from_unix_ns(receive_utc_ns)
                .expect("receive timestamp")
                .to_be_bytes(),
        );
        response[40..48].copy_from_slice(
            &ntp_timestamp_from_unix_ns(transmit_utc_ns)
                .expect("transmit timestamp")
                .to_be_bytes(),
        );

        assert_eq!(
            parse_ntp_response(&response, request).expect("valid NTP response"),
            NtpResponse {
                receive_utc_ns,
                transmit_utc_ns,
                root_dispersion_ns: 2_500_000_000,
            }
        );
    }

    #[test]
    fn negative_local_offset_sample_math_round_trips_calibrated_utc() {
        let sample = sample_from_response(
            SntpExchange {
                host: "fixture".into(),
                resolved_ip: "127.0.0.1".into(),
                request_transmit_utc_ns: 1_000,
                response_receive_utc_ns: 1_200,
                response_transmit_utc_ns: 1_700,
                local_receive_utc_ns: 1_600,
                root_dispersion_ns: 25,
            },
            Instant::now(),
        )
        .expect("offline exchange");
        assert_eq!(sample.local_minus_utc_ns, -150);
        assert_eq!(sample.round_trip_ns, 100);
        assert_eq!(sample.uncertainty_ns, 75);

        let anchor = RunClockAnchor::new(sample.local_minus_utc_ns, 0, Instant::now());
        let utc_ns = 10_000_i128;
        let local_wall_ns = utc_ns + sample.local_minus_utc_ns;
        assert_eq!(anchor.calibrated_utc_ns(local_wall_ns).unwrap(), utc_ns);
    }

    #[test]
    fn conservative_source_time_pins_every_future_tolerance_boundary() {
        let anchor = RunClockAnchor::new(100, 0, Instant::now());
        let receive_wall_utc_ns = 1_000;
        let receive_monotonic = ns(1_000);
        for (name, source_utc_ns, expected) in [
            ("just behind", 899, Some(ns(999))),
            ("exactly receive", 900, Some(ns(1_000))),
            ("inside tolerance", 905, Some(ns(1_000))),
            ("exact tolerance", 910, Some(ns(1_000))),
            ("one beyond tolerance", 911, None),
        ] {
            let result = anchor.conservative_source_time(
                receive_wall_utc_ns,
                receive_monotonic,
                source_utc_ns,
                0,
                10,
            );
            match expected {
                Some(expected) => assert_eq!(result, Ok(expected), "{name}"),
                None => assert!(
                    matches!(result, Err(ClockError::FutureSource { .. })),
                    "{name}"
                ),
            }
        }
    }

    #[test]
    fn parser_rejects_response_with_unsupported_ntp_version() {
        let request =
            ntp_timestamp_from_unix_ns(1_700_000_000_000_000_000).expect("request timestamp");
        let mut response = valid_response(request);
        response[0] = 0b00_010_100;

        assert!(matches!(
            parse_ntp_response(&response, request),
            Err(ClockError::InvalidPacket("response version must be 3 or 4")),
        ));
    }

    fn valid_response(request: u64) -> [u8; NTP_PACKET_BYTES] {
        let mut response = [0_u8; NTP_PACKET_BYTES];
        response[0] = 0b00_100_100;
        response[1] = 2;
        response[24..32].copy_from_slice(&request.to_be_bytes());
        response[32..40].copy_from_slice(
            &ntp_timestamp_from_unix_ns(1_700_000_000_010_000_000)
                .expect("receive timestamp")
                .to_be_bytes(),
        );
        response[40..48].copy_from_slice(
            &ntp_timestamp_from_unix_ns(1_700_000_000_020_000_000)
                .expect("transmit timestamp")
                .to_be_bytes(),
        );
        response
    }

    #[test]
    fn refresh_failure_expires_after_ttl_and_never_moves_anchor() {
        let mut supervisor = supervisor_with_anchor(1_300_000_000);
        let started_at = supervisor.anchor().started_at();
        supervisor.record_refresh_failure(started_at + Duration::from_millis(60_000));

        assert_eq!(
            supervisor.status_at(started_at + Duration::from_millis(179_999)),
            ClockStatus::Degraded,
        );
        assert_eq!(
            supervisor.status_at(started_at + Duration::from_millis(180_001)),
            ClockStatus::Invalid,
        );
        assert_eq!(supervisor.anchor().local_minus_utc_ns(), 1_300_000_000);
    }

    #[test]
    fn agreed_large_offset_change_is_fatal_discontinuity() {
        let mut supervisor = supervisor_with_anchor(1_300_000_000);
        let started_at = supervisor.anchor().started_at();
        supervisor.record_consensus(
            consensus(1_401_000_000),
            started_at + Duration::from_millis(60_000),
        );

        assert_eq!(
            supervisor.status_at(started_at + Duration::from_millis(60_000)),
            ClockStatus::FatalDiscontinuity,
        );
    }

    fn supervisor_with_anchor(offset_ns: i128) -> ClockSupervisor {
        let started_at = Instant::now();
        ClockSupervisor::new(
            config(),
            RunClockAnchor::new(offset_ns, 100_000_000, started_at),
            consensus(offset_ns),
        )
    }

    fn consensus(local_minus_utc_ns: i128) -> ClockConsensus {
        ClockConsensus {
            local_minus_utc_ns,
            uncertainty_ns: 10_000_000,
            source_count: 2,
            max_round_trip_ns: 20_000_000,
            observed_at: Instant::now(),
        }
    }

    fn config() -> ClockConfig {
        ClockConfig {
            ntp_hosts: ["a".into(), "b".into(), "c".into()],
            source_timeout_ms: 2_000,
            refresh_interval_ms: 60_000,
            healthy_ttl_ms: 180_000,
            min_consensus_sources: 2,
            max_offset_disagreement_ms: 50,
            max_round_trip_ms: 500,
            max_uncertainty_ms: 100,
            max_anchor_drift_ms: 100,
            max_oscillator_drift_ppm: 100,
            future_tolerance_ms: 10,
        }
    }

    fn sample(host: &str, local_minus_utc_ns: i128, uncertainty_ns: u64) -> SntpSample {
        SntpSample {
            host: host.into(),
            resolved_ip: "127.0.0.1".into(),
            local_minus_utc_ns,
            round_trip_ns: 20_000_000,
            uncertainty_ns,
            observed_at: Instant::now(),
        }
    }
}
