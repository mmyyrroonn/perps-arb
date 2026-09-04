//! America/New_York session classification with versioned NYSE calendar.

use chrono::{DateTime, Datelike, Duration, NaiveDate, NaiveTime, TimeZone, Utc, Weekday};
use chrono_tz::America::New_York;
use chrono_tz::Asia::Shanghai;
use core_domain::SessionClass;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

/// Default relative path from workspace root.
pub const DEFAULT_NYSE_CALENDAR_REL: &str = "config/calendars/nyse_2026.json";
/// Default reporting.toml relative path.
pub const DEFAULT_REPORTING_TOML_REL: &str = "config/reporting.toml";

#[derive(Debug, thiserror::Error)]
pub enum NyseCalendarError {
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("json: {0}")]
    Json(#[from] serde_json::Error),
    #[error("toml: {0}")]
    Toml(#[from] toml::de::Error),
    #[error("invalid time {0}")]
    InvalidTime(String),
    #[error("invalid date {0}")]
    InvalidDate(String),
    #[error("content_hash mismatch: expected {expected}, got {got}")]
    HashMismatch { expected: String, got: String },
    #[error("{0}")]
    Other(String),
}

pub type SessionResult<T> = Result<T, NyseCalendarError>;

/// Five-way NY session kind (spec v3/v4).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionKind {
    PreMarket,
    Regular,
    PostMarket,
    OvernightClosed,
    Weekend,
}

impl SessionKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PreMarket => "pre_market",
            Self::Regular => "regular",
            Self::PostMarket => "post_market",
            Self::OvernightClosed => "overnight_closed",
            Self::Weekend => "weekend",
        }
    }

    /// Map to core-domain four-value [`SessionClass`] (weekend → Overnight).
    pub const fn to_session_class(self) -> SessionClass {
        match self {
            Self::PreMarket => SessionClass::PreMarket,
            Self::Regular => SessionClass::Regular,
            Self::PostMarket => SessionClass::AfterHours,
            Self::OvernightClosed | Self::Weekend => SessionClass::Overnight,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HolidayEntry {
    pub date: String,
    pub name: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EarlyCloseEntry {
    pub date: String,
    pub name: String,
    pub close_et: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NyseCalendarFile {
    pub calendar_version: String,
    pub year: i32,
    pub timezone: String,
    pub source_url: String,
    #[serde(default)]
    pub source_press_url: Option<String>,
    pub generated_at_utc: String,
    #[serde(default)]
    pub verified_at_utc: Option<String>,
    pub regular_close_et: String,
    pub early_close_et: String,
    pub pre_market_start_et: String,
    pub regular_open_et: String,
    pub post_market_end_et: String,
    #[serde(default)]
    pub notes: Option<String>,
    pub holidays: Vec<HolidayEntry>,
    pub early_closes: Vec<EarlyCloseEntry>,
    #[serde(default)]
    pub content_hash_algo: Option<String>,
    pub content_hash: String,
}

/// Loaded calendar with parsed indexes.
#[derive(Clone, Debug)]
pub struct NyseCalendar {
    pub file: NyseCalendarFile,
    /// Canonical blake3 hex of body without content_hash fields.
    pub computed_content_hash: String,
    holidays: BTreeSet<NaiveDate>,
    early_closes: BTreeMap<NaiveDate, NaiveTime>,
    pre_market_start: NaiveTime,
    regular_open: NaiveTime,
    regular_close: NaiveTime,
    post_market_end: NaiveTime,
}

impl NyseCalendar {
    pub fn year(&self) -> i32 {
        self.file.year
    }

    pub fn source_url(&self) -> &str {
        &self.file.source_url
    }

    pub fn is_holiday(&self, date: NaiveDate) -> bool {
        self.holidays.contains(&date)
    }

    pub fn official_close_et(&self, date: NaiveDate) -> NaiveTime {
        self.early_closes
            .get(&date)
            .copied()
            .unwrap_or(self.regular_close)
    }

    pub fn is_early_close(&self, date: NaiveDate) -> bool {
        self.early_closes.contains_key(&date)
    }
}

/// Reporting config from `config/reporting.toml`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReportingConfig {
    pub config_version: String,
    pub report_timezone: String,
    pub session_timezone: String,
    pub nyse_calendar_path: String,
    pub output_root: String,
    pub summary_filename: String,
    pub opportunities_filename: String,
    pub venue_health_filename: String,
    pub simulation_filename: String,
    pub run_manifest_filename: String,
    pub cross_boundary_chains_filename: String,
    #[serde(default)]
    pub simulation_ledger_filename: Option<String>,
    #[serde(default)]
    pub latency_report_filename: Option<String>,
    #[serde(default)]
    pub continuity_report_filename: Option<String>,
    #[serde(default = "default_true")]
    pub allow_candidate_for_paper: bool,
    #[serde(default = "default_true")]
    pub require_m1_gates_for_candidate: bool,
    #[serde(default = "default_zh")]
    pub summary_locale: String,
}

fn default_true() -> bool {
    true
}

fn default_zh() -> String {
    "zh-CN".into()
}

impl Default for ReportingConfig {
    fn default() -> Self {
        Self {
            config_version: "m0-2026-07-16".into(),
            report_timezone: "Asia/Shanghai".into(),
            session_timezone: "America/New_York".into(),
            nyse_calendar_path: DEFAULT_NYSE_CALENDAR_REL.into(),
            output_root: "reports".into(),
            summary_filename: "summary.md".into(),
            opportunities_filename: "opportunities.csv".into(),
            venue_health_filename: "venue_health.csv".into(),
            simulation_filename: "simulation.json".into(),
            run_manifest_filename: "run_manifest.json".into(),
            cross_boundary_chains_filename: "cross_boundary_chains.json".into(),
            simulation_ledger_filename: Some("simulation_ledger.csv".into()),
            latency_report_filename: Some("latency_report.md".into()),
            continuity_report_filename: Some("continuity_report.md".into()),
            allow_candidate_for_paper: true,
            require_m1_gates_for_candidate: true,
            summary_locale: "zh-CN".into(),
        }
    }
}

pub fn load_reporting_config(path: impl AsRef<Path>) -> SessionResult<ReportingConfig> {
    let text = fs::read_to_string(path)?;
    Ok(toml::from_str(&text)?)
}

pub fn load_nyse_calendar(path: impl AsRef<Path>) -> SessionResult<NyseCalendar> {
    let raw = fs::read_to_string(path)?;
    parse_nyse_calendar_json(&raw)
}

/// Parse and validate an exact NYSE calendar snapshot body.
pub fn parse_nyse_calendar_json(raw: &str) -> SessionResult<NyseCalendar> {
    let file: NyseCalendarFile = serde_json::from_str(raw)?;
    let computed = compute_calendar_content_hash(&file);

    // Allow PLACEHOLDER during authoring; otherwise require match.
    if file.content_hash != "PLACEHOLDER" && file.content_hash != computed {
        return Err(NyseCalendarError::HashMismatch {
            expected: file.content_hash.clone(),
            got: computed,
        });
    }

    let mut holidays = BTreeSet::new();
    for h in &file.holidays {
        holidays.insert(parse_date(&h.date)?);
    }

    let mut early_closes = BTreeMap::new();
    for e in &file.early_closes {
        early_closes.insert(parse_date(&e.date)?, parse_hhmm(&e.close_et)?);
    }

    Ok(NyseCalendar {
        pre_market_start: parse_hhmm(&file.pre_market_start_et)?,
        regular_open: parse_hhmm(&file.regular_open_et)?,
        regular_close: parse_hhmm(&file.regular_close_et)?,
        post_market_end: parse_hhmm(&file.post_market_end_et)?,
        holidays,
        early_closes,
        computed_content_hash: computed,
        file,
    })
}

/// Stable blake3 hex over calendar body (excludes content_hash fields).
pub fn compute_calendar_content_hash(file: &NyseCalendarFile) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"nyse_calendar_v1\0");
    hasher.update(file.calendar_version.as_bytes());
    hasher.update(b"\0");
    hasher.update(file.year.to_string().as_bytes());
    hasher.update(b"\0");
    hasher.update(file.timezone.as_bytes());
    hasher.update(b"\0");
    hasher.update(file.source_url.as_bytes());
    hasher.update(b"\0");
    hasher.update(file.generated_at_utc.as_bytes());
    hasher.update(b"\0");
    hasher.update(file.regular_close_et.as_bytes());
    hasher.update(b"\0");
    hasher.update(file.early_close_et.as_bytes());
    hasher.update(b"\0");
    hasher.update(file.pre_market_start_et.as_bytes());
    hasher.update(b"\0");
    hasher.update(file.regular_open_et.as_bytes());
    hasher.update(b"\0");
    hasher.update(file.post_market_end_et.as_bytes());
    hasher.update(b"\0");

    let mut holidays = file.holidays.clone();
    holidays.sort_by(|a, b| a.date.cmp(&b.date));
    for h in holidays {
        hasher.update(h.date.as_bytes());
        hasher.update(b"\0");
        hasher.update(h.name.as_bytes());
        hasher.update(b"\0");
    }

    let mut early = file.early_closes.clone();
    early.sort_by(|a, b| a.date.cmp(&b.date));
    for e in early {
        hasher.update(e.date.as_bytes());
        hasher.update(b"\0");
        hasher.update(e.name.as_bytes());
        hasher.update(b"\0");
        hasher.update(e.close_et.as_bytes());
        hasher.update(b"\0");
    }

    hex::encode(hasher.finalize().as_bytes())
}

fn parse_date(s: &str) -> SessionResult<NaiveDate> {
    NaiveDate::parse_from_str(s, "%Y-%m-%d").map_err(|_| NyseCalendarError::InvalidDate(s.into()))
}

fn parse_hhmm(s: &str) -> SessionResult<NaiveTime> {
    NaiveTime::parse_from_str(s, "%H:%M")
        .or_else(|_| NaiveTime::parse_from_str(s, "%H:%M:%S"))
        .map_err(|_| NyseCalendarError::InvalidTime(s.into()))
}

/// Classify wall time using America/New_York + NYSE calendar.
///
/// Session boundaries (ET):
/// - weekend: Sat 00:00 – Mon 04:00
/// - pre_market: 04:00–09:30 trading day
/// - regular: 09:30–official close
/// - post_market: official close–20:00
/// - overnight_closed: 20:00–04:00 next day, holidays, non-session gaps
pub fn classify_session(utc: DateTime<Utc>, cal: &NyseCalendar) -> SessionKind {
    let et = utc.with_timezone(&New_York);
    let date = et.date_naive();
    let time = et.time();
    let weekday = et.weekday();

    // Weekend window: Sat 00:00 inclusive through Mon 04:00 exclusive.
    if is_weekend_window(weekday, time, cal.pre_market_start) {
        return SessionKind::Weekend;
    }

    // Full-day holiday → overnight/closed for the calendar date.
    if cal.is_holiday(date) {
        return SessionKind::OvernightClosed;
    }

    // Overnight before pre-market on a weekday trading day.
    if time < cal.pre_market_start {
        return SessionKind::OvernightClosed;
    }

    // After post-market end.
    if time >= cal.post_market_end {
        return SessionKind::OvernightClosed;
    }

    let official_close = cal.official_close_et(date);

    if time < cal.regular_open {
        return SessionKind::PreMarket;
    }
    if time < official_close {
        return SessionKind::Regular;
    }
    // official_close .. post_market_end
    SessionKind::PostMarket
}

/// Find the next instant at which the four-value lifecycle session class changes.
pub fn next_session_class_boundary_utc(
    utc: DateTime<Utc>,
    cal: &NyseCalendar,
) -> SessionResult<Option<DateTime<Utc>>> {
    let start = ny_session_date(utc);
    for offset in 0..=9 {
        let Some(date) = start.checked_add_days(chrono::Days::new(offset)) else {
            return Err(NyseCalendarError::Other(
                "NYSE session boundary date overflow".into(),
            ));
        };
        if date.year() != cal.year() {
            continue;
        }
        let mut times = vec![
            NaiveTime::MIN,
            cal.pre_market_start,
            cal.regular_open,
            cal.official_close_et(date),
            cal.post_market_end,
        ];
        times.sort_unstable();
        times.dedup();
        for time in times {
            let local = date.and_time(time);
            let candidate = New_York
                .from_local_datetime(&local)
                .single()
                .ok_or_else(|| {
                    NyseCalendarError::Other(format!(
                        "ambiguous or invalid NYSE boundary local time {local}"
                    ))
                })?;
            let candidate = candidate.with_timezone(&Utc);
            if candidate <= utc {
                continue;
            }
            let before = candidate - Duration::nanoseconds(1);
            if classify_session(before, cal).to_session_class()
                != classify_session(candidate, cal).to_session_class()
            {
                return Ok(Some(candidate));
            }
        }
    }
    Ok(None)
}

fn is_weekend_window(weekday: Weekday, time: NaiveTime, pre_market_start: NaiveTime) -> bool {
    match weekday {
        Weekday::Sat | Weekday::Sun => true,
        Weekday::Mon if time < pre_market_start => true,
        _ => false,
    }
}

/// Shanghai calendar date for a UTC instant (`Asia/Shanghai`).
pub fn shanghai_date(utc: DateTime<Utc>) -> NaiveDate {
    utc.with_timezone(&Shanghai).date_naive()
}

/// The next Shanghai report-date boundary after `utc`.
pub fn next_shanghai_date_boundary_utc(utc: DateTime<Utc>) -> SessionResult<DateTime<Utc>> {
    let next_date = shanghai_date(utc)
        .succ_opt()
        .ok_or_else(|| NyseCalendarError::Other("Shanghai date overflow".into()))?;
    let local = next_date
        .and_hms_opt(0, 0, 0)
        .ok_or_else(|| NyseCalendarError::Other("invalid Shanghai midnight".into()))?;
    Shanghai
        .from_local_datetime(&local)
        .single()
        .map(|value| value.with_timezone(&Utc))
        .ok_or_else(|| NyseCalendarError::Other("invalid Shanghai midnight timezone".into()))
}

/// Format NaiveDate as YYYY-MM-DD.
pub fn format_date(d: NaiveDate) -> String {
    d.format("%Y-%m-%d").to_string()
}

/// Parse report date string YYYY-MM-DD.
pub fn parse_report_date(s: &str) -> SessionResult<NaiveDate> {
    parse_date(s)
}

/// Session date in America/New_York for a UTC instant.
pub fn ny_session_date(utc: DateTime<Utc>) -> NaiveDate {
    utc.with_timezone(&New_York).date_naive()
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn sample_cal() -> NyseCalendar {
        let file = NyseCalendarFile {
            calendar_version: "test".into(),
            year: 2026,
            timezone: "America/New_York".into(),
            source_url: "test".into(),
            source_press_url: None,
            generated_at_utc: "2026-07-16T00:00:00Z".into(),
            verified_at_utc: None,
            regular_close_et: "16:00".into(),
            early_close_et: "13:00".into(),
            pre_market_start_et: "04:00".into(),
            regular_open_et: "09:30".into(),
            post_market_end_et: "20:00".into(),
            notes: None,
            holidays: vec![HolidayEntry {
                date: "2026-07-03".into(),
                name: "Independence Day (Observed)".into(),
            }],
            early_closes: vec![EarlyCloseEntry {
                date: "2026-11-27".into(),
                name: "Day after Thanksgiving".into(),
                close_et: "13:00".into(),
            }],
            content_hash_algo: Some("blake3".into()),
            content_hash: "PLACEHOLDER".into(),
        };
        let computed = compute_calendar_content_hash(&file);
        let mut holidays = BTreeSet::new();
        holidays.insert(NaiveDate::from_ymd_opt(2026, 7, 3).unwrap());
        let mut early_closes = BTreeMap::new();
        early_closes.insert(
            NaiveDate::from_ymd_opt(2026, 11, 27).unwrap(),
            NaiveTime::from_hms_opt(13, 0, 0).unwrap(),
        );
        NyseCalendar {
            file,
            computed_content_hash: computed,
            holidays,
            early_closes,
            pre_market_start: NaiveTime::from_hms_opt(4, 0, 0).unwrap(),
            regular_open: NaiveTime::from_hms_opt(9, 30, 0).unwrap(),
            regular_close: NaiveTime::from_hms_opt(16, 0, 0).unwrap(),
            post_market_end: NaiveTime::from_hms_opt(20, 0, 0).unwrap(),
        }
    }

    fn et_to_utc(y: i32, m: u32, d: u32, hh: u32, mm: u32) -> DateTime<Utc> {
        New_York
            .with_ymd_and_hms(y, m, d, hh, mm, 0)
            .single()
            .expect("valid et")
            .with_timezone(&Utc)
    }

    #[test]
    fn regular_session_midday() {
        let cal = sample_cal();
        assert_eq!(
            classify_session(et_to_utc(2026, 7, 13, 12, 0), &cal),
            SessionKind::Regular
        );
    }

    #[test]
    fn pre_market_and_post_market() {
        let cal = sample_cal();
        assert_eq!(
            classify_session(et_to_utc(2026, 7, 13, 8, 0), &cal),
            SessionKind::PreMarket
        );
        assert_eq!(
            classify_session(et_to_utc(2026, 7, 13, 17, 0), &cal),
            SessionKind::PostMarket
        );
    }

    #[test]
    fn holiday_is_overnight_closed() {
        let cal = sample_cal();
        assert_eq!(
            classify_session(et_to_utc(2026, 7, 3, 12, 0), &cal),
            SessionKind::OvernightClosed
        );
    }

    #[test]
    fn early_close_shifts_post_market() {
        let cal = sample_cal();
        assert_eq!(
            classify_session(et_to_utc(2026, 11, 27, 12, 30), &cal),
            SessionKind::Regular
        );
        assert_eq!(
            classify_session(et_to_utc(2026, 11, 27, 13, 30), &cal),
            SessionKind::PostMarket
        );
    }

    #[test]
    fn weekend_saturday() {
        let cal = sample_cal();
        assert_eq!(
            classify_session(et_to_utc(2026, 7, 11, 10, 0), &cal),
            SessionKind::Weekend
        );
    }

    #[test]
    fn monday_before_pre_market_is_weekend() {
        let cal = sample_cal();
        assert_eq!(
            classify_session(et_to_utc(2026, 7, 13, 3, 0), &cal),
            SessionKind::Weekend
        );
    }

    #[test]
    fn parse_calendar_json_validates_the_body_hash_without_a_filesystem_round_trip() {
        let mut file = sample_cal().file;
        file.content_hash = compute_calendar_content_hash(&file);
        let raw = serde_json::to_string(&file).unwrap();

        let calendar = parse_nyse_calendar_json(&raw).expect("valid pinned calendar body");

        assert_eq!(calendar.file.calendar_version, "test");
        assert_eq!(calendar.computed_content_hash, file.content_hash);
        assert_eq!(calendar.year(), 2026);
    }

    #[test]
    fn parse_calendar_json_rejects_a_body_hash_mismatch() {
        let mut file = sample_cal().file;
        file.content_hash = "00".repeat(32);
        let raw = serde_json::to_string(&file).unwrap();

        let err = parse_nyse_calendar_json(&raw).unwrap_err();

        assert!(matches!(
            err,
            NyseCalendarError::HashMismatch {
                ref expected,
                ref got,
            } if expected == &"00".repeat(32) && expected != got
        ));
    }
}
