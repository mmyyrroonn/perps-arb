//! Formula regression against fixtures/2026-07-13 pairwise VWAP events.
//!
//! Recompute `gross_entry_bps` from sell_bid_vwap / buy_ask_vwap.
//! Absolute error vs float baseline must be ≤ 1e-6 bp.
//! Do **not** assert old `stale_flag` / `decision` fields.

use opportunity_engine::{gross_entry_bps, within_bps_tolerance};
use rust_decimal::Decimal;
use serde::Deserialize;
use std::path::PathBuf;
use std::str::FromStr;

/// Max absolute error in basis points vs 2026-07-13 float baseline.
const MAX_ABS_ERR_BPS: &str = "0.000001"; // 1e-6 bp

#[derive(Debug, Deserialize)]
struct FixtureFile {
    rows: Vec<FixtureRow>,
}

/// Fields needed for gross formula regression only.
///
/// Fixture may also contain `stale_flag` / `decision` — we deliberately ignore them.
#[derive(Debug, Deserialize)]
struct FixtureRow {
    ticker: String,
    sell_venue: String,
    buy_venue: String,
    size_usd: f64,
    sell_bid_vwap: f64,
    buy_ask_vwap: f64,
    gross_entry_bps: f64,
    #[serde(default)]
    sell_complete: Option<bool>,
    #[serde(default)]
    buy_complete: Option<bool>,
}

fn fixture_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../fixtures/2026-07-13/perps_pairwise_vwap_events_2026-07-13.json")
}

fn decimal_from_f64_display(v: f64) -> Decimal {
    // Round-trip via Debug/display of the JSON number as stored in f64 —
    // then parse with Decimal for stable arithmetic.
    // Use sufficient precision via format of the f64's exact decimal string.
    let s = format!("{v}");
    Decimal::from_str(&s).unwrap_or_else(|_| {
        // Fallback: ryu-style via to_string from serde_json Number path
        Decimal::from_str(&v.to_string()).expect("f64 to Decimal")
    })
}

#[test]
fn recompute_gross_entry_bps_from_fixture_vwaps() {
    let path = fixture_path();
    assert!(path.is_file(), "fixture missing at {}", path.display());
    let raw = std::fs::read_to_string(&path).expect("read fixture");
    let file: FixtureFile = serde_json::from_str(&raw).expect("parse fixture json");
    assert!(!file.rows.is_empty(), "fixture has no rows");

    let max_err = Decimal::from_str(MAX_ABS_ERR_BPS).unwrap();
    let mut checked = 0usize;
    let mut max_seen = Decimal::ZERO;

    for (i, row) in file.rows.iter().enumerate() {
        // Prefer complete two-leg fills; still recompute whenever VWAPs are positive.
        if row.sell_bid_vwap <= 0.0 || row.buy_ask_vwap <= 0.0 {
            continue;
        }
        if let (Some(false), _) | (_, Some(false)) = (row.sell_complete, row.buy_complete) {
            // Incomplete depth rows may still have VWAP fields; skip if either leg incomplete.
            continue;
        }

        let sell = decimal_from_f64_display(row.sell_bid_vwap);
        let buy = decimal_from_f64_display(row.buy_ask_vwap);
        let baseline = decimal_from_f64_display(row.gross_entry_bps);
        let computed = gross_entry_bps(sell, buy).unwrap_or_else(|e| {
            panic!(
                "row {i} {} {}→{} size={}: {e}",
                row.ticker, row.sell_venue, row.buy_venue, row.size_usd
            )
        });

        let err = (computed - baseline).abs();
        if err > max_seen {
            max_seen = err;
        }
        assert!(
            within_bps_tolerance(computed, baseline, max_err),
            "row {i} {} {}→{} size={}: computed={computed} baseline={baseline} abs_err={err} > {max_err}",
            row.ticker,
            row.sell_venue,
            row.buy_venue,
            row.size_usd
        );
        checked += 1;
    }

    assert!(checked > 0, "no rows checked — fixture filter too strict?");
    // Sanity: we should cover a large portion of the matrix.
    assert!(
        checked >= 100,
        "expected at least 100 complete rows, got {checked}; max_err_seen={max_seen}"
    );
}

#[test]
fn fixture_gross_formula_identity_sample() {
    // Spot-check first known NVDA HL→GRVT $1k row from research baseline.
    // gross = (208.18 / 208.16 - 1) * 10000
    let sell = Decimal::from_str("208.18").unwrap();
    let buy = Decimal::from_str("208.16").unwrap();
    let g = gross_entry_bps(sell, buy).unwrap();
    let baseline = Decimal::from_str("0.9607993850879737").unwrap();
    let max_err = Decimal::from_str(MAX_ABS_ERR_BPS).unwrap();
    assert!(
        within_bps_tolerance(g, baseline, max_err),
        "sample gross {g} vs {baseline}"
    );
}

#[test]
fn does_not_depend_on_stale_flag_or_decision() {
    // Compile-time / structural guarantee: FixtureRow has no required stale_flag/decision.
    // Runtime: parse succeeds even if we strip those keys from a minimal row.
    let minimal = r#"{
      "rows": [{
        "ticker": "NVDA",
        "sell_venue": "Hyperliquid xyz",
        "buy_venue": "GRVT",
        "size_usd": 1000,
        "sell_bid_vwap": 208.18,
        "buy_ask_vwap": 208.16,
        "gross_entry_bps": 0.9607993850879737
      }]
    }"#;
    let file: FixtureFile =
        serde_json::from_str(minimal).expect("minimal row without stale/decision");
    let row = &file.rows[0];
    let g = gross_entry_bps(
        decimal_from_f64_display(row.sell_bid_vwap),
        decimal_from_f64_display(row.buy_ask_vwap),
    )
    .unwrap();
    let baseline = decimal_from_f64_display(row.gross_entry_bps);
    let max_err = Decimal::from_str(MAX_ABS_ERR_BPS).unwrap();
    assert!(within_bps_tolerance(g, baseline, max_err));
}
