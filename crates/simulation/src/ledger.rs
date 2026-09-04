//! Simulation ledger cash components and realized PnL (V8 Section 3 / 5).
//!
//! ```text
//! sim_realized_pnl_usd
//!   = gross_closed_path_pnl_usd
//!   - fees_usd
//!   - slippage_usd
//!   - latency_adverse_usd
//!   - funding_usd
//!   - failure_recovery_usd
//! actual_realized_pnl_status = UnavailablePublicDataOnly
//! ```
//!
//! Public V8 never emits numeric actual-account PnL. Completed non-flat paths
//! are an invariant failure; incomplete / non-flat paths store no realized PnL.

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Always-on actual PnL status for public-data-only V8.
pub const ACTUAL_REALIZED_PNL_STATUS_UNAVAILABLE: &str = "UnavailablePublicDataOnly";

/// Cash components for one simulation path ledger row.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LedgerCashComponents {
    pub gross_closed_path_pnl_usd: Decimal,
    pub fees_usd: Decimal,
    pub slippage_usd: Decimal,
    /// Missing in legacy JSON. Old rows stored latency adverse cash in
    /// `funding_usd`; defaulting this field to zero preserves the old total
    /// without pretending the historical funding value can be reclassified.
    #[serde(default)]
    pub latency_adverse_usd: Decimal,
    pub funding_usd: Decimal,
    pub failure_recovery_usd: Decimal,
}

/// Section 5 simulation ledger row (string decimals for report stability).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SimulationLedgerRow {
    pub sample_id: String,
    pub opportunity_id: String,
    pub status: String,
    pub gross_pnl_usd: Option<String>,
    pub fees_usd: Option<String>,
    pub slippage_usd: Option<String>,
    /// Absent on legacy serialized rows. Their `funding_usd` value is retained
    /// verbatim because latency and real funding cannot be separated after the
    /// fact, preserving historical realized totals without unsafe reclassification.
    #[serde(default)]
    pub latency_adverse_usd: Option<String>,
    pub funding_usd: Option<String>,
    pub failure_recovery_usd: Option<String>,
    pub sim_realized_pnl_usd: Option<String>,
    pub actual_realized_pnl_status: String,
    pub flat: bool,
    pub incomplete_reason: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum LedgerError {
    /// Completed outcome that did not return to flat — hard invariant.
    #[error("completed simulation path must be flat")]
    CompletedNonFlat,
    /// Completed flat path requires cash components.
    #[error("completed flat path requires cash components")]
    MissingComponents,
    /// Incomplete path requires a reason and must not carry realized PnL.
    #[error("incomplete path requires incomplete_reason")]
    MissingIncompleteReason,
}

/// Exact Section 3 subtraction (no intermediate rounding).
pub fn sim_realized_pnl_usd(c: &LedgerCashComponents) -> Decimal {
    c.gross_closed_path_pnl_usd
        - c.fees_usd
        - c.slippage_usd
        - c.latency_adverse_usd
        - c.funding_usd
        - c.failure_recovery_usd
}

fn dec_str(d: Decimal) -> String {
    d.normalize().to_string()
}

/// Build a ledger row.
///
/// - `completed && flat` → cash components + `sim_realized_pnl_usd`
/// - `!completed` → no realized number; `incomplete_reason` required
/// - `completed && !flat` → [`LedgerError::CompletedNonFlat`]
pub fn build_simulation_ledger_row(
    sample_id: impl Into<String>,
    opportunity_id: impl Into<String>,
    completed: bool,
    flat: bool,
    components: Option<LedgerCashComponents>,
    incomplete_reason: Option<String>,
) -> Result<SimulationLedgerRow, LedgerError> {
    if completed && !flat {
        return Err(LedgerError::CompletedNonFlat);
    }

    let actual = ACTUAL_REALIZED_PNL_STATUS_UNAVAILABLE.to_string();

    if completed {
        let c = components.ok_or(LedgerError::MissingComponents)?;
        let realized = sim_realized_pnl_usd(&c);
        Ok(SimulationLedgerRow {
            sample_id: sample_id.into(),
            opportunity_id: opportunity_id.into(),
            status: "Completed".into(),
            gross_pnl_usd: Some(dec_str(c.gross_closed_path_pnl_usd)),
            fees_usd: Some(dec_str(c.fees_usd)),
            slippage_usd: Some(dec_str(c.slippage_usd)),
            latency_adverse_usd: Some(dec_str(c.latency_adverse_usd)),
            funding_usd: Some(dec_str(c.funding_usd)),
            failure_recovery_usd: Some(dec_str(c.failure_recovery_usd)),
            sim_realized_pnl_usd: Some(dec_str(realized)),
            actual_realized_pnl_status: actual,
            flat: true,
            incomplete_reason: None,
        })
    } else {
        let reason = incomplete_reason.ok_or(LedgerError::MissingIncompleteReason)?;
        Ok(SimulationLedgerRow {
            sample_id: sample_id.into(),
            opportunity_id: opportunity_id.into(),
            status: "Incomplete".into(),
            gross_pnl_usd: None,
            fees_usd: None,
            slippage_usd: None,
            latency_adverse_usd: None,
            funding_usd: None,
            failure_recovery_usd: None,
            sim_realized_pnl_usd: None,
            actual_realized_pnl_status: actual,
            flat,
            incomplete_reason: Some(reason),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn unavailable_constant() {
        assert_eq!(
            ACTUAL_REALIZED_PNL_STATUS_UNAVAILABLE,
            "UnavailablePublicDataOnly"
        );
    }

    #[test]
    fn exact_subtraction() {
        let c = LedgerCashComponents {
            gross_closed_path_pnl_usd: dec!(10.5),
            fees_usd: dec!(1.25),
            slippage_usd: dec!(0.25),
            latency_adverse_usd: dec!(0),
            funding_usd: dec!(0.5),
            failure_recovery_usd: dec!(0.5),
        };
        assert_eq!(sim_realized_pnl_usd(&c), dec!(8));
    }
}
