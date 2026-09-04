//! CSV renderers for opportunities and venue health.

use crate::daily::{OpportunityRow, VenueHealthRow};

/// Header + rows for `opportunities.csv`.
pub fn render_opportunities_csv(rows: &[OpportunityRow]) -> String {
    let mut out = String::from(
        "opportunity_id,root_opportunity_id,pair_id,ticker,direction,target_bucket_usd,session_class,report_date_shanghai,duration_ms,gross_entry_bps,full_cost_bps,executable_net_bps,net_margin_bps,notional_usd,phase,source_age_a_ms,source_age_b_ms,leg_skew_ms,feed_trust,stale_gap_reason\n",
    );
    for r in rows {
        out.push_str(&format!(
            "{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{}\n",
            esc(&r.opportunity_id),
            esc(&r.root_opportunity_id),
            esc(&r.pair_id),
            esc(&r.ticker),
            esc(&r.direction),
            r.target_bucket_usd,
            esc(&r.session_class),
            esc(&r.report_date_shanghai),
            r.duration_ms,
            r.gross_entry_bps,
            r.full_cost_bps,
            r.executable_net_bps,
            r.net_margin_bps,
            r.notional_usd,
            esc(&r.phase),
            esc(&r.source_age_a_ms),
            esc(&r.source_age_b_ms),
            esc(&r.leg_skew_ms),
            esc(&r.feed_trust),
            esc(&r.stale_gap_reason),
        ));
    }
    out
}

/// Header + rows for `venue_health.csv`.
pub fn render_venue_health_csv(rows: &[VenueHealthRow]) -> String {
    let mut out = String::from(
        "venue,status,stale_count,gap_count,reconnect_count,rebuild_success,rebuild_attempt,max_source_age_ms,valid_time_ratio\n",
    );
    for r in rows {
        out.push_str(&format!(
            "{},{},{},{},{},{},{},{},{}\n",
            esc(&r.venue),
            esc(&r.status),
            r.stale_count,
            r.gap_count,
            r.reconnect_count,
            r.rebuild_success,
            r.rebuild_attempt,
            r.max_source_age_ms,
            r.valid_time_ratio,
        ));
    }
    out
}

fn esc(s: &str) -> String {
    if s.contains(',') || s.contains('"') || s.contains('\n') {
        format!("\"{}\"", s.replace('"', "\"\""))
    } else {
        s.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn opportunities_csv_header_and_row() {
        let rows = vec![OpportunityRow {
            opportunity_id: "opp1".into(),
            root_opportunity_id: "root1".into(),
            pair_id: "hl_lighter".into(),
            ticker: "NVDA".into(),
            direction: "SellABuyB".into(),
            target_bucket_usd: 1000,
            session_class: "regular".into(),
            report_date_shanghai: "2026-07-13".into(),
            duration_ms: 100,
            gross_entry_bps: "12.5".into(),
            full_cost_bps: "10.5".into(),
            executable_net_bps: "2.0".into(),
            net_margin_bps: "2.0".into(),
            notional_usd: "1000".into(),
            phase: opportunity_engine::LifecyclePhase::ClosedBelowThreshold
                .as_str()
                .into(),
            meets_full_cost_threshold: false,
            source_age_a_ms: "12".into(),
            source_age_b_ms: "18".into(),
            leg_skew_ms: "6".into(),
            feed_trust: "strict_usable=true".into(),
            stale_gap_reason: String::new(),
        }];
        let csv = render_opportunities_csv(&rows);
        assert!(csv.starts_with("opportunity_id,"));
        assert!(csv.contains("gross_entry_bps,full_cost_bps,executable_net_bps"));
        assert!(csv.contains("feed_trust"));
        assert!(csv.contains("NVDA"));
        assert_eq!(csv.lines().count(), 2);
    }
}
