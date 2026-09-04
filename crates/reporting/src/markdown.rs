//! Chinese Markdown daily summary.

use crate::daily::{DailyReportInput, HealthIncidentStats, OpportunityRow, PairTickerBucketStat};
use opportunity_engine::{M1GateResult, ReportConclusion};

/// Human-readable conclusion labels (fixed English enum tokens for automation).
pub fn conclusion_label(c: ReportConclusion) -> &'static str {
    match c {
        ReportConclusion::NoOpportunity => "No Opportunity",
        ReportConclusion::DataInsufficient => "Data Insufficient",
        ReportConclusion::MonitorUnhealthy => "Monitor Unhealthy",
        ReportConclusion::CandidateForPaper => "Candidate For Paper",
    }
}

/// Render `summary.md` in Chinese; conclusion enum remains English tokens.
pub fn render_summary_md(
    input: &DailyReportInput,
    conclusion: ReportConclusion,
    gates: &M1GateResult,
) -> String {
    let label = conclusion_label(conclusion);
    let date = &input.report_date_shanghai;
    let has_threshold_opp = input
        .opportunities
        .iter()
        .any(|o| o.meets_full_cost_threshold);
    let best_net = &input.m1_inputs.best_net_margin_bps;

    let mut md = String::new();
    md.push_str(&format!("# 日报 {date}\n\n"));
    md.push_str("## 结论\n\n");
    md.push_str(&format!("**{label}**\n\n"));

    // 1
    md.push_str("## 1. 是否存在扣全成本后达阈值机会\n\n");
    if has_threshold_opp {
        md.push_str("是。观测到至少一条 lifecycle 在扣完整成本后达到阈值；最优净边际 **");
        md.push_str(&best_net.to_string());
        md.push_str(" bp**。\n\n");
    } else {
        md.push_str("否。扣全成本后无达到阈值的机会；最优净边际 **");
        md.push_str(&best_net.to_string());
        md.push_str(" bp**。\n\n");
    }

    // 2
    md.push_str("## 2. 数据是否足够\n\n");
    if gates.states_ok && gates.coverage_ok && gates.rebuild_ok && gates.survivorship_ok {
        md.push_str("是。M1 样本数、覆盖率、重建与持续性桶门均通过。\n\n");
    } else {
        md.push_str("否。具体缺口：\n\n");
        if !gates.states_ok {
            md.push_str("- 严格同步状态数不足：");
            md.push_str(&input.m1_inputs.strict_state_count.to_string());
            md.push_str("（门限 ");
            md.push_str(&input.m1_thresholds.required_state_count.to_string());
            md.push_str("）\n");
        }
        if !gates.coverage_ok {
            md.push_str("- 有效时间覆盖不足：");
            md.push_str(&input.m1_inputs.valid_time_numerator_ms.to_string());
            md.push('/');
            md.push_str(&input.m1_inputs.valid_time_denominator_ms.to_string());
            md.push_str(" ms\n");
        }
        if !gates.rebuild_ok {
            md.push_str("- 重建门未通过：success ");
            md.push_str(&input.m1_inputs.rebuild_success_count.to_string());
            md.push('/');
            md.push_str(&input.m1_inputs.rebuild_attempt_count.to_string());
            md.push_str("，p99 ");
            md.push_str(&input.m1_inputs.rebuild_p99_ms.to_string());
            md.push_str(" ms\n");
        }
        if !gates.survivorship_ok {
            md.push_str("- 持续性桶不足：>=50ms=");
            md.push_str(&input.m1_inputs.closed_segments_ge_50ms.to_string());
            md.push_str(" >=100ms=");
            md.push_str(&input.m1_inputs.closed_segments_ge_100ms.to_string());
            md.push_str(" >=250ms=");
            md.push_str(&input.m1_inputs.closed_segments_ge_250ms.to_string());
            md.push_str(" >=500ms=");
            md.push_str(&input.m1_inputs.closed_segments_ge_500ms.to_string());
            md.push_str("（每桶需 >=");
            md.push_str(
                &input
                    .m1_thresholds
                    .min_closed_segments_per_survivorship_bucket
                    .to_string(),
            );
            md.push_str("）\n");
        }
        md.push('\n');
    }

    // 3
    md.push_str("## 3. pair / ticker / bucket / session 统计\n\n");
    if input.stats.is_empty() {
        md.push_str("（无统计行）\n\n");
    } else {
        md.push_str(
            "| pair | ticker | bucket_usd | session | count | duration_ms | best_net_bps |\n",
        );
        md.push_str("|---|---|---:|---|---:|---:|---:|\n");
        for s in &input.stats {
            md.push_str(&format!(
                "| {} | {} | {} | {} | {} | {} | {} |\n",
                s.pair_id,
                s.ticker,
                s.target_bucket_usd,
                s.session_class,
                s.count,
                s.total_duration_ms,
                s.best_net_margin_bps
            ));
        }
        md.push('\n');
    }

    // 4
    md.push_str("## 4. stale / gap / 重连\n\n");
    let h: &HealthIncidentStats = &input.health_incidents;
    md.push_str("- stale 次数：");
    md.push_str(&h.stale_count.to_string());
    md.push_str("\n- gap 次数：");
    md.push_str(&h.gap_count.to_string());
    md.push_str("\n- 重连次数：");
    md.push_str(&h.reconnect_count.to_string());
    md.push_str("\n- 重建成功/尝试：");
    md.push_str(&h.rebuild_success.to_string());
    md.push('/');
    md.push_str(&h.rebuild_attempt.to_string());
    md.push_str("\n- 最大 source age：");
    md.push_str(&h.max_source_age_ms.to_string());
    md.push_str(" ms\n\n");

    // 5
    md.push_str("## 5. 模拟结果\n\n");
    let sim = &input.simulation;
    md.push_str("- 完整样本：");
    md.push_str(&sim.complete_samples.to_string());
    md.push_str("\n- 不完整样本：");
    md.push_str(&sim.incomplete_samples.to_string());
    md.push_str("\n- 成交率：");
    md.push_str(&sim.fill_rate);
    md.push_str("\n- 部分成交：");
    md.push_str(&sim.partial_fills.to_string());
    md.push_str("\n- 单腿暴露事件：");
    md.push_str(&sim.single_leg_exposure_events.to_string());
    md.push_str("\n- 模拟 PnL（bp 合计）：");
    md.push_str(&sim.total_pnl_bps);
    md.push_str("\n- 成本观察合计（bp，非 PnL）：");
    md.push_str(&sim.total_cost_observation_bps);
    md.push_str("\n- 模拟已实现 PnL（USD ledger 合计）：");
    md.push_str(&sim.total_sim_realized_pnl_usd);
    md.push_str("\n- 成本模型版本：");
    md.push_str(&sim.cost_model_version);
    md.push_str("\n- calibration 状态：");
    md.push_str(&sim.calibration_status);
    md.push_str("\n- evaluation 状态：");
    md.push_str(&sim.evaluation_status);
    md.push_str("\n\n");

    // 6
    md.push_str("## 6. 结论枚举\n\n");
    md.push('`');
    md.push_str(label);
    md.push_str("`\n\n");
    md.push_str(
        "允许结论集合：`No Opportunity` / `Data Insufficient` / `Monitor Unhealthy` / `Candidate For Paper`（后者仅当 M1 全部门通过）。\n\n",
    );

    md.push_str("## 附：M1 门控快照\n\n");
    md.push_str(&format!(
        "- states_ok: {}\n- coverage_ok: {}\n- rebuild_ok: {}\n- survivorship_ok: {}\n- margin_ok: {}\n- monitor_healthy: {}\n- all_pass: {}\n",
        gates.states_ok,
        gates.coverage_ok,
        gates.rebuild_ok,
        gates.survivorship_ok,
        gates.margin_ok,
        gates.monitor_healthy,
        gates.all_pass
    ));

    md
}

/// Aggregate simple stats from opportunity rows when caller did not supply them.
pub fn stats_from_opportunities(rows: &[OpportunityRow]) -> Vec<PairTickerBucketStat> {
    use std::collections::BTreeMap;
    #[derive(Default)]
    struct Acc {
        count: u64,
        total_duration_ms: u64,
        best_net: Option<String>,
    }
    let mut map: BTreeMap<(String, String, u64, String), Acc> = BTreeMap::new();
    for r in rows {
        let key = (
            r.pair_id.clone(),
            r.ticker.clone(),
            r.target_bucket_usd,
            r.session_class.clone(),
        );
        let acc = map.entry(key).or_default();
        acc.count += 1;
        acc.total_duration_ms = acc.total_duration_ms.saturating_add(r.duration_ms);
        match &acc.best_net {
            None => acc.best_net = Some(r.net_margin_bps.clone()),
            Some(cur) => {
                if let (Ok(a), Ok(b)) = (cur.parse::<f64>(), r.net_margin_bps.parse::<f64>()) {
                    if b > a {
                        acc.best_net = Some(r.net_margin_bps.clone());
                    }
                }
            }
        }
    }
    map.into_iter()
        .map(
            |((pair_id, ticker, target_bucket_usd, session_class), acc)| PairTickerBucketStat {
                pair_id,
                ticker,
                target_bucket_usd,
                session_class,
                count: acc.count,
                total_duration_ms: acc.total_duration_ms,
                best_net_margin_bps: acc.best_net.unwrap_or_else(|| "0".into()),
            },
        )
        .collect()
}
