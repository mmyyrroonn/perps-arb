# 继续工作入口（2026-09-04）

仓库目录：`C:\Users\myron\perps-arb`。

本次整理将 `codex/paper-mvp` 的已有开发进度收拢到本地 `main`，包括此前未提交的 13 个文件，以及合并审查发现的跨 scope 误退出修复。工作范围仍是公开行情监控和 paper simulation。

## 先读这些文件

- [开发入口](../PROMPT.md)：仓库结构和工作边界。
- [当前 paper MVP 设计](superpowers/specs/2026-07-22-perps-arb-paper-simulation-mvp-design.md)：本阶段的产品契约，覆盖旧 M0 文档中已被替代的内容。

历史审查和实施记录保存在本地的 `docs/reviews/`、`docs/superpowers/plans/`，不随主代码提交。历史 N-P3 待办为 F29、F31、F37、F38、F40、F42、F45；继续处理前应重新核对代码现状。

## 本次保留和修正的行为

- 10k candidate 净边际必须大于 0.5 bp；当前配置另预留 5 bp 的 latency/recovery 成本。
- 持仓方向的机会失效后触发 reduce-only 退出。仅对本次 batch 涉及的 ticker/pair 判断边际，无关行情不会误平仓；max-hold 检查仍保留。
- 当前 `max_hold_ms` 为 30 秒。退出重试不回查已完成的 FX 查询下限之前的时间。
- 停止时处理最后的 ingress，区分控制事件和真实数据，并拒绝跨过退出 grace deadline 的真实数据。

## 下次继续的重点

工程测试通过不等于策略收益已经得到验证。接下来需要重新取得完整的公开数据 paper 样本，核对结束状态、资金对账、残余敞口，再拆分手续费、正常退出和单腿恢复对 PnL 的影响。历史短样本在 `artifacts/local-paper-30s-r5/paper-run.json`，只供追查旧问题。

公开行情运行前重新核对当日 venue 状态、合约、费率和配置。历史 N-P3 项目继续作为单独待办，本次未展开。

仅检查本地配置可运行：

```powershell
Set-Location 'C:\Users\myron\perps-arb'
cargo run -p app-monitor -- --dry-run --config config
```

完整离线验收入口为 `scripts/acceptance_paper_mvp.ps1 -OfflineOnly`，要求工作区干净。本次合并前测试日志和原始改动备份位于 `artifacts/merge-2026-09-04/`；合并结果的验收证据位于 `artifacts/paper-mvp-acceptance/`，均为本地 gitignored 文件。

Git 只维护 `main` 对应的主工作目录。源码、配置、CI、测试及其 golden fixtures、当前规格和运行说明继续跟踪；日志、数据库、验收记录、开发过程记录和旧脚本由 `.gitignore` 排除。测试 fixture 中明确版本化的数据库和事件样本保留，不作为运行垃圾清理。
