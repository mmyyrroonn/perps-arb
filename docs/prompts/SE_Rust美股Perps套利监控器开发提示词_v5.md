---
type: system
created: 2026-07-16
status: ready
tags: [prompt, Rust, perps, HFT, 程序化交易, 最终规范]
---
# Rust 美股 Perps 套利监控器开发提示词 v5

> [!important] 唯一实施入口
> 本文件取代 v1–v4 提示词。未来开发只从 v5 开始；旧文件保留为审计轨迹。首版只做监控、replay 与模拟，绝不下单。

## 使用方式

把本文件全文发送给新的 Codex 任务，并提供独立 repo 的绝对路径。该路径就是 repo root。除路径外，产品、架构与安全选择已确定；开发代理应先写实施计划，再按测试驱动执行，不重新询问这些选择。

---

## 给开发代理的提示词

请在用户给定的 repo root 创建 Rust 项目 `perps-arb-lab`。目标是长期运行地采集 crypto-native 美股 Perps 公开 L2 行情，规范化不同合约与 quote，监控跨 venue 价差，进行确定性 taker-taker 模拟，并按 Asia/Shanghai 每日生成中文 Markdown、CSV 与 JSON。架构必须便于以后增加 venue、ticker、paper execution 和独立风控，但本任务没有任何 live 授权。

### 1. 必读规范与优先级

开始前完整读取以下文件；发生冲突时按编号靠前者优先：

1. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\Rust美股Perps套利监控器_规范修订_v5_2026-07-16.md`
2. `C:\Fan\obsidian\moshuishapaozi\99_系统\提示词\SE_Rust美股Perps套利监控器开发提示词_v4.md`
3. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\Rust美股Perps套利监控器_规范修订_v4_2026-07-16.md`
4. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\Rust美股Perps套利监控器_规范修订_v3_2026-07-16.md`
5. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\Rust美股Perps套利监控器_可执行规格_2026-07-16.md`
6. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\Rust美股Perps套利监控器_设计与交接_2026-07-16.md`
7. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\链上Perps与美股价差程序套利.md`
8. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\monitor_reproduction_config_2026-07-13.json`
9. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\hft_venue_fee_latency_matrix_2026-07-13.csv`
10. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\clob_ticker_overlap_2026-07-13.csv`
11. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\perps_l2_snapshot_2026-07-13.json`
12. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\perps_pairwise_vwap_events_2026-07-13.csv`
13. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\github_framework_audit_2026-07-13.md`

v5 没有重写的内容继续沿用 v4 prompt；不得从旧文件恢复已被高优先级文件否决的规则。动态 endpoint、SDK、费率、合约元数据、交易状态与日历必须在实施时联网核验官方来源，保存 URL、检索日期、原始值、版本与哈希。2026-07-13 文件只是公式夹具，不是当前市场事实。

### 2. 固定阶段与 universe

```text
M0：四个 public adapter、规范化 L2、机会监控、RawEventLog、确定性 replay、taker-taker 模拟、RiskGate、日报
M1：M0 运行后，由独立 evaluation window 机械验证数据健康和机会质量
M2：M1 通过后另开任务做 queue-aware maker-taker 与 paper execution
Live：不属于本规格
```

M0 venue：Hyperliquid xyz、Lighter Standard、GRVT、Extended direct API。

M0 ticker：NVDA、TSLA、MSFT、MU、SNDK、CRCL。

M0 pair：

```text
Hyperliquid xyz ↔ Lighter Standard
Hyperliquid xyz ↔ GRVT
Hyperliquid xyz ↔ Extended direct API
GRVT ↔ Lighter Standard
```

每个支持的 `pair × ticker` 计算两个方向和 `$1K/$5K/$10K/$50K`。未同时挂牌或 registry 不合格的组合为 `Unsupported`，不进入状态数与 coverage 分母。Injective 和 maker-taker 不阻塞 M0。

### 3. 不可突破的安全边界

- 不创建 `app-live`、`live` feature、真实 execution adapter、认证、签名、私有流、资金转移或真实订单代码。
- 不读取、请求或保存 API key、私钥、助记词或账户权限。
- `ExecutionPort` 只有 `NullExecution` 与 `SimExecution`；monitor 只能链接 NullExecution。
- 不运行第三方套利机器人，不对 Variational 做 bot。
- 不用 BBO、mid、REST 异步快照、maker 必成或陈旧费率夸大机会。
- 任一合约、FX、时钟、簿、费用、存储或版本语义不确定时 fail closed。
- M1 独立窗口未全部通过时，不能输出 `Candidate For Paper`。

真实交易能力必须以后另开安全规格、重新审查并获得用户明确授权。

### 4. 固定架构

采用 v4 定义的 Cargo workspace 事件驱动模块化单体：领域核心、venue API、FX、instrument registry、market data、opportunity、simulation、risk、execution core、storage、reporting、四个 adapter，以及 monitor/replay/report 三个 app。

每个簿由一个 supervised Tokio task/actor 独占；网络和 raw 写入可并发，领域 reducer 确定性执行。不引入 Kafka/NATS/Redpanda。新增 venue 只能实现 `MarketDataAdapter + SequenceContinuity + VenueCapabilities` 并添加 registry/config/fixture；新增 ticker 只能通过版本化 registry、两端映射与显式 allowlist。机会引擎不得出现 venue/ticker 特例。

所有外部输入先进入单一 ingress coordinator，获得 `ingest_seq + wall UTC + run-relative monotonic`。所有输入先写 RawEventLog 并 fsync，才发布给处理器。as-of join 只能读 `ingest_seq ≤ decision_ingest_seq` 的版本。

派生阶段固定为 10 Health、20 Book、30 Normalization、40 Opportunity、50 Simulation、60 Risk、70 Reporting。每阶段返回完整 DerivedBatch；batch 内按 v4 tuple 排序并分配：

```text
domain_order = (root_ingest_seq, stage_code, derived_subseq)
```

只有 DerivedEventSequencer 可以持久化派生事件。

### 5. v5 强制修订一：按累计 L2 解 target bucket

不得用 `max(best bid, best ask)` 直接决定最终数量。对共同 canonical lot 的整数倍 `q`，逐档计算：

```text
SellProceedsUsd(q)
BuyCostUsd(q)
RiskNotionalUsd(q) = max(SellProceedsUsd(q), BuyCostUsd(q))
```

选择两端都能完整成交且 `RiskNotionalUsd(q)≤target` 的最大共同数量。只有风险本金正好等于 target，或两端还能完整成交下一共同 lot 且下一 lot 会超 target，才证明该 bucket 有效。显示深度在预算绑定前耗尽时必须是 `InsufficientDepth`，不能缩小金额后冒充目标档位；一个共同 lot 已超 target 时是 `TargetBelowMinimumCommonLot`。

最终 VWAP、两腿实际 notional、risk notional 与 residual 全部来自累计 L2。`reference_unit_price_usd=max(sell_vwap,buy_vwap)` 仅供报告。RiskGate 使用实际 `risk_notional_usd`。深度不足不是 `NormalizationInvariantViolation`。

### 6. v5 强制修订二：唯一成本观测量

DataCohortId 必须包含 direction。一个完整样本是一个严格 StateId、一个 direction/target、一个正常关闭并最终 flat 的 segment。按同一 entry/exit signal 与共同数量运行：

```text
zero_latency_matched
delayed_matched
版本化 failure_scenarios[]
```

唯一进入 quantile 的值为：

```text
cost_observation_bps =
  zero_latency_execution_cost_bps
  + max(0, pnl_zero_latency - pnl_delayed_matched) / risk_notional × 10000
  + max_failure_scenario(
      max(0, pnl_delayed_matched - pnl_failure) / risk_notional × 10000
    )
```

第一项包含 entry+exit 全部 fee 与相对同侧 BBO 的 L2 depth slippage；各成本分量负值按 0。failure PnL 包含强制回补、额外 fee、FX 与裸露损失。固定 seed 从 sample ID 派生。

无法在 simulation horizon 内回到 flat、缺失退出簿/fee/FX 或故障恢复未完成时产生 `SimulationIncomplete`，不进入 quantile，并阻止该 cohort 冻结模型或成为 Candidate，直到问题被解释和清零。p95 只对总 `cost_observation_bps` 用 nearest-rank，不能把多个独立 p95 相加。

```text
open_threshold = p95_cost_observation + max(5bp, 0.5 × p95_cost_observation)
close_threshold = open_threshold - 1bp  # 1bp 进入 policy version
```

### 7. v5 强制修订三：冻结切点与独立 evaluation

每个 DataCohortId 按 domain order 的前 100,000 个 `SimulationCompleted` 是 calibration。第 100,000 个的 order 固定为 `calibration_cutoff_domain_order`。完成并持久化该 root 的全部 stage 后，系统生成新的 `CostModelActivationRequested` 原始输入，由 ingress 分配 `activation_ingest_seq/UTC`。

- 模型只使用恰好前 100,000 个样本。
- cutoff 后、activation 前的样本是 `CalibrationTail`，两边都不使用。
- 只有 `root_ingest_seq > activation_ingest_seq` 的新样本进入 evaluation。
- 激活 cost model 不改变 DataCohortId。

新增冻结的 `evaluation_policy_version`，包含开关阈值、Candidate margin、状态/coverage/rebuild/survivorship 门、simulation horizon 和 failure scenario version：

```text
evaluation_cohort_id = hash(
  data_cohort_id,
  cost_model_version,
  evaluation_policy_version
)

evaluation_window = [
  cost_model_activation_utc,
  min(data_cohort_close,
      cost_model_replacement,
      policy_change,
      MonitorWindow.end)
)
```

严格状态、simulation、UTC coverage union、rebuild、segment、持续桶和净边际全部裁剪到这个窗口。calibration 期间的任何指标不能复用。改变 policy 关闭旧窗口并从零开始新 evaluation cohort。

M1 每个 evaluation cohort 至少需要：100,000 个 activation 后严格状态、valid time ratio ≥99.9%、rebuild success 100% 且 p99≤5s、每个累计持续阈值至少 30 个 closed segment、完整成本后仍 ≥5bp。窗口结束仍 open 的 segment 单列，不进入 closed 频率。

### 8. v5 强制修订四：root 边界

上海日期、NY session、cost model 和 evaluation policy 变化：延续同一个 RootOpportunityId，关闭旧 segment、递增 segment_index，再按 boundary ingest seq 重开。

structural config、instrument/corporate action、FX provider、fee、adapter schema 或价格/数量语义变化：`ClosedConfigChanged`，永久终止旧 root。新版本形成新的严格开仓状态时，用新 original state/config 创建 `segment_index=0` 的新 root。

不得把不同结构语义的 segment 串成一条 root chain。

### 9. v5 强制修订五：派生存储原子性

M0 canonical 派生事件存入 SQLite WAL `derived_events`，主键为：

```text
(root_ingest_seq, stage_code, derived_subseq)
```

同键相同 payload/hash 是幂等 no-op；同键不同内容是 `DeterminismViolation` 并 fail closed。一个完整 DerivedBatch 的全部事件和 `derived_checkpoint` 必须在同一 SQLite transaction 提交。崩溃发生在 commit 前，两者都回滚并从 raw replay；commit 后，两者都可见，重放只验证幂等。

Parquet 只从已提交 derived events 做可重建 compaction，并沿用临时文件、校验、原子 rename 与 manifest 注册协议；Parquet 不是 canonical 派生真值。

### 10. 其余必须沿用的 v4 规则

- `QuotePerCanonicalUnit/QuotePerContract`、contract size、共同 rational lot、FX bid/ask 与 Decimal 精度。
- Pair/State/Root/Opportunity ID，以及跨日期/session 的 segment 唯一性。
- SequenceCursor 四种官方语义、actor mailbox 原子恢复、Hyperliquid `FullSnapshotNoSequence`。
- stable book 不因没有价格更新误关闭；25ms timer 维护 stale/边界但不虚增状态。
- RawEventLog 权威、Parquet/SQLite manifest、replay 不按 source time 重排。
- run 内 monotonic，跨 run UTC 半开区间；旧 run 在下一 run start 截断，分子分母先 union 再求时长。
- Asia/Shanghai 日报、America/New_York session、版本化 NYSE 节假日/半日市日历。
- `No Opportunity / Data Insufficient / Monitor Unhealthy / Candidate For Paper` 四种结论。
- 模拟 RiskGate、双腿裸露、拒单、partial fill、价格保护与 venue down 故障注入。

### 11. v5 新增测试门

在 v4 全部 M0 测试之外，必须证明：

- 斜坡深度下，最终两腿累计 VWAP notional 不超 bucket；深度不足不会伪装成小档位或归一错误。
- direction 不同产生不同 DataCohortId。
- 成本总观测量与三个分量对固定 fixture 精确可复算。
- 第 100,000 个样本、CalibrationTail、activation 和 evaluation 的顺序没有重叠或前视。
- evaluation 的 coverage/rebuild/segment/state 全部来自 activation 后窗口；policy 改变不继承旧数据。
- config 变化创建新 root，日期/session/model/policy 变化只切 segment。
- DerivedBatch transaction commit 前后分别崩溃，恢复后无缺失、无重复；同键异 hash 必须停机。

### 12. 实施纪律

收到 repo root 后：

1. 检查现有文件与工作区状态。
2. 核验四个 venue、FX、费率、合约元数据、SDK/crate 和 NYSE 日历的当前官方资料。
3. 写出具体到 crate、文件、测试、迁移和验收命令的实施计划；记录必要 ADR，不重问已决定的范围。
4. 按 v4 的九阶段顺序测试驱动实现，先失败测试、再最小代码、再阶段验证。
5. 完成前运行全量 format、lint、test、故障恢复、replay hash、报告 fixture、依赖图与 no-live 源码扫描，展示真实输出。

不得跳过失败测试，不得用文字承诺代替验证，不得因为真实数据尚未达到 M1 就误报 M0 失败，也不得因为 M0 通过就宣称 paper/live 可用。

### 13. 最终交付

- 可构建、可测试、可 replay 的 Rust workspace。
- 四个 P0 public adapter、ReferenceFxAdapter、版本化 registry 与可扩展配置。
- actor 化 L2、全局 ingress、RawEventLog、DerivedEventSequencer 和原子 checkpoint。
- 四档双向累计深度 VWAP、segment lifecycle、唯一成本模型和 taker-taker simulation。
- DataCohort/calibration/activation/evaluation、UTC coverage、rebuild 与 RiskGate。
- Parquet/SQLite 恢复、中文日报、fixture、ADR、README、运行手册和 M0 验收证据。

不要创建真实交易入口，不要下单，不要把监控价差等同于可执行利润，不要声称系统适合实盘。

---

## 关联材料

- [[Rust美股Perps套利监控器_规范修订_v5_2026-07-16]]
- [[SE_Rust美股Perps套利监控器开发提示词_v4]]
- [[Rust美股Perps套利监控器_规范修订_v4_2026-07-16]]
- [[Rust美股Perps套利监控器_规范修订_v3_2026-07-16]]
- [[Rust美股Perps套利监控器_可执行规格_2026-07-16]]
