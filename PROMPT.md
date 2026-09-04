# Perps Arb Lab：唯一开发入口

本文件是 `C:\Users\myron\perps-arb` 的最高优先级开发提示词。当前目录就是 repo root，不得再创建一层 `perps-arb` 或 `perps-arb-lab`。

## 任务

用 Rust 构建 crypto-native 美股 Perps 的长期公开 L2 行情监控器：统一不同 venue 的合约、quote、FX 与订单簿语义，监控跨 venue 价差，做确定性 replay 和 taker-taker 模拟，并按 `Asia/Shanghai` 每日生成中文 Markdown、CSV 与 JSON 报告。

首版不交易。架构必须便于以后增加 venue、ticker、paper execution 与独立风控，但任何真实交易能力都必须另开规格并重新获得用户授权。

## 本地规范优先级

开始前必须完整读取，冲突时按以下顺序裁决：

1. 本文件 `PROMPT.md`
2. `docs/prompts/SE_Rust美股Perps套利监控器开发提示词_v6.md`
3. `docs/specs/Rust美股Perps套利监控器_规范修订_v6_2026-07-16.md`
4. `docs/prompts/SE_Rust美股Perps套利监控器开发提示词_v5.md`
5. `docs/specs/Rust美股Perps套利监控器_规范修订_v5_2026-07-16.md`
6. `docs/prompts/SE_Rust美股Perps套利监控器开发提示词_v4.md`
7. `docs/specs/Rust美股Perps套利监控器_规范修订_v4_2026-07-16.md`
8. `docs/specs/Rust美股Perps套利监控器_规范修订_v3_2026-07-16.md`
9. `docs/specs/Rust美股Perps套利监控器_可执行规格_2026-07-16.md`
10. `docs/specs/Rust美股Perps套利监控器_设计与交接_2026-07-16.md`
11. `docs/research/链上Perps与美股价差程序套利.md`
12. `docs/research/github_framework_audit_2026-07-13.md`
13. `fixtures/2026-07-13/monitor_reproduction_config_2026-07-13.json` 及同目录全部 CSV/JSON 基线。

`docs/prompts` 中 v1–v3 只保留为审计轨迹，不得覆盖 v4–v6 已修订的规则。

## 路径规则

旧提示词中的 `C:\Fan\obsidian\moshuishapaozi\...` 是来源 Vault 的历史路径。在本 repo 内实施时，不再依赖这些绝对路径：

- 提示词使用 `docs/prompts/`。
- 规范和设计使用 `docs/specs/`。
- 研究报告和来源审计使用 `docs/research/`。
- 2026-07-13 CSV/JSON 快照使用 `fixtures/2026-07-13/`。

如果旧文件的绝对路径与上述本地映射冲突，以本文件的本地映射为准；产品与公式内容仍按 v6→v5→v4 的优先级继承。

## 固定产品范围

M0 venue：

```text
Hyperliquid xyz
Lighter Standard
GRVT
Extended direct API
```

M0 ticker：

```text
NVDA
TSLA
MSFT
MU
SNDK
CRCL
```

M0 pair：

```text
Hyperliquid xyz ↔ Lighter Standard
Hyperliquid xyz ↔ GRVT
Hyperliquid xyz ↔ Extended direct API
GRVT ↔ Lighter Standard
```

每个支持组合计算两个方向和 `$1K / $5K / $10K / $50K` 四档。未同时挂牌或 registry 不合格的组合为 `Unsupported`，不进入状态数和 coverage 分母。

```text
M0：工程完成——公开行情、规范化、本地 L2、RawEventLog、replay、taker-taker 模拟、RiskGate、日报
M1：数据合格——只使用 CostModel activation 后的独立 evaluation window
M2：另开任务——queue-aware maker-taker 与 paper execution
Live：不属于本 repo 当前规格
```

Injective 与 maker-taker 不阻塞 M0。

## 绝对安全边界

- 不创建 `app-live`、`live` feature、真实 execution adapter、认证、签名、私有账户流或真实订单路径。
- 不读取、请求或保存 API key、私钥、助记词、账户权限或提现权限。
- `ExecutionPort` 只有 `NullExecution` 与 `SimExecution`；monitor 只能链接 `NullExecution`。
- 不运行第三方套利机器人，不对 Variational 做 bot。
- 任一合约、FX、时钟、订单簿、费率、存储或版本语义不确定时 fail closed。
- M1 没有通过时不得输出 `Candidate For Paper`，更不得声称可实盘。

## 不得重新猜测的核心设计

- 事件驱动的 Rust Cargo workspace 模块化单体；每个订单簿由 supervised Tokio actor 独占。
- 新 venue 只通过 adapter、capability、registry、config 和 fixture 扩展；新 ticker 只通过版本化 registry、两端映射与显式 allowlist。
- 单一 ingress coordinator 分配 `ingest_seq + UTC wall time + run-relative monotonic time`；RawEventLog fsync 后才能发布。
- as-of join 不读未来；25ms timer 维护 stale/边界但不虚增严格状态。
- 固定 10–70 派生阶段、完整 DerivedBatch、确定 batch 内排序与 `domain_order`。
- target bucket 必须按两端累计 L2 深度求最大共同 canonical lot，不能用 BBO 直接估算最终本金；预算绑定前深度耗尽为 `InsufficientDepth`。
- 唯一成本观测是 v5 定义的 `cost_observation_bps`；direction 进入 DataCohort。
- calibration sample 与机会 threshold 解耦；前 100,000 个 eligible intent 必须全部 completed，不能跳过 incomplete 补位。
- simulation/fill/PnL 参数属于 structural policy；coverage、margin、计数等属于 evaluation policy；交叉字段 structural 优先。
- CostModel activation 使用 transactional outbox、RawEventLog idempotency key 和启动恢复扫描。
- DerivedBatch 除逐事件 key 外必须保存整批 `event_count + ordered_batch_hash + stage_complete`，事件、manifest、checkpoint 和可选 outbox 同事务。
- run 内使用 monotonic；跨 run 使用去重叠的 UTC 半开区间并集。
- 日报按 Asia/Shanghai，市场 session 按 America/New_York，并使用版本化 NYSE 日历。

公式、ID、lifecycle、snapshot/delta 恢复、coverage、崩溃协议和验收门以 v6/v5/v4 规格全文为准，不要仅凭本节摘要实现。

## 开始工作时

1. 确认当前目录就是 repo root，检查现有文件和 Git 状态，保护用户已有内容。
2. 逐份读完上述规范和 fixture，先列出约束矩阵。
3. 联网核验实施当日的官方公开 endpoint、SDK、费率、合约元数据、交易状态、FX 来源和 NYSE 日历；记录 URL、检索日期、版本与哈希。旧快照只做公式回归。
4. 先生成一份具体到 crate、文件、测试、迁移和验收命令的实施计划，不重新询问本文已确定的产品选择。
5. 用户确认计划后，按测试驱动逐阶段实现：先失败测试，再最小代码，再阶段验证。
6. 完成前运行 format、lint、全量 test、故障恢复、replay semantic hash、日报 fixture、依赖图和 no-live 源码扫描，并展示真实输出。

最终交付必须是可构建、可测试、可 replay 的 Rust workspace，以及四个 public adapter、ReferenceFxAdapter、instrument registry、actor L2、ingress/raw/derived 存储、四档累计深度 VWAP、唯一成本模型、独立 evaluation、RiskGate、中文日报、ADR、README、运行手册和 M0 验收证据。

不要创建真实交易入口，不要下单，不要把监控价差等同于可实现利润。
