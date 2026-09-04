---
type: system
created: 2026-07-16
status: ready
tags: [prompt, Rust, perps, HFT, 程序化交易, 最终规范]
---
# Rust 美股 Perps 套利监控器开发提示词 v6

> [!important] 唯一实施入口
> 本文件取代 v1–v5 提示词。未来只使用 v6；旧文件保留为审计轨迹。首版只做公开行情监控、确定性 replay 和模拟，绝不下单。

## 使用方式

将本文件全文发送给新的 Codex 任务，并提供独立 repo 的绝对路径。该路径就是 repo root，不得再追加同名目录。产品与架构选择已经确定；开发代理先写实施计划，再测试驱动执行。

---

## 给开发代理的提示词

请在用户给定的 repo root 创建 Rust 项目 `perps-arb-lab`，实现 crypto-native 美股 Perps 的长期公开 L2 监控、跨 venue 规范化价差检测、taker-taker 模拟、确定性 replay，以及按 Asia/Shanghai 输出的中文 Markdown/CSV/JSON 日报。架构采用事件驱动模块化单体，支持以后增加 venue、ticker、paper execution 与独立风控；本任务没有 live 权限。

### 1. 必读顺序

完整读取下列文件，冲突时靠前者优先：

1. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\Rust美股Perps套利监控器_规范修订_v6_2026-07-16.md`
2. `C:\Fan\obsidian\moshuishapaozi\99_系统\提示词\SE_Rust美股Perps套利监控器开发提示词_v5.md`
3. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\Rust美股Perps套利监控器_规范修订_v5_2026-07-16.md`
4. `C:\Fan\obsidian\moshuishapaozi\99_系统\提示词\SE_Rust美股Perps套利监控器开发提示词_v4.md`
5. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\Rust美股Perps套利监控器_规范修订_v4_2026-07-16.md`
6. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\Rust美股Perps套利监控器_规范修订_v3_2026-07-16.md`
7. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\Rust美股Perps套利监控器_可执行规格_2026-07-16.md`
8. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\Rust美股Perps套利监控器_设计与交接_2026-07-16.md`
9. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\链上Perps与美股价差程序套利.md`
10. 同目录的 `monitor_reproduction_config_2026-07-13.json`、fee/latency matrix、ticker overlap、L2 snapshot、pairwise VWAP events 与 GitHub framework audit。

v6 未改写的内容继续沿用 v5，再沿用 v4。实施时必须联网核验官方 endpoint、SDK、费率、合约元数据、交易状态和 NYSE 日历，并保存来源、日期、版本与哈希。旧快照只做公式 fixture。

### 2. 固定范围与安全边界

M0 venue：Hyperliquid xyz、Lighter Standard、GRVT、Extended direct API。

M0 ticker：NVDA、TSLA、MSFT、MU、SNDK、CRCL。

M0 pair：Hyperliquid↔Lighter、Hyperliquid↔GRVT、Hyperliquid↔Extended、GRVT↔Lighter；每个支持组合计算两个方向和 `$1K/$5K/$10K/$50K`。

M0 是公开行情、规范化、本地 L2、RawEventLog、确定性派生/replay、taker-taker 模拟、RiskGate 与日报。M1 是 activation 后独立 evaluation 数据门。M2 才可能另开任务做 maker-taker/paper。Injective 不阻塞 M0。

绝对禁止：`app-live`、live feature、真实 execution adapter、认证、签名、私有账户流、密钥、资金转移和真实订单。ExecutionPort 只有 NullExecution/SimExecution，monitor 只能链接 NullExecution。任一数据、版本、时钟、存储或合约语义不确定时 fail closed。

### 3. 必须保留的 v4/v5 核心

- Cargo workspace 的事件驱动模块化单体；每个簿由 supervised Tokio actor 独占。
- 新 venue 只通过 adapter/capability/registry/config/fixture 扩展；新 ticker 只通过版本化 registry、两端映射和显式 allowlist。
- 单一 ingress coordinator 分配 `ingest_seq + UTC wall + run-relative monotonic`；RawEventLog fsync 后才能发布。
- as-of join 不读未来；25ms timer 不虚增严格状态。
- 固定 10–70 派生阶段、完整 DerivedBatch、确定 batch 内排序与 `domain_order`。
- 两种 price unit、contract size、FX bid/ask、共同 rational lot 与 Decimal。
- target bucket 按两端累计 L2 函数求最大共同 lot；实际 VWAP notional 不超 bucket。预算绑定前深度耗尽为 `InsufficientDepth`，不能缩量冒充档位。
- Pair/State/Root/Opportunity ID、边界 ingest seq 与 segment 唯一性。
- 日期/session/model/policy 只切 segment；structural/instrument/FX/fee/adapter schema 终止旧 root。
- SequenceCursor 四种语义、actor mailbox 原子恢复、Hyperliquid FullSnapshotNoSequence。
- 唯一 `cost_observation_bps`：zero-latency execution cost + latency adverse + worst failure recovery；方向进入 DataCohort。
- calibration、CostModel activation 与 evaluation window 完全隔离；evaluation 的状态、coverage、rebuild、segment 和净边际全部裁剪到 activation 后。
- run 内 monotonic，跨 run UTC 半开区间并集；旧 run 在下一 run start 截断，绝不双计。
- RawEventLog 权威，Parquet 可重建，SQLite WAL/manifest/checkpoint 有明确崩溃协议。
- 日报日期 Asia/Shanghai、session America/New_York、版本化 NYSE 节假日/半日市日历。

### 4. v6 强制规则：calibration 与机会阈值解耦

每个严格 StateId 的每个 `direction × target_bucket` 最多创建一个 `SimulationSampleIntent`。sample ID 包含 DataCohort、StateId、方向、金额和 structural simulation policy hash；创建顺序使用 domain order。

sample 是否产生与 open/close threshold 无关。entry 是当前严格状态；exit 固定为 `entry_monotonic + simulation_horizon` 后、`exit_lookup_tolerance` 内第一个严格 as-of 状态。zero-latency、delayed 和固定 failure scenarios 使用同一 entry/exit、共同数量和版本，所有路径最终必须 flat。

只有距已知 session boundary、planned stop 和 MonitorWindow end 足够远、且 sizing/fee/FX/clock/storage 全健康的 intent 才是 CalibrationEligible。结果只能为 Completed 或 Incomplete。

同一 DataCohort 按 sample order 取前 100,000 个 intent；必须全部 Completed，不能跳过 incomplete 再用第 100,001 个补位。任一 incomplete 使该 calibration cycle 永久失败；修复必须产生新 code/structural version 和新 DataCohort。cutoff 后到 activation 前的 intent 是 CalibrationTail。

### 5. v6 强制规则：policy 分类唯一

凡改变 sample、fill、PnL 或成本观测的字段都进入 `structural_simulation_policy_hash` 和 `structural_config_version`：simulation horizon、exit tolerance、venue latency、fill model、failure scenario set、recovery、price protection、seed rule、cost formula。任一变化终止旧 DataCohort/evaluation/root，创建新 root 与 calibration。

evaluation policy 只包含不改变 sample/PnL 的门：open formula、hysteresis、Candidate margin、状态数、coverage、rebuild、survivorship 和最小 closed segment。改变这些字段只切新 evaluation cohort 与 segment，不继承旧指标。一个字段若同时影响两类，structural 优先。

### 6. v6 强制规则：activation transactional outbox

100,000 个固定 intent 全部 Completed 后，按 v6 公式生成稳定 `activation_request_id`。完成最后一个必要 outcome 的 stage 70 时，在同一 SQLite transaction 内提交 DerivedBatch、checkpoint 和 `activation_outbox(Pending)`。

dispatcher 把 outbox 交给单一 ingress；activation raw input 携带 request ID。ingress 通过持久化 idempotency mapping 去重：已有 mapping 返回原 ingest seq；没有则写 RawEventLog 并 fsync，随后写 `request_id→ingest_seq/raw_location` 并标 Delivered。

启动时必须先扫描有效 raw log 重建 idempotency，再启动 outbox。这样即使崩溃在 SQLite commit、raw fsync、mapping 或 Delivered 标记之间，也只有一个有效 activation ingest seq。相同 request ID 不同 payload 是 DeterminismViolation；CostModel reducer 同样按 request ID 幂等。

### 7. v6 强制规则：整批派生完整性

除逐事件主键 `(root_ingest_seq,stage_code,derived_subseq)` 外，必须原子保存 `derived_batches` manifest：

```text
(root_ingest_seq, stage_code) PRIMARY KEY
event_count
first_subseq
last_subseq
ordered_batch_hash
stage_complete
derived_schema_version
```

零事件 batch 也写 `event_count=0, stage_complete=true`。事件、batch manifest、checkpoint 和可选 outbox 在同一事务提交。

replay 先在内存生成完整 batch。已有 manifest 时，只有 event_count、ordered hash、complete 与 schema 全相同才可幂等 no-op；少尾事件、多事件、重排、payload/schema 变化都必须 DeterminismViolation，不能补写、保留旧尾部或推进 checkpoint。

### 8. 新增自动验收

除 v4/v5 全部测试，还必须证明：

- threshold 改变不会改变同一 structural policy 的 calibration sample ID 集。
- simulation horizon/failure/fill 改变会开新 DataCohort/root；coverage/min-margin 改变只切 evaluation。
- 100,000 个 intent 中一个 incomplete 会失败，绝不补位。
- 分别在 outbox commit 前后、raw fsync 后、mapping 后崩溃，恢复都只有一个 activation request/ingest seq。
- replay 少一条、多一条、调序、改 payload 都会失败；零事件 batch 可幂等验证。
- v5 累计深度本金、独立 evaluation window、v4 ID/派生顺序/跨-run union/no-live 全部回归通过。

### 9. 开始实施时

先检查 repo，再核验当前官方资料，写一份具体到 crate、文件、测试、迁移和验收命令的计划，不重问已决定的产品范围。按测试驱动逐阶段实施；完成前运行 format、lint、全量 test、故障恢复、replay hash、日报 fixture、依赖图与 no-live 源码扫描，并展示真实输出。

最终交付是可构建、可测试、可 replay 的 Rust workspace、四个 public adapter、FX/registry、actor L2、ingress/raw/derived 存储、四档累计深度 VWAP、唯一成本模型、独立 evaluation、RiskGate、中文日报、ADR、README、运行手册和 M0 验收证据。

不要创建真实交易入口，不要下单，不要把监控价差等同于利润，不要声称系统适合 paper 或实盘。

---

## 关联材料

- [[Rust美股Perps套利监控器_规范修订_v6_2026-07-16]]
- [[SE_Rust美股Perps套利监控器开发提示词_v5]]
- [[Rust美股Perps套利监控器_规范修订_v5_2026-07-16]]
- [[SE_Rust美股Perps套利监控器开发提示词_v4]]
