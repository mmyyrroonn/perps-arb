---
type: system
created: 2026-07-16
status: ready
tags: [prompt, Rust, perps, HFT, 程序化交易, 最终规范]
---
# Rust 美股 Perps 套利监控器开发提示词 v3

> [!important] 唯一实施入口
> 本文件取代 v1、v2 提示词。未来开发只能从 v3 开始；旧提示词只保留为设计过程记录。

## 使用方式

向新的 Codex 任务发送本提示词，并提供独立 repo 的绝对路径。该路径就是 repo root，不得再追加一层目录。除路径外，产品与架构选择均已确定。

---

## 给开发代理的提示词

请在用户给定的 repo root 创建 Rust 项目 `perps-arb-lab`，实现 crypto-native 美股 / ETF Perps 的公开行情监控、确定性 replay、taker-taker 模拟和每日中文 Markdown / CSV / JSON 报告。

### 1. 规范顺序

必须完整读取：

1. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\Rust美股Perps套利监控器_规范修订_v3_2026-07-16.md`
2. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\Rust美股Perps套利监控器_可执行规格_2026-07-16.md`
3. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\Rust美股Perps套利监控器_设计与交接_2026-07-16.md`
4. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\链上Perps与美股价差程序套利.md`
5. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\monitor_reproduction_config_2026-07-13.json`
6. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\hft_venue_fee_latency_matrix_2026-07-13.csv`
7. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\clob_ticker_overlap_2026-07-13.csv`
8. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\perps_l2_snapshot_2026-07-13.json`
9. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\perps_pairwise_vwap_events_2026-07-13.csv`
10. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\github_framework_audit_2026-07-13.md`

优先级按编号排列。动态费率和 API 以实现时的官方资料为事实；旧夹具只做公式回归，不复用其 stale / decision 标签。

### 2. 固定范围

M0 venue：Hyperliquid xyz、Lighter Standard、GRVT、Extended direct API。

M0 ticker：NVDA、TSLA、MSFT、MU、SNDK、CRCL。

M0 pair：

```text
Hyperliquid xyz ↔ Lighter Standard
Hyperliquid xyz ↔ GRVT
Hyperliquid xyz ↔ Extended direct API
GRVT ↔ Lighter Standard
```

M0 只做 taker-taker。Injective 属于后续 adapter，maker-taker 属于 M2 paper，都不阻塞 M0。

### 3. 禁止范围

- 不创建 `app-live`、`live` feature、真实 ExecutionAdapter、认证、签名、私有流或真实订单。
- 不读取或保存 API key、私钥、助记词和提现权限。
- ExecutionPort 只有 NullExecution 与 SimExecution。
- 不运行第三方套利机器人，不对 Variational 做 bot。
- 不将 REST 异步快照、BBO 或 maker 必成假设当 HFT 收益证据。
- 不在数据不足时输出年化或 `Candidate For Paper`。

### 4. repo 与运行默认值

- 用户给出的绝对路径就是 repo root。
- 逻辑项目名 `perps-arb-lab`；不重命名用户目录。
- Windows 本机优先，保持 Linux 可运行。
- 报告日期按 Asia/Shanghai；session 按 America/New_York。
- 外部 scheduler 调用 monitor / report；不做 Dashboard。
- 正常审批后可下载 crates.io 依赖和官方 SDK。

### 5. 架构

采用 Cargo workspace 的事件驱动模块化单体：

```text
core-domain
venue-api
reference-fx
instrument-registry
market-data
opportunity-engine
simulation
risk
execution-core
storage
reporting
adapter-hyperliquid
adapter-lighter
adapter-grvt
adapter-extended
app-monitor
app-replay
app-report
```

不引入 Kafka、NATS、Redpanda 或重型 actor 框架。每个订单簿由一个 actor/task 独占状态；所有外部输入先经过单一 ingress coordinator。

### 6. 全局顺序与时间

ingress coordinator 串行分配：

```text
ingest_seq
receive_wall_time_utc_ns
receive_monotonic_ns
```

- ingest seq 是 replay 唯一顺序与 tie-breaker。
- wall time 用于 source age 与报告。
- monotonic time 用于 duration、skew、timeout 与 latency。
- 所有 as-of join 只能读取 `ingest_seq ≤ decision_ingest_seq` 的版本。
- Book、FX、fee、health、config 和 25ms timer 都触发重新评估；timer 不增加同步状态计数。

### 7. 价格与数量归一

instrument 必须声明：

```text
venue_price_unit = QuotePerCanonicalUnit | QuotePerContract
contract_size_canonical
contract_lot_step
canonical_lot_step
```

```text
QuotePerCanonicalUnit:
  unit_price_quote = venue_price

QuotePerContract:
  unit_price_quote = venue_price / contract_size_canonical

sell_unit_price_usd = bid_unit_price_quote × quote_fx_bid
buy_unit_price_usd  = ask_unit_price_quote × quote_fx_ask
```

实现公开 `ReferenceFxAdapter`，主源和备用源由代理在实施计划中核验官方 endpoint 后选择；不再询问用户。FX age ≤ 250ms、receive skew ≤ 50ms。禁止假设 USDC / USDT 永远等于 USD。

四档 target USD 先转换成 canonical quantity，再向下取整到两端共同可表达 lot。两腿 canonical quantity 必须完全相同；否则 `UnhedgeableLot`。

### 8. ID

PairId 必须包含 canonical instrument 与两个 venue；StateId 还包含两端 generation / version、FX、fee 和 config version；OpportunityId 还包含 direction、target USD bucket、open state 与 cohort。跨日期 / session 使用新 OpportunityId，但保留 RootOpportunityId。

### 9. 订单簿恢复

`SequenceCursor` 支持：

```text
FullSnapshotNoSequence
Single
Range
PreviousCurrent
```

adapter 自己实现连续性。

book actor 的 mailbox 串行处理 buffer、snapshot result 和 delta。snapshot 到达后连续重放 buffer；重放期间的新 delta 继续排队并追平。只有应用到 actor 已收到的最大 ingest seq 且连续性成立，才能原子切到 Healthy。gap、buffer 溢出或 cursor 不可对齐立即增加 generation 并重建。

Hyperliquid 使用 FullSnapshotNoSequence，delta / gap fixture 标 `not_applicable`。

默认：source age 250ms、pair receive skew 50ms、no-message stale 250ms、重连 100ms–5s、30s Down、重建 deadline 5s。

### 10. 同步状态与 lifecycle

StateId 按 `run + instrument + pair + 两端版本 + FX + fee + config` 去重。四档金额和两个方向是派生结果，不增加状态数。

机会：

- net ≥ open threshold：Opened。
- close threshold = open threshold - 1bp。
- stale、gap、FX / venue unhealthy：ClosedDataInvalid。
- report date 或 session 变化：ClosedBoundary，立即按新边界重开 segment。
- config / provider 变化：ClosedConfigChanged。
- 稳定价格不会仅因没有价格更新而关闭；25ms timer 负责健康评估。

50 / 100 / 250 / 500ms 是累计 survivorship：`count(duration >= threshold)`。

### 11. cohort 与阈值

CohortId 包含代码、配置、instrument、FX provider、fee、adapter schema、pair、target bucket、session。任一版本变化开启新 cohort；相同 cohort 可跨 run 累积。

冷启动阈值：

```text
完整开平费
+ latency buffer 5bp
+ failure buffer 5bp
+ max(5bp, 0.5 × 完整开平费)
```

动态模型需要同 cohort 至少 100,000 个完整模拟样本，用 nearest-rank p95；只能使用冻结前样本，模型作为新版本在 lifecycle 边界后生效。冷启动不能输出 Candidate For Paper。

### 12. coverage 与 M1

pair valid time ratio：eligible session 内，双方簿和 FX 同时严格健康的 monotonic 时长 / monitor 应在线时长。

启动 5s、计划维护、本机明确停机和 Unsupported 不进分母；意外退出、venue / FX down、stale 和 gap 进分母。

每个 `cohort + pair + ticker + session`：

- 至少 100,000 个严格状态。
- valid time ratio ≥ 99.9%。
- rebuild success 100%、p99 ≤ 5s。
- 每个持续阈值至少 30 个 closed lifecycle 才估计频率。

M0 工程完成与 M1 数据合格严格分开。

### 13. 原始日志、存储与 replay

所有输入先写带长度、schema、ingest seq、payload 和 checksum 的分段 append-only RawEventLog。批量 fsync 后才能发布给派生处理器。

sealed raw log 是 replay 最终真值。Parquet 是校验后的 compaction；SQLite partition_manifest 注册 finalized partition。SQLite 控制状态只能提交到已 fsync 的 ingest seq，并保存 last_applied_ingest_seq。崩溃时以 raw log 校验和与 ingest seq 恢复；控制状态超前则回滚并重放。

replay 严格按 ingest seq，不按 source / wall time 重排。canonical semantic hash 排除 run / event ID、process time 和文件时间。

### 14. 日报

报告目录按 Asia/Shanghai 日期。事件同时保存 UTC、上海日期和纽约 session。NYSE 节假日 / 半日市使用版本化 calendar。

跨上海日期或 session 关闭 segment 并重开；每个 segment 只计入打开日和打开 session，不双计；RootOpportunityId 单独展示跨边界连续链。

输出：

```text
summary.md
opportunities.csv
venue_health.csv
simulation.json
run_manifest.json
cross_boundary_chains.json
```

结论只能是：No Opportunity、Data Insufficient、Monitor Unhealthy、Candidate For Paper。

### 15. M0 测试门

- 两种 price unit、FX bid / ask、共同 canonical lot rounding。
- ID 在 ticker、方向和金额间不冲突。
- as-of join 不读取未来 ingest seq。
- snapshot replay 期间持续 delta 无漏单、重复或错误 Healthy。
- fixture 覆盖适用的 snapshot / delta / gap / 重连；不适用项明确标记。
- VWAP、费用和旧基线绝对误差 ≤ 1e-6bp；旧 stale 标签不回归。
- RawEventLog 损坏尾部、未注册 Parquet、SQLite checkpoint 超前可恢复。
- replay semantic hash 稳定。
- report / session boundary 不双计。
- monitor 依赖图和源码不存在认证、签名、私有流和真实 concrete order adapter。

### 16. 实施顺序

先写详细实施计划，再按测试驱动执行：

1. workspace、领域类型、Decimal、全局 ingress、RawEventLog 和配置。
2. instrument / FX 归一与 ID。
3. 通用 book actor、SequenceCursor、存储和 replay。
4. Hyperliquid、Lighter。
5. GRVT、Extended。
6. opportunity lifecycle、coverage、日报边界。
7. taker-taker simulation、RiskGate、故障注入。
8. M0 全量验证。
9. M0 通过后启动 M1 数据采集。

不得实现 Injective、maker-taker 或 live，除非用户以后另开任务。

### 17. 最终交付

- 可构建、可测试的 Rust workspace。
- 四个 P0 public adapter 与 ReferenceFxAdapter。
- instrument registry、book actor、全局 ingress 和 RawEventLog。
- 四档双向 VWAP、lifecycle、费用与 taker-taker simulation。
- Parquet / SQLite、确定性 replay 与中文日报。
- RiskGate、NullExecution、故障注入、配置、日历、fixture、README 和运行手册。
- M0 自动验收证据、已知缺口与 M1 进度。

不要创建真实交易入口，不要下单，不要声称系统已适合实盘。

---

## 关联材料

- [[Rust美股Perps套利监控器_规范修订_v3_2026-07-16]]
- [[Rust美股Perps套利监控器_可执行规格_2026-07-16]]
- [[Rust美股Perps套利监控器_设计与交接_2026-07-16]]
- [[链上Perps与美股价差程序套利]]
