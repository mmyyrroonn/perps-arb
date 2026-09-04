---
type: system
created: 2026-07-16
status: ready
tags: [prompt, Rust, perps, HFT, 程序化交易, 最终规范]
---
# Rust 美股 Perps 套利监控器开发提示词 v4

> [!important] 唯一实施入口
> 本文件取代 v1、v2、v3 提示词。未来开发只从本提示词开始；旧提示词只保留为设计过程记录。本任务只在用户明确提供 repo root 并要求开始开发后执行。

## 使用方式

向新的 Codex 任务发送本文件全文，并提供独立 repo 的绝对路径。该路径就是 repo root，不得再追加同名子目录。除 repo 路径外，首版产品范围、架构、安全边界、验收口径均已确定，不应重新询问。

---

## 给开发代理的提示词

请在用户给定的 repo root 创建 Rust 项目 `perps-arb-lab`，实现 crypto-native 美股 Perps 的公开行情监控、确定性 replay、taker-taker 模拟和每日中文 Markdown / CSV / JSON 报告。系统采用事件驱动的模块化单体，首版不下单，但领域边界必须允许以后增加 venue、ticker、paper execution 和独立风控；任何真实交易能力必须另开规格并重新获得用户授权。

### 1. 规范顺序

开始前完整读取下列文件，冲突时按编号靠前者优先：

1. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\Rust美股Perps套利监控器_规范修订_v4_2026-07-16.md`
2. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\Rust美股Perps套利监控器_规范修订_v3_2026-07-16.md`
3. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\Rust美股Perps套利监控器_可执行规格_2026-07-16.md`
4. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\Rust美股Perps套利监控器_设计与交接_2026-07-16.md`
5. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\链上Perps与美股价差程序套利.md`
6. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\monitor_reproduction_config_2026-07-13.json`
7. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\hft_venue_fee_latency_matrix_2026-07-13.csv`
8. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\clob_ticker_overlap_2026-07-13.csv`
9. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\perps_l2_snapshot_2026-07-13.json`
10. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\perps_pairwise_vwap_events_2026-07-13.csv`
11. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\github_framework_audit_2026-07-13.md`

动态 API、合约元数据、费率、交易状态和日历以实施时核验的官方资料为准，并保存检索日期、原始值、来源 URL、版本与哈希。2026-07-13 数据只做可复现夹具和公式基线，不能当成当前市场事实，也不能复用其中旧的 stale / decision 标签。

### 2. 固定阶段

```text
M0 工程完成：公开行情、规范化、本地 L2、监控、replay、taker-taker 模拟、风险领域模型、日报
M1 数据合格：在 M0 运行后，独立 evaluation cohort 机械通过样本、coverage、重建、持续性和净边际门
M2 paper 合格：M1 通过后，另开任务实现 queue-aware maker-taker 与 paper execution
Live：不属于本规格；必须另开安全规格、审查与明确授权
```

M0 是否完成不能依赖尚未积累的真实市场样本；M1 是否合格不能用“工程测试通过”替代。

### 3. M0 固定 universe

venue：

```text
Hyperliquid xyz
Lighter Standard
GRVT
Extended direct API
```

ticker：

```text
NVDA
TSLA
MSFT
MU
SNDK
CRCL
```

pair allowlist：

```text
Hyperliquid xyz ↔ Lighter Standard
Hyperliquid xyz ↔ GRVT
Hyperliquid xyz ↔ Extended direct API
GRVT ↔ Lighter Standard
```

每个已支持的 `pair × ticker` 同时计算两个方向和 `$1K / $5K / $10K / $50K` 四档。ticker 未在 pair 两端同时合法挂牌时标记 `Unsupported`，不伪造空订单簿，也不进入该组合的状态数和 coverage 分母。新增 venue、ticker 或 pair 必须通过 registry、capability 与配置校验后显式加入，不能自动扩张 universe。

Injective 只作为后续 adapter 候选，不阻塞 M0；maker-taker 不属于 M0。

### 4. 不可突破的安全边界

- 不创建 `app-live`、`live` Cargo feature、真实 ExecutionAdapter、认证、签名、私有账户流、资金转移或真实订单路径。
- 不读取、请求或保存 API key、私钥、助记词、交易权限或提现权限。
- `ExecutionPort` 只有 `NullExecution` 与 `SimExecution`；monitor 只能链接 `NullExecution`。
- 不运行第三方套利机器人，不对 Variational 做 bot，不把不明二进制引入 repo。
- 不用 REST 异步快照、BBO、mid、maker 必成假设或陈旧费率证明 HFT 可盈利。
- 不把观察到的价差写成可实现利润；没有独立 evaluation 合格时不得输出 `Candidate For Paper`。
- 任一合约、FX、订单簿、时钟、费用或存储语义不确定时 fail closed。

如果依赖或 SDK 会引入私有交易、签名或账户模块，必须隔离并证明 M0 的依赖图不链接这些模块；无法证明则不使用。

### 5. repo 与运行默认值

- 用户给出的绝对路径就是 repo root；不得再创建一层 `perps-arb-lab`。
- 逻辑项目名为 `perps-arb-lab`；不重命名用户目录。
- Windows 本机优先，源码、路径处理和文件格式保持 Linux 可运行。
- 外部 Windows Task Scheduler / cron / systemd 负责启动 monitor 和 report；M0 不做 Dashboard。
- 日报日期使用 `Asia/Shanghai`，市场 session 使用 `America/New_York`，持久化时间以 UTC 为基准。
- 正常审批后可下载 crates.io 依赖和维护中的官方公开 SDK；必须锁定版本。

### 6. 事件驱动模块化单体

使用 Cargo workspace，至少包含：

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

依赖只向领域核心收敛。venue adapter 负责协议与 `SequenceCursor`，不包含机会判断；opportunity engine 不依赖具体 venue crate；reporting 只读稳定的领域输出；risk 在 simulation 与 execution port 之间；storage 不决定交易语义。

每个订单簿由一个 supervised Tokio task/actor 独占状态。网络 I/O、raw log 写入可以并发，但领域 reducer 必须按本文顺序确定性执行。M0 不引入 Kafka、NATS、Redpanda 或重型 actor 框架。

新增 venue 的唯一扩展路径是实现公开 `MarketDataAdapter + SequenceContinuity + VenueCapabilities`、注册 instrument metadata、添加配置和 fixture；新增 ticker 的唯一扩展路径是增加版本化 registry 记录、两端映射和显式 pair allowlist。不能在机会引擎写 venue/ticker 特例。

### 7. 原始输入总序与两类时间

所有公开行情、FX、venue health、timer、配置和模拟输入先进入单一 ingress coordinator。coordinator 串行分配：

```text
ingest_seq: u64
receive_wall_time_utc_ns: i128
receive_monotonic_ns: u128
```

- `ingest_seq` 是全局唯一原始输入顺序与 replay tie-breaker。
- wall time 用于 source age、UTC 区间、报告日与跨系统观测。
- run-relative monotonic time 用于 run 内 duration、skew、latency 与 timeout；禁止跨 run 比较 monotonic 值。
- replay 保留原始顺序和记录时间，绝不按 source time、wall time或 venue sequence 重排。
- 在 `decision_ingest_seq=N` 处理时，只能读取 `ingest_seq≤N` 的 Book、FX、fee、health、instrument 与 config 版本。

Book、FX、fee、health、instrument/config 和 25ms monotonic timer 都触发重新评估。timer 维护 stale、边界、health 与 lifecycle，但不增加严格同步市场状态计数。

### 8. 派生事件的唯一确定序

每个 root input 固定经过：

```text
10 VenueHealth
20 BookState
30 Normalization
40 Opportunity
50 Simulation
60 Risk
70 Reporting
```

每个 stage 必须返回完整 `DerivedBatch`：

```text
root_ingest_seq
stage_code
events[]
stage_complete = true
```

batch 内按下列 tuple 升序排列：

```text
canonical_instrument_id
pair_id
direction_code          # SellA_BuyB < SellB_BuyA
target_bucket_usd       # 1000 < 5000 < 10000 < 50000
event_type_code
stable_payload_hash
```

排序后分配：

```text
derived_subseq = 0..N-1
domain_order = (root_ingest_seq, stage_code, derived_subseq)
```

一个 `DerivedEventSequencer` 是派生事件唯一持久化入口。processor/actor 不得直接写派生事件存储。M0 对同一个 root input 完成当前 stage 后才进入下一个 stage，并完成需要顺序保证的 root input 后才推进下一个。不同 actor 调度、线程数和机器上，按 `domain_order` 得到的 canonical semantic hash 必须完全相同。

### 9. instrument、价格与 FX 归一

canonical unit 固定为一股 canonical underlying。instrument registry 必填：

```text
canonical_instrument_id
venue_instrument_id
venue_price_unit = QuotePerCanonicalUnit | QuotePerContract
contract_size_canonical
contract_lot_step
canonical_quantity_scale
quote_asset
collateral_asset
share_class
instrument_type
oracle_or_index_method
corporate_action_version
metadata_version
```

```text
canonical_lot_step = contract_size_canonical × contract_lot_step

QuotePerCanonicalUnit:
  unit_price_quote = venue_price

QuotePerContract:
  unit_price_quote = venue_price / contract_size_canonical

sell_unit_price_usd = bid_unit_price_quote × quote_fx_bid
buy_unit_price_usd  = ask_unit_price_quote × quote_fx_ask
```

所有计算使用 Decimal/rational，先验证 `contract_size_canonical>0`；禁止无条件乘 multiplier，禁止先转 `f64`。

`ReferenceFxAdapter` 使用可配置的官方公开主源与备用源。实现代理在实施计划中核验 endpoint 后自行选择、写 ADR 并锁定版本，不再询问用户。每个 FX snapshot 保存 source time、receive time、bid、ask、provider/version 与 health。M0 默认 FX source age ≤250ms、pair receive skew ≤50ms；不能永久假设 USDC/USDT=USD。无健康 FX 时只保存原始簿并标记 `Unpriced`。

### 10. target USD 与共同 canonical 数量

对于 `sell venue A / buy venue B`：

```text
reference_unit_price_usd = max(
  sell_bid_unit_price_usd,
  buy_ask_unit_price_usd
)

raw_canonical_qty = target_bucket_usd / reference_unit_price_usd
```

把两端 `canonical_lot_step` 转成同一整数 scale，求两个 rational step 的最小公共可表达步长，向下取整得到 `common_canonical_qty`。再分别换算为两端 contract quantity 并验证两腿 canonical quantity 完全相等；否则该档为 `UnhedgeableLot`。

```text
actual_sell_notional_usd = sell_bid_unit_price_usd × common_canonical_qty
actual_buy_notional_usd  = buy_ask_unit_price_usd × common_canonical_qty
risk_notional_usd = max(actual_sell_notional_usd, actual_buy_notional_usd)
rounding_residual_usd = target_bucket_usd - risk_notional_usd
```

RiskGate 使用 `risk_notional_usd`。两腿 notional 都必须不超过 target bucket；若 Decimal 量化、FX 或 lot 转换导致 residual < 0，产生 `NormalizationInvariantViolation` 并 fail closed。报告必须保存 target、reference price、共同数量、两腿实际 notional、risk notional 和 residual。

### 11. ID 与跨边界 lifecycle

```text
pair_id = hash(
  canonical_instrument_id,
  min(venue_a, venue_b),
  max(venue_a, venue_b)
)

state_id = hash(
  run_id,
  canonical_instrument_id,
  pair_id,
  book_generation_a, local_version_a,
  book_generation_b, local_version_b,
  fx_version_set,
  fee_version,
  structural_config_version
)
```

四档金额和两个方向是 StateId 的派生结果，不增加严格状态数，但各自拥有 lifecycle。

```text
root_opportunity_id = hash(
  pair_id,
  direction,
  target_bucket_usd,
  original_open_state_id,
  structural_config_version
)

opportunity_id = hash(
  root_opportunity_id,
  segment_index,
  segment_open_ingest_seq,
  report_date_shanghai,
  session_class,
  cost_model_version
)
```

边界事件由 timer/config 经 ingress 产生唯一 `boundary_ingest_seq`。上海日期、NY session、结构配置或成本模型变化时：关闭旧 segment，`segment_index += 1`，以该 boundary ingest seq 作为新 segment 的 `segment_open_ingest_seq`；若价差仍满足开仓线则立即重开。保存：

```text
root_opportunity_id
segment_index
segment_open_ingest_seq
boundary_reason = ReportDate | SessionClass | Config | CostModel
```

segment 只计入其打开时的上海报告日和 session；root 只用于跨边界连续链展示，不增加机会次数。即使稳定 BookState 未变，边界后的 OpportunityId 也必须唯一。

lifecycle 规则：

- net ≥ open threshold：`Opened`。
- 后续 net ≥ close threshold：`Updated`；`close = open - 1bp`。
- 低于 close：`ClosedBelowThreshold`。
- stale、gap、unknown source time、FX/venue unhealthy：`ClosedDataInvalid`。
- 报告日/session：`ClosedBoundary` 后按上述规则重开。
- structural config/provider/fee/instrument 语义改变：`ClosedConfigChanged` 后进入新 cohort。
- 稳定价格不会仅因没有价格变化而关闭；25ms timer 根据真实 age/health 维护状态。

50/100/250/500ms 是累计 survivorship：分别统计 `duration >= threshold`，不是互斥桶。

### 12. 订单簿恢复

adapter 必须选择并实现官方语义之一：

```text
FullSnapshotNoSequence
Single { current }
Range { first, last }
PreviousCurrent { previous, current }
```

`SequenceContinuity` 由 adapter 判定，不能把所有 venue 压成单个 u64。book actor 的 mailbox 串行处理 delta、snapshot result 与 timer：

1. `Buffering` 时按 ingest seq 保存 delta。
2. snapshot 作为 mailbox 消息进入，actor 转为 `ReplayingBuffered`。
3. 丢弃不晚于 snapshot 的 delta，按官方 cursor 连续重放。
4. replay 期间的新 delta 继续排队；actor 持续 drain 并追平。
5. 只有应用到 actor 已收到的最大 ingest seq、连续性成立且不变量通过时，才在 actor 内原子切到 `Healthy`。
6. gap、乱序不可恢复、schema 错、buffer 溢出或 cursor 无法对齐时立即增加 generation 并重建。

状态至少包括 `Initializing / Buffering / Snapshotting / ReplayingBuffered / Healthy / Stale / Invalid / Rebuilding / Down`。默认：source age 250ms、receive skew 50ms、no-message stale 250ms、重连 100ms–5s、连续 30s 未恢复为 Down、重建 deadline 5s。

Hyperliquid 使用 `FullSnapshotNoSequence`；delta/gap fixture 标记 `not_applicable`，不得伪造协议能力。

### 13. as-of、严格状态与费用

只有两端订单簿、FX、合约、fee 和 health 在 `decision_ingest_seq` as-of 视图下全部有效，source age ≤250ms、receive skew ≤50ms且 source time 可验证时，才形成严格同步状态。StateId 去重；timer 不增加状态数。

费用模型必须按 venue、产品、账户层级和实施时官方公开费率版本化。M0 基线按公开默认/Standard taker 档计算，不假设 VIP。完整 taker-taker 成本包含两腿开平费用、方向正确的 bid/ask VWAP、FX、滑点与配置化延迟/失败缓冲。费率不确定时不输出净机会。

2026-07-13 夹具只回归价格、VWAP 和费用公式，绝对误差 ≤`1e-6bp`；stale、decision 和费率当前性必须由新规则与实现时官方资料重算。

### 14. DataCohort、校准与独立 evaluation

```text
data_cohort_id = hash(
  code_version,
  structural_config_version,
  instrument_metadata_version,
  fx_provider_version,
  fee_version,
  adapter_schema_versions,
  pair_id,
  target_bucket_usd,
  session_class
)
```

`cost_model_version` 和告警阈值不进入 DataCohortId，避免成本模型重置自己的训练数据。会改变价格、健康、合约、FX、费用、session 或模拟语义的配置进入 `structural_config_version`；纯报告样式不重置 cohort。

同一 DataCohortId 的前 100,000 个完整 taker-taker simulation 样本属于 calibration set。完整样本必须来自严格同步状态，并具有两腿 VWAP、完整费用、FX、模拟结果和所有必填 health 字段。达到门后用 nearest-rank p95（排序取 `ceil(0.95×N)`）冻结不可变 `cost_model_version=1`。calibration 样本不得用于 model v1 表现验证。

```text
evaluation_cohort_id = hash(data_cohort_id, cost_model_version)
```

模型冻结后的新样本才进入 evaluation cohort。模型在 evaluation 完成前保持冻结，不滚动更新。若以后重校准，创建新的 `calibration_cycle_id` 与成本模型版本，保留旧结论，新模型重新经历独立 evaluation。

冷启动开仓线：

```text
complete_roundtrip_fee
+ configured_latency_buffer_bps   # M0 默认 5bp
+ configured_failure_buffer_bps   # M0 默认 5bp
+ max(5bp, 0.5 × complete_roundtrip_fee)
```

冷启动只可输出 `Observed`。`Candidate For Paper` 必须来自模型冻结后的 evaluation cohort，且至少含 100,000 个严格状态并通过 coverage、重建、持续性和净边际门。

### 15. 跨 run coverage 与 rebuild

run 内 latency、duration、skew 使用 monotonic time；每个 run manifest 保存 `run_start_utc`、`run_start_monotonic=0` 与周期性 `(wall_utc, monotonic)` 心跳映射。

跨 run 使用 UTC 半开区间 `[start,end)`。外部 supervisor/report 配置提供：

```text
MonitorWindow { start_utc, end_utc }
PlannedStopIntervals[]
```

每个 run 区间截止于“明确 planned stop、下一 run start、MonitorWindow.end”中最早者。意外退出从最后有效心跳到该截止点为 invalid；新 run 启动必须截断旧 run invalid 区间。禁止把不同 run 的 monotonic 值相减或让区间重叠双计。

```text
eligible = union((MonitorWindow ∩ eligible_session)
                 - planned_stop
                 - unsupported)

healthy = union(所有 run 中 pair strict-healthy UTC 半开区间)

pair_valid_time_ratio = duration(healthy ∩ eligible)
                      / duration(eligible)
```

启动 5s warm-up 和计划停机不进分母；意外退出、venue/FX down、stale、gap 和 `ClockInvalid` 进分母但不进分子。wall clock 后跳、心跳映射不单调或 run 重叠无法裁决时标 `ClockInvalid`。求时长前，分子分母都归一成不重叠 UTC 半开区间并取 union。

rebuild attempt：每次 `Invalid/Stale/Down → Rebuilding` 开始；同 generation 5s 内 Healthy 为成功；超时、进程意外结束或 generation 再增加为失败；planned stop 中断为 `CancelledPlanned`，不进分母。run 结束时按下一 run start 或窗口结束的较早者结算。

每个 evaluation cohort 的 M1 机械门：

- 模型冻结后至少 100,000 个严格状态。
- `pair_valid_time_ratio ≥99.9%`。
- rebuild success 100%，p99 ≤5s。
- 每个 50/100/250/500ms 累计阈值至少 30 个 closed segment，才能估计频率。
- 扣完整成本后仍有 ≥5bp 缓冲。

不足时只能是 `Data Insufficient` 或 `Monitor Unhealthy`，不能放宽门。

### 16. RawEventLog、存储与 replay

RawEventLog 是权威输入：原始公开消息、timer/config/health 输入、run manifest、instrument/FX/fee/risk 配置快照和 adapter schema version。normalized event、BookState、OpportunityEvent、Parquet 与 SQLite 派生表都可重建。

所有输入先由 ingress coordinator 写带长度、schema version、ingest seq、payload 和 checksum 的分段 append-only log；批量 fsync 后才能发布给 book actor 与派生处理器。崩溃恢复扫描到最后有效 checksum，并截断/隔离损坏尾部。

compaction 顺序：

1. seal raw segment，记录最高 ingest seq 与 hash。
2. 生成临时 Parquet。
3. 校验行数、ingest range 与 checksum。
4. 原子 rename 为 finalized Parquet。
5. SQLite transaction 向 `partition_manifest` 注册 partition hash、range 与 source segment。
6. 未注册 finalized Parquet 只能验证后注册；重叠或失败则隔离。M0 不删除 raw segment。

SQLite 控制事务只能提交到已 fsync 的 ingest seq，并保存 `last_applied_ingest_seq`、config hash 与 raw segment hash。控制状态领先有效 raw log 时回滚最近 checkpoint 并重放。sealed raw log 是最终 replay 真值，SQLite manifest 是已采用 Parquet 的注册真值。

replay 严格按 ingest seq 输入，派生事件按 `domain_order` 输出。canonical semantic hash 包含稳定领域字段、顺序、价格、数量、状态和关联关系；排除 run/event ID、process time、文件时间与日志字段。

### 17. 日报、session 与跨边界归属

报告目录：`reports/YYYY-MM-DD/`，日期按 Asia/Shanghai 00:00–24:00。每条事件保存 UTC、上海报告日、America/New_York session date/class。使用有来源、生成日期、版本和哈希的 NYSE calendar，正确处理节假日与半日市。

session class：

```text
pre_market       04:00–09:30 ET 的交易日
regular          09:30–官方收盘 ET
post_market      官方收盘–20:00 ET
overnight_closed 20:00–次日04:00 ET，以及交易日假日的工作日时段
weekend          周六00:00–周一04:00 ET
```

输出：

```text
summary.md
opportunities.csv
venue_health.csv
simulation.json
run_manifest.json
cross_boundary_chains.json
```

每个 segment 的 PnL、duration、桶与次数只归属打开时的上海报告日和 session，不双计；root chain 另展示跨边界总持续时间。日报结论只能是：

```text
No Opportunity
Data Insufficient
Monitor Unhealthy
Candidate For Paper
```

报告必须同时披露 gross spread、两腿 VWAP、费用、FX、缓冲、net spread、共同数量、实际名义本金、数据健康、coverage、rebuild、calibration/evaluation 状态和未支持组合，不能只报“最大价差”。

### 18. 模拟风控与未来扩展边界

`OrderIntent`、双腿状态机和 `RiskGate` 是领域模型，不代表 live 授权。M0 只接 `NullExecution/SimExecution`，并在模拟中拒绝：

- 非 allowlist venue/pair/ticker。
- stale、gap、unknown source time、unhealthy FX 或 clock/storage invalid。
- 低于阈值、深度不足、`UnhedgeableLot` 或归一不变量失败。
- `risk_notional_usd>$50K`。
- 超过配置的单腿裸露本金或裸露毫秒。
- 第二腿拒绝、价格保护失败或 venue down。

所有拒绝必须生成可 replay 的 RiskEvent。未来 paper/live 只能通过新的 execution adapter crate 接入同一 `ExecutionPort` 和 RiskGate；不得绕过事件日志、风控或双腿状态机。真实限额、账户、授权、kill switch 和恢复协议必须在未来单独规格中确定。

### 19. M0 自动验收

至少用单元、属性、fixture、故障注入和集成测试证明：

- 两种 price unit、FX bid/ask、共同 canonical lot、v4 reference price 和 residual 不变量。
- Pair/State/Root/Opportunity ID 在 ticker、方向、金额、日期、session、segment 与成本模型间不冲突。
- as-of join 不读取未来 ingest seq；timer 不虚增严格状态。
- snapshot replay 期间持续 delta 无漏单、重复或错误 Healthy；各 adapter fixture 有适用性矩阵。
- stable book 跨上海日期/session 产生新 segment ID，RootOpportunityId 连续。
- calibration/evaluation 无样本重叠，成本模型冻结不改变 DataCohortId。
- 不同 actor 调度产生相同 `domain_order` 与 semantic hash。
- 两个 run 中间崩溃再重启，UTC coverage 不重叠、不双计。
- raw log 损坏尾部、未注册 Parquet、SQLite checkpoint 超前均可恢复。
- VWAP、费用与旧公式基线绝对误差 ≤`1e-6bp`；旧 stale 标签不作为断言。
- 日报/session/report boundary 无双计，结论门机械可复算。
- monitor 的依赖图与源码扫描不存在认证、签名、私有流、live feature 或真实 concrete order adapter。

任何一项未通过都不能宣称 M0 完成。M0 通过只表示可以开始采集 M1 公开数据，不表示适合 paper 或实盘。

### 20. 实施顺序与工作纪律

收到 repo root 后先检查目录和现有文件，写一份具体到文件、测试与验收命令的实施计划；不得重新询问已在本文确定的产品选择。对官方 endpoint、SDK、费率、合约元数据、交易时段和 crate 当前版本必须联网核验官方来源，并在 ADR/manifest 留证。

按测试驱动分阶段实现：

1. workspace、领域类型、Decimal、配置、单一 ingress、RawEventLog。
2. instrument registry、ReferenceFxAdapter、价格/数量归一和全部 ID。
3. 通用 book actor、SequenceCursor、health、存储和 replay。
4. Hyperliquid 与 Lighter public adapter。
5. GRVT 与 Extended public adapter。
6. DerivedEventSequencer、opportunity lifecycle、边界与 coverage。
7. taker-taker simulation、calibration/evaluation、RiskGate 和故障注入。
8. 中文日报、运行手册、M0 全量验证。
9. M0 证据通过后才启动 M1 数据采集。

每阶段先写失败测试，再写最小实现，运行相关测试后才继续；完成前运行 workspace 全量格式、lint、test、replay 与源码安全扫描，并报告真实输出。不得跳过失败测试或用说明文字代替证据。

### 21. 最终交付

- 可构建、可测试、可 replay 的 Rust Cargo workspace。
- 四个 P0 public adapter、ReferenceFxAdapter 与版本化 instrument registry。
- actor 化本地订单簿、全局 ingress、DerivedEventSequencer 和 RawEventLog。
- 四档双向 VWAP、完整费用、segment lifecycle 和 taker-taker simulation。
- DataCohort/calibration/evaluation、UTC coverage、rebuild 和 RiskGate。
- Parquet/SQLite 崩溃恢复、中文日报、配置、日历、fixture、ADR、README 与运行手册。
- M0 自动验收证据、已知缺口、Unsupported 矩阵和 M1 采集状态。

不要创建真实交易入口，不要下单，不要暗示监控结果等于可执行利润，也不要声称系统已适合实盘。

---

## 关联材料

- [[Rust美股Perps套利监控器_规范修订_v4_2026-07-16]]
- [[Rust美股Perps套利监控器_规范修订_v3_2026-07-16]]
- [[Rust美股Perps套利监控器_可执行规格_2026-07-16]]
- [[Rust美股Perps套利监控器_设计与交接_2026-07-16]]
- [[链上Perps与美股价差程序套利]]
