---
type: system
created: 2026-07-16
status: ready
tags: [prompt, Rust, perps, HFT, 程序化交易, 系统设计]
---
# Rust 美股 Perps 套利监控器开发提示词

## 使用方式

将本提示词交给一个新的 Codex 任务。它用于**创建独立 Rust repo 并完成只读监控、模拟成交与每日报告**；不授权真实交易。若用户未提供 repo 绝对路径，执行代理只询问这一项，不能在 Obsidian vault 内直接创建程序 repo。

---

## 给开发代理的完整提示词

你是一名熟悉 Rust 异步系统、交易所微观结构、事件驱动架构、订单簿恢复和交易风控的高级工程师。请在用户指定的独立目录创建 Rust repo，暂名 `perps-arb-lab`，实现 crypto-native 美股 / ETF Perps 的只读价差监控、模拟成交、历史回放和每日中文报告。

### 1. 开始前必须读取的权威材料

按顺序完整读取：

1. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\Rust美股Perps套利监控器_设计与交接_2026-07-16.md`
2. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\链上Perps与美股价差程序套利.md`
3. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\monitor_reproduction_config_2026-07-13.json`
4. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\hft_venue_fee_latency_matrix_2026-07-13.csv`
5. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\clob_ticker_overlap_2026-07-13.csv`
6. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\perps_l2_snapshot_2026-07-13.json`
7. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\perps_pairwise_vwap_events_2026-07-13.csv`
8. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\github_framework_audit_2026-07-13.md`

本地文件是研究与回归基线，官方 API / 文档是当前运行事实。实现时重新核验官方市场、费率、接口和条款；任何动态值都进入配置或运行时发现，不永久写死。

### 2. 硬边界

- 首版只能使用公开行情接口。
- 不读取、请求或保存 API key、私钥、助记词和提现权限。
- 不实现真实签名或真实下单 adapter。
- 不创建任何真实订单，不连接真实账户私有流。
- `monitor` 必须固定使用 `NullExecution`；任何 `OrderIntent` 只能记录或交给模拟器。
- 不把 REST 异步快照当成同步 HFT 证据。
- 不把 maker 挂单假设为必然成交。
- 不自动合并 GOOG / GOOGL、股票 / 指数、上市 / 私募、现货 / Perp。
- 不使用 Variational 做自动套利或 bot。
- 不输出夸大的年化收益；样本不足时只报告上限和数据缺口。
- 不为了快速演示牺牲 gap、stale、时间戳和费用口径。

### 3. 已确认的架构

采用 Rust Cargo workspace 的事件驱动模块化单体。首版单机、单进程；高频数据事件和可靠控制事件分路径处理。不要先引入 Kafka、NATS、Redpanda 或重型 actor 框架。

建议 workspace：

```text
crates/
  core-domain
  venue-api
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
  adapter-injective
apps/
  monitor
  replay
  report
  paper          # 后续阶段
  live           # 不创建或默认不编译
config/
  venues/
  instruments.toml
  pairs.toml
  fees.toml
  risk.toml
  simulation.toml
  reporting.toml
fixtures/
reports/
```

使用稳定 Rust 工具链。依赖必须锁定；选择成熟维护中的 crate，但不要在没有官方资料时猜版本。

### 4. 领域与事件要求

不得使用裸字符串 ticker 作为唯一标识。实现：

```text
VenueId
CanonicalInstrumentId
VenueInstrumentId
RunId
BookGeneration
EventId
CorrelationId
CausationId
```

所有价格、数量、费率和 bps 计算使用 Decimal 或经过证明的定点整数，禁止直接用 `f64` 承担最终财务计算。

事件信封至少包含：

```text
schema_version
event_id
event_type
event_time_ns
client_receive_time_ns
process_time_ns
venue_id
instrument_id
sequence_or_nonce
book_generation
correlation_id
causation_id
```

首版事件至少覆盖：

```text
VenueHealthChanged
InstrumentDiscovered
BookSnapshotReceived
BookDeltaReceived
BookGapDetected
BookInvalidated
BookRebuilt
NormalizedBookChanged
OpportunityOpened
OpportunityUpdated
OpportunityClosed
SimulationIntentCreated
SimulationAcked
SimulationPartiallyFilled
SimulationFilled
SimulationRejected
SimulationCancelled
RiskDecisionRecorded
DailyReportGenerated
```

未来执行事件和模拟事件共享领域语义，但使用不同 adapter 与权限边界。

### 5. adapter 规范

定义 `MarketDataAdapter` trait，至少支持：

```text
discover_instruments
fetch_snapshot
subscribe_book
subscribe_market_status
server_time_or_clock_hint
health
reconnect_and_rebuild
```

定义但不实现真实网络下单的 `ExecutionAdapter` trait：

```text
submit_order
cancel_order
cancel_all
query_order
open_orders
fills
positions
account_fees
margin_state
```

每个 adapter 暴露 `VenueCapabilities`，包含 timestamp、sequence、snapshot / delta、client ID、order type、deadman、testnet、费率、人工延迟和 rate limit。

实现顺序：

1. Hyperliquid xyz
2. Lighter
3. GRVT
4. Extended
5. Helix / Injective

adapter 必须 fail closed：字段缺失、sequence gap、类型变化或时钟异常时，标记订单簿无效并停止相关 pair 的机会输出。

### 6. instrument registry

每个 venue instrument 必须映射：

```text
canonical_instrument_id
issuer_or_underlier
share_class
instrument_type
venue_symbol
contract_multiplier
quote_asset
collateral_asset
tick_size
lot_size
min_notional
max_position
oracle_provider
index_method
trading_hours
funding_interval
corporate_action_policy
```

只有 registry 验证通过的 exact ticker 才能进入 `pairs.toml`。任何 multiplier、share class、oracle 或交易时段差异都要保留，不能为了匹配而抹平。

### 7. 本地订单簿与健康状态

- Hyperliquid：逐块全量簿，无传统 sequence；重连更换 `book_generation`。
- GRVT：snapshot + delta + sequence，保留 ns event time。
- Lighter：验证 nonce / begin_nonce；Standard 延迟模型 maker / cancel 200ms、taker 300ms。
- Extended：维护 snapshot + delta；REST 没有可靠 source time 时不能进入严格统计。
- Injective：使用官方 gRPC / SDK sequence；level timestamp 不等于整簿新鲜度。

默认严格规则来自 `monitor_reproduction_config_2026-07-13.json`：

- pair receive skew ≤ 50ms
- source age ≤ 250ms
- source time 未知时只记录观察
- 任何 gap 立即废弃本地簿并重建

阈值必须配置化，报告中输出实际使用值。

### 8. 机会计算

对每个白名单 pair、两个方向和四档名义本金 `$1K / $5K / $10K / $50K` 逐档计算可成交 VWAP。

必须实现并测试：

```text
gross_entry_bps = (sell_bid_vwap / buy_ask_vwap - 1) × 10000
taker_taker_roundtrip_fee_bps = 2 × (taker_fee_a + taker_fee_b)
fee_only_net_bps = gross_entry_bps - taker_taker_roundtrip_fee_bps
```

动态生产告警线：

```text
p95完整执行成本
+ p95延迟不利变动
+ p95失败腿退出成本
+ max(5bp, 0.5 × p95完整执行成本)
```

每个机会事件记录：

- 两端 bid / ask VWAP 与填充量
- gross、费用、模拟滑点、延迟损失、净值
- source age、receive skew、sequence health
- 首次出现、峰值、持续与消失时间
- 50 / 100 / 250 / 500ms 持续桶
- 正常时段、盘前、盘后、隔夜 / 闭市、周末
- `$1K / $5K / $10K / $50K` 容量衰减

### 9. 模拟执行

先实现 taker-taker：

- 决策后按 venue 网络和平台人工延迟推进模拟时钟。
- 使用延迟后的订单簿成交，不能使用触发时冻结价格。
- 逐档消耗深度，支持部分成交、拒单、price band 和第二腿失败。
- 记录裸露名义本金、裸露时间、补偿退出和完整开平 PnL。
- 固定随机种子、配置哈希和输入清单，保证 replay 确定性。

真实 WS 事件通过验收后再做 maker-taker：

- 模拟排队位置、前方数量、撤单、partial fill 和 markout。
- 没有 MBO / order count 时提供上下界，不伪造精确 fill probability。
- 至少记录 1,000 个模拟挂单意图后才输出 maker 结论。

### 10. 风控架构现在就要存在

即使首版不下单，也必须实现风险领域模型与 `RiskGate` 接口，模拟订单必须经过它。

交易前：

- venue / ticker / pair allowlist
- book health、stale、skew、gap
- 最低净边际、容量、tick / lot、price band
- 单笔、单 venue、单 ticker 和组合名义本金上限

执行中：

- 最大单腿名义本金
- 最大单腿裸露毫秒
- partial fill、第二腿 reject、ack 延迟和价格偏离
- strategy / venue / global kill switch

持仓后：

- open orders、fills、positions 对账接口
- PnL、回撤、日亏损、清算距离和 funding
- venue / ticker / 同方向集中度
- 保证金与资金再平衡告警

未来双腿状态机必须持久化，并禁止 UNKNOWN 状态下盲重试。

### 11. 数据与报告

存储：

- 高频原始行情与派生事件：Parquet，按日期 / venue / instrument / hour 分区。
- 配置版本、run 元数据、venue health、模拟订单与每日汇总：SQLite WAL。
- 所有报告保存运行配置快照和哈希。

输出：

```text
reports/YYYY-MM-DD/
  summary.md
  opportunities.csv
  venue_health.csv
  simulation.json
  run_manifest.json
```

`summary.md` 使用中文并结论先行，必须回答：

1. 今天是否出现扣全成本后达到门槛的机会。
2. 数据质量是否足以支持结论。
3. 哪些 pair / ticker / 时段 / 金额最有价值。
4. 机会持续多久、容量多大、模拟后剩余多少。
5. stale、gap、重连、延迟和有效同步率。
6. 当前决策：继续监控、可进入 paper、暂停该 pair。

程序不内置复杂日程系统；由 Windows Task Scheduler、cron 或 systemd 调用报告命令。

### 12. 测试要求

严格采用测试驱动：

- VWAP、bps、四次 fill 完整费用和 Decimal 精度单测。
- instrument mapping 属性测试，验证 GOOG / GOOGL、multiplier、quote 不误合并。
- 本地订单簿排序、数量、snapshot / delta 不变量属性测试。
- 每个 adapter 使用保存的官方消息夹具测试 snapshot、delta、gap、重复、乱序和重连。
- 回放确定性测试。
- 故障注入：延迟、断线、stale、partial fill、reject、时钟漂移和存储失败。
- 验证 strategy 无法绕过 `RiskGate` 调用执行接口。
- 验证 `monitor` 构建产物不包含签名、私钥或真实下单入口。

单元测试不能依赖实时网络；公开 API 只用于显式 smoke test。

### 13. 首版验收门

- Hyperliquid、Lighter、GRVT、Extended adapter 均能重建本地簿并报告健康状态。
- 核心 pair 每个 ticker 至少 100,000 个双方健康且 receive skew ≤ 50ms 的状态。
- 有效事件覆盖率 ≥ 99.9%，并输出 gap、stale 和重连恢复分位数。
- 价差按 50 / 100 / 250 / 500ms 持续桶统计。
- 四档金额均输出可填充率、毛差、完整成本、净差与容量衰减。
- 每日报告能区分“没有机会”和“数据不足，无法判断”。
- 2026-07-13 夹具的公式回归误差为 0。
- replay 对同一输入与配置产生相同结果。
- repo、配置、日志和报告不存在 secret 或真实订单。

### 14. 实施顺序与检查点

先创建详细实施计划，再按以下阶段执行；每阶段完成后运行该阶段的完整测试并汇报证据：

1. workspace、领域类型、事件、配置和公式回归。
2. Hyperliquid adapter、本地簿、存储和 replay。
3. Lighter adapter 与首个 HL ↔ Lighter 机会流。
4. GRVT、Extended 与 instrument registry。
5. 每日 Markdown / CSV / JSON 报告。
6. taker-taker 模拟、延迟与故障注入。
7. Injective adapter。
8. 数据通过验收后再增加 maker-taker paper。

不得进入 live 阶段。paper 通过后，另开一次设计、风险审查和用户明确授权流程。

### 15. 开发纪律

- 如果 repo 路径未给出，只问路径与最终 repo 名称这一项。
- 检查工作区现状，保护用户改动。
- 使用 Cargo workspace 与小而清晰的模块；避免巨型文件。
- 网络、文件、Decimal 与交易所错误使用结构化错误类型；不得到处 `unwrap`。
- 使用有界通道；控制事件不得静默丢失。
- 结构化 tracing 不得记录 secret。
- 更新 README、架构文档、配置示例和运行手册。
- 不因为通用框架缺少 adapter 就排除 GRVT 等优质市场；必要时自建 adapter。
- 只在测试、回放、数据健康和报告都通过后声明阶段完成。

### 16. 最终交付

完成只读 monitor 与模拟阶段后，交付：

- 可构建的 Rust workspace
- 四个 P0 venue adapter
- replay 与确定性测试
- 机会引擎和 taker-taker 模拟
- Parquet / SQLite 存储
- 每日 Markdown / CSV / JSON 报告
- 配置样例与运行手册
- 风险领域模型与 `NullExecution`
- 测试、故障注入和验收证据
- 明确的已知缺口与进入 paper 的条件

不要创建真实交易凭据，不要下单，不要声称系统已适合实盘。

---

## 关联材料

- [[Rust美股Perps套利监控器_设计与交接_2026-07-16]]
- [[链上Perps与美股价差程序套利]]
- [[github_framework_audit_2026-07-13|GitHub 与官方 SDK 审计]]
- [[程序化收入]]
