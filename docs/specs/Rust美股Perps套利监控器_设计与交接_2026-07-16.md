---
type: reference
created: 2026-07-16
area: "[[Finance]]"
tags: [research, Rust, perps, HFT, 系统设计, 程序化交易]
status: complete
---
# Rust 美股 Perps 套利监控器：设计与交接

> [!summary] 已确认的产品决策
> 单独创建 Rust repo，暂名 `perps-arb-lab`。首版只使用公开行情，完成多交易所订单簿监控、跨市场价差计算、模拟成交与每日 Markdown / CSV / JSON 报告；不使用账户密钥、不提交真实订单。架构从第一天支持新增交易所、新增 ticker，以及未来受风控约束的 paper / live 执行，但首版不会实现真实下单 adapter。

## 1. 为什么需要单独 repo

- 高频采集、订单簿恢复、模拟执行和长期数据存储属于持续运行的软件系统，不适合嵌入 Obsidian vault。
- 研究笔记继续作为假设、费率与决策记录；程序 repo 负责可复现采集、计算、测试和报告。
- repo 可以独立维护依赖、CI、基准测试、故障注入和部署配置，不污染 vault。
- vault 与 repo 之间只通过稳定的配置、导出文件和研究链接连接，不共享私钥或运行时状态。

## 2. 权威输入与复用顺序

实现前必须按以下顺序读取；不要从聊天摘要重新猜测参数：

1. [[链上Perps与美股价差程序套利]]：研究结论、市场分层、费用口径与证据边界。
2. `monitor_reproduction_config_2026-07-13.json`：首版 ticker、venue、事件字段、公式和验收门。
3. `hft_venue_fee_latency_matrix_2026-07-13.csv/json`：费率、人工延迟、订单簿语义和 API 能力。
4. `clob_ticker_overlap_2026-07-13.csv/json`：严格 exact ticker 交集。
5. `perps_l2_snapshot_2026-07-13.csv/json` 与 `perps_pairwise_vwap_events_2026-07-13.csv/json`：测试夹具和公式回归基线。
6. [[github_framework_audit_2026-07-13|GitHub 与官方 SDK 审计]]：官方 SDK、恢复语义与连接器边界。

这些数据核验于 2026-07-13。实现时必须重新读取官方市场、费率和 API 文档；动态参数进入配置或运行时发现流程，不永久写死在 Rust 代码里。

## 3. 范围与非目标

### 首版必须完成

- 接入 Hyperliquid xyz、Lighter、GRVT、Extended 的公开行情；Helix / Injective 作为下一 adapter。
- 从交易所发现可交易市场，映射到严格的 canonical instrument。
- 维护本地 L2，处理 snapshot、delta、sequence / nonce、gap、stale 和重连。
- 对两个方向、四档名义本金 `$1K / $5K / $10K / $50K` 计算可成交 VWAP。
- 计算毛价差、完整开平费用、maker-taker 下限、容量和价差持续时间。
- 按美股常规时段、盘前、盘后、隔夜 / 闭市、周末分别统计。
- 回放已保存数据并产生确定性结果。
- 模拟 taker-taker；在真实事件足够后模拟 maker-taker 排队与逆向选择。
- 每天生成中文 Markdown 摘要、CSV 明细和 JSON 机器结果。

### 首版明确不做

- 真实下单、API key、私钥、签名、提现或资金转移。
- 依赖 REST 异步快照证明 HFT 机会频率。
- 把 BBO 中间价差当成可成交利润。
- 自动合并 GOOG / GOOGL、现货 / Perp、指数 / 单股、私募 / 上市公司。
- 预测年化收益，或在样本不足时外推机会频率。
- Variational 自动化交易；其 API 与条款不满足执行条件。
- 首版网页 Dashboard。报告先落文件，Dashboard 只消费稳定输出，不反向决定领域模型。

## 4. 总体架构

采用**事件驱动的模块化单体**：首版单机、单进程，模块通过强类型事件通信；边界稳定后可拆成独立服务。

```mermaid
flowchart LR
    A["官方 WS / REST / gRPC"] --> B["Venue Adapter"]
    B --> C["Instrument Registry"]
    B --> D["本地 L2 与 Venue Health"]
    C --> E["标准化 BookState"]
    D --> E
    E --> F["Opportunity Engine"]
    F --> G["Opportunity Events"]
    G --> H["Simulation Engine"]
    G --> I["Event Store"]
    H --> I
    I --> J["Markdown / CSV / JSON Report"]

    G -.未来.-> K["OrderIntent"]
    K -.-> L["Risk Gate"]
    L -.-> M["Two-Leg Coordinator"]
    M -.-> N["Execution Adapter"]
```

### Cargo workspace 建议

| crate | 单一职责 |
|---|---|
| `core-domain` | 强类型 ID、价格 / 数量、事件信封、合约、订单和风险领域对象 |
| `venue-api` | 行情与未来执行 adapter trait、能力描述、统一错误 |
| `adapter-hyperliquid` | Hyperliquid xyz 市场发现、全量 L2、健康状态 |
| `adapter-lighter` | Lighter snapshot / delta / nonce、账户类型延迟模型 |
| `adapter-grvt` | GRVT snapshot / delta / sequence、event time |
| `adapter-extended` | Extended 市场发现、orderbook 与交易时段 |
| `adapter-injective` | Helix / Injective gRPC 与 sequence；后续接入 |
| `instrument-registry` | canonical instrument、venue symbol、乘数、tick / lot、oracle、时段映射 |
| `market-data` | 本地订单簿、gap / stale、book generation、venue health |
| `opportunity-engine` | 双向 VWAP、完整成本、持续时间、容量、阈值 |
| `simulation` | taker / maker 模拟、延迟、排队、部分成交、markout |
| `risk` | 交易前、执行中、持仓后风控与 kill switch |
| `execution-core` | `OrderIntent`、双腿状态机、幂等与对账接口；首版没有 live adapter |
| `storage` | 原始数据、派生事件、WAL、Parquet / SQLite |
| `reporting` | 每日中文 Markdown、CSV、JSON |
| `app-monitor` | 公开行情监控进程，固定使用 `NullExecution` |
| `app-replay` | 历史回放和确定性回归 |
| `app-report` | 指定日期重建报告 |
| `app-paper` | 后续加入，使用模拟执行 adapter |
| `app-live` | 未来单独加入，默认不编译 |

## 5. 两条事件路径

### 高频数据路径

- 行情消息使用有界通道，避免无限内存增长。
- 适配器先验证 sequence / nonce，再更新本地簿。
- 原始消息和本地簿变化按批次写入 Parquet，不在热路径逐条写 JSON。
- 发生背压时不得静默丢失增量；必须将本地簿标记为 invalid，重新拉 snapshot 并增加 `book_generation`。

### 可靠控制路径

- Venue health、配置变更、模拟订单、未来真实订单、风控决策和持仓变化进入版本化事件信封。
- 关键状态转换先写 WAL，再向下游发布。
- 控制事件不得因通道拥塞丢弃；需要显式降级、停止策略或触发 kill switch。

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

领域层不传递任意 JSON blob；外部 JSON 只存在于 adapter 边界和报告边界。

## 6. 可扩展交易所设计

### `MarketDataAdapter`

每个 adapter 必须实现：

- `discover_instruments`
- `fetch_snapshot`
- `subscribe_book`
- `subscribe_market_status`
- `server_time_or_clock_hint`
- `health`
- `reconnect_and_rebuild`

### 未来 `ExecutionAdapter`

执行接口与行情接口分离，未来至少包含：

- `submit_order`
- `cancel_order`
- `cancel_all`
- `query_order`
- `open_orders`
- `fills`
- `positions`
- `account_fees`
- `margin_state`

每个 venue 还要暴露 `VenueCapabilities`：

- timestamp 与 sequence 语义
- snapshot / delta 恢复规则
- client order ID 支持
- order type、TIF、post-only、reduce-only
- deadman / cancel-on-disconnect
- testnet / paper 能力
- maker / taker、builder / deployer fee
- 平台人工延迟和 rate limit

策略、风险和模拟模块只依赖 trait 与能力描述，不依赖交易所 SDK 类型。

## 7. 可扩展 ticker 与合约模型

不能用字符串 ticker 直接匹配。统一模型至少包含：

```text
CanonicalInstrumentId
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

规则：

- GOOG 与 GOOGL 永远是两个 canonical instrument。
- 股票、ADR、ETF、指数、篮子、私募 / Pre-IPO 分层。
- `_24_5`、USD / USDT / USDC 只做格式解析，不能抹掉结算差异。
- multiplier、拆股、分红和公司行动规则必须进入版本化合约元数据。
- 新 ticker 先通过 registry 验证，不能直接进入交易对配置。

## 8. 机会引擎

每次任一健康订单簿更新时，对白名单 pair 的两个方向计算：

```text
gross_entry_bps = (sell_bid_vwap / buy_ask_vwap - 1) × 10000
taker_taker_roundtrip_fee_bps = 2 × (taker_fee_a + taker_fee_b)
fee_only_net_bps = gross_entry_bps - roundtrip_fee_bps
```

生产告警阈值不是固定费率相加：

```text
p95完整执行成本
+ p95延迟不利变动
+ p95失败腿退出成本
+ max(5bp, 0.5 × p95完整执行成本)
```

必须同时记录：

- `$1K / $5K / $10K / $50K` 双向 VWAP 与可填充率
- 毛差、交易费、模拟滑点、延迟成本、净差
- 两端 source age、receive skew、sequence health
- 价差首次出现、持续、峰值和消失时间
- 50 / 100 / 250 / 500ms 持续桶
- 正常时段、盘前、盘后、隔夜 / 闭市、周末分类
- funding 只作为持有成本附加，不替代价差证据

任一订单簿 unhealthy、unknown source time 或 pair skew 超阈值时，只记录观察事件，不生成可执行机会。

## 9. 模拟执行

### 阶段 A：taker-taker

- 在机会触发时冻结决策输入，但成交必须使用各 venue 对应的延迟后订单簿。
- 注入网络延迟、平台人工延迟、API ack 延迟和下单间隔。
- 逐档消耗深度，允许部分成交、拒单和价格保护失败。
- 两腿不能假设原子成交；记录裸露名义本金与裸露时间。
- 只有后续平仓完成，才能确认一次完整套利 PnL。

### 阶段 B：maker-taker

- 模型必须包含排队位置、前方数量、订单撤销、部分成交和 markout。
- 没有 order count / MBO 时，输出模型上下界，不能伪造精确成交率。
- 被动腿成交后才发送 hedge；记录 hedge 延迟与 adverse selection。
- 至少形成 1,000 个可追踪模拟挂单意图后，才评估 maker-taker。

回放使用固定随机种子、固定配置哈希和不可变输入文件，确保同一输入产生相同结果。

## 10. 未来执行与风控

### 模式隔离

- `app-monitor`：只有公开行情和 `NullExecution`，无法构造真实交易凭据。
- `app-paper`：只接受模拟账户和模拟成交 adapter。
- `app-live`：未来单独 binary、Cargo feature 和部署配置；默认 workspace 构建不包含。
- strategy 不得直接调用 venue；所有请求先变成 `OrderIntent`。

### 双腿状态机

```mermaid
stateDiagram-v2
    [*] --> Created
    Created --> Validated
    Validated --> Armed
    Armed --> LegASent
    LegASent --> LegAPartial
    LegASent --> LegAFilled
    LegAPartial --> HedgeSent
    LegAFilled --> HedgeSent
    HedgeSent --> Hedged
    Hedged --> Closing
    Closing --> Done
    LegASent --> Aborting
    HedgeSent --> ReconcileRequired
    Aborting --> ReconcileRequired
    ReconcileRequired --> Killed
    Done --> [*]
```

任何超时都先查询订单、成交和持仓，再决定重试；禁止盲目重复下单。

### 三层风控

交易前：

- venue / ticker / pair allowlist
- book health、source age、receive skew、gap 状态
- 最低净边际、目标容量、price band、tick / lot
- 单笔名义本金、杠杆、保证金、venue 和 ticker 暴露上限

执行中：

- 最大单腿名义本金和最大裸露毫秒
- 部分成交比例、第二腿拒单、价格偏离和 ack 延迟
- venue 断线、时钟异常、rate limit、订单状态 UNKNOWN
- strategy、venue、global 三级 kill switch

持仓后：

- open orders、fills、positions 三方持续对账
- 每日亏损、回撤、清算距离、funding 与抵押品风险
- 每 venue、每 ticker、同方向总暴露
- 盈利与保证金失衡后的资金再平衡提示；不依赖机会出现后临时转账

## 11. 配置设计

建议使用版本化 TOML：

```text
config/
  venues/
    hyperliquid.toml
    lighter.toml
    grvt.toml
    extended.toml
  instruments.toml
  pairs.toml
  fees.toml
  risk.toml
  simulation.toml
  reporting.toml
```

- 首版仅启动时加载并校验；不做无保护热更新。
- 每份运行结果保存完整配置快照与哈希。
- 运行时发现的费率与市场元数据和静态配置分开；冲突时停止该 venue 的机会输出并报警。
- 密钥配置不属于首版。未来只能从 secret manager / 环境注入，永不进入 TOML、日志或事件文件。

## 12. 存储与每日输出

### 存储

- Parquet：高频原始行情、本地簿变化、机会事件；按日期 / venue / instrument / hour 分区。
- SQLite WAL：配置版本、venue health、运行元数据、模拟订单状态和每日汇总。
- 文件系统：报告、配置快照、回放清单和故障诊断包。

### 每日报告目录

```text
reports/YYYY-MM-DD/
  summary.md
  opportunities.csv
  venue_health.csv
  simulation.json
  run_manifest.json
```

`summary.md` 必须结论先行：

1. 今日是否存在扣全成本后达到门槛的机会。
2. 数据是否足以支持结论；若不足，列出具体 venue / ticker / 时段缺口。
3. 各 pair、ticker、名义金额和时段的机会次数、持续时间、容量和净边际。
4. stale、gap、重连、延迟和有效同步率。
5. 模拟成交率、部分成交、单腿暴露、markout 和 PnL。
6. `继续监控 / 可进入 paper / 暂停该 pair` 决策。

外部 Windows Task Scheduler、cron 或 systemd 负责定时；应用本身不内置复杂调度器。

## 13. 错误处理与可观测性

- 结构化日志包含 run ID、venue、instrument、event / correlation ID，不记录 secret。
- 指标至少包含消息率、处理延迟、source age、receive skew、gap、重连、通道占用、丢弃 / 重建次数。
- 市场数据通道饱和：作废本地簿并重建，不静默采样。
- 控制通道饱和：停止新增机会和订单意图，触发风险事件。
- 单 venue 故障不能污染其他 venue；相关 pair 自动停止，健康 pair 可继续监控。
- 系统时钟偏移超限时，所有跨 venue 机会降级为观察。

## 14. 测试策略

### 单元与属性测试

- Decimal / fixed-point 精度、VWAP、费用和 bps 单位。
- GOOG / GOOGL、USD / USDT / USDC、不同 multiplier 不误合并。
- 订单簿价格排序、数量非负、snapshot / delta 后不变量。
- 完整开平费用必须等于四次 fill 的正确组合。

### adapter 夹具测试

- 冷启动 snapshot。
- 连续 delta。
- 丢一条 sequence / nonce 后必须 invalid 并重建。
- 重复、乱序、断网、重连和 server route 切换。
- 官方字段缺失或类型变化时 fail closed。

### 回放与故障注入

- 同一输入与配置产生完全相同的机会事件。
- 注入 50 / 100 / 250 / 500ms 延迟、partial fill、reject、stale 和时钟漂移。
- 验证策略不能绕过 risk trait 调用 execution adapter。
- `app-monitor` 构建产物中不得包含签名和真实下单入口。

## 15. 实施顺序

1. 建立 workspace、领域类型、配置校验、事件信封和公式回归测试。
2. 完成 Hyperliquid adapter、本地簿、Parquet / SQLite 与 replay。
3. 完成 Lighter adapter，跑通首个 HL ↔ Lighter 只读机会流。
4. 加入 GRVT、Extended 和严格 instrument registry。
5. 生成每日 Markdown / CSV / JSON，覆盖数据健康与机会持续时间。
6. 完成 taker-taker 模拟与故障注入。
7. 加入 Helix / Injective，验收稀疏 / 陈旧盘口。
8. 事件数据通过验收后，再实现 maker-taker queue-aware paper。
9. paper 通过后另开设计与授权流程讨论 `app-live`；本设计不授权真实下单。

## 16. 首版完成门

- 四个 P0 venue 的公开行情 adapter 均能断线恢复并报告健康状态。
- 核心 pair 每个 ticker 至少 100,000 个双方健康且 receive skew ≤ 50ms 的同步状态。
- 有效事件覆盖率 ≥ 99.9%；gap、stale 与重连恢复均有分位数。
- 每个 ticker / pair / 时段按 50 / 100 / 250 / 500ms 统计价差持续时间。
- 四档金额均输出可填充率、毛差、完整成本、净差和容量衰减。
- 每日报告能明确回答“有无机会、证据是否健康、为什么不交易”。
- replay 确定性通过；费用公式与 2026-07-13 基准文件误差为 0。
- 源码、配置、日志、报告中不存在 API key、私钥或真实订单路径。

## 17. 未来开始实现时只需再确认

- 新 repo 的绝对路径与最终名称。
- 首个长期运行环境是 Windows 本机还是 Linux 服务器；代码保持跨平台。
- 是否允许下载 Rust 依赖和官方 SDK。

这些选择不改变领域模型和安全边界。

## 相关阅读

- [[链上Perps与美股价差程序套利]]
- [[github_framework_audit_2026-07-13|GitHub 与官方 SDK 审计]]
- [[SE_Rust美股Perps套利监控器开发提示词]]
- [[程序化收入]]
