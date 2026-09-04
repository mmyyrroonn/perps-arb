---
type: reference
created: 2026-07-16
area: "[[Finance]]"
tags: [research, Rust, perps, HFT, 可执行规格, 程序化交易]
status: complete
---
# Rust 美股 Perps 套利监控器：可执行规格

> [!important] 规范优先级
> 本文件解决无上下文 Reader Test 暴露的实施歧义，是未来开发的最高优先级规格。若本文件与 [[Rust美股Perps套利监控器_设计与交接_2026-07-16]]、旧提示词或 2026-07-13 快照字段冲突，以本文件为准。未来开发只使用 [[SE_Rust美股Perps套利监控器开发提示词_v2]]；旧提示词不再作为实施入口。

## 1. 固定的首版边界

### M0：工程完成

M0 必须交付：

- Hyperliquid xyz、Lighter、GRVT、Extended 四个公开行情 adapter。
- 严格合约注册表、价格归一、本地 L2、venue health、机会引擎。
- `$1K / $5K / $10K / $50K` 双向 VWAP 与完整 taker-taker 成本。
- Parquet / SQLite、确定性 replay、taker-taker 模拟与每日中文报告。
- 风险领域模型、`RiskGate`、`NullExecution` 和模拟执行端口。

M0 不包含：

- Injective / Helix adapter；它属于 M1 扩展，不阻塞首版。
- maker-taker queue 模型；它属于 M2 paper，不阻塞首版。
- `app-live`、`live` Cargo feature、真实 `ExecutionAdapter`、签名、认证、私有账户流或真实订单。

代码中允许存在 `OrderIntent`、双腿领域状态机和只面向 `NullExecution / SimExecution` 的 `ExecutionPort`。禁止出现任何连接真实交易所下单端点的 concrete adapter。

### M1：数据合格

M1 是运行数据门，不是编译交付门。M0 完成后持续采集，直到核心 pair / ticker 达到本文件定义的数据健康与样本门。

### M2：paper 合格

只有 M1 通过后才实现 maker-taker queue-aware paper。M2 仍不包含 live。

## 2. 默认启动选择

未来代理只需用户提供 repo 绝对路径。其他默认值已经确定：

- repo 名称：`perps-arb-lab`。
- 开发环境：Windows 本机优先，源码和文件格式保持 Linux 可运行。
- 应用调度：外部 Windows Task Scheduler / cron / systemd。
- 允许在正常工具审批后下载 crates.io 依赖和官方公开 SDK；不下载第三方套利机器人。
- 日报主时区：`Asia/Shanghai`。
- 市场时段分类时区：`America/New_York`。

代理不得重新询问产品形态、是否做 Dashboard、是否支持 live、首批 venue 或 maker-taker 是否属于 M0。

## 3. M0 核心 universe

### venue

```text
Hyperliquid xyz
Lighter Standard
GRVT
Extended direct API
```

### ticker

```text
NVDA
TSLA
MSFT
MU
SNDK
CRCL
```

### pair allowlist

```text
Hyperliquid xyz ↔ Lighter Standard
Hyperliquid xyz ↔ GRVT
Hyperliquid xyz ↔ Extended direct API
GRVT ↔ Lighter Standard
```

每个 pair 同时计算两个方向。新增 venue、ticker 或 pair 必须先通过 instrument registry 与配置校验，不自动加入。

## 4. 价格与合约归一

### canonical unit

所有比较统一为“每一股 canonical underlying 的 USD 价格”。

```text
unit_price_usd = venue_price × contract_multiplier × quote_to_usd
```

其中：

- `venue_price`：交易所订单簿原始价格。
- `contract_multiplier`：一个合约对应的 canonical underlying 股数。
- `quote_to_usd`：该时点 quote asset 对 USD 的可交易换算价。

目标 `$1K / $5K / $10K / $50K` 指 canonical USD 名义本金。VWAP 逐 venue 先计算实际合约数量，再换算回 canonical USD。

### `ReferenceFxAdapter`

M0 必须实现独立的公开参考汇率接口，用于 USD、USDC、USDT 等 quote asset：

- 接口由 `reference_fx.toml` 配置，启动时核验公开 endpoint。
- 每个 `QuoteFxSnapshot` 保存 source、source time、receive time、bid、ask 和 age。
- 买入腿使用 quote asset 的 ask 换算，卖出腿使用 bid 换算，不能用 mid 美化价差。
- source age 必须 ≤ 250ms，pair receive skew 必须 ≤ 50ms。
- 没有健康 FX 时，机会状态为 `Unpriced`，只记录原始簿，不计算净边际。
- 不允许永久假设 `1 USDC = 1 USD` 或 `1 USDT = 1 USD`。

参考汇率 provider 是配置化 adapter；实现代理在计划阶段从维护中的公开官方 API 中选择主源和备用源，并保存 endpoint 证据。切换 provider 会产生新的 config version，并关闭现有 opportunity lifecycle。

### pair 准入

只有以下条件全部满足才可比较：

- canonical underlier、share class 和 instrument type 相同。
- multiplier、price unit、quote 与 collateral 已知。
- 两边 oracle / index 方法已记录，并未被配置列为不可比。
- 两边当前允许交易，且公司行动版本一致。
- 两边订单簿和 FX feed 均健康。

## 5. 统一版本与可空字段

### `BookVersion`

每次可影响目标档位 VWAP 的健康簿变化生成一个本地单调递增 `book_version`：

```text
venue_id
instrument_id
book_generation
local_version
source_sequence: Option<u64>
source_event_time_ns: Option<i128>
client_receive_time_ns: i128
```

Hyperliquid 没有传统 sequence，`source_sequence=None`；每个全量簿仍递增 `local_version`。

### 事件信封可空规则

- `venue_id`、`instrument_id`：全局报告与 run 事件可以为空，市场和订单事件必填。
- `source_event_time_ns`：交易所不提供时为空；此类簿不能进入严格机会统计。
- `source_sequence`：没有官方 sequence 时为空，但 `book_generation + local_version` 必填。
- `event_time_ns`：有 source time 时等于 source time；否则为空，不能用 process time 冒充。
- `client_receive_time_ns`、`process_time_ns`：所有事件必填，来自同一同步系统时钟。

字段命名统一使用本文件名称；旧夹具中的 `source_event_ts_ns` 映射到 `source_event_time_ns`，`sequence_or_nonce` 映射到 `source_sequence`，`ticker` 先经 registry 映射到 `instrument_id`。

## 6. 订单簿恢复状态机

所有 adapter 统一暴露：

```text
Initializing
Buffering
Snapshotting
ReplayingBuffered
Healthy
Stale
Invalid
Rebuilding
Down
```

### sequenced venue

1. 先连接 WS 并进入 `Buffering`。
2. 拉取 snapshot，记录 snapshot sequence。
3. 丢弃 sequence ≤ snapshot 的缓冲增量。
4. 按 sequence 连续重放剩余增量。
5. 连续且通过订单簿不变量后进入 `Healthy`。
6. 发现 gap、乱序不可恢复、字段异常或通道背压时立即 `Invalid`。
7. `Invalid → Rebuilding`，增加 `book_generation` 并从第 1 步重建。

### Hyperliquid

- 每个官方全量 L2 作为原子 snapshot。
- 新 snapshot 到达前不拼接旧 generation。
- 断线、source age 超限或 schema 异常时 `Invalid → Rebuilding`。

### stale 与 reconnect

- `max_source_age_ms=250`；没有 source time 的簿只能处于观察健康状态，不是严格 `Healthy`。
- 无有效消息超过 venue 配置的 `no_message_stale_ms` 时进入 `Stale`；M0 默认 250ms。
- 重连退避：100ms 起步，指数增长至 5s，带抖动。
- 连续 30s 未恢复进入 `Down`；相关 pair 关闭，其他 venue 继续运行。
- 从 `Stale / Invalid / Down` 恢复必须完成 snapshot / buffer 流程，不能直接切回 `Healthy`。
- 单次重建必须在 5s 内完成；报告 p50 / p95 / p99。M1 要求 p99 ≤ 5s。

## 7. 同步状态定义

### as-of join

任一 venue 出现新的、会改变任一目标金额 VWAP 的 `BookVersion` 时：

1. 读取 pair 两端最新健康 `BookVersion` 和最新健康 FX。
2. `decision_receive_time_ns` 取触发更新的 client receive time。
3. `pair_receive_skew_ms = abs(receive_a - receive_b)`。
4. 两端 source age ≤ 250ms、receive skew ≤ 50ms、FX 健康时才形成严格同步状态。

### 去重

```text
state_id = hash(
  run_id,
  pair_id,
  book_generation_a,
  local_version_a,
  book_generation_b,
  local_version_b,
  fx_version_set,
  config_version
)
```

同一个 `state_id` 只计一次。四档金额和两个方向是该状态的派生结果，不额外增加“同步状态”计数。

M1 的 100,000 个状态按 `pair + ticker + session_class` 分别计数；不能把不同 pair、ticker 或时段合并。

## 8. opportunity lifecycle

### 阈值

- `open_threshold_bps`：当前动态生产告警线。
- `close_threshold_bps = open_threshold_bps - 1bp`，1bp hysteresis 可配置。
- 阈值基于同一 config version；配置或 FX provider 变化时先关闭所有 lifecycle。

### 状态

```text
Observed
Opened
Updated
ClosedBelowThreshold
ClosedDataInvalid
ClosedConfigChanged
```

- 第一个净边际 ≥ open threshold 的严格同步状态产生 `Opened`。
- 后续严格状态仍 ≥ close threshold 时产生 `Updated`。
- 低于 close threshold 产生 `ClosedBelowThreshold`。
- 任一簿 / FX 变为 stale、gap、invalid、down 或 source time unknown，立即 `ClosedDataInvalid`。
- 连续 250ms 没有形成新的严格同步状态，关闭为 `ClosedDataInvalid`。
- duration 使用本机单调时钟的 client receive time；不使用交易所不一致的 source time。

```text
opportunity_id = hash(pair_id, ticker, direction, open_state_id, config_version)
```

50 / 100 / 250 / 500ms 桶基于 `Opened → Closed` 的单调持续时间。数据失效关闭的 lifecycle 不计入“可重复可执行机会”，但单独进入数据质量报告。

## 9. 覆盖率与 M1 数据门

### pair valid time ratio

统一覆盖率采用墙钟时长，而不是 sequence 数：

```text
pair_valid_time_ratio =
  eligible_session 内双方簿与 FX 同时健康且满足 age/skew 的累计单调时长
  / eligible_session 的 monitor 在线累计时长
```

- 每次启动前 5s warm-up 不进入分母。
- 主动维护、明确闭市和本机停机不进入分母；意外断线与 venue 故障进入分母。
- 目标：每个 `pair + ticker + session_class` ≥ 99.9%。
- sequenced venue 另报告 `detected_gap_count / received_delta_count`；Hyperliquid 不伪造 gap denominator。

### M1 全部门

- 每个核心 `pair + ticker + session_class` 至少 100,000 个严格同步状态。
- pair valid time ratio ≥ 99.9%。
- adapter 重建成功率 100%，重建 p99 ≤ 5s。
- 超过动态阈值的 lifecycle 在每个持续桶至少 30 个，才报告频率；不足 30 只报告观察上限。
- 四档金额分别统计完整深度率和容量衰减。

无法达到数据门不代表 M0 工程失败；日报必须明确写“工程可用但数据未合格”。

## 10. 费用、精度与基线

- 内部 Decimal 精度至少支持 `1e-8 bp`。
- 交易所原始字符串按原精度解析，不先转 `f64`。
- 与 2026-07-13 CSV 浮点基线比较时，公式回归绝对误差 ≤ `1e-6 bp`，不要求字面 0。
- 2026-07-13 夹具只用于价格、VWAP 和费用公式回归；旧 `stale_flag / decision` 不作为新实现的判定基线。
- 新实现一律用本文件的 50ms receive skew、250ms source age 和 lifecycle 规则重新计算 stale / decision。

## 11. replay 权威源与崩溃边界

### 权威 replay 输入

权威输入是：

```text
原始公开消息
+ run manifest
+ instrument / FX / fee / risk 配置快照
+ adapter schema version
```

normalized event、BookState 和 OpportunityEvent 都是可重建缓存，不是权威源。

### 持久化

- 原始消息批量写临时 Parquet；完成校验后原子 rename 成 finalized partition。
- 崩溃留下的临时文件在下次启动隔离，不进入 replay。
- SQLite WAL 只保存 run、配置、venue health、模拟订单、风险和报告元数据。
- 关键控制事件在状态发布前提交同一 SQLite transaction。
- run manifest 保存 finalized Parquet 列表与哈希、SQLite schema version、配置哈希和代码版本。

### 确定性

replay 比较 canonical semantic event：

- 包含领域字段、顺序、价格、数量、状态和关联关系。
- 排除 run ID、event ID、process time、文件创建时间和日志字段。
- 对 canonical event 序列排序并序列化后计算哈希；同一输入、配置和代码版本必须得到同一哈希。

## 12. 日报日期与市场日历

- `reports/YYYY-MM-DD` 的日期按 `Asia/Shanghai` 00:00–24:00。
- 每条事件同时保存 UTC、Asia/Shanghai 日期和 `America/New_York` session date。
- session class 使用版本化 NYSE 日历：regular、pre-market、post-market、overnight/closed、weekend。
- 节假日和半日市由 `calendars/nyse_<year>.json` 定义，来源和生成日期写入 manifest。
- 跨上海日期的同一 lifecycle 按关闭时切分为两个报告片段，但保留同一 `opportunity_id`。

## 13. M0 风控与模拟边界

M0 的 `ExecutionPort` 只有：

```text
NullExecution
SimExecution
```

它接受经过 `RiskGate` 的 `OrderIntent`，不包含认证、签名、交易所私有端点或真实账户类型。repo 中不创建 `app-live`、`adapter-live-*` 或 `live` feature。

M0 风控必须能在模拟中拒绝：

- 非 allowlist pair / ticker / venue
- stale / gap / unknown source time / unhealthy FX
- 低于动态阈值或深度不足
- 超过 `$50K` 单意图名义本金
- 超过配置的单腿裸露本金或裸露毫秒
- 第二腿拒单、价格保护失败和 venue down

真实执行接口、风险限值和资金授权必须在 M2 通过后另开规格；本文件不提供 live 实现许可。

## 14. 纯工程验收门 M0

M0 完成时必须由自动测试证明：

- 四个 adapter 的 fixture 覆盖 snapshot、delta、gap、重复、乱序、断线和重建。
- 订单簿恢复状态机全部转换有测试。
- 合约与 FX 归一不会把 quote、multiplier 或 share class 差异当价差。
- VWAP、费用、lifecycle、duration 和 coverage 公式通过单元 / 属性测试。
- 2026-07-13 公式基线误差 ≤ `1e-6 bp`。
- replay canonical semantic hash 稳定。
- 日报可从 fixture 与 replay 数据确定性生成。
- `monitor` 仅链接 `NullExecution`；源码扫描与依赖图确认没有认证、签名、私有账户流和真实下单 concrete adapter。
- 所有错误 fail closed；任何数据歧义不会生成严格机会。

M0 通过后才开始累计 M1 真实公开行情样本。

## 15. 每日报告必须区分的结论

```text
No Opportunity
Data Insufficient
Monitor Unhealthy
Candidate For Paper
```

- `No Opportunity`：数据通过健康门，但没有 lifecycle 达到阈值。
- `Data Insufficient`：同步状态、持续桶或时段覆盖不足。
- `Monitor Unhealthy`：adapter、FX、时钟、存储或覆盖率不合格。
- `Candidate For Paper`：M1 数据门通过，扣完整成本后仍有 ≥5bp 缓冲；只是 paper 候选，不是实盘许可。

## 16. 开发代理不得再猜测的事项

- 首版是四个 venue，不含 Injective。
- 首版只做 taker-taker simulation，不含 maker-taker。
- 没有 `app-live` 或真实执行 trait 实现。
- 只需用户提供 repo 绝对路径。
- 日报用 Asia/Shanghai，session 用 America/New_York。
- 核心 pair、ticker、同步状态、coverage 和 lifecycle 均已在本文件定义。
- 旧快照的 stale 阈值不覆盖本文件。

## 相关阅读

- [[Rust美股Perps套利监控器_设计与交接_2026-07-16]]
- [[SE_Rust美股Perps套利监控器开发提示词_v2]]
- [[链上Perps与美股价差程序套利]]
- [[github_framework_audit_2026-07-13|GitHub 与官方 SDK 审计]]
