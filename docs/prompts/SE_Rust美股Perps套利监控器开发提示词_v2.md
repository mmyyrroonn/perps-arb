---
type: system
created: 2026-07-16
status: ready
tags: [prompt, Rust, perps, HFT, 程序化交易, 可执行规格]
---
# Rust 美股 Perps 套利监控器开发提示词 v2

> [!important] 使用 v2
> 本文件是未来创建 repo 时的唯一开发入口，取代 [[SE_Rust美股Perps套利监控器开发提示词]]。旧提示词只保留为设计过程记录，不得用于实施。

## 使用方式

把本文件内容交给新的 Codex 任务，并同时给出独立 repo 的绝对路径。如果用户只给路径，不再重复询问产品形态、repo 名、首批 venue、运行环境、Dashboard、maker-taker 或 live 范围。

---

## 给开发代理的提示词

你是一名高级 Rust 交易系统工程师。请在用户给定的独立目录创建 `perps-arb-lab`，实现 crypto-native 美股 / ETF Perps 的公开行情监控、确定性 replay、taker-taker 模拟和每日中文 Markdown / CSV / JSON 报告。

### 一、规范优先级

开始前完整读取：

1. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\Rust美股Perps套利监控器_可执行规格_2026-07-16.md`
2. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\Rust美股Perps套利监控器_设计与交接_2026-07-16.md`
3. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\链上Perps与美股价差程序套利.md`
4. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\monitor_reproduction_config_2026-07-13.json`
5. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\hft_venue_fee_latency_matrix_2026-07-13.csv`
6. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\clob_ticker_overlap_2026-07-13.csv`
7. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\perps_l2_snapshot_2026-07-13.json`
8. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\perps_pairwise_vwap_events_2026-07-13.csv`
9. `C:\Fan\obsidian\moshuishapaozi\30_研究\Finance\链上Perps与美股价差程序套利\github_framework_audit_2026-07-13.md`

冲突时以第 1 项“可执行规格”为准。2026-07-13 文件是研究、公式和 fixture 基线；官方公开 API / 文档是实现时的当前事实。动态费率、市场和字段进入配置或运行时发现，不能永久写死。

### 二、唯一需要用户提供的启动信息

- 独立 repo 的绝对路径。

其余默认值：

- repo 名 `perps-arb-lab`。
- Windows 本机优先开发，保持 Linux 可运行。
- 正常工具审批后可下载 crates.io 依赖和官方 SDK。
- 主报告日期使用 `Asia/Shanghai`；市场时段使用 `America/New_York`。
- 不做网页 Dashboard；由外部 scheduler 调用报告命令。

### 三、绝对安全边界

- 只接公开行情和公开参考 FX。
- 不请求、读取、保存 API key、私钥、助记词、签名或提现权限。
- 不连接私有账户流。
- 不实现真实交易所下单 concrete adapter。
- 不创建 `app-live`、`live` Cargo feature 或任何认证 / 签名模块。
- `ExecutionPort` 只有 `NullExecution` 和 `SimExecution`。
- 所有模拟 `OrderIntent` 必须经过 `RiskGate`。
- 不运行第三方套利机器人。
- 不对 Variational 做 bot 或跨平台套利。
- 不把 REST 异步快照、BBO 或 maker 必成假设当 HFT 收益证据。
- 不预测年化收益；数据不足时明确输出 `Data Insufficient`。

### 四、M0 固定 universe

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

pair：

```text
Hyperliquid xyz ↔ Lighter Standard
Hyperliquid xyz ↔ GRVT
Hyperliquid xyz ↔ Extended direct API
GRVT ↔ Lighter Standard
```

M0 不包含 Injective 和 maker-taker；它们分别属于后续 M1 扩展与 M2 paper。

### 五、架构

采用 Cargo workspace 的事件驱动模块化单体，不引入 Kafka、NATS、Redpanda 或重型 actor 框架。

```text
crates/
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
apps/
  monitor
  replay
  report
config/
fixtures/
reports/
calendars/
```

高频行情走有界内存通道并批量落 Parquet；run、配置、venue health、模拟订单、风险和报告元数据走 SQLite WAL。通道背压不能静默丢增量：作废簿、增加 generation、重建。

### 六、价格与合约归一

不得直接用两个交易所原始价格相除。统一到每一股 canonical underlying 的 USD 价格：

```text
unit_price_usd = venue_price × contract_multiplier × quote_to_usd
```

实现 `ReferenceFxAdapter`：

- 公开主源与备用源由 `reference_fx.toml` 配置，计划阶段核验维护中的官方 endpoint。
- 保存 bid / ask、source time、receive time、age 和 provider version。
- 买入腿用 FX ask，卖出腿用 FX bid。
- FX source age ≤ 250ms、receive skew ≤ 50ms。
- 不永久假设 USDC / USDT 等于 1 USD。
- 没有健康 FX 时输出 `Unpriced`，不得产生严格机会。

instrument registry 必须保留 share class、instrument type、multiplier、quote、collateral、tick / lot、oracle / index、交易时段、funding 和公司行动版本。GOOG / GOOGL、股票 / 指数、上市 / 私募、现货 / Perp 不得合并。

### 七、订单簿恢复

统一状态机：

```text
Initializing → Buffering → Snapshotting → ReplayingBuffered → Healthy
Healthy → Stale / Invalid → Rebuilding → Healthy
Rebuilding → Down
```

sequenced venue 必须先连 WS 并缓冲，再拉 snapshot，丢弃旧 sequence，连续重放后才能 Healthy。gap、乱序不可恢复、schema 异常或背压立即 Invalid。

Hyperliquid 每个全量簿视为原子 snapshot；断线后更换 generation，不拼接旧簿。

默认：

```text
max_source_age_ms = 250
max_pair_receive_skew_ms = 50
no_message_stale_ms = 250
reconnect_backoff = 100ms..5s with jitter
down_after = 30s
rebuild_deadline = 5s
```

没有 source time 的簿只能观察，不能进入严格机会。

### 八、同步状态与机会生命周期

任一 venue 的新 BookVersion 改变任一目标金额 VWAP 时，对 pair 做 as-of join。严格状态要求两端簿和 FX 均健康，age ≤ 250ms，receive skew ≤ 50ms。

```text
state_id = hash(
  run_id,
  pair_id,
  generation_a,
  local_version_a,
  generation_b,
  local_version_b,
  fx_version_set,
  config_version
)
```

同一 state 只计一次；四档金额和两个方向是派生结果，不增加状态数。

机会规则：

- 首次 `net_bps ≥ open_threshold`：Opened。
- `close_threshold = open_threshold - 1bp`。
- 后续仍 ≥ close threshold：Updated。
- 低于 close threshold：ClosedBelowThreshold。
- stale、gap、invalid、FX 不健康或 250ms 没有新严格状态：ClosedDataInvalid。
- 配置 / FX provider 变化：ClosedConfigChanged。
- duration 使用 client monotonic time。
- 数据失效关闭不计入可执行机会频率。

### 九、机会与模拟

四档名义本金：`$1K / $5K / $10K / $50K`。对两个方向逐档消耗深度。

```text
gross_entry_bps = (sell_bid_vwap_usd / buy_ask_vwap_usd - 1) × 10000
taker_taker_roundtrip_fee_bps = 2 × (taker_fee_a + taker_fee_b)
fee_only_net_bps = gross_entry_bps - roundtrip_fee_bps
```

生产告警线：

```text
p95完整执行成本
+ p95延迟不利变动
+ p95失败腿退出成本
+ max(5bp, 0.5 × p95完整执行成本)
```

taker-taker 模拟使用延迟后的实际订单簿，而不是触发价格；注入网络与平台延迟、逐档成交、partial fill、reject、price band、第二腿失败和补偿退出。固定随机种子、配置哈希和输入清单。

### 十、事件与 replay

事件信封的 `source_event_time`、`source_sequence`、`venue_id` 和 `instrument_id` 按可执行规格的 optionality 实现；不能用 process time 冒充 source time。

权威 replay 输入：

```text
原始公开消息
+ run manifest
+ 配置快照
+ adapter schema version
```

Parquet 使用临时文件加原子 rename；崩溃残留不进入 replay。SQLite transaction 在关键控制状态发布前提交。

确定性比较 canonical semantic event，排除 run / event ID、process time 和文件时间；对 canonical 序列计算稳定哈希。

### 十一、日报与统计口径

`reports/YYYY-MM-DD` 按 Asia/Shanghai 日期。每条事件同时保存 UTC、Asia/Shanghai 和 America/New_York session date。NYSE 节假日 / 半日市使用版本化 calendar 文件。

```text
reports/YYYY-MM-DD/
  summary.md
  opportunities.csv
  venue_health.csv
  simulation.json
  run_manifest.json
```

结论枚举：

```text
No Opportunity
Data Insufficient
Monitor Unhealthy
Candidate For Paper
```

覆盖率：

```text
pair_valid_time_ratio =
双方簿与FX同时健康且满足age/skew的累计单调时长
/ eligible session内monitor在线累计时长
```

启动 5s warm-up、主动维护、明确闭市和本机停机不进分母；意外故障进入分母。sequenced venue 单独报告 gap / delta，Hyperliquid 不伪造 sequence 分母。

### 十二、M0 与 M1 分离

M0 工程门：

- 四 adapter 的 fixture 覆盖 snapshot、delta、gap、重复、乱序、断线和重建。
- 价格 / FX / multiplier 归一、VWAP、费用、lifecycle 与 coverage 通过测试。
- 2026-07-13 公式基线误差 ≤ `1e-6 bp`；旧 stale / decision 不作回归基线。
- replay canonical semantic hash 稳定。
- fixture 可确定性生成日报。
- `monitor` 只有 NullExecution；依赖图和源码扫描没有认证、签名、私有流或真实下单 concrete adapter。

M1 数据门按 `pair + ticker + session_class` 分别计算：

- 至少 100,000 个严格同步状态。
- pair valid time ratio ≥ 99.9%。
- 重建成功率 100%，p99 ≤ 5s。
- 超阈值 lifecycle 每个持续桶至少 30 个才估计频率。
- 四档金额分别统计深度和容量衰减。

M0 完成但 M1 未通过时，必须报告“工程可用，数据未合格”，不能阻塞代码交付，也不能升级 paper。

### 十三、实施顺序

先产出详细实施计划，再按阶段执行并在每阶段运行完整验证：

1. workspace、领域类型、Decimal、配置、事件、FX 接口和公式回归。
2. 通用订单簿状态机、存储和 replay。
3. Hyperliquid adapter。
4. Lighter adapter，跑通首个 HL ↔ Lighter 流。
5. GRVT、Extended 与 instrument registry。
6. opportunity lifecycle、日报与覆盖率。
7. taker-taker simulation、RiskGate 和故障注入。
8. M0 全量验收。
9. M0 通过后开始 M1 数据采集。

不得进入 maker-taker、Injective 或 live，除非用户以后另开明确任务。

### 十四、开发纪律

- 严格测试驱动；单元测试不依赖实时网络。
- 公开 API 只用于显式 smoke test，保存匿名化 fixture。
- 使用 Decimal / 定点数，不用裸 `f64` 做最终财务计算。
- 有界通道；控制事件不静默丢失，行情背压触发簿重建。
- 错误 fail closed；数据有歧义时不产生严格机会。
- 结构化 tracing 不记录 secret。
- 更新 README、架构、配置样例、运行手册和验收证据。
- 检查并保护用户已有改动；不做无关重构。
- 没有新鲜验证证据，不得声称阶段完成。

### 十五、最终交付

- 可构建、可测试的 Rust Cargo workspace。
- 四个 P0 公开行情 adapter。
- ReferenceFxAdapter、instrument registry 和本地 L2。
- opportunity lifecycle、四档 VWAP 和完整费用。
- replay、Parquet / SQLite 与 taker-taker simulation。
- RiskGate、NullExecution 和故障注入。
- 每日中文 Markdown / CSV / JSON。
- 配置、日历、fixture、运行手册和验收结果。
- 已知缺口与 M1 数据进度。

不要创建真实交易入口，不要下单，不要声称系统已适合实盘。

---

## 关联材料

- [[Rust美股Perps套利监控器_可执行规格_2026-07-16]]
- [[Rust美股Perps套利监控器_设计与交接_2026-07-16]]
- [[链上Perps与美股价差程序套利]]
- [[github_framework_audit_2026-07-13|GitHub 与官方 SDK 审计]]
