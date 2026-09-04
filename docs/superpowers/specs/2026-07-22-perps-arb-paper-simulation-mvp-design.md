# Perps Arb 实时机会发现与模拟收益 MVP 设计

**状态：** 已批准，待实施
**日期：** 2026-07-22
**适用仓库：** `C:\Users\myron\perps-arb`
**权威性：** 本设计是下一阶段 MVP 的产品与技术边界。与既有 V7/V8 文档冲突时，以本文为准，尤其是 replay、全量 raw log、Stage 10–70 全量持久化和验收优先级。

## 1. 目标

系统使用 Hyperliquid xyz、Lighter Standard 和 GRVT 的实时公开 L2 行情，完成以下闭环：

1. 发现跨 venue 的可成交价差机会；
2. 记录机会存在时间、衰减速度和是否撑过成交延迟；
3. 使用固定本金账户模拟双腿开仓与双腿平仓；
4. 按真实可见 L2 深度、固定 taker 手续费和 venue 延迟计算成交；
5. 持久化机会摘要、模拟成交和收益账本；
6. 生成可核对的一日收益报告。

本阶段的成功标准不是证明 replay 一致，也不是建立自动交易系统，而是让用户可以运行一天后回答：

- 当天出现了多少个扣除成本后的机会？
- 机会通常能存活多久，是否足以完成两腿成交？
- 100,000 USD 固定本金、每笔 10,000 USD 的模拟策略当天赚了或亏了多少？
- 收益被手续费、深度、延迟、资金占用和未收敛交易分别影响了多少？

## 2. 明确不做

MVP 不包含：

- 真实下单、签名、API key、账户认证、提现或资金划转；
- `LiveExecutionPort` 实现；
- replay 作为产品能力或验收门槛；
- 默认保存原始 WebSocket frame；
- 默认保存 Stage 10–70 的逐 root、逐 scope 派生事件；
- 为未来 replay 新增 debug capture；
- maker 成交概率模型；
- 杠杆、强平或复杂保证金模型；
- 自动发现或自动更新手续费等级；
- Extended 作为核心 venue。

现有 replay、raw log 和 derived pipeline 代码可以保留，但不得位于新 live MVP 的默认热路径，也不得阻塞 MVP 验收。

## 3. 运行范围

### 3.1 核心 venue

- Hyperliquid xyz
- Lighter Standard
- GRVT

Extended 保留为候选，不进入核心 coverage、模拟账户资金分配或验收分母。

### 3.2 核心 ticker

- NVDA
- TSLA
- MSFT
- MU
- SNDK
- CRCL

### 3.3 核心 venue pair

- Hyperliquid xyz ↔ Lighter Standard
- Hyperliquid xyz ↔ GRVT
- GRVT ↔ Lighter Standard

每个 pair/ticker 评估两个方向。

### 3.4 仓位口径

- 机会容量曲线：1,000 / 5,000 / 10,000 / 20,000 USD；
- 模拟主账户的主风险档位：10,000 USD sizing target；这是目标档位，不要求两腿成交额恰好相等；decision VWAP 和 latency 后 actual fill notional 都可以偏离并必须如实记录，禁止事后缩量；
- 双腿必须使用同一个 canonical underlying quantity。对容量目标 `N`，先计算 `q_N_raw = N / max(normalized_mid_A_usd, normalized_mid_B_usd)`，再按两个 venue 可共同表达的 lot size 向下取整；quantity 只由目标和 mid 决定，绝不因可见深度不足而缩小。`q_N` 必须大于 0，并满足两 venue min-qty/min-notional。随后对完整 `q_N` 做 FOK 预扫；不足则该档 Unavailable。quantity 在 intent 时冻结，fill time 不得按未来盘口重新 sizing；
- `decision_risk_notional_usd = max(abs(decision_leg_A_notional_usd), abs(decision_leg_B_notional_usd))`，用于 candidate bps；两腿实际成交后另存 `actual_risk_notional_usd = max(abs(actual_entry_leg_A_notional_usd), abs(actual_entry_leg_B_notional_usd))`，用于 realized 归因；
- opportunity episode 的主 scope 是 `ticker × venue_pair × direction`，以 10,000 USD 档的 eligibility 驱动；
- 1k/5k/20k 只作为同一时点的容量附属指标，不创建独立 episode，不计入机会总数；
- 同一个 `ticker × venue_pair` 跨两个方向同时最多一笔模拟交易；同一个 `ticker × venue` 同时最多占用一份 paper position，避免同一 venue 的可见深度被多个 pair 重复消费；
- 同一机会 episode 只允许产生一次模拟开仓。

## 4. 目标架构

```text
公开 WebSocket L2
  → adapter/runtime discovery
  → AuthoritativeEventSequencer
  → 权威内存 BookState
  → freshness / source-age / skew / trust / FX 门禁
  → ReferenceBasisEstimator
  → OpportunityEpisodeEngine
  → PaperExecutionPort
  → PaperLedger SQLite
  → DailyReporter
```

### 4.1 热路径原则

- 行情到机会判断全部在内存完成；
- 新行情只重新计算受影响的 ticker 和 venue pair；
- timer、FX、trust 或无关事件不得扇出为全部 scope 的完整七阶段写入；
- 数据库写入发生在状态转换、成交、低频 checkpoint 和 rollup 时；
- 数据库吞吐不得成为行情消费的同步前置条件；但 paper intent、资金预留、trade/fill 状态属于关键账本，必须在相应状态生效前完成持久化确认。账本写入失败后必须停止新模拟开仓。

### 4.2 组件边界

`AuthoritativeEventSequencer`

- 所有行情/FX/trust ingress、funding、paper deadlines、strategy timers 和 report cutoffs 先进入同一个 sequencer；
- sequencer admission time 才是权威 local receive time；adapter socket callback time 只作诊断；
- 按 §9.3 的统一 total order 串行改变业务状态，禁止 feed actor、OS timer 或线程直接修改 BookState/account；
- 每次进入新的 economic time `t` 时，先固化并短暂 pin 唯一 `BeforeTimeBundle(t)`，供 cutoff 与 reference tick 读取严格 `t-` 状态；
- 任何已开始处理的时刻之后才 admission 的事件，economic time 必须严格大于已处理时刻。

`BookStateService`

- 维护每个 venue/ticker 的有序、去重 L2；
- snapshot 替换全量状态；delta 按 absolute quantity upsert/delete；
- bid 始终按价格降序，ask 始终按价格升序；
- 负责 generation、cursor、gap、rebuild 和 source-age；
- 只有 Healthy 且未过期的状态才能进入机会计算。

`ReferenceBasisEstimator`

- 维护固定 seed、滚动中位数和 MAD；
- 只使用 synchronized、strict-usable、FX-priced 的 mid-price basis 样本；
- 仅按 §6.3 的 run-anchored `ReferenceSampleTick` 采样，样本只放内存；
- 为新机会提供当前 reference；
- 不修改已开仓交易冻结的 reference。

`OpportunityEpisodeEngine`

- 计算各容量档位的可成交 L2 VWAP 与预计全成本净边际；
- 将连续可交易状态合并为一个 episode，而不是逐 tick 创建机会；
- 记录机会寿命、最大边际、回归速度、深度变化和结束原因；
- 对同一 episode 最多产生一个 paper entry intent。

`PaperExecutionPort`

- 使用 100,000 USD 固定本金和 per-venue 子账户；
- 按 venue 延迟后的真实 L2 模拟正常四腿及异常恢复 taker fills；
- 处理资金预留、成交、退出、超时和单腿失败恢复；
- 不包含任何真实交易依赖。

`PaperLedger`

- 只存机会摘要、模拟交易、成交腿、账户快照、参考值快照和健康汇总；
- 所有现金组件可逐项重算；
- 账本写失败时 fail closed：停止新模拟交易，保留行情健康观察。

`DailyReporter`

- 直接查询精简 ledger；
- 不依赖 raw log 或 derived events；
- 报告总收益必须与逐笔账本精确相等。

## 5. 行情正确性与门禁

### 5.1 核心 coverage

核心 coverage 固定为 3 个 venue × 6 个 ticker，以及由此形成的 18 个 `ticker × venue_pair` scope。某一产品无法 discovery、单位无法规范化或任一核心 feed 缺失时，必须报告 `DataUnavailable`，不能把该 scope 从验收分母移除，也不能将其解释为 No Opportunity。

canonical pair 顺序就是 §3.3 的书写顺序。venue/ticker 映射、contract multiplier、lot size、quote currency 和 product id 必须在 run 开始时固化到 effective config snapshot。

### 5.2 默认门禁参数

- Hyperliquid xyz source age：不超过 1,500 ms；
- Lighter Standard / GRVT source age：不超过 500 ms；
- 含 Hyperliquid xyz 的 pair source-time skew：不超过 750 ms；
- GRVT ↔ Lighter Standard source-time skew：不超过 250 ms；
- Kraken USDT/USD、USDC/USD BBO freshness：不超过 5,000 ms；
- feed trust：strict usable；
- reference sample interval：1 秒。

这些值必须版本化且进入 effective config/hash。修改参数会生成新的 model version，不得静默沿用旧 reference seed。

session 复用仓库现有的 America/New_York + NYSE 日历定义：`PreMarket`（04:00–09:30 ET）、`Regular`（09:30–官方收盘）、`PostMarket`（官方收盘–20:00）、`OvernightClosed` 和 `Weekend`。跨 venue perps 默认五个 session 都允许观察和模拟，但 reference 严格按 session 隔离；报告必须分 session 展示。以后若关闭某个 session，只能通过版本化配置完成。

### 5.3 判定规则

机会计算必须同时满足：

- 两腿 venue 已发现对应产品、单位语义和共同 canonical quantity；
- 两腿 BookState 为 Healthy；
- source event time 已知；
- 每腿 source age 未超过 venue 上限；
- 两腿 source-time skew 未超过 pair 上限；
- generation、cursor 和 actor state 一致；
- feed trust 严格可用；
- USDT/USD、USDC/USD 所需 FX mark 已定价且未过期；
- 当前 session 在 effective config 中允许。

reference 的 mid 样本使用 FX mid；任何可成交 buy/sell 现金流分别使用 FX ask/bid，禁止用 mid 代替执行换汇方向。

门禁失败时：

- 不创建新 episode 或新 entry；
- 活跃 episode 以明确原因结束；
- 已开仓模拟交易保留，等待有效盘口执行退出或恢复；
- 不得用最近一次旧盘口、FX=1 或 synthetic facts 填补缺失值。

## 6. Reference basis：固定值冷启动，滚动中位数接管

### 6.1 reference 维度和符号

reference 按 `ticker × canonical venue_pair × session` 维护。对于 canonical pair `A/B`：

```text
signed_mid_basis_bps
  = 10,000 × (normalized_mid_A_usd / normalized_mid_B_usd - 1)
```

`SellA_BuyB` 在 basis 高于 reference 时评估；`BuyA_SellB` 在 basis 低于 reference 时评估。两个方向由同一个 signed basis 推导，不维护两套公平值。容量档位只改变可成交价格和成本，不改变 mid-price reference。所有计算使用 Decimal，中间步骤不舍入。

### 6.2 启动 seed

seed 查找顺序：

1. 最近 7 个日历日内、相同 ticker/pair/session/model version 的成功 run 最终 reference snapshot；
2. ticker 级配置覆盖；
3. venue-pair 级固定配置；
4. 都不存在时进入无 seed 启动。

“成功 run”必须 `planned_stop=true`、`stop_reason=duration`，且该 reference 至少有 600 个有效样本。运行时不得自动改写配置文件；最终 snapshot 只写 ledger/report，供后续 run 读取。

有 seed 时，从第一个有效样本起即可交易，前 59 个样本保持 seed。无 seed 时先 observe-only：第 60 个有效 `ReferenceSampleTick` 样本提交时，将这 60 个样本的 median 固化为本 run、本 session 的 bootstrap seed，并从该 tick 的 phase 6 evaluation 开始允许交易；不存在引用空 seed 的状态。

### 6.3 在线修正

`ReferenceSampleTick_n` 唯一锚定为 `run_start_monotonic + n × 1,000 ms`，其中 `n ∈ {1, 2, 3, …}`；run start 本身不立即采样。每个 tick 对每个 ticker/pair 只尝试一次：读取 sequencer admission/economic time 严格小于 tick 的最后一组 Book/FX version，在 tick 时刻重新检查 freshness、skew、trust 和 FX。session 按 tick 的交易所半开日历确定；两条 L2 version 的 source/admission time 都必须不早于该 session start，避免把上一 session 的 quote 混入新 session。恰好在 tick 时 admission 的 ingress 不属于本次 sample，只能影响下一 tick。

有效 tick 追加恰好一个样本；无效 tick 不增加 sample count，也不补采、追赶或改用该秒内首个 ingress。同一份未变化的 BookState 只有在下一个 tick 仍通过全部 freshness 门禁时才可再次形成样本。sequencer 即使积压也必须按原 tick economic time 处理，并读取 §9.3 在进入该 economic time 前固化的 `BeforeTimeBundle(tick)`；bundle 会 pin 严格 `< tick` 的 predecessor，因此结果不得取决于普通 ring retention。`ReferenceSampleTick` 在 §9.3 phase 2 执行；若它改变 reference readiness 或 applied reference，只把受影响 scope 加入该 economic-time slice 唯一的 phase 6 evaluation batch。

默认参数：
- sample interval：1 秒；
- 开始修正：60 个有效样本；
- 完成 seed 到 median 的权重过渡：600 个有效样本；
- rolling window：4 小时；
- reference 最大修正速度：1.0 bp/分钟；
- 每个 session 独立维护；
- 无效、stale、untrusted 或 FX-unpriced 样本不进入统计。

从第 60 至第 600 个有效样本：

```text
weight = (valid_samples - 60) / (600 - 60)
target_reference
  = bootstrap_seed × (1 - weight)
  + rolling_median × weight
```

实际 reference 从上一个 reference 向 `target_reference` 移动，但每个相邻有效 sample tick 的变化不得超过按两 tick economic time 的真实 elapsed time 折算的 1.0 bp/分钟。第 600 个样本以后 target 完全等于 4 小时 rolling median，仍受同一速率限制。切换 session 时切换到该 session 独立状态，禁止跨 session 混样本。

### 6.4 冻结原则

entry intent 与资金预留成功提交 ledger 的同一事务中保存 `reference_basis_at_entry_bps`。该笔交易直到 flat 都使用这个冻结值；运行中新 reference 只影响后续 episode，禁止移动已开仓交易的退出终点。

## 7. 机会定义与寿命

### 7.1 规范化可成交数学

对于每个容量目标 `N ∈ {1k, 5k, 10k, 20k}`，先按 §3.4 由 normalized mids 求固定共同 quantity `q_N`。深度不得反向缩小 `q_N`；若任一腿无法用当前完整可见 L2 对完整 `q_N` 做 FOK 预扫，该容量档为 `UnavailableInsufficientDepth`。

对于 canonical pair `A/B`，先把当前 reference 转成一组唯一的 reference-exit fair prices。MVP 使用“保持两 venue 当前 normalized mid 之和不变”的锚点；这是版本化 proxy model，不是对未来绝对价格的预测：

```text
R = 1 + reference_basis_bps / 10,000
anchor_sum_usd = normalized_mid_A_usd + normalized_mid_B_usd
reference_exit_B_usd = anchor_sum_usd / (1 + R)
reference_exit_A_usd = R × reference_exit_B_usd
```

随后全部先计算 USD，再统一除以 decision risk notional：

```text
SellA_BuyB:
  executable_entry_basis_bps
    = 10,000 × (sell_bid_vwap_A_usd / buy_ask_vwap_B_usd - 1)
  gross_capture_usd_proxy
    = q × (
        sell_bid_vwap_A_usd - buy_ask_vwap_B_usd
        - reference_exit_A_usd + reference_exit_B_usd
      )

BuyA_SellB:
  executable_entry_basis_bps
    = 10,000 × (buy_ask_vwap_A_usd / sell_bid_vwap_B_usd - 1)
  gross_capture_usd_proxy
    = q × (
        - buy_ask_vwap_A_usd + sell_bid_vwap_B_usd
        + reference_exit_A_usd - reference_exit_B_usd
      )

gross_convergence_capture_bps
  = 10,000 × gross_capture_usd_proxy / decision_risk_notional_usd
```

`executable_entry_basis_bps` 只用于可读归因，不直接与 fee bps 相减。`open_taker_fees_bps` 使用两条 decision entry FOK notionals；`reserved_close_taker_fees_bps` 使用同一 quantity 在当前两条反向 FOK notionals；realized fee 改用 latency 后 actual fill notional。任一反向 FOK 不完整时，exit fee/reserve 均为 Unavailable，该容量档 ineligible：

```text
fee_usd(notional, venue)
  = abs(notional) × venue_fee_rate_bps / 10,000

open_taker_fee_usd
  = fee_usd(entry_notional_A, A)
  + fee_usd(entry_notional_B, B)

reserved_close_taker_fee_usd
  = fee_usd(reverse_close_notional_A, A)
  + fee_usd(reverse_close_notional_B, B)

pair_fee_bps
  = 10,000 × pair_fee_usd / decision_risk_notional_usd
```

`exit_liquidity_reserve_bps` 使用同一 `q_N` 在当前反向 L2 立即平仓的 crossing/depth cost：

```text
SellA_BuyB reserve cash
  = q × max(0, buy_ask_vwap_A_usd - mid_A_usd)
  + q × max(0, mid_B_usd - sell_bid_vwap_B_usd)

BuyA_SellB reserve cash
  = q × max(0, mid_A_usd - sell_bid_vwap_A_usd)
  + q × max(0, buy_ask_vwap_B_usd - mid_B_usd)

exit_liquidity_reserve_bps
  = 10,000 × reserve_cash_usd / decision_risk_notional_usd
```

`latency_failure_reserve_bps` 必须作为版本化配置显式存在；当前配置为 5 bp，用于保守覆盖初步 paper 样本中的延迟和失败恢复损失，不代表已验证的损失上限。实际 latency adverse 和失败恢复损益仍通过 paper fills 体现。

MVP 不预测 funding rate。market eligibility 使用本次 observation 的 UTC 时间形成 prospective deadlines：`hypothetical_deadline_i = observation_time + venue_latency_i`。若任一 venue 的已公布 settlement 落在 `[min(hypothetical_deadlines), max(hypothetical_deadlines) + max_hold + max(exit_latencies)]` 内，该 scope ineligible；funding schedule 不可用时同样 ineligible。

entry transaction 捕获实际 `t0` 后、获取 mutex/预留资金前，必须用 `actual_deadline_i = t0_utc + venue_latency_i` 重新检查同一窗口。若 observation 到 commit 期间窗口跨入 settlement，写 `RejectedFundingWindowShift`，不创建生效 intent、不预留资金，但消耗 episode 唯一 attempt。通过两次检查的 candidate `funding_reserve_bps = 0`。

若数据阻塞令实际持仓意外跨越 settlement，adapter 将 venue rate 统一为“正 rate 表示 long pays short”，并按下式记录：

```text
position_sign = +1 for long, -1 for short
signed_funding_cash_flow_usd
  = -position_sign
    × abs(quantity × realized_settlement_mark_usd)
    × realized_funding_rate
```

实际 settlement rate/mark 任一不可验证时，trade 即使已经 flat 也进入 `FlatFundingUnavailable`，realized PnL 为 NULL，禁止按 0 处理。受影响 venue 的 equity/available capital 和组合 total equity 立即变为 Unavailable；该 venue 禁止所有新 exposure，只允许 reduce-only。若同一 run 内后来取得可验证 rate/mark，则以原 settlement identity 幂等补记 cash event 并恢复账户；report cutoff 前仍未恢复则本 run 验收 FAIL。

最终：

```text
candidate_net_bps
  = gross_convergence_capture_bps
  - open_taker_fees_bps
  - reserved_close_taker_fees_bps
  - exit_liquidity_reserve_bps
  - latency_failure_reserve_bps
  - funding_reserve_bps
```

10k scope 的 market eligibility 定义为：全部 §5 门禁通过、reference ready、`q_10k` 满足 min rules、两条 entry 和两条立即反向 close FOK 预扫均成功、funding calendar guard 通过，且 `candidate_net_bps > 0.5 bp`。这里的 0.5 bp 与 reference-hit 的退出容差一致，用来防止一个仅略高于零的边际在触发退出时被容差直接吃掉；它不是对退出设置 minimum profit。账户资金和互斥锁只决定是否能产生 paper intent，不改变市场机会是否存在。

### 7.2 episode key、仲裁和重新武装

episode key 固定为：

```text
run_id × session × ticker × canonical_venue_pair × direction
```

10k 首次 market eligible 时立即创建 episode，并固化 `reference_basis_at_episode_start_bps`；随后在同一 observation 尝试一次 paper entry。1k/5k/20k 只是 episode 的容量快照，不创建独立 episode。

若两个方向在同一 observation 都 eligible，两个市场 episode 都可记录，但只有 10k `candidate_net_bps` 较高者取得 entry 资格；完全相等时按方向 enum 固定排序。另一方向记录 `PairDirectionConflict`。

跨 venue pair 的仲裁也必须确定化：sequencer 对每个 distinct `economic_time_monotonic=t` 只创建一个 phase 6 `evaluation_batch`，其 affected scopes 是该 time slice 内全部 ingress、reference/session/funding timer 和 phase 3–5 action 的有序并集；多个同刻 origin 不得各自建立可争抢资金的 batch。`evaluation_batch_id = deterministic_id(run_id, t, sorted(origin_sequencer_item_keys))`。batch 内所有新 entry candidates 按 `candidate_net_bps DESC, ticker enum, canonical pair enum, direction enum, episode_id` 排序，依次在 ledger transaction 中条件获取两条 venue/ticker mutex。不同 batch 按 `t` 串行处理，先成功 commit 的 mutex 优先。不得依赖线程、hash-map 或 timer 回调顺序。

若资金不足、mutex 被占用，或 latency 后 FOK 失败，该 episode 的唯一 entry attempt 仍被消耗，禁止在同一 episode 内反复重试，从而避免选择性重试偏差。

episode 在以下任一条件发生时结束：

- `candidate_net_bps <= 0.5 bp`，即不再通过 reference-hit 容差对应的入场门槛；
- 10k 档不再有完整 FOK 深度；
- 行情、FX、reference 或 trust 失效；
- 产品或 session 不再可交易；
- run 停止。

平仓后若原 episode 仍未结束，不得再次开仓。只有旧 episode 已结束，并在至少一个有效 observation 中处于 non-eligible，随后重新 eligible，才创建新 episode 和新交易资格。

### 7.3 寿命与竞争代理的机械定义

market eligibility、episode state transition、max edge 和 entry arbitration 都在每个 sequencer economic-time slice 的 phase 6 立即计算；1 Hz 只限制 reference 采样与周期性 metric sample，不延迟不同 economic time 的交易，也不合并跨时间的状态转换。只有 economic time 完全相同的多个 origin 按 §7.2 合并为一个 batch。episode 在内存保留所有 boundary timestamps，但持久化仍只写 aggregate/checkpoint。

duration 使用相邻 event-driven eligibility valuations 的 monotonic elapsed time 累加，单个间隔最多计 2 秒；更长数据空洞不外推。`first_seen`、half/reference hit、eligible→ineligible 和 run stop 都以首个触发条件的 economic-time slice 为准。同一 time slice 先形成 §7.2 的唯一 `evaluation_batch`，完成全 batch 仲裁后再提交 transitions。

- `profitable_duration_ms`：reference/data 有效、10k FOK 完整且 candidate > 0.5 bp 的累计时间，不考虑账户资金和 mutex；
- `executable_duration_ms`：上述条件外再满足当时账户资金和 venue/ticker mutex 的累计时间；
- `time_to_half_reversion_ms`：从 `first_seen_at` 到首次 `candidate_net_bps <= entry_net_edge_bps / 2` 的时间；
- `time_to_reference_ms`：从 `first_seen_at` 到 signed mid basis 首次落入 `reference_basis_at_episode_start_bps ± 0.5 bp`，或相邻两个有效样本跨越该 reference 的时间；
- `survived_execution_latency`：分别在 `first_seen + venue_latency_i` 用各自 as-of book 判断两条假想腿是否都能 FOK，并在较晚 deadline 判断 10k candidate 是否仍为正；三项均满足才为 true，任一明确失败为 false，区间有数据空洞则为 NULL；
- 未在 episode 结束前发生 half/reference 的字段存 NULL，并记录 `censored_reason`，不得填 0。

每个 episode 还必须记录 `reference_basis_at_episode_start_bps`、first/last seen、max/entry/end edge、开始/最小/结束深度、close reason、是否产生交易及未产生原因，以及 1k/5k/10k/20k 在 start、max-edge、end 三个时点的容量快照。以上只能称为竞争压力代理，不得表述为识别了具体竞争者。
## 8. 固定费用与延迟

费用与延迟由版本化配置加载，不在运行时自动发现。

初始 taker fee：

- Hyperliquid xyz：0.9 bp；
- GRVT：4.5 bp；
- Lighter Standard：0 bp。

初始 taker latency：

- Hyperliquid xyz：50 ms；
- GRVT：50 ms；
- Lighter Standard：300 ms。

每次 run 必须在 `runs` 表和日报中记录 `fee_version`、`latency_model_version` 和各 venue 实际加载值。费用配置缺失、重复或无法解析时，不允许该 venue 进入模拟交易。

maker fee/rebate 不进入第一版计算。未来新增 maker 场景时必须与 taker 主结果分栏，不能混成一个数字。

## 9. 模拟账户、成交与退出状态机

```mermaid
stateDiagram-v2
    [*] --> EpisodeEligible
    EpisodeEligible --> IntentCommitted: ledger + reserve committed
    IntentCommitted --> Rejected: both legs reject
    IntentCommitted --> EntryLeggingFailure: one entry leg fills
    EntryLeggingFailure --> FlatRecovered: recovery fills
    IntentCommitted --> Open: both entry legs fill
    Open --> ExitPending: reference / max hold / stop
    ExitPending --> Closed: both exit legs fill
    ExitPending --> ExitLeggingFailure: one exit leg fills
    ExitLeggingFailure --> Closed: remaining exposure recovered
    Open --> OpenAtRunEnd: stop grace expires
```

### 9.1 初始账户与资金恒等式

每个独立 run 都从新的 paper account 开始：

- total capital：100,000 USD；
- Hyperliquid xyz：33,333.34 USD；
- Lighter Standard：33,333.33 USD；
- GRVT：33,333.33 USD；
- leverage：1×；
- 主交易档位：10,000 USD sizing target；decision/actual leg notional 均可因 spread、depth VWAP 和 latency 偏离。

entry intent 提交时，每个 venue 按 `abs(decision_FOK_notional_usd) × (1 + 2 × venue_fee_rate_bps / 10,000)` 原子预留，覆盖 collateral、预计开仓费和平仓费。fill time 若实际 notional/fee 需要更多资金，只能在同一账本事务内从该 venue 尚未预留的 available capital 扩展；不足则该腿在成交前失败为 `InsufficientCapitalAtFill`。不得透支或自动跨 venue 调拨。

空头开仓的卖出现金流只用于 PnL 对账，不增加可重复使用的 available capital。每个 venue 的 closed/unrealized PnL 由该 venue 自身 fills、fees、funding 和假想 close 唯一归属。

账户估值不使用自由运行的 1 Hz timer 或可由实现自行选择的缓存 cadence。权威 `AccountMark(state_view, as_of)` 是纯计算：`state_view` 必须显式为 `CommittedPreAction`，或为已经在当前 SQLite transaction 内应用完整候选 mutation、但尚未 commit 的 `ProspectivePostAction`。它使用该 state view 的 position/cash/reserve，以及 sequencer 已处理且 admission time 不晚于 `as_of` 的最后有效 Book/FX version，对该 venue 每个 open exposure 做完整反向 snapshot-FOK 并扣除 close fee；freshness、skew、trust 和 FX 均在 `as_of` 重检。相同 state view、BookState 和 `as_of` 必须得到相同结果。

每个可能改变账户的 transaction 固定执行：① 对 committed pre-state 计算 `PreActionMark`；② 在 transaction-local copy 中完整应用候选 reserve/fill/fee/funding/release 和状态转换；③ 对该 prospective post-state 计算 `PostActionMark`；④ 再按下述策略一次性 commit 或放弃候选 mutation。禁止只对 pre-state 估值后直接提交，也禁止先 commit 再补算 post-state。

- 增加 exposure 的 reserve/entry fill：`PreActionMark` 和 `PostActionMark` 都必须 Available，且 prospective post-state 的 available capital 不得为负；否则只原子写相应 `RejectedAccountMarkUnavailable`、`AccountMarkUnavailableAtFill` 或资金失败状态，候选 reserve/fill/fee/exposure 全部不生效。若另一 entry leg 已成交，按 entry legging recovery 处理；
- reduce-only exit/recovery，以及必须记账的 verified funding/release：mark 不可用不得阻止 mutation；仍提交真实 cash/fill/state，并把 `PostActionMark`、venue equity 和 available capital 保存为 `Unavailable`，直至后续确定时点恢复；
- phase 6 evaluation 只读取 `AccountMark(CommittedPreAction, batch_time)`；entry transaction 取得写锁并捕获实际 `t0` 后必须再次执行 pre-state mark 和 prospective reservation post-state mark；fill/recovery/exit/funding/reserve/release 使用该 action economic time 与 §9.3 的 as-of 边界；每分钟 checkpoint 固定在 `run_start_monotonic + n × 60 s`，读取 committed state。

普通 action 使用 admission time `<= as_of`；calendar cutoff/run-end 继续按 §10.2 使用严格 `< boundary` 的 `t-` 估值。中间 mark 只在内存使用，不逐行情写库。没有 open exposure 的 venue 不需要市场 mark；任一 required open exposure 无法完整 FOK 定价时，该 mark 为 `Unavailable`。每次账户 mutation 后必须满足：

```text
venue_equity
  = initial_venue_capital
  + closed_realized_pnl_allocated_to_venue
  + current_unrealized_pnl_allocated_to_venue

venue_available_capital
  = venue_equity - venue_reserved_capital

total_equity = sum(venue_equity)
```

entry fill 后，reservation 原子调整为 `abs(actual_entry_notional_usd) × (1 + venue_fee_rate_bps / 10,000)`；已支付 open fee 立即减少 equity。未平仓亏损可使 available capital 变为负数，此时禁止新 entry，但不得把它截成 0 来隐藏风险。position flat 或失败恢复完成后释放相应 reserved capital。

### 9.2 容量曲线

机会检测同时输出 1k、5k、10k、20k 的共同 quantity、两腿 L2 VWAP、actual notionals、candidate net edge 和最大可成交数量。只有 10k 档进入主账户 ledger 和总收益；其余档位只用于容量分析。

### 9.3 Entry intent 与 snapshot-FOK taker fill

两腿都使用 snapshot-FOK paper fill：

1. 先取得 `BEGIN IMMEDIATE` 写锁，再立即捕获 `t0_monotonic` 和 `t0_utc` 并重检 funding window；随后按 §9.1 计算 committed `PreActionMark`，条件获取两条 `ticker × venue` mutex，在 transaction-local state 建立 prospective reserves/trade/two intents/frozen reference，再计算 reservation `PostActionMark`。funding window 失败只写 `RejectedFundingWindowShift`，任一 mark 不可用写 `RejectedAccountMarkUnavailable`，prospective capital 为负写 `RejectedInsufficientCapital`，mutex 冲突写 `RejectedMutexOccupied`；这些分支都不让候选 reserve/trade/intent 生效。只有完整 prospective state commit 成功后 intent 才激活；t0 后的提交耗时计入 latency。transaction 必须在 1 秒内 commit，否则 rollback、无 intent 生效并进入 `LedgerFatal`；
2. 腿 `i` 的模拟到达时点是 `deadline_i = t0_monotonic + configured_venue_latency_i`；
3. BookState 在内存至少保留 2 秒的短窗口，并 pin 所有尚未结算 intent 所需 as-of version；每个 economic time 的 `BeforeTimeBundle` 也独立 pin 至 phase 2 完成。成交只能使用 sequencer admission time 不晚于 `deadline_i` 的最后一个 book/FX version，并按 deadline 检查 source age、skew、trust 和 FX，禁止读取 deadline 后才到达的数据；任何决策都不得因实现保留了更长的普通 unpinned ring 而改变；
4. entry fill transaction 先完整预扫冻结 quantity并计算 committed `PreActionMark`；然后在 transaction-local state 应用完整候选 fill、fee、reservation adjustment 和 exposure，计算 `ProspectivePostAction` mark。只有 entry-side FOK、两个 marks 和 prospective capital 全部有效才原子提交聚合 fill；否则只提交 intent 失败状态，候选 fill/fee/exposure 全部不生效。exit/recovery reduce-only 仍按 §9.1 在 post-mark 不可用时提交真实 fill；
5. 使用 100% 当前可见深度，不施加 haircut，也不向订单簿外推数量；
6. intent 一旦提交即 sticky，不得因为 latency 期间 edge 缩小或 episode 结束而取消。

sequencer 对所有外部输入、定时动作和策略评估使用统一键：

```text
(economic_time_monotonic ASC,
 phase_priority ASC,
 action_priority ASC,
 class_tie_key ASC)
```

每个 origin 先取得覆盖所有类型的唯一 `origin_sequencer_item_key`：ingress 为 `(Ingress, global_seq)`；scheduled action/timer 为 `(Scheduled, action_kind, stable_action_id, leg_id)`；cutoff 为 `(Cutoff, boundary_kind, boundary_id)`。phase 6 evaluation 的 `class_tie_key` 是 §7.2 的 `(Evaluation, evaluation_batch_id)`；batch 内 scope/candidate 顺序使用 canonical enum tuple。每个 key 都必须稳定且唯一，禁止使用 hash-map 遍历顺序、线程完成顺序或未定义的 timer callback sequence。

当 sequencer 即将处理新的 distinct economic time `t` 时，必须在任何 phase 0/1 item 前从“所有 `< t` item 已完成、所有 `= t` item 尚未执行”的状态固化唯一 immutable `BeforeTimeBundle(t)`。bundle 至少包含最后 Book/FX/trust version ids 与 committed position/account state，并 pin 到该时刻的 phase 2 完成；phase 0 cutoff 和 `ReferenceSampleTick(t)` 只能读取该 bundle，不能查询长度可配置的历史 ring 猜测 `t-`。

phase 固定为：

0. `CalendarCutoff` / report boundary snapshot，读取 `t-`；
1. Book/FX/trust ingress state update；
2. session/reference timer、verified funding settlement cash event 与低频 checkpoint；
3. due recovery fill；
4. due exit fill；
5. due entry fill；
6. opportunity/episode/exit-signal evaluation。

phase 2 内的 `action_priority` 固定为 session transition=0、verified funding settlement=1、`ReferenceSampleTick`=2、低频 checkpoint=3；同类 item 再用 `class_tie_key` 排序。reference tick 即使与 ingress 同刻也只读 `BeforeTimeBundle(tick)`，而 phase 6 的普通市场/账户计算读取已完成的 phase 1–5 状态。每个 origin 将受影响 scope 加入 time-slice set；phase 0–5 全部完成后只生成 §7.2 的一个 phase 6 batch。

paper action 内 `action_priority` 仍为 recovery=0、exit=1、entry=2。相同 deadline 时，先摄入 sequencer admission time ≤ deadline 的行情，再执行 reduce-only，再执行 entry，最后才用更新后的 account/mutex 做新 opportunity 仲裁。任何在该 deadline 开始处理后才 admission 的行情，其权威 receive/economic time 强制大于 deadline，不能回写成 as-of 数据。

scheduled deadline/cutoff 在创建时即进入 sequencer priority queue。所有业务 mutation 单线程按上述顺序提交；每个 action 完成账本事务后，下一个 item 才读取状态。这样 input backlog、OS timer 和线程调度都不能改变 fill、mutex 或 capital 结果。

所有会改变账本或报告的 item 必须持久化足以复现顺序的 `economic_time_monotonic`、phase、action priority、class_tie_key，以及适用的 source/global sequence；离线审计不得重新猜测事件先后。

正常情况下，两腿分别在自己的 deadline 生效；第二条 entry leg 成功提交后，trade 进入 `Open`，max-hold 计时从该时刻开始。

结果分支：

- 两腿均失败：释放全部预留，状态为具体 `Rejected*`，episode 的唯一 attempt 已消耗；
- 两腿均成功：形成配对仓位；
- 一腿成功、一腿失败：状态为 `EntryLeggingFailure`，禁止相关 venue/ticker 新 entry，并为已成交腿创建反向 recovery intent；recovery 仍需等待该 venue latency，并使用其 deadline 的 snapshot-FOK；
- recovery 因数据或深度再次失败：等待该 venue 下一次有效 book 后创建新的 recovery intent，每次都重新经历 venue latency，直至 flat；所有真实模拟 fill 和 fee 均入账。

资金充足检查只允许阻止增加 exposure 的 entry。exit/recovery 是 reduce-only paper action，只受数据门禁和 FOK 深度限制；无论 available capital 是否为负都必须继续尝试，fee/loss 可以让 equity 进一步为负。

MVP 不支持一条腿的 partial fill。未来若增加 partial fill，必须另行设计 quantity reconciliation 和恢复状态机，不能悄悄改变本规格。

### 9.4 正常退出、max hold 与退出失败

退出信号使用 §6.1 相同定义的当前 signed normalized mid basis。满足任一条件即生成 sticky exit signal：

- 当前 basis 落入 `reference_basis_at_entry_bps ± 0.5 bp`；
- 相邻两个有效样本从 reference 一侧直接穿越到另一侧，即使没有采样点恰好落在 ±0.5 bp 内；
- 本次 evaluation batch 涉及持仓的 ticker/pair，且该持仓方向的 10k candidate 不再 market eligible，生成 `EdgeInvalidated` reduce-only 退出；不在本次 batch 范围内的持仓不因缺少报价而触发此退出，但保留 max-hold 检查；
- 从 `Open` 开始已达到版本化 `max_hold_ms`（当前配置为 30 秒）；
- planned stop 要求清仓。

不设置 `minimum_profit_to_exit`。亏损、零收益和盈利均按规则如实落账。

退出两腿 intent 在一个账本事务中同时提交，并复用 §9.3 的 deadline、as-of book、snapshot-FOK 和 sticky 规则：

- 两腿均成功：trade flat，释放资金，写 numeric realized PnL；
- 两腿均失败：保持 `ExitPending`，在下一次两腿门禁和完整深度都有效时提交一组新 exit intents，并重新等待各自 latency；
- 一腿成功：状态为 `ExitLeggingFailure`，只对剩余 open leg 按下一有效 book + venue latency 重试，直至 flat；
- exit signal 或 max hold 到达时数据无效：状态为 `ExitBlockedDataInvalid`，记录阻塞时间，数据恢复后再提交 intent，禁止用旧盘口补成交。

正常停止先关闭新 entries，再给全部退出/恢复最多 60 秒 grace period。仍无法 flat 的交易标记 `OpenAtRunEnd`，保留真实 fills 和 exposure，不虚构平仓。

### 9.5 run 与重启边界

MVP 每次进程 invocation 都创建独立 run 和新的 100,000 USD paper account，不跨 run 续仓或复用资金。若进程异常终止，下一次启动把上一个未 planned-stop 的 run 标记为 `InterruptedAtCrash`；没有已持久化 fill 的 pending intent 视为零成交，已有 open exposure 不补造停机期间成交。若缺少 §11 定义的 cutoff/run-end valuation snapshot，历史 unrealized 必须为 `Unavailable`，不得拿重启后的当前 L2 回填。

预期的一日实验应使用一个连续 run。若同一上海日期存在多个独立 run，日报必须分 run 展示；不得把多次初始化的 100,000 USD 拼成一个“单账户日收益率”。

## 10. PnL、精度与账户口径

### 10.1 通用现金事件公式

每个 fill 先规范化为 USD signed cash flow：

- Buy：`signed_fill_cash_flow_usd = -quantity × fill_price_usd`；
- Sell：`signed_fill_cash_flow_usd = +quantity × fill_price_usd`；
- fee 是正数费用：`fee_usd = abs(fill_notional_usd) × fee_rate_bps / 10,000`；
- funding 使用 signed cash flow：收到为正，支付为负。

只有最终 flat 且所有实际跨越 funding settlement 都已验证的 trade 才写 numeric realized PnL：

```text
realized_net_pnl_usd
  = sum(all signed_fill_cash_flow_usd)
  - sum(all fee_usd)
  + sum(all signed_funding_cash_flow_usd)
```

正常配对交易通常有四个 fills；已恢复的 entry legging failure 通常有两个；exit legging failure 可能有四个以上的 intents，但只按实际完整 fills 入账。非 flat trade 或 `FlatFundingUnavailable` 的 `realized_net_pnl_usd` 必须为 NULL，不能把开仓现金流或未知 funding 当作已实现收益。

### 10.2 Unrealized 与总权益

运行服务在每个 Asia/Shanghai 日 cutoff 使用 sequencer economic time 严格小于 cutoff 的最新有效 L2；run-end timestamp 则在最后一个 grace action 完成后的下一 sequencer tick 生成，并同样读取该 boundary 的 `t-` 状态。服务对每个 open exposure，按同一 quantity 做“立即反向 snapshot-FOK”，并扣除实际 venue close fee；将既有 signed fills/fees/funding 与这组 hypothetical close cash flow/fees 合并，得到 liquidation-value unrealized PnL，并原子写入 `valuation_snapshots`。日报只能读取该 snapshot，不能事后用当前行情回填历史。任何 open leg 缺少有效数据或完整深度时，该 trade 和总账户 unrealized 为 `Unavailable`，不得用 mid、旧价或 0 代替。

在 run end 且所有 exposure/funding 均可定价时：

```text
run_ending_equity
  = 100,000
  + run_closed_realized_net_pnl
  + run_end_open_unrealized_net_pnl

run_total_pnl
  = run_ending_equity - 100,000
```

run report 可以把 closed realized 与 run-end unrealized 相加。calendar-day PnL 不得使用“当日 full realized + day-end unrealized”，而必须使用 §13.5 的 boundary-value 差额，避免跨午夜双计。只要任一 boundary exposure 不可定价，或区间内存在 unresolved `FlatFundingUnavailable`，相应 total PnL/return 为 `Unavailable`，同时仍单列已确认的 numeric trade attribution。
### 10.3 精度与禁止重复扣费

价格、quantity、FX、fee、cash flow、bps 和 PnL 全程使用 Decimal；SQLite 以规范十进制字符串存储，禁止 REAL。中间计算不舍入，报告显示统一四舍五入到 8 位小数；所有比较和对账在格式化前完成。

- L2 impact 已在 fill price 中，不再次扣除；
- slippage、latency adverse 和 recovery loss 只做归因，不再次扣减；
- fee 始终按 actual fill notional 计算；
- funding 只在跨越实际 settlement 且数据可验证时入账；
- 公开行情模式的真实账户收益状态始终为 `UnavailablePublicDataOnly`。

closed trade 分类为 win（PnL > 0）、loss（PnL < 0）或 flat（PnL = 0）。win rate = wins / (wins + losses)；分母为 0 时为 `Unavailable`，flat 不进入分母。

### 10.4 Legging recovery 归因

`recovery_adverse_usd` 只做归因，不进入 PnL 第二次扣减。每次 entry/exit legging failure 在结果已知的 `failure_detected_at`，对尚未 flat 的 exposure 用不晚于该时点的有效 L2 做一次同 quantity、同 venue fee 的 hypothetical snapshot-FOK：

```text
counterfactual_net_close_cashflow
  = hypothetical_signed_close_cashflow - hypothetical_close_fee

actual_net_recovery_cashflow
  = sum(actual recovery signed cashflows) - sum(actual recovery fees)

recovery_adverse_usd
  = counterfactual_net_close_cashflow - actual_net_recovery_cashflow
```

正值表示等待/retry 后更差，负值表示实际恢复更好。counterfactual FOK、FX 或 book 任一不可用时该 attribution 为 NULL 并记录 reason，但实际 trade PnL 仍完全按真实 paper fills 计算。多次 legging failure 分别记录，日报汇总 numeric 值并单列 unavailable count。

## 11. 精简持久化与事务边界

MVP 使用独立 paper ledger SQLite。以下是必须存在的逻辑表；实施时可以在不扩大热路径数据面的前提下规范字段名。

`runs`

- run identity、100k 初始账户、commit、开始/结束时间、monotonic/UTC tick anchors、venue/ticker scope；
- 完整 effective config JSON、config hash、fee/latency/reference model versions；
- planned stop、stop reason、fatal state 和数据质量摘要。

`reference_snapshots`

- scope/session、ReferenceSampleTick id、BeforeTimeBundle version ids、seed 来源、sample count、median、MAD、target 和 applied reference；
- 每 10 分钟、session 切换和 run 结束写一次。

`opportunity_episodes`

- §7.2 的唯一 key、10k reference/quantity/edge；
- start/max/end 的 1k/5k/10k/20k 容量快照；
- §7.3 的生命周期、censoring 和竞争代理指标；
- 状态转换写入，active episode 每 30 秒覆盖式 checkpoint，不保存逐秒 observation。

`paper_trades`

- trade/episode identity、方向、共同 quantity、decision/actual risk notional、frozen reference；
- entry/exit/recovery reason、状态、资金占用、各状态时间；
- gross/fees/funding/realized/unrealized；非 flat 或 `FlatFundingUnavailable` 的 realized 为 NULL。

`paper_intents`

- deterministic intent/leg id、open/close/recovery、venue/side/quantity；
- t0 monotonic/UTC、deadline、configured latency、decision/t0 account-mark identity、sequencer action key/class_tie_key、状态和失败原因；
- 所使用 book/FX as-of 上限。

`paper_fills`

- deterministic fill id、intent/trade id、venue、side、open/close/recovery；
- canonical quantity、venue quantity、quote currency；
- decision/deadline/commit time、sequencer execution key/class_tie_key、book generation/version、FX side/rate、pre/post AccountMark identities；
- VWAP、USD notional、signed USD cash flow、fee、consumed levels。

`paper_cash_events`

- funding 等非 fill 现金事件的 deterministic id、trade/venue、时间、signed USD amount、来源和证据状态。

`recovery_attributions`

- failure/trade identity、entry/exit、failure_detected_at、remaining quantity；
- counterfactual book/FX、hypothetical cash flow/fee；
- actual recovery cash flow/fee、recovery adverse 或 Unavailable reason。

`paper_mutexes`

- `run_id × ticker × venue` 唯一键、owner trade、acquired/released time；
- 从 Pending entry 持有到 reject/flat 或 run terminal；条件获取与资金预留同事务，释放与 terminal transition 同事务。

`valuation_snapshots`

- Asia/Shanghai cutoff 或 run-end identity、trade/account、boundary time 与 `t-` as-of time；
- 每条 hypothetical close leg 的 quantity、book/FX version、VWAP、cash flow、fee；
- FOK 不可用时保存 NULL value 和 machine-readable Unavailable reason；
- 同一 cutoff/trade 使用唯一键，重复生成必须幂等。

`account_snapshots`

- 每次 reserve/release/fill/funding mutation 后写一条，并在 `run_start + n × 60 s` 做低频 checkpoint；
- AccountMark state view（CommittedPreAction/ProspectivePostAction）、as-of、book/FX versions、Available/Unavailable reason；
- per-venue 和组合 available/reserved/equity/realized/unrealized。

`health_rollups`

- 每分钟记录 feed/FX/trust/source-age/skew、队列、DB/WAL bytes、增长率和错误计数。

### 11.1 原子性和幂等

以下 mutation 必须分别在单一 SQLite transaction 内提交：

1. conditional venue/ticker mutex acquisition + trade + two entry intents + frozen reference + two venue reserves；
2. fill + intent state + trade state + account mutation；
3. recovery/exit intent + reserve/state transition；
4. funding cash event + trade/account mutation；
5. reject/flat transition + mutex/reserve release + realized PnL；
6. cutoff/run-end valuation snapshots + account snapshot。

状态只有在事务成功后才对 paper engine 生效。所有 intent、fill 和 cash event 使用 deterministic id；相同 id 重试必须 no-op 或返回已提交结果，禁止重复收费或重复计 PnL。

行情消费可以继续在内存运行，但 ledger commit 失败时必须进入 `LedgerFatal`：暂停所有可能改变 paper position、资金或 PnL 的动作，不只是新 entry；继续记录最低限度 health，报告标记无效，禁止产生无法对账的收益。

### 11.2 数据量边界

默认不保存 raw WebSocket frames、逐 root 或 Stage 10–70 派生事件，也不为 replay 保存 debug 数据。不设每日数据库硬上限；系统必须记录 DB/WAL bytes、每小时增量、每表行数和 rows/hour。第一次真实 24 小时运行后再根据实测决定 retention 或 hard cap，不能预先用指数增长的数据模型替代精简 ledger。

## 12. 错误处理总表

- invalid/stale/untrusted/FX-unpriced：结束新 market episode，停止新 entry；open position 按 §9.4 等待；
- insufficient depth：snapshot-FOK 零成交，记录最大可成交数量；
- account mark unavailable：决策/t0 为 `RejectedAccountMarkUnavailable`，fill time 为 `AccountMarkUnavailableAtFill`；
- insufficient capital：决策时为 `RejectedInsufficientCapital`，fill time 为 `InsufficientCapitalAtFill`；
- entry one-leg failure：`EntryLeggingFailure` 并按 venue latency 循环恢复到 flat；
- exit one-leg failure：`ExitLeggingFailure` 并只恢复剩余 exposure；
- exit signal 时数据无效：`ExitBlockedDataInvalid`，恢复后重新创建 intent；
- reference 样本不足且无 seed：observe-only；
- fee/latency/config 或 funding schedule 无效：对应 venue ineligible，核心 coverage 验收失败；
- 持仓实际跨越 funding settlement 但 rate/mark 不可验证：`FlatFundingUnavailable`，realized/total return 为 NULL/Unavailable；
- ledger transaction 失败：`LedgerFatal`，暂停全部 paper mutation；
- 正常停止：关闭新 entries，执行 60 秒退出 grace；未 flat 为 `OpenAtRunEnd`；
- 异常停止：下一 invocation 将旧 run 标记 `InterruptedAtCrash`，不补造停机成交。

任何错误都必须同时拥有 machine-readable reason code 和可读说明；`Unavailable` 与数值 0 必须严格区分。

## 13. 日报与精确对账

planned stop 时生成 `[run_start, run_end]` 的 run report，同时按 Asia/Shanghai 半开区间 `[day_start, day_end)` 生成 calendar-day reports。calendar boundary 固定读取 `trade/account value at t-`；economic time 恰好等于 cutoff 的 fill、funding、flat 或 input 均在 cutoff snapshot 之后处理，归入下一半开区间。两类报告都输出 Markdown、CSV 和 JSON，且三种格式必须来自同一个 in-memory report model。用户“一日 run”的主收益结论取 run report；calendar reports 用于跨日归档。

归属规则：

- episode 归入 `first_seen_at` 所在日期；
- flat trade 的全部 realized PnL 作为 non-additive `trade_close_attribution` 归入 `realized_at` 所在日期；它不直接加入 calendar-day total；
- cutoff 尚未 flat 的 exposure 使用持久化 `valuation_snapshots` 形成 boundary value；day-start 与 day-end 的差额进入 calendar total；
- 跨午夜不拆分 trade-close attribution，但 calendar PnL 只计本日 boundary-value 变化；
- 多个独立 run 必须分 run 展示。

### 13.1 账户结果

- 初始/结束权益；
- run report 的 realized/end-unrealized/total PnL；calendar report 的 opening/ending liquidation equity 与 boundary-change total；
- 固定本金收益率；
- 最大、按 mutation 时间线做 time-weighted 的平均资金占用；
- 每 1,000 USD 归一化收益；
- per-venue 资金利用率。

run report 在 total PnL 可用时使用：

```text
fixed_100k_run_return = run_total_pnl_usd / 100,000
normalized_pnl_per_1k = run_total_pnl_usd / 100
```

每个 run 在 calendar day 的有效边界为 `t0=max(day_start, run_start)`、`t1=min(day_end, run_end_or_cutoff)`。calendar-day return 使用 `t0` persisted liquidation equity 为分母；如果 run 在当日才启动，则 opening equity 是 100,000 USD。只有一个连续、非 fatal 的 designated run 时才输出单账户 calendar return。若同日有多个独立初始化账户，仍可汇总 numeric realized 美元，但合并 fixed-capital return 必须为 `UnavailableMultipleIndependentRuns`，并分别显示每个 run 的收益率。

### 13.2 交易结果

- trades、wins、losses、flats、win rate；
- gross、open fees、close fees、funding、full-trade net attribution，以及 calendar boundary contribution；
- 按 ticker、venue pair、方向、session、run 拆分；
- 按退出/失败原因拆分；
- holding duration median/P95；
- entry/exit legging failures、恢复次数、`recovery_adverse_usd` 与 unavailable count；
- open/unpriceable exposure 和 `FlatFundingUnavailable` 单列。

### 13.3 机会与竞争代理

- episode 数量；
- profitable/executable duration median/P95；
- survived-latency 的 true/false/null 数量和比例；
- time-to-half-reversion、time-to-reference 及 censored 数；
- 最大/中位 candidate edge；
- 1k/5k/10k/20k 容量曲线；
- 因深度、资金、数据质量、mutex 或方向冲突而未交易的机会。

### 13.4 数据质量与存储

- 18 个核心 pair/ticker scope、三个 venue 原始 feed 和 FX 的 ready/coverage；
- stale、gap、reconnect、clock/skew incidents；
- run 是否达到 §14.4 的结论资格；
- DB/WAL 最终大小、每小时增长、每表行数和 rows/hour；
- 若 coverage 不合格，结论只能是 `InsufficientData`，不能是 No Opportunity。

### 13.5 对账恒等式与跨日 bridge

应用层逐个解析 Decimal string 后执行精确求和，禁止依赖 SQLite `SUM(REAL)`。定义每笔 trade 在边界 `t` 严格之前的累计价值：

```text
trade_value_before(t) =
  0
    if no fill has economic_time < t
  persisted liquidation unrealized PnL at t-
    if exposure is open at t-
  final realized_net_pnl_usd
    if flat transition economic_time < t
  Unavailable
    if required valuation or funding is unavailable
```

由此得到唯一的 run/calendar 口径：

```text
trade.realized_net_pnl_usd
  = DecimalSum(trade signed fill cash flows)
  - DecimalSum(trade fees)
  + DecimalSum(trade signed funding cash flows)

run_liquidation_equity_before(t)
  = 100,000 + DecimalSum(trade_value_before(t))

run_total_pnl
  = run_liquidation_equity_before(run_end) - 100,000

calendar_day_pnl_for_run
  = run_liquidation_equity_before(t1)
  - run_liquidation_equity_before(t0)
  = DecimalSum(trade_value_before(t1) - trade_value_before(t0))

calendar_day_return_for_run
  = calendar_day_pnl_for_run / run_liquidation_equity_before(t0)

trade_close_attribution_for_day
  = DecimalSum(
      paper_trades.realized_net_pnl_usd
      WHERE realized_net_pnl_usd IS NOT NULL
        AND realized_at in [day_start, day_end)
    )
```

`trade_close_attribution_for_day` 与 day-end unrealized 是分析列，不相加形成 calendar total。这样一笔首日 unrealized +10、次日 realized +15 的交易，首日贡献 +10、次日只贡献 +5，而 run total 仍为 +15。

每个 run 独立验证上述恒等式；同日多个 run 可汇总 numeric `calendar_day_pnl_for_run`，但不得生成合并 fixed-capital return。非 flat、`FlatFundingUnavailable` 和任何 NULL 不参与 realized attribution；任何 boundary value 为 Unavailable 时，相应 calendar/run total 也为 Unavailable。若任一恒等式不成立，report 状态必须为 `ReconciliationFailed`，不得发布 PASS 结果。

缺失值在内部 report model 和 JSON 中为 `null`，CSV 为空字段，Markdown 显示 `Unavailable`；任何格式都不得写成数值 0。

## 14. 测试与验收

### 14.1 当前仓库审计基线

截至本设计批准日，当前 `main` 不具备本 MVP 的完成证据：

- tracked Rust 源文件存在非法 UTF-8，clean workspace build 无法通过；
- 已提交的 V8 acceptance 结论仍是 FAIL，没有真实连续 60 分钟或 24 小时 PASS；
- 最近的手工 live 尝试出现 derived queue overflow，旧全量持久化路径在数分钟内产生 GiB 级数据；
- 现有 soak 判定使用请求运行时长和 rollup 代理 readiness，未证明严格 ready elapsed，也未把 FX priced/ready 纳入连续门禁；
- 当前系统没有本设计定义的 episode → paper fills → PnL ledger → daily report 闭环。

因此旧 SelfTest、短 run、raw/derived 行数或进程存活都不能作为新 MVP 的验收替代品。

### 14.2 构建前置门

- 所有 tracked Rust 文件严格 UTF-8；
- fresh target 下 `cargo fmt --all -- --check`；
- `cargo clippy --workspace --all-targets -- -D warnings`；
- `cargo test --workspace`；
- release build；
- 三个交付 binary 绑定同一 commit、config hash 和 SHA256 provenance；
- monitor 不包含认证、签名或真实 order submit。

任何一项失败，T0 和后续 live 验收均为 FAIL。

### 14.3 确定性测试

至少覆盖：

- snapshot/delta 的 bid/ask 排序、删除、gap、generation 和 rebuild；
- source-age 精确边界、pair skew、FX bid/ask、sequencer total order 和 as-of deadline；
- run-start anchored reference ticks、BeforeTimeBundle predecessor pin、tick 同刻 ingress/session boundary、不同普通 ring retention 结果不变、invalid gap 无补采，以及 fixed seed、无 seed 第 60 样本 bootstrap、60→600 blend、rolling median 和 rate limit；
- session 隔离与 active trade reference freeze；
- canonical quantity/lot rounding，以及 1k/5k/10k/20k 两腿 FOK VWAP；
- §7.1 两方向 basis、fee、exit reserve、funding reserve 和 candidate 恒等式；
- episode key、ingress/timer 同刻 origin 合并为唯一 evaluation batch、双方向与跨 pair 全局仲裁、mutex、唯一 attempt、结束和重新武装；
- deadline 后到达 book 不得用于 fill；input/deadline backlog collision 服从统一 sequencer，相同 deadline reduce-only 优先；
- snapshot-FOK 全成或零成、latency 后价格变化和资金扩展失败；
- 两腿成功、两腿失败、entry legging、exit legging、多次 recovery 与 counterfactual attribution；
- median band、跨越 reference、max hold、data-invalid delayed exit、planned-stop grace；
- prospective/actual funding window 边界、`RejectedFundingWindowShift`、意外 settlement 正负现金流与 `FlatFundingUnavailable`；
- 通用 cash-event PnL，覆盖 2 fills、4 fills、open/null；
- AccountMark pre-state→prospective post-state→commit 顺序、entry abort 与 reduce-only commit 分支、decision/t0/fill-time 重检、Unavailable 门禁、Decimal 精确性、账户恒等式、reserve/release、short proceeds 不复用；
- deterministic id 的事务重试不重复 fill/fee；
- exact-cutoff fill/funding/flat 归入下一日、cutoff/run-end valuation snapshot、+10/+15 跨午夜 bridge、多个 run、Unavailable/null 和 ledger/report 精确对账；
- raw/derived/replay 默认不在 live 热路径。

### 14.4 真实公开行情门

10 分钟 smoke：

- 5 分钟内 18 个核心 pair/ticker scope 全部完成 discovery、单位规范化并至少产生一次同步有效 observation；
- 三个 venue 的 18 条核心 venue/ticker feed 均持续 book update；
- USDT/USD 与 USDC/USD 均 priced；
- 无 L2 invariant、queue overflow、`LedgerFatal`；
- reference、opportunity engine、paper ledger 和 health rollup 均可查询；
- raw/derived/replay 默认写入为 0；
- 无任何真实执行能力。

60 分钟 MVP gate 使用“累计合格 ready 时间”，不是请求运行时长，也不是要求墙钟连续 60 分钟零抖动：

- `qualified_ready`：同一时刻 18 条核心 feed 全部 strict usable、18 个 pair/ticker 全部门禁可评估、当前 session 的 18 个 reference 全部 ready、funding calendar guard 可判定、两个 FX ready/priced、reference/opportunity heartbeat 正常，且 ledger 非 fatal；
- `t_first_all_ready`：第一次 `qualified_ready=true` 的 monotonic 时刻；启动后 5 分钟内未出现则 FAIL；
- `qualified_ready_elapsed_ms`：从 `t_first_all_ready` 起，仅累加 `qualified_ready=true` 的实际 monotonic interval；observation gap 不累加；
- 当累计值首次达到 `3,600,000 ms` 时触发 planned stop，`stop_reason=duration`；
- coverage 与最长中断均在 `[t_first_all_ready, t_qualified_target_reached]` 这个 enclosing wall interval 内计算。

随后必须满足：

- `qualified_ready_elapsed_ms >= 3,600,000`、`planned_stop=true` 且 `stop_reason=duration`；
- 每个核心 venue/ticker feed strict-usable coverage ≥ 95%；
- 每个核心 pair/ticker 每秒可评估 slot coverage ≥ 95%；
- 两个 FX pair priced/ready coverage ≥ 99%；
- 任一核心 feed/FX 单次连续不可用不超过 60 秒；
- opportunity/reference heartbeat ≥ 95% 的一秒 slots；
- queue overflow、L2 invariant、ledger fatal、reconciliation failure、`FlatFundingUnavailable` 均为 0；
- 停止时内部工作队列清空，DB/WAL 可 checkpoint；
- DB 只增长 §11 的精简表，raw frame 与逐阶段 derived rows 为 0，并输出实际 bytes/hour 与 rows/hour；
- 每个 episode 都有明确 traded/not-traded reason；每个 entry attempt 最终必须为 `Rejected*`、`FlatRecovered`/`Closed` 或 `OpenAtRunEnd`，且全部可对账。合法 reject 不使 gate 失败；若没有 opportunity，只有以上 coverage 全部合格才能输出 No Opportunity；
- 每个 run-end open exposure 都有 persisted valuation snapshot 或明确 Unavailable row；
- Markdown/CSV/JSON 一致，账本、账户和 report 的 Decimal 恒等式全部成立；
- 全程不使用 synthetic feed、synthetic fill 或真实交易能力。

24 小时不是首次实现 gate。60 分钟 PASS 后，由用户运行一个连续的一日 run，用于观察收益、机会寿命和 DB 增长，再决定 retention、参数修正和自动交易阶段。

## 15. 实施 Task 列表

### T0：恢复可信构建

- 修复全部非法 UTF-8；
- 建立 clean build provenance；
- 通过 §14.2 全部离线门。

**完成标准：** fresh target 的 fmt、clippy、workspace tests、release build 全绿，且产物可追溯到同一 commit/config。

### T1：权威内存订单簿

- 建立统一 AuthoritativeEventSequencer、BeforeTimeBundle 与 unique time-slice evaluation batch，并修复排序、generation、gap、rebuild、source-age；
- 增加至少 2 秒且能 pin pending-intent as-of version 的 book/FX ring；
- opportunity 和 fill 只读取权威 BookState/as-of view。

**完成标准：** §14.3 的 book 与 as-of 确定性测试通过。

### T2：瘦身 live 热路径

- 将实时机会判断从 raw fsync、replay 和全量 derived 持久化解耦；
- 按受影响 scope 增量计算；
- 默认关闭 raw/derived/replay 数据写入，只保留 health counters。

**完成标准：** live 默认路径不创建 raw/逐阶段 derived rows，且行情消费不被非关键 DB 写阻塞。

### T3：ReferenceBasisEstimator

- 实现 run-start anchored ReferenceSampleTick、seed lookup、无 seed bootstrap、rolling median/MAD 和速率限制；
- session 隔离；
- entry reference freeze。

**完成标准：** tick anchor/as-of、fixed/no-seed、60→600、session 和 freeze 测试通过。

### T4：固定成本、FX 与容量定价

- 版本化 taker fee、latency 和门禁参数；
- direction-correct FX；
- common quantity、1k/5k/10k/20k snapshot-FOK VWAP；
- §7.1 的完整 candidate math 和 funding calendar guard。

**完成标准：** 两方向所有现金与 bps 公式可由 fixture 精确重算。

### T5：精简 PaperLedger

- 建立 §11 schema、Decimal codec、deterministic ids；
- 实现 mutex/reserve/intent/fill/trade/account/valuation 的原子事务；
- 写失败 fail closed；
- DB/WAL/rows 增长指标。

**完成标准：** crash/retry 不重复记账，账户与交易恒等式通过。

### T6：OpportunityEpisodeEngine

- 10k 驱动 episode；
- 实现 ingress/timer origin 合并、双方向/跨 pair 全局仲裁、venue/ticker mutex、唯一 attempt 和重新武装；
- 聚合寿命、censoring、survived-latency 与容量快照。

**完成标准：** 每个 observation 序列产生唯一、可预测的 episode 与 intent 资格。

### T7：PaperExecutionPort 与账户

- 100k 新 run、per-venue reserve、10k 主档位；
- deterministic AccountMark pre/post state views 与 decision/t0/action-time 资金重检；
- deadline as-of snapshot-FOK fills 与 unified sequencer action order；
- median/cross-reference/max-hold/planned-stop exit；
- entry/exit legging recovery 与 `recovery_adverse_usd`；
- 通用 cash-event realized/unrealized PnL；
- cutoff/run-end valuation snapshots。

**完成标准：** AccountMark、资金门禁及所有正常/异常状态最终可确定重算并对账；非 flat 不伪造 realized。

### T8：日报与对账

- 账户、交易、机会、竞争代理、容量、coverage 和 DB 增长报告；
- Asia/Shanghai boundary-value 跨日 bridge 与多 run 规则；
- Markdown/CSV/JSON 同源；
- Decimal 精确恒等。

**完成标准：** fixture 和真实 run 都能只从 ledger（包括 persisted valuation snapshots）独立重建相同报告。

### T9：真实 smoke 与 60 分钟验收

- 执行 §14.4 的三 venue + FX smoke；
- 执行累计 `qualified_ready_elapsed_ms` 达 60 分钟的 gate；
- 输出一日用户运行命令、停止流程和 runbook。

**完成标准：** 60 分钟真实公开行情 gate 全部 PASS；否则 MVP 仍为未完成。

每个 Task 都必须先写失败测试，再做最小实现，并由独立 reviewer 检查。按 T0→T9 的依赖顺序推进；不得用扩大队列、恢复全量持久化、降低 coverage 分母或 synthetic 数据绕过验收。

## 16. 未来自动交易兼容性

本阶段只实现 `PaperExecutionPort`。机会、intent、fill、账户和 ledger 接口需要保持边界清晰，使未来可以新增 `LiveExecutionPort`，但不得为了未来能力提前加入认证或真实下单代码。

进入自动交易阶段前必须另行设计并批准：

- API key/签名与权限隔离；
- order idempotency；
- partial fill 和 cancel/replace；
- per-venue margin/position reconciliation；
- kill switch；
- 真实账户风险限制；
- paper/live shadow comparison；
- 小资金灰度和独立安全审计。

## 17. 新会话接手说明

新的实施会话必须：

1. 先完整阅读本文；
2. 将本文视为当前权威产品规格；
3. 不恢复 replay-first 或全量 derived-store 目标；
4. 先使用 `superpowers:writing-plans` 将 T0→T9 拆成逐步实施计划；
5. 按该计划和 T0→T9 的依赖顺序推进；
6. 每个 Task 使用独立实现与 review gate；
7. 在 60 分钟真实公开行情验收通过前不得宣称 MVP 完成；
8. 不实现任何真实交易能力。
