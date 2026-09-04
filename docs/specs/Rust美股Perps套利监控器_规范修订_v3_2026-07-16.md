---
type: reference
created: 2026-07-16
area: "[[Finance]]"
tags: [research, Rust, perps, HFT, 规范修订, 程序化交易]
status: complete
---
# Rust 美股 Perps 套利监控器：规范修订 v3

> [!important] 最高优先级
> 本文件是第二轮 Reader Test 后的规范修订，优先级高于 [[Rust美股Perps套利监控器_可执行规格_2026-07-16]]、设计交接与所有旧提示词。未来只使用 [[SE_Rust美股Perps套利监控器开发提示词_v3]]。未被本文件改写的部分继续沿用 v2 可执行规格。

## 1. repo 路径

用户提供的绝对路径就是 repo root。代理不得再追加一层 `perps-arb-lab`，避免出现 `.../perps-arb-lab/perps-arb-lab`。如果目录名不是 `perps-arb-lab`，只在 README 记录逻辑项目名，不重命名用户目录。

## 2. 价格单位与 multiplier

### instrument 必填字段

```text
venue_price_unit:
  QuotePerCanonicalUnit
  QuotePerContract

contract_size_canonical
contract_lot_step
canonical_quantity_scale
```

- `contract_size_canonical`：一个 contract 对应的 canonical underlying 数量，例如每合约对应多少股。
- `contract_lot_step`：venue 允许的最小 contract 数量增量。
- `canonical_lot_step = contract_size_canonical × contract_lot_step`。

### 单位价格

```text
if QuotePerCanonicalUnit:
    unit_price_quote = venue_price

if QuotePerContract:
    unit_price_quote = venue_price / contract_size_canonical

sell_unit_price_usd = bid_unit_price_quote × quote_fx_bid
buy_unit_price_usd  = ask_unit_price_quote × quote_fx_ask
```

禁止无条件乘 multiplier。所有 Decimal 运算先检查 `contract_size_canonical > 0`。

### 两腿必须使用相同 canonical 数量

一个 target USD bucket 先转换为参考 canonical 数量，再向下取整到两端共同可表达的数量：

1. `raw_canonical_qty = target_usd / reference_unit_price_usd`。
2. 将两个 venue 的 `canonical_lot_step` 转为相同整数 scale。
3. 计算两个 rational step 的最小公共可表达步长。
4. `common_canonical_qty` 向下取整，确保两腿 canonical 数量完全相同。
5. 分别换算成两个 venue 的 contract quantity 并再次验证。

```text
canonical_qty_a == canonical_qty_b
```

Decimal 量化后仍不相等时，该 size bucket 为 `UnhedgeableLot`。不得使用“两个 venue 各自接近 target USD”的方式制造数量不一致。

报告同时保存：

```text
target_bucket_usd
common_canonical_qty
actual_buy_notional_usd
actual_sell_notional_usd
rounding_residual_usd
```

## 3. 全局 ingress 与两类时间

### 单一 ingress coordinator

所有公开行情、FX、venue health、timer、配置和模拟事件先进入单一 ingress coordinator。coordinator 串行分配：

```text
ingest_seq: u64
receive_wall_time_utc_ns: i128
receive_monotonic_ns: u128
```

- `ingest_seq` 是全局唯一顺序，也是 replay 的唯一 tie-breaker。
- wall time 用于 source age、日报日期和跨系统观测。
- monotonic time 从 run start 计，用于 duration、timeout、skew 和 latency；不得和 wall time混用。
- replay 保留原始 `ingest_seq` 和记录的时间；不能在 replay 时按 source time 重排。

### as-of 规则

在处理 `decision_ingest_seq = N` 时，只能读取 `ingest_seq ≤ N` 的 Book、FX、fee、health 和 config version。禁止读取 coordinator 已收到但尚未处理的“最新值”。

以下输入都会触发 pair 重新评估：

- BookVersion 变化。
- FX bid / ask 或 FX health 变化。
- fee / instrument / config version 变化。
- venue health 变化。
- 25ms monotonic timer tick。

timer tick 只维护 stale、lifecycle 和 health，不增加“同步市场状态”计数。

### 稳定价格不会误关闭

机会不会因为“250ms 内价格未变化”而关闭。只要 timer 重新评估时两端簿和 FX 仍满足 source age、health 与 skew，lifecycle 可以继续。关闭条件是实际 stale、gap、invalid、threshold crossing、session / report boundary 或配置变化。

## 4. 唯一键修订

### `PairId`

```text
pair_id = hash(
  canonical_instrument_id,
  min(venue_a, venue_b),
  max(venue_a, venue_b)
)
```

因此 pair 已包含 ticker / share class / instrument type，不是 venue-only ID。

### `StateId`

```text
state_id = hash(
  run_id,
  canonical_instrument_id,
  pair_id,
  book_generation_a,
  local_version_a,
  book_generation_b,
  local_version_b,
  fx_version_set,
  fee_version,
  config_version
)
```

### `OpportunityId`

```text
opportunity_id = hash(
  pair_id,
  direction,
  target_bucket_usd,
  open_state_id,
  config_version,
  cohort_id
)
```

四档金额和两个方向拥有各自 lifecycle。跨报告日期或 session 切段时使用新的 `opportunity_id`，但共享 `root_opportunity_id`。

## 5. snapshot / delta 原子切换

### `SequenceCursor`

adapter 必须选择一种官方语义：

```text
FullSnapshotNoSequence
Single { current }
Range { first, last }
PreviousCurrent { previous, current }
```

`SequenceContinuity` trait 由 adapter 实现连续性判定；不得把所有 venue 强制压成单个 `u64`。

### actor 所有权与 mailbox 顺序

每个订单簿由一个 book actor 独占修改；WS reader 和 snapshot fetcher 不能直接写簿，只能把带 `ingest_seq` 的消息送入 actor mailbox。

流程：

1. actor 进入 `Buffering`，所有 delta 追加到有序 `VecDeque`。
2. snapshot fetcher 返回 snapshot 和官方 cursor，作为一个 mailbox 消息。
3. actor 进入 `ReplayingBuffered`，丢弃不晚于 snapshot 的 delta。
4. actor 按官方 cursor 连续应用当前 buffer。
5. replay 期间新 delta 仍以 mailbox 消息排队；actor 每次 drain 后检查 mailbox 中已到达的更晚 delta，继续追平。
6. 只有 buffer 已连续应用到 actor 当前已接收的最大 `ingest_seq`，且下一 mailbox 消息不存在更早 cursor 时，才在 actor 内一次状态转换为 `Healthy`。
7. 转为 Healthy 后，后续 mailbox 消息仍按 `ingest_seq` 处理，不存在共享临界区。

任何连续性失败、buffer 上限溢出或 snapshot cursor 无法对齐，立即增加 generation 并重新构建。

Hyperliquid 选择 `FullSnapshotNoSequence`，不执行 delta fixture；测试矩阵明确标记 `not_applicable`，不能伪造 gap 用例。

## 6. M1 cohort 与阈值冻结

### `CohortId`

```text
cohort_id = hash(
  code_version,
  config_version,
  instrument_metadata_version,
  fx_provider_version,
  fee_version,
  adapter_schema_versions,
  pair_id,
  target_bucket_usd,
  session_class
)
```

- 相同 cohort 可跨 run 累积。
- 任一组成版本变化，旧 cohort 关闭，新 cohort 从 0 开始。
- ticker 没有同时挂牌、registry 不合格或 pair 被禁用时，该组合记为 `Unsupported`，不进入状态数和 coverage 分母。

### 冷启动阈值

动态 p95 模型未合格前使用：

```text
cold_start_floor =
  complete_roundtrip_fee
  + configured_latency_buffer_bps
  + configured_failure_buffer_bps
  + max(5bp, 0.5 × complete_roundtrip_fee)
```

M0 默认 `latency_buffer=5bp`、`failure_buffer=5bp`，全部写入配置与报告。冷启动期间只能输出 `Observed`，不能输出 `Candidate For Paper`。

### 动态阈值

- 每个 cohort 累计至少 100,000 个完整 taker-taker 模拟 roundtrip 样本后，生成一个不可变 `cost_model_version`。
- p95 使用 nearest-rank：排序后取 `ceil(0.95 × N)` 的样本。
- 模型只使用冻结前已完成的样本；新 lifecycle 使用最近一个已冻结版本，避免 look-ahead。
- 新模型只在 lifecycle 全部按边界关闭后生效，并产生新 cohort / config version。

## 7. M1 session 与分母

### session 边界（America/New_York）

```text
pre_market:      04:00–09:30 ET 的 NYSE 交易日
regular:        09:30–官方收盘 ET
post_market:    官方收盘–20:00 ET
overnight_closed:20:00–次日04:00 ET，以及交易日假日的工作日时段
weekend:        周六00:00–周一04:00 ET
```

半日市的官方收盘通常由版本化 NYSE calendar 提供；post-market 从实际官方收盘开始。calendar 文件必须有来源、生成日期和哈希。

### coverage

每个 `cohort_id`：

```text
pair_valid_time_ratio =
双方簿与FX同时严格健康的monotonic累计时长
/ eligible_session内monitor应在线的monotonic累计时长
```

- 启动 5s warm-up、计划维护、本机明确停机和非支持组合不进分母。
- 意外进程退出、venue down、FX down、stale 和 gap 进入分母。
- 进程意外终止后，以 run manifest 的最后心跳到配置的监控窗口结束之间记为 invalid，除非外部 supervisor 明确记录 planned stop。

### rebuild attempt

- 分母：每次 `Invalid / Stale / Down → Rebuilding`。
- 成功：同 generation 在 5s 内进入 Healthy。
- 失败：超过 5s、进程意外结束或再次增加 generation。
- M1 要求成功率 100%，p99 ≤ 5s；计划停机中断的 attempt 标为 `CancelledPlanned`，不进分母。

### 持续桶

50 / 100 / 250 / 500ms 是**累计 survivorship 阈值**：

```text
count(duration >= 50ms)
count(duration >= 100ms)
count(duration >= 250ms)
count(duration >= 500ms)
```

不是互斥区间。每个 cohort 每个阈值至少 30 个 closed lifecycle，才估计频率。

## 8. 报告日与 lifecycle 归属

- 上海日期边界或 NY session class 变化时，当前 lifecycle 关闭为 `ClosedBoundary`。
- 若价差仍满足开仓条件，在新边界立即用新 `opportunity_id` 重开，并继承 `root_opportunity_id`。
- 每个 segment 只计入其打开时的上海报告日和 session class，不双计。
- root-level 连续持续时间另存于 `cross_boundary_chains.json`，不参与单日机会次数。
- PnL、duration bucket 和频率都以 segment 为单位；报告可以另展示 root chain 总持续时间。

## 9. 全局原始事件日志与崩溃协议

Parquet 不直接承担热路径唯一真值。新增 `RawEventLog`：

- 单 ingress coordinator 按 `ingest_seq` 写分段 append-only framed log。
- 每条记录包含长度、schema version、ingest seq、payload 和 checksum。
- 批量 fsync 后，事件才可发布给 book actor 与派生处理器。
- active segment 崩溃恢复时扫描到最后一个有效 checksum，截断损坏尾部。

### compaction

1. seal raw segment 并记录最高 ingest seq。
2. 从 sealed segment 生成临时 Parquet。
3. 校验行数、ingest range 和 checksum。
4. 原子 rename 为 finalized Parquet。
5. SQLite transaction 注册 partition hash、ingest range 和 source segment。
6. 注册成功后 raw segment 才可按保留策略归档；M0 默认不删除。

SQLite `partition_manifest` 是 Parquet 注册真值，sealed raw log 是最终 replay 真值。发现 finalized 但未注册的 Parquet 时：验证后注册；重叠或校验失败则隔离。禁止直接自动采用。

### control state

- 派生控制状态保存 `last_applied_ingest_seq`、config hash 和 raw segment hash。
- SQLite 控制事务只能提交到已 fsync 的 raw ingest seq。
- 恢复时若控制状态领先于有效 raw log，回滚到最近 checkpoint 并从 raw log 重放。

### replay 顺序

- 唯一顺序键是 `ingest_seq`。
- 不按 source time、wall time 或 venue sequence 重新排序。
- canonical semantic hash 按 ingest seq 产生的领域事件顺序计算，排除非确定 ID 与 process time。

## 10. M0 / M1 验收补充

M0 自动测试新增：

- `QuotePerCanonicalUnit` 与 `QuotePerContract` 两种单位及共同 canonical lot rounding。
- `PairId / StateId / OpportunityId` 跨 ticker、方向和金额不冲突。
- book / FX / timer / health as-of 不读取未来 ingest seq。
- actor 在 replay buffer 期间持续接收 delta 时无漏单、重复或错误 Healthy。
- raw log 尾部损坏、Parquet 未注册、SQLite checkpoint 超前的恢复。
- 报告边界和 session 边界切段不双计。

M1 数据门按 cohort 机械计算，不再使用模糊的全局状态总数。

## 11. 未来代理可自行选择但必须记录

- `ReferenceFxAdapter` 的官方公开主源和备用源。
- append-only raw log 的具体编码格式。
- Rust crate 的具体选择和版本。

这些属于实施计划选择，不需要重新询问用户；必须固定版本、写入 ADR / run manifest，并通过本规范的行为测试。

## 相关阅读

- [[Rust美股Perps套利监控器_可执行规格_2026-07-16]]
- [[SE_Rust美股Perps套利监控器开发提示词_v3]]
- [[Rust美股Perps套利监控器_设计与交接_2026-07-16]]
