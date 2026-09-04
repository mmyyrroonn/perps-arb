---
type: reference
created: 2026-07-16
area: "[[Finance]]"
tags: [research, Rust, perps, HFT, 规范修订, 程序化交易]
status: complete
---
# Rust 美股 Perps 套利监控器：规范修订 v5

> [!important] 最终优先级
> 本文件优先级高于 v4、v3、v2、设计交接与全部旧提示词，专门修订 L2 目标金额、成本样本、evaluation 窗口、root 边界和派生存储原子性。未来唯一实施入口为 [[SE_Rust美股Perps套利监控器开发提示词_v5]]。

## 1. target USD 必须按累计 L2 深度求解

v4 的 BBO 参考价公式不再用于决定数量。对于方向 `sell venue A / buy venue B`，先将两端每一档转换成 canonical underlying 数量与 USD 价格，再定义：

```text
SellProceedsUsd(q) = 卖出 q 股时逐档吃 bids 的累计 USD 收入
BuyCostUsd(q)      = 买入 q 股时逐档吃 asks 的累计 USD 成本
RiskNotionalUsd(q) = max(SellProceedsUsd(q), BuyCostUsd(q))
```

三个函数只在两端都能完整成交 `q` 时有定义。订单簿必须先通过正价格、正数量、bid 非递增、ask 非递减和无交叉层级异常等不变量。

### 共同数量域

```text
common_canonical_lot = 两端 canonical_lot_step 的最小公共可表达步长
Q = { k × common_canonical_lot | k 为正整数 }
```

使用 Decimal/rational 精确求：

```text
q* = max {
  q ∈ Q |
  两端显示深度都能完整成交 q，且
  RiskNotionalUsd(q) <= target_bucket_usd
}
```

`SellProceedsUsd(q)`、`BuyCostUsd(q)` 和 `RiskNotionalUsd(q)` 随正数量单调不减，可以用逐层扫描加整数二分，不得用浮点近似猜数量。

### bucket 有效性的证明

只有以下任一条件成立，`q*` 才是该 target bucket 的有效结果：

1. `RiskNotionalUsd(q*) == target_bucket_usd`；或
2. 两端还能完整成交 `q* + common_canonical_lot`，且该下一 lot 的 `RiskNotionalUsd` 严格大于 target。

若当前显示深度在证明下一 lot 前耗尽且 residual 仍大于 0，标记 `InsufficientDepth`；不得缩成更小金额后仍声称该 target bucket 可填。若两端能成交一个共同 lot，但一个 lot 已超过 target，标记 `TargetBelowMinimumCommonLot`。若连一个共同 lot 都不能完整成交，标记 `InsufficientDepth`。

### 最终字段

```text
common_canonical_qty = q*
sell_vwap_usd = SellProceedsUsd(q*) / q*
buy_vwap_usd  = BuyCostUsd(q*) / q*
reference_unit_price_usd = max(sell_vwap_usd, buy_vwap_usd)  # 仅用于报告
actual_sell_notional_usd = SellProceedsUsd(q*)
actual_buy_notional_usd  = BuyCostUsd(q*)
risk_notional_usd = RiskNotionalUsd(q*)
rounding_residual_usd = target_bucket_usd - risk_notional_usd
capacity_fill_ratio = risk_notional_usd / target_bucket_usd
```

RiskGate 使用实际累计深度得到的 `risk_notional_usd`。`NormalizationInvariantViolation` 只用于单位、Decimal、lot 或合约换算破坏不变量；正常深度不足必须用 `InsufficientDepth`。

## 2. 成本观测量的唯一公式

`DataCohortId` 在 v4 字段基础上增加 `direction`：

```text
data_cohort_id = hash(
  code_version,
  structural_config_version,
  instrument_metadata_version,
  fx_provider_version,
  fee_version,
  adapter_schema_versions,
  pair_id,
  direction,
  target_bucket_usd,
  session_class
)
```

一个 simulation sample 的单位固定为：

```text
一个 DataCohortId
+ 一个严格同步 StateId
+ 一个随后关闭并完成回补的 segment
+ 该 segment 的共同 canonical 数量
```

只对 `ClosedBelowThreshold` 或正常策略退出、且所有 entry/exit 腿最终回到 flat 的 segment 生成 `SimulationCompleted`。`ClosedDataInvalid`、缺少退出簿、无法回到 flat、缺失 fee/FX 或故障恢复未完成时生成 `SimulationIncomplete`，不进入 quantile；它必须进入 health 报告，且相应 cohort 在 incomplete 未被解释和清零前不得冻结模型或成为 Candidate。

### 每个完整样本

使用同一 entry/exit signal、同一数量和同一版本配置，确定性运行：

1. `zero_latency_matched`：决策时立即逐档 taker 成交两腿并正常退出。
2. `delayed_matched`：按该 venue 的固定网络/平台/ack 延迟后逐档成交，两腿最终匹配并正常退出。
3. `failure_scenarios[]`：按版本化场景集模拟 partial fill、第二腿 reject、价格保护失败和 venue down，并执行强制回补；随机路径使用由 sample ID 派生的固定 seed。

按 `risk_notional_usd` 归一：

```text
zero_latency_execution_cost_bps =
  10000 × (
    zero_latency 的 entry+exit 全部 fee
    + 相对各腿同侧 BBO 的 entry+exit L2 depth slippage
  ) / risk_notional_usd

latency_adverse_bps = max(
  0,
  10000 × (pnl_zero_latency_matched_usd - pnl_delayed_matched_usd)
        / risk_notional_usd
)

failure_recovery_bps = max over failure_scenarios(
  0,
  10000 × (pnl_delayed_matched_usd - pnl_failure_scenario_usd)
        / risk_notional_usd
)

cost_observation_bps =
  zero_latency_execution_cost_bps
  + latency_adverse_bps
  + failure_recovery_bps
```

- `zero_latency_execution_cost_bps` 的每个 fee 与 slippage 分量不得为负；价格改善记为 0，不抵消其他成本。
- failure PnL 包含强制回补、额外 fee、FX 和裸露期间 mark-to-market；场景未在模拟 horizon 内回到 flat 即为 `SimulationIncomplete`。
- p95 只对 `cost_observation_bps` 这个总量取 nearest-rank，不分别取 p95 后再相加。
- 冻结模型保存总 p95，同时保留三个分量的 p50/p95 供解释，但告警线只使用总 p95。

冻结后的开仓线：

```text
open_threshold_bps =
  p95_cost_observation_bps
  + max(5bp, 0.5 × p95_cost_observation_bps)

close_threshold_bps = open_threshold_bps - hysteresis_bps
hysteresis_bps = 1bp  # 默认，进入 policy version
```

冷启动继续使用 v4 的 fee + 5bp latency + 5bp failure + safety margin 公式，只能产生 `Observed`。

## 3. calibration cutoff 与模型生效边界

每个 DataCohortId 的 `SimulationCompleted` 按其 `domain_order` 排序。恰好前 100,000 个属于 calibration set：

```text
calibration_cutoff_domain_order = 第 100,000 个 SimulationCompleted 的 domain_order
```

处理 cutoff 所在 root input 的 70 Reporting stage，并确认全部 DerivedBatch 与 checkpoint 已持久化后，系统才可以生成 `CostModelActivationRequested`。该请求作为新的原始配置输入进入 ingress coordinator，获得唯一：

```text
cost_model_activation_ingest_seq
cost_model_activation_utc
cost_model_version = hash(
  data_cohort_id,
  calibration_cycle_id,
  calibration_cutoff_domain_order,
  p95_cost_observation_bps,
  simulation_policy_hash
)
```

- 模型只使用前 100,000 个样本。
- cutoff 之后、activation 输入之前完成的样本标为 `CalibrationTail`，不进入 calibration，也不进入 evaluation。
- activation input 完成 CostModel boundary 切段；只有 `root_ingest_seq > cost_model_activation_ingest_seq` 的新样本进入 evaluation。
- 激活模型不改变 DataCohortId。
- 若同一个 DataCohortId 后续重校准，使用新的 `calibration_cycle_id`；旧模型和旧 evaluation 结果不可改写。

## 4. EvaluationPolicy 与独立 evaluation window

新增不可变策略版本：

```text
evaluation_policy_version = hash(
  open_threshold_formula,
  close_hysteresis_bps,
  candidate_min_margin_bps,
  required_state_count,
  required_valid_time_ratio,
  rebuild_rules,
  survivorship_thresholds,
  minimum_closed_segments,
  simulation_horizon,
  failure_scenario_set_version
)

evaluation_cohort_id = hash(
  data_cohort_id,
  cost_model_version,
  evaluation_policy_version
)
```

```text
evaluation_window = [
  cost_model_activation_utc,
  min(
    data_cohort_close_utc,
    cost_model_replacement_utc,
    evaluation_policy_change_utc,
    MonitorWindow.end_utc
  )
)
```

时间与顺序必须同时满足：样本的 `root_ingest_seq > activation_ingest_seq`，其 UTC 区间又落在 evaluation window 内。所有 evaluation 指标都裁剪到该窗口：

- 严格状态与 `SimulationCompleted` 样本。
- eligible/healthy UTC coverage interval union。
- rebuild attempt。
- segment、50/100/250/500ms survivorship 与净边际。

跨 activation 的机会由 CostModel boundary 切段，因此 evaluation 只计算 activation 后打开的新 segment。窗口结束时仍未关闭的 segment 不进入 closed-segment 频率，单列 `OpenAtEvaluationEnd`。

窗口开始时已经处于 Rebuilding 的组合生成 `CarriedInRebuildAttempt`，以 activation 时刻作为统计起点；窗口内开始但结束时仍未恢复的 attempt 记失败，除非结束边界是 planned stop，此时为 `CancelledPlanned`。calibration 时期的 coverage、rebuild 和 segment 不得混入 evaluation。

改变 evaluation policy 不改变 DataCohortId，但必须关闭当前 evaluation window、切分 lifecycle，并用新 policy version 开启全新的 evaluation cohort；不得继承旧指标。

## 5. 哪些边界延续 root

明确分为两类。

### 延续同一个 RootOpportunityId

- 上海报告日期变化。
- NY session class 变化。
- cost model activation/replacement。
- evaluation policy 变化。

以上边界关闭旧 segment，`segment_index += 1`，使用 boundary ingest seq 打开新 segment；只要新边界下仍满足开仓条件，就保持原 RootOpportunityId。

### 终止旧 root 并创建新 root

- `structural_config_version` 变化。
- instrument metadata / corporate action 版本变化。
- FX provider/version 变化。
- fee version 变化。
- adapter schema 或价格/数量语义变化。

以上边界产生 `ClosedConfigChanged`，旧 root 永久结束。新版本形成第一个严格状态且满足开仓条件时，使用新的 `original_open_state_id + structural_config_version` 创建新 RootOpportunityId，并令 `segment_index=0`。不得把不同结构语义的 segment 串入同一 root chain。

## 6. 派生事件与 checkpoint 的崩溃原子性

M0 的 canonical 派生事件存储使用 SQLite WAL 表 `derived_events`，唯一键为：

```text
(root_ingest_seq, stage_code, derived_subseq)
```

每行同时保存 `stable_payload_hash`、schema version 与领域 payload。同一个 key 再次出现时：

- hash 与 payload 相同：幂等 no-op。
- hash 或 payload 不同：`DeterminismViolation`，立即 fail closed，禁止覆盖。

一个完整 `DerivedBatch` 的全部事件与对应 `derived_checkpoint` 必须在同一个 SQLite transaction 提交。checkpoint 至少保存：

```text
last_committed_domain_order
root_raw_segment_hash
structural_config_hash
derived_schema_version
```

- 事务提交前崩溃：事件和 checkpoint 都不可见，恢复后从 raw log 重放。
- 事务提交后崩溃：事件和 checkpoint 同时可见，重放命中唯一键并验证相同 hash。
- 禁止出现“事件已提交但 checkpoint 未提交”或相反的可见状态。

Parquet 只从已提交的 `derived_events` 做可重建 compaction，并沿用 raw partition manifest 的临时文件、校验、原子 rename 与注册协议。发现 checkpoint 之后的未注册派生 Parquet 时隔离/重建，不把 Parquet 当成 canonical 派生真值。

## 7. v5 新增验收测试

- 斜坡 ask 深度使 BBO 数量超预算时，按累计 L2 自动减少共同 lot，最终实际两腿 notional 不超 bucket。
- depth 在预算绑定前耗尽时产生 `InsufficientDepth`，不产生有效 bucket 和归一错误。
- direction 不同产生不同 DataCohortId。
- 相同 fixture 的 `cost_observation_bps` 及三个分量精确可复算。
- 第 100,000 个样本绑定唯一 domain order；同 root 内后续样本进入 CalibrationTail；activation 后才进入 evaluation。
- evaluation 的 coverage、rebuild、segment 和状态全部裁剪到 activation 后窗口；更改 policy 后不能继承。
- structural config 变化创建新 root；日期/session/cost model/policy 变化只创建新 segment。
- 在 DerivedBatch 事务提交前与提交后分别注入崩溃，恢复结果无缺失、无重复；同 key 不同 hash 必须 fail closed。

## 相关阅读

- [[SE_Rust美股Perps套利监控器开发提示词_v5]]
- [[Rust美股Perps套利监控器_规范修订_v4_2026-07-16]]
- [[Rust美股Perps套利监控器_规范修订_v3_2026-07-16]]
- [[Rust美股Perps套利监控器_可执行规格_2026-07-16]]
