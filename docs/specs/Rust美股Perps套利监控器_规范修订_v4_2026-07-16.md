---
type: reference
created: 2026-07-16
area: "[[Finance]]"
tags: [research, Rust, perps, HFT, 规范修订, 程序化交易]
status: complete
---
# Rust 美股 Perps 套利监控器：规范修订 v4

> [!important] 最终优先级
> 本文件优先级高于 v3、v2 与设计交接，专门修订 ID、目标金额、成本模型、派生事件顺序和跨 run coverage。未来实施入口为 [[SE_Rust美股Perps套利监控器开发提示词_v4]]。

## 1. segment 与 OpportunityId

增加：

```text
root_opportunity_id
segment_index: u32
segment_open_ingest_seq: u64
boundary_reason: Option<ReportDate | SessionClass | Config | CostModel>
```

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

- 上海日期、NY session、结构配置或成本模型边界由 timer / config 输入产生新的 `boundary_ingest_seq`。
- 边界关闭旧 segment 后，`segment_index += 1`，以该边界 ingest seq 作为新 segment 的 open seq。
- 即使 BookVersion / StateId 没变，新 OpportunityId 仍唯一。
- segment 计入打开时的上海日期和 session；root 只用于跨边界连续链展示。

## 2. target USD 的唯一参考价格

对于方向 `sell venue A / buy venue B`：

```text
reference_unit_price_usd = max(
  sell_bid_unit_price_usd,
  buy_ask_unit_price_usd
)

raw_canonical_qty = target_bucket_usd / reference_unit_price_usd
```

随后按 v3 共同 canonical lot 向下取整。

这样可保证：

```text
max(actual_sell_notional_usd, actual_buy_notional_usd)
<= target_bucket_usd
```

最终字段：

```text
risk_notional_usd = max(actual_sell_notional_usd, actual_buy_notional_usd)
rounding_residual_usd = target_bucket_usd - risk_notional_usd
```

RiskGate 使用 `risk_notional_usd`。若由于 Decimal 量化、FX 或 lot 转换导致 residual < 0，标记 `NormalizationInvariantViolation` 并 fail closed。

## 3. data cohort、成本模型与 evaluation cohort

不得让成本模型版本重置其自己的校准数据。

### `DataCohortId`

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

`cost_model_version` 和告警阈值不属于 DataCohortId。

### calibration

- 同一 DataCohortId 的前 100,000 个完整 taker-taker simulation 样本属于 calibration set。
- 达标后按 nearest-rank p95 冻结 `cost_model_version = 1`。
- calibration 样本永不用于 model v1 的表现验证。

### evaluation

```text
evaluation_cohort_id = hash(data_cohort_id, cost_model_version)
```

- 模型冻结之后的新样本才进入 evaluation cohort。
- Candidate For Paper 必须基于 evaluation cohort，而不是 calibration。
- evaluation cohort 需要至少 100,000 个严格同步状态，并满足 coverage、rebuild、持续桶和净边际门。
- 模型在 evaluation 完成前保持冻结，不滚动更新。
- 若以后重新校准，创建新的 `calibration_cycle_id`；旧 evaluation 结论保留，新模型重新经历独立 evaluation。

### structural config

会改变价格、健康、合约、FX、费用、session 或模拟语义的配置属于 `structural_config_version`，变化后开启新的 DataCohortId。仅报告样式变化不重置 cohort。

## 4. 派生事件确定序

原始输入仍由全局 `ingest_seq` 排序。每个输入的派生处理采用固定阶段：

```text
10 VenueHealth
20 BookState
30 Normalization
40 Opportunity
50 Simulation
60 Risk
70 Reporting
```

### `DerivedBatch`

每个 stage 对一个 root ingest 输入返回一个完整 batch，不能逐事件并发写入存储：

```text
root_ingest_seq
stage_code
events[]
stage_complete = true
```

batch 内按以下 tuple 排序：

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

M0 派生管线对每个 root input 按 stage 顺序处理到完成，再推进需要顺序保证的下一 root input。网络读取与 raw log 写入可以并发，但 Opportunity / Simulation / Risk 的领域 reducer 必须确定性执行。

所有派生事件通过一个 `DerivedEventSequencer` 持久化；processor 不得直接写事件存储。replay canonical semantic hash 按 `domain_order` 计算。

## 5. 跨 run coverage 时间轴

### run 内

- duration、latency、skew 使用 run-relative monotonic time。
- 每个 run manifest 保存 `run_start_utc`、`run_start_monotonic=0` 和周期性心跳的 `(wall_utc, monotonic)` 映射。

### run 间

跨 run coverage 使用 UTC 半开区间 `[start, end)`，不用比较不同 run 的 monotonic 值。

外部 supervisor 或 report 配置声明：

```text
MonitorWindow { start_utc, end_utc }
PlannedStopIntervals[]
```

每个 run 的 UTC 区间截止于以下最早者：

```text
明确 planned stop
下一 run 的 start_utc
MonitorWindow.end_utc
```

意外退出时，从最后有效心跳到上述截止点记为 invalid。新 run 启动会截断旧 run 的 invalid 区间，禁止延伸到窗口末尾并与新 run 重叠。

### 聚合

- 分母：`MonitorWindow ∩ eligible_session`，减去 planned stop 和不支持组合后，做 UTC interval union。
- 分子：所有 run 的 pair strict-healthy UTC interval union。
- 分子、分母都先归一为不重叠半开区间后再求时长。
- 检测到 wall clock 向后跳、心跳映射不单调或 run 区间重叠无法裁决时，该区间标 `ClockInvalid`，进入分母但不进入分子。

```text
pair_valid_time_ratio = duration(union(healthy_intervals))
                      / duration(union(eligible_intervals))
```

## 6. M1 机械验收修订

对每个 `evaluation_cohort_id`：

- 100,000 个严格状态来自模型冻结后的 evaluation 样本。
- valid time ratio 使用 v4 UTC 区间并集。
- rebuild attempt 在 run 结束时按“下一 run 或窗口结束的较早者”结算。
- 50 / 100 / 250 / 500ms 仍是累计 survivorship。
- segment 按 v4 OpportunityId 唯一计数，root chain 不增加机会次数。
- Candidate For Paper 只在独立 evaluation cohort 满足全部门时产生。

## 7. M0 新增测试

- 相同稳定 BookState 跨上海日期和 session 后产生不同 OpportunityId、连续 RootOpportunityId。
- `max(bid_sell, ask_buy)` 参考价格使两腿 risk notional 均不超过 bucket。
- cost model 冻结不改变 DataCohortId；calibration 与 evaluation 无样本重叠。
- 不同 actor 调度下 DerivedBatch 的 `domain_order` 和 semantic hash 完全相同。
- 两个 run 中间意外退出再重启，coverage UTC 区间不重叠、不双计。

## 相关阅读

- [[Rust美股Perps套利监控器_规范修订_v3_2026-07-16]]
- [[Rust美股Perps套利监控器_可执行规格_2026-07-16]]
- [[SE_Rust美股Perps套利监控器开发提示词_v4]]
