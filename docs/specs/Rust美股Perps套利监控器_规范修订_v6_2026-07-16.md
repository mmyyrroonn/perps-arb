---
type: reference
created: 2026-07-16
area: "[[Finance]]"
tags: [research, Rust, perps, HFT, 规范修订, 程序化交易]
status: complete
---
# Rust 美股 Perps 套利监控器：规范修订 v6

> [!important] 最终优先级
> 本文件优先级高于 v5 及全部旧规范，专门封闭 simulation policy 归属、模型启用 outbox 和 DerivedBatch 完整性。未来唯一入口为 [[SE_Rust美股Perps套利监控器开发提示词_v6]]。

## 1. calibration 样本不得依赖机会阈值

v5 中“样本绑定随后关闭的 opportunity segment”的定义废止。否则改变 open/close threshold 会改变 calibration 样本总体，并与 evaluation policy 的边界冲突。

### `SimulationSampleIntent`

每个严格同步 StateId 对每个 `direction × target_bucket` 最多产生一个 intent：

```text
sample_id = hash(
  data_cohort_id,
  state_id,
  direction,
  target_bucket_usd,
  structural_simulation_policy_hash
)

sample_order = 创建 intent 的 domain_order
```

只有同时满足以下条件才是 `CalibrationEligible`：

- v5 累计 L2 sizing 得到有效共同数量。
- 当前 strict state、fee、FX、clock 与 storage 全部健康。
- 距已知 NY session 边界、planned stop 和 MonitorWindow end 的剩余时间，大于 `simulation_horizon + exit_lookup_tolerance`。
- 同一 sample ID 从未创建过。

sample 与 opportunity 是否超过 open threshold 无关。阈值只影响 evaluation lifecycle，不影响成本分布的采样总体。

### 固定 roundtrip

- entry decision 是 intent 对应的严格 StateId。
- zero-latency、delayed 与 failure scenarios 沿用 v5 唯一成本公式。
- exit decision time 固定为 `entry_monotonic + simulation_horizon`。
- exit book 使用该时点之后、`exit_lookup_tolerance` 内第一个满足 as-of 和 strict-health 的同步状态；不能回看未来范围之外，也不能用最近值补洞。
- 所有路径必须使用 entry 时固定的共同 canonical 数量并最终 flat。

结果只能是：

```text
SimulationCompleted { cost_observation_bps, components... }
SimulationIncomplete { reason }
```

unexpected structural boundary、缺少退出状态、无法 flat、缺失 fee/FX 或恢复失败都是 `SimulationIncomplete`。当前 DataCohort 一旦出现 CalibrationEligible intent 的 incomplete，便永久不能冻结模型；修复必须改变 code/structural config 并开启新 DataCohort，不存在人工“解释后清零”。

### 固定 100,000 个样本

同一 DataCohortId 按 `sample_order` 选择前 100,000 个 CalibrationEligible intent：

```text
calibration_cutoff_domain_order = 第 100,000 个 intent 的 sample_order
```

- 模型必须等待这 100,000 个 intent 全部得到 `SimulationCompleted`。
- 任一 incomplete 即永久判定该 calibration cycle 失败。
- cutoff 之后、activation 之前的 intent 标 `CalibrationTail`，不参与 calibration/evaluation。
- p95 仍只对这恰好 100,000 个 `cost_observation_bps` 取 nearest-rank。

## 2. structural simulation policy 与 evaluation policy

任何改变 sample 生成、fill、PnL 或成本观测的字段都属于 structural：

```text
structural_simulation_policy_hash = hash(
  simulation_horizon,
  exit_lookup_tolerance,
  venue_latency_model_versions,
  fill_model_version,
  failure_scenario_set_version,
  recovery_policy_version,
  price_protection_rules,
  seed_derivation_version,
  cost_observation_formula_version
)
```

该 hash 必须进入 `structural_config_version`，因此也进入 DataCohortId。任一字段变化：

- 终止旧 DataCohort 和旧 calibration/evaluation。
- 以 `ClosedConfigChanged` 终止旧 root。
- 新版本从 `segment_index=0` 创建新 root 和新 calibration。

`evaluation_policy_version` 只包含不改变 sample/PnL 的验收与决策门：

```text
open_threshold_formula_version
close_hysteresis_bps
candidate_min_margin_bps
required_state_count
required_valid_time_ratio
rebuild_acceptance_rules
survivorship_thresholds
minimum_closed_segments
```

改变 evaluation-only 字段只切 evaluation cohort 与 opportunity segment，不延续旧指标。若一个字段同时影响 sample 和验收，structural 分类优先，必须开启新 DataCohort/root。

## 3. CostModel activation transactional outbox

### 稳定请求 ID

在 100,000 个固定 intent 全部完成并持久化后，计算：

```text
activation_request_id = hash(
  data_cohort_id,
  calibration_cycle_id,
  calibration_cutoff_domain_order,
  ordered_sample_id_hash,
  cost_model_payload_hash
)
```

完成最后一个必需 outcome 的 stage 70 `DerivedBatch` 时，必须在提交该 batch 与 checkpoint 的**同一个 SQLite transaction** 中 `INSERT OR IGNORE`：

```text
activation_outbox(
  activation_request_id PRIMARY KEY,
  cost_model_payload,
  state = Pending
)
```

不得在事务提交后用普通内存消息临时生成 activation 请求。

### ingress 去重协议

outbox dispatcher 只把 pending row 交给单一 ingress coordinator。activation raw input 必须携带 `activation_request_id` 作为 idempotency key。

1. coordinator 先查询持久化 `ingress_idempotency`。
2. 若已有 mapping，返回原 `activation_ingest_seq`，不追加 raw input。
3. 若没有，分配 ingest seq，把带 request ID 的 activation input 追加 RawEventLog 并 fsync。
4. fsync 后在 SQLite transaction 中写 `request_id → ingest_seq/raw_location`，并把 outbox 标为 Delivered。

启动恢复必须先扫描有效 RawEventLog，按 request ID 重建/核对 `ingress_idempotency`，再启动 outbox dispatcher。因此若崩溃发生在 raw fsync 与 SQLite mapping 之间，恢复会发现已落盘的 activation，并复用其最早有效 ingest seq；不会再次追加。

若 mapping 已存在但 outbox 仍为 Pending，dispatcher 重发会得到同一 ingest seq，再幂等标 Delivered。相同 request ID 对应不同 payload/hash 是 `DeterminismViolation`。CostModel reducer 也按 request ID 幂等；同一 calibration cycle 至多有一个有效 activation boundary。

## 4. DerivedBatch 必须整体可验证

除 v5 的逐事件唯一键外，新增 `derived_batches` manifest：

```text
PRIMARY KEY (root_ingest_seq, stage_code)

event_count
first_subseq
last_subseq
ordered_batch_hash
stage_complete = true
derived_schema_version
```

```text
ordered_batch_hash = hash(
  root_ingest_seq,
  stage_code,
  event_count,
  ordered list of (derived_subseq, event_type, stable_payload_hash),
  derived_schema_version
)
```

零事件 batch 也必须写 manifest：`event_count=0, stage_complete=true`。

一个 stage 的 `derived_events + derived_batches manifest + derived_checkpoint + 可选 activation_outbox` 必须在同一 SQLite transaction 提交。checkpoint 只有在 batch manifest 完整且前序 stage 连续时才能推进。

### replay 规则

replay 必须先在内存中生成完整 batch，再开始事务：

- 若 batch key 不存在，原子写全部事件、manifest 与 checkpoint。
- 若已存在，先比较 `event_count + ordered_batch_hash + stage_complete + schema`。
- 完全相同才是幂等 no-op。
- 数量、顺序、hash、schema 或 complete 任一不同，立即 `DeterminismViolation`；不得增添新 subseq、保留旧尾部、删除事件或推进 checkpoint。

逐事件同键 hash 校验继续保留，作为第二层不变量。

## 5. v6 新增故障测试

- 改变 simulation horizon/failure set/fill model 必须开启新 DataCohort 与新 root；只改变 coverage/min-margin 只能切 evaluation segment。
- open/close threshold 改变不会改变同一 structural policy 下的 CalibrationEligible sample ID 集。
- 100,000 个 intent 中任一 incomplete 会使该 cycle 永久失败；不会跳过后用第 100,001 个补位。
- 分别在 outbox transaction 前、commit 后、raw fsync 后、idempotency mapping 后崩溃；恢复后只有一个 activation request ID 和一个有效 activation ingest seq。
- 重放时故意少一个尾事件、多一个事件、改变顺序、改变 payload；四种情况都必须 `DeterminismViolation`。
- 零事件 batch 可幂等重放并阻止漏 stage。

## 相关阅读

- [[SE_Rust美股Perps套利监控器开发提示词_v6]]
- [[Rust美股Perps套利监控器_规范修订_v5_2026-07-16]]
- [[Rust美股Perps套利监控器_规范修订_v4_2026-07-16]]
