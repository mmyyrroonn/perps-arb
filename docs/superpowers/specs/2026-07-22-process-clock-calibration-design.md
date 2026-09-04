# Perps Paper MVP 进程内时钟校准设计

**日期：** 2026-07-22
**状态：** 已确认，待实施
**范围：** `perps-monitor` compact paper MVP public-data runtime

## 1. 背景与目标

2026-07-22 的真实 public smoke 显示，18 个订单簿均持续收到带 source timestamp 的公开行情，但 Windows 主机处于未同步状态，来源为 `Local CMOS Clock`。本机墙钟相对交易所 UTC 约快 1.3 秒，现有 `source_monotonic` 直接使用本机墙钟计算 source age，导致 Lighter/GRVT 的 500 ms freshness 门槛和 Hyperliquid 的 1,500 ms 门槛全部 fail-closed，18 个 reference scope 在五分钟内始终没有有效样本。

本设计在进程内建立可信的 UTC 校准，不修改操作系统时间，不放宽现有 freshness/skew 门槛，也不允许行情 timestamp 自己充当时钟真值。

完成后，runtime 必须满足：

- 启动时通过多个独立公共 NTP 源建立 UTC 校准，校准失败则不启动 public simulation；
- source age 使用校准后的 UTC 上界计算，原始 source timestamp 保持不变；
- 运行时定期刷新 NTP 健康度，校准过期、失去共识或发生大幅跳变时立即 fail-closed；
- 所有校准样本、共识、偏移、不确定度和状态转换均可审计；
- 不修改 Windows 系统时间，不引入认证、签名或真实交易能力。

## 2. 方案选择

### 2.1 采用：多源 SNTP 共识

进程并发查询三个可配置的公共 NTP 服务。每个有效响应使用标准四时间戳计算 offset 和 round-trip delay；至少两个独立源必须在配置的共识窗口内一致。共识使用有效样本 offset 的中位数，并保留最保守的不确定度上界。

选择该方案的原因：它把时钟偏移与交易所行情网络延迟分开，能够在不修改系统时间的情况下校准 UTC，并可通过多源共识降低单点错误风险。

### 2.2 不采用：单一 NTP 源

实现较小，但单个错误响应、DNS 污染或服务异常即可错误校准整个 run，不满足 fail-closed 的证据要求。

### 2.3 不采用：从行情 source timestamp 推算偏移

`receive_wall - source_utc` 同时包含本机时钟偏移和单向网络延迟。直接取最小值会低估 source age，并可能把 stale 行情错误标记为 fresh，因此只允许作为诊断信息，不能作为权威校准输入。

## 3. 架构

新增独立的 `ProcessClockCalibrator`，边界如下：

1. `SntpSampler` 负责 DNS、UDP 请求、NTP 响应校验和四时间戳样本生成；
2. `ClockConsensus` 负责过滤无效源、检查多源一致性并生成校准结果；
3. `RunClockAnchor` 把启动校准结果固化为本次 run 不可变的 UTC↔monotonic 仿射映射；
4. `ClockSupervisor` 每 60 秒刷新一次样本，验证当前主机漂移、共识和校准 TTL；
5. paper ingress 只通过 `RunClockAnchor` 把原始 source UTC 转为 source monotonic，不再直接读取未校准墙钟计算 age。

`RunClockAnchor` 在一个 run 内不可变。运行时刷新不会直接移动这个锚点，而是测量新共识相对启动锚点的漂移，并把该漂移与采样不确定度加入 source-age 的保守上界。这样可以避免刷新瞬间造成 source time 倒退、pair skew 跳变或 sequencer 非确定性。

如果有效共识显示锚点偏移发生超过配置上限的大幅跳变，runtime 标记 `ClockDiscontinuity` 并停止本次 run；新校准只能在下一次启动时建立。

## 4. SNTP 样本与共识

每个请求记录：

- `t1`：本机发送 wall UTC；
- `t2`：NTP server receive timestamp；
- `t3`：NTP server transmit timestamp；
- `t4`：本机接收 wall UTC；
- 同一请求的发送、接收 monotonic timestamp；
- server、IP、stratum、leap indicator、root dispersion、round-trip delay 和 originate timestamp。

样本必须满足：

- 响应 mode 为 server，版本受支持，stratum 在 1–15；
- leap indicator 不是 unsynchronized；
- originate timestamp 与请求 transmit timestamp 完全匹配；
- server receive/transmit timestamp 非零且顺序有效；
- round-trip delay 非负且不超过配置上限；
- 总不确定度不超过配置上限。

定义 `local_minus_utc_ns` 为“本机墙钟减真实 UTC”。校准后的 UTC 为：

```text
calibrated_utc = local_wall_utc - local_minus_utc
```

默认共识要求：

- 配置 3 个独立 NTP host；
- 每轮至少 2 个有效源；
- 有效 offset 最大差不超过 50 ms；
- 单样本 round-trip delay 不超过 500 ms；
- 共识不确定度不超过 100 ms；
- 单轮请求 timeout 为 2 秒；
- 无新样本期间按最多 100 ppm 的本机振荡器漂移扩大误差上界。

这些参数进入版本化配置与 config hash，不得在运行时静默放宽。

## 5. 启动与刷新状态机

状态为：

- `Bootstrapping`：尚无权威校准，所有严格 feed/scope 均不 ready；
- `Healthy`：启动共识有效，且最近刷新未过期；
- `Degraded`：当前刷新失败，但最后一次健康共识仍在 TTL 内；严格计算使用启动锚点并加入当前最保守不确定度；
- `Invalid`：超过 TTL、共识分裂、NTP 响应不可信或 offset discontinuity；所有严格 feed/scope 立即 unready；
- `FatalDiscontinuity`：可信新共识与 run anchor 的差异超过 100 ms；停止当前 run，禁止在同一 run 内重锚定。

默认刷新周期为 60 秒，健康 TTL 为 180 秒。连续刷新失败不会立即伪造新 offset；在 TTL 内保留最后健康证据并扩大保守误差，超过 TTL 后 fail-closed。

设启动 offset/不确定度为 `O0/U0`，最近一次健康刷新为 `Oi/Ui`，距该刷新经过 `dt_ns`，配置的最大漂移率为 `P ppm`。运行时使用：

```text
observed_anchor_drift_bound_ns
  = abs(Oi - O0) + Ui + ceil(dt_ns * P / 1,000,000)
```

启动后尚未发生首次刷新时令 `Oi=O0`、`Ui=0`、`dt` 从启动校准时刻开始。该上界只会增加 source age，不得用于放宽 future-timestamp、freshness 或 skew 门槛。一次新的健康刷新可替换 `Oi/Ui` 并重新从零累计 `dt`；它不能修改 `O0/U0`。

## 6. Source age 与 skew

原始交易所 `source_event_time_ns` 必须保留。对每条 ingress：

```text
estimated_age_ns
  = calibrated_receive_utc_ns - source_event_time_ns

conservative_age_ns
  = max(estimated_age_ns, 0)
    + bootstrap_uncertainty_ns
    + observed_anchor_drift_bound_ns
```

- `conservative_age_ns` 用于 500 ms/1,500 ms freshness 门槛；
- Book/FX state 同时保留原始 `source_utc_ns` 与按 `conservative_age_ns` 映射出的 freshness monotonic time；前者只用于 source-time skew 和审计，后者只用于 age 门禁；
- source timestamp 比校准 UTC 未来超过 10 ms 时 clock/feed 立即 invalid；
- 未来不超过 10 ms 的量化/抖动只可 clamp 为零，但不确定度仍必须加入 age；
- pair source-time skew 继续比较两腿原始 source UTC，不使用 receive time，也不减去各 venue 的网络延迟；
- source timestamp 缺失仍只能观察，不能进入严格 reference/opportunity。

## 7. 集成与故障行为

`PaperPublicSources::start` 之前完成 clock bootstrap。bootstrap 失败时生成明确错误并退出，不启动 3-venue runtime。

运行后：

- clock supervisor 与行情接收并行；
- clock 状态作为 feed trust、reference tick、pricing、valuation 和 acceptance readiness 的共同前置门禁；
- `Invalid` 关闭全部严格 scope，并记录一次 edge-triggered interruption；
- `FatalDiscontinuity` 以未计划停止结束 run，报告必须为 incomplete，不能进入合格时长累计；
- NTP 不可用时不回退到行情估算、系统 Local CMOS Clock 或固定手工 offset。

## 8. 配置与审计

新增版本化 clock 配置，至少包含：

- NTP host 列表；
- startup/refresh timeout；
- refresh interval 与 healthy TTL；
- minimum consensus source count；
- maximum source disagreement、RTT、uncertainty 和 anchor drift；
- maximum oscillator drift ppm；
- future timestamp tolerance。

SQLite 新增校准审计记录，保存每轮每源样本、拒绝原因、最终共识、anchor generation 和状态转换。每分钟 health rollup 与最终 `acceptance_state.json` 增加：

- `clock_healthy`；
- `clock_source_count`；
- `clock_local_minus_utc_ns`；
- `clock_uncertainty_ns`；
- `clock_last_refresh_age_ms`；
- `clock_refresh_failures`；
- `clock_discontinuity_count`。

正式 acceptance 要求 `clock_healthy=true`、至少两个共识源、无 discontinuity、无过期校准。缺失 clock 证据不得解释为健康或零错误。

## 9. 测试与验收

实施必须测试先行，覆盖：

- NTP packet 编解码、originate 匹配、leap/stratum/零 timestamp 拒绝；
- 标准四时间戳 offset、delay 和不确定度计算；
- 2/3 共识、离群源、分裂共识和 timeout；
- 启动时 1.3 秒本机偏移被校准，但 500ms/1,500ms 门槛不变；
- 不确定度被加入 age，不能产生乐观 freshness；
- 10 ms future 边界；
- refresh 成功、短暂失败、TTL 过期和大幅 offset 跳变；
- 校准刷新不会造成 source/economic time regression；
- clock invalid 会关闭 feed、reference、pricing、valuation 和 acceptance；
- 无 NTP 时明确失败，绝不回退。

验证顺序：focused tests → workspace fmt/clippy/tests → release build → clean-worktree offline acceptance → 真实 10 分钟 public smoke。只有 smoke 达到原有 18 feeds、18 scopes、2 FX、覆盖率、账本与安全门禁后，才继续 60 分钟 qualified acceptance。

## 10. 非目标

- 不修改、同步或管理 Windows 系统时间；
- 不提供通用 NTP daemon；
- 不以行情 timestamp、HTTP `Date` header 或手工常量替代 NTP 共识；
- 不放宽 freshness、skew、coverage 或 qualified-duration 标准；
- 不加入任何真实交易能力。
