# Perps Arb V7 端到端修复设计

## 目标

把当前通过组件级测试、但运行链路仍是 skeleton 的 Rust workspace，修复成真正可运行的公开行情监控器。完成态必须持续接收核心 venue 的公开 L2 行情，经唯一 ingress 持久化，驱动本地订单簿、价差、模拟、风险与报告流水线，并由全部 raw records 确定性 replay。

本设计不增加真实交易能力，不改变 M0/M1/M2/Live 的安全边界。

## 最终范围

强制核心 venue：

- Hyperliquid xyz
- Lighter Standard
- GRVT

强制核心 pair：

- Hyperliquid xyz ↔ Lighter Standard
- Hyperliquid xyz ↔ GRVT
- GRVT ↔ Lighter Standard

M0 ticker 为 NVDA、TSLA、MSFT、MU、SNDK、CRCL。每个受支持的 pair/ticker 计算两个方向和 $1K/$5K/$10K/$50K 四档。每个 ticker 必须由运行时发现确认两端挂牌和单位语义完整；否则明确标记 Unsupported，不进入状态数或 coverage 分母。

### Extended 候选

Extended direct API 保留 adapter、配置、fixture 和运行时发现能力，但不属于 M0 强制核心 venue，也不阻塞三家核心 venue 的验收。

只有运行时发现确认以下信息全部有效时，Extended 才可加入本次 run：

- 官方公开 REST 与 WebSocket endpoint 可用；
- ticker/native symbol、product type/status 匹配；
- contract multiplier、price/quantity unit、tick/lot、quote/collateral 完整；
- source time、sequence/snapshot/delta 语义已验证；
- 与至少一个核心 venue 形成合格共同 ticker。

否则必须显示为 CandidateUnavailable 或 Unsupported，记录原因和官方证据，不得用 PLACEHOLDER symbol 伪装为已支持。

## 已确认的当前缺口

1. app-monitor public 模式只运行 timer/heartbeat，未接入核心 adapters、Reference FX、BookActor 和真实 pipeline。
2. app-replay 只读取首条 raw record 的 hash，然后构造固定 synthetic NVDA input。
3. Stage 30–70 只产生标签字符串，没有调用真实领域逻辑。
4. app-report 固定构造零机会、零样本和 Unknown health。
5. generic raw envelope 没有持久化 ingress 分配的 UTC wall 与 run monotonic。
6. adapters 自己生成 ingest_seq，违背唯一 ingress 全局排序。
7. subscribe_book 只执行一次 REST snapshot，没有持续 WebSocket reader。
8. structural config hash 遗漏 simulation、latency、failure、seed、FX 和 venue。
9. 当前 acceptance 未证明真实 public monitor → replay → report。
10. config/pairs.toml 与 registry mapping test 仍把 Extended 写死为第四个 enabled pair，必须在实施时与候选语义和测试原子迁移。

## 目标数据流

Official public REST/WS
→ adapter parser/runtime discovery
→ UnassignedExternalEvent
→ single IngressCoordinator
→ RawEventLog fsync
→ assigned ingest_seq + UTC wall + run monotonic publish
→ supervised per-book actor
→ as-of state join
→ Stage 10 Health
→ Stage 20 Book
→ Stage 30 Normalization/VWAP/sizing
→ Stage 40 Opportunity lifecycle
→ Stage 50 Simulation/calibration
→ Stage 60 RiskGate
→ Stage 70 Reporting projection/activation outbox
→ atomic SQLite derived batches/checkpoint/outbox
→ deterministic replay and Asia/Shanghai report

所有 timer、FX、config、health、market status 和 activation 输入也必须经过同一个 ingress。任何 actor、adapter 或 app 不得直接分配或绕过全局 ingest_seq。

## Raw、adapter、pipeline 与报告

RawEventLog 是唯一权威输入。每条事件至少可恢复 envelope schema、event kind、source identity、ingress sequence、UTC wall、run monotonic、source event time/cursor、adapter schema 和原始 wire payload。

replay 必须消费全部有效 records。空日志不得生成 synthetic 机会；少事件、多事件、调序、改 payload 或 schema 必须被检测。replay 默认写独立输出，不污染原 run。

三个核心 adapter 必须拥有持续 WebSocket reader、ping/pong、监督重连、generation 隔离与真实 sequence 恢复。Hyperliquid 保留 FullSnapshotNoSequence，不伪造 gap denominator。

Stage 10–70 必须输出版本化结构化领域事件，禁止继续使用 sim/risk/report 标签占位。Stage 30 调用累计 L2 sizing；Stage 40 调用 lifecycle；Stage 50 调用 simulation/calibration；Stage 60 调用 RiskGate；Stage 70 写真实 report projection 和可选 outbox。

structural hash 覆盖 instrument、pairs、fees、venue endpoint/schema/sequence、runtime metadata、FX、horizon、exit tolerance、latency、fill、failure、recovery、price protection、seed 和 cost formula。evaluation-only 字段使用独立 hash。

app-report 必须读取真实 run/derived/coverage，所有统计能与 raw/SQLite 核对。Extended 单列，不进入核心 coverage 分母。

## 验收

离线门：

- format、clippy -D warnings、workspace tests、no-live scan 全通过；
- fixtures 覆盖三家核心 venue 的恢复语义；
- 多事件 raw fixture 完成 ingest → derived → replay → report；
- replay mutation、crash recovery、outbox、coverage 和配置切换通过。

真实门：

- 三家核心 venue 连续运行至少 10 分钟；
- 三家完成 runtime discovery 和公开 WS 建连；
- 每家收到持续 WS 数据或协议 heartbeat，且至少一个 book version 推进；
- 三个核心 pair 的六个 ticker 全部明确分类；
- raw log 含真实 venue、FX、timer、health 等事件；
- 七个 stage 均保存完整 batch manifest；
- 停止后由全部 raw records replay，semantic hash 一致；
- 生成非硬编码中文日报，报告与数据库计数一致；
- 没有认证、签名、私有流或下单。

核心 venue 官方服务确实不可访问时，保存 URL、时间、错误、重试与 fail-closed 证据，标记 EXTERNAL_BLOCKED。不能伪装 PASS，也不能用 fixture 替代真实验收。

## 完成定义

只有离线门和真实 10 分钟门全部通过，才可声明 V7 M0 工程完成。单测通过、adapter 文件存在、一次 REST snapshot、synthetic hash 或空的 DataInsufficient 日报都不构成完成证据。

不创建 live execution，不提交订单，不推送远端，不覆盖用户已有未提交改动。
