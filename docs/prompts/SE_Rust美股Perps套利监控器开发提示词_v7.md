---
type: system
created: 2026-07-16
status: ready
tags: [prompt, Rust, perps, HFT, V7, end-to-end]
---

# Rust 美股 Perps 套利监控器开发提示词 V7

## 任务

你正在现有仓库 C:\Users\myron\perps-arb 中工作。当前目录就是 repo root，不得创建下一层同名目录。

直接修改这个仓库，把当前组件级 skeleton 修复为真正可运行的公开行情监控器。持续实施、测试、诊断和修复，直到本文定义的离线门与真实 10 分钟端到端验收全部通过。不要只输出 review、建议或实施计划后停止。先做必要审计和计划，然后立即继续编码；只有遇到新增权限、真实交易授权、无法安全合并的用户改动或持续外部服务故障时才停下来报告。

不得推送远端。不得覆盖、删除或格式化掉用户已有未提交改动。开始前运行 git status --short 并保护现状。

## 规范优先级

1. repo root 的 PROMPT.md
2. 本文件 docs/prompts/SE_Rust美股Perps套利监控器开发提示词_v7.md
3. docs/superpowers/specs/2026-07-16-perps-arb-v7-end-to-end-remediation-design.md
4. V6 prompt 与 V6 spec
5. V5 prompt/spec
6. V4 prompt/spec
7. V3、可执行规格、设计交接、研究与 fixtures

V7 未改写的公式、ID、lifecycle、simulation、coverage、outbox 和 DerivedBatch 不变量继续继承 V6→V5→V4。旧快照只做公式回归，不能当当前市场事实。实施当日联网核验官方公开 endpoint、WS 协议、市场元数据、费率、交易状态、FX 与 NYSE 日历，并保存 URL、UTC 时间、版本或内容 hash。

## 固定范围

强制核心 venue：

- Hyperliquid xyz
- Lighter Standard
- GRVT

强制核心 pair：

- Hyperliquid xyz ↔ Lighter Standard
- Hyperliquid xyz ↔ GRVT
- GRVT ↔ Lighter Standard

M0 ticker：NVDA、TSLA、MSFT、MU、SNDK、CRCL。

每个两端真实支持的 pair/ticker 计算两个方向和 $1K/$5K/$10K/$50K 四档。未同时挂牌、元数据不完整或 registry 不合格的组合必须为 Unsupported，不进入状态数和 coverage 分母。

Extended direct API 是候选，不是强制核心。保留 adapter/config/fixtures/runtime discovery。只有官方 runtime discovery 同时确认公开 REST/WS、market type/status、native symbol、contract multiplier、price/qty unit、tick/lot、quote/collateral、source time 与 sequence 语义后才可在某个 run 启用。否则标记 CandidateUnavailable 或 Unsupported，在日报解释，不进入核心 coverage。禁止 PLACEHOLDER symbol 冒充已支持。

## 安全边界

- 不创建 app-live、live feature、真实 execution adapter、认证、签名、私有账户流、API key、私钥、助记词、资金转移或真实订单路径。
- ExecutionPort 只有 NullExecution 与 SimExecution；app-monitor 只能构造 NullExecution。
- 不使用用户账户，不发送订单。
- 合约、FX、时钟、订单簿、费率、schema、存储或版本语义不确定时 fail closed。
- M1 未通过不得输出 Candidate For Paper。
- 公开 REST/WS 行情允许且是本次强制验收内容。

## 当前已确认缺口

不要重新猜测，直接写失败测试并修复：

1. app-monitor public 模式只运行 timer/heartbeat，未启动核心 adapters、FX、BookActors、ingress subscriber 或真实 pipeline。
2. app-replay 只取首条 raw record 的 hash 后构造 synthetic NVDA input，忽略真实 payload 和后续 records。
3. Stage 30–70 只是 norm/opp/sim/risk/report 标签事件。
4. app-report 固定写零机会、零样本和 Unknown health。
5. generic raw envelope 不保存 ingress 的 UTC wall 和 run monotonic。
6. adapters 用本地 AtomicU64 分配 ingest_seq。
7. subscribe_book 只 fetch 一次 REST snapshot，没有持续 WS reader。
8. structural config hash 漏掉 simulation、venue、FX、latency、failure、seed。
9. IngressCoordinator 之外仍可打开第二个 RawEventLog writer。
10. 当前 acceptance 只验证 synthetic smoke。
11. config/pairs.toml 与 registry mapping test 仍把 Hyperliquid↔Extended 写死为第四个 enabled pair；必须与候选语义、测试和 coverage 迁移原子完成。

## 唯一目标数据流

official public REST/WS
→ adapter parse/runtime discovery
→ UnassignedExternalEvent
→ one IngressCoordinator
→ RawEventLog append + fsync
→ publish assigned ingest_seq/wall/monotonic
→ supervised book actor
→ as-of join
→ stages 10/20/30/40/50/60/70
→ atomic DerivedBatch + manifest + checkpoint + optional outbox
→ deterministic replay
→ real report projection

所有 book、market status、FX、timer、health、config boundary、planned stop 与 activation 都走唯一 ingress。adapter、actor、fixture 和 app 不得自行分配全局 ingest sequence，也不得直接写 raw log。

## 执行阶段

每阶段先写会在旧代码上失败的测试，再实现，再运行阶段测试。不要降低断言、ignore 测试或保留双重旧路径。

### Phase 0：基线

- 记录 Git 状态，保护现有 dirty files。
- 保存 fmt、clippy、tests、no-live 基线。
- 建立缺口到 crate/file/test 的矩阵，然后直接继续，不等待确认。
- 临时 run/报告写入新目录，不修改已提交 synthetic fixture。

### Phase 1：唯一 ingress 和 raw envelope

设计版本化 raw envelope，使重启后可恢复 event kind、source venue/instrument/stream、UTC wall、run monotonic、source event time、venue cursor/generation、adapter schema 和原始 wire payload。

ingest_seq 只能由 IngressCoordinator 在单 writer 临界区分配。完整 envelope append + fsync 后才 publish。adapter 内部局部计数使用不同类型和名称，不能进入 DomainOrder。

分离 RawEventLog reader/recovery 与 writer ownership，阻止第二个生产 writer。增加双 writer 拒绝、时钟 roundtrip、fsync-before-publish、重启恢复和 schema migration 测试。

### Phase 2：真实核心 WebSocket adapters

为 Hyperliquid xyz、Lighter Standard、GRVT 实现持续公开行情：

- 官方 REST/meta runtime discovery 和冷启动 snapshot；
- 真实 WS connect/subscribe；
- ping/pong、ack/control/data frame；
- supervisor、timeout、EOF、协议错误和指数退避；
- reconnect 提升 generation，丢弃旧连接迟到消息；
- sequenced venue 验证 snapshot/delta、gap、duplicate、reorder；
- Hyperliquid 使用 FullSnapshotNoSequence；
- schema 和 source-time 不符合声明时 fail closed。

允许引入 Tokio 兼容的公开 WebSocket client，但不得引入签名、钱包或私有 SDK。保留 fixture 测试，新增本地 mock WS server 集成测试。

Extended 候选使用同等质量标准，但其真实 smoke 不属于核心 PASS 条件。

### Phase 3：monitor 接线

app-monitor 默认 public 模式必须实际构造：

- 完整 config snapshot/hashes；
- registry + runtime discovery；
- Reference FX；
- 三家核心 adapter managers；
- 每个支持 instrument 的 BookActor；
- 唯一 ingress/subscribers；
- as-of stores、timer、stale/health；
- DerivedPipeline/Sequencer；
- outbox dispatcher；
- NullExecution；
- graceful/planned stop 和 finalized manifest。

增加 --duration 10m 或等价自动停止参数。--fixture 明确隔离，public 模式不能自动回退 fixture。

核心 venue 初始化失败时相关 pair fail closed，其他健康 pair继续采集，但三 venue 验收不能标 PASS。

### Phase 4：真实 Stage 10–70

删除标签占位，输出版本化结构领域事件：

- 10 Health：实际 venue/FX/clock/storage health。
- 20 Book：generation、cursor、strict/stale/gap/rebuild、本地 L2。
- 30 Normalization：price/qty/contract/FX、共同 lot、累计 L2 sizing/VWAP。
- 40 Opportunity：gross/net bps、IDs、Observed/Open/Updated/Closed lifecycle。
- 50 Simulation：sample、固定 entry/exit、zero/delayed/failure paths、Completed/Incomplete、calibration。
- 60 Risk：RiskGate Allow/Reject；不触发真实 execution。
- 70 Reporting：真实 projection、coverage、simulation summary、cross-boundary chain，以及可选 activation outbox。

保持严格阶段顺序、v4 sort、完整 zero-event batch、manifest/hash/schema/checkpoint 原子性。必须有真实 raw fixture 到真实 stage payload 的集成断言。

### Phase 5：simulation、activation、evaluation

连接现有组件：

- sample 与 opportunity threshold 解耦；
- entry/exit 使用持久化 monotonic/as-of；
- 所有路径最终 flat，否则 Incomplete；
- 前 100,000 个 eligible 固定集合不能补位；
- structural 变化切 DataCohort/root/calibration；
- evaluation-only 变化切 evaluation cohort/segment；
- activation 在最后必要 outcome 的 Stage 70 同事务进入 outbox；
- crash matrix 恢复后只有一个 request ID 和 ingest seq。

生产默认保持 100,000；测试可显式小 N。

### Phase 6：真实 replay

- 扫描并解码全部有效 raw records。
- 禁止 synthetic_root_input，空日志不得生成 synthetic root。
- 使用持久化 wall/monotonic/source/version 重放相同 reducers。
- 默认写独立 replay derived DB 或内存结果，不污染原 run。
- 逐 batch 比较 manifest 和最终 semantic hash。
- hash 排除 run/process noise，但包含全部语义输入、配置版本和领域事件。
- 空日志、未知 schema、非尾部截断、少/多/调序/改 payload 必须失败。

创建含多 venue、ticker、timer、FX、health、boundary 与 activation 的多事件 raw fixture，证明每条 record 被消费。

### Phase 7：真实 report

app-report 按 Asia/Shanghai 日期发现 run，读取真实 manifest、derived projection/batches 和 coverage，生成 summary.md、opportunities.csv、venue_health.csv、simulation.json、run_manifest.json、cross_boundary_chains.json。

数值必须与 SQLite/raw 查询一致，不能在 CLI 固定为零。结论使用真实 M1 gates。Extended 候选单列。

### Phase 8：完整 config hashes

structural hash 至少覆盖 instrument metadata、pair allowlist、fees、venue endpoint/schema/sequence、runtime market metadata、FX、horizon、exit tolerance、latency、fill、failure、recovery、price protection、seed 和 cost formula。

open/hysteresis/margin/coverage/rebuild/survivorship 等 evaluation-only 字段形成独立 hash。用表驱动测试证明每个字段切换正确的 cohort/root。

## 必须新增的测试行为

- public monitor 默认构造三家 adapters、FX、actors、ingress、pipeline。
- raw envelope roundtrip assigned times/source meta。
- adapters 不分配 global ingest seq。
- single raw writer enforced。
- 三家 adapter mock WS snapshot→delta→disconnect→reconnect。
- multi-venue as-of 不读未来。
- stage payload 不是 semantic-tag placeholder。
- raw fixture end-to-end monitor→replay→report。
- replay 消费每条 raw record。
- empty raw 不产生 synthetic opportunity。
- replay remove/add/reorder/mutate/schema mismatch。
- report 与 DB/raw counts 一致。
- structural/evaluation hash 分类。
- Extended 候选不进入核心 coverage。
- 核心 venue unavailable 时 fail closed 且不回退 fixture。

测试名可调整，行为覆盖不得删除。

## 禁止假完成

任一情况存在不得声明完成：

- public monitor 仍只打印 heartbeat；
- app-monitor 依赖图没有三家 adapters 和 FX；
- subscribe_book 只 REST snapshot；
- adapter 仍生成全局 ingest seq；
- raw 无法恢复 wall/monotonic；
- Stage 30–70 仍是占位字符串；
- replay synthetic、只读首条或空日志成功；
- report 固定零值；
- structural hash 不完整；
- acceptance 只跑 fixture；
- 核心 venue 静默替换成 fixture；
- 放宽、删除或 ignore 测试换绿灯。

## 离线验收

运行并保存真实输出：

- cargo fmt --all -- --check
- cargo clippy --workspace --all-targets -- -D warnings
- cargo test --workspace
- powershell -ExecutionPolicy Bypass -File scripts/no_live_scan.ps1
- cargo tree -p app-monitor

更新 scripts/acceptance_m0.ps1，使其验证多事件 fixture 的 ingest→derived→replay→report，并断言产物内容，不只检查 exit code。

## 真实公开行情 10 分钟验收

创建新 run 目录，使用三家核心 venue 的官方公开 REST/WS 连续运行至少 10 分钟。命令应支持类似：

cargo run -p app-monitor --release -- --config config --data data/run-v7-live-<timestamp> --duration 10m --planned-stop

必须证明：

1. 三家 runtime discovery 成功，或为每个不支持 ticker 给出明确原因。
2. 三家公开 WS 建连；每家收到持续数据/heartbeat，至少一个 book version 推进。
3. 三个核心 pair 的六个 ticker 均被分类，支持组合进入两方向四档。
4. raw log 有真实 book、FX、timer、health/boundary 事件，并统计各 kind。
5. derived DB 对实际 roots 有完整 Stage 10–70 manifests。
6. planned stop 后 replay 消费全部 raw，semantic hash 与原 run 一致。
7. 同一上海日期 report 非硬编码，且与 raw/SQLite 计数一致。
8. no-live 和依赖图证明没有认证、签名、私有账户或下单。

核心 venue 官方故障时做有限、带退避重试，保存 URL、UTC 时间、HTTP/WS 错误与 health，验证其他 pair 不被污染，并标记 EXTERNAL_BLOCKED。不能用 fixture 写成真实 PASS。继续完成所有不依赖外部服务的工作；只有三家真实 10 分钟门通过才可声明 V7 完成。

Extended 可用则记录 discovery/WS smoke；不可用只记录候选状态。

## 验收证据包

新增 docs/acceptance/v7_<YYYYMMDD>.md 和对应 logs。文档必须包含：

- code/working-tree 状态与 Rust/tool versions；
- 官方来源和检索时间；
- 命令、exit code；
- 三家连接和更新统计；
- Supported/Unsupported 矩阵；
- raw event counts；
- derived batch counts；
- semantic hash；
- report 路径；
- Extended 候选状态；
- 已知限制；
- 最终 PASS/EXTERNAL_BLOCKED/FAIL。

不要手写或复制旧日志冒充本次证据。

## 最终交付

最终回答前重新运行离线门并读取输出，再核对 10 分钟 run、replay 和 report。说明实际架构修改、三家运行结果、Extended 状态、测试结果、raw/derived 数量、hash、报告路径、未解决问题和复现命令。

只有所有强制门真实通过时使用“完成”或“PASS”。不要把监控价差等同于可实现利润，不要声称适合 paper/live trading。
