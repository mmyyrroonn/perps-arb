---
type: reference
created: 2026-07-13
area: "[[Finance]]"
tags: [research, 程序化交易, GitHub, HFT, perps]
status: complete
---
# GitHub 与官方 SDK 审计：Crypto-native 权益 Perps HFT

> [!summary] 最终判断
> 第一阶段不应先选“通用套利机器人”，而应以**官方行情 API / SDK + 自建只读 adapter**组成 monitor。目标场所没有一个通用框架能同时正确处理 Hyperliquid、GRVT、Lighter、Extended 与 Injective 的订单簿恢复语义。连接器缺失只增加工程成本，不构成排除 GRVT 的理由；市场交集、费率、深度、时间戳与条款才是准入主因。

## 审计边界

- 核验日：2026-07-13。
- 仅检查官方文档、官方 GitHub、release、接口与公开只读行情；没有使用私钥、API secret 或交易权限。
- 临时运行了 Injective 官方 SDK 的只读 fetchOrderbookV2，成功取得 NVDA/TSLA active USDC 市场 L2；未安装或运行第三方“套利机器人”。
- 旧版跨 IBKR、Databento、Binance 的宽口径框架不再作为本轮主线；本轮只评估 crypto-native 权益 Perps↔Perps。

## 场所 adapter 结论

| 场所 | 官方实现 | 订单簿恢复 / 时间戳 | 订单生命周期能力 | 复用判断 |
|---|---|---|---|---|
| Hyperliquid HIP-3 | [官方 Python SDK](https://github.com/hyperliquid-dex/hyperliquid-python-sdk)，既有审计固定 master 2fdb18f / 0.24.0 | l2Book 逐块全量快照，无传统 sequence；重连必须丢弃旧簿 | cloid、批量改单/撤单、scheduleCancel、testnet | **复用签名与 REST；WS 重连、重订阅、stale guard 自建** |
| GRVT | [官方 grvt-pysdk](https://github.com/gravity-technologies/grvt-pysdk) | WS snapshot+delta，带 sequence；REST event_time 为 ns | client_order_id、私有流、cancel-on-disconnect、testnet | **第一梯队，自建统一 adapter；没有 Nautilus 插件不应降级** |
| Lighter | [官方 lighter-python](https://github.com/elliottech/lighter-python)，约 2026-05 v1.1.0 | 约 50ms；nonce/begin_nonce 连续；重连 offset 可变 | client_order_index、sendTx/batch、scheduled cancel-all、testnet | **第一梯队；编码 gap 检测与重建，并注入 Standard 人工延迟** |
| Extended | [官方 Python SDK](https://github.com/x10xchange/python_sdk) 与 [API](https://api.docs.extended.exchange/) | REST/WS orderbook；本轮 REST 只有 client receive time | externalId、私有流、mass-cancel、deadman、Sepolia | **第一梯队；direct API 不带 builder fee，运行时仍查 user fees** |
| Helix / Injective | [官方 Python SDK](https://github.com/InjectiveLabs/sdk-python)、[TS 查询文档](https://docs.injective.network/developers-native/query-indexer/derivatives)；Python v1.16.0（2026-06-29） | fetchOrderbookV2 有 sequence；stream 有 updates；level time 是订单更新时间 | cid、batch create/cancel；链上签名；无原生断线 deadman | **只读 monitor 高优先级；已成功取簿，但 NVDA/TSLA 稀疏且陈旧** |
| Paradex | [官方 paradex-py](https://github.com/tradeparadex/paradex-py)，README 标注 experimental | REST/WS orderbook、BBO、summary | client_id、cancel-on-disconnect、JWT 滚动、testnet | **只借 adapter；151–312bp 宽簿淘汰 HFT** |
| Orderly | [官方 orderly-sdk-js](https://github.com/OrderlyNetwork/orderly-sdk-js) | REST/WS CLOB；需自行 watchdog | client_order_id、execution report、cancel-all、testnet | **3 个直接 ticker 的补充源；先做只读** |
| Aster V3 | [官方 API 文档](https://github.com/asterdex/api-docs) | REST/WS depth/bookTicker | newClientOrderId、countdownCancelAll、testnet | **覆盖广但零 VIP 股票费率 10/20bp，费用层淘汰主 HFT** |
| Variational | [官方 API](https://docs.variational.io/technical-documentation/api)、[Terms of Use](https://docs.variational.io/legal/terms-of-use) | 无公开 CLOB/WS；报价可能缓存 600 秒 | Trading API 未开放 | **不可执行；条款禁止跨平台套利/botting/商业用途** |

## 通用框架判断

### 只读 monitor

最小 monitor 不需要先引入完整 OMS。推荐 TypeScript 或 Python 单进程原型，直接调用各场所官方 API/SDK，统一输出 BookSnapshot、BookDelta 与 VenueHealth。先把数据正确性和事件频率跑通，再决定是否需要 NautilusTrader。

### 纸面执行与后续 OMS

[NautilusTrader](https://github.com/nautechsystems/nautilus_trader) 可保留为后续事件引擎候选；旧审计固定正式版本 v1.230.0@8160730c7c550480b0a439fb11086a4c4de15f0b。它有状态、风控、reconciliation 与 Hyperliquid adapter，但没有本轮 GRVT、Lighter、Extended、Injective 权益市场的完整原生覆盖，因此仍需自建 adapter。不要因为已选框架而反向筛掉市场。

[hftbacktest](https://github.com/nkaz001/hftbacktest) 可用于 queue/latency/partial-fill 敏感性；不能代替真实 WS 事件采集，也不能把 maker 成交率假设为 100%。

## 只读 monitor 最小架构

```mermaid
flowchart LR
    A["各场所官方 WS / gRPC"] --> B["Venue Adapter"]
    B --> C["符号、乘数、tick/lot、抵押品标准化"]
    C --> D["本地 L2 + gap/stale 检测"]
    D --> E["双向目标金额 VWAP"]
    E --> F["费用/延迟/失败成本门槛"]
    F --> G["事件库 + 告警，不下单"]
    B --> H["原始消息与时钟审计"]
    H --> D
```

每条 adapter 必须暴露：

1. venue_event_ts、client_receive_ts、sequence/nonce、book_generation。
2. 原始 symbol、canonical ticker、quote/collateral、contract multiplier、tick/lot。
3. snapshot → delta 恢复状态、gap 原因、重连次数和最后有效 source time。
4. maker/taker tier、builder/deployer fee、平台注入延迟与 funding interval。
5. $1K/$5K/$10K/$50K 双向 VWAP、可填充金额与盘口年龄。

## 执行层不可省略的自建模块

如果只读数据通过验收，仍需独立实现：

- intent_id → 两端 client order id 的幂等映射；
- PREPARED → LEG_A_ACK/PARTIAL → HEDGED → DONE/ABORT 状态机；
- 最大单腿名义本金、最大裸露毫秒、部分成交补偿、拒单与 UNKNOWN 状态查单；
- WAL、启动对账、持仓/挂单/成交三方核对、全局 kill switch；
- maker 排队位置、撤单延迟、adverse selection 与成交概率模型；
- venue rate-limit bucket、JWT/nonce/签名生命周期和最小权限 key。

## 最小测试清单

- 每个 adapter 都通过：冷启动 snapshot、连续 delta、故意丢一条消息、断网重连、切换 API server、重复消息、乱序消息。
- 对同一 ticker 注入不同 tick/lot、GOOG/GOOGL、USD/USDT/USDC、_24_5 后缀，验证不会错误合并。
- 费用单元测试覆盖：单 fill、双腿入场、完整开平、maker-taker、builder/deployer fee。
- Helix 必须检查 active market ID；不得读取已 paused 的 NVDA/USDT 旧市场。
- Lighter Standard 必须把 maker/cancel 200ms、taker 300ms 注入仿真时钟。
- 没有稳定 client ID + 查单闭环的 adapter 不得进入自动执行。

## 安全边界

- monitor 只用公开行情，不使用账户 key。
- 进入 paper 后也只用 testnet 或完全模拟；真实 key、私钥和提现权限不在本研究范围。
- 官方 SDK 仍需固定版本、依赖锁、secret scan 与供应链检查。本轮 Injective SDK 安装日志提示下游旧版 @cosmjs/crypto 安全告警；虽然只读查询未触及私钥，未来若签名必须先解决依赖风险。
- 不运行无许可证、混淆二进制、收益截图驱动或要求关闭 TLS 的第三方机器人。

## 关联产物

- [[链上Perps与美股价差程序套利]]
- hft_venue_fee_latency_matrix_2026-07-13.csv
- perps_l2_snapshot_2026-07-13.json
- perps_pairwise_vwap_events_2026-07-13.csv
