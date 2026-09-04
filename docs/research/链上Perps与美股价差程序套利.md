---
type: reference
created: 2026-07-13
area: "[[Finance]]"
tags: [research, 美股, perps, HFT, 套利, 市场微观结构]
status: complete
---
# 链上 Perps 与美股价差程序套利

> [!summary] 结论先行
> **当前没有证据支持直接进入实盘，也没有任何一条 taker-taker 路径在本轮可用 $10K 同步 VWAP 样本中通过完整开平费与 5bp 缓冲。下一步正确动作是部署只读 WS monitor，不是交易机器人。**
>
> 最值得监控的主线是 **Hyperliquid xyz ↔ Lighter、Hyperliquid xyz ↔ GRVT、Hyperliquid xyz ↔ Extended**；GRVT ↔ Lighter 是高交集但高费用补充。Helix/Injective 的费率极低且与 HL/GRVT 各有 36 个 exact ticker，但 NVDA/TSLA 官方 SDK 盘口稀疏、订单 level 时间陈旧，暂列“高价值证据缺口”。Variational 不能作为执行腿。

## 1. 研究边界与关键证据

截至 2026-07-13，本轮完成了：

- 21 行场所/产品 discovery 记录（其中 Ondo Perps 与 Ondo tokenized spot 分开记载）；
- crypto-native CLOB 权益 ticker 的两两交集；
- 零成交量/基础账户 maker、taker、额外 builder/deployer fee 与平台人工延迟；
- NVDA、TSLA 在 HL、GRVT、Lighter、Extended、Helix 的公开 L2；
- $1K/$5K/$10K/$50K 双向 VWAP、完整开平费用下限与 stale/skew 标记；
- 官方 SDK、订单簿恢复、client ID、deadman/cancel-all 与只读 monitor 架构审计。

本轮**没有**得到足够连续 WS 事件，因此不能回答机会频率、持续时间和实际成交概率。REST/gRPC 快照只能发现市场与验证公式，不能证明 HFT 策略。

## 2. 场所发现图

| 分层 | 场所 | 结论 |
|---|---|---|
| 主执行候选 | Hyperliquid xyz | 65 个直接股票/ETF口径；本报告严格美国上市/ADR/ETF子集55；低 growth-mode 费率、活跃簿 |
| 主执行候选 | GRVT | 69 个直接股票/ETF；与HL严格美股子集43个、与Lighter 39个；深度较好但taker 4.5bp |
| 主执行候选 | Lighter | 56 个直接股票/ETF广义口径；Standard 0/0费率，但maker/cancel 200ms、taker 300ms人工延迟 |
| 主执行候选 | Extended | 19 个严格直接股票/ETF；与HL/GRVT/Lighter各18个 exact ticker；taker 2.5bp |
| 高价值待验收 | Helix/Injective | 官方 active 直接股票/ETF 110个；与HL和GRVT各36个；0.01bp/fill，但当前NVDA/TSLA簿稀疏/陈旧 |
| 小交集补充 | Orderly | GOOGL、NVDA、TSLA 3个直接股票；需继续抓核心簿与当前route费率 |
| 已上线但淘汰HFT | Paradex | 严格10个直接股票/ETF；官方簿存在，但典型spread约151–312bp、部分24h量为0 |
| 覆盖广但费用淘汰 | Aster | 约93个严格直接股票/ETF；VIP0股票maker 10bp/taker 20bp每fill |
| 非CLOB慢速比较 | Ostium、gTrade、Avantis | oracle/vault报价，无可比L2；费用、impact、交易时段更适合低频研究 |
| 低/无活动 | dYdX TSLAX | 24h量0、OI接近0 |
| 已宣布待上线 | Ondo Perps | 官方仍是 upcoming；Ondo Stocks是tokenized spot，不是Perps |
| 不可执行 | Variational Omni | Trading API未开放；报价可缓存600秒；条款禁止跨平台套利/botting/商业用途 |
| 无当前权益市场证据 | Drift、SynFutures、Synthetix/Kwenta等 | “permissionless可创建”不等于当前存在可交易股票市场 |

完整证据见：

- `venue_discovery_map_2026-07-13.csv/json`
- `clob_ticker_overlap_2026-07-13.csv/json`
- `equity_market_map_2026-07-13.csv/json`

## 3. Pairwise ticker 交集与优先级

本报告的交集文件采取更保守的**美国上市股票/ADR/ETF exact ticker**口径；GOOG 与 GOOGL 不自动合并，亚洲本地股、商品、指数、篮子与私募映射单列。

| Pair | 严格交集 | HFT价值 | 当前优先级 |
|---|---:|---|---|
| HL xyz ↔ GRVT | 43 | 最大可执行交集之一、两边簿活跃；但GRVT taker费高 | P0 monitor |
| HL xyz ↔ Lighter | 37 | 完整taker-taker费仅1.8bp；最贴近低费HFT | P0 monitor |
| GRVT ↔ Lighter | 39 | 交集大；完整taker-taker费9bp | P0.5 monitor |
| HL/GRVT/Lighter ↔ Extended | 各18 | API闭环强；费用中等；当前TSLA样本最接近成本线 | P0 monitor |
| HL ↔ Helix | 36 | 完整taker-taker费1.82bp | P0.5，先验收深度/新鲜度 |
| GRVT ↔ Helix | 36 | 低Helix费不能抵消GRVT高taker费 | P1 monitor |
| Lighter ↔ Helix | 29 | 理论完整开平费0.02bp，极有吸引力 | P0.5，但当前Helix簿未过验收 |
| Extended ↔ Helix | 17 | 理论完整开平费5.02bp | P1 |
| Paradex ↔ HL/GRVT | 各10 | symbol有交集但簿宽 | 淘汰HFT |
| Orderly ↔ HL/GRVT | 各3 | 只适合补充NVDA/TSLA/GOOGL | P1 |

## 4. 费用：单位、每边与完整开平

### Hyperliquid xyz：0.3/0.9bp 的完整推导

以零14日成交量、无staking/referral、非aligned quote折扣、direct API不带builder code为基准：

1. 官方 Perps tier 0 基础费率：maker 0.015%=1.5bp，taker 0.045%=4.5bp。
2. xyz 的官方 `perpDexs` API 字段：`deployerFeeScale=1.0`。
3. 官方公式在 `deployerFeeScale >= 1` 时：`scaleIfHip3 = deployerFeeScale × 2 = 2`。
4. NVDA/TSLA/MSFT/MU/SNDK/CRCL 等元数据字段：`growthMode=enabled`，所以 `growthModeScale=0.1`。
5. maker：1.5bp × 2 × 0.1 = **0.3bp/fill**。
6. taker：4.5bp × 2 × 0.1 = **0.9bp/fill**。

这里的 2 倍已经把 protocol 与 HIP-3 deployer 份额纳入总用户费，**不能再额外加一次 deployer fee**。另一类 Hyperliquid builder code 是独立的逐单前端费：direct API不传 builder 参数时为0；若用户授权，Perps最高可另加0.1%=10bp/fill。

### 其他核心场所

- GRVT：maker -0.0001% = **-0.01bp/fill rebate**；taker 0.045% = **4.5bp/fill**。公式为 position size × trade price × fee rate。
- Lighter Standard：maker/taker **0/0bp**；代价是maker/cancel 200ms、taker 300ms人工延迟。Premium 0 LIT则maker 0.4bp、taker 2.8bp，延迟较低。
- Extended direct API：maker 0、taker **2.5bp/fill**；本报告不带 builderId，因此builder fee=0。第三方route可另加逐单builderFee，运行时必须查 user fees。
- Helix/Injective：官方 active market list 当前 maker=taker=0.000001，即 **0.01bp/fill**。
- Paradex：API route maker0/taker2bp；interactive UI显示0/0，必须分route。
- Aster stock VIP0：maker10bp、taker20bp/fill。

### Pair费用下限与告警线

“完整开平”是两条腿开仓+两条腿平仓，共4次fill。下表只含交易费；生产告警还要加退出spread/slippage、延迟 adverse selection、部分成交/失败退出。

| Pair | taker-taker完整开平 | 最优maker-taker完整开平 | fee-only初始告警线* |
|---|---:|---:|---:|
| HL ↔ Lighter | 1.80bp | 1.20bp | TT 6.80bp / MT 6.20bp |
| HL ↔ GRVT | 10.80bp | 6.29bp | TT 16.20bp / MT 11.29bp |
| GRVT ↔ Lighter | 9.00bp | 4.49bp | TT 14.00bp / MT 9.49bp |
| HL ↔ Extended | 6.80bp | 4.30bp | TT 11.80bp / MT 9.30bp |
| HL ↔ Helix | 1.82bp | 1.22bp | TT 6.82bp / MT 6.22bp |
| Lighter ↔ Helix | 0.02bp | 0.02bp | 5.02bp |
| Extended ↔ Helix | 5.02bp | 2.52bp | TT 10.02bp / MT 7.52bp |

* 初始线 = 完整开平费 + max(5bp, 0.5×完整开平费)。生产线必须改为：`p95完整执行成本 + p95延迟损失 + p95失败腿损失 + 安全缓冲`。

maker-taker 只是费用下限，不代表更安全。被动腿的排队位置、未成交、部分成交、撤单延迟与 adverse selection 可能比节省的几bp更贵。

## 5. L2与VWAP结果

### 独立快照说明

文件保留了两组独立样本，没有覆盖或平均：

1. 12:06 UTC discovery快照：NVDA约1秒窗口、TSLA小于0.35秒；保存BBO和前10档美元深度。
2. 12:23 UTC五场所抓取：保存每个request/receive/source timestamp、raw top50、错误重试后的skew和双向VWAP。

第二组部分接口发生TLS重试，NVDA的HL相对GRVT/Lighter约5.3秒偏移，TSLA的GRVT/Helix约5–11秒偏移。这些事件被 `stale_flag=true`，不进入严格机会判断。

### 采样敏感性

- 12:06 NVDA BBO：卖HL 208.39、买Lighter 208.262，表面毛差 **6.15bp**；扣taker-taker完整开平费后仅 **4.35bp**，仍低于6.8bp初始告警线，而且没有逐档成交与持续时间证据。
- 11:02另一组$10K VWAP曾显示同方向毛差 **1.87bp**、扣完整开平费后仅 **0.07bp**。
- 12:23样本同方向$10K毛差已变为 **-1.11bp**，但因5.3秒重试skew只能作为方向反转/采样敏感性证据，不能用于收益判断。

这三组不应被平均。它们说明：BBO正差可在不同采样时点迅速收敛或反转，必须用连续WS本地簿统计持续时间。

### 非陈旧样本中的最佳结果

| Size | Pair/方向 | 毛差 | 扣taker-taker完整开平费 | 扣最优maker-taker费 | 结论 |
|---:|---|---:|---:|---:|---|
| $1K | TSLA：卖HL / 买Extended | 4.25bp | -2.55bp | -0.05bp | 不通过 |
| $5K | 同上 | 4.02bp | -2.78bp | -0.28bp | 不通过 |
| $10K | 同上 | 3.99bp | -2.81bp | -0.31bp | 不通过 |
| $50K | 同上 | -6.41bp | -13.21bp | -10.71bp | 容量放大后反向 |

$10K 其他有效样本：

- TSLA卖HL/买Lighter：毛差 -3.25bp，taker-taker净 -5.05bp。
- NVDA GRVT↔Lighter的最佳方向：毛差 -6.03bp，taker-taker净 -15.03bp。
- Helix相关样本全部因盘口level年龄或跨API skew被降级；本轮不把0.01bp费率等同于可执行性。

完整128行见 `perps_pairwise_vwap_events_2026-07-13.csv/json`。

## 6. HFT匹配的真正难点

### 标的与合约

- GOOG与GOOGL不合并；股票、ADR、ETF、指数、篮子、私募映射分层。
- venue后缀USD/USDT/USDC、`_24_5`只做格式归一，不能覆盖quote/collateral差异。
- 合约乘数、tick/lot、最大OI、杠杆、停牌/结算、拆股/分红/并购处理必须逐市场进入准入表。

### 时间戳与订单簿

- Hyperliquid是全量快照、无sequence；重连必须换book generation。
- GRVT有ns event_time与sequence，适合严格重建。
- Lighter有nonce/begin_nonce；重连可能换API server和offset，必须重建。
- Lighter/Extended REST缺少可直接当source freshness的snapshot time；生产只能依WS。
- Helix的level timestamp是订单更新时间，不是整簿更新时间；低费却可能是陈旧流动性。
- client receive skew不能替代交易所source time；NTP/PTP、本机队列与GC抖动都要记录。

### 非原子双腿

两个独立场所没有原子成交。必须处理：

- 第一腿ACK但第二腿拒单；
- maker腿未成交或部分成交；
- Lighter人工延迟期间对手簿变化；
- 市价保护、price band、off-hours oracle冻结；
- 断线后订单状态UNKNOWN时不能盲目重发；
- 多场所资金预置、提现/bridge慢，不能依赖机会出现后搬钱。

### maker的隐藏成本

maker rebate或零maker费不能证明优势。需要估计排队位置、成交条件、撤单延迟、被毒性流量击中的概率和成交后的短期markout。maker-taker升级必须先用真实WS事件做queue-aware paper，而不是“挂在best就视为成交”。

## 7. 决策分层

### 只读 monitor

1. **HL ↔ Lighter**：最低费用、交集37；重点验证6.8bp以上事件能否持续覆盖300ms Lighter taker延迟。
2. **HL ↔ GRVT**：交集43、深度较好；taker-taker门槛高，只记录异常大edge和GRVT maker场景。
3. **HL ↔ Extended**：交集18、API完整；当前TSLA接近maker-taker费用线但未为正。
4. **GRVT ↔ Lighter**：交集39；主要观察是否存在足以覆盖9bp完整费的结构性偏离。
5. **Helix ↔ HL/Lighter/GRVT/Extended**：低费极有吸引力，但先验收active簿的深度、新鲜度和stream恢复。
6. **Orderly 3 ticker**：作为NVDA/TSLA/GOOGL补充。

### 可进入paper maker-taker的条件

当前没有pair直接进入。满足以下完成目标后，才升级单个pair：

- 在同一ticker/时段取得足够的健康WS同步状态；
- 毛差超过动态maker-taker告警线，并在50/100/250/500ms持续桶中有可重复事件；
- queue模型记录未成交、部分成交、撤单延迟与markout；
- $10K仍有至少5bp安全缓冲，且$50K容量衰减可解释；
- 断线、gap、stale、重连与venue reject故障注入全部通过。

### 淘汰或等待

- Paradex：当前簿宽/低量淘汰HFT。
- Aster：零VIP完整taker-taker双腿开平费80bp，费用层淘汰。
- Variational：API与条款双重排除。
- dYdX TSLAX：无活动。
- Ondo Perps：等待真实上线；Ondo Stocks只保留spot锚。
- Ostium/gTrade/Avantis：非CLOB，另做慢速策略，不混入本HFT排名。

## 8. 只读 monitor MVP

数据流：

```mermaid
flowchart LR
    A["官方 WS / gRPC"] --> B["Venue Adapter"]
    B --> C["symbol/contract 标准化"]
    C --> D["本地 L2 + gap/stale"]
    D --> E["双向 $1K/$5K/$10K/$50K VWAP"]
    E --> F["taker-taker / maker-taker 成本"]
    F --> G["事件持续时间与容量"]
    G --> H["只读告警 + 数据库"]
```

核心字段：

- 原始：venue、symbol、source event time、client receive time、sequence/nonce、book generation、price、size。
- 合约：canonical ticker、instrument type、multiplier、quote、collateral、tick/lot、oracle、trading hours、funding interval。
- 机会：方向、目标金额、bid/ask VWAP、毛差、完整费率、动态门槛、receive skew、edge duration、capacity。
- 健康：gap、stale、reconnect、rate limit、server route、clock offset。

可复现配置见 `monitor_reproduction_config_2026-07-13.json`。

## 9. 数据验收门

不用“运行若干天”代替完成标准。monitor必须完成：

1. 覆盖美股常规时段、盘前、盘后、隔夜/闭市、周末五类状态，并分别统计。
2. 核心pair每个ticker至少100,000个双方健康且receive skew≤50ms的同步状态。
3. 有效事件覆盖率≥99.9%；sequence/nonce gap、stale率、重连恢复时间都有分位数。
4. 超过动态告警线的事件按持续≥50/100/250/500ms分桶；每个pair/ticker/时段至少30个事件才估计频率，少于30只报告上限。
5. $1K/$5K/$10K/$50K分别输出可填充率、gross、taker-taker、maker-taker和容量衰减。
6. maker-taker paper至少形成1,000个可追踪挂单意图，记录未成交、部分成交、撤单延迟与adverse selection。
7. 加入平台人工延迟、p95网络延迟和失败退出后，候选仍保留≥5bp安全缓冲。

## 10. Funding与历史回测边界

Funding降为次要变量。旧数据仍可作为基线：

- [[Hyperliquid_美股相关合约资金费率_全历史_2026-05-16]]：84个权益相关合约、截至2026-05-15。
- [[Hyperliquid_美股资金费率做空套利_手续费回测_2026-05-16]]：历史结果已显示基础手续费会大面积吃掉机械切换收益；“最优”版本使用未来信息，不可执行。
- [[BinanceAlpha_Ondo证券对冲Hyperliquid价差_2026-05-17]]：小时close，不是同步bid/ask。

本轮未建立各venue统一7/30日、同ticker、同口径funding/basis序列；不能用零散历史API返回给HFT下结论。等WS monitor先解决价格和成交证据后，再把funding作为持仓收益/成本叠加。

## 11. 工程与安全

- 复用各场所官方SDK/协议，自建统一adapter；GRVT不能因缺少现成Nautilus插件被排除。
- [[github_framework_audit_2026-07-13|GitHub 与官方 SDK 审计]] 已重写为crypto-native HFT版本。
- monitor只用公开行情；不使用真实key、私钥、提现权限或真实资金。
- 如果进入paper，必须有client ID、订单查询闭环、deadman/cancel-all、WAL、启动对账、最大单腿暴露和kill switch。
- 本轮临时只读Injective SDK的依赖日志出现旧版 @cosmjs/crypto 安全提示；未使用私钥。未来签名执行前必须升级/审计依赖。

## 12. 研究产物

- `venue_discovery_map_2026-07-13.csv/json`
- `clob_ticker_overlap_2026-07-13.csv/json`
- `hft_venue_fee_latency_matrix_2026-07-13.csv/json`
- `perps_l2_snapshot_2026-07-13.csv/json`
- `perps_pairwise_vwap_events_2026-07-13.csv/json`
- `monitor_reproduction_config_2026-07-13.json`
- `github_framework_audit_2026-07-13.md`
- `backtest_report_2026-07-13.md`
- `paper_simulation_report_2026-07-13.md`

## 13. 官方来源

- [Hyperliquid fees](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/fees)
- [Hyperliquid builder codes](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/builder-codes)
- [GRVT fee model](https://help.grvt.io/en/articles/9614699-how-does-grvt-s-fee-model-work)
- [GRVT market data API](https://api-docs.grvt.io/market_data_api/)
- [Lighter trading fees](https://docs.lighter.xyz/trading/trading-fees)
- [Lighter account types](https://apidocs.lighter.xyz/docs/account-types)
- [Lighter WebSocket](https://apidocs.lighter.xyz/docs/websocket-reference)
- [Extended trading fees](https://docs.extended.exchange/extended-resources/trading/trading-fees-and-rebates)
- [Extended TradFi markets](https://docs.extended.exchange/extended-resources/trading/tradfi-markets)
- [Injective derivatives indexer](https://docs.injective.network/developers-native/query-indexer/derivatives)
- [Injective public endpoints](https://docs.injective.network/infra/public-endpoints)
- [Injective active market list](https://github.com/InjectiveLabs/injective-lists)
- [Paradex markets API](https://api.prod.paradex.trade/v1/markets)
- [Aster stock contracts](https://docs.asterdex.com/product/aster-perpetual-pro/stock-contracts)
- [Variational API](https://docs.variational.io/technical-documentation/api)
- [Variational Terms of Use](https://docs.variational.io/legal/terms-of-use)

## 相关阅读

- [[权益永续合约]]
- [[全成本套利门槛]]
- [[双腿执行风险]]
- [[预言机基差]]
- [[程序化收入]]
- [[二级市场投资]]
