---
type: reference
created: 2026-07-13
area: "[[Finance]]"
tags: [research, perps, 数据来源, API]
status: complete
---
# 链上 Perps 与美股价差研究：来源台账

> [!info] 核验口径
> 本台账记录 2026-07-13 的只读抓取。成功响应与失败重试分开记录；瞬时失败不解释为“零市场”。

## 已成功的官方只读请求

| 时间（UTC） | 数据域 | 请求 | 用途 | 结果摘要 |
|---|---|---|---|---|
| 2026-07-13 09:59 前后 | Hyperliquid HIP-3 registry | `POST https://api.hyperliquid.xyz/info`，body `{"type":"perpDexs"}` | builder 身份、deployer、OI cap、fee scale | 返回 9 个非空 builder：xyz、flx、vntl、hyna、km、abcd、cash、para、mkts |
| 2026-07-13 09:59 前后 | Hyperliquid markets | `POST https://api.hyperliquid.xyz/info`，body `{"type":"metaAndAssetCtxs","dex":"<dex>"}` | 市场、mid、oracle、mark、funding、OI、24h名义量 | xyz 101 个市场、86 个有 mid；flx/vntl/km/cash 当前 0 个有 mid；mkts 仅 US500/USTECH 有 mid |
| 2026-07-13 09:59 前后 | Binance Ondo RWA catalog | `GET https://www.binance.com/bapi/defi/v1/public/wallet-direct/buw/wallet/market/token/rwa/stock/detail/list/ai?type=1` | ticker、链、合约、multiplier | 返回 1,317 条链-证券记录、439 个唯一 ticker |
| 2026-07-13 09:59 前后 | Binance Alpha exchange info | `GET https://www.binance.com/bapi/defi/v1/public/alpha-trade/get-exchange-info` | Alpha symbol 状态与精度 | 返回 1,396 个 Alpha symbol；不能直接当作证券数 |
| 2026-07-13 09:59 前后 | Binance Alpha token list | `GET https://www.binance.com/bapi/defi/v1/public/wallet-direct/buw/wallet/cex/alpha/all/token/list` | alphaId、ticker、stockState、marketStatus、multiplier、24h token 成交额 | 返回 656 个 Alpha token；已见 stockState 证券字段，交集统计待重试完成 |

## 失败与重试记录

- 2026-07-13 约 09:59 UTC：一次把 Binance token-list、exchange-info 与 Hyperliquid 联查合并的请求在 token-list 阶段出现“无法连接到远程服务器”。此前两个 Binance endpoint 均已分别成功。本次失败不记为零交集；后续使用分步抓取与指数退避重试。
- PowerShell 沙箱内首次 TLS 请求失败；在获批的沙箱外网络中以 TLS 1.2 只读访问成功。没有使用任何 API key、账户、私钥或交易权限。

## 官方文档入口

- [Hyperliquid Info endpoint](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint)
- [Hyperliquid Fees](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/fees)
- [Hyperliquid HIP-3](https://hyperliquid.gitbook.io/hyperliquid-docs/hypercore/hip-3)
- [Binance Developer Center](https://developers.binance.com/en)
- [Binance tokenized securities info（官方 Skills Hub）](https://www.binance.com/en/skills/detail/binance-web3/binance-tokenized-securities-info)

## 当前证据边界

- `metaAndAssetCtxs` 是单时点上下文，不是同步双边订单簿历史；只能证明市场、当前价格字段与 24h 汇总，不证明价差可执行。
- Binance Ondo 目录数、Alpha token 数、Alpha symbol 数是三个不同集合，必须用 `ticker → alphaId → TRADING symbol` 联查后才能报告直接交集。
- 权益 token 的 `multiplier` 会随分红/拆股调整；每次交易前都必须重新拉取，不能永久写死。
- 所有时变结论的统一核验日为 2026-07-13；后续抓取会保留更精确的 UTC 接收时间。

## 相关阅读

- [[链上Perps与美股价差程序套利]]
- [[RWA代币化]]
- [[Hyperliquid_美股相关合约资金费率_全历史_2026-05-16]]


## HFT 聚焦补充（2026-07-13 12:23 UTC）

### Hyperliquid

- 费用公式：https://hyperliquid.gitbook.io/hyperliquid-docs/trading/fees
- Builder codes：https://hyperliquid.gitbook.io/hyperliquid-docs/trading/builder-codes
- 公开 API：POST https://api.hyperliquid.xyz/info
- 核验字段：xyz `deployerFeeScale=1.0`；样本权益市场 `growthMode=enabled`；tier0基础maker/taker 1.5/4.5bp经HIP-3 scale2与growth0.1后为0.3/0.9bp。

### GRVT

- 费用：https://help.grvt.io/en/articles/9614699-how-does-grvt-s-fee-model-work
- 市场数据：https://api-docs.grvt.io/market_data_api/
- 公开簿：POST https://market-data.grvt.io/full/v1/book
- 核验：L1 perps maker -0.01bp、taker4.5bp；book event_time为ns。

### Lighter

- 费用：https://docs.lighter.xyz/trading/trading-fees
- Account types：https://apidocs.lighter.xyz/docs/account-types
- WS：https://apidocs.lighter.xyz/docs/websocket-reference
- 公开簿：https://mainnet.zklighter.elliot.ai/api/v1/orderBookOrders
- 核验：Standard 0/0费，maker/cancel 200ms、taker300ms；Premium 0 LIT 0.4/2.8bp。

### Extended

- 费用：https://docs.extended.exchange/extended-resources/trading/trading-fees-and-rebates
- API：https://api.docs.extended.exchange/
- TradFi机制：https://docs.extended.exchange/extended-resources/trading/tradfi-markets
- 核验：maker0、taker2.5bp；direct route builderFee=0；闭市oracle与impact-mid混合。

### Injective / Helix

- Active市场清单：https://github.com/InjectiveLabs/injective-lists
- Derivatives indexer：https://docs.injective.network/developers-native/query-indexer/derivatives
- Public endpoints：https://docs.injective.network/infra/public-endpoints
- 核验：NVDA/USDC market id `0xb9d9202c588e860382c96aee096f9655fce339f6b51833a939a37d2437080c17`；TSLA/USDC `0x802ff0b7a26a1e5f1665f88919b25db52a5b110d11763e427b9b4875e3b74385`；maker=taker0.01bp/fill。官方 SDK `fetchOrderbookV2` 已成功。

### 其他

- Paradex markets：https://api.prod.paradex.trade/v1/markets
- Paradex orderbook：https://docs.paradex.trade/api/prod/markets/get-orderbook
- Aster stocks：https://docs.asterdex.com/product/aster-perpetual-pro/stock-contracts
- Variational API：https://docs.variational.io/technical-documentation/api
- Variational Terms of Use：https://docs.variational.io/legal/terms-of-use

> [!note] 时间戳边界
> `perps_l2_snapshot_2026-07-13.csv/json` 保存独立12:06 discovery快照与12:23同步抓取。后者单接口重试会扩大pair skew；stale行只作观察，不进入严格机会结论。
