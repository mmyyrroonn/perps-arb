---
type: reference
created: 2026-07-13
area: "[[Finance]]"
tags: [research, backtest, perps, HFT]
status: complete
---
# 链上权益 Perps HFT 回测与可复现说明

> [!warning] 证据等级
> 本轮完成的是**同步快照级可成交VWAP复核**，不是连续事件回测。128条pairwise行来自NVDA/TSLA、8组场所pair、双向、$1K/$5K/$10K/$50K。由于没有连续WS事件，不能推导机会频率、持仓时间或年化收益。

## 当前样本

- 原始与BBO：`perps_l2_snapshot_2026-07-13.csv/json`
- VWAP事件：`perps_pairwise_vwap_events_2026-07-13.csv/json`
- 配置：`monitor_reproduction_config_2026-07-13.json`
- 费用/延迟：`hft_venue_fee_latency_matrix_2026-07-13.csv/json`

两组独立快照分别保留：

- 12:06 UTC discovery BBO/前10档总深度；
- 12:23 UTC 五场所raw top50与request/receive/source timestamp。

不对两组做平均。第二组出现接口TLS重试，skew>1秒或source/best-level age>2秒的行自动标为stale。

## 公式

```text
gross_entry_bps = (sell_bid_vwap / buy_ask_vwap - 1) × 10000
taker_taker_roundtrip_fee = 2 × (taker_A + taker_B)
maker_taker_roundtrip_fee =
  min(maker_A + taker_B + taker_A + taker_B,
      taker_A + maker_B + taker_A + taker_B)
fee_only_net = gross_entry_bps - roundtrip_fee
```

VWAP按目标美元金额逐档消耗；深度不足时不外推，标记 `complete=false`。fee-only net尚未扣退出spread/slippage、funding、bridge、失败腿和资金机会成本。

## 结果

非陈旧且两腿深度完整的样本中：

| Size | 最佳事件 | gross | taker-taker fee-only net | maker-taker fee-only net |
|---:|---|---:|---:|---:|
| $1K | TSLA卖HL/买Extended | 4.25bp | -2.55bp | -0.05bp |
| $5K | 同上 | 4.02bp | -2.78bp | -0.28bp |
| $10K | 同上 | 3.99bp | -2.81bp | -0.31bp |
| $50K | 同上 | -6.41bp | -13.21bp | -10.71bp |

没有一条通过“完整开平费+5bp缓冲”。

NVDA的独立BBO快照曾出现HL卖/Lighter买6.15bp毛差；11:02的$10K VWAP同方向仅1.87bp，12:23样本又反向。该差异只证明采样敏感性，不能当作机会。

## 旧历史资产

- Hyperliquid权益funding原始数据：84个有效合约，截至2026-05-15。
- 旧手续费回测显示机械funding切换大多被基础费率拖累；使用未来信息的“最优”策略只代表上限。
- Ondo/HL旧basis是小时close，不是同步bid/ask。

本轮没有把这些旧数据混入HFT结果。7/30日跨venue funding/basis缺少统一同ticker、同时间戳、同价格口径，因此明确留为缺口。

## 从快照升级为事件回测的验收

- 核心pair每个ticker至少100,000个双方健康、receive skew≤50ms状态。
- 覆盖常规盘、盘前、盘后、隔夜/闭市、周末，并分层。
- edge持续≥50/100/250/500ms分别计数。
- 每个pair/ticker/时段至少30个超过动态门槛事件才估计频率。
- maker模型必须有队列、取消延迟、partial fill与成交后markout；不能假设挂单必成。
- 生产门槛加入p95网络延迟、平台人工延迟与失败退出。

## 复现边界

本轮没有保存真实账户数据、API key、私钥或订单。公开REST/gRPC结果可随市场变化；文件中的时间戳与snapshot_id用于复核当时状态，不保证未来重复同一价格。

