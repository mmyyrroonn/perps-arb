---
type: reference
created: 2026-07-13
area: "[[Finance]]"
tags: [research, paper-trading, perps, HFT]
status: complete
---
# 链上权益 Perps 纸面仿真报告

> [!summary] 结论
> **没有路径升级为纸面自动下单协调器。** 当前只完成“静态两腿成交仿真”：用目标金额VWAP吃两边真实公开簿，再扣完整开平费用下限。所有有效$10K样本为负；maker-taker最佳样本仍为-0.31bp，尚未计排队和adverse selection。

## 仿真场景

- 标的：NVDA、TSLA。
- 场所：HL xyz、GRVT、Lighter、Extended、Helix/Injective。
- 名义本金：$1K/$5K/$10K/$50K。
- 方向：每个pair双向。
- 场景A：taker-taker开仓，未来以两边taker平仓。
- 场景B：一条腿maker、一条腿taker开仓，未来两边taker平仓；只计算费用下限，不假设maker成交。
- stale门：pair receive skew>1秒、或可用source/best-order age>2秒即降级观察。

## 结果

- 有效$10K最佳：TSLA卖HL/买Extended，gross 3.99bp；taker-taker完整费6.8bp，fee-only net -2.81bp；最优maker-taker完整费4.3bp，fee-only net -0.31bp。
- $50K同方向gross转为-6.41bp，说明可部署容量比BBO更重要。
- Helix虽然每fill仅0.01bp，但当前簿稀疏，NVDA最佳订单时间分别有秒级至数十秒年龄；没有进入有效样本。
- Lighter Standard的0费未加入“费用”，但300ms taker人工延迟已列为后续仿真必须注入的状态变量。

## 为什么不进入paper下单

静态快照没有：

- 连续edge持续时间；
- maker队列位置与成交概率；
- ACK/fill延迟分布；
- 部分成交、拒单、UNKNOWN订单；
- 两腿对冲失败和异常退出；
- 订单簿gap与重连期间状态；
- 真实资金预置、抵押品与withdraw/bridge约束。

把这些未知量设为0会系统性高估收益。

## 下一道paper门

只读monitor完成以下目标后，只选一个pair进入完全模拟协调器：

1. 至少100,000个健康同步状态/核心ticker/pair，skew≤50ms。
2. 超过动态门槛的事件在50/100/250/500ms持续桶中可重复。
3. $10K与$50K都能填充，$10K扣p95总成本后仍≥5bp。
4. maker-taker形成至少1,000个paper挂单意图，记录未成交、partial fill、撤单延迟和5/50/250ms markout。
5. 状态机故障注入通过：一腿拒单、一腿partial、重复ACK、断线、重启、stale quote、rate limit。
6. 没有真实key、真实订单或真实资金；任何实盘另行确认。

## 纸面状态机

```text
OBSERVED
  -> ELIGIBLE
  -> PREPARED
  -> LEG_A_ACK / LEG_B_ACK
  -> PARTIALLY_HEDGED
  -> HEDGED
  -> EXITED
  or ABORTED / EMERGENCY_FLATTEN
```

每次意图必须记录 `intent_id`、两端client order id、预期/实际VWAP、裸露金额、裸露毫秒、拒单原因与补偿动作。

