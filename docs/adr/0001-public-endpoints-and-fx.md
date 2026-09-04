# ADR 0001: Public Endpoints and FX Sources (M0)

## Status

Accepted (M0 monitor-only); **amended 2026-07-26** — live FX primary is
Kraken Spot WebSocket v2 (see "FX (M0 choice)" below).

## Context

M0 monitors public L2 books on four crypto equity-perps venues and prices risk in USD. Live trading, private streams, signing, and authenticated endpoints are out of scope. Endpoint and FX choices must be fail-closed and re-verifiable.

## Decision

### M0 venues (public market data only)

| Venue | Public market data | Recovery semantic | Notes |
|---|---|---|---|
| Hyperliquid (xyz) | REST `POST https://api.hyperliquid.xyz/info` type=`l2Book`; WS l2Book | **FullSnapshotNoSequence** — each message is atomic full book | max ~20 levels/side; `time` ms source |
| GRVT | REST book + WS `v1.book.s` / delta feeds (`api-docs.grvt.io`) | snapshot seq=0, deltas seq≥1, must increase by 1 | event_time ns |
| Lighter (Standard) | REST `GET https://mainnet.zklighter.elliot.ai/api/v1/orderBookOrders` + WS order_book | nonce / begin_nonce continuity; rebuild on reconnect | Standard injects maker/cancel 200ms, taker 300ms in sim only |
| Extended | REST `GET https://api.starknet.extended.exchange/api/v1/info/markets/{market}/orderbook` + public WS orderbook | snapshot+delta; gap → rebuild | REST may lack source ts → observation-only until source time known |

Adapters must not call private, auth-gated, or order-submission endpoints. No wallet signing, API secrets, or withdrawal paths.

### FX (M0 choice)

> **Amendment (2026-07-26, config `m0-2026-07-20-kraken-ws-v2`):** the live
> primary stablecoin mark is **Kraken Spot WebSocket v2** public ticker BBO
> for `USDT/USD` and `USDC/USD` (`wss://ws.kraken.com/v2`, no auth), declared
> in `config/reference_fx.toml` and supervised fail-closed. The Coinbase REST
> ticker below remains supported **only** for deterministic replay of run
> directories recorded while it was primary and for offline fixtures
> (`crates/reference-fx/src/coinbase.rs` header states this contract).

- **Original primary (now replay/fixture-compat):** Coinbase public ticker REST for `USDT-USD` and `USDC-USD` (bid/ask, no auth). Age must be ≤250ms or mark **Unpriced**.
- **Fallback fiat reference:** Frankfurter / ECB daily (`https://api.frankfurter.dev`) only for non-stable fiat pairs if ever needed.
- **Never** permanently invent USDT/USDC = 1 from mid.
- If both primary sources are unhealthy → all pairs **Unpriced**; fail closed for strict opportunity.

### Fee baselines (fixture regression; re-discover at runtime)

| Venue | Maker / Taker (bps, fixture baseline) |
|---|---|
| Hyperliquid | 0.3 / 0.9 |
| GRVT | −0.01 / 4.5 |
| Lighter Standard | 0 / 0 + latency inject |
| Extended direct | 0 / 2.5 |

### Related M0 constants

- Tickers: NVDA, TSLA, MSFT, MU, SNDK, CRCL
- Pairs: HL↔Lighter, HL↔GRVT, HL↔Extended, GRVT↔Lighter; each direction × `$1K/$5K/$10K/$50K`
- NYSE calendar: ship `config/calendars/nyse_2026.json` with source URL + generation date + content hash

## Consequences

- Config and adapters pin the table above; re-hash endpoints on first live connect.
- Reference-FX marks Unpriced rather than inventing 1.0 stables.
- No-live scan and review gates forbid private/signing paths.

## Verification date

Official endpoint snapshot verified 2026-07-16 (plan). Re-verify at implement time before production monitoring.
