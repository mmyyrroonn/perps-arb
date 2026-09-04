# Zero-Reference Entry-Limit Paper Design

## Status and scope

This specification replaces the paper-entry assumptions that produced the anomalous SNDK GRVT-Lighter loss. It changes paper behavior only. It must not add authentication, signing, credential use, private account access, or real order submission.

The approved behavior is:

- configurable reference mode, with the next paper run using `zero`;
- strict per-leg FOK limit orders for entry only;
- independent venue execution using the existing latency model;
- market-FOK normal exits and market-FOK recovery;
- durable decision-time book and pricing evidence sufficient to reproduce every entry decision.

The existing authoritative event-time order remains `Recovery -> Exit -> Entry -> Evaluation` for equal economic times.

## Motivation and confirmed evidence

The prior run recorded a GRVT-Lighter SNDK decision with positive model edge but later simulated an entry buy on GRVT at `1134.913420...` and an entry sell on Lighter at `1129.744006`. The eventual GRVT sell was `1101.163581...`, producing a paper loss of approximately `320.93 USD` including fees.

The old ledger did not retain the decision-time leg prices or books, so it cannot distinguish a decision-to-fill quote change from a decision-pricing defect. A later public GRVT snapshot also showed an approximately `265 bps` SNDK internal spread, so a wide but valid public order book is plausible. This design therefore does not add an arbitrary spread filter. It makes the entry executable as a real limit FOK and makes the original decision reproducible from durable evidence.

## Reference modes

Add an explicit reference mode under the paper reference configuration:

```toml
[reference]
mode = "zero" # zero | adaptive
```

### `zero`

- The applied and frozen reference basis is exactly `0 bps` for every scope and session.
- Entry pricing assumes convergence toward zero.
- Normal exit is signaled when the live signed basis is within the existing hit tolerance of zero, crosses zero, or reaches the configured maximum holding time.
- Reference sample ticks and adaptive statistics may continue to be collected for diagnostics, but they must not influence pricing, arbitration, entry, or exit.
- Strategy readiness must not wait for adaptive bootstrap samples. Reference heartbeat and zero-reference snapshots remain required evidence.

### `adaptive`

- Preserve the current bootstrap, rolling median, transition, and rate-limited applied-reference behavior.
- This mode remains available for later A/B comparison but is not used by the next paper run.

The effective configuration and every report must state the selected reference mode. A zero-reference result must not be mixed with an adaptive-reference result under the same model label.

## Venue latency

Keep the approved venue latency model:

| Venue | Simulated action latency |
|---|---:|
| Hyperliquid xyz | 50 ms |
| GRVT | 50 ms |
| Lighter Standard | 300 ms |

Latency is measured from the action decision economic time to the book lookup used for simulated execution. Both legs are submitted from the same decision but resolve independently at their venue deadlines. They are not atomic.

The latency applies to entry, normal exit, and recovery actions. Reports must retain the configured latency per intent.

## Decision-time evidence

Every proposed entry that reaches `commit_entry` must durably preserve the exact immutable `BeforeTimeBundle(t)` evidence used by pricing before either scheduled action is admitted.

Persist one pair-level decision record with:

- decision/episode/trade/run identifiers;
- scope, ticker, pair, session, and direction;
- decision economic time and wall time;
- reference mode and applied reference basis;
- target quantity and decision risk notional;
- gross convergence capture, open fees, reserved close fees, exit-liquidity reserve, latency/failure reserve, funding reserve, and candidate net edge for the 10k tier;
- account and mutex admission results.

Persist one leg record per venue with:

- intent identifier, venue, side, and quantity;
- full decision-time bid and ask levels from the exact retained book snapshot;
- book health, generation, version, cursor, source time, and admission time;
- quote asset and instrument pricing metadata;
- FX pair, version, bid, ask, and the side-selected FX rate;
- decision native-quote VWAP, USD VWAP, native and USD notional;
- the worst price level consumed by the decision FOK walk;
- the submitted native-quote limit price.

The records must be committed atomically with the trade and entry intents. Reusing an identifier with different evidence is ledger-fatal; identical replay is idempotent.

This evidence is bounded because it is written only for committed entry attempts, not every market-data update.

## Entry limit construction

The limit price is derived at decision time from the same side and quantity used by the 10k candidate:

- buy limit: the highest ask price touched while consuming the full target quantity;
- sell limit: the lowest bid price touched while consuming the full target quantity.

The limit is expressed in the venue's native quote units, not USD, so it matches real venue order semantics. No extra tolerance is added. Decision VWAP is evidence only and is not the limit.

If the decision book cannot fill the complete quantity, the candidate is unavailable and no entry intent is committed.

## Entry execution

At each entry intent deadline, use the authoritative book at or before that deadline and apply an inclusive limit-FOK sweep:

- a buy may consume asks with `price <= limit_price`;
- a sell may consume bids with `price >= limit_price`;
- price improvement is accepted;
- the entire quantity must be available inside the limit;
- partial fills are not fabricated.

The executor does not recompute reference, candidate edge, or pair spread at the deadline. The limit itself is the approved decision-time price protection.

Failure classification must remain explicit:

- `WsContinuityUnavailable`: the required book is not trusted/eligible;
- `FxUnavailable`: fill accounting cannot use an eligible FX predecessor;
- `LimitFokRejected`: a trusted book exists but the full quantity cannot execute within the entry limit;
- `FokRejected`: reserved for market-FOK actions whose full quantity is unavailable.

`LimitFokRejected` must be visible separately in the ledger and reports.

## Two-leg outcomes

Entry legs resolve independently. A fill or rejection on the first resolved leg
does not cancel, accelerate, or otherwise change the already-scheduled second
leg. The pair outcome is classified only after both entry intents reach a
terminal state:

- both filled: transition to `Open`;
- neither filled: transition to `Rejected`, with zero fills and zero realized PnL;
- exactly one filled: transition to `EntryLeggingFailure` and immediately create a market-FOK recovery intent for only the filled exposure.

The second entry leg is not retroactively canceled or fabricated merely because the first resolved differently. This preserves the approved realistic cross-venue legging risk.

"Immediately" means no strategy wait or new market condition is introduced.
The recovery intent still executes after the configured latency of the venue
holding the residual exposure. The exposure remains explicit in the ledger
until that recovery fills.

## Normal exit and recovery

Entry limits must not propagate to exit or recovery intents.

### Normal exit

- Trigger on zero-reference hit/cross or maximum holding time in zero mode.
- Submit both close legs as market-FOK actions using their venue latencies.
- Walk the full trusted book without a price limit.
- Preserve the existing exit-legging and residual-exposure handling when one close leg cannot fill.

### Recovery

- Recovery remains market-FOK and has the highest same-time priority.
- It closes only the actual residual exposure.
- It may realize a loss; risk removal takes precedence over entry profitability.

Shutdown and acceptance still require zero unresolved exposure. A blocked exit is never reported as a successful flat trade.

## Reporting and reconciliation

Markdown, CSV, and JSON output must report these categories separately:

- opportunities and committed entry decisions;
- entry fills;
- `LimitFokRejected` entry intents;
- other FOK, WS-continuity, and FX failures;
- entry recoveries and recovery fees/PnL;
- normal exits and their fees/PnL;
- total paper PnL and unresolved exposure;
- reference mode and latency model.

Paper PnL remains simulated. Actual-account PnL remains unavailable.

Reconciliation must include decision records, intents, fills, fees, recovery, terminal trade state, and account equity. A limit rejection with no fill changes neither cash nor PnL.

## Required tests

### Reference

- zero mode always applies and freezes exactly `0 bps`;
- adaptive observations cannot move the applied zero reference;
- adaptive mode retains the current behavior;
- reports and config hashes distinguish the modes.

### Limit construction

- multi-level buy uses the highest consumed ask as its limit;
- multi-level sell uses the lowest consumed bid as its limit;
- exact-boundary prices fill;
- one price step beyond the limit is excluded;
- insufficient quantity inside the limit yields `LimitFokRejected` and no partial fill.

### Independent execution

- GRVT/Hyperliquid entry actions resolve at 50 ms and Lighter at 300 ms;
- both entry limits fill -> `Open`;
- both reject -> `Rejected` with no PnL;
- one fills and one rejects -> market recovery -> `FlatRecovered`;
- same-time ordering remains `Recovery -> Exit -> Entry -> Evaluation`.

### Exit and recovery

- normal exit ignores entry limits and uses market-FOK depth;
- recovery ignores entry limits and closes only residual exposure;
- exit/recovery failures remain distinct from `LimitFokRejected`;
- unresolved exposure prevents acceptance.

### Decision evidence

- persisted decision books reproduce the recorded VWAP, worst consumed level, and limit;
- decision book/FX versions are strict predecessors of the decision economic time;
- fills identify their own later book/FX versions;
- identical replay is idempotent and conflicting evidence is fatal.

### SNDK regression

Create a deterministic GRVT-Lighter fixture in which the decision book produces a valid zero-reference candidate, but the delayed GRVT ask moves above the submitted buy limit. The GRVT entry must reject rather than fill at the worse ask. If the independently delayed Lighter leg fills, the system must recover it at market and reconcile to flat without fabricating the original pair trade.

## Verification sequence

1. Run focused reference, pricing, execution, ledger, and report tests.
2. Run `cargo fmt --all`, workspace tests, and workspace Clippy with warnings denied.
3. Build release monitor/replay/report binaries.
4. Run a short public-data paper smoke test and verify decision evidence plus limit rejection reporting.
5. Only after a clean smoke test, run the requested bounded 60-minute public-data paper test.

No run is `PASS` without required artifacts, full configured readiness, clean planned shutdown, ledger/report reconciliation, and zero unresolved exposure.

## Out of scope

- real order placement, credentials, signing, or account PnL;
- atomic cross-venue entry simulation;
- pair-spread revalidation at execution time;
- entry tolerance beyond the exact decision worst level;
- limit prices for normal exit or recovery;
- an arbitrary maximum internal-spread gate;
- replacing the authoritative event-time coordinator.
