# Paper Stablecoin Parity, Lossless Ingress, and GRVT Anomaly Evidence Design

## Status and scope

This specification is approved for design implementation on the public-data paper path. It extends the existing zero-reference, strict entry Limit-FOK design without changing its entry, exit, recovery, latency, or same-time priority semantics.

The change has three coupled goals:

1. make paper valuation treat USDC and USDT as exactly one USD;
2. remove the shared 512-slot transport queue failure mode before another formal run;
3. retain enough bounded GRVT wire evidence to reproduce abnormal book transitions without writing every raw frame permanently.

The implementation remains public-data-only and may use only `PaperExecutionPort`. It must not load credentials, sign messages, query private account state, or submit real orders. Actual-account PnL remains unavailable.

## Confirmed evidence from run `paper-1785263908569`

The failed vara2 run processed 2,213,673 adapter events across 54 one-minute windows, averaging 40,994 events per minute and peaking at 46,099. The shared `PaperAdapterEvent` queue had capacity 512, which represented approximately 0.75 seconds of average traffic.

Adapter-event processing itself remained fast: observed average service time ranged from 4 to 25 microseconds and the reported p99 stayed below 1 millisecond. The 100 millisecond paper tick did not remain bounded. Six ticks exceeded 250 milliseconds and the maximum observed tick duration was 542.579 milliseconds. During these stalls, book, rebuild, fatal, and transport observations continued to share the same queue. The synchronous transport callback used `try_send`; the first transient full result set `paper transport event queue full` and caused a fail-closed shutdown.

The worst SNDK loss did not lack a Hyperliquid book. The durable decision record contained a healthy 20-level Hyperliquid SNDK book and sufficient ask quantity to buy 9.138 at 1092.2. The Hyperliquid leg was later classified `FxUnavailable`, while the GRVT leg filled and recovered against adjacent GRVT book versions 12137 and 12138. This design therefore separates book availability from stablecoin accounting and adds raw GRVT transition evidence.

## Stablecoin USD accounting

### Configuration

Add an explicit mode to `PaperMvpConfig`:

```toml
stablecoin_usd_mode = "parity" # parity | public_fx
```

The next smoke and formal run use `parity`. `public_fx` preserves the existing behavior for later comparison. The mode participates in canonical config serialization, the config hash, the model label, the run row, acceptance JSON, and Markdown/CSV/JSON reports.

### Parity semantics

In `parity` mode:

- one USDC equals exactly one USD;
- one USDT equals exactly one USD;
- bid, ask, and side-selected conversion rates are all exactly `1`;
- decision pricing, entry execution, exit execution, recovery execution, funding, valuation, fee accounting, risk reservation, and reconciliation use the same parity conversion;
- public Kraken FX may continue as non-blocking diagnostic coverage, but no missing, stale, disconnected, or rebuilding FX feed may block readiness, create `FxUnavailable`, or prevent a fill/valuation;
- the ledger records that the rate came from the configured `parity` model, never from a public market version.

Do not fabricate a public FX version for parity. Replace the flat public-only FX evidence shape with an explicit tagged representation:

```rust
pub enum FxValuationEvidence {
    Public {
        pair: FxPair,
        version: StateVersion,
        source_time: Option<MonotonicNs>,
        source_utc_ns: Option<i128>,
        admission_time: MonotonicNs,
        bid_usd_per_quote: Decimal,
        ask_usd_per_quote: Decimal,
        selected_rate_usd_per_quote: Decimal,
    },
    Parity {
        pair: FxPair,
        selected_rate_usd_per_quote: Decimal,
    },
}
```

Validation requires the parity selected rate to equal exactly `Decimal::ONE`. Durable fill and decision evidence expose `fx_evidence_mode`; public version/time fields are nullable in parity mode. Existing public-FX rows remain readable as `public_fx`.

Acceptance keeps public FX diagnostics in a separate section but sets their gating role to `diagnostic_only` in parity mode. Reports must state both `stablecoin_usd_mode=parity` and `actual_account_pnl=UnavailablePublicDataOnly`.

## Lossless paper ingress

### Root requirement

The fix must not be a capacity-only change. It must remove high-rate transport observations and durable SQLite latency from the single 512-slot contention point while preserving exact ingress ordering and fail-closed data-loss semantics.

### Ingress envelope and ordering

Every public book, rebuild, fatal, and transport observation receives a process-wide monotonically increasing `ingress_sequence` at its production boundary. The envelope also carries the original socket receive monotonic/UTC stamp when available. Consumer backlog must not replace the original admission time with `runtime.elapsed_ns()` at dequeue time.

The economic-time coordinator remains authoritative. After physical queues are drained, envelopes merge by:

1. economic/admission time;
2. existing same-time priority `Recovery -> Exit -> Entry -> Evaluation` for execution actions;
3. `ingress_sequence` as the final stable tie-breaker.

No queue split may change replay/live ordering.

### Physical queues

Use two bounded lanes:

- `CriticalIngress`: book, rebuild, and fatal events; capacity 4096; producers use asynchronous backpressure and never silently drop an event.
- `TransportIngress`: transport observations; capacity 65,536; a dedicated drainer moves ordered batches of at most 1,024 observations into the coordinator.

The transport lane has approximately ninety seconds of headroom at the prior average event rate. Its memory budget is capped at 64 MiB. If either an item limit or byte limit would be exceeded, that is a real evidence-loss condition: record the exact lane, depth, high-water mark, oldest age, producer rate, and consumer rate, then fail closed.

The coordinator must expose per-lane:

- current item and byte depth;
- item and byte high-water marks;
- enqueued, drained, and rejected totals;
- one-second and one-minute producer/drain rates;
- oldest queued event age;
- counts by event kind and venue;
- batch size and drain duration.

Acceptance requires zero rejected events and zero queue overflow. A high-water warning alone is diagnostic and does not fail the run.

### Durable ledger writer

Keep `journal_mode=WAL`, `synchronous=FULL`, single-writer ownership, idempotent IDs, atomic multi-row transactions, and exact reconciliation. Move the SQLite connection to a dedicated ledger-writer thread that accepts typed command batches and returns an acknowledgement only after the required transaction commits.

The runtime may continue to collect ingress envelopes while a durability acknowledgement is pending, but it may not expose a fill, reserve release, terminal state, or acceptance transition before the corresponding acknowledgement. Economic processing pauses at the affected durability boundary; ingress admission timestamps remain the producer timestamps, so a writer stall cannot falsify simulated venue latency.

Batch reference, health, and diagnostic writes by tick. Do not weaken `synchronous=FULL` and do not skip writes to improve throughput.

Writer telemetry includes queue depth/high-water, command count, rows per transaction, commit latency histogram, oldest command age, and failure reason. Writer failure is ledger-fatal and fail-closed.

## GRVT anomaly evidence recorder

### Capture boundary

Capture the exact GRVT public WebSocket message bytes before JSON parsing. Reuse the received byte allocation through `Arc<[u8]>`; do not serialize the canonical book back into fake raw JSON. Compute BLAKE3 on the captured bytes once.

Each in-memory frame record includes:

- run ID and frame ID;
- Primary or Shadow role, connection ID, and generation;
- native instrument and canonical ticker;
- source event time, socket receive UTC/monotonic time, and admission time;
- source cursor/sequence when supplied;
- payload length and BLAKE3 hash;
- snapshot or delta classification;
- parser/apply outcome;
- pre- and post-apply generation, cursor, and book version;
- pre- and post-apply best bid/ask;
- pre- and post-apply standard USD10k sweep VWAP on both sides when available.

### Bounded rolling retention

The recorder is independent of both paper ingress lanes and SQLite. It keeps at most the most recent 60 seconds and at most 64 MiB, evicting oldest non-pinned frames first. It must never synchronously write from the adapter callback.

Normal frames are not permanently written. Persist a compressed anomaly bundle only when one of these triggers fires:

- same-side best bid or ask changes by at least 50 bps in one applied frame;
- USD10k buy or sell sweep VWAP changes by at least 50 bps in one applied frame;
- a frame produces crossed, invalid, gap, rebuild, parser-error, or invariant-failure state;
- an entry, exit, recovery, or valuation uses a GRVT version whose adverse execution movement is at least 20 bps;
- an operator explicitly pins a frame/version for the current public paper run.

Each bundle contains:

- the most recent full snapshot needed to reconstruct the affected book;
- all same-role/same-instrument frames from five seconds before the trigger through five seconds after it;
- a manifest with hashes, version links, trigger reason, completeness, and the decision/intent/fill/trade IDs that used the affected versions;
- the exact decision-time and execution-time canonical books used by paper pricing/execution.

If shutdown occurs before the post-window completes, flush the available suffix and mark `post_window_complete=false`. If the required snapshot or predecessor frames have already been evicted, mark the bundle incomplete and fail formal evidence acceptance.

### Disk retention and cleanup

Anomaly bundles live under the unique run directory in `evidence/grvt/`. The per-run disk cap is 512 MiB. Reaching the cap marks `evidence_incomplete` and prevents PASS; it does not silently overwrite an existing bundle.

Temporary rolling segments are deleted on clean shutdown. Completed anomaly bundles default to a configurable retention of 168 hours. Cleanup may delete only expired files beneath an explicitly resolved `evidence/grvt/` directory for completed runs. It must never delete `paper.sqlite`, acceptance state, paper reports, calendar reports, logs, or another run directory. Every cleanup records the absolute path, byte count, expiry, and result in an evidence-cleanup manifest.

## Decision and execution evidence

Every entry decision continues to retain full immutable decision books. Extend execution evidence so every entry, normal-exit, and recovery attempt records:

- the exact book generation/version/cursor selected at its venue deadline;
- full bids and asks used for the FOK sweep;
- requested quantity, side, limit when applicable, consumed levels, VWAP, worst price, and rejection reason;
- stablecoin evidence mode and selected conversion rate;
- the matching GRVT anomaly frame/bundle IDs when the venue is GRVT and a trigger exists.

This makes `FxUnavailable` impossible in parity mode and makes book absence, continuity failure, Limit-FOK rejection, Market-FOK rejection, and price movement independently visible.

## Error and acceptance semantics

- A queue enqueue rejection, lost ingress sequence, ledger-writer failure, raw-evidence byte-cap overflow, or incomplete required GRVT replay is fail-closed.
- A public FX outage in parity mode is diagnostic only.
- A GRVT anomaly is not automatically a trading failure; it creates evidence and may trigger existing book trust/rebuild rules.
- No abnormal evidence bundle may be classified as reproducible until replay from its saved snapshot and frames produces the recorded post-book version, BBO, sweep result, and payload hashes.
- Formal acceptance still requires complete reports, reconciliation PASS, complete decision/execution evidence, zero pending intents, zero active mutexes, zero nonterminal exposure, zero real execution attempts, and the full qualified-ready duration.

## Required tests

### Stablecoin parity

- parity decision pricing succeeds with no public FX marks and records exact rate one;
- parity entry, exit, recovery, valuation, fees, funding, and reconciliation all use exact rate one;
- stale or disconnected public FX cannot create `FxUnavailable` or block parity readiness;
- public-FX mode retains the existing freshness and failure behavior;
- config hashes, ledgers, and reports distinguish the modes;
- no parity evidence claims a public FX version or timestamp.

### Lossless ingress

- more than 512 transport observations plus simultaneous book events do not overflow;
- a 600 millisecond fake ledger stall does not lose or reorder ingress envelopes;
- merging both physical lanes reproduces exact `(economic_time, priority, ingress_sequence)` order;
- queue byte and item high-water metrics are exact;
- true item/byte-cap exhaustion fails closed with a complete diagnostic;
- producer receive time, not dequeue time, becomes book admission time.

### Ledger writer

- acknowledgements occur only after `FULL` transaction commit;
- an identical retried command is idempotent and a conflicting ID is fatal;
- ingress continues buffering during a writer stall while economic mutation waits for its acknowledgement;
- writer crash/failure prevents acceptance and preserves a reconcilable last acknowledged state.

### GRVT evidence

- normal frames remain only in the bounded ring and expire by time/bytes;
- a 50 bps BBO or sweep jump pins the correct predecessor snapshot and five-second pre/post window;
- a GRVT recovery using adjacent abnormal versions links decision, intent, fill, versions, raw hashes, and canonical books;
- replay of the bundle exactly reproduces pre/post BBO and sweep VWAP;
- incomplete predecessor/post-window states are explicit and prevent formal evidence PASS;
- cleanup removes only expired GRVT evidence under the resolved run directory and preserves every authoritative ledger/report artifact.

### Integrated regression

Reproduce the SNDK shape from the failed run: Hyperliquid has a fillable decision and execution book, public FX is missing/stale, GRVT sells near 1095, and the adjacent GRVT recovery book moves near 1304. In parity mode the Hyperliquid entry must be evaluated by its Limit-FOK book rather than fail as `FxUnavailable`. If an independently scheduled leg still fails for a book reason, the recovery result must link a complete GRVT anomaly bundle that replays to the recorded execution price.

## Verification and rollout sequence

1. Run focused red/green tests for parity, ingress ordering/capacity, ledger acknowledgement, and GRVT evidence replay.
2. Run `cargo fmt --all`, the complete workspace test suite, and workspace Clippy with warnings denied.
3. Build release monitor, replay, and report binaries.
4. Inventory vara2 and preserve all existing run artifacts; stop only a clearly matching orphaned process if one exists.
5. Deploy one exact new commit to a unique remote checkout/run directory.
6. Run a two-minute public-data smoke with parity mode and evidence recording. Require 18/18 feeds/scopes, zero queue rejection, zero `FxUnavailable`, reconciliation PASS, zero exposure, complete artifacts, and bounded queue/writer/evidence high-water metrics.
7. Only after the smoke passes, run a fresh bounded 60-minute public-data paper test.
8. Validate acceptance artifacts, final SQLite state, queue/writer metrics, execution evidence, anomaly replay, fees, and fee-inclusive paper PnL. Never report PASS without full qualified readiness and resolved exposure.

## Out of scope

- real trading, credentials, signing, private endpoints, or actual-account PnL;
- stablecoin depeg modeling while `stablecoin_usd_mode=parity`;
- permanent full-frame capture for Hyperliquid or Lighter;
- permanent full-frame capture for normal GRVT traffic;
- weakening SQLite durability;
- dropping transport observations to improve throughput;
- changing the approved entry Limit-FOK or market-FOK exit/recovery semantics;
- changing the approved 50ms Hyperliquid/GRVT and 300ms Lighter latency model.
