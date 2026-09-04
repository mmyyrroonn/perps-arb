# SPEC — as-built system snapshot (2026-07-26)

This is a **synthesized summary of the system as built** on branch
`codex/paper-mvp`, written so a new reader does not have to walk the
historical prompt/spec chain. It does not replace that chain: for conflict
resolution the authority order in [`PROMPT.md`](../PROMPT.md) still applies
(PROMPT.md → v6 prompt → v6 spec → v5 → v4 → v3 → executable spec → design
handoff → research → fixtures). Historical prompts/specs stay under
`docs/prompts/` and `docs/specs/` as the audit trail.

## What this system is

A Rust workspace that monitors **US-equity crypto perps** across venues
using **public L2 market data only**, runs a taker–taker **paper**
simulation on a fixed 100,000 USD account, and produces deterministic,
replayable artifacts plus Asia/Shanghai daily reports. It is **not** a
trading bot: no auth, no signing, no private streams, no order submission
(`NullExecution` is type-enforced; `scripts/no_live_scan.*` and CI forbid
live patterns).

## Two runtime paths (one binary: `perps-monitor`)

| Path | Default? | Storage | Purpose |
|---|---|---|---|
| **Compact paper MVP** | yes | `paper.sqlite` + reconciled md/csv/json reports | Live public WS books → shadow-confirmed pricing → paper trades/PnL |
| **Legacy monitor** (`--legacy-monitor`) | no | PRA1 raw log + `derived.db` + `transport_audit.db` | Durable raw ingest → Stage 10–70 derived pipeline → semantic-hash replay (`perps-replay`) → daily reports (`perps-report`) |

## Venues, instruments, FX

- Core venues: Hyperliquid (xyz), Lighter (Standard), GRVT. Extended is a
  compiled **candidate** (never started as a core adapter).
- Tickers: NVDA, TSLA, MSFT, MU, SNDK, CRCL. 18 core scopes (pair × ticker).
- Endpoints come from `config/venues/*.toml` at runtime (adapter defaults
  are drift-guarded by test to equal the checked-in config).
- FX: **Kraken Spot WS v2** ticker BBO for USDT/USD, USDC/USD (ADR-0001 as
  amended). Stale/skewed FX ⇒ Unpriced, fail closed. USDT/USDC = 1 is never
  assumed. Coinbase wire support remains for replay/fixture compat only.
- NYSE session calendar: `config/calendars/nyse_<year>.json`, resolved by
  run-start year.

## Core invariants

1. **Fail closed, everywhere.** Unhealthy transport, unparseable frames,
   clock uncertainty, audit backpressure, ledger idempotency conflicts —
   each latches an explicit fatal/unusable state rather than degrading
   silently.
2. **Received-evidence continuity** (ADR-0004): dual Primary+Shadow WS
   sessions per venue, generation fencing, inbound-only liveness,
   shadow-confirmed books; FX has the same model.
3. **Durability before visibility** (ADR-0003/0006): raw events are
   fsync-durable before any subscriber observes them; group commit batches
   fsyncs without changing order or ack semantics.
4. **Determinism / replay**: `perps-replay` rebuilds the derived pipeline
   and must reproduce the canonical semantic hash; sequencer drain order is
   arrival-permutation invariant (property-tested).
5. **Ledger integrity** (ADR-0005): idempotent id-keyed commits, atomic
   multi-row transactions, exact cash-equation reconciliation, fatal on
   conflicting replay.
6. **No live trading** without a new ADR + explicit user authorization.

## Workspace map (20 members)

- `core-domain`, `venue-api` — shared types/traits, hashing, telemetry.
- `adapter-core` — venue-agnostic WS building blocks (backoff, SessionEnd,
  audit emitters, generation epoch); `adapter-{hyperliquid,lighter,grvt,extended}`
  keep venue specifics.
- `market-data` — ingress coordinator (group commit), book actors, shadow
  matcher, transport audit, feed trust.
- `storage` — PRA1 raw log, SQLite derived/audit stores.
- `paper-mvp` — paper domain: books/as-of views, sequencer, execution port,
  ledger (`ledger/`), acceptance, pricing, reporting.
- `opportunity-engine`, `simulation`, `risk`, `reporting`, `reference-fx`,
  `instrument-registry`, `execution-core` — legacy derived pipeline, sim,
  reports, FX, registry, execution boundary.
- Apps: `app-monitor` (`public_path/`, `paper_mvp/` module trees),
  `app-replay`, `app-report`.

## Gates

Local: `cargo fmt` / `clippy -D warnings` (workspace lints:
`unsafe_code = forbid`) / `cargo test --workspace` /
`scripts/no_live_scan.{ps1,sh}` (shared pattern list) /
`scripts/validate_utf8.ps1` (UTF-8 + mojibake) / `cargo deny check`.
CI (`.github/workflows/ci.yml`): required Windows job + supply-chain
(cargo-deny) + observational Linux job. Acceptance:
`scripts/acceptance_m0.ps1`, `scripts/acceptance_paper_mvp.ps1`.
Benchmarks: `cargo bench -p paper-mvp --bench book`,
`-p storage --bench raw_log`, `-p app-monitor --bench freshness`.

## Where to read next

- Operator commands: [`runbook.md`](runbook.md)
- Decisions: [`adr/`](adr/) 0001–0006
- Current backlog + completed optimization tasks:
  [`reviews/2026-07-26-repo-review.md`](reviews/2026-07-26-repo-review.md)
