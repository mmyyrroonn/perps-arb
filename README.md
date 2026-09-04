# perps-arb

Rust **US equities crypto-perps** cross-venue spread **monitor** (M0): public L2 books only, deterministic replay, taker–taker simulation, and Asia/Shanghai daily reports.

This is **not** a trading bot. Live orders, private streams, API secrets, and signing are out of scope for M0.

## Entry points

| Path | Role |
|---|---|
| [`PROMPT.md`](PROMPT.md) | **Only** development entry (priority over older prompts) |
| [`docs/runbook.md`](docs/runbook.md) | Operator runbook (build / fixture / public monitor / replay / report) |
| [`docs/SPEC.md`](docs/SPEC.md) | As-built system snapshot (start here for the current design) |
| [`docs/adr/`](docs/adr/) | Architecture decisions (endpoints, crate boundaries, raw-log framing) |
| `docs/specs/`, `docs/prompts/` | Specs and historical prompts (v6 highest among prompts) |
| `fixtures/2026-07-13/` | Formula-regression CSV/JSON baselines |
| `fixtures/synthetic/m0_smoke/` | End-to-end synthetic smoke run directory |

## Workspace layout

```text
apps/
  app-monitor/   → perps-monitor
  app-replay/    → perps-replay
  app-report/    → perps-report
crates/          domain, market-data, adapters, storage, reporting, …
config/          instruments, pairs, fees, venues, calendars
scripts/         no_live_scan + M0 acceptance
```

There is **no** `app-live` package and **no** `live` Cargo feature.

## Build

Requires Rust **1.97+** (see `rust-toolchain.toml`).

```powershell
cargo build --workspace
# or release:
cargo build --workspace --release
```

Binaries land under `target/debug/` (or `target/release/`):

- `perps-monitor.exe`
- `perps-replay.exe`
- `perps-report.exe`

## Test

```powershell
cargo test --workspace
powershell -File scripts/no_live_scan.ps1
```

Full M0 acceptance gate (fmt, clippy, tests, no-live, fixture replay/report):

```powershell
powershell -File scripts/acceptance_m0.ps1
```

## Run monitor (public only)

Load `config/`, open run storage under `--data`, bind **`NullExecution` only**.

```powershell
# Config + storage open, then exit
cargo run -p app-monitor -- --config config --data data/run-dry --dry-run

# One synthetic multi-venue pipeline root (offline smoke)
cargo run -p app-monitor -- --config config --data data/run-fixture --fixture

# Public skeleton event loop (25 ms timer; Ctrl-C stop). No private APIs.
cargo run -p app-monitor -- --config config --data data/run-public
```

Notes:

- Runtime outputs go under `data/` (gitignored). Prefer `data/run-<id>/`.
- `--dry-run` and `--fixture` are mutually exclusive.
- Live public path does **not** submit orders; execution port is always `NullExecution`.

## Replay

Rebuild derived pipeline from a run directory and print the canonical **semantic hash** (excludes `run_id`, event ids, and process wall times):

```powershell
cargo run -p app-replay -- --data fixtures/synthetic/m0_smoke
cargo run -p app-replay -- --data fixtures/synthetic/m0_smoke --expect-hash 88649ba86f9b4b1782f91e735067e4840416087dad642e645b06fafb409b0803
```

Mismatch with `--expect-hash` exits non-zero.

## Report

Asia/Shanghai daily Markdown / CSV / JSON (session TZ remains America/New_York in config):

```powershell
cargo run -p app-report -- --data fixtures/synthetic/m0_smoke --date 2026-07-13 --output reports
```

Artifacts: `reports/YYYY-MM-DD/summary.md`, `opportunities.csv`, `venue_health.csv`, `simulation.json`, etc. (`reports/` is gitignored).

## Safety boundaries

| Allowed (M0) | Forbidden (M0) |
|---|---|
| Public REST/WS market data | Private / auth streams, API secrets |
| `NullExecution`, `SimExecution` | Live order submit, withdraw, wallet sign |
| Fixture + public monitor | `app-live`, `feature = "live"` |
| Kraken Spot WS v2 FX BBO (public, no auth) | Hard-coding USDT/USDC = 1 as permanent mark |

## Paper simulation MVP

The compact paper path is public-data only and uses a fresh fixed 100,000 USD account per run.
It does not write raw frames, Stage 10-70 derived rows, or replay rows, and it has no auth,
signing, private stream, or order-submission capability.

Validate configuration and capability boundaries without opening storage or network sessions:

```powershell
cargo run -p app-monitor -- --dry-run --config config
```

Start an operator-managed public paper run (Ctrl-C for graceful shutdown):

```powershell
cargo run --release -p app-monitor -- `
  --config config `
  --data data/paper-$(Get-Date -Format yyyyMMdd-HHmmss) `
  --planned-stop
```

The output directory contains `paper.sqlite` plus reconciled `paper-run.md`,
`paper-run.csv`, and `paper-run.json` reports. Unavailable liquidation values remain
`Unavailable`/`null`/blank; they are never filled with zero.
The compact paper path is the default; use `--legacy-monitor` only to explicitly run the
old raw/derived monitor.

Run the reproducible offline gate before any public-data smoke:

```powershell
powershell -ExecutionPolicy Bypass -File scripts/acceptance_paper_mvp.ps1 -OfflineOnly
```

When public network access is available, run the real-data gate. It never substitutes fixtures:

```powershell
powershell -ExecutionPolicy Bypass -File scripts/acceptance_paper_mvp.ps1 -SmokeMinutes 10
```

Gates:

- `scripts/no_live_scan.ps1` / `.sh` — rejects private-key / submit / withdraw patterns under `crates/`, `apps/`, `config/`.
- ADRs: [0001 public endpoints & FX](docs/adr/0001-public-endpoints-and-fx.md) (amended: Kraken WS v2 live FX), [0002 crate boundaries](docs/adr/0002-workspace-and-crate-boundaries.md), [0003 raw log framing (PRA1)](docs/adr/0003-raw-log-framing.md), [0004 WS trusted continuity](docs/adr/0004-ws-trusted-continuity.md), [0005 paper ledger durability](docs/adr/0005-paper-ledger-durability.md), [0006 raw-log group commit](docs/adr/0006-raw-log-group-commit.md).

Any real trading capability requires a **new ADR + explicit user authorization**.

## Synthetic smoke fixture

`fixtures/synthetic/m0_smoke/` is a committed run directory produced by:

```powershell
cargo run -p app-monitor -- --config config --data fixtures/synthetic/m0_smoke --fixture
```

See `fixtures/synthetic/m0_smoke/README.md` for layout and expected semantic hash.

## Spec priority

Conflict resolution (highest first): [`PROMPT.md`](PROMPT.md) → v6 prompt → v6 spec → v5 → v4 → v3 → executable spec → design handoff → research → `fixtures/2026-07-13/*`.
