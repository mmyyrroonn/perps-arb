# M0 Runbook — perps-arb

Operator guide for building, smoke-testing, running the **public-only** monitor, replaying, and reporting.

**Audience:** developers on Windows (PowerShell) or any host with Rust 1.86+.  
**Scope:** M0 monitor / simulation only. No live trading.

---

## Prerequisites

1. Rust toolchain matching `rust-toolchain.toml` (1.86+).
2. Repo root is `perps-arb` (this directory). Do not nest another project root.
3. Read [`PROMPT.md`](../PROMPT.md) before changing product behavior.
4. Optional: network access only if exercising live **public** endpoints (not required for fixture smoke).

---

## Build

```powershell
cd <repo-root>
cargo build --workspace
```

Release:

```powershell
cargo build --workspace --release
```

Packages → binaries:

| Package | Binary |
|---|---|
| `app-monitor` | `perps-monitor` |
| `app-replay` | `perps-replay` |
| `app-report` | `perps-report` |

---

## Test and acceptance

### Unit / integration

```powershell
cargo test --workspace
```

### No-live scan

Rejects forbidden patterns (`private_key`, `submit_order(`, `app-live`, etc.) under `crates/`, `apps/`, `config/`:

```powershell
powershell -File scripts/no_live_scan.ps1
# or: bash scripts/no_live_scan.sh
```

### Full M0 acceptance script

```powershell
powershell -File scripts/acceptance_m0.ps1
```

Runs: `cargo fmt --check`, clippy (`-D warnings`), workspace tests, no-live scan, fixture replay with expected semantic hash, and fixture report for `2026-07-13`.

---

## Monitor modes

Common flags:

| Flag | Meaning |
|---|---|
| `--config <dir>` | Config root (default `config`) |
| `--data <dir>` | Run directory: raw log, `derived.db`, manifests |
| `--dry-run` | Load config + open storage; exit (no pipeline loop) |
| `--fixture` | Append one synthetic raw frame; run 10–70 pipeline once; exit |
| `--planned-stop` | Record planned stop in run manifest on graceful shutdown |

`--dry-run` and `--fixture` are mutually exclusive.

### Dry-run

```powershell
cargo run -p app-monitor -- --config config --data data/run-dry --dry-run
```

### Offline fixture (recommended smoke)

```powershell
cargo run -p app-monitor -- --config config --data data/run-fixture --fixture
```

Prints `semantic_hash=…`. Writes under `--data`:

- `raw/segment_000000.raw` — PRA1 framed append log ([ADR 0003](adr/0003-raw-log-framing.md))
- `derived.db` — SQLite derived / outbox state
- `run_manifest.json`
- `structural_config_hash.hex`
- `evaluation_config_hash.hex`
- `semantic_hash.hex`

Committed smoke directory: [`fixtures/synthetic/m0_smoke/`](../fixtures/synthetic/m0_smoke/).

### Public event loop (skeleton)

```powershell
cargo run -p app-monitor -- --config config --data data/run-public
```

Starts a 25 ms coverage timer and heartbeats. **Ctrl-C** for graceful stop.  
Execution port is always **`NullExecution`**. Do not expect private endpoints or order routing.

---

## Replay

Replay scans **every** valid PRA1 raw record (generic + activation envelopes), rebuilds stages 10–70 with the same reducers as the monitor, writes an independent `derived.replay.db` (does not mutate the original `derived.db`), and emits the **canonical semantic hash**.

Empty raw logs fail closed — they must **not** invent a synthetic opportunity success path.

```powershell
cargo run -p app-replay -- --data fixtures/synthetic/m0_smoke
```

Pin expected hash (CI / acceptance):

```powershell
cargo run -p app-replay -- --data fixtures/synthetic/m0_smoke `
  --expect-hash 88649ba86f9b4b1782f91e735067e4840416087dad642e645b06fafb409b0803
```

Semantic hash **excludes** `run_id`, event ids, and process wall-clock / monotonic times; it folds `domain_order` + stable payload hashes for all roots. Wire/source mutations are detected; clock-only differences are not.

If `structural_config_hash.hex` / `run_manifest.json` are missing, replay falls back to a zero config hash (pure synthetic path).

---

## Report

Daily report date is a **Shanghai calendar date**. Report TZ must be `Asia/Shanghai` (session calendar remains NYSE / America/New_York).

```powershell
cargo run -p app-report -- `
  --data fixtures/synthetic/m0_smoke `
  --date 2026-07-13 `
  --config-root . `
  --output reports
```

Outputs under `reports/YYYY-MM-DD/` (gitignored):

- `summary.md` — Chinese daily summary
- `opportunities.csv`
- `venue_health.csv`
- `simulation.json`
- `run_manifest.json`
- `cross_boundary_chains.json`

M0 fixture smoke often concludes **Data Insufficient** until full opportunity projection is populated from live public books.

---

## Config layout


## Compact paper MVP operations

### Scope and hard boundaries

- Venues: Hyperliquid xyz, Lighter Standard, GRVT.
- Tickers: NVDA, TSLA, MSFT, MU, SNDK, CRCL.
- Coverage denominator: 18 venue/ticker feeds, 18 canonical pair/ticker scopes, two FX pairs.
- Account: 100,000 USD, split 33,333.34 / 33,333.33 / 33,333.33 by venue.
- Execution: `PaperExecutionPort` only. No auth, signing, private stream, or real orders.
- Storage: compact `paper.sqlite`; no raw, derived, or replay persistence.
- Reports use Asia/Shanghai boundary snapshots and never backfill unavailable values.

### Dry-run

```powershell
cargo run -p app-monitor -- --dry-run --config config
```

The output must name `PaperExecutionPort`, show `core_feeds=18`, `scopes=18`,
`fx_pairs=2`, all three legacy write counters at zero, and
`auth=none; signing=none; order_submission=none`.

### Clock calibration

Live paper runs do not alter Windows system time. Before opening any public market-data source, the
monitor queries the three configured NTP servers in `[clock]`, requires a 2-of-3 consensus, and
uses that process-local offset only for source-age and source-skew gates. It refreshes every 60
seconds, keeps the startup anchor immutable, and fails closed if calibration expires or a later
consensus differs from the anchor by more than 100 ms.

`acceptance_state.json` must include `clock_healthy=true`, at least two consensus sources, and
non-null offset/uncertainty with zero refresh failures and discontinuities. `paper.sqlite` retains
bootstrap and refresh evidence in `clock_calibrations`; a host-clock repair is neither required nor
performed by this program.

### One-day paper run

```powershell
$run = "data/paper-$(Get-Date -Format yyyyMMdd-HHmmss)"
cargo run --release -p app-monitor -- `
  --config config `
  --data $run `
  --duration 24h `
  --planned-stop
```

A normal planned stop closes new entries, gives open exit/recovery actions 60 seconds,
then preserves any unresolved exposure as `OpenAtRunEnd`; it never fabricates a close.

### Acceptance

Offline gates (UTF-8, fmt, clippy, workspace tests, release build, no-live scan,
dry-run, SHA-256 provenance):

```powershell
powershell -ExecutionPolicy Bypass -File scripts/acceptance_paper_mvp.ps1 -OfflineOnly
```

Real public-data smoke and qualified-ready accumulation:

```powershell
powershell -ExecutionPolicy Bypass -File scripts/acceptance_paper_mvp.ps1 `
  -SmokeMinutes 10 `
  -QualifiedMinutes 60
```

Success requires 3,600,000 ms of accumulated qualified readiness, not merely one wall-clock
hour. The enclosing interval requires per-feed/per-scope coverage >=95%, FX coverage >=99%,
no outage longer than 60 seconds, `no_synthetic_facts=true`, and `no_real_execution=true`. If a venue or FX path
is unavailable, the script writes a machine-readable failure bundle and exits non-zero; fixture
substitution is forbidden.

Acceptance artifacts contain:

- `offline-gates.json` and, on full success, `acceptance.json`;
- `native-gates.json` plus one UTF-8, no-BOM combined stdout/stderr log per native gate under `gates/`;
- all three release binary/config SHA-256 values plus git commit/tree in `provenance.json`;
- compact DB/report paths;
- explicit no-synthetic/no-real-execution assertions;
- real venue/FX coverage evidence or a precise failure state;
- calibrated-clock health, consensus offset/uncertainty, refresh state, and `clock_calibrations` audit rows.

`native-gates.json` is the durable offline-gate journal. It is refreshed when a gate is
`RUNNING` and again when that gate reaches `PASS` or `FAIL`; each record includes a stable
sequence-derived id, command and arguments, working directory, timestamps/duration, exit code
or invocation error, and its relative log path. Cargo output that contains `test result:` keeps
each matched summary and totals only those matched values; a command with no matching summary
does not claim zero tests. A native failure writes its log and terminal journal state before
`failure.json` is written and the script exits non-zero. `failure.json` retains its original
gate/exit/evidence fields and adds `message`, `error_kind`, and `native_gates_path`.

Native gates accept exit code `0` by default. The synthetic-input `rg` scan is the deliberate
exception: its only success code is `1` (no match); exit `0` is persisted as a failed gate and
its log is copied to `synthetic_scan_hits.txt`, while every other `rg` exit also fails.

`offline-gates.json` includes `native_gates_path` and `native_gates_count`, so an OfflineOnly
PASS can be traced back to every invoked native command. The OfflineOnly sequence itself runs
`scripts/test_acceptance_paper_mvp.ps1` as a native gate, keeping the evidence writer's
regression coverage inside the acceptance boundary.
| Path | Purpose |
|---|---|
| `config/instruments.toml` | Canonical instruments / venue mappings |
| `config/pairs.toml` | Cross-venue pairs |
| `config/fees.toml` | Fee baselines (fixture regression; re-discover live) |
| `config/venues/*.toml` | Public endpoint pins |
| `config/reference_fx.toml` | FX source config |
| `config/reporting.toml` | Report timezone / paths |
| `config/simulation.toml` | Simulation knobs |
| `config/calendars/nyse_<year>.json` | NYSE session calendar (paper path resolves by run-start year) |

---

## Safety checklist (before any long-running public monitor)

1. `powershell -File scripts/no_live_scan.ps1` → OK  
2. Confirm no `.env` secrets required (M0 public path needs none)  
3. Confirm execution port log line: `NullExecution`  
4. Data dir is local and disposable (`data/` gitignored)  
5. Do **not** add signing crates, private WS, or submit paths without a new ADR and user authorization  

Forbidden (M0): account keys, wallet signing, private order books, live order submission, withdraw.

---

## Troubleshooting

| Symptom | Check |
|---|---|
| Config load error | `--config` points at repo `config/`; TOML present |
| `semantic hash mismatch` | Config versions changed; re-run fixture and update expected hash + this runbook |
| Replay empty raw | Ensure monitor `--fixture` completed; `raw/segment_000000.raw` exists |
| Report TZ error | Use `--tz Asia/Shanghai` and matching `reporting.toml` |
| Clippy / fmt fail in acceptance | Run `cargo fmt` and fix clippy locally before commit |
| PowerShell treats cargo stderr as error | Prefer `cmd /c` or `$ErrorActionPreference='Continue'` around cargo; acceptance script sets Stop only for real failures |

---

## Related docs

- [README](../README.md)
- [PROMPT.md](../PROMPT.md)
- [ADR 0001 — Public endpoints and FX](adr/0001-public-endpoints-and-fx.md)
- [ADR 0002 — Workspace and crate boundaries](adr/0002-workspace-and-crate-boundaries.md)
- [ADR 0003 — Raw log framing (PRA1)](adr/0003-raw-log-framing.md)
