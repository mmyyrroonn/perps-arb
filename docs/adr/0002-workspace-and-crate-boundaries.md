# ADR 0002: Workspace and Crate Boundaries

## Status

Accepted (M0 scaffold)

## Context

Logical project name is **perps-arb-lab**. Repository root is `C:\Users\myron\perps-arb` (no nested `perps-arb` / `perps-arb-lab` directory). M0 is monitor-only: build a modular monolith that ingests public books, derives opportunities, simulates, and reports — never executes live orders.

## Decision

### Workspace layout

```text
Cargo.toml                          # workspace root
rust-toolchain.toml                 # pin Rust 1.86+
crates/
  core-domain/
  venue-api/
  reference-fx/
  instrument-registry/
  market-data/
  opportunity-engine/
  simulation/
  risk/
  execution-core/
  storage/
  reporting/
  adapter-hyperliquid/
  adapter-lighter/
  adapter-grvt/
  adapter-extended/
apps/
  app-monitor/   → binary perps-monitor
  app-replay/    → binary perps-replay
  app-report/    → binary perps-report
scripts/
  no_live_scan.ps1
  no_live_scan.sh
```

There is **no** `app-live` crate and **no** `live` Cargo feature.

### Dependency direction (allowed only left → right)

```text
apps → opportunity / simulation / risk / reporting / market-data / storage / adapters
adapters → venue-api + core-domain
market-data / opportunity / simulation / risk → core-domain + venue-api traits
storage → core-domain
execution-core → core-domain + risk
```

Rules:

- `app-monitor` may depend on `execution-core` but must construct only **`NullExecution`**.
- Never depend on signing crates (alloy, ethers, secp256k1 wallet signers, etc.).
- Adapters implement public market-data traits only.
- (2026-07-26) The `test-support` placeholder crate was removed — it never
  gained content or dependents. Reintroduce it only together with real shared
  test fixtures.

### Binary names

| Package | Binary |
|---|---|
| `app-monitor` | `perps-monitor` |
| `app-replay` | `perps-replay` |
| `app-report` | `perps-report` |

### Safety gates

- `scripts/no_live_scan.ps1` / `.sh` reject patterns: `app-live`, `feature = "live"`, `private_key`, `api_secret`, `sign_l1_action`, `wallet.*sign`, `submit_order(`, `withdraw`.
- Execution ports: `NullExecution` | `SimExecution` only.

## Consequences

- Empty crates compile today; domain code lands task-by-task under these boundaries.
- CI and local acceptance run `cargo build/test --workspace` plus no-live scan.
- Future live trading would require an explicit new ADR and is out of M0 scope.
