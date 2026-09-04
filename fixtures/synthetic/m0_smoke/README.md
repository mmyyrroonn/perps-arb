# Synthetic M0 smoke run

Offline multi-venue fixture run directory for end-to-end **monitor → replay → report**.

## Produce / refresh

From repo root (uses live `config/` structural + evaluation hashes):

```powershell
cargo run -p app-monitor -- --config config --data fixtures/synthetic/m0_smoke --fixture
```

This appends one PRA1 raw frame via ingress (durable generic envelope schema 2,
wire payload `fixture_root_v1`), runs the fixed 10–70 derived pipeline once under
`NullExecution`, and writes hashes.

`perps-replay` re-scans **every** valid raw record (not first-only), rebuilds into
independent `derived.replay.db`, and must match this semantic hash.

## Expected hashes (Phase 8 structural/evaluation config expansion)

```text
structural_config_hash=a0e01b239ab0215a1e5c997394c24c12caa62ed83c9e8ff35624546dfa337987
evaluation_config_hash=d6fa59d0d0d3e9701a8a634fa17303dafce58b79d057bbea0ad45f177b8be2a9
semantic_hash=88649ba86f9b4b1782f91e735067e4840416087dad642e645b06fafb409b0803
```

If `config/` structural inputs change (instruments, pairs, fees, venues, FX, sim policy),
re-run the monitor command above and update:

- `structural_config_hash.hex` / `evaluation_config_hash.hex` / `semantic_hash.hex`
- `scripts/acceptance_m0.ps1` (`$ExpectHash`)
- README / runbook expect-hash examples

## Layout

| Path | Role |
|---|---|
| `raw/segment_000000.raw` | PRA1 framed raw log ([ADR 0003](../../../docs/adr/0003-raw-log-framing.md)) |
| `derived.db` | SQLite derived / outbox state (monitor) |
| `derived.replay.db` | Optional independent rebuild (replay; not required in git) |
| `run_manifest.json` | Monitor run metadata |
| `structural_config_hash.hex` | Full structural config snapshot hash (v2) |
| `evaluation_config_hash.hex` | Evaluation-only policy hash |
| `semantic_hash.hex` | Canonical domain_order hash |

## Verify

```powershell
cargo run -p app-replay -- --data fixtures/synthetic/m0_smoke --expect-hash 88649ba86f9b4b1782f91e735067e4840416087dad642e645b06fafb409b0803
cargo run -p app-report -- --data fixtures/synthetic/m0_smoke --date 2026-07-13 --output reports
```

Venues represented in synthetic root facts: `hyperliquid_xyz`, `lighter_standard`, `grvt`, `extended_direct` (NVDA books + sample HL↔Lighter scopes).

Empty raw logs fail closed (`refusing synthetic opportunity root`) — V7 policy.
