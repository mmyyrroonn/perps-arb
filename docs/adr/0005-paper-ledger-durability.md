# ADR 0005: Paper Ledger Durability and Idempotency

## Status

Accepted (2026-07; documents the model implemented on `codex/paper-mvp`).

## Context

The paper MVP simulates a fixed 100,000 USD account. Its ledger is the
authority for capital, reserves, fills, funding, and PnL; a crash must never
double-charge, lose a committed trade, or leave amounts that do not
reconcile.

## Decision

1. **Single-writer SQLite, maximum durability.** `paper.sqlite` opens with
   `journal_mode=WAL`, `synchronous=FULL`, `foreign_keys=ON`. The ledger is
   single-threaded by construction (`RefCell<Connection>`).
2. **Idempotent, id-keyed commits.** Every mutation carries a caller id
   (run, trade, intent, fill, cash event, snapshot). Replaying an identical
   payload returns `AlreadyCommitted`; replaying the same id with a
   different payload marks the ledger **fatal** and fails closed.
3. **All-or-nothing multi-row commits.** Entry commits (trade + two intents
   + mutexes + reserves) and per-tick reference-snapshot batches run inside
   one `IMMEDIATE` transaction; a conflict rolls back the whole batch.
4. **Cash equation enforcement.** Terminal PnL must reconcile exactly to
   recorded fill cash flows, fees, and funding events; mismatches are
   rejected as validation errors. Property tests pin this.
5. **Crash marking.** On startup, unfinished runs are marked
   `InterruptedAtCrash` before a new run row is created.
6. **Write batching over write skipping.** Durability stays `FULL`;
   throughput problems are solved by batching commits per tick (one fsync),
   never by lowering the sync level.

## Consequences

- Every acknowledged state change is durable at `FULL` semantics; loop
  latency cost is monitored (`paper loop-lag` summaries) as the input for
  any future move of ledger writes to a dedicated thread.
- Reports can be rebuilt from `paper.sqlite` alone; the reconciliation
  fields (`account_cash_equation_ok`, unresolved counts) make silent drift
  visible.

## Code

`crates/paper-mvp/src/ledger/` (core / trading / telemetry / queries /
support), property tests in `crates/paper-mvp/tests/properties.rs`.
