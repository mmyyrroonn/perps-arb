# V8 Integrity Remediation Design

**Date:** 2026-07-17  
**Branch:** `feat/v7-e2e-remediation`  
**Scope:** Repair the remaining V8 runtime-integrity and acceptance defects, then run a fresh real-public-data 60-minute functional acceptance.

## 1. Goal and completion boundary

The remediation is complete only when the monitor can prove all of the following on the same current commit and release binaries:

- all three mandatory core venues (`hyperliquid_xyz`, `lighter_standard`, `grvt`) and all six core tickers are present on both Primary and Shadow paths;
- continuous-ready is the conjunction of every required venue/instrument/role feed, not a process-wide last-event latch;
- real venue symbols are normalized to canonical tickers before semantic ingress, so live and replay both build real Stage 30-70 scopes;
- configured freshness thresholds produce durable stale/fresh trust transitions and stale data cannot produce eligible opportunities;
- transport audit rollups, clock status, latency samples, shadow results, queue health, and readiness intervals are persisted and reportable;
- the functional acceptance script asserts the complete expected matrix and every V8 Section 8 hard gate it claims to cover;
- `fmt`, Clippy, all workspace tests, the no-live scan, release build, a fresh 60-minute functional run, replay, report, and post-run assertions all succeed.

A short smoke run, fixtures, an empty opportunity report, an old report directory, or a run that was only briefly ready is not a completion substitute. The 24-hour soak remains outside this remediation run and is not claimed.

## 2. Chosen approach

Use a targeted architecture repair rather than another global-latch patch or a full pipeline rewrite.

The implementation will retain the existing adapters, raw envelope, single ingress, derived engine, replay, reporting, and simulation model. It will replace the two broken boundaries:

1. native venue identifiers will be normalized to canonical tickers before semantic persistence;
2. transport trust will retain the identity of every required feed instead of collapsing all events into one `FeedTrust` value.

This keeps the change reviewable while repairing the cause of the false-ready and empty-scope behavior.

## 3. Canonical instrument identity

### 3.1 Runtime alias map

During discovery and subscription planning, construct one immutable mapping:

```text
(venue_code, native_symbol) -> canonical_ticker
```

The mapping must contain exactly the successfully resolved core venue/ticker listings. The expected core matrix remains fixed at three venues by six tickers; an unresolved required entry stays missing and therefore makes readiness and acceptance fail closed.

### 3.2 Semantic boundary

Before a Primary or Shadow book, transport trust decision, or shadow outcome crosses semantic ingress, replace its instrument identity with the canonical ticker. Native selectors remain available in transport-detail fields and adapter logs for diagnostics.

`DerivedWorker` keys books by `(venue_code, canonical_ticker)`. Replay consumes the already-normalized raw stream, so it does not rediscover or guess symbols. Tests must use real-shaped aliases such as `xyz:NVDA`, `NVDA_USDT_Perp`, and a Lighter market identifier and prove that they converge on canonical `NVDA` scopes.

## 4. Per-feed trust and readiness

### 4.1 State model

Replace the single global trust latch with a registry containing:

```text
RequiredFeedKey = (venue_code, canonical_ticker, role)
ConnectionKey   = (venue_code, role)
InstrumentKey   = (venue_code, canonical_ticker)
```

The registry owns:

- required feed keys for all `3 x 6 x 2` core feeds;
- connection state per venue/role;
- subscription ACK, first accepted snapshot, continuity, freshness, generation, and last receive monotonic time per required feed;
- Primary/Shadow comparison state per instrument;
- global audit health and clock quality.

### 4.2 Event semantics

- Connection loss invalidates every feed on that venue/role.
- Reconnect requires fresh ACK and snapshot evidence for the new generation.
- A Shadow disconnect invalidates shadow readiness; it is never ignored because another instrument matched.
- `Matched` repairs only the same venue/instrument comparison.
- `HashConflict`, `PrimaryOnly`, `ShadowOnly`, and `NotComparable` invalidate only the affected venue/instrument and remain invalid until that same identity produces acceptable evidence.
- A book frame cannot become `FirstSnapshotAccepted` merely because bytes arrived; the adapter must identify an accepted parsed snapshot or documented full-snapshot frame.
- Audit degradation immediately invalidates aggregate readiness and opportunity eligibility.

### 4.3 Aggregate readiness

`strict_usable_all()` is true only when:

- construction/discovery resolved every required core listing;
- both multiplexed connections for every core venue are connected;
- every required feed has ACK, accepted snapshot, healthy continuity, and current freshness;
- every required instrument has healthy Primary/Shadow comparison evidence;
- audit health is `Healthy` and clock quality is not `Invalid`.

The main continuous-ready timer consumes only `strict_usable_all()`. An unready interval longer than the configured reset threshold clears the deadline and restarts the full requested duration after recovery.

Opportunity eligibility uses the trust state of its two exact legs, not the aggregate flag.

## 5. Freshness and clock behavior

A timer-driven freshness supervisor evaluates each required feed using the venue thresholds from `config/transport_audit.toml`:

- Lighter: 500 ms;
- GRVT: 500 ms;
- Hyperliquid: 1500 ms.

Crossing a threshold emits one edge-triggered `FeedBecameStale` decision through the same fsync-before-publish ingress before state mutation. The next accepted current-generation book emits `FeedBecameFresh` durably. Source timestamps more than 10 ms in the future set clock quality to `Invalid`; unavailable absolute clock certainty remains `UnknownUncertainty`, which permits internal monotonic latency but never claims known one-way source latency.

## 6. Audit rollups and latency evidence

The single transport-audit writer will also own deterministic window accumulation and persistence. At each closed window it writes rollups for every required venue/instrument/role identity, including:

- data/control frame counts, gaps, duplicates, reconnects, rebuilds, and queue-blocked counts;
- ready/unready duration derived from durable trust transitions;
- Primary/Shadow matched, conflict, and only-side outcomes;
- socket-receive to parse, ingress publish, actor application, and derived commit latency samples;
- inter-arrival and application-ping RTT samples;
- clock-quality samples and whether one-way source latency is known or unknown.

No empty-table result is interpreted as zero. Missing rollups, missing latency stages, or missing clock status fails acceptance.

## 7. Derived scopes and reporting

For every real book root, the worker looks up the canonical ticker for each enabled core pair and builds both directions across all configured target buckets. Stage 30 must record either a filled VWAP result or an explicit insufficient-depth classification for every expected active scope. Stage 40-70 continue to use the existing cost, lifecycle, risk, and simulation semantics.

Reports must not manufacture opportunity rows. A zero-profitable-opportunity result is valid only after complete Stage 30 classification and all integrity gates pass. Empty Stage 30 coverage is `Monitor Unhealthy`, never a successful no-opportunity result.

The report must keep executable net edge, simulated realized PnL, and `UnavailablePublicDataOnly` actual-PnL status separate. Live and replay semantic hashes, lifecycle rows, and ledger rows must match.

## 8. Acceptance hardening

`scripts/acceptance_v8.ps1` must construct the expected matrix explicitly rather than iterating only rows present in SQLite. A 60-minute PASS requires:

- current commit, config hashes, run ID, and release binary hashes match across monitor, replay, report, and evidence;
- monitor stop reason is the completed 60-minute continuous-ready duration;
- all `3 x 6 x 2` feed identities meet functional frame minima;
- every core venue contributes at least 100 real online book-triggered derived roots;
- every expected pair/ticker/direction/bucket has Stage 30 classification, including insufficient depth when applicable;
- audit/raw drops are zero and all gaps are durably fail-closed before the next evaluation;
- opportunities produced while either exact leg is untrusted are zero;
- Primary/Shadow coverage and Hyperliquid overlap meet the specified limits;
- internal monotonic latency samples are present and p99 is within 50 ms;
- live/replay semantic hashes, lifecycle rows, and ledger rows match exactly;
- the ledger sum equals the report aggregate and every actual-PnL status is `UnavailablePublicDataOnly`.

`scripts/soak_v8.ps1` will receive the same exact-matrix and trust-timeline logic so it is ready for a future 24-hour run, but no 24-hour PASS is claimed in this task.

## 9. Test and review strategy

Implementation uses test-driven development. Each task starts with a regression test that fails for the reviewed defect:

1. real native symbols fail to produce scopes before canonicalization;
2. one healthy venue cannot make a missing venue ready;
3. an unrelated match cannot clear another instrument's conflict;
4. freshness expires at the configured threshold and recovers only after durable evidence;
5. audit windows persist non-empty rollups and all required latency stages;
6. acceptance fixtures with a missing ticker/role, empty Stage 30, mismatched replay hash, or ledger mismatch are rejected.

Each implementation task is assigned to a fresh subagent. After its focused tests pass, a different subagent reviews specification compliance and code quality. Critical and important findings are fixed before the next dependent task. A final independent reviewer audits the whole branch against this document before the 60-minute run.

## 10. Execution order

1. Canonical alias boundary and real-symbol scope regression.
2. Per-feed trust registry and aggregate readiness.
3. Freshness and clock supervisor.
4. Audit rollups and complete latency instrumentation.
5. Acceptance matrix, replay/report equality, and profit/integrity assertions.
6. Whole-branch review and offline gates.
7. Release build and fresh real-public-data 60-minute functional acceptance.
8. Replay, report, post-run SQLite assertions, and evidence handoff.

## 11. Safety and repository handling

- Work in place on `feat/v7-e2e-remediation`, as approved by the user.
- Preserve all pre-existing dirty and untracked files; stage and commit only task-owned paths.
- Read-only public data only. Do not add signing, credentials, private streams, authenticated endpoints, order submission, or real execution.
- `app-monitor` continues to construct `NullExecution` only.
- Extended remains a non-blocking candidate and cannot satisfy any core-venue gate.
- Do not weaken existing tests or lower thresholds to obtain a PASS.
