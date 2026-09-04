# Paper Event-Time Action Coordinator Design

## Status

Approved direction: wire paper execution actions into the existing authoritative event-time sequence. This design fixes the public-data paper runtime only. It does not add authentication, signing, private account access, or real order submission.

## Problem

The sequencer already defines `RecoveryDue`, `ExitDue`, and `EntryDue` events with the required total-order phases, but the live paper runtime bypasses those events. It currently:

1. drains market work through the caller watermark;
2. polls and executes intents that were already due;
3. evaluates opportunity batches and may create new intents whose action times are already at or before the caller watermark;
4. advances `completed_fx_query_floor` without giving those new intents a chance to execute.

On the next pump, `execute_due_action` requests the intent's historical FX state below the committed query floor and returns `ExecutionError::InvalidState`. The runtime correctly fails closed, but the invalid state was created by its own ordering.

The observed vara2 run created two entry legs at economic time `295050439289 ns`, with action times `295100439289 ns`, then stopped as `runtime-fatal` without fills. Shutdown cleanup marked the legs `RunStopping`; this was not a venue FOK rejection.

## Goals

- Preserve event-time simulation: `action_time = decision_time + configured venue latency`.
- Execute each action from the Book/FX state at its action time, independent of when the CPU loop reaches it.
- Use the existing total order `Recovery -> Exit -> Entry -> Evaluation` at equal economic time.
- Advance the FX completed-query floor only after all queries and business mutations at or before that floor have completed.
- Distinguish a valid scheduled action from genuinely late admission.
- Keep genuine ordering, ledger, and historical-state invariant violations fail-closed.
- Persist enough evidence to distinguish FOK rejection, late-admission rejection, shutdown cleanup, and runtime fatality.

## Non-goals

- No real execution port, API key, signer, private WebSocket, or account PnL.
- No change to fee, latency, reference, funding, capacity, or opportunity formulas.
- No synthetic data to make acceptance pass.
- No relaxation of the 60-minute qualified-ready gate, exposure resolution, or reconciliation requirements.
- No replay of a genuinely late opportunity into a historical fill.

## Selected approach

Use an incremental event-time coordinator around the existing `AuthoritativeEventSequencer`.

The coordinator drains one economic-time slice at a time rather than draining all queued work through the outer watermark before strategy evaluation. After each slice it:

1. applies ordered scheduled execution actions from that slice;
2. evaluates the slice's phase-6 opportunity batch;
3. admits any newly created `RecoveryDue`, `ExitDue`, or `EntryDue` items before advancing to the next economic time.

This keeps newly scheduled actions visible to the same `pump_through(target)` call whenever their action time is at or before `target`.

### Rejected alternatives

- A second due-intent polling pass after strategy evaluation fixes only the immediate symptom. It still permits action creation after the sequencer has advanced beyond the action time and does not establish one total order.
- Rejecting every action whose deadline is behind CPU processing time confuses processing delay with event-time lateness and undercounts valid paper executions.
- Removing the FX query-floor check hides time travel and can corrupt deterministic PnL.

## Ordering model

The existing `SequencerItemKey` remains the sole ordering key:

```text
(economic_time, phase, action_priority, stable_origin_key)
```

At an equal `economic_time`, phases remain:

```text
CalendarCutoff
Ingress
Session/Reference/Funding/Checkpoint
Recovery
Exit
Entry
Evaluation
```

The current stable scheduled origin remains:

```text
(ScheduledActionKind, stable_action_id, optional leg_id)
```

Duplicate action admission remains an error. Recovery and exit actions precede new exposure. Evaluation occurs only after all same-time actions, so capital and mutex state observed by the strategy includes those actions.

## Components and interfaces

### Sequencer trace

`SequencerTrace` will expose ordered scheduled action records in addition to `ordered_keys`, strict-before bundles, and evaluation batches. Each record contains only the stable identity needed by the runtime:

```text
ScheduledActionTrace {
    key: SequencerItemKey,
    action_kind: ScheduledActionKind,
    intent_id: String,
    leg_id: Option<String>,
}
```

The trace must not own execution state or call the ledger. The sequencer remains responsible only for ordering and authoritative Book/FX state.

### Incremental service drain

`PaperMvpService` will provide a one-slice drain operation that processes only the next queued economic time when it is at or before a supplied target. It returns `None` when no eligible work remains.

The existing bulk drain remains available for unit-level and non-runtime callers. The live paper runtime uses the incremental operation.

### Execution scheduling outbox

`PaperExecutionPort` will emit a deterministic in-memory scheduling outbox whenever it creates an intent. Each item includes intent id, leg id, kind, deadline, and scope. The runtime drains this outbox after every mutation that can create intents and admits matching sequencer events:

```text
Recovery -> TimerEvent::RecoveryDue
Exit     -> TimerEvent::ExitDue
Entry    -> TimerEvent::EntryDue
```

The ledger transaction remains authoritative for intent creation. If sequencer admission fails, the run fails closed; the outbox is not silently discarded. This paper runtime does not resume a crashed run, so no durable outbox is required.

### Action dispatch

When an action trace is encountered, the runtime calls `execute_due_action` with `now` equal to the action record's `economic_time`, not the outer pump target. Book and FX lookups therefore remain at-or-before the configured action time and cannot use later data.

Polling `due_intent_ids(target)` is removed from the live path. It remains available for focused execution-unit tests if useful.

## Data flow

```text
public ingress at t0
  -> sequencer ingress phase
  -> evaluation batch at t0
  -> opportunity/pricing/arbitration
  -> ledger intent committed
  -> scheduling outbox
  -> EntryDue at t0 + venue_latency
  -> sequencer entry phase at action_time
  -> snapshot-FOK from Book/FX at-or-before action_time
  -> fill or FOK rejection persisted
  -> evaluation at action_time observes resulting account/mutex state
```

If the outer pump target is already later than `action_time`, the incremental loop continues within the same call until the action has been processed. CPU delay never changes the action's economic time.

## Late admission policy

Two cases are distinct:

1. **Valid scheduled action:** it was created while processing economic time `t`, has `action_time > t`, and is admitted before the coordinator advances past `action_time`. It executes normally even if wall-clock processing happens later.
2. **Genuinely late admission:** an event or internally generated action is first offered with `economic_time <= last_processed_time`.

The sequencer must no longer silently retimestamp the second case for the paper live path:

- late external ingress is rejected and counted as `LateIngress`; it cannot create an episode or trade;
- late internally scheduled action is an invariant violation and remains runtime-fatal, because it proves the coordinator advanced past unresolved business work;
- source timestamps that are older than receive/admission time remain data-quality inputs and are not confused with sequencer lateness.

The existing generic clamping behavior may remain only behind an explicitly named compatibility API used by tests or legacy non-live callers. The public paper runtime uses strict admission.

## FX floor and retention invariant

After the incremental loop has exhausted all sequencer work at or before `target`, the runtime verifies:

```text
sequencer.next_economic_time > target (or queue empty)
AND no pending execution intent has deadline <= target
AND no scheduling outbox item has deadline <= target
```

Only then may it call `commit_completed_fx_query_floor(target)`.

The existing historical-query guard is retained. A query below the committed floor still fails closed. This turns the guard back into a detector of genuine invariant failure instead of a normal runtime outcome.

## Persistence and reporting

No fill is synthesized for late ingress. The compact ledger/report path will distinguish:

- `FokRejected`: action executed at its configured action time but depth or eligibility failed;
- `LateIngress`: signal was never eligible for retroactive execution;
- `RunStopping`: pending intent was resolved during shutdown cleanup;
- `runtime-fatal`: ordering, ledger, or historical-state invariant failed.

Health rollups and final artifacts will include counts for late ingress and late scheduled-action invariant failures. A nonzero late-ingress count does not by itself fail acceptance, but affected readiness/coverage remains governed by existing gates. Any late scheduled action is fatal. Final reports must continue separating opportunity count, fills/FOK, fees, paper PnL, and unavailable actual-account PnL.

## Error handling

- Duplicate stable action id: fail closed.
- Scheduled action admitted at or below processed watermark: fail closed with contextual action id, kind, requested time, and processed watermark.
- External ingress admitted at or below processed watermark: audit `LateIngress`, reject it before strategy evaluation, and continue.
- Missing historical Book/FX state for an action: use existing FOK/data-invalid behavior where defined; otherwise fail closed rather than reading future state.
- Ledger mutation failure or reconciliation mismatch: fail closed.
- Shutdown continues to resolve every pending intent and exposure explicitly; no new entry is admitted after `run_stopping`.

The persisted run fatal message must include the contextual error instead of leaving `fatal_message` null.

## Test strategy

Implementation follows test-first red/green cycles.

### Regression

- Reproduce the vara2 failure: an evaluation at `t0` creates 50 ms entry legs while the outer pump target is later than both action times. Before the fix, the next pump returns `InvalidState`; after the fix, both action events resolve in the same pump without querying below the FX floor.

### Ordering

- Same-time `RecoveryDue`, `ExitDue`, `EntryDue`, and evaluation appear in exact phase order.
- A fill/rejection caused by an entry action is visible to same-time evaluation.
- Stable action ids cannot execute twice across retries.

### Event time

- A 50 ms leg and a 300 ms leg use different historical snapshots at their exact action times.
- A Book/FX update after an action time cannot affect its FOK result.
- CPU processing delay does not change persisted action/fill economic time.

### Late admission

- Strict external ingress at or below the processed watermark yields `LateIngress`, no episode, no reserve, no intent, and no fill.
- A late internally scheduled action produces contextual runtime-fatal evidence.
- External source time older than receive time is not rejected solely for that reason.

### Floor and cleanup

- The completed FX query floor never advances while an action or outbox item is due at or before the target.
- Planned stop resolves all pending intents and exposure after incremental action processing.
- Fatal shutdown persists the concrete fatal message.

### Verification gates

- Focused paper-mvp and app-monitor tests.
- `cargo fmt --all -- --check`.
- `cargo clippy --workspace --all-targets -- -D warnings`.
- `cargo test --workspace`.
- Release build of monitor, replay, and report binaries from one commit.
- Fresh vara2 public-data smoke, followed by a new 60-minute qualified-ready run only after the smoke has no runtime fatal, queue overflow, reconciliation failure, or unresolved exposure.

## Acceptance criteria

The implementation is acceptable when:

- the regression test proves red before production changes and green after them;
- live runtime actions are driven by sequenced action records rather than deadline polling;
- all action times and same-time priority are deterministic;
- valid scheduled actions never query below the committed FX floor;
- genuinely late ingress cannot generate a historical paper fill;
- fatal errors persist contextual evidence;
- all focused and workspace verification gates pass;
- a fresh vara2 smoke completes cleanly with resolved exposure and complete artifacts.

A smoke success is not a 60-minute acceptance PASS. The MVP remains unaccepted until a fresh run accumulates `qualified_ready_elapsed_ms >= 3,600,000`, stops as planned, resolves exposure, reconciles the final ledger, and emits consistent Markdown/CSV/JSON plus `acceptance_state.json`.
