# ADR 0004: WebSocket Trusted Continuity (Paper Path)

## Status

Accepted (2026-07; documents the model implemented on `codex/paper-mvp`).

## Context

The compact paper path trades (on paper) directly off public WebSocket books.
A book that merely *parsed* is not evidence the transport is still healthy:
sockets die silently, generations change on reconnect, and a lone primary
feed can serve stale or corrupt depth without any local error.

## Decision

Eligibility for pricing requires **received-evidence continuity** on top of
book health and trust state:

1. **Dual sessions per venue.** Every venue book is subscribed twice —
   Primary (feeds the books) and Shadow (comparison only). Shadow never
   feeds production state.
2. **Lanes and generations.** Each (venue, role) lane tracks its connection
   generation. Any lifecycle break (connect-started, reconnect scheduled,
   disconnect, sequence gap, parse reject, queue blocked) revokes the lane
   and every confirmed book for that venue. Messages from an older
   generation are fenced out.
3. **Only inbound frames are liveness.** Qualifying evidence is received
   data frames, subscribe acks, and received pings/pongs. Outbound pings are
   **not** evidence. A lane with no qualifying inbound activity within the
   configured timeout (`transport_audit.toml [ws_continuity]`, default 10s)
   is unhealthy.
4. **Shadow confirmation.** A primary book update becomes eligible only
   after the shadow session confirms the same content (cursor- or
   source-time-aligned, canonical-identity equal). Conflicts revoke trust
   for that book and are recorded as interruptions.
5. **FX continuity.** The Kraken FX feed applies the same model: connection
   generation, transport-ready flag, last inbound receive time, and
   per-generation validated BBO pairs gate FX usability.
6. **Fail closed.** Every non-`Usable` continuity status maps to an explicit
   readiness reason surfaced in health rollups; unusable feeds exclude their
   scopes from pricing rather than degrading silently.

## Consequences

- A venue is never priced from a single unverified socket; silent staleness
  is bounded by the inbound-activity timeout.
- Reconnects are safe by construction: generation fencing plus
  shadow-reconfirmation, at the cost of a short re-qualification window
  after every reconnect.
- The legacy monitor path implements the analogous model with durable-ack
  edge-triggered decisions (`public_path::freshness`), persisted through
  ingress so replay can reconstruct trust transitions.

## Code

`apps/app-monitor/src/paper_mvp/ws_continuity.rs`,
`apps/app-monitor/src/paper_mvp/fx.rs`,
`apps/app-monitor/src/paper_mvp/shadow_trust.rs`,
`apps/app-monitor/src/public_path/freshness.rs`.
