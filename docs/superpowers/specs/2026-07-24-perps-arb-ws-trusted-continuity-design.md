# Perps Arb WS Trusted Continuity Design

**Status:** proposed for review  
**Date:** 2026-07-24  
**Repository:** `C:\Users\myron\perps-arb`

## Goal

Make the public, paper-only monitor usable with event-driven L2 books.  A quiet
book is not stale merely because no order changed.  A book is eligible when
both independent WebSocket lanes remain provably live and the latest
primary/shadow books remain strictly confirmed.

This replaces source-event-age and cross-venue source-time skew as *book
eligibility* gates.  They remain persisted diagnostics.  Kraken FX continues
to use its 5,000 ms source-time freshness gate.

## Fixed policy

- Core topology remains three venues, six tickers, eighteen scopes, and one
  primary plus one shadow WebSocket lane per venue.
- Every lane sends a heartbeat every 2 seconds after subscription.  Hyperliquid
  uses its documented application ping; Lighter and GRVT use WebSocket control
  Ping frames.
- Only a received application Pong, protocol Pong, protocol Ping, subscribe
  acknowledgement, or parsed inbound WebSocket data frame refreshes the lane's
  liveness clock.  Sending a Ping or Pong never refreshes it.
- A lane is unhealthy after 10 seconds without qualifying inbound activity.
  Disconnect, read/write failure, reconnect, generation advance, sequence gap,
  parse rejection, or queue failure fail closed immediately.
- An instrument becomes WS-continuity usable only after a current-generation
  primary and shadow WebSocket book have been canonically confirmed.  A REST
  bootstrap or periodic REST snapshot cannot establish or refresh this state.
- Periodic Hyperliquid REST refresh is removed.  No REST polling is used to
  keep a quiet book eligible.

## Eligibility and execution

For a book to be usable by reference, opportunity, or paper execution it must
have a non-empty Healthy L2 state, current-generation strict primary/shadow
trust, and a live primary and shadow lane.  The runtime derives this exact
usable-book set after each sequencer pump and passes it to due paper actions.
An action without its venue/ticker in that set fails as unavailable; it must
not sweep an old book merely because it has a historical source timestamp.

Scope eligibility requires both usable books, current FX trust/freshness, and
a ready reference.  Source age, missing source time, and pair source-time skew
are reported but do not by themselves make a scope unavailable.  The report
must label this run model as `ws-trusted-continuity-v1`, distinct from the
previous strict-source-age model.

## Observability

Health rollups retain source age, source-time future status, and pair skew.
They add primary/shadow lane activity ages, current generation, and an explicit
`ws_continuity_usable` result.  Blocking reasons distinguish lane liveness,
generation/sequence failure, empty/invalid L2, and shadow trust failure.
No heartbeat is written as an invented source event time.

## Tests and acceptance

- Unit tests prove one confirmed quiet book stays usable while both lanes have
  qualifying inbound activity, and becomes unusable after exactly 10 seconds.
- Tests prove outbound heartbeat transmission alone cannot refresh liveness.
- Tests prove disconnect, generation change, sequence gap, missing shadow
  confirmation, and dead lane reject reference and due execution.
- Adapter tests prove each heartbeat response is audited as inbound activity;
  all existing public-only/no-auth boundaries remain unchanged.
- A remote run is only a diagnostic until it shows the fixed 18 feeds, 18
  scopes, two FX marks, and continuous readiness.  It never proves live profit
  and never sends an order.

## Non-goals

This does not introduce credentials, private APIs, live orders, source-time
fabrication, a new venue, a reduced coverage denominator, or a relaxed FX
freshness rule.
