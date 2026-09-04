# Multi-event synthetic raw fixture (Phase 6 / V8 Task 8)

Timer + FX + 3 venue health + 3 books + activation + fixture_root.
Replay uses one StatefulDerivedEngine via DerivedWorker.

records=10
semantic_hash=f7143cec1b30ebb244b2a77382314d3039996abda24cb05b34a726931831c5a8

```powershell
cargo run -p app-replay -- --data fixtures/synthetic/multi_event --expect-hash f7143cec1b30ebb244b2a77382314d3039996abda24cb05b34a726931831c5a8
```
