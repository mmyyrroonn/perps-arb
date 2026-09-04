# ADR 0006: Raw-Log fsync Contract and Group Commit

## Status

Accepted (2026-07-26).

## Context

ADR 0003 defines the PRA1 framed raw log. The ingress contract is strict:
subscribers may observe an event **only after** its frame is durable
(fsynced), and `ingest_seq` order equals publish order. A dedicated fsync
per event costs ~1.4ms on the reference dev box, capping ingest at roughly
700 events/s shared across every venue bridge under one writer lock.

## Decision

**Group commit, same contract.**

1. `RawEventLog::append_batch_fsync` writes a whole batch of frames with one
   `write_all` + one `sync_all`. Sequences are assigned contiguously in
   batch order; `last_valid_seq` advances only after durability. The normal
   append path performs no recovery-marker I/O. On write/sync failure the
   writer is poisoned and rolls the segment back to its pre-call length with
   `set_len` + `sync_all`; nothing is acknowledged.
2. `IngressCoordinator::ingest` queues concurrent callers; one flush leader
   drains the queue per batch: clocks assigned in enqueue order under the
   single-writer lock, per-request stage-mono validation fails only that
   request, then one batched fsync, then publish + ack strictly in sequence
   order. An uncontended caller degenerates to the old single-event path.
3. A batched append failure fans out to every waiter as
   `IngressError::BatchStorage` and the log does not advance.
4. **Documented semantics change:** a caller cancelled after enqueueing may
   still have its event durably logged and published (previously a caller
   cancelled while waiting on the writer lock was never logged). This is
   benign for replay — the frame is valid and ordered.
5. Namespace bootstrap is protected across processes by
   `RAW_INIT_LOCK_<stable-hash>`. Before any mkdir, the writer normalizes the
   absolute `raw/` target (canonical existing ancestor plus missing suffix;
   Windows separators are unified and identity is conservatively case-folded),
   searches the complete target-to-root ancestor chain, then atomically creates
   the lock in the nearest existing writable non-root ancestor. The binary lock
   record contains a protocol tag, normalized target, PID, and checksum; invalid
   content, a target mismatch, or multiple same-name locks fails closed.
   Lock write/fsync and host-directory fsync precede every mkdir. The selected
   host is the caller-provided durable authority root: callers must not
   pre-create a missing run-directory chain outside this protocol.
6. While holding that durable init lock, the writer rechecks the full init-lock
   chain and existing `WRITE_LOCK`, durably creates each missing directory,
   creates and syncs `WRITE_LOCK`, then creates/syncs a new segment and opens
   recovery state. Only after the writer is usable does it delete the init lock
   and sync its host directory. Init release uncertainty returns an error and
   retains `WRITE_LOCK`; readers and writers search the same ancestor chain
   and never automatically steal a stale init lock. If a reader or existing
   writer wins the normal race before `WRITE_LOCK` acquisition, the contender
   durably releases its init lock and returns the typed contention error;
   validation, directory, and durability uncertainty continues to quarantine.
   After `WRITE_LOCK` is durable, only typed `SnapshotAlreadyHeld` performs a
   checked release of both startup locks; snapshot metadata or other I/O errors
   retain both locks and fail closed.
7. Reader snapshot construction and writer startup use a short-lived durable
   `SNAPSHOT_LOCK` handshake. A reader holds it only while scanning to the last
   valid frame byte offset; a writer checks for it both before and after taking
   `WRITE_LOCK`. This closes a complete writer acquire/release ABA during
   snapshot construction. The returned reader is bounded by the last valid
   byte offset, not the physical file length, so later tail repair and append
   cannot enter the old snapshot. Because there is one snapshot lock, a second
   concurrent reader open fails immediately rather than waiting. Readers fail
   closed while any active or stale `WRITE_LOCK` exists.
8. If rollback itself fails, the writer installs a checksummed recovery
   boundary using a synced temporary file, atomic rename, and `raw/` fsync.
   The current writer and later readers are bounded by that marker; the next
   writer truncates and fsyncs the segment, durably clears the marker, then
   performs ordinary PRA1 recovery. Invalid/partial markers fail closed. If
   marker installation or its directory sync is uncertain, drop retains
   `WRITE_LOCK` to quarantine the run.


Measured (criterion, 512B payloads): 1.36ms per single append vs 1.44ms for
a 16-frame batch → ~90µs amortized per event (~15×).

## Consequences

- Throughput scales with concurrency while durability-before-publish and
  total ordering are preserved; replay semantics are untouched.
- Latency under no contention is unchanged (single-frame batch).
- The audit/trust pipeline keeps its own bounded channels; only the raw-log
  append path batches.
- A stale init lock, `WRITE_LOCK`, or `SNAPSHOT_LOCK` is never automatically
  stolen. Manual recovery must first confirm the recorded process is dead. Before
  removing `WRITE_LOCK`, it must also validate the segment and recovery-marker
  state; removing it without that review can expose an unacknowledged complete
  frame. `SNAPSHOT_LOCK` exists only during read-only snapshot construction,
  but a stale instance blocks further reader/writer opens and still requires
  the same manual process-death confirmation before removal. Init records do
  not currently include hostname or a random nonce; the normalized target,
  PID, protocol, and checksum are the manual-recovery evidence.

## Code

`crates/storage/src/raw_log.rs` (`append_batch_fsync`),
`crates/market-data/src/ingress.rs` (leader/follower flush),
tests in `crates/market-data/tests/group_commit.rs`,
bench in `crates/storage/benches/raw_log.rs`.
