# ADR 0003: Raw Event Log Framing (PRA1)

## Status

Accepted (M0 storage)

## Context

Ingress authority for M0 is an **append-only raw event log** under each run directory (`data/run-<id>/raw/…`). The log must:

1. Survive process crash mid-write (torn tail frames discarded).
2. Support ordered scan by monotonic `ingest_seq` for idempotent rebuild.
3. Detect corruption via a strong checksum over frame contents.
4. Stay simple for M0 (single active segment; no multi-segment rotation yet).

Derived SQLite state (`derived.db`) is **rebuildable** from raw; raw is the durability source of truth for ingress payloads.

## Decision

### On-disk layout

```text
<data-dir>/
  raw/
    segment_000000.raw    # active segment (M0 single-segment)
  derived.db
  run_manifest.json
  structural_config_hash.hex
  semantic_hash.hex       # optional; written by monitor fixture / replay
```

Helpers: `storage::paths::{RAW_SUBDIR, ACTIVE_SEGMENT_NAME, active_segment_path}`.

### Frame format (PRA1)

Magic ASCII `PRA1` = **Perps Raw Append v1**.

Little-endian layout:

```text
offset  size  field
------  ----  -----
0       4     magic            = b"PRA1"
4       2     schema_version   u16 LE
6       8     ingest_seq       u64 LE
14      4     len              u32 LE  (payload byte length)
18      len   payload          [u8; len]
18+len  32    blake3           checksum of all preceding frame bytes
```

Constants (implementation: `crates/storage/src/raw_log.rs`):

| Constant | Value |
|---|---|
| `MAGIC` | `b"PRA1"` |
| Header length | 18 bytes (4 + 2 + 8 + 4) |
| Checksum | BLAKE3-256 (32 bytes) over magic..payload inclusive |

Checksum coverage: **magic + schema_version + ingest_seq + len + payload** (not including the checksum field itself).

### Sequence rules

- Successful append assigns `ingest_seq` starting at **1**, increasing by **1** each append.
- Empty log reports `last_valid_seq = 0`.
- On open, the active segment is scanned; incomplete / bad-magic / bad-checksum / non-monotonic tails are treated as a **corruption boundary** and the file is **truncated** to the end of the last complete valid frame.

### API surface

`storage::RawEventLog`:

- `open(dir)` — create raw dir + segment if needed; recover tail; open append handle.
- `append_fsync(payload, schema_version) -> IngestSeq` — encode frame, write, `sync_all`.
- `last_valid_seq()` — highest complete frame seq.
- `scan_from(from)` — ordered iterator of `RawRecord { ingest_seq, schema_version, payload, checksum_ok }`.

### Fixture payload convention (M0 smoke)

Monitor `--fixture` appends a single raw frame via ingress durable envelope (V7):

- frame `schema_version = 2` (generic envelope)
- envelope kind = generic (`0x01`)
- wire payload = `b"fixture_root_v1"`

Legacy bare frames (`schema_version = 1`, payload = `fixture_root_v1` only) remain readable for historical runs.

Replay consumes **all** valid records: fixture wire → synthetic multi-venue root; other generic/activation envelopes → semantic venue/book facts only (no invented opportunity scopes). Empty logs refuse synthetic opportunity roots. Semantic hash does **not** fold wall-clock or run ids.

### Non-goals (M0)

- Multi-segment rotation / compaction.
- Encryption at rest.
- Compression of payloads.
- Embedding process timestamps in the frame header (any timestamps live inside payload schemas, not the PRA1 envelope).

## Consequences

- Crash recovery tests (`storage` `raw_log_recovery`) assert truncate-on-open behavior.
- Replay and acceptance can pin a semantic hash independently of host clocks.
- Changing the frame layout requires a **new magic / schema** and a new ADR; do not silently reinterpret PRA1.
- Operators inspect `raw/segment_000000.raw` only via tools that understand PRA1; raw hex dumps show leading ASCII `PRA1`.

## References

- Implementation: `crates/storage/src/raw_log.rs`
- Paths: `crates/storage/src/paths.rs`
- Tests: `crates/storage/tests/raw_log_recovery.rs`
- Monitor fixture append: `apps/app-monitor/src/main.rs` (`--fixture`)
