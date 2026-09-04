-- crates/storage/migrations/002_transport_audit.sql
-- Diagnostic transport audit DB (transport_audit.db). Not a semantic replay source.
PRAGMA journal_mode=WAL;
PRAGMA foreign_keys=ON;

-- Control/data path observations from adapters (full fidelity).
CREATE TABLE IF NOT EXISTS transport_observations (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  venue_code TEXT NOT NULL,
  instrument TEXT,
  connection_id TEXT NOT NULL,
  role TEXT NOT NULL CHECK (role IN ('Primary', 'Shadow')),
  generation INTEGER NOT NULL,
  kind TEXT NOT NULL,
  source_event_time_ns INTEGER,
  cursor_text TEXT,
  receive_wall_utc_ns INTEGER,
  receive_monotonic_ns TEXT,
  parse_done_monotonic_ns TEXT,
  raw_len INTEGER,
  raw_blake3 BLOB,
  detail_code TEXT,
  -- Effective semantic ingest_seq when this observation drove a trust decision.
  semantic_ingest_seq INTEGER,
  enqueue_mono_ns TEXT,
  dequeue_mono_ns TEXT,
  recorded_wall_utc_ns INTEGER NOT NULL,
  recorded_mono_ns TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_obs_venue_role_gen
  ON transport_observations (venue_code, role, generation, id);
CREATE INDEX IF NOT EXISTS idx_obs_semantic
  ON transport_observations (semantic_ingest_seq);

-- Primary vs shadow book identity / hash comparison results.
CREATE TABLE IF NOT EXISTS shadow_matches (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  venue_code TEXT NOT NULL,
  instrument TEXT NOT NULL,
  primary_generation INTEGER NOT NULL,
  shadow_generation INTEGER NOT NULL,
  match_kind TEXT NOT NULL CHECK (
    match_kind IN ('Matched', 'Conflict', 'Unavailable', 'OnlyPrimary', 'OnlyShadow')
  ),
  primary_hash BLOB,
  shadow_hash BLOB,
  primary_cursor TEXT,
  shadow_cursor TEXT,
  window_start_mono_ns TEXT,
  window_end_mono_ns TEXT,
  semantic_ingest_seq INTEGER,
  recorded_wall_utc_ns INTEGER NOT NULL,
  recorded_mono_ns TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_shadow_venue_inst
  ON shadow_matches (venue_code, instrument, id);

-- Clock quality samples (offset, source age, external sync evidence).
CREATE TABLE IF NOT EXISTS clock_samples (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  sample_kind TEXT NOT NULL,
  quality TEXT NOT NULL CHECK (quality IN ('Valid', 'UnknownUncertainty', 'Invalid')),
  offset_ns INTEGER,
  source_age_ns INTEGER,
  detail TEXT,
  semantic_ingest_seq INTEGER,
  recorded_wall_utc_ns INTEGER NOT NULL,
  recorded_mono_ns TEXT NOT NULL
);

-- Deterministic latency / continuity rollups over fixed mono windows.
CREATE TABLE IF NOT EXISTS audit_rollups (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  venue_code TEXT NOT NULL,
  instrument TEXT,
  role TEXT,
  window_start_mono_ns TEXT NOT NULL,
  window_end_mono_ns TEXT NOT NULL,
  observation_count INTEGER NOT NULL,
  data_frame_count INTEGER NOT NULL,
  gap_count INTEGER NOT NULL,
  queue_blocked_count INTEGER NOT NULL,
  p50_socket_to_parse_ns INTEGER,
  p99_socket_to_parse_ns INTEGER,
  p50_inter_arrival_ns INTEGER,
  p99_inter_arrival_ns INTEGER,
  rollup_hash BLOB NOT NULL,
  recorded_wall_utc_ns INTEGER NOT NULL,
  recorded_mono_ns TEXT NOT NULL,
  UNIQUE (venue_code, instrument, role, window_start_mono_ns, window_end_mono_ns)
);

CREATE INDEX IF NOT EXISTS idx_rollup_venue
  ON audit_rollups (venue_code, window_start_mono_ns);
