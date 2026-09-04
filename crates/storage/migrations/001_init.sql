-- crates/storage/migrations/001_init.sql
PRAGMA journal_mode=WAL;

CREATE TABLE derived_events (
  root_ingest_seq INTEGER NOT NULL,
  stage_code INTEGER NOT NULL,
  derived_subseq INTEGER NOT NULL,
  event_type TEXT NOT NULL,
  stable_payload_hash BLOB NOT NULL,
  derived_schema_version INTEGER NOT NULL,
  payload BLOB NOT NULL,
  PRIMARY KEY (root_ingest_seq, stage_code, derived_subseq)
);

CREATE TABLE derived_batches (
  root_ingest_seq INTEGER NOT NULL,
  stage_code INTEGER NOT NULL,
  event_count INTEGER NOT NULL,
  first_subseq INTEGER,
  last_subseq INTEGER,
  ordered_batch_hash BLOB NOT NULL,
  stage_complete INTEGER NOT NULL CHECK (stage_complete = 1),
  derived_schema_version INTEGER NOT NULL,
  PRIMARY KEY (root_ingest_seq, stage_code)
);

CREATE TABLE derived_checkpoint (
  processor_id TEXT PRIMARY KEY,
  last_committed_domain_order_root INTEGER NOT NULL,
  last_committed_stage INTEGER NOT NULL,
  last_committed_subseq INTEGER NOT NULL,
  root_raw_segment_hash BLOB NOT NULL,
  structural_config_hash BLOB NOT NULL,
  derived_schema_version INTEGER NOT NULL
);

CREATE TABLE activation_outbox (
  activation_request_id BLOB PRIMARY KEY,
  cost_model_payload BLOB NOT NULL,
  cost_model_payload_hash BLOB NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('Pending','Delivered')),
  created_utc_ns INTEGER NOT NULL
);

CREATE TABLE ingress_idempotency (
  request_id BLOB PRIMARY KEY,
  activation_ingest_seq INTEGER NOT NULL,
  raw_location TEXT NOT NULL,
  payload_hash BLOB NOT NULL
);
