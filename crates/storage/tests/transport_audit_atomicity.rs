//! Transport audit store: observations, matches, clock samples, deterministic rollups,
//! atomic multi-row commits, and single-writer serialization.

use std::sync::Arc;
use std::thread;

use storage::{
    compute_deterministic_rollup, deterministic_rollup_hash, paths, AuditBatch, ClockSampleRow,
    DeterministicRollupHashInput, DeterministicRollupInput, ObservationRow, ShadowMatchRow,
    TransportAuditStore,
};

fn rollup_input(
    venue_code: &str,
    instrument: Option<&str>,
    role: Option<&str>,
    window: (u128, u128),
    counts: (u64, u64, u64, u64),
    samples: (Vec<u64>, Vec<u64>),
    recorded: (i128, u128),
) -> DeterministicRollupInput {
    DeterministicRollupInput {
        venue_code: venue_code.into(),
        instrument: instrument.map(|s| s.into()),
        role: role.map(|s| s.into()),
        window_start_mono_ns: window.0,
        window_end_mono_ns: window.1,
        observation_count: counts.0,
        data_frame_count: counts.1,
        gap_count: counts.2,
        queue_blocked_count: counts.3,
        socket_to_parse_ns: samples.0,
        inter_arrival_ns: samples.1,
        recorded_wall_utc_ns: recorded.0,
        recorded_mono_ns: recorded.1,
    }
}

fn audit_path(dir: &tempfile::TempDir) -> std::path::PathBuf {
    paths::transport_audit_db(dir.path())
}

fn sample_observation(tag: u8) -> ObservationRow {
    let mut hash = [0u8; 32];
    hash[0] = tag;
    ObservationRow {
        venue_code: "hyperliquid_xyz".into(),
        instrument: Some("xyz:NVDA".into()),
        connection_id: format!("conn-{tag}"),
        role: "Primary".into(),
        generation: tag as u64,
        kind: "DataFrameReceived".into(),
        source_event_time_ns: Some(1_700_000_000_000_000_000 + tag as i128),
        cursor_text: Some("FullSnapshotNoSequence".into()),
        receive_wall_utc_ns: Some(1_700_000_000_000_000_100),
        receive_monotonic_ns: Some(1_000 + tag as u128),
        parse_done_monotonic_ns: Some(1_100 + tag as u128),
        raw_len: Some(64 + tag as u64),
        raw_blake3: Some(hash),
        detail_code: None,
        semantic_ingest_seq: Some(10 + tag as u64),
        enqueue_mono_ns: Some(900 + tag as u128),
        dequeue_mono_ns: Some(950 + tag as u128),
        recorded_wall_utc_ns: 1_700_000_000_000_000_200,
        recorded_mono_ns: 2_000 + tag as u128,
    }
}

fn sample_shadow(tag: u8) -> ShadowMatchRow {
    let mut ph = [0u8; 32];
    let mut sh = [0u8; 32];
    ph[0] = tag;
    sh[0] = tag.wrapping_add(1);
    ShadowMatchRow {
        venue_code: "hyperliquid_xyz".into(),
        instrument: "xyz:NVDA".into(),
        primary_generation: 1,
        shadow_generation: 1,
        match_kind: if tag.is_multiple_of(2) {
            "Matched".into()
        } else {
            "Conflict".into()
        },
        primary_hash: Some(ph),
        shadow_hash: Some(sh),
        primary_cursor: Some("c-p".into()),
        shadow_cursor: Some("c-s".into()),
        window_start_mono_ns: Some(100),
        window_end_mono_ns: Some(200),
        semantic_ingest_seq: Some(50 + tag as u64),
        recorded_wall_utc_ns: 1_700_000_000_000_000_300,
        recorded_mono_ns: 3_000 + tag as u128,
    }
}

fn sample_clock(tag: u8) -> ClockSampleRow {
    ClockSampleRow {
        sample_kind: "W32tmOffset".into(),
        quality: if tag == 0 {
            "Valid".into()
        } else if tag == 1 {
            "UnknownUncertainty".into()
        } else {
            "Invalid".into()
        },
        offset_ns: Some(5_000_000 - tag as i64 * 1_000_000),
        source_age_ns: Some(1_000_000),
        detail: Some(format!("sample-{tag}")),
        semantic_ingest_seq: Some(70 + tag as u64),
        recorded_wall_utc_ns: 1_700_000_000_000_000_400,
        recorded_mono_ns: 4_000 + tag as u128,
    }
}

#[test]
fn open_applies_migration_and_tables_ready() {
    let dir = tempfile::tempdir().unwrap();
    let store = TransportAuditStore::open(&audit_path(&dir)).unwrap();
    assert!(store.tables_ready().unwrap());
    assert_eq!(store.count_observations().unwrap(), 0);
    assert_eq!(store.count_shadow_matches().unwrap(), 0);
    assert_eq!(store.count_clock_samples().unwrap(), 0);
    assert_eq!(store.count_rollups().unwrap(), 0);
}

#[test]
fn observations_roundtrip_with_semantic_seq() {
    let dir = tempfile::tempdir().unwrap();
    let store = TransportAuditStore::open(&audit_path(&dir)).unwrap();
    let row = sample_observation(7);
    let id = store.insert_observation(&row).unwrap();
    assert!(id > 0);

    let listed = store.list_observations().unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].id, id);
    assert_eq!(listed[0].row, row);
    assert_eq!(listed[0].row.semantic_ingest_seq, Some(17));
    assert_eq!(listed[0].row.kind, "DataFrameReceived");
    assert_eq!(listed[0].row.role, "Primary");
}

#[test]
fn shadow_matches_and_clock_samples_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let store = TransportAuditStore::open(&audit_path(&dir)).unwrap();

    let sm = sample_shadow(2);
    let cs = sample_clock(0);
    store.insert_shadow_match(&sm).unwrap();
    store.insert_clock_sample(&cs).unwrap();

    let shadows = store.list_shadow_matches().unwrap();
    assert_eq!(shadows.len(), 1);
    assert_eq!(shadows[0].row, sm);
    assert_eq!(shadows[0].row.match_kind, "Matched");

    let clocks = store.list_clock_samples().unwrap();
    assert_eq!(clocks.len(), 1);
    assert_eq!(clocks[0].row, cs);
    assert_eq!(clocks[0].row.quality, "Valid");
}

#[test]
fn deterministic_rollup_hash_is_stable_and_order_independent_of_sample_input_order() {
    // Same sorted samples → same percentiles and hash regardless of input order.
    let a = compute_deterministic_rollup(rollup_input(
        "lighter_xyz",
        Some("xyz:NVDA"),
        Some("Primary"),
        (0, 1_000_000),
        (10, 8, 1, 0),
        (vec![100, 50, 200, 150], vec![1000, 500, 2000]),
        (99, 42),
    ));
    let b = compute_deterministic_rollup(rollup_input(
        "lighter_xyz",
        Some("xyz:NVDA"),
        Some("Primary"),
        (0, 1_000_000),
        (10, 8, 1, 0),
        (vec![150, 200, 50, 100], vec![2000, 1000, 500]), // different sample order
        (99, 42),
    ));
    assert_eq!(a.rollup_hash, b.rollup_hash);
    assert_eq!(a.p50_socket_to_parse_ns, b.p50_socket_to_parse_ns);
    assert_eq!(a.p99_socket_to_parse_ns, b.p99_socket_to_parse_ns);
    assert_eq!(a.p50_inter_arrival_ns, b.p50_inter_arrival_ns);
    assert_eq!(a.p99_inter_arrival_ns, b.p99_inter_arrival_ns);

    // Explicit hash helper matches stored hash.
    let h = deterministic_rollup_hash(&DeterministicRollupHashInput {
        venue_code: "lighter_xyz",
        instrument: Some("xyz:NVDA"),
        role: Some("Primary"),
        window_start_mono_ns: 0,
        window_end_mono_ns: 1_000_000,
        observation_count: 10,
        data_frame_count: 8,
        gap_count: 1,
        queue_blocked_count: 0,
        p50_socket_to_parse_ns: a.p50_socket_to_parse_ns,
        p99_socket_to_parse_ns: a.p99_socket_to_parse_ns,
        p50_inter_arrival_ns: a.p50_inter_arrival_ns,
        p99_inter_arrival_ns: a.p99_inter_arrival_ns,
    });
    assert_eq!(a.rollup_hash, h);

    // Different counts → different hash.
    let c = compute_deterministic_rollup(rollup_input(
        "lighter_xyz",
        Some("xyz:NVDA"),
        Some("Primary"),
        (0, 1_000_000),
        (11, 8, 1, 0), // observation_count changed
        (vec![100, 50, 200, 150], vec![1000, 500, 2000]),
        (99, 42),
    ));
    assert_ne!(a.rollup_hash, c.rollup_hash);
}

#[test]
fn rollup_persists_and_roundtrips() {
    let dir = tempfile::tempdir().unwrap();
    let store = TransportAuditStore::open(&audit_path(&dir)).unwrap();
    let rollup = compute_deterministic_rollup(rollup_input(
        "grvt",
        None,
        Some("Shadow"),
        (10, 20),
        (5, 4, 0, 1),
        (vec![10, 20, 30], vec![100]),
        (1, 2),
    ));
    let id = store.insert_rollup(&rollup).unwrap();
    let listed = store.list_rollups().unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].id, id);
    assert_eq!(listed[0].row, rollup);
}

#[test]
fn commit_batch_is_atomic_all_or_nothing_on_drop() {
    let dir = tempfile::tempdir().unwrap();
    let store = TransportAuditStore::open(&audit_path(&dir)).unwrap();

    let batch = AuditBatch {
        observations: vec![sample_observation(1), sample_observation(2)],
        shadow_matches: vec![sample_shadow(1)],
        clock_samples: vec![sample_clock(1)],
        rollups: vec![compute_deterministic_rollup(rollup_input(
            "hyperliquid_xyz",
            Some("xyz:NVDA"),
            Some("Primary"),
            (0, 100),
            (2, 2, 0, 0),
            (vec![10, 20], vec![5]),
            (1, 2),
        ))],
    };

    store.write_batch_uncommitted_drop(&batch).unwrap();
    assert_eq!(store.count_observations().unwrap(), 0);
    assert_eq!(store.count_shadow_matches().unwrap(), 0);
    assert_eq!(store.count_clock_samples().unwrap(), 0);
    assert_eq!(store.count_rollups().unwrap(), 0);

    store.commit_batch(&batch).unwrap();
    assert_eq!(store.count_observations().unwrap(), 2);
    assert_eq!(store.count_shadow_matches().unwrap(), 1);
    assert_eq!(store.count_clock_samples().unwrap(), 1);
    assert_eq!(store.count_rollups().unwrap(), 1);

    // Semantic refs preserved.
    let obs = store.list_observations().unwrap();
    assert_eq!(obs[0].row.semantic_ingest_seq, Some(11));
    assert_eq!(obs[1].row.semantic_ingest_seq, Some(12));
}

#[test]
fn single_writer_serializes_concurrent_inserts() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(TransportAuditStore::open(&audit_path(&dir)).unwrap());
    let n_threads = 8;
    let per_thread = 25;

    let mut handles = Vec::new();
    for t in 0..n_threads {
        let s = Arc::clone(&store);
        handles.push(thread::spawn(move || {
            for i in 0..per_thread {
                let mut row = sample_observation((t as u8).wrapping_add(i as u8));
                row.connection_id = format!("t{t}-i{i}");
                row.generation = (t * per_thread + i) as u64;
                s.insert_observation(&row).unwrap();
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    assert_eq!(
        store.count_observations().unwrap(),
        (n_threads * per_thread) as u64
    );
    let listed = store.list_observations().unwrap();
    // IDs are unique and strictly increasing in list order.
    let mut last_id = 0i64;
    for o in &listed {
        assert!(o.id > last_id);
        last_id = o.id;
    }
    assert_eq!(listed.len(), n_threads * per_thread);
}

#[test]
fn reopen_preserves_durable_rows() {
    let dir = tempfile::tempdir().unwrap();
    let path = audit_path(&dir);
    {
        let store = TransportAuditStore::open(&path).unwrap();
        store.insert_observation(&sample_observation(9)).unwrap();
        store.insert_clock_sample(&sample_clock(2)).unwrap();
    }
    let store = TransportAuditStore::open(&path).unwrap();
    assert_eq!(store.count_observations().unwrap(), 1);
    assert_eq!(store.count_clock_samples().unwrap(), 1);
    assert_eq!(
        store.list_observations().unwrap()[0].row.connection_id,
        "conn-9"
    );
}

#[test]
fn empty_percentile_samples_store_none() {
    let rollup = compute_deterministic_rollup(rollup_input(
        "v",
        None,
        None,
        (0, 1),
        (0, 0, 0, 0),
        (vec![], vec![]),
        (0, 0),
    ));
    assert!(rollup.p50_socket_to_parse_ns.is_none());
    assert!(rollup.p99_socket_to_parse_ns.is_none());
    assert!(rollup.p50_inter_arrival_ns.is_none());
    assert!(rollup.p99_inter_arrival_ns.is_none());
    // Still deterministic.
    let again = compute_deterministic_rollup(rollup_input(
        "v",
        None,
        None,
        (0, 1),
        (0, 0, 0, 0),
        (vec![], vec![]),
        (0, 0),
    ));
    assert_eq!(rollup.rollup_hash, again.rollup_hash);
}
