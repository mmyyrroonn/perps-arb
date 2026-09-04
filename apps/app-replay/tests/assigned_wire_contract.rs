//! N8 Task 5 RED: replay must restore ingress-assigned clocks from durable envelopes.

use app_replay::{
    append_activation_record, append_bare_record, append_generic_record, assigned_wire_from_record,
    load_all_records, wire_payload_from_record, FIXTURE_ROOT_WIRE,
};
use core_domain::IngestSeq;
use market_data::{EventSourceMeta, RAW_ENVELOPE_SCHEMA};
use storage::RawEventLog;

#[test]
fn generic_and_activation_envelopes_restore_assigned_wall_and_monotonic_time() {
    let tmp = tempfile::tempdir().unwrap();
    let mut log = RawEventLog::open(tmp.path()).unwrap();
    append_generic_record(
        &mut log,
        RAW_ENVELOPE_SCHEMA,
        1_784_000_000_123_456_789,
        91_234_567_890,
        &EventSourceMeta::default(),
        b"generic-wire",
    )
    .unwrap();
    append_activation_record(
        &mut log,
        RAW_ENVELOPE_SCHEMA,
        1_784_000_001_987_654_321,
        92_345_678_901,
        b"request-1",
        b"activation-wire",
    )
    .unwrap();
    drop(log);

    let reader = RawEventLog::open_reader(tmp.path()).unwrap();
    let records = load_all_records(&reader).unwrap();
    let generic = assigned_wire_from_record(&records[0], false).unwrap();
    let activation = assigned_wire_from_record(&records[1], false).unwrap();

    assert_eq!(generic.meta.ingest_seq, IngestSeq(1));
    assert_eq!(
        generic.meta.receive_wall_time_utc_ns,
        1_784_000_000_123_456_789
    );
    assert_eq!(generic.meta.receive_monotonic_ns, 91_234_567_890);
    assert_eq!(generic.wire_payload, b"generic-wire");
    assert_eq!(activation.meta.ingest_seq, IngestSeq(2));
    assert_eq!(
        activation.meta.receive_wall_time_utc_ns,
        1_784_000_001_987_654_321
    );
    assert_eq!(activation.meta.receive_monotonic_ns, 92_345_678_901);
    assert_eq!(activation.wire_payload, b"activation-wire");
}

#[test]
fn bare_records_are_rejected_unless_the_fixture_path_is_explicit() {
    let tmp = tempfile::tempdir().unwrap();
    let mut log = RawEventLog::open(tmp.path()).unwrap();
    append_bare_record(&mut log, RAW_ENVELOPE_SCHEMA, FIXTURE_ROOT_WIRE).unwrap();
    drop(log);

    let reader = RawEventLog::open_reader(tmp.path()).unwrap();
    let records = load_all_records(&reader).unwrap();
    let err = assigned_wire_from_record(&records[0], false).unwrap_err();
    assert!(format!("{err:#}").contains("bare"));

    let fixture = assigned_wire_from_record(&records[0], true).unwrap();
    assert_eq!(fixture.meta.ingest_seq, IngestSeq(1));
    assert_eq!(fixture.meta.receive_wall_time_utc_ns, 0);
    assert_eq!(fixture.meta.receive_monotonic_ns, 0);
    assert_eq!(fixture.wire_payload, FIXTURE_ROOT_WIRE);
}

#[test]
fn public_wire_payload_helper_rejects_bare_records() {
    let tmp = tempfile::tempdir().unwrap();
    let mut log = RawEventLog::open(tmp.path()).unwrap();
    append_bare_record(&mut log, RAW_ENVELOPE_SCHEMA, FIXTURE_ROOT_WIRE).unwrap();
    drop(log);

    let reader = RawEventLog::open_reader(tmp.path()).unwrap();
    let records = load_all_records(&reader).unwrap();
    let error = wire_payload_from_record(&records[0]).unwrap_err();

    assert!(format!("{error:#}").contains("bare"));
    assert!(
        assigned_wire_from_record(&records[0], true).is_ok(),
        "the explicit fixture assigned helper remains the only bare escape hatch"
    );
}
