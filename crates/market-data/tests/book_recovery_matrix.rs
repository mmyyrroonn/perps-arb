//! Fixture-driven book recovery matrix (Task 7).
//!
//! Sequenced venue: gap -> rebuild + generation bump; buffer during snapshot is lossless.
//! Hyperliquid: FullSnapshotNoSequence only; delta/gap paths are not_applicable.

use core_domain::{BookSideLevel, IngestSeq, VenueId};
use market_data::{BookActorCommand, BookActorConfig, RebuildReason, SyncBookActor};
use rust_decimal::Decimal;
use venue_api::{
    BookHealth, BookWireMsg, DeltaMsg, FullSnapshotContinuity, SequenceCursor, SequenceMode,
    SingleSequenceContinuity, SnapshotMsg, VenueInstrumentId,
};

fn instrument(symbol: &str) -> VenueInstrumentId {
    VenueInstrumentId::new(VenueId::from_static("mock"), symbol)
}

fn lvl(price: &str, qty: &str) -> BookSideLevel {
    BookSideLevel {
        unit_price_usd: price.parse().unwrap(),
        canonical_qty: qty.parse().unwrap(),
    }
}

fn snapshot_single(seq: u64, cursor: u64, bid: &str, ask: &str) -> SnapshotMsg {
    SnapshotMsg {
        instrument: instrument("MOCK-PERP"),
        ingest_seq: IngestSeq(seq),
        cursor: SequenceCursor::Single { current: cursor },
        bids: vec![lvl(bid, "1")],
        asks: vec![lvl(ask, "1")],
        source_event_time_ns: Some(1_000),
        client_receive_time_ns: 2_000,
        schema_version: 1,
        transport: Default::default(),
    }
}

fn delta_single(seq: u64, cursor: u64, bid: &str, ask: &str) -> DeltaMsg {
    DeltaMsg {
        instrument: instrument("MOCK-PERP"),
        ingest_seq: IngestSeq(seq),
        cursor: SequenceCursor::Single { current: cursor },
        bids: vec![lvl(bid, "1")],
        asks: vec![lvl(ask, "1")],
        source_event_time_ns: Some(1_000 + seq as i128),
        client_receive_time_ns: 2_000 + seq as i128,
        schema_version: 1,
        transport: Default::default(),
    }
}

fn sequenced_actor() -> SyncBookActor {
    SyncBookActor::new(
        instrument("MOCK-PERP"),
        BookActorConfig {
            sequence_mode: SequenceMode::Single,
            max_buffer_msgs: 1_024,
            expected_schema_version: 1,
        },
        SingleSequenceContinuity,
    )
}

fn hl_actor() -> SyncBookActor {
    SyncBookActor::new(
        instrument("HL-NVDA"),
        BookActorConfig {
            sequence_mode: SequenceMode::FullSnapshotNoSequence,
            max_buffer_msgs: 0,
            expected_schema_version: 1,
        },
        FullSnapshotContinuity,
    )
}

fn hl_snapshot(ingest: u64, bid: &str, ask: &str) -> SnapshotMsg {
    SnapshotMsg {
        instrument: instrument("HL-NVDA"),
        ingest_seq: IngestSeq(ingest),
        cursor: SequenceCursor::FullSnapshotNoSequence,
        bids: vec![lvl(bid, "2")],
        asks: vec![lvl(ask, "2")],
        source_event_time_ns: Some(5_000),
        client_receive_time_ns: 6_000,
        schema_version: 1,
        transport: Default::default(),
    }
}

// ---------------------------------------------------------------------------
// Sequenced venue mock
// ---------------------------------------------------------------------------

#[tokio::test]
async fn gap_forces_rebuild_new_generation() {
    let mut actor = sequenced_actor();
    assert_eq!(actor.generation().0, 0);
    assert_eq!(actor.health(), BookHealth::Buffering);

    // Snapshot at sequence 100.
    actor.wire(BookWireMsg::Snapshot(snapshot_single(1, 100, "100", "101")));
    assert_eq!(actor.health(), BookHealth::Healthy);
    assert_eq!(actor.generation().0, 0);
    let v0 = actor.view();
    assert_eq!(v0.cursor, Some(SequenceCursor::Single { current: 100 }));

    // Continuous delta 101.
    actor.wire(BookWireMsg::Delta(delta_single(2, 101, "100.5", "101.5")));
    assert_eq!(actor.health(), BookHealth::Healthy);
    assert_eq!(actor.view().applied_delta_count, 1);

    // Gap: missing 102, jump to 103 -> Invalid -> Rebuilding, generation += 1.
    actor.wire(BookWireMsg::Delta(delta_single(3, 103, "99", "102")));
    let view = actor.view();
    assert_eq!(view.generation.0, 1, "gap must bump book_generation");
    assert_eq!(view.last_rebuild_reason, Some(RebuildReason::SequenceGap));
    assert_eq!(
        view.health,
        BookHealth::Buffering,
        "after rebuild actor re-enters buffering for new generation"
    );
    assert_eq!(view.applied_delta_count, 0);
    assert!(view.cursor.is_none());
}

#[tokio::test]
async fn buffering_during_snapshot_lossless() {
    let mut actor = sequenced_actor();

    // Deltas arrive before snapshot (Buffering). Same prices so absolute updates replace.
    actor.wire(BookWireMsg::Delta(delta_single(10, 101, "10", "11")));
    actor.wire(BookWireMsg::Delta(delta_single(11, 102, "10", "11")));
    assert_eq!(actor.health(), BookHealth::Buffering);

    // Snapshot cursor 100: drop not-after-snapshot, replay 101 then 102.
    actor.wire(BookWireMsg::Snapshot(snapshot_single(9, 100, "9", "12")));
    let mid = actor.view();
    assert_eq!(mid.health, BookHealth::Healthy);
    assert_eq!(mid.applied_delta_count, 2);
    assert_eq!(mid.cursor, Some(SequenceCursor::Single { current: 102 }));
    // Snapshot left ask@12; deltas set bid@10 and ask@11 (absolute levels).
    assert_eq!(mid.best_bid, Some(Decimal::from(10)));
    assert_eq!(mid.best_ask, Some(Decimal::from(11)));

    // More deltas after healthy still apply (mailbox drain / live path).
    actor.wire(BookWireMsg::Delta(delta_single(12, 103, "10", "11")));
    let end = actor.view();
    assert_eq!(end.health, BookHealth::Healthy);
    assert_eq!(end.applied_delta_count, 3);
    assert_eq!(end.cursor, Some(SequenceCursor::Single { current: 103 }));
    assert_eq!(end.best_bid, Some(Decimal::from(10)));
    assert_eq!(
        end.generation.0, 0,
        "lossless path must not bump generation"
    );
}

#[tokio::test]
async fn drop_deltas_not_after_snapshot_cursor() {
    let mut actor = sequenced_actor();

    // Buffered deltas at or before snapshot tip must be discarded.
    actor.wire(BookWireMsg::Delta(delta_single(1, 98, "1", "2")));
    actor.wire(BookWireMsg::Delta(delta_single(2, 100, "1", "2")));
    actor.wire(BookWireMsg::Delta(delta_single(3, 101, "5", "6")));

    actor.wire(BookWireMsg::Snapshot(snapshot_single(4, 100, "3", "4")));
    let v = actor.view();
    assert_eq!(v.health, BookHealth::Healthy);
    // Only cursor 101 applied after snap 100.
    assert_eq!(v.applied_delta_count, 1);
    assert_eq!(v.cursor, Some(SequenceCursor::Single { current: 101 }));
    assert_eq!(v.best_bid, Some(Decimal::from(5)));
}

#[tokio::test]
async fn buffer_overflow_forces_rebuild() {
    let mut actor = SyncBookActor::new(
        instrument("MOCK-PERP"),
        BookActorConfig {
            sequence_mode: SequenceMode::Single,
            max_buffer_msgs: 2,
            expected_schema_version: 1,
        },
        SingleSequenceContinuity,
    );

    actor.wire(BookWireMsg::Delta(delta_single(1, 1, "1", "2")));
    actor.wire(BookWireMsg::Delta(delta_single(2, 2, "1", "2")));
    // Third buffered delta exceeds max_buffer_msgs=2.
    actor.wire(BookWireMsg::Delta(delta_single(3, 3, "1", "2")));
    let v = actor.view();
    assert_eq!(v.generation.0, 1);
    assert_eq!(v.last_rebuild_reason, Some(RebuildReason::BufferOverflow));
}

#[tokio::test]
async fn schema_fail_forces_rebuild() {
    let mut actor = sequenced_actor();
    actor.wire(BookWireMsg::Snapshot(snapshot_single(1, 1, "1", "2")));
    assert_eq!(actor.health(), BookHealth::Healthy);

    actor.handle(BookActorCommand::SchemaFail);
    let v = actor.view();
    assert_eq!(v.generation.0, 1);
    assert_eq!(v.last_rebuild_reason, Some(RebuildReason::SchemaFail));
    assert_eq!(v.health, BookHealth::Buffering);
}

// ---------------------------------------------------------------------------
// Hyperliquid FullSnapshotNoSequence
// ---------------------------------------------------------------------------

#[tokio::test]
async fn hyperliquid_full_snapshot_replaces_generation() {
    let mut actor = hl_actor();
    assert_eq!(actor.generation().0, 0);

    actor.wire(BookWireMsg::Snapshot(hl_snapshot(1, "100", "101")));
    let v1 = actor.view();
    assert_eq!(v1.health, BookHealth::Healthy);
    assert_eq!(v1.generation.0, 0);
    assert_eq!(v1.local_version.0, 1);
    assert_eq!(v1.cursor, Some(SequenceCursor::FullSnapshotNoSequence));
    assert_eq!(v1.best_bid, Some(Decimal::from(100)));

    // Atomic replace under same generation (no gap concept).
    actor.wire(BookWireMsg::Snapshot(hl_snapshot(2, "110", "111")));
    let v2 = actor.view();
    assert_eq!(v2.health, BookHealth::Healthy);
    assert_eq!(v2.generation.0, 0);
    assert_eq!(v2.local_version.0, 2);
    assert_eq!(v2.best_bid, Some(Decimal::from(110)));

    // Explicit rebuild (disconnect / Invalid path) bumps generation.
    actor.handle(BookActorCommand::Rebuild);
    assert_eq!(actor.generation().0, 1);
    assert_eq!(actor.health(), BookHealth::Buffering);

    actor.wire(BookWireMsg::Snapshot(hl_snapshot(3, "120", "121")));
    let v3 = actor.view();
    assert_eq!(v3.health, BookHealth::Healthy);
    assert_eq!(v3.generation.0, 1);
    assert_eq!(v3.local_version.0, 1);
    assert_eq!(v3.best_bid, Some(Decimal::from(120)));
}

/// HL does not use sequenced deltas -- gap fixtures are not applicable.
#[tokio::test]
#[ignore = "not_applicable"]
async fn hyperliquid_delta_gap_not_applicable() {
    // Intentionally empty: FullSnapshotNoSequence has no delta gap denominator.
}

#[tokio::test]
async fn hyperliquid_ignores_delta_wire_messages() {
    let mut actor = hl_actor();
    actor.wire(BookWireMsg::Snapshot(hl_snapshot(1, "100", "101")));
    assert_eq!(actor.health(), BookHealth::Healthy);

    // Even if a delta is mis-wired, HL actor must not corrupt or gap-rebuild.
    actor.wire(BookWireMsg::Delta(DeltaMsg {
        instrument: instrument("HL-NVDA"),
        ingest_seq: IngestSeq(2),
        cursor: SequenceCursor::FullSnapshotNoSequence,
        bids: vec![lvl("1", "1")],
        asks: vec![lvl("2", "1")],
        source_event_time_ns: Some(1),
        client_receive_time_ns: 2,
        schema_version: 1,
        transport: Default::default(),
    }));
    let v = actor.view();
    assert_eq!(v.health, BookHealth::Healthy);
    assert_eq!(v.generation.0, 0);
    assert_eq!(v.applied_delta_count, 0);
    assert_eq!(v.best_bid, Some(Decimal::from(100)));
}
