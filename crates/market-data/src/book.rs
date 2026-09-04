//! Local order book owned exclusively by the book actor.

use std::collections::BTreeMap;

use core_domain::{BookGeneration, BookSideLevel, IngestSeq, LocalBookVersion};
use rust_decimal::Decimal;
use venue_api::{SequenceCursor, VenueInstrumentId};

/// Actor-owned L2 book (only the actor mutates this).
#[derive(Clone, Debug)]
pub struct LocalBook {
    pub instrument: VenueInstrumentId,
    pub generation: BookGeneration,
    pub local_version: LocalBookVersion,
    pub cursor: Option<SequenceCursor>,
    pub last_ingest_seq: Option<IngestSeq>,
    pub source_event_time_ns: Option<i128>,
    pub client_receive_time_ns: Option<i128>,
    /// Bid price ascending; iterate rev for best bid.
    bids: BTreeMap<Decimal, Decimal>,
    asks: BTreeMap<Decimal, Decimal>,
}

impl LocalBook {
    pub fn new(instrument: VenueInstrumentId) -> Self {
        Self {
            instrument,
            generation: BookGeneration(0),
            local_version: LocalBookVersion(0),
            cursor: None,
            last_ingest_seq: None,
            source_event_time_ns: None,
            client_receive_time_ns: None,
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
        }
    }

    pub fn generation(&self) -> BookGeneration {
        self.generation
    }

    pub fn local_version(&self) -> LocalBookVersion {
        self.local_version
    }

    pub fn cursor(&self) -> Option<SequenceCursor> {
        self.cursor
    }

    /// Best bid / ask unit prices (if any).
    pub fn top(&self) -> (Option<Decimal>, Option<Decimal>) {
        let best_bid = self.bids.iter().next_back().map(|(p, _)| *p);
        let best_ask = self.asks.iter().next().map(|(p, _)| *p);
        (best_bid, best_ask)
    }

    pub fn bid_levels(&self) -> Vec<BookSideLevel> {
        self.bids
            .iter()
            .rev()
            .map(|(p, q)| BookSideLevel {
                unit_price_usd: *p,
                canonical_qty: *q,
            })
            .collect()
    }

    pub fn ask_levels(&self) -> Vec<BookSideLevel> {
        self.asks
            .iter()
            .map(|(p, q)| BookSideLevel {
                unit_price_usd: *p,
                canonical_qty: *q,
            })
            .collect()
    }

    fn note_ingest(&mut self, ingest_seq: IngestSeq) {
        self.last_ingest_seq = Some(match self.last_ingest_seq {
            Some(prev) if prev.0 > ingest_seq.0 => prev,
            _ => ingest_seq,
        });
    }

    /// Bump generation and clear depth (rebuild start).
    pub fn bump_generation_and_clear(&mut self) {
        self.generation = BookGeneration(self.generation.0.saturating_add(1));
        self.local_version = LocalBookVersion(0);
        self.cursor = None;
        self.last_ingest_seq = None;
        self.source_event_time_ns = None;
        self.client_receive_time_ns = None;
        self.bids.clear();
        self.asks.clear();
    }

    /// Replace entire book from a snapshot (atomic).
    pub fn apply_snapshot(
        &mut self,
        cursor: SequenceCursor,
        bids: &[BookSideLevel],
        asks: &[BookSideLevel],
        ingest_seq: IngestSeq,
        source_event_time_ns: Option<i128>,
        client_receive_time_ns: i128,
    ) {
        self.bids.clear();
        self.asks.clear();
        for lvl in bids {
            if !lvl.canonical_qty.is_zero() {
                self.bids.insert(lvl.unit_price_usd, lvl.canonical_qty);
            }
        }
        for lvl in asks {
            if !lvl.canonical_qty.is_zero() {
                self.asks.insert(lvl.unit_price_usd, lvl.canonical_qty);
            }
        }
        self.cursor = Some(cursor);
        self.note_ingest(ingest_seq);
        self.source_event_time_ns = source_event_time_ns;
        self.client_receive_time_ns = Some(client_receive_time_ns);
        self.local_version = LocalBookVersion(self.local_version.0.saturating_add(1));
    }

    /// Apply absolute level updates (qty 0 deletes).
    pub fn apply_delta(
        &mut self,
        cursor: SequenceCursor,
        bids: &[BookSideLevel],
        asks: &[BookSideLevel],
        ingest_seq: IngestSeq,
        source_event_time_ns: Option<i128>,
        client_receive_time_ns: i128,
    ) {
        for lvl in bids {
            if lvl.canonical_qty.is_zero() {
                self.bids.remove(&lvl.unit_price_usd);
            } else {
                self.bids.insert(lvl.unit_price_usd, lvl.canonical_qty);
            }
        }
        for lvl in asks {
            if lvl.canonical_qty.is_zero() {
                self.asks.remove(&lvl.unit_price_usd);
            } else {
                self.asks.insert(lvl.unit_price_usd, lvl.canonical_qty);
            }
        }
        self.cursor = Some(cursor);
        self.note_ingest(ingest_seq);
        if source_event_time_ns.is_some() {
            self.source_event_time_ns = source_event_time_ns;
        }
        self.client_receive_time_ns = Some(client_receive_time_ns);
        self.local_version = LocalBookVersion(self.local_version.0.saturating_add(1));
    }
}
