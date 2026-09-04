use std::collections::{HashMap, HashSet};

use anyhow::{bail, Result};
use venue_api::{BookWireMsg, TransportObservation};

type AliasKey = (String, String);

/// Run-local registry for the semantic boundary between venue-native routing
/// identifiers and M0 canonical tickers.
#[derive(Clone, Debug, Default)]
pub struct CanonicalInstrumentAliases {
    aliases: HashMap<AliasKey, String>,
    ambiguous: HashSet<AliasKey>,
}

impl CanonicalInstrumentAliases {
    /// Register one discovery/wiring result.
    ///
    /// Once the same venue-native alias is associated with two tickers, the
    /// key remains ambiguous and cannot resolve for the rest of the run.
    pub fn register(
        &mut self,
        venue_code: &str,
        canonical_ticker: &str,
        native_symbol: &str,
    ) -> Result<()> {
        if venue_code.is_empty() || canonical_ticker.is_empty() || native_symbol.is_empty() {
            bail!("venue, canonical ticker, and native symbol must be non-empty");
        }
        let key = (venue_code.to_string(), native_symbol.to_string());
        if self.ambiguous.contains(&key) {
            bail!(
                "ambiguous native alias venue={} native={}",
                venue_code,
                native_symbol
            );
        }
        match self.aliases.get(&key) {
            Some(existing) if existing == canonical_ticker => Ok(()),
            Some(existing) => {
                let existing = existing.clone();
                self.aliases.remove(&key);
                self.ambiguous.insert(key);
                bail!(
                    "native alias collision venue={} native={} canonical={} other={}",
                    venue_code,
                    native_symbol,
                    existing,
                    canonical_ticker
                );
            }
            None => {
                self.aliases.insert(key, canonical_ticker.to_string());
                Ok(())
            }
        }
    }

    pub fn canonical_ticker(&self, venue_code: &str, native_symbol: &str) -> Option<&str> {
        let key = (venue_code.to_string(), native_symbol.to_string());
        if self.ambiguous.contains(&key) {
            return None;
        }
        self.aliases.get(&key).map(String::as_str)
    }

    /// Clone a native adapter message and rewrite only its semantic instrument
    /// field. The caller retains the original message for BookActor routing.
    pub fn canonicalize_book_wire(
        &self,
        venue_code: &str,
        msg: &BookWireMsg,
    ) -> Option<BookWireMsg> {
        let native = match msg {
            BookWireMsg::Snapshot(s) => s.instrument.native_symbol.as_str(),
            BookWireMsg::Delta(d) => d.instrument.native_symbol.as_str(),
        };
        let canonical = self.canonical_ticker(venue_code, native)?.to_string();
        let mut copy = msg.clone();
        match &mut copy {
            BookWireMsg::Snapshot(s) => s.instrument.native_symbol = canonical,
            BookWireMsg::Delta(d) => d.instrument.native_symbol = canonical,
        }
        Some(copy)
    }

    /// Normalize an instrument-bearing audit observation. Connection-level
    /// observations have no instrument identity and pass through unchanged.
    pub fn canonicalize_observation(
        &self,
        obs: &TransportObservation,
    ) -> Option<TransportObservation> {
        let Some(native) = obs.instrument.as_deref() else {
            return Some(obs.clone());
        };
        let canonical = self.canonical_ticker(&obs.venue_code, native)?.to_string();
        let mut copy = obs.clone();
        copy.instrument = Some(canonical);
        Some(copy)
    }
}

#[cfg(test)]
mod tests {
    use super::CanonicalInstrumentAliases;
    use core_domain::{BookSideLevel, IngestSeq, VenueId};
    use rust_decimal_macros::dec;
    use venue_api::{
        BookTransportMeta, BookWireMsg, ConnectionRole, SequenceCursor, SnapshotMsg,
        TransportEventKind, TransportObservation, VenueInstrumentId,
    };

    fn snapshot(venue: &str, native_symbol: &str) -> BookWireMsg {
        BookWireMsg::Snapshot(SnapshotMsg {
            instrument: VenueInstrumentId::new(VenueId::from_str(venue), native_symbol),
            ingest_seq: IngestSeq(0),
            cursor: SequenceCursor::Single { current: 1 },
            bids: vec![BookSideLevel {
                unit_price_usd: dec!(100),
                canonical_qty: dec!(1),
            }],
            asks: vec![BookSideLevel {
                unit_price_usd: dec!(101),
                canonical_qty: dec!(1),
            }],
            source_event_time_ns: Some(1_000),
            client_receive_time_ns: 1_100,
            schema_version: 3,
            transport: BookTransportMeta::default(),
        })
    }

    fn native_symbol(msg: &BookWireMsg) -> &str {
        match msg {
            BookWireMsg::Snapshot(s) => &s.instrument.native_symbol,
            BookWireMsg::Delta(d) => &d.instrument.native_symbol,
        }
    }

    #[test]
    fn instrument_identity_resolves_registered_native_aliases_exactly() {
        let mut aliases = CanonicalInstrumentAliases::default();
        aliases.register("lighter_standard", "NVDA", "101").unwrap();
        aliases.register("grvt", "NVDA", "NVDA_USDT_Perp").unwrap();
        aliases
            .register("hyperliquid_xyz", "NVDA", "xyz:NVDA")
            .unwrap();

        assert_eq!(
            aliases.canonical_ticker("lighter_standard", "101"),
            Some("NVDA")
        );
        assert_eq!(
            aliases.canonical_ticker("grvt", "NVDA_USDT_Perp"),
            Some("NVDA")
        );
        assert_eq!(
            aliases.canonical_ticker("hyperliquid_xyz", "xyz:NVDA"),
            Some("NVDA")
        );
        assert_eq!(aliases.canonical_ticker("grvt", "nvda_usdt_perp"), None);
    }

    #[test]
    fn instrument_identity_unknown_and_ambiguous_aliases_fail_closed() {
        let mut aliases = CanonicalInstrumentAliases::default();
        assert_eq!(aliases.canonical_ticker("lighter_standard", "404"), None);

        aliases.register("lighter_standard", "NVDA", "101").unwrap();
        assert!(aliases.register("lighter_standard", "TSLA", "101").is_err());
        assert_eq!(
            aliases.canonical_ticker("lighter_standard", "101"),
            None,
            "an alias observed for two tickers must not retain the first mapping"
        );
    }

    #[test]
    fn instrument_identity_canonicalizes_durable_wire_copy_only() {
        let cases = [
            ("lighter_standard", "101"),
            ("grvt", "NVDA_USDT_Perp"),
            ("hyperliquid_xyz", "xyz:NVDA"),
        ];
        let mut aliases = CanonicalInstrumentAliases::default();
        for (venue, native) in cases {
            aliases.register(venue, "NVDA", native).unwrap();
            let actor_message = snapshot(venue, native);
            let durable = aliases
                .canonicalize_book_wire(venue, &actor_message)
                .expect("registered native alias");

            assert_eq!(native_symbol(&actor_message), native);
            assert_eq!(native_symbol(&durable), "NVDA");
        }
    }

    #[test]
    fn instrument_identity_normalizes_instrument_observations_and_keeps_connection_events() {
        let mut aliases = CanonicalInstrumentAliases::default();
        aliases.register("lighter_standard", "NVDA", "101").unwrap();
        let connection = TransportObservation {
            venue_code: "lighter_standard".into(),
            instrument: None,
            connection_id: "lighter-primary-1".into(),
            role: ConnectionRole::Primary,
            generation: 1,
            kind: TransportEventKind::Connected,
            source_event_time_ns: None,
            cursor: None,
            receive: None,
            parse_done_monotonic_ns: None,
            raw_len: None,
            raw_blake3: None,
            detail_code: None,
        };
        assert_eq!(
            aliases.canonicalize_observation(&connection),
            Some(connection.clone())
        );

        let mut frame = connection;
        frame.instrument = Some("101".into());
        frame.kind = TransportEventKind::DataFrameReceived;
        let canonical = aliases
            .canonicalize_observation(&frame)
            .expect("registered alias");
        assert_eq!(canonical.instrument.as_deref(), Some("NVDA"));

        frame.instrument = Some("404".into());
        assert_eq!(aliases.canonicalize_observation(&frame), None);
    }
}
