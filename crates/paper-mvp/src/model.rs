use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum Venue {
    HyperliquidXyz = 0,
    LighterStandard = 1,
    Grvt = 2,
}

impl Venue {
    pub const ALL: [Self; 3] = [Self::HyperliquidXyz, Self::LighterStandard, Self::Grvt];
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum Ticker {
    Nvda = 0,
    Tsla = 1,
    Msft = 2,
    Mu = 3,
    Sndk = 4,
    Crcl = 5,
}

impl Ticker {
    pub const ALL: [Self; 6] = [
        Self::Nvda,
        Self::Tsla,
        Self::Msft,
        Self::Mu,
        Self::Sndk,
        Self::Crcl,
    ];
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct BookKey {
    pub venue: Venue,
    pub ticker: Ticker,
}

impl BookKey {
    pub const fn new(venue: Venue, ticker: Ticker) -> Self {
        Self { venue, ticker }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum CanonicalPair {
    HyperliquidXyzLighterStandard = 0,
    HyperliquidXyzGrvt = 1,
    GrvtLighterStandard = 2,
}

impl CanonicalPair {
    pub const ALL: [Self; 3] = [
        Self::HyperliquidXyzLighterStandard,
        Self::HyperliquidXyzGrvt,
        Self::GrvtLighterStandard,
    ];

    pub const fn venues(self) -> (Venue, Venue) {
        match self {
            Self::HyperliquidXyzLighterStandard => (Venue::HyperliquidXyz, Venue::LighterStandard),
            Self::HyperliquidXyzGrvt => (Venue::HyperliquidXyz, Venue::Grvt),
            Self::GrvtLighterStandard => (Venue::Grvt, Venue::LighterStandard),
        }
    }

    pub const fn affected_by(venue: Venue) -> &'static [Self] {
        match venue {
            Venue::HyperliquidXyz => &[
                Self::HyperliquidXyzLighterStandard,
                Self::HyperliquidXyzGrvt,
            ],
            Venue::LighterStandard => &[
                Self::HyperliquidXyzLighterStandard,
                Self::GrvtLighterStandard,
            ],
            Venue::Grvt => &[Self::HyperliquidXyzGrvt, Self::GrvtLighterStandard],
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ScopeKey {
    pub pair: CanonicalPair,
    pub ticker: Ticker,
}

impl ScopeKey {
    pub const fn new(pair: CanonicalPair, ticker: Ticker) -> Self {
        Self { pair, ticker }
    }
}

pub fn all_core_scopes() -> Vec<ScopeKey> {
    let mut scopes = Vec::with_capacity(Ticker::ALL.len() * CanonicalPair::ALL.len());
    for pair in CanonicalPair::ALL {
        for ticker in Ticker::ALL {
            scopes.push(ScopeKey::new(pair, ticker));
        }
    }
    scopes
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct MonotonicNs(pub u64);

impl MonotonicNs {
    pub const ZERO: Self = Self(0);

    pub const fn saturating_next(self) -> Self {
        Self(self.0.saturating_add(1))
    }

    pub const fn saturating_elapsed_since(self, earlier: Self) -> Self {
        Self(self.0.saturating_sub(earlier.0))
    }
}

pub const fn ns(value: u64) -> MonotonicNs {
    MonotonicNs(value)
}

/// The paper path retains at least two actual seconds of immutable L2 views.
pub const MIN_BOOK_RETENTION: MonotonicNs = MonotonicNs(2_000_000_000);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum FxPair {
    UsdtUsd = 0,
    UsdcUsd = 1,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum FxValuationEvidence {
    Public {
        pair: FxPair,
        version: StateVersion,
        source_time: Option<MonotonicNs>,
        source_utc_ns: Option<i128>,
        admission_time: MonotonicNs,
        bid_usd_per_quote: Decimal,
        ask_usd_per_quote: Decimal,
        selected_rate_usd_per_quote: Decimal,
    },
    Parity {
        pair: FxPair,
        selected_rate_usd_per_quote: Decimal,
    },
}

struct I128Compat(i128);

impl<'de> Deserialize<'de> for I128Compat {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct Visitor;

        impl serde::de::Visitor<'_> for Visitor {
            type Value = I128Compat;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("an exact signed 128-bit integer")
            }

            fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E> {
                Ok(I128Compat(i128::from(value)))
            }

            fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E> {
                Ok(I128Compat(i128::from(value)))
            }

            fn visit_i128<E>(self, value: i128) -> Result<Self::Value, E> {
                Ok(I128Compat(value))
            }

            fn visit_u128<E>(self, value: u128) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                i128::try_from(value)
                    .map(I128Compat)
                    .map_err(|_| E::custom("unsigned integer exceeds i128"))
            }
        }

        deserializer.deserialize_any(Visitor)
    }
}

impl<'de> Deserialize<'de> for FxValuationEvidence {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct Visitor;

        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = FxValuationEvidence;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("tagged public or parity FX valuation evidence")
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                let mut mode = None;
                let mut pair = None;
                let mut version = None;
                let mut source_time = None;
                let mut source_utc_ns = None;
                let mut admission_time = None;
                let mut bid = None;
                let mut ask = None;
                let mut selected = None;
                while let Some(field) = map.next_key::<String>()? {
                    match field.as_str() {
                        "mode" => mode = Some(map.next_value::<String>()?),
                        "pair" => pair = Some(map.next_value::<FxPair>()?),
                        "version" => version = Some(map.next_value::<StateVersion>()?),
                        "source_time" => source_time = map.next_value::<Option<MonotonicNs>>()?,
                        "source_utc_ns" => {
                            source_utc_ns =
                                map.next_value::<Option<I128Compat>>()?.map(|value| value.0)
                        }
                        "admission_time" => admission_time = Some(map.next_value::<MonotonicNs>()?),
                        "bid_usd_per_quote" => bid = Some(map.next_value::<Decimal>()?),
                        "ask_usd_per_quote" => ask = Some(map.next_value::<Decimal>()?),
                        "selected_rate_usd_per_quote" => {
                            selected = Some(map.next_value::<Decimal>()?)
                        }
                        _ => {
                            let _: serde::de::IgnoredAny = map.next_value()?;
                        }
                    }
                }
                let pair = pair.ok_or_else(|| serde::de::Error::missing_field("pair"))?;
                let selected_rate_usd_per_quote = selected.ok_or_else(|| {
                    serde::de::Error::missing_field("selected_rate_usd_per_quote")
                })?;
                match mode.as_deref() {
                    Some("public") => Ok(FxValuationEvidence::Public {
                        pair,
                        version: version
                            .ok_or_else(|| serde::de::Error::missing_field("version"))?,
                        source_time,
                        source_utc_ns,
                        admission_time: admission_time
                            .ok_or_else(|| serde::de::Error::missing_field("admission_time"))?,
                        bid_usd_per_quote: bid
                            .ok_or_else(|| serde::de::Error::missing_field("bid_usd_per_quote"))?,
                        ask_usd_per_quote: ask
                            .ok_or_else(|| serde::de::Error::missing_field("ask_usd_per_quote"))?,
                        selected_rate_usd_per_quote,
                    }),
                    Some("parity") => Ok(FxValuationEvidence::Parity {
                        pair,
                        selected_rate_usd_per_quote,
                    }),
                    Some(_) => Err(serde::de::Error::unknown_variant(
                        mode.as_deref().unwrap_or_default(),
                        &["public", "parity"],
                    )),
                    None => Err(serde::de::Error::missing_field("mode")),
                }
            }
        }

        deserializer.deserialize_map(Visitor)
    }
}

impl FxValuationEvidence {
    pub fn validate(&self) -> Result<(), &'static str> {
        match self {
            Self::Public {
                version,
                bid_usd_per_quote,
                ask_usd_per_quote,
                selected_rate_usd_per_quote,
                ..
            } if version.0 == 0
                || *bid_usd_per_quote <= Decimal::ZERO
                || *ask_usd_per_quote < *bid_usd_per_quote
                || (*selected_rate_usd_per_quote != *bid_usd_per_quote
                    && *selected_rate_usd_per_quote != *ask_usd_per_quote) =>
            {
                Err("public FX valuation evidence is invalid")
            }
            Self::Parity {
                selected_rate_usd_per_quote,
                ..
            } if *selected_rate_usd_per_quote != Decimal::ONE => {
                Err("parity FX valuation evidence rate must equal one")
            }
            _ => Ok(()),
        }
    }

    pub const fn pair(&self) -> FxPair {
        match self {
            Self::Public { pair, .. } | Self::Parity { pair, .. } => *pair,
        }
    }

    pub const fn version(&self) -> Option<StateVersion> {
        match self {
            Self::Public { version, .. } => Some(*version),
            Self::Parity { .. } => None,
        }
    }

    pub const fn selected_rate_usd_per_quote(&self) -> Decimal {
        match self {
            Self::Public {
                selected_rate_usd_per_quote,
                ..
            }
            | Self::Parity {
                selected_rate_usd_per_quote,
                ..
            } => *selected_rate_usd_per_quote,
        }
    }

    pub const fn mode_str(&self) -> &'static str {
        match self {
            Self::Public { .. } => "public_fx",
            Self::Parity { .. } => "parity",
        }
    }

    pub const fn public_bid_ask(&self) -> Option<(Decimal, Decimal)> {
        match self {
            Self::Public {
                bid_usd_per_quote,
                ask_usd_per_quote,
                ..
            } => Some((*bid_usd_per_quote, *ask_usd_per_quote)),
            Self::Parity { .. } => None,
        }
    }

    pub const fn admission_time(&self) -> Option<MonotonicNs> {
        match self {
            Self::Public { admission_time, .. } => Some(*admission_time),
            Self::Parity { .. } => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum TrustKey {
    Book(BookKey),
    Fx(FxPair),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct StateVersion(pub u64);

impl StateVersion {
    pub const ZERO: Self = Self(0);
}

/// Sequenced semantic trust state. `usable = false` is authoritative and revokes
/// previously usable data at and after its economic time.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct TrustState {
    pub version: StateVersion,
    pub usable: bool,
}

impl TrustState {
    pub const fn usable(version: StateVersion) -> Self {
        Self {
            version,
            usable: true,
        }
    }

    pub const fn unusable(version: StateVersion) -> Self {
        Self {
            version,
            usable: false,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct BookVersion(pub u64);

impl BookVersion {
    pub const ZERO: Self = Self(0);
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Level {
    pub price: Decimal,
    pub quantity: Decimal,
}

impl Level {
    pub fn new(price: Decimal, quantity: Decimal) -> Self {
        Self { price, quantity }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Health {
    Healthy,
    Gap,
    Rebuilding,
    NoSnapshot,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum BookUpdateKind {
    Snapshot,
    Delta,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BookUpdate {
    pub kind: BookUpdateKind,
    pub generation: u64,
    pub cursor: u64,
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
    pub source_time: Option<MonotonicNs>,
    pub source_utc_ns: Option<i128>,
}

impl BookUpdate {
    pub fn snapshot(generation: u64, cursor: u64, bids: Vec<Level>, asks: Vec<Level>) -> Self {
        Self {
            kind: BookUpdateKind::Snapshot,
            generation,
            cursor,
            bids,
            asks,
            source_time: None,
            source_utc_ns: None,
        }
    }

    pub fn delta(generation: u64, cursor: u64, bids: Vec<Level>, asks: Vec<Level>) -> Self {
        Self {
            kind: BookUpdateKind::Delta,
            generation,
            cursor,
            bids,
            asks,
            source_time: None,
            source_utc_ns: None,
        }
    }

    pub const fn kind(&self) -> BookUpdateKind {
        self.kind
    }

    pub fn with_source_time(mut self, source_time: MonotonicNs) -> Self {
        self.source_utc_ns = Some(i128::from(source_time.0));
        self.source_time = Some(source_time);
        self
    }

    pub fn with_source_times(mut self, source_utc_ns: i128, source_time: MonotonicNs) -> Self {
        self.source_utc_ns = Some(source_utc_ns);
        self.source_time = Some(source_time);
        self
    }
}

pub fn snapshot(bids: Vec<Level>, asks: Vec<Level>) -> BookUpdate {
    BookUpdate::snapshot(0, 0, bids, asks)
}

pub fn absolute_delta(bids: Vec<Level>, asks: Vec<Level>) -> BookUpdate {
    BookUpdate::delta(0, 1, bids, asks)
}
