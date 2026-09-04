//! Domain time types (ingest sequencing helpers live in `ids`).

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// Wall-clock UTC timestamp used for reporting windows and health ages.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct UtcTimestamp(pub DateTime<Utc>);

impl UtcTimestamp {
    pub fn now() -> Self {
        Self(Utc::now())
    }

    pub fn from_datetime(dt: DateTime<Utc>) -> Self {
        Self(dt)
    }

    pub fn as_datetime(self) -> DateTime<Utc> {
        self.0
    }
}

/// Monotonic client receive time in nanoseconds (not wall clock).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ReceiveTimeNs(pub u64);

impl ReceiveTimeNs {
    pub fn as_u64(self) -> u64 {
        self.0
    }
}
