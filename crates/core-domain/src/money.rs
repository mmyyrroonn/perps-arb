//! Money and target-bucket types. All amounts use `rust_decimal::Decimal` (no f64).

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// Re-export workspace Decimal for call sites that depend only on core-domain.
pub use rust_decimal::Decimal as DomainDecimal;

/// Fixed USD notional buckets used for sizing, cohorts, and lifecycle keys.
///
/// Sort order follows discriminant values: 1k < 5k < 10k < 50k.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(u32)]
pub enum TargetBucketUsd {
    U1k = 1000,
    U5k = 5000,
    U10k = 10000,
    U50k = 50000,
}

impl TargetBucketUsd {
    /// Numeric USD face value of the bucket.
    pub const fn as_u32(self) -> u32 {
        self as u32
    }

    /// Bucket face value as `Decimal`.
    pub fn as_decimal(self) -> Decimal {
        Decimal::from(self as u32)
    }

    /// All buckets in ascending notional order.
    pub const fn all() -> [TargetBucketUsd; 4] {
        [
            TargetBucketUsd::U1k,
            TargetBucketUsd::U5k,
            TargetBucketUsd::U10k,
            TargetBucketUsd::U50k,
        ]
    }

    /// Parse a raw USD integer into a known bucket (fail-closed).
    pub fn try_from_u32(v: u32) -> Option<Self> {
        match v {
            1000 => Some(Self::U1k),
            5000 => Some(Self::U5k),
            10000 => Some(Self::U10k),
            50000 => Some(Self::U50k),
            _ => None,
        }
    }
}
