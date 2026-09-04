//! Order-book envelope types (sizing lives in a later module).

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// Opaque book generation assigned by the adapter / book actor on reconnect or reset.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct BookGeneration(pub u64);

/// Local monotonic version within a book generation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct LocalBookVersion(pub u64);

/// One L2 price level in USD unit price and canonical quantity.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BookSideLevel {
    pub unit_price_usd: Decimal,
    pub canonical_qty: Decimal,
}
