//! Domain-level fail-closed errors.

use thiserror::Error;

/// Errors that must stop strict opportunity generation (fail closed).
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum DomainError {
    #[error("normalization invariant violation: {0}")]
    NormalizationInvariantViolation(&'static str),

    #[error("determinism violation: same key, different payload")]
    DeterminismViolation,

    #[error("invalid domain value: {0}")]
    InvalidValue(&'static str),

    #[error("unpriced: required market or FX data unavailable")]
    Unpriced,
}

pub type DomainResult<T> = Result<T, DomainError>;
