use std::fmt;
use std::str::FromStr;

use bigdecimal::BigDecimal;
use serde::{Deserialize, Serialize};

use crate::error::DomainError;

/// Exact monetary / asset amount.
///
/// Always use this instead of `f64` for money or crypto quantities — see the
/// ledger tests for examples of per-asset balancing.
#[derive(Debug, Clone, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Money(BigDecimal);

impl Money {
    pub fn new(value: BigDecimal) -> Self {
        Self(value)
    }

    pub fn zero() -> Self {
        Self(BigDecimal::from(0))
    }

    /// Parse an exact decimal from a string (e.g. `"123.45"`), trimming whitespace.
    pub fn parse(input: &str) -> Result<Self, DomainError> {
        BigDecimal::from_str(input.trim())
            .map(Self)
            .map_err(|e| DomainError::Money(format!("invalid amount '{input}': {e}")))
    }

    pub fn value(&self) -> &BigDecimal {
        &self.0
    }

    pub fn into_inner(self) -> BigDecimal {
        self.0
    }

    pub fn is_zero(&self) -> bool {
        self.0 == 0
    }

    pub fn is_positive(&self) -> bool {
        self.0 > 0
    }

    /// Round to a fixed number of decimal places (for wire/display).
    pub fn with_scale(&self, scale: i64) -> Self {
        Self(self.0.with_scale(scale))
    }
}

impl fmt::Display for Money {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl From<BigDecimal> for Money {
    fn from(value: BigDecimal) -> Self {
        Self(value)
    }
}

#[cfg(test)]
mod tests {
    use super::Money;

    #[test]
    fn parses_and_renders_exact_decimal() {
        let m = Money::parse(" 1234.56 ").expect("valid amount");
        assert_eq!(m.to_string(), "1234.56");
        assert!(m.is_positive());
        assert!(!m.is_zero());
    }

    #[test]
    fn rejects_invalid_amount() {
        assert!(Money::parse("not-a-number").is_err());
    }

    #[test]
    fn zero_is_zero() {
        assert!(Money::zero().is_zero());
    }

    #[test]
    fn scaled_zero_is_zero() {
        // "0.00" carries scale 2 but is numerically zero; integer-literal
        // comparison must treat it as zero and not positive.
        let z = Money::parse("0.00").expect("valid amount");
        assert!(z.is_zero());
        assert!(!z.is_positive());
    }
}
