use domain::ids::HoldId;
use thiserror::Error;

/// Errors raised by ledger operations.
#[derive(Debug, Error)]
pub enum LedgerError {
    #[error("insufficient funds")]
    InsufficientFunds,
    #[error("invalid amount: {0}")]
    InvalidAmount(String),
    #[error("account not found: {0}")]
    AccountNotFound(String),
    #[error("hold not found or not active: {0}")]
    HoldNotFound(HoldId),
    #[error("unbalanced transaction: postings must net to zero per asset")]
    Unbalanced,
    #[error("database error: {0}")]
    Db(#[from] sqlx::Error),
}
