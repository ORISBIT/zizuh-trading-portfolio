use thiserror::Error;

/// Errors raised by pure domain logic (no I/O).
#[derive(Debug, Error)]
pub enum DomainError {
    #[error("money error: {0}")]
    Money(String),
    #[error("validation error: {0}")]
    Validation(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("conflict: {0}")]
    Conflict(String),
}
