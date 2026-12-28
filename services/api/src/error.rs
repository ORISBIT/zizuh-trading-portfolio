use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use domain::error::DomainError;
use ledger::LedgerError;
use serde::Serialize;
use thiserror::Error;

/// Public API error. Serializes to a stable `{ "error": { code, message } }`
/// envelope. Phase 1 adds an `x-request-id` correlation header (tower-http) and
/// echoes it in the error body.
#[derive(Debug, Error)]
pub enum ApiError {
    #[error("{0}")]
    BadRequest(String),
    #[error("unauthorized")]
    Unauthorized,
    #[error("{0}")]
    NotFound(String),
    #[allow(dead_code)]
    #[error("not implemented")]
    NotImplemented,
    #[error("{0}")]
    Internal(String),
}

#[derive(Serialize)]
struct ErrorBody {
    error: ErrorDetail,
}

#[derive(Serialize)]
struct ErrorDetail {
    code: String,
    message: String,
}

impl ApiError {
    fn parts(&self) -> (StatusCode, &'static str) {
        match self {
            Self::BadRequest(_) => (StatusCode::BAD_REQUEST, "bad_request"),
            Self::Unauthorized => (StatusCode::UNAUTHORIZED, "unauthorized"),
            Self::NotFound(_) => (StatusCode::NOT_FOUND, "not_found"),
            Self::NotImplemented => (StatusCode::NOT_IMPLEMENTED, "not_implemented"),
            Self::Internal(_) => (StatusCode::INTERNAL_SERVER_ERROR, "internal"),
        }
    }
}

impl From<LedgerError> for ApiError {
    fn from(err: LedgerError) -> Self {
        match err {
            LedgerError::InsufficientFunds => Self::BadRequest("insufficient funds".to_string()),
            LedgerError::InvalidAmount(msg) => Self::BadRequest(msg),
            LedgerError::AccountNotFound(what) => {
                Self::NotFound(format!("account not found: {what}"))
            }
            LedgerError::HoldNotFound(id) => Self::NotFound(format!("hold not found: {id}")),
            LedgerError::Unbalanced => Self::Internal("unbalanced ledger transaction".to_string()),
            LedgerError::Db(e) => {
                tracing::error!(error = %e, "ledger database error");
                Self::Internal("internal error".to_string())
            }
        }
    }
}

impl From<sqlx::Error> for ApiError {
    fn from(err: sqlx::Error) -> Self {
        tracing::error!(error = %err, "database error");
        Self::Internal("database error".to_string())
    }
}

impl From<DomainError> for ApiError {
    fn from(err: DomainError) -> Self {
        match err {
            DomainError::Money(msg) | DomainError::Validation(msg) | DomainError::Conflict(msg) => {
                Self::BadRequest(msg)
            }
            DomainError::NotFound(msg) => Self::NotFound(msg),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, code) = self.parts();
        let body = Json(ErrorBody {
            error: ErrorDetail {
                code: code.to_string(),
                message: self.to_string(),
            },
        });
        (status, body).into_response()
    }
}
