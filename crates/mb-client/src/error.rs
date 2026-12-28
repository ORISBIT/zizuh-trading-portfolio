use reqwest::StatusCode;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum MercadoBitcoinClientError {
    #[error("invalid mercado bitcoin client configuration: {0}")]
    Config(String),
    #[error("upstream request timed out")]
    Timeout,
    #[error("upstream transport error: {0}")]
    Transport(String),
    #[error("invalid request to mercado bitcoin: {0}")]
    BadRequest(String),
    #[error("mercado bitcoin token is unauthorized")]
    Unauthorized,
    #[error("mercado bitcoin rate limit reached")]
    TooManyRequests,
    #[error("mercado bitcoin upstream server error ({status}): {body}")]
    UpstreamServer { status: u16, body: String },
    #[error("unexpected mercado bitcoin status ({status}): {body}")]
    UpstreamUnexpected { status: u16, body: String },
    #[error("failed to parse mercado bitcoin response: {0}")]
    Parse(String),
    #[error("asset fee not found for requested filter")]
    NotFound,
    #[error("internal client error: {0}")]
    Internal(String),
}

pub fn map_upstream_status(status: StatusCode, body: String) -> MercadoBitcoinClientError {
    match status {
        StatusCode::BAD_REQUEST => MercadoBitcoinClientError::BadRequest(body),
        StatusCode::UNAUTHORIZED => MercadoBitcoinClientError::Unauthorized,
        StatusCode::TOO_MANY_REQUESTS => MercadoBitcoinClientError::TooManyRequests,
        s if s.is_server_error() => MercadoBitcoinClientError::UpstreamServer {
            status: s.as_u16(),
            body,
        },
        s => MercadoBitcoinClientError::UpstreamUnexpected {
            status: s.as_u16(),
            body,
        },
    }
}
