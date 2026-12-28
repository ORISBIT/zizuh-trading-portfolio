use axum::extract::{Request, State};
use axum::http::HeaderMap;
use axum::middleware::Next;
use axum::response::Response;

use crate::error::ApiError;
use crate::state::AppState;

const API_KEY_HEADER: &str = "x-api-key";

/// MVP auth: validate a single static API key and pin the request to the fixed
/// tenant. Phase 2 replaces this with hashed per-tenant API keys (and Clerk JWT
/// for the dashboard).
pub async fn require_api_key(
    State(state): State<AppState>,
    headers: HeaderMap,
    request: Request,
    next: Next,
) -> Result<Response, ApiError> {
    let provided = headers
        .get(API_KEY_HEADER)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();

    if provided.is_empty() || provided != state.config.api_key {
        return Err(ApiError::Unauthorized);
    }

    Ok(next.run(request).await)
}
