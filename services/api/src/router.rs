use axum::routing::{get, post};
use axum::{Router, middleware};
use tower_http::trace::TraceLayer;

use crate::auth::require_api_key;
use crate::handlers;
use crate::state::AppState;

/// Builds the HTTP router.
///
/// - `GET /healthz` is public (liveness/readiness).
/// - Everything under `/v1` requires the static API key.
pub fn build_router(state: AppState) -> Router {
    let v1 = Router::new()
        .route("/quotes", post(handlers::create_quote))
        .route("/orders", post(handlers::create_order))
        .route("/orders/{id}", get(handlers::get_order))
        .route("/balances", get(handlers::get_balances))
        .route("/funding", post(handlers::create_funding))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            require_api_key,
        ));

    Router::new()
        .route("/healthz", get(handlers::healthz))
        .nest("/v1", v1)
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}
