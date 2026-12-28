use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use reqwest::{Client, StatusCode};
use serde_json::{Value, json};
use tokio::{sync::Mutex, time::sleep};
use tracing::{info, warn};

use super::{
    error::{MercadoBitcoinClientError, map_upstream_status},
    models::{
        AccountTradingFee, AssetFee, MbCancelAllOpenOrdersQuery, MbListOrdersQuery,
        MbSymbolOrdersQuery, OAuthTokenResponse, OrderBook, OrderType, PlaceOrderRequest,
        PlaceOrderResponse, WithdrawRawResponse,
    },
};

const MIN_REQUEST_INTERVAL: Duration = Duration::from_secs(1);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const TOKEN_EXPIRATION_BUFFER_SECONDS: u64 = 10;

#[derive(Clone)]
pub struct MercadoBitcoinClient {
    http: Client,
    base_url: Arc<str>,
    client_id: Arc<str>,
    client_secret: Arc<str>,
    token_state: Arc<Mutex<Option<TokenState>>>,
    rate_limiter: Arc<Mutex<Option<Instant>>>,
}

#[derive(Clone)]
struct TokenState {
    access_token: String,
    expires_at: Instant,
}

impl MercadoBitcoinClient {
    pub fn new(
        base_url: impl Into<String>,
        client_id: impl Into<String>,
        client_secret: impl Into<String>,
    ) -> Result<Self, MercadoBitcoinClientError> {
        let base_url = base_url.into();
        let client_id = client_id.into();
        let client_secret = client_secret.into();

        if base_url.trim().is_empty() {
            return Err(MercadoBitcoinClientError::Config(
                "MB_API_BASE_URL cannot be empty".to_string(),
            ));
        }

        if client_id.trim().is_empty() {
            return Err(MercadoBitcoinClientError::Config(
                "MB_CLIENT_ID cannot be empty".to_string(),
            ));
        }

        if client_secret.trim().is_empty() {
            return Err(MercadoBitcoinClientError::Config(
                "MB_CLIENT_SECRET cannot be empty".to_string(),
            ));
        }

        // The public example only accepts the literal loopback origin of a test server.
        let origin = base_url.trim_end_matches('/');
        let port = origin
            .strip_prefix("http://127.0.0.1:")
            .and_then(|s| s.parse::<u16>().ok())
            .filter(|p| *p != 0);
        if port.is_none() {
            return Err(MercadoBitcoinClientError::Config(
                "this adapter only accepts local test servers".into(),
            ));
        }
        let http = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(REQUEST_TIMEOUT)
            .build()
            .map_err(|e| {
                MercadoBitcoinClientError::Config(format!(
                    "failed to initialize reqwest client: {e}"
                ))
            })?;

        let normalized_base_url = normalize_mb_base_url(&base_url);

        Ok(Self {
            http,
            base_url: Arc::from(normalized_base_url),
            client_id: Arc::from(client_id),
            client_secret: Arc::from(client_secret),
            token_state: Arc::new(Mutex::new(None)),
            rate_limiter: Arc::new(Mutex::new(None)),
        })
    }

    pub async fn get_asset_fees(
        &self,
        asset: &str,
        network: Option<&str>,
    ) -> Result<AssetFee, MercadoBitcoinClientError> {
        let normalized_asset = asset.trim().to_uppercase();
        if normalized_asset.is_empty() {
            return Err(MercadoBitcoinClientError::BadRequest(
                "asset cannot be empty".to_string(),
            ));
        }

        let url = format!("{}/api/v4/{}/fees", self.base_url, normalized_asset);
        let mut did_refresh_after_401 = false;
        let mut did_retry_5xx = false;

        loop {
            self.wait_for_rate_limit().await;
            let token = match self.ensure_valid_token(false).await {
                Ok(token) => Some(token),
                Err(err) if is_upstream_route_not_found(&err) => {
                    warn!(
                        target: "mercado_bitcoin",
                        "oauth2 token endpoint unavailable; requesting fees without bearer token"
                    );
                    None
                }
                Err(err) => return Err(err),
            };
            let request_started_at = Instant::now();

            let mut request = self.http.get(&url);
            if let Some(token) = token.as_ref() {
                request = request.bearer_auth(token);
            }
            if let Some(network) = network {
                request = request.query(&[("network", network)]);
            }

            let response = request.send().await;

            let response = match response {
                Ok(resp) => resp,
                Err(err) if err.is_timeout() => return Err(MercadoBitcoinClientError::Timeout),
                Err(err) => return Err(MercadoBitcoinClientError::Transport(err.to_string())),
            };

            let status = response.status();
            let body = response
                .text()
                .await
                .map_err(|e| MercadoBitcoinClientError::Transport(e.to_string()))?;
            let duration_ms = request_started_at.elapsed().as_millis();

            if status.is_success() {
                info!(
                    target: "mercado_bitcoin",
                    endpoint = "/api/v4/{asset}/fees",
                    asset = %normalized_asset,
                    network = %network.unwrap_or(""),
                    status = status.as_u16(),
                    duration_ms,
                    "mercado bitcoin fees fetched"
                );

                let payload: Value = serde_json::from_str(&body)
                    .map_err(|e| MercadoBitcoinClientError::Parse(e.to_string()))?;

                return AssetFee::from_upstream(&normalized_asset, network, payload);
            }

            warn!(
                target: "mercado_bitcoin",
                endpoint = "/api/v4/{asset}/fees",
                asset = %normalized_asset,
                network = %network.unwrap_or(""),
                status = status.as_u16(),
                duration_ms,
                "mercado bitcoin upstream returned non-success"
            );

            if status == StatusCode::UNAUTHORIZED && !did_refresh_after_401 {
                if token.is_none() {
                    return Err(map_upstream_status(status, body));
                }
                self.invalidate_token().await;
                let _ = self.ensure_valid_token(true).await?;
                did_refresh_after_401 = true;
                continue;
            }

            if status.is_server_error() && !did_retry_5xx {
                did_retry_5xx = true;
                continue;
            }

            return Err(map_upstream_status(status, body));
        }
    }

    pub async fn get_orderbook(
        &self,
        symbol: &str,
    ) -> Result<OrderBook, MercadoBitcoinClientError> {
        let endpoint = format!("/api/v4/{}/orderbook", symbol);
        let url = format!("{}{}", self.base_url, endpoint);
        let normalized_symbol = symbol.to_uppercase();
        let mut did_retry_5xx = false;

        loop {
            self.wait_for_rate_limit().await;
            let request_started_at = Instant::now();

            let token = match self.ensure_valid_token(false).await {
                Ok(token) => Some(token),
                Err(err) if is_upstream_route_not_found(&err) => {
                    warn!(
                        target: "mercado_bitcoin",
                        "oauth2 token endpoint unavailable; requesting orderbook without bearer token"
                    );
                    None
                }
                Err(err) => return Err(err),
            };

            let mut request = self.http.get(&url);
            if let Some(token) = token.as_ref() {
                request = request.bearer_auth(token);
            }

            let response = request.send().await;

            let response = match response {
                Ok(resp) => resp,
                Err(err) if err.is_timeout() => return Err(MercadoBitcoinClientError::Timeout),
                Err(err) => return Err(MercadoBitcoinClientError::Transport(err.to_string())),
            };

            let status = response.status();
            let body = response
                .text()
                .await
                .map_err(|e| MercadoBitcoinClientError::Transport(e.to_string()))?;
            let duration_ms = request_started_at.elapsed().as_millis();

            if status.is_success() {
                info!(
                    target: "mercado_bitcoin",
                    endpoint = "/api/v4/{symbol}/orderbook",
                    symbol = %normalized_symbol,
                    status = status.as_u16(),
                    duration_ms,
                    "mercado bitcoin orderbook fetched"
                );

                let payload: Value = serde_json::from_str(&body)
                    .map_err(|e| MercadoBitcoinClientError::Parse(e.to_string()))?;

                return OrderBook::from_upstream(&normalized_symbol, payload);
            }

            warn!(
                target: "mercado_bitcoin",
                endpoint = "/api/v4/{symbol}/orderbook",
                symbol = %normalized_symbol,
                status = status.as_u16(),
                duration_ms,
                "mercado bitcoin orderbook upstream returned non-success"
            );

            if status.is_server_error() && !did_retry_5xx {
                did_retry_5xx = true;
                continue;
            }

            return Err(map_upstream_status(status, body));
        }
    }

    pub async fn get_order(
        &self,
        account_id: &str,
        symbol: &str,
        order_id: &str,
    ) -> Result<Value, MercadoBitcoinClientError> {
        if account_id.trim().is_empty() {
            return Err(MercadoBitcoinClientError::BadRequest(
                "account_id cannot be empty".to_string(),
            ));
        }

        let normalized_symbol = symbol.trim().to_uppercase();
        if normalized_symbol.is_empty() {
            return Err(MercadoBitcoinClientError::BadRequest(
                "symbol cannot be empty".to_string(),
            ));
        }

        let normalized_order_id = order_id.trim();
        if normalized_order_id.is_empty() {
            return Err(MercadoBitcoinClientError::BadRequest(
                "order_id cannot be empty".to_string(),
            ));
        }

        let endpoint = format!(
            "/api/v4/accounts/{}/{}/orders/{}",
            account_id, normalized_symbol, normalized_order_id
        );
        let url = format!("{}{}", self.base_url, endpoint);
        let mut did_refresh_after_401 = false;
        let mut did_retry_5xx = false;

        loop {
            self.wait_for_rate_limit().await;
            let request_started_at = Instant::now();

            let token = self.ensure_valid_token(false).await?;
            let response = self.http.get(&url).bearer_auth(&token).send().await;

            let response = match response {
                Ok(resp) => resp,
                Err(err) if err.is_timeout() => return Err(MercadoBitcoinClientError::Timeout),
                Err(err) => return Err(MercadoBitcoinClientError::Transport(err.to_string())),
            };

            let status = response.status();
            let body = response
                .text()
                .await
                .map_err(|e| MercadoBitcoinClientError::Transport(e.to_string()))?;
            let duration_ms = request_started_at.elapsed().as_millis();

            if status.is_success() {
                info!(
                    target: "mercado_bitcoin",
                    endpoint = "/api/v4/accounts/{accountId}/{symbol}/orders/{orderId}",
                    account_id = %account_id,
                    symbol = %normalized_symbol,
                    order_id = %normalized_order_id,
                    status = status.as_u16(),
                    duration_ms,
                    "mercado bitcoin order fetched"
                );

                let payload: Value = serde_json::from_str(&body)
                    .map_err(|e| MercadoBitcoinClientError::Parse(e.to_string()))?;

                return Ok(payload);
            }

            warn!(
                target: "mercado_bitcoin",
                endpoint = "/api/v4/accounts/{accountId}/{symbol}/orders/{orderId}",
                account_id = %account_id,
                symbol = %normalized_symbol,
                order_id = %normalized_order_id,
                status = status.as_u16(),
                duration_ms,
                "mercado bitcoin get order upstream returned non-success"
            );

            if status == StatusCode::UNAUTHORIZED && !did_refresh_after_401 {
                self.invalidate_token().await;
                let _ = self.ensure_valid_token(true).await?;
                did_refresh_after_401 = true;
                continue;
            }

            if status.is_server_error() && !did_retry_5xx {
                did_retry_5xx = true;
                continue;
            }

            return Err(map_upstream_status(status, body));
        }
    }

    pub async fn cancel_order(
        &self,
        account_id: &str,
        symbol: &str,
        order_id: &str,
    ) -> Result<Value, MercadoBitcoinClientError> {
        if account_id.trim().is_empty() {
            return Err(MercadoBitcoinClientError::BadRequest(
                "account_id cannot be empty".to_string(),
            ));
        }

        let normalized_symbol = symbol.trim().to_uppercase();
        if normalized_symbol.is_empty() {
            return Err(MercadoBitcoinClientError::BadRequest(
                "symbol cannot be empty".to_string(),
            ));
        }

        let normalized_order_id = order_id.trim();
        if normalized_order_id.is_empty() {
            return Err(MercadoBitcoinClientError::BadRequest(
                "order_id cannot be empty".to_string(),
            ));
        }

        let endpoint = format!(
            "/api/v4/accounts/{}/{}/orders/{}",
            account_id, normalized_symbol, normalized_order_id
        );
        let url = format!("{}{}", self.base_url, endpoint);
        let mut did_refresh_after_401 = false;
        let mut did_retry_5xx = false;

        loop {
            self.wait_for_rate_limit().await;
            let request_started_at = Instant::now();

            let token = self.ensure_valid_token(false).await?;
            let response = self.http.delete(&url).bearer_auth(&token).send().await;

            let response = match response {
                Ok(resp) => resp,
                Err(err) if err.is_timeout() => return Err(MercadoBitcoinClientError::Timeout),
                Err(err) => return Err(MercadoBitcoinClientError::Transport(err.to_string())),
            };

            let status = response.status();
            let body = response
                .text()
                .await
                .map_err(|e| MercadoBitcoinClientError::Transport(e.to_string()))?;
            let duration_ms = request_started_at.elapsed().as_millis();

            if status.is_success() {
                info!(
                    target: "mercado_bitcoin",
                    endpoint = "/api/v4/accounts/{accountId}/{symbol}/orders/{orderId}",
                    account_id = %account_id,
                    symbol = %normalized_symbol,
                    order_id = %normalized_order_id,
                    status = status.as_u16(),
                    duration_ms,
                    "mercado bitcoin order cancel requested"
                );

                if body.trim().is_empty() {
                    return Ok(json!({
                        "status": "cancel_requested",
                        "orderId": normalized_order_id,
                    }));
                }

                let payload: Value = serde_json::from_str(&body)
                    .map_err(|e| MercadoBitcoinClientError::Parse(e.to_string()))?;

                return Ok(payload);
            }

            warn!(
                target: "mercado_bitcoin",
                endpoint = "/api/v4/accounts/{accountId}/{symbol}/orders/{orderId}",
                account_id = %account_id,
                symbol = %normalized_symbol,
                order_id = %normalized_order_id,
                status = status.as_u16(),
                duration_ms,
                "mercado bitcoin cancel order upstream returned non-success"
            );

            if status == StatusCode::UNAUTHORIZED && !did_refresh_after_401 {
                self.invalidate_token().await;
                let _ = self.ensure_valid_token(true).await?;
                did_refresh_after_401 = true;
                continue;
            }

            if status.is_server_error() && !did_retry_5xx {
                did_retry_5xx = true;
                continue;
            }

            return Err(map_upstream_status(status, body));
        }
    }

    pub async fn list_orders(
        &self,
        account_id: &str,
        query: &MbListOrdersQuery,
    ) -> Result<Value, MercadoBitcoinClientError> {
        if account_id.trim().is_empty() {
            return Err(MercadoBitcoinClientError::BadRequest(
                "account_id cannot be empty".to_string(),
            ));
        }

        let endpoint = format!("/api/v4/accounts/{}/orders", account_id);
        let url = format!("{}{}", self.base_url, endpoint);
        let mut did_refresh_after_401 = false;
        let mut did_retry_5xx = false;

        let mut params: Vec<(&str, String)> = Vec::new();
        if let Some(value) = query.has_executions.as_deref() {
            let trimmed = value.trim();
            if !trimmed.is_empty() {
                params.push(("has_executions", trimmed.to_string()));
            }
        }
        if let Some(value) = query.symbol.as_deref() {
            let trimmed = value.trim();
            if !trimmed.is_empty() {
                params.push(("symbol", trimmed.to_uppercase()));
            }
        }
        if let Some(value) = query.status.as_deref() {
            let trimmed = value.trim();
            if !trimmed.is_empty() {
                params.push(("status", trimmed.to_string()));
            }
        }
        if let Some(value) = query.size.as_deref() {
            let trimmed = value.trim();
            if !trimmed.is_empty() {
                params.push(("size", trimmed.to_string()));
            }
        }

        loop {
            self.wait_for_rate_limit().await;
            let request_started_at = Instant::now();

            let token = self.ensure_valid_token(false).await?;
            let mut request = self.http.get(&url).bearer_auth(&token);
            if !params.is_empty() {
                request = request.query(&params);
            }
            let response = request.send().await;

            let response = match response {
                Ok(resp) => resp,
                Err(err) if err.is_timeout() => return Err(MercadoBitcoinClientError::Timeout),
                Err(err) => return Err(MercadoBitcoinClientError::Transport(err.to_string())),
            };

            let status = response.status();
            let body = response
                .text()
                .await
                .map_err(|e| MercadoBitcoinClientError::Transport(e.to_string()))?;
            let duration_ms = request_started_at.elapsed().as_millis();

            if status.is_success() {
                info!(
                    target: "mercado_bitcoin",
                    endpoint = "/api/v4/accounts/{accountId}/orders",
                    account_id = %account_id,
                    status = status.as_u16(),
                    duration_ms,
                    "mercado bitcoin orders listed"
                );

                let payload: Value = serde_json::from_str(&body)
                    .map_err(|e| MercadoBitcoinClientError::Parse(e.to_string()))?;

                return Ok(payload);
            }

            warn!(
                target: "mercado_bitcoin",
                endpoint = "/api/v4/accounts/{accountId}/orders",
                account_id = %account_id,
                status = status.as_u16(),
                duration_ms,
                "mercado bitcoin list orders upstream returned non-success"
            );

            if status == StatusCode::UNAUTHORIZED && !did_refresh_after_401 {
                self.invalidate_token().await;
                let _ = self.ensure_valid_token(true).await?;
                did_refresh_after_401 = true;
                continue;
            }

            if status.is_server_error() && !did_retry_5xx {
                did_retry_5xx = true;
                continue;
            }

            return Err(map_upstream_status(status, body));
        }
    }

    /// Lists orders for a single symbol via the richer per-symbol endpoint
    /// (`GET /api/v4/accounts/{account}/{symbol}/orders`). Unlike the
    /// account-wide [`list_orders`](Self::list_orders), this endpoint echoes our
    /// `externalId` (camelCase) plus `avgPrice`/`executions`, so it is the
    /// preferred surface for matching MB orders back to our internal ids.
    ///
    /// Returns a single page verbatim as a [`Value`]; advancing the
    /// `id_from`/`size` cursor across pages is the caller's responsibility. This
    /// is a read-only call (no order is created, cancelled or mutated).
    pub async fn list_orders_by_symbol(
        &self,
        account_id: &str,
        symbol: &str,
        query: &MbSymbolOrdersQuery,
    ) -> Result<Value, MercadoBitcoinClientError> {
        if account_id.trim().is_empty() {
            return Err(MercadoBitcoinClientError::BadRequest(
                "account_id cannot be empty".to_string(),
            ));
        }

        let normalized_symbol = symbol.trim().to_uppercase();
        if normalized_symbol.is_empty() {
            return Err(MercadoBitcoinClientError::BadRequest(
                "symbol cannot be empty".to_string(),
            ));
        }

        let endpoint = format!(
            "/api/v4/accounts/{}/{}/orders",
            account_id, normalized_symbol
        );
        let url = format!("{}{}", self.base_url, endpoint);
        let mut did_refresh_after_401 = false;
        let mut did_retry_5xx = false;

        let mut params: Vec<(&str, String)> = Vec::new();
        if let Some(value) = query.status.as_deref() {
            let trimmed = value.trim();
            if !trimmed.is_empty() {
                params.push(("status", trimmed.to_string()));
            }
        }
        if let Some(value) = query.has_executions.as_deref() {
            let trimmed = value.trim();
            if !trimmed.is_empty() {
                params.push(("has_executions", trimmed.to_string()));
            }
        }
        if let Some(value) = query.side.as_deref() {
            let trimmed = value.trim();
            if !trimmed.is_empty() {
                params.push(("side", trimmed.to_string()));
            }
        }
        if let Some(value) = query.from.as_deref() {
            let trimmed = value.trim();
            if !trimmed.is_empty() {
                params.push(("from", trimmed.to_string()));
            }
        }
        if let Some(value) = query.to.as_deref() {
            let trimmed = value.trim();
            if !trimmed.is_empty() {
                params.push(("to", trimmed.to_string()));
            }
        }
        if let Some(value) = query.id_from.as_deref() {
            let trimmed = value.trim();
            if !trimmed.is_empty() {
                params.push(("id_from", trimmed.to_string()));
            }
        }
        if let Some(value) = query.size.as_deref() {
            let trimmed = value.trim();
            if !trimmed.is_empty() {
                params.push(("size", trimmed.to_string()));
            }
        }

        loop {
            self.wait_for_rate_limit().await;
            let request_started_at = Instant::now();

            let token = self.ensure_valid_token(false).await?;
            let mut request = self.http.get(&url).bearer_auth(&token);
            if !params.is_empty() {
                request = request.query(&params);
            }
            let response = request.send().await;

            let response = match response {
                Ok(resp) => resp,
                Err(err) if err.is_timeout() => return Err(MercadoBitcoinClientError::Timeout),
                Err(err) => return Err(MercadoBitcoinClientError::Transport(err.to_string())),
            };

            let status = response.status();
            let body = response
                .text()
                .await
                .map_err(|e| MercadoBitcoinClientError::Transport(e.to_string()))?;
            let duration_ms = request_started_at.elapsed().as_millis();

            if status.is_success() {
                info!(
                    target: "mercado_bitcoin",
                    endpoint = "/api/v4/accounts/{accountId}/{symbol}/orders",
                    account_id = %account_id,
                    symbol = %normalized_symbol,
                    status = status.as_u16(),
                    duration_ms,
                    "mercado bitcoin symbol orders listed"
                );

                let payload: Value = serde_json::from_str(&body)
                    .map_err(|e| MercadoBitcoinClientError::Parse(e.to_string()))?;

                return Ok(payload);
            }

            warn!(
                target: "mercado_bitcoin",
                endpoint = "/api/v4/accounts/{accountId}/{symbol}/orders",
                account_id = %account_id,
                symbol = %normalized_symbol,
                status = status.as_u16(),
                duration_ms,
                "mercado bitcoin list symbol orders upstream returned non-success"
            );

            if status == StatusCode::UNAUTHORIZED && !did_refresh_after_401 {
                self.invalidate_token().await;
                let _ = self.ensure_valid_token(true).await?;
                did_refresh_after_401 = true;
                continue;
            }

            if status.is_server_error() && !did_retry_5xx {
                did_retry_5xx = true;
                continue;
            }

            return Err(map_upstream_status(status, body));
        }
    }

    pub async fn cancel_all_open_orders(
        &self,
        account_id: &str,
        query: &MbCancelAllOpenOrdersQuery,
    ) -> Result<Value, MercadoBitcoinClientError> {
        if account_id.trim().is_empty() {
            return Err(MercadoBitcoinClientError::BadRequest(
                "account_id cannot be empty".to_string(),
            ));
        }

        let endpoint = format!("/api/v4/accounts/{}/cancel_all_open_orders", account_id);
        let url = format!("{}{}", self.base_url, endpoint);
        let mut did_refresh_after_401 = false;
        let mut did_retry_5xx = false;

        let mut params: Vec<(&str, String)> = Vec::new();
        if let Some(value) = query.has_executions {
            params.push(("has_executions", value.to_string()));
        }
        if let Some(value) = query.symbol.as_deref() {
            let trimmed = value.trim();
            if !trimmed.is_empty() {
                params.push(("symbol", trimmed.to_uppercase()));
            }
        }

        loop {
            self.wait_for_rate_limit().await;
            let request_started_at = Instant::now();

            let token = self.ensure_valid_token(false).await?;
            let mut request = self.http.delete(&url).bearer_auth(&token);
            if !params.is_empty() {
                request = request.query(&params);
            }
            let response = request.send().await;

            let response = match response {
                Ok(resp) => resp,
                Err(err) if err.is_timeout() => return Err(MercadoBitcoinClientError::Timeout),
                Err(err) => return Err(MercadoBitcoinClientError::Transport(err.to_string())),
            };

            let status = response.status();
            let body = response
                .text()
                .await
                .map_err(|e| MercadoBitcoinClientError::Transport(e.to_string()))?;
            let duration_ms = request_started_at.elapsed().as_millis();

            if status.is_success() {
                info!(
                    target: "mercado_bitcoin",
                    endpoint = "/api/v4/accounts/{accountId}/cancel_all_open_orders",
                    account_id = %account_id,
                    status = status.as_u16(),
                    duration_ms,
                    "mercado bitcoin cancel all open orders requested"
                );

                let payload: Value = serde_json::from_str(&body)
                    .map_err(|e| MercadoBitcoinClientError::Parse(e.to_string()))?;

                return Ok(payload);
            }

            warn!(
                target: "mercado_bitcoin",
                endpoint = "/api/v4/accounts/{accountId}/cancel_all_open_orders",
                account_id = %account_id,
                status = status.as_u16(),
                duration_ms,
                "mercado bitcoin cancel all open orders upstream returned non-success"
            );

            if status == StatusCode::UNAUTHORIZED && !did_refresh_after_401 {
                self.invalidate_token().await;
                let _ = self.ensure_valid_token(true).await?;
                did_refresh_after_401 = true;
                continue;
            }

            if status.is_server_error() && !did_retry_5xx {
                did_retry_5xx = true;
                continue;
            }

            return Err(map_upstream_status(status, body));
        }
    }

    pub async fn get_primary_account_id(&self) -> Result<String, MercadoBitcoinClientError> {
        let endpoint = "/api/v4/accounts";
        let url = format!("{}{}", self.base_url, endpoint);
        let mut did_refresh_after_401 = false;
        let mut did_retry_5xx = false;

        loop {
            self.wait_for_rate_limit().await;
            let request_started_at = Instant::now();

            let token = self.ensure_valid_token(false).await?;
            let response = self.http.get(&url).bearer_auth(&token).send().await;

            let response = match response {
                Ok(resp) => resp,
                Err(err) if err.is_timeout() => return Err(MercadoBitcoinClientError::Timeout),
                Err(err) => return Err(MercadoBitcoinClientError::Transport(err.to_string())),
            };

            let status = response.status();
            let body = response
                .text()
                .await
                .map_err(|e| MercadoBitcoinClientError::Transport(e.to_string()))?;
            let duration_ms = request_started_at.elapsed().as_millis();

            if status.is_success() {
                info!(
                    target: "mercado_bitcoin",
                    endpoint,
                    status = status.as_u16(),
                    duration_ms,
                    "mercado bitcoin accounts fetched"
                );

                let payload: Value = serde_json::from_str(&body)
                    .map_err(|e| MercadoBitcoinClientError::Parse(e.to_string()))?;

                let accounts = if let Some(items) = payload.as_array() {
                    items
                } else if let Some(items) = payload.get("data").and_then(Value::as_array) {
                    items
                } else {
                    return Err(MercadoBitcoinClientError::Parse(
                        "accounts payload must be an array".to_string(),
                    ));
                };

                for account in accounts {
                    let Some(object) = account.as_object() else {
                        continue;
                    };

                    if let Some(id) = object.get("id").and_then(Value::as_str)
                        && !id.trim().is_empty()
                    {
                        return Ok(id.to_string());
                    }

                    if let Some(id) = object.get("account_id").and_then(Value::as_str)
                        && !id.trim().is_empty()
                    {
                        return Ok(id.to_string());
                    }
                }

                return Err(MercadoBitcoinClientError::NotFound);
            }

            warn!(
                target: "mercado_bitcoin",
                endpoint,
                status = status.as_u16(),
                duration_ms,
                "mercado bitcoin accounts upstream returned non-success"
            );

            if status == StatusCode::UNAUTHORIZED && !did_refresh_after_401 {
                self.invalidate_token().await;
                let _ = self.ensure_valid_token(true).await?;
                did_refresh_after_401 = true;
                continue;
            }

            if status.is_server_error() && !did_retry_5xx {
                did_retry_5xx = true;
                continue;
            }

            return Err(map_upstream_status(status, body));
        }
    }

    pub async fn get_account_trading_fees(
        &self,
        account_id: &str,
        symbol: &str,
    ) -> Result<AccountTradingFee, MercadoBitcoinClientError> {
        let normalized_symbol = symbol.trim().to_uppercase();
        if account_id.trim().is_empty() {
            return Err(MercadoBitcoinClientError::BadRequest(
                "account_id cannot be empty".to_string(),
            ));
        }
        if normalized_symbol.is_empty() {
            return Err(MercadoBitcoinClientError::BadRequest(
                "symbol cannot be empty".to_string(),
            ));
        }

        let endpoint = format!("/api/v4/accounts/{}/{}/fees", account_id, normalized_symbol);
        let url = format!("{}{}", self.base_url, endpoint);
        let mut did_refresh_after_401 = false;
        let mut did_retry_5xx = false;

        loop {
            self.wait_for_rate_limit().await;
            let request_started_at = Instant::now();

            let token = self.ensure_valid_token(false).await?;
            let response = self.http.get(&url).bearer_auth(&token).send().await;

            let response = match response {
                Ok(resp) => resp,
                Err(err) if err.is_timeout() => return Err(MercadoBitcoinClientError::Timeout),
                Err(err) => return Err(MercadoBitcoinClientError::Transport(err.to_string())),
            };

            let status = response.status();
            let body = response
                .text()
                .await
                .map_err(|e| MercadoBitcoinClientError::Transport(e.to_string()))?;
            let duration_ms = request_started_at.elapsed().as_millis();

            if status.is_success() {
                info!(
                    target: "mercado_bitcoin",
                    endpoint = "/api/v4/accounts/{accountId}/{symbol}/fees",
                    account_id = %account_id,
                    symbol = %normalized_symbol,
                    status = status.as_u16(),
                    duration_ms,
                    "mercado bitcoin account fees fetched"
                );

                let payload: Value = serde_json::from_str(&body)
                    .map_err(|e| MercadoBitcoinClientError::Parse(e.to_string()))?;

                return AccountTradingFee::from_upstream(account_id, &normalized_symbol, payload);
            }

            warn!(
                target: "mercado_bitcoin",
                endpoint = "/api/v4/accounts/{accountId}/{symbol}/fees",
                account_id = %account_id,
                symbol = %normalized_symbol,
                status = status.as_u16(),
                duration_ms,
                "mercado bitcoin account fees upstream returned non-success"
            );

            if status == StatusCode::UNAUTHORIZED && !did_refresh_after_401 {
                self.invalidate_token().await;
                let _ = self.ensure_valid_token(true).await?;
                did_refresh_after_401 = true;
                continue;
            }

            if status.is_server_error() && !did_retry_5xx {
                did_retry_5xx = true;
                continue;
            }

            return Err(map_upstream_status(status, body));
        }
    }

    pub async fn place_buy_order(
        &self,
        account_id: &str,
        symbol: &str,
        cost_brl: f64,
    ) -> Result<PlaceOrderResponse, MercadoBitcoinClientError> {
        let endpoint = format!("/api/v4/accounts/{}/{}/orders", account_id, symbol);
        let url = format!("{}{}", self.base_url, endpoint);
        let mut did_retry_5xx = false;

        let payload = PlaceOrderRequest {
            order_type: OrderType::Market,
            side: "buy".to_string(),
            cost: Some(cost_brl),
            qty: None,
            limit_price: None,
            stop_price: None,
            external_id: None,
            r#async: Some(true),
        };

        let body = serde_json::to_value(&payload).map_err(|e| {
            MercadoBitcoinClientError::Internal(format!("Failed to serialize order request: {}", e))
        })?;

        loop {
            self.wait_for_rate_limit().await;
            let request_started_at = Instant::now();

            let token = self.ensure_valid_token(false).await?;
            let response = self
                .http
                .post(&url)
                .bearer_auth(&token)
                .json(&body)
                .send()
                .await;

            let response = match response {
                Ok(resp) => resp,
                Err(err) if err.is_timeout() => return Err(MercadoBitcoinClientError::Timeout),
                Err(err) => return Err(MercadoBitcoinClientError::Transport(err.to_string())),
            };

            let status = response.status();
            let body = response
                .text()
                .await
                .map_err(|e| MercadoBitcoinClientError::Transport(e.to_string()))?;
            let duration_ms = request_started_at.elapsed().as_millis();

            if status.is_success() {
                info!(
                    target: "mercado_bitcoin",
                    endpoint = "/accounts/{accountId}/{symbol}/orders",
                    account_id = %account_id,
                    symbol = %symbol,
                    status = status.as_u16(),
                    duration_ms,
                    "mercado bitcoin buy order placed"
                );

                let order_response: PlaceOrderResponse = serde_json::from_str(&body)
                    .map_err(|e| MercadoBitcoinClientError::Parse(e.to_string()))?;

                return Ok(order_response);
            }

            warn!(
                target: "mercado_bitcoin",
                endpoint = "/accounts/{accountId}/{symbol}/orders",
                account_id = %account_id,
                symbol = %symbol,
                status = status.as_u16(),
                duration_ms,
                "mercado bitcoin buy order upstream returned non-success"
            );

            if status.is_server_error() && !did_retry_5xx {
                did_retry_5xx = true;
                continue;
            }

            return Err(map_upstream_status(status, body));
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn place_limit_buy_order(
        &self,
        account_id: &str,
        symbol: &str,
        qty: &str,
        limit_price: f64,
        async_execution: Option<bool>,
        external_id: Option<&str>,
        order_type: Option<OrderType>,
    ) -> Result<PlaceOrderResponse, MercadoBitcoinClientError> {
        self.place_limit_order(
            account_id,
            symbol,
            "buy",
            qty,
            limit_price,
            async_execution,
            external_id,
            order_type,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn place_limit_sell_order(
        &self,
        account_id: &str,
        symbol: &str,
        qty: &str,
        limit_price: f64,
        async_execution: Option<bool>,
        external_id: Option<&str>,
        order_type: Option<OrderType>,
    ) -> Result<PlaceOrderResponse, MercadoBitcoinClientError> {
        self.place_limit_order(
            account_id,
            symbol,
            "sell",
            qty,
            limit_price,
            async_execution,
            external_id,
            order_type,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn place_limit_order(
        &self,
        account_id: &str,
        symbol: &str,
        side: &str,
        qty: &str,
        limit_price: f64,
        async_execution: Option<bool>,
        external_id: Option<&str>,
        order_type: Option<OrderType>,
    ) -> Result<PlaceOrderResponse, MercadoBitcoinClientError> {
        if account_id.trim().is_empty() {
            return Err(MercadoBitcoinClientError::BadRequest(
                "account_id cannot be empty".to_string(),
            ));
        }

        let normalized_side = side.trim().to_ascii_lowercase();
        if normalized_side != "buy" && normalized_side != "sell" {
            return Err(MercadoBitcoinClientError::BadRequest(
                "side must be 'buy' or 'sell'".to_string(),
            ));
        }

        let normalized_symbol = symbol.trim().to_uppercase();
        if normalized_symbol.is_empty() {
            return Err(MercadoBitcoinClientError::BadRequest(
                "symbol cannot be empty".to_string(),
            ));
        }

        let normalized_qty = qty.trim();
        if normalized_qty.is_empty() {
            return Err(MercadoBitcoinClientError::BadRequest(
                "qty cannot be empty".to_string(),
            ));
        }

        if limit_price <= 0.0 {
            return Err(MercadoBitcoinClientError::BadRequest(
                "limit_price must be greater than zero".to_string(),
            ));
        }

        let endpoint = format!(
            "/api/v4/accounts/{}/{}/orders",
            account_id, normalized_symbol
        );
        let url = format!("{}{}", self.base_url, endpoint);
        let mut did_retry_5xx = false;

        let payload = PlaceOrderRequest {
            order_type: order_type.unwrap_or(OrderType::Limit),
            side: normalized_side.clone(),
            cost: None,
            qty: Some(normalized_qty.to_string()),
            limit_price: Some(limit_price),
            stop_price: None,
            external_id: external_id
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(ToString::to_string),
            r#async: Some(async_execution.unwrap_or(false)),
        };

        let body = serde_json::to_value(&payload).map_err(|e| {
            MercadoBitcoinClientError::Internal(format!("Failed to serialize order request: {}", e))
        })?;

        loop {
            self.wait_for_rate_limit().await;
            let request_started_at = Instant::now();

            let token = self.ensure_valid_token(false).await?;
            let response = self
                .http
                .post(&url)
                .bearer_auth(&token)
                .json(&body)
                .send()
                .await;

            let response = match response {
                Ok(resp) => resp,
                Err(err) if err.is_timeout() => return Err(MercadoBitcoinClientError::Timeout),
                Err(err) => return Err(MercadoBitcoinClientError::Transport(err.to_string())),
            };

            let status = response.status();
            let body = response
                .text()
                .await
                .map_err(|e| MercadoBitcoinClientError::Transport(e.to_string()))?;
            let duration_ms = request_started_at.elapsed().as_millis();

            if status.is_success() {
                info!(
                    target: "mercado_bitcoin",
                    endpoint = "/accounts/{accountId}/{symbol}/orders",
                    account_id = %account_id,
                    symbol = %normalized_symbol,
                    status = status.as_u16(),
                    duration_ms,
                    side = %normalized_side,
                    "mercado bitcoin limit order placed"
                );

                let order_response: PlaceOrderResponse = serde_json::from_str(&body)
                    .map_err(|e| MercadoBitcoinClientError::Parse(e.to_string()))?;

                return Ok(order_response);
            }

            warn!(
                target: "mercado_bitcoin",
                endpoint = "/accounts/{accountId}/{symbol}/orders",
                account_id = %account_id,
                symbol = %normalized_symbol,
                status = status.as_u16(),
                duration_ms,
                side = %normalized_side,
                "mercado bitcoin limit order upstream returned non-success"
            );

            if status.is_server_error() && !did_retry_5xx {
                did_retry_5xx = true;
                continue;
            }

            return Err(map_upstream_status(status, body));
        }
    }

    pub async fn withdraw(
        &self,
        account_id: &str,
        coin: &str,
        quantity: &str,
        address: &str,
        network: &str,
    ) -> Result<WithdrawRawResponse, MercadoBitcoinClientError> {
        if account_id.trim().is_empty() {
            return Err(MercadoBitcoinClientError::BadRequest(
                "account_id cannot be empty".to_string(),
            ));
        }
        let normalized_coin = coin.trim().to_uppercase();
        if normalized_coin.is_empty() {
            return Err(MercadoBitcoinClientError::BadRequest(
                "coin cannot be empty".to_string(),
            ));
        }
        let qty = quantity.trim();
        if qty.is_empty() {
            return Err(MercadoBitcoinClientError::BadRequest(
                "quantity cannot be empty".to_string(),
            ));
        }
        if address.trim().is_empty() {
            return Err(MercadoBitcoinClientError::BadRequest(
                "address cannot be empty".to_string(),
            ));
        }

        let mut did_retry_auth = false;
        let mut did_retry_5xx = false;

        loop {
            self.wait_for_rate_limit().await;
            let token = self.ensure_valid_token(did_retry_auth).await?;
            let request_started_at = Instant::now();

            let url = format!(
                "{}/api/v4/accounts/{}/wallet/{}/withdraw",
                self.base_url, account_id, normalized_coin
            );

            let body = json!({
                "quantity": qty,
                "address": address.trim(),
                "network": network.trim().to_lowercase(),
                "tx_fee": "0.21",
                "travel_rule": {
                    "custody_type": "SELF_CUSTODY"
                }
            });

            let response = self
                .http
                .post(&url)
                .bearer_auth(&token)
                .json(&body)
                .send()
                .await;

            let response = match response {
                Ok(r) => r,
                Err(e) if e.is_timeout() => return Err(MercadoBitcoinClientError::Timeout),
                Err(e) => return Err(MercadoBitcoinClientError::Transport(e.to_string())),
            };

            let status = response.status();
            let body_text = response
                .text()
                .await
                .map_err(|e| MercadoBitcoinClientError::Transport(e.to_string()))?;
            let duration_ms = request_started_at.elapsed().as_millis();

            if status.is_success() {
                info!(
                    target: "mercado_bitcoin",
                    endpoint = "/accounts/{accountId}/{coin}s/withdraw",
                    account_id = %account_id,
                    coin = %normalized_coin,
                    status = status.as_u16(),
                    duration_ms,
                    "mercado bitcoin withdrawal submitted"
                );
                let raw: WithdrawRawResponse = serde_json::from_str(&body_text)
                    .map_err(|e| MercadoBitcoinClientError::Parse(e.to_string()))?;
                return Ok(raw);
            }

            warn!(
                target: "mercado_bitcoin",
                endpoint = "/accounts/{accountId}/wallet/{coin}/withdraw",
                account_id = %account_id,
                coin = %normalized_coin,
                status = status.as_u16(),
                duration_ms,
                body = %body_text,
                "mercado bitcoin withdrawal upstream returned non-success"
            );

            if status == StatusCode::UNAUTHORIZED && !did_retry_auth {
                did_retry_auth = true;
                continue;
            }

            if status.is_server_error() && !did_retry_5xx {
                did_retry_5xx = true;
                continue;
            }

            return Err(map_upstream_status(status, body_text));
        }
    }

    async fn ensure_valid_token(
        &self,
        force_refresh: bool,
    ) -> Result<String, MercadoBitcoinClientError> {
        if !force_refresh {
            let guard = self.token_state.lock().await;
            if let Some(token) = guard.as_ref()
                && !should_refresh_token(token.expires_at, Instant::now())
            {
                return Ok(token.access_token.clone());
            }
        }

        let next_token = self.request_new_token().await?;
        let access_token = next_token.access_token.clone();

        let mut guard = self.token_state.lock().await;
        *guard = Some(next_token);

        Ok(access_token)
    }

    async fn request_new_token(&self) -> Result<TokenState, MercadoBitcoinClientError> {
        self.wait_for_rate_limit().await;

        let primary_endpoint = "/oauth2/token";
        match self.request_new_token_from_endpoint(primary_endpoint).await {
            Ok(token) => Ok(token),
            Err(MercadoBitcoinClientError::NotFound)
            | Err(MercadoBitcoinClientError::UpstreamUnexpected { status: 404, .. }) => {
                let fallback_endpoint = "/api/v4/oauth2/token";
                warn!(
                    target: "mercado_bitcoin",
                    primary_endpoint,
                    fallback_endpoint,
                    "primary oauth2 token endpoint not found, trying fallback"
                );
                match self
                    .request_new_token_from_endpoint(fallback_endpoint)
                    .await
                {
                    Ok(token) => Ok(token),
                    Err(MercadoBitcoinClientError::NotFound)
                    | Err(MercadoBitcoinClientError::UpstreamUnexpected { status: 404, .. }) => {
                        let authorize_endpoint = "/api/v4/authorize/";
                        warn!(
                            target: "mercado_bitcoin",
                            fallback_endpoint,
                            authorize_endpoint,
                            "oauth2 token fallback not found, trying authorize endpoint"
                        );
                        self.request_new_token_from_authorize_endpoint(authorize_endpoint)
                            .await
                    }
                    Err(err) => Err(err),
                }
            }
            Err(err) => Err(err),
        }
    }

    async fn request_new_token_from_authorize_endpoint(
        &self,
        endpoint: &str,
    ) -> Result<TokenState, MercadoBitcoinClientError> {
        let payload = serde_json::json!({
            "login": self.client_id.as_ref(),
            "password": self.client_secret.as_ref(),
        });

        let response = self
            .http
            .post(format!("{}{}", self.base_url, endpoint))
            .header("Content-Type", "application/json")
            .json(&payload)
            .send()
            .await;

        let response = match response {
            Ok(resp) => resp,
            Err(err) if err.is_timeout() => return Err(MercadoBitcoinClientError::Timeout),
            Err(err) => return Err(MercadoBitcoinClientError::Transport(err.to_string())),
        };

        let status = response.status();
        let body = response
            .text()
            .await
            .map_err(|e| MercadoBitcoinClientError::Transport(e.to_string()))?;

        if !status.is_success() {
            return Err(map_upstream_status(status, body));
        }

        let payload: Value = serde_json::from_str(&body)
            .map_err(|e| MercadoBitcoinClientError::Parse(e.to_string()))?;
        let object = payload.as_object().ok_or_else(|| {
            MercadoBitcoinClientError::Parse(
                "authorize token payload must be a json object".to_string(),
            )
        })?;

        let access_token = object
            .get("access_token")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                MercadoBitcoinClientError::Parse(
                    "missing field in authorize token response: access_token".to_string(),
                )
            })?
            .to_string();

        let token_type = object
            .get("token_type")
            .and_then(Value::as_str)
            .unwrap_or("bearer");

        let raw_expires_in = object
            .get("expires_in")
            .and_then(Value::as_u64)
            .unwrap_or(3600);

        let expires_in = raw_expires_in.saturating_sub(TOKEN_EXPIRATION_BUFFER_SECONDS);
        let expires_in = expires_in.max(1);

        info!(
            target: "mercado_bitcoin",
            endpoint,
            token_type = %token_type,
            expires_in,
            "mercado bitcoin token refreshed"
        );

        Ok(TokenState {
            access_token,
            expires_at: Instant::now() + Duration::from_secs(expires_in),
        })
    }

    async fn request_new_token_from_endpoint(
        &self,
        endpoint: &str,
    ) -> Result<TokenState, MercadoBitcoinClientError> {
        let response = self
            .http
            .post(format!("{}{}", self.base_url, endpoint))
            .form(&[
                ("grant_type", "client_credentials"),
                ("scope", "global"),
                ("client_id", self.client_id.as_ref()),
                ("client_secret", self.client_secret.as_ref()),
            ])
            .send()
            .await;

        let response = match response {
            Ok(resp) => resp,
            Err(err) if err.is_timeout() => return Err(MercadoBitcoinClientError::Timeout),
            Err(err) => return Err(MercadoBitcoinClientError::Transport(err.to_string())),
        };

        let status = response.status();
        let body = response
            .text()
            .await
            .map_err(|e| MercadoBitcoinClientError::Transport(e.to_string()))?;

        if !status.is_success() {
            return Err(map_upstream_status(status, body));
        }

        let token: OAuthTokenResponse = serde_json::from_str(&body)
            .map_err(|e| MercadoBitcoinClientError::Parse(e.to_string()))?;

        let expires_in = token
            .expires_in
            .saturating_sub(TOKEN_EXPIRATION_BUFFER_SECONDS);
        let expires_in = expires_in.max(1);

        info!(
            target: "mercado_bitcoin",
            endpoint,
            token_type = %token.token_type,
            expires_in,
            "mercado bitcoin token refreshed"
        );

        Ok(TokenState {
            access_token: token.access_token,
            expires_at: Instant::now() + Duration::from_secs(expires_in),
        })
    }

    async fn invalidate_token(&self) {
        let mut guard = self.token_state.lock().await;
        *guard = None;
    }

    async fn wait_for_rate_limit(&self) {
        let mut guard = self.rate_limiter.lock().await;
        let now = Instant::now();

        if let Some(last_request_at) = *guard {
            let sleep_for = duration_until_next_request(last_request_at, now, MIN_REQUEST_INTERVAL);
            if sleep_for > Duration::ZERO {
                sleep(sleep_for).await;
            }
        }

        *guard = Some(Instant::now());
    }
}

pub(crate) fn should_refresh_token(expires_at: Instant, now: Instant) -> bool {
    now >= expires_at
}

fn is_upstream_route_not_found(err: &MercadoBitcoinClientError) -> bool {
    match err {
        MercadoBitcoinClientError::UpstreamUnexpected { status, body } => {
            *status == 404 && body.contains("API|ROUTE_NOT_FOUND")
        }
        _ => false,
    }
}

fn normalize_mb_base_url(raw: &str) -> String {
    let trimmed = raw.trim_end_matches('/');

    if let Some(without_api_v4) = trimmed.strip_suffix("/api/v4") {
        without_api_v4.to_string()
    } else {
        trimmed.to_string()
    }
}

pub(crate) fn duration_until_next_request(
    last_request_at: Instant,
    now: Instant,
    min_interval: Duration,
) -> Duration {
    let elapsed = now.saturating_duration_since(last_request_at);
    min_interval.saturating_sub(elapsed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::MercadoBitcoinClientError;

    #[test]
    fn token_refresh_logic_detects_expired_token() {
        let now = Instant::now();
        assert!(should_refresh_token(now - Duration::from_secs(1), now));
        assert!(!should_refresh_token(now + Duration::from_secs(30), now));
    }

    #[test]
    fn rate_limit_guard_computes_remaining_interval() {
        let min_interval = Duration::from_secs(1);
        let now = Instant::now();
        let last_request = now - Duration::from_millis(250);

        let wait_time = duration_until_next_request(last_request, now, min_interval);
        assert_eq!(wait_time, Duration::from_millis(750));
    }

    #[test]
    fn upstream_error_mapping_is_stable() {
        let too_many_requests =
            map_upstream_status(StatusCode::TOO_MANY_REQUESTS, "limit".to_string());
        assert!(matches!(
            too_many_requests,
            MercadoBitcoinClientError::TooManyRequests
        ));

        let server_error =
            map_upstream_status(StatusCode::INTERNAL_SERVER_ERROR, "boom".to_string());
        assert!(matches!(
            server_error,
            MercadoBitcoinClientError::UpstreamServer { status: 500, .. }
        ));
    }
}

#[cfg(test)]
mod portfolio_tests {
    use super::MercadoBitcoinClient;
    #[test]
    fn rejects_remote_transport() {
        assert!(MercadoBitcoinClient::new("https://example.invalid", "mock", "mock").is_err());
    }
}
