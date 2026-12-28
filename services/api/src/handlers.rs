use axum::Json;
use axum::extract::{Path, Query, State};
use bigdecimal::BigDecimal;
use chrono::Utc;
use domain::events::{EventEnvelope, ExecuteOrder};
use domain::ids::QuoteId;
use domain::money::Money;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::error::ApiError;
use crate::quote::{QuoteError, compute_buy_quote};
use crate::state::AppState;

/// Liveness/readiness probe.
pub async fn healthz() -> Json<Value> {
    Json(json!({ "status": "ok" }))
}

#[derive(Serialize)]
pub struct BalanceResponse {
    pub owner: String,
    pub asset: String,
    pub balance: String,
    pub spendable: String,
}

#[derive(Deserialize)]
pub struct FundingRequest {
    pub owner: String,
    pub asset: String,
    /// Exact decimal amount as a string (e.g. `"1000.00"`).
    pub amount: String,
}

/// `POST /v1/funding` — simulated BRL funding in the MVP. Credits the owner and
/// debits the `EXTERNAL` clearing account, then returns the updated balance.
pub async fn create_funding(
    State(state): State<AppState>,
    Json(req): Json<FundingRequest>,
) -> Result<Json<BalanceResponse>, ApiError> {
    let amount = Money::parse(&req.amount)?;
    state
        .ledger
        .credit_funding(state.tenant_id, &req.owner, &req.asset, &amount)
        .await?;
    balance_response(&state, req.owner, req.asset).await
}

#[derive(Deserialize)]
pub struct BalanceQuery {
    pub owner: String,
    pub asset: String,
}

/// `GET /v1/balances?owner=&asset=` — balance and spendable balance for an
/// owner's asset account.
pub async fn get_balances(
    State(state): State<AppState>,
    Query(query): Query<BalanceQuery>,
) -> Result<Json<BalanceResponse>, ApiError> {
    balance_response(&state, query.owner, query.asset).await
}

async fn balance_response(
    state: &AppState,
    owner: String,
    asset: String,
) -> Result<Json<BalanceResponse>, ApiError> {
    let balance = state
        .ledger
        .balance(state.tenant_id, &owner, &asset)
        .await?;
    let spendable = state
        .ledger
        .spendable_balance(state.tenant_id, &owner, &asset)
        .await?;
    Ok(Json(BalanceResponse {
        owner,
        asset,
        balance: balance.to_string(),
        spendable: spendable.to_string(),
    }))
}

#[derive(Deserialize)]
pub struct QuoteRequest {
    /// Trading pair, e.g. `"BTC-BRL"`.
    pub symbol: String,
    /// Amount of BRL to spend, as an exact decimal string.
    pub amount_brl: String,
}

#[derive(Serialize)]
pub struct QuoteResponse {
    pub quote_id: String,
    pub symbol: String,
    pub amount_brl: String,
    pub qty: String,
    pub mb_price: String,
    pub all_in_price: String,
    pub spread_bps: i64,
    pub expires_at: String,
}

/// `POST /v1/quotes` — price an amount from the local fixture (VWAP + spread).
pub async fn create_quote(
    State(state): State<AppState>,
    Json(req): Json<QuoteRequest>,
) -> Result<Json<QuoteResponse>, ApiError> {
    let amount_brl = Money::parse(&req.amount_brl)?;

    let asks = crate::quote::demo_asks(&req.symbol)
        .ok_or_else(|| ApiError::BadRequest("demo pair must be BTC-BRL".into()))?;

    let calc = compute_buy_quote(&asks, amount_brl.value(), state.config.quote_spread_bps)
        .map_err(map_quote_error)?;

    let quote_id = QuoteId::new();
    let expires_at = Utc::now() + chrono::Duration::seconds(state.config.quote_ttl_seconds);

    sqlx::query(
        "INSERT INTO quotes \
         (id, tenant_id, symbol, qty, mb_price, spread_bps, all_in_price, amount_brl, status, expires_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'active', $9)",
    )
    .bind(quote_id.as_uuid())
    .bind(state.tenant_id.as_uuid())
    .bind(req.symbol.as_str())
    .bind(calc.qty.clone())
    .bind(calc.mb_price.clone())
    .bind(state.config.quote_spread_bps as i32)
    .bind(calc.all_in_price.clone())
    .bind(amount_brl.value().clone())
    .bind(expires_at)
    .execute(&state.pool)
    .await
    .map_err(|e| {
        tracing::error!(error = %e, "failed to persist quote");
        ApiError::Internal("failed to persist quote".to_string())
    })?;

    Ok(Json(QuoteResponse {
        quote_id: quote_id.to_string(),
        symbol: req.symbol,
        amount_brl: amount_brl.to_string(),
        qty: calc.qty.to_string(),
        mb_price: calc.mb_price.to_string(),
        all_in_price: calc.all_in_price.to_string(),
        spread_bps: state.config.quote_spread_bps,
        expires_at: expires_at.to_rfc3339(),
    }))
}

fn map_quote_error(err: QuoteError) -> ApiError {
    match err {
        QuoteError::NonPositiveAmount => {
            ApiError::BadRequest("amount_brl must be positive".to_string())
        }
        QuoteError::InsufficientLiquidity => ApiError::BadRequest(
            "insufficient order-book liquidity for requested amount".to_string(),
        ),
        QuoteError::EmptyBook => ApiError::Internal("order book is empty".to_string()),
    }
}

#[derive(Deserialize)]
pub struct CreateOrderRequest {
    /// Quote ID (UUID string).
    pub quote_id: String,
    /// Idempotency key — any string, must be unique per tenant to prevent replays.
    pub idempotency_key: String,
    /// Optional end-user reference (e.g. database key from upstream system).
    pub external_user_ref: Option<String>,
}

#[derive(Serialize)]
pub struct OrderResponse {
    pub order_id: String,
    pub quote_id: String,
    pub symbol: String,
    pub status: String,
    pub amount_brl: String,
    pub qty: String,
    pub created_at: String,
    pub hold_id: Option<String>,
}

/// `POST /v1/orders` — place a buy order against a quote (idempotent).
///
/// Flow:
/// 1. Fetch the quote (must be active and not expired).
/// 2. Ensure the user's BRL account exists.
/// 3. **Atomically in a single transaction:**
///    - Insert the order row.
///    - Place a hold for amount_brl.
///    - Insert an order.execute.v1 outbox event.
/// 4. Return the order.
pub async fn create_order(
    State(state): State<AppState>,
    Json(req): Json<CreateOrderRequest>,
) -> Result<Json<OrderResponse>, ApiError> {
    use domain::ids::QuoteId;
    use uuid::Uuid;

    // Parse and validate the quote ID.
    let quote_id = Uuid::parse_str(&req.quote_id)
        .map_err(|_| ApiError::BadRequest("invalid quote_id format".to_string()))?;
    let quote_id = QuoteId::from_uuid(quote_id);

    // Fetch the quote.
    let quote: Option<(Uuid, String, String, BigDecimal, BigDecimal)> = sqlx::query_as(
        "SELECT id, symbol, status, amount_brl, qty FROM quotes \
         WHERE id = $1 AND tenant_id = $2",
    )
    .bind(quote_id.as_uuid())
    .bind(state.tenant_id.as_uuid())
    .fetch_optional(&state.pool)
    .await?;

    let (_, symbol, quote_status, amount_brl, qty) =
        quote.ok_or_else(|| ApiError::NotFound("quote not found".to_string()))?;

    if quote_status != "active" {
        return Err(ApiError::BadRequest("quote is not active".to_string()));
    }

    // Check if quote has expired.
    let expires_at: Option<chrono::DateTime<Utc>> =
        sqlx::query_scalar("SELECT expires_at FROM quotes WHERE id = $1")
            .bind(quote_id.as_uuid())
            .fetch_one(&state.pool)
            .await?;

    if let Some(exp) = expires_at
        && exp < Utc::now()
    {
        return Err(ApiError::BadRequest("quote has expired".to_string()));
    }

    // Create the order ID.
    let order_id = domain::ids::OrderId::new();
    let amount_brl_money = Money::from(amount_brl.clone());

    // This single-user lab funds a fixed account, independent of the external reference.
    let user_owner = "user";

    // Begin transaction: hold + order + outbox all atomic.
    let mut tx = state.pool.begin().await?;

    // Ensure the BRL account exists.
    let _user_brl_account = ledger::ensure_account_tx(&mut *tx, state.tenant_id, user_owner, "BRL")
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "failed to ensure BRL account");
            ApiError::Internal("failed to ensure account".to_string())
        })?;

    // Insert the order first: the hold's `order_id` foreign key requires the
    // order row to already exist within this transaction.
    sqlx::query(
        "INSERT INTO orders \
         (id, tenant_id, external_user_ref, quote_id, symbol, status, amount_brl, qty, idempotency_key) \
         VALUES ($1, $2, $3, $4, $5, 'pending', $6, $7, $8)",
    )
    .bind(order_id.as_uuid())
    .bind(state.tenant_id.as_uuid())
    .bind(req.external_user_ref.as_ref())
    .bind(quote_id.as_uuid())
    .bind(&symbol)
    .bind(&amount_brl)
    .bind(&qty)
    .bind(&req.idempotency_key)
    .execute(&mut *tx)
    .await
    .map_err(|e| {
        if e.as_database_error().is_some_and(|db| db.is_unique_violation() && db.constraint() == Some("orders_tenant_id_idempotency_key_key")) {
            return ApiError::BadRequest("idempotency_key already used for this tenant".to_string());
        }
        tracing::error!(error = %e, "failed to insert order");
        ApiError::Internal("failed to insert order".to_string())
    })?;

    // Place the hold within the same transaction.
    let hold_id = state
        .ledger
        .place_hold_tx(
            &mut tx,
            state.tenant_id,
            user_owner,
            "BRL",
            &amount_brl_money,
            Some(order_id),
        )
        .await?;

    // Insert outbox event: kick off the saga by commanding execution. The
    // executor reloads order/quote details from the DB by `order_id`, so the
    // envelope only needs the identifiers.
    let envelope = EventEnvelope::new(
        ExecuteOrder::TYPE,
        1,
        ExecuteOrder {
            order_id,
            tenant_id: state.tenant_id,
        },
    );
    let outbox_payload = serde_json::to_value(&envelope).map_err(|e| {
        tracing::error!(error = %e, "failed to serialize execute event");
        ApiError::Internal("failed to serialize event".to_string())
    })?;

    sqlx::query(
        "INSERT INTO outbox (id, aggregate, event_type, payload) \
         VALUES ($1, $2, $3, $4)",
    )
    .bind(Uuid::now_v7())
    .bind(format!("Order:{}", order_id))
    .bind(ExecuteOrder::TYPE)
    .bind(outbox_payload)
    .execute(&mut *tx)
    .await
    .map_err(|e| {
        tracing::error!(error = %e, "failed to insert outbox event");
        ApiError::Internal("failed to insert event".to_string())
    })?;

    // Commit the transaction.
    tx.commit().await.map_err(|e| {
        tracing::error!(error = %e, "failed to commit order transaction");
        ApiError::Internal("transaction commit failed".to_string())
    })?;

    Ok(Json(OrderResponse {
        order_id: order_id.to_string(),
        quote_id: req.quote_id,
        symbol,
        status: "pending".to_string(),
        amount_brl: amount_brl.to_string(),
        qty: qty.to_string(),
        created_at: Utc::now().to_rfc3339(),
        hold_id: Some(hold_id.to_string()),
    }))
}

/// `GET /v1/orders/{id}` — fetch order status.
pub async fn get_order(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<OrderResponse>, ApiError> {
    use uuid::Uuid;

    let order_id = Uuid::parse_str(&id)
        .map_err(|_| ApiError::BadRequest("invalid order id format".to_string()))?;

    #[allow(clippy::type_complexity)]
    let order: Option<(
        Uuid,
        Uuid,
        String,
        String,
        BigDecimal,
        BigDecimal,
        chrono::DateTime<Utc>,
    )> = sqlx::query_as(
        "SELECT id, quote_id, symbol, status, amount_brl, qty, created_at FROM orders \
             WHERE id = $1 AND tenant_id = $2",
    )
    .bind(order_id)
    .bind(state.tenant_id.as_uuid())
    .fetch_optional(&state.pool)
    .await?;

    let (_id, quote_id, symbol, status, amount_brl, qty, created_at) =
        order.ok_or_else(|| ApiError::NotFound("order not found".to_string()))?;

    Ok(Json(OrderResponse {
        order_id: id,
        quote_id: quote_id.to_string(),
        symbol,
        status,
        amount_brl: amount_brl.to_string(),
        qty: qty.to_string(),
        created_at: created_at.to_rfc3339(),
        hold_id: None,
    }))
}

#[cfg(test)]
mod portfolio_tests {
    use super::*;
    use crate::config::Config;
    use domain::ids::TenantId;

    // Exercise the same Rust handlers that back /v1, without opening an HTTP port.
    #[tokio::test]
    async fn replayed_order_key_reserves_funds_once() -> anyhow::Result<()> {
        let Ok(url) = std::env::var("DATABASE_URL") else {
            eprintln!("DATABASE_URL unset; skipping order replay test");
            return Ok(());
        };
        let tenant = TenantId::new();
        let pool = sqlx::PgPool::connect(&url).await?;
        sqlx::query("INSERT INTO tenants (id, name) VALUES ($1, $2)")
            .bind(tenant.as_uuid())
            .bind(format!("lab-{tenant}"))
            .execute(&pool)
            .await?;
        let cfg = Config {
            app_host: "127.0.0.1".into(),
            app_port: 0,
            database_url: url,
            amqp_url: String::new(),
            redis_url: String::new(),
            api_key: String::new(),
            tenant_id: tenant.to_string(),
            quote_spread_bps: 50,
            quote_ttl_seconds: 60,
        };
        let state = AppState::new(cfg, pool.clone(), tenant);
        let user = "user";
        let _ = create_funding(
            State(state.clone()),
            Json(FundingRequest {
                owner: user.into(),
                asset: "BRL".into(),
                amount: "1000".into(),
            }),
        )
        .await?;
        let Json(q) = create_quote(
            State(state.clone()),
            Json(QuoteRequest {
                symbol: "BTC-BRL".into(),
                amount_brl: "100.50".into(),
            }),
        )
        .await?;
        assert_eq!(q.qty.parse::<BigDecimal>()?, "0.001".parse::<BigDecimal>()?);
        let submit = || {
            create_order(
                State(state.clone()),
                Json(CreateOrderRequest {
                    quote_id: q.quote_id.clone(),
                    idempotency_key: "portfolio-retry".into(),
                    external_user_ref: None,
                }),
            )
        };
        let Json(order) = submit().await?;
        assert!(
            matches!(submit().await, Err(ApiError::BadRequest(reason)) if reason.contains("idempotency_key"))
        );
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM orders WHERE tenant_id=$1")
            .bind(tenant.as_uuid())
            .fetch_one(&pool)
            .await?;
        assert_eq!(count, 1);
        let events: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM outbox WHERE aggregate=$1 AND event_type='order.execute.v1'",
        )
        .bind(format!("Order:{}", order.order_id))
        .fetch_one(&pool)
        .await?;
        assert_eq!(events, 1);
        assert_eq!(
            state.ledger.spendable_balance(tenant, user, "BRL").await?,
            Money::parse("899.50")?
        );
        Ok(())
    }
}
