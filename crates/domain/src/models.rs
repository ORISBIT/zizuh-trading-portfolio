use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::ids::{AccountId, OrderId, QuoteId, TenantId};
use crate::money::Money;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AssetClass {
    Fiat,
    Crypto,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QuoteStatus {
    Active,
    Consumed,
    Expired,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderStatus {
    Pending,
    Executing,
    PartiallyFilled,
    Filled,
    Failed,
    Cancelled,
}

/// A white-label customer company. In the MVP there is a single fixed tenant.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Tenant {
    pub id: TenantId,
    pub name: String,
    pub status: String,
    pub created_at: DateTime<Utc>,
}

/// A ledger account, keyed by `(tenant, owner, asset)`. `owner` is `"tenant"`,
/// an opaque `external_user_ref`, or a platform account name (e.g. `OMNIBUS_MB`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Account {
    pub id: AccountId,
    pub tenant_id: TenantId,
    pub owner: String,
    pub asset: String,
    pub balance: Money,
}

/// An all-in price quote produced from the Mercado Bitcoin order book.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Quote {
    pub id: QuoteId,
    pub tenant_id: TenantId,
    pub symbol: String,
    pub qty: Money,
    /// Volume-weighted price from the MB order book.
    pub mb_price: Money,
    pub spread_bps: i32,
    /// `mb_price * (1 + spread_bps/10_000)`.
    pub all_in_price: Money,
    /// `qty * all_in_price`.
    pub amount_brl: Money,
    pub status: QuoteStatus,
    pub created_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

/// A buy order placed by a tenant on behalf of one of its end users.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Order {
    pub id: OrderId,
    pub tenant_id: TenantId,
    /// Opaque end-user reference supplied by the tenant (no PII on our side).
    pub external_user_ref: Option<String>,
    pub quote_id: QuoteId,
    pub symbol: String,
    pub status: OrderStatus,
    pub amount_brl: Money,
    pub qty: Money,
    pub idempotency_key: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// A single fill recorded against an order on the MB omnibus account.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Fill {
    pub order_id: OrderId,
    pub mb_order_id: String,
    pub price: Money,
    pub qty: Money,
    pub fee: Money,
    pub created_at: DateTime<Utc>,
}
