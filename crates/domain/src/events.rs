use serde::{Deserialize, Serialize};

use crate::ids::{OrderId, TenantId};
use crate::money::Money;
use crate::onramp::DeliveryTarget;

/// Envelope wrapping every domain event published to RabbitMQ or stored in the
/// transactional outbox. `event_type` carries a versioned name (e.g.
/// `order.execute.v1`) so consumers can evolve safely.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventEnvelope<T> {
    pub event_type: String,
    pub schema_version: u16,
    pub payload: T,
}

impl<T> EventEnvelope<T> {
    pub fn new(event_type: impl Into<String>, schema_version: u16, payload: T) -> Self {
        Self {
            event_type: event_type.into(),
            schema_version,
            payload,
        }
    }
}

/// Command: execute a buy order on the MB omnibus account (consumed by `executor`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecuteOrder {
    pub order_id: OrderId,
    pub tenant_id: TenantId,
}

impl ExecuteOrder {
    pub const TYPE: &'static str = "order.execute.v1";
}

/// Command: settle a filled order into the ledger (consumed by `settler`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SettleOrder {
    pub order_id: OrderId,
    pub tenant_id: TenantId,
}

impl SettleOrder {
    pub const TYPE: &'static str = "order.settle.v1";
}

/// Notification: order completed (delivered to the tenant via signed webhook).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderCompleted {
    pub order_id: OrderId,
    pub tenant_id: TenantId,
}

impl OrderCompleted {
    pub const TYPE: &'static str = "order.completed.v1";
}

/// Command: deliver bought stablecoin to the end user's external wallet on-chain
/// (consumed by `deliverer`). Emitted once the omnibus buy has filled and the
/// stablecoin is held, ready to fund out.
///
/// The deliverable target reuses the typed [`DeliveryTarget`] from the on-ramp
/// seam (chain + asset + already-validated wallet address). `token_address` and
/// `token_decimals` are the producer-resolved on-chain token reference for the
/// target chain (EVM-first: the ERC-20 contract and its decimals), kept in the
/// payload so the delivery engine itself needs no per-chain token registry.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeliverOrder {
    pub order_id: OrderId,
    pub tenant_id: TenantId,
    /// Chain + asset + validated destination wallet.
    pub delivery: DeliveryTarget,
    /// Stablecoin quantity to deliver (exact decimal).
    pub amount: Money,
    /// On-chain token contract for the asset on `delivery.chain` (EVM: ERC-20).
    pub token_address: String,
    /// Token decimals used to scale `amount` to on-chain base units (USDC/USDT = 6).
    pub token_decimals: u8,
}

impl DeliverOrder {
    pub const TYPE: &'static str = "order.deliver.v1";
}

/// Notification: stablecoin was delivered on-chain and reached the required
/// confirmation depth (emitted by `deliverer`). Drives the on-ramp lifecycle's
/// `Delivering → Delivered` transition, feeds the reconciler's three-way match,
/// and (via the webhook layer) surfaces to tenants as a `Delivered` status.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderDelivered {
    pub order_id: OrderId,
    pub tenant_id: TenantId,
    /// The chain + asset + wallet the funds were delivered to.
    pub delivery: DeliveryTarget,
    /// On-chain transaction hash of the confirmed transfer.
    pub tx_hash: String,
    /// Confirmation depth observed when the transfer was accepted as final.
    pub confirmations: u64,
}

impl OrderDelivered {
    pub const TYPE: &'static str = "order.delivered.v1";
}
