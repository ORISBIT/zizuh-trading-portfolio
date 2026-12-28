//! Settlement worker.
//!
//! Consumes `order.settle.v1` and posts the double-entry settlement into the
//! ledger: it consumes the order's active BRL hold and exchanges value through
//! the omnibus account (BRL out of the user, crypto in). The dedup insert and
//! the ledger postings share one transaction via [`ledger::Ledger::settle_buy_tx`],
//! so a redelivery can never double-spend the hold.

use bigdecimal::BigDecimal;
use domain::Money;
use domain::events::{EventEnvelope, SettleOrder};
use domain::ids::HoldId;
use futures_util::StreamExt;
use lapin::message::Delivery;
use lapin::options::{BasicAckOptions, BasicNackOptions};
use ledger::Ledger;
use sqlx::Row;
use sqlx::postgres::PgPoolOptions;
use tracing_subscriber::{EnvFilter, fmt};

/// Durable queue bound to `order.settle.v1`.
const QUEUE: &str = "settler.order.settle";
const CONSUMER_TAG: &str = "zizuh-settler";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Configuration must be explicit. Never read a parent directory’s .env.
    fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let database_url = std::env::var("DATABASE_URL")?;
    let amqp_url = std::env::var("AMQP_URL")?;

    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&database_url)
        .await?;
    let ledger = Ledger::new(pool.clone());
    let mq = messaging::connect(&amqp_url).await?;
    let mut consumer =
        messaging::declare_consumer(&mq.channel, QUEUE, SettleOrder::TYPE, CONSUMER_TAG).await?;

    tracing::info!("zizuh-settler started");

    let mut shutdown = std::pin::pin!(tokio::signal::ctrl_c());
    loop {
        tokio::select! {
            _ = &mut shutdown => {
                tracing::info!("zizuh-settler shutting down");
                break;
            }
            next = consumer.next() => {
                let Some(delivery) = next else { break };
                let delivery = match delivery {
                    Ok(d) => d,
                    Err(e) => {
                        tracing::error!(error = %e, "consumer stream error");
                        continue;
                    }
                };
                match handle(&pool, &ledger, &delivery).await {
                    Ok(()) => {
                        delivery.acker.ack(BasicAckOptions::default()).await?;
                    }
                    Err(e) => {
                        tracing::error!(error = %e, "settlement failed; requeueing");
                        delivery
                            .acker
                            .nack(BasicNackOptions { requeue: true, ..Default::default() })
                            .await?;
                    }
                }
            }
        }
    }

    Ok(())
}

/// Process one `order.settle.v1` delivery. Errors trigger nack+requeue; an `Ok`
/// (including idempotent skips) triggers ack.
async fn handle(pool: &sqlx::PgPool, ledger: &Ledger, delivery: &Delivery) -> anyhow::Result<()> {
    let message_id = delivery
        .properties
        .message_id()
        .as_ref()
        .map(|s| s.to_string())
        .ok_or_else(|| anyhow::anyhow!("delivery missing message_id"))?;

    let envelope: EventEnvelope<SettleOrder> = serde_json::from_slice(&delivery.data)?;
    let order_id = envelope.payload.order_id;
    let tenant_id = envelope.payload.tenant_id;

    // Load the order's settlement inputs.
    let Some(order_row) = sqlx::query("SELECT amount_brl, symbol FROM orders WHERE id = $1")
        .bind(order_id.as_uuid())
        .fetch_optional(pool)
        .await?
    else {
        tracing::warn!(%order_id, "order not found; dropping message");
        return Ok(());
    };
    let amount_brl: BigDecimal = order_row.try_get("amount_brl")?;
    let symbol: String = order_row.try_get("symbol")?;

    let Some((crypto_asset, brl_asset)) = symbol.split_once('-') else {
        tracing::error!(%order_id, %symbol, "unrecognized symbol; dropping message");
        return Ok(());
    };

    // The active hold tells us which account (and owner) to debit.
    let Some(hold_row) = sqlx::query(
        "SELECT h.id AS hold_id, a.owner AS owner \
         FROM holds h JOIN accounts a ON a.id = h.account_id \
         WHERE h.order_id = $1 AND h.status = 'active'",
    )
    .bind(order_id.as_uuid())
    .fetch_optional(pool)
    .await?
    else {
        tracing::warn!(%order_id, "no active hold; already settled? dropping message");
        return Ok(());
    };
    let hold_id = HoldId::from_uuid(hold_row.try_get("hold_id")?);
    let owner: String = hold_row.try_get("owner")?;

    let qty_crypto: BigDecimal =
        sqlx::query_scalar("SELECT COALESCE(SUM(qty), 0) FROM fills WHERE order_id = $1")
            .bind(order_id.as_uuid())
            .fetch_one(pool)
            .await?;
    let qty_crypto = Money::from(qty_crypto);
    if qty_crypto.is_zero() {
        tracing::warn!(%order_id, "no fills recorded; dropping message");
        return Ok(());
    }
    let cost_brl = Money::from(amount_brl);

    // One transaction: dedup, consume the hold, and post the four legs.
    let mut tx = pool.begin().await?;

    let dedup = sqlx::query(
        "INSERT INTO processed_messages (message_id) VALUES ($1) ON CONFLICT DO NOTHING",
    )
    .bind(&message_id)
    .execute(&mut *tx)
    .await?;
    if dedup.rows_affected() == 0 {
        tx.rollback().await?;
        tracing::info!(%message_id, "duplicate delivery; already processed");
        return Ok(());
    }

    ledger
        .settle_buy_tx(
            &mut tx,
            tenant_id,
            &owner,
            brl_asset,
            crypto_asset,
            &cost_brl,
            &qty_crypto,
            hold_id,
        )
        .await?;

    tx.commit().await?;
    tracing::info!(%order_id, owner, "settled");
    Ok(())
}
