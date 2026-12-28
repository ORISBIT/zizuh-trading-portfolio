//! Order executor.
//!
//! Consumes `order.execute.v1`, simulates a fill, then in a single transaction
//! records the resulting fills, marks the order `filled`, and writes an
//! `order.settle.v1` outbox row for the settler. Deduplicates redeliveries on the
//! AMQP `message_id` via `processed_messages`.

use std::str::FromStr;

use bigdecimal::BigDecimal;
use domain::Money;
use domain::events::{EventEnvelope, ExecuteOrder, SettleOrder};
use domain::ids::{OrderId, TenantId};
use execution_engine::{BuyExecutor, ExecutionInput, ExecutionMode};
use futures_util::StreamExt;
use lapin::message::Delivery;
use lapin::options::{BasicAckOptions, BasicNackOptions};
use sqlx::Row;
use sqlx::postgres::PgPoolOptions;
use tracing_subscriber::{EnvFilter, fmt};
use uuid::Uuid;

/// Durable queue bound to `order.execute.v1`.
const QUEUE: &str = "executor.order.execute";
const CONSUMER_TAG: &str = "zizuh-executor";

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
    let mode = ExecutionMode::from_str(&std::env::var("EXECUTOR_MODE").unwrap_or_default())
        .map_err(|e| anyhow::anyhow!(e))?;

    anyhow::ensure!(
        mode == ExecutionMode::Simulate,
        "portfolio build requires simulate mode"
    );
    let executor = BuyExecutor::new(mode, None);
    let default_tick = 0.0001;

    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&database_url)
        .await?;
    let mq = messaging::connect(&amqp_url).await?;
    let mut consumer =
        messaging::declare_consumer(&mq.channel, QUEUE, ExecuteOrder::TYPE, CONSUMER_TAG).await?;

    tracing::info!(?mode, "zizuh-executor started");

    let mut shutdown = std::pin::pin!(tokio::signal::ctrl_c());
    loop {
        tokio::select! {
            _ = &mut shutdown => {
                tracing::info!("zizuh-executor shutting down");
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
                // `handle` only returns `Err` for *pre-claim* failures (before any
                // order could be placed), which are safe to requeue. Once the
                // dedup claim is committed it always returns `Ok` (ack) — a
                // redelivery would just hit the skip path, so requeue is futile.
                match handle(&pool, &executor, default_tick, &delivery).await {
                    Ok(()) => {
                        delivery.acker.ack(BasicAckOptions::default()).await?;
                    }
                    Err(e) => {
                        tracing::error!(error = %e, "pre-claim failure; requeueing");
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

/// Process one `order.execute.v1` delivery: extract the AMQP `message_id` and
/// payload, then hand off to [`process_delivery`] (the claim-before-execute
/// core). Returns `Err` only for *pre-claim* failures — a missing `message_id`
/// or an unparseable envelope — which are safe to requeue.
async fn handle(
    pool: &sqlx::PgPool,
    executor: &BuyExecutor,
    default_tick: f64,
    delivery: &Delivery,
) -> anyhow::Result<()> {
    let message_id = delivery
        .properties
        .message_id()
        .as_ref()
        .map(|s| s.to_string())
        .ok_or_else(|| anyhow::anyhow!("delivery missing message_id"))?;

    let envelope: EventEnvelope<ExecuteOrder> = serde_json::from_slice(&delivery.data)?;
    process_delivery(
        pool,
        executor,
        default_tick,
        &message_id,
        envelope.payload.order_id,
        envelope.payload.tenant_id,
    )
    .await
}

/// Claim-before-execute core, decoupled from the AMQP [`Delivery`] so it can be
/// driven directly in the idempotency proof tests.
///
/// **Idempotency: claim-before-execute.** [`claim_message`] commits the dedup
/// `processed_messages` claim in its own transaction *before* any order is
/// placed, so a redelivery short-circuits here rather than placing a second set
/// of orders (no double-buy). A crash after the claim leaves the message claimed
/// and *not* retried — the reconciler owns any orphaned MB orders.
///
/// Returns `Err` only for *pre-claim* failures (a claim-time DB error), which
/// are safe to requeue. Once the claim commits it always returns `Ok` (ack): a
/// redelivery would only hit the skip path, so requeue is futile. Post-claim
/// problems are handled in place — an execution error marks the order `failed`;
/// a record-write error leaves the order `pending` for the reconciler.
async fn process_delivery(
    pool: &sqlx::PgPool,
    executor: &BuyExecutor,
    default_tick: f64,
    message_id: &str,
    order_id: OrderId,
    tenant_id: TenantId,
) -> anyhow::Result<()> {
    match claim_message(pool, message_id).await? {
        Claim::Duplicate => {
            tracing::info!(%message_id, "duplicate delivery; already processed");
            return Ok(());
        }
        Claim::Acquired => {}
    }

    // ---- claim committed: from here we always ack (never requeue) ----
    if let Err(e) = process_claimed(pool, executor, default_tick, order_id, tenant_id).await {
        tracing::error!(
            %order_id,
            error = %e,
            "post-claim processing failed; order left for the reconciler"
        );
    }
    Ok(())
}

/// Outcome of attempting to claim a message for processing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Claim {
    /// We inserted the row — this delivery owns processing.
    Acquired,
    /// The row already existed (a redelivery) — the caller must skip.
    Duplicate,
}

/// Claim `message_id` in its own transaction, committed *before* any order is
/// placed. `INSERT ... ON CONFLICT DO NOTHING` against the `processed_messages`
/// primary key is the single serialization point: exactly one delivery sees
/// [`Claim::Acquired`]; every redelivery sees [`Claim::Duplicate`]. This is the
/// real-money safety hinge — it guarantees a redelivered message can never place
/// a second set of orders.
async fn claim_message(pool: &sqlx::PgPool, message_id: &str) -> anyhow::Result<Claim> {
    let mut tx = pool.begin().await?;
    let res = sqlx::query(
        "INSERT INTO processed_messages (message_id) VALUES ($1) ON CONFLICT DO NOTHING",
    )
    .bind(message_id)
    .execute(&mut *tx)
    .await?;
    if res.rows_affected() == 0 {
        tx.rollback().await?;
        return Ok(Claim::Duplicate);
    }
    tx.commit().await?;
    Ok(Claim::Acquired)
}

/// Load the order + quote, run the executor, and record the outcome. Reached
/// only after the message is claimed, so it never returns to the requeue path:
/// an execution failure is absorbed (order marked `failed`); a record-write
/// failure propagates as `Err` purely for logging — the order stays `pending`
/// for the reconciler to settle against any real MB fills.
async fn process_claimed(
    pool: &sqlx::PgPool,
    executor: &BuyExecutor,
    default_tick: f64,
    order_id: OrderId,
    tenant_id: TenantId,
) -> anyhow::Result<()> {
    // Load the order; bail (skip) if it vanished or is already done.
    let Some(row) = sqlx::query("SELECT status, symbol, qty, quote_id FROM orders WHERE id = $1")
        .bind(order_id.as_uuid())
        .fetch_optional(pool)
        .await?
    else {
        tracing::warn!(%order_id, "order not found; nothing to execute");
        return Ok(());
    };
    let status: String = row.try_get("status")?;
    if status == "filled" {
        tracing::info!(%order_id, "order already filled; skipping");
        return Ok(());
    }
    let symbol: String = row.try_get("symbol")?;
    let qty: BigDecimal = row.try_get("qty")?;
    let quote_id: Uuid = row.try_get("quote_id")?;

    let all_in_price: BigDecimal =
        sqlx::query_scalar("SELECT all_in_price FROM quotes WHERE id = $1")
            .bind(quote_id)
            .fetch_one(pool)
            .await?;

    let fills = match executor
        .execute(ExecutionInput {
            order_id,
            symbol,
            qty: Money::from(qty),
            unit_price: Money::from(all_in_price),
            tick: default_tick,
        })
        .await
    {
        Ok(fills) => fills,
        Err(e) => {
            // Execution failed (e.g. price moved beyond the quote cap, or the
            // taker deadline passed). Mark the order failed so the API surfaces
            // it; any orphaned MB orders are the reconciler's concern.
            tracing::error!(%order_id, error = %e, "execution failed; marking order failed");
            sqlx::query("UPDATE orders SET status = 'failed', updated_at = now() WHERE id = $1")
                .bind(order_id.as_uuid())
                .execute(pool)
                .await?;
            return Ok(());
        }
    };

    // One transaction: record fills, mark filled, enqueue settle. (The dedup
    // claim already committed separately, so it is not repeated here.)
    let mut tx = pool.begin().await?;

    for fill in &fills {
        // ON CONFLICT keeps fill recording idempotent on (order_id, mb_order_id)
        // (constraint added in migrations/0003): once that constraint exists a
        // concurrent recovery writing the same MB order id can't abort this tx,
        // and a re-executed message can't duplicate a fill row.
        sqlx::query(
            "INSERT INTO fills (id, order_id, mb_order_id, price, qty, fee) \
             VALUES ($1, $2, $3, $4, $5, $6) \
             ON CONFLICT (order_id, mb_order_id) DO NOTHING",
        )
        .bind(Uuid::now_v7())
        .bind(fill.order_id.as_uuid())
        .bind(&fill.mb_order_id)
        .bind(fill.price.value().clone())
        .bind(fill.qty.value().clone())
        .bind(fill.fee.value().clone())
        .execute(&mut *tx)
        .await?;
    }

    sqlx::query("UPDATE orders SET status = 'filled', updated_at = now() WHERE id = $1")
        .bind(order_id.as_uuid())
        .execute(&mut *tx)
        .await?;

    let settle = EventEnvelope::new(
        SettleOrder::TYPE,
        1,
        SettleOrder {
            order_id,
            tenant_id,
        },
    );
    let payload = serde_json::to_value(&settle)?;
    sqlx::query("INSERT INTO outbox (id, aggregate, event_type, payload) VALUES ($1, $2, $3, $4)")
        .bind(Uuid::now_v7())
        .bind(format!("Order:{order_id}"))
        .bind(SettleOrder::TYPE)
        .bind(payload)
        .execute(&mut *tx)
        .await?;

    tx.commit().await?;
    tracing::info!(%order_id, fills = fills.len(), "executed; settle enqueued");
    Ok(())
}

#[cfg(test)]
mod tests {
    //! F2 idempotency proof — the real-money safety property.
    //!
    //! These DB-backed tests run only when `DATABASE_URL` is set (the
    //! docker-compose Postgres with `migrations/` applied); without it they skip,
    //! so `cargo test` stays green in CI without a database (same convention as
    //! `crates/ledger/tests/ledger_pg.rs`). They run fully in
    //! `EXECUTOR_MODE=simulate` — no MB client, no credentials, no real orders.
    //!
    //!   DATABASE_URL=postgres://zizuh:zizuh@127.0.0.1:5432/zizuh_trading \
    //!     cargo test -p zizuh-executor -- --test-threads=1
    //!
    //! They drive the *production* claim-before-execute path ([`claim_message`] +
    //! [`process_delivery`]) — not a copy — and assert the safety invariants:
    //! redelivering a `message_id` (or restarting mid-message) is skipped by
    //! tx1's `ON CONFLICT`, leaving exactly one `processed_messages` row, no
    //! duplicate fill, and no duplicate `order.settle.v1` side effect.

    use super::*;
    use sqlx::PgPool;

    const TICK: f64 = 0.0001;

    /// Connect to the test Postgres, or return `None` to self-skip when
    /// `DATABASE_URL` is unset.
    async fn pool() -> Option<PgPool> {
        let url = std::env::var("DATABASE_URL").ok()?;
        Some(
            PgPool::connect(&url)
                .await
                .expect("connect to DATABASE_URL"),
        )
    }

    struct Seed {
        tenant_id: TenantId,
        order_id: OrderId,
        message_id: String,
    }

    /// Seed a fresh tenant + active quote + pending order. Every id is unique per
    /// call, so repeated/concurrent runs never collide; assertions filter on
    /// these ids so unrelated rows in a shared dev DB never interfere.
    async fn seed_pending_order(pool: &PgPool) -> Seed {
        let tenant_id = TenantId::new();
        let quote_id = Uuid::now_v7();
        let order_id = OrderId::new();
        let message_id = format!("test-exec-{}", Uuid::now_v7());

        sqlx::query("INSERT INTO tenants (id, name) VALUES ($1, $2)")
            .bind(tenant_id.as_uuid())
            .bind(format!("test-{}", Uuid::now_v7()))
            .execute(pool)
            .await
            .expect("insert tenant");

        sqlx::query(
            "INSERT INTO quotes \
             (id, tenant_id, symbol, qty, mb_price, spread_bps, all_in_price, amount_brl, expires_at) \
             VALUES ($1, $2, 'BTC-BRL', 0.005, 199000, 50, 200000, 1000, now() + interval '1 hour')",
        )
        .bind(quote_id)
        .bind(tenant_id.as_uuid())
        .execute(pool)
        .await
        .expect("insert quote");

        sqlx::query(
            "INSERT INTO orders \
             (id, tenant_id, quote_id, symbol, status, amount_brl, qty, idempotency_key) \
             VALUES ($1, $2, $3, 'BTC-BRL', 'pending', 1000, 0.005, $4)",
        )
        .bind(order_id.as_uuid())
        .bind(tenant_id.as_uuid())
        .bind(quote_id)
        .bind(format!("idem-{}", Uuid::now_v7()))
        .execute(pool)
        .await
        .expect("insert order");

        Seed {
            tenant_id,
            order_id,
            message_id,
        }
    }

    async fn processed_count(pool: &PgPool, message_id: &str) -> i64 {
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM processed_messages WHERE message_id = $1",
        )
        .bind(message_id)
        .fetch_one(pool)
        .await
        .expect("processed_messages count")
    }

    async fn fills_count(pool: &PgPool, order_id: &OrderId) -> i64 {
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM fills WHERE order_id = $1")
            .bind(order_id.as_uuid())
            .fetch_one(pool)
            .await
            .expect("fills count")
    }

    /// One outbox `order.settle.v1` row for this order = one settlement side
    /// effect (the settler then dedups on the settle event's own message_id).
    async fn settle_count(pool: &PgPool, order_id: &OrderId) -> i64 {
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM outbox WHERE event_type = 'order.settle.v1' AND aggregate = $1",
        )
        .bind(format!("Order:{order_id}"))
        .fetch_one(pool)
        .await
        .expect("settle outbox count")
    }

    async fn order_status(pool: &PgPool, order_id: &OrderId) -> String {
        sqlx::query_scalar::<_, String>("SELECT status FROM orders WHERE id = $1")
            .bind(order_id.as_uuid())
            .fetch_one(pool)
            .await
            .expect("order status")
    }

    #[tokio::test]
    async fn concurrent_redelivery_writes_one_fill_and_event() {
        let Some(pool) = pool().await else {
            eprintln!("DATABASE_URL unset; skipping concurrent redelivery");
            return;
        };
        let seed = seed_pending_order(&pool).await;
        let executor = simulate_executor();
        let deliver = || {
            process_delivery(
                &pool,
                &executor,
                TICK,
                &seed.message_id,
                seed.order_id,
                seed.tenant_id,
            )
        };
        let (first, replay) = tokio::join!(deliver(), deliver());
        first.expect("first attempt");
        replay.expect("concurrent retry");
        assert_eq!(processed_count(&pool, &seed.message_id).await, 1);
        assert_eq!(fills_count(&pool, &seed.order_id).await, 1);
        assert_eq!(settle_count(&pool, &seed.order_id).await, 1);
    }

    fn simulate_executor() -> BuyExecutor {
        BuyExecutor::new(ExecutionMode::Simulate, None)
    }

    /// Redelivering the same `message_id` after a successful execution must not
    /// double-process: tx1's `ON CONFLICT` skips it, leaving exactly one
    /// `processed_messages` row, one fill, and one settle side effect.
    #[tokio::test]
    async fn redelivery_does_not_duplicate_fill_or_settle() {
        let Some(pool) = pool().await else {
            eprintln!("DATABASE_URL unset; skipping F2 idempotency proof");
            return;
        };
        let exec = simulate_executor();
        let seed = seed_pending_order(&pool).await;

        // First delivery drives the real claim path: claim acquired → simulate fill.
        process_delivery(
            &pool,
            &exec,
            TICK,
            &seed.message_id,
            seed.order_id,
            seed.tenant_id,
        )
        .await
        .expect("first delivery");

        assert_eq!(
            processed_count(&pool, &seed.message_id).await,
            1,
            "one claim"
        );
        assert_eq!(fills_count(&pool, &seed.order_id).await, 1, "one fill");
        assert_eq!(order_status(&pool, &seed.order_id).await, "filled");
        assert_eq!(settle_count(&pool, &seed.order_id).await, 1, "one settle");

        // Isolate the dedup hinge: the redelivery's claim must report `Duplicate`.
        // Asserting this directly proves tx1's `ON CONFLICT` skip *independently*
        // of the `status=='filled'` short-circuit in `process_claimed` — without
        // it, a broken claim would still leave one fill/settle (the filled guard
        // would mask it), so this is what makes the test fail on a broken dedup.
        assert_eq!(
            claim_message(&pool, &seed.message_id)
                .await
                .expect("redelivery claim"),
            Claim::Duplicate,
            "ON CONFLICT must skip the redelivered message_id"
        );

        // Redelivery of the SAME message_id (at-least-once delivery): the full
        // end-to-end path must produce no duplicate side effects either.
        process_delivery(
            &pool,
            &exec,
            TICK,
            &seed.message_id,
            seed.order_id,
            seed.tenant_id,
        )
        .await
        .expect("redelivery");

        // The safety property: nothing duplicated.
        assert_eq!(
            processed_count(&pool, &seed.message_id).await,
            1,
            "still exactly one processed_messages row"
        );
        assert_eq!(
            fills_count(&pool, &seed.order_id).await,
            1,
            "no duplicate fill"
        );
        assert_eq!(order_status(&pool, &seed.order_id).await, "filled");
        assert_eq!(
            settle_count(&pool, &seed.order_id).await,
            1,
            "no duplicate settlement side effect"
        );
    }

    /// A crash *after* the claim commits but *before* processing must never be
    /// re-executed on redelivery: the claim already persists, so the redelivery
    /// is skipped — no fill, no settle, order untouched. (Orphan recovery is the
    /// reconciler's job; the safety property proven here is "never processed
    /// twice", even across a restart mid-message.)
    #[tokio::test]
    async fn claim_persists_across_restart_so_redelivery_is_skipped() {
        let Some(pool) = pool().await else {
            eprintln!("DATABASE_URL unset; skipping F2 idempotency proof");
            return;
        };
        let exec = simulate_executor();
        let seed = seed_pending_order(&pool).await;

        // Simulate "executor crashed mid-message": tx1 claim committed, but
        // process_claimed never ran.
        assert_eq!(
            claim_message(&pool, &seed.message_id)
                .await
                .expect("initial claim"),
            Claim::Acquired,
        );

        // Redelivery after restart drives the real path; it must find the claim.
        process_delivery(
            &pool,
            &exec,
            TICK,
            &seed.message_id,
            seed.order_id,
            seed.tenant_id,
        )
        .await
        .expect("redelivery after restart");

        assert_eq!(
            processed_count(&pool, &seed.message_id).await,
            1,
            "exactly one claim across the restart"
        );
        assert_eq!(
            fills_count(&pool, &seed.order_id).await,
            0,
            "claimed-but-crashed message is not re-executed"
        );
        assert_eq!(
            settle_count(&pool, &seed.order_id).await,
            0,
            "no settlement for an un-executed order"
        );
        assert_eq!(
            order_status(&pool, &seed.order_id).await,
            "pending",
            "order left untouched for the reconciler"
        );
    }

    /// Direct check of the serialization hinge: the first claim of an id wins,
    /// every subsequent claim of the same id reports `Duplicate`, and exactly one
    /// row lands.
    #[tokio::test]
    async fn claim_message_is_won_exactly_once() {
        let Some(pool) = pool().await else {
            eprintln!("DATABASE_URL unset; skipping F2 idempotency proof");
            return;
        };
        let message_id = format!("test-claim-{}", Uuid::now_v7());

        assert_eq!(
            claim_message(&pool, &message_id).await.unwrap(),
            Claim::Acquired
        );
        assert_eq!(
            claim_message(&pool, &message_id).await.unwrap(),
            Claim::Duplicate
        );
        assert_eq!(
            claim_message(&pool, &message_id).await.unwrap(),
            Claim::Duplicate
        );
        assert_eq!(processed_count(&pool, &message_id).await, 1);
    }
}
