//! On-chain stablecoin delivery worker (fund-out).
//!
//! Consumes `order.deliver.v1` and delivers the bought stablecoin to the end
//! user's external wallet on-chain, then tracks the transfer to a required
//! confirmation depth and emits `order.delivered.v1`. The *how* of building and
//! broadcasting a transfer lives in [`delivery_engine`]; this service owns the
//! durable state machine around it.
//!
//! ## Idempotency: claim-before-send
//!
//! Moving customer funds twice is unacceptable, so the `deliveries` table
//! (`order_id` PRIMARY KEY) is the single serialization point. On each delivery
//! command we `INSERT ... ON CONFLICT (order_id) DO NOTHING` in its own committed
//! statement **before** any broadcast. Exactly one delivery wins the claim and
//! broadcasts; a concurrent consumer or a redelivered message sees the existing
//! row and routes on its status instead of broadcasting again. This is the same
//! claim-before-act hinge the executor uses, scoped to the order rather than the
//! message id (so it also dedups across distinct redelivered envelopes).
//!
//! ## Lifecycle
//!
//! `claimed → broadcast → confirmed`, or `→ failed` (terminal). The consumer
//! drives `claimed → broadcast`; a periodic sweep polls `broadcast` rows for
//! confirmation depth and drives `broadcast → confirmed` (emitting the event) or
//! `broadcast → failed` (on-chain revert). Emitting the delivered event and the
//! `confirmed` write share one transaction guarded by `WHERE status='broadcast'`,
//! so the event is enqueued exactly once even if two sweeps race.
//!
//! ## Safety: no signer in this build
//!
//! In `DELIVERY_MODE=evm` the engine is a real JSON-RPC client but ships with **no
//! signer** (see [`delivery_engine`]): a broadcast attempt returns
//! [`DeliveryError::SignerUnavailable`], which we record and leave `claimed`
//! (surfaced by the reconciler) rather than failing the order. Live fund-out
//! waits on a custody-reviewed key, provisioned separately. The default
//! (`simulate`) needs no network and no keys.

mod compliance_gate;
mod config;
mod screener;

use std::time::Duration;

use compliance::{KycEnforcement, WalletScreener};
use compliance_gate::{Gate2Decision, run_gate2};
use config::DelivererConfig;
use delivery_engine::{
    Broadcast, ConfirmationStatus, Deliverer, DeliveryError, DeliveryMode, DeliveryRequest,
    EvmRpcDelivery, OnchainDelivery, SimulateDelivery,
};
use domain::events::{DeliverOrder, EventEnvelope, OrderDelivered};
use domain::ids::{OrderId, TenantId};
use domain::onramp::DeliveryTarget;
use futures_util::StreamExt;
use lapin::message::Delivery;
use lapin::options::{BasicAckOptions, BasicNackOptions};
use screener::SimulateScreener;
use sqlx::Row;
use sqlx::postgres::PgPoolOptions;
use tokio::time::{MissedTickBehavior, interval};
use tracing_subscriber::{EnvFilter, fmt};
use uuid::Uuid;

/// Durable queue bound to `order.deliver.v1`.
const QUEUE: &str = "deliverer.order.deliver";
const CONSUMER_TAG: &str = "zizuh-deliverer";

/// Namespace for the deterministic `order.delivered.v1` outbox id. Deriving the
/// outbox row id (which becomes the AMQP `message_id`) as `v5(namespace,
/// order_id)` makes a re-emit a no-op via the outbox PK — the same trick the
/// reconciler uses for its recover-forward settle message. A fixed, unique
/// constant (not shared with any other event's namespace).
const DELIVERED_NAMESPACE: Uuid = Uuid::from_u128(0x6b0f_d31a_9c47_4e28_8a1b_2c3d_4e5f_6071);

/// The deterministic outbox id for an order's `order.delivered.v1` event.
fn delivered_message_id(order_id: Uuid) -> Uuid {
    Uuid::new_v5(&DELIVERED_NAMESPACE, order_id.as_bytes())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Configuration must be explicit. Never read a parent directory’s .env.
    fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let cfg = DelivererConfig::from_env()?;
    anyhow::ensure!(
        matches!(cfg.mode, DeliveryMode::Simulate),
        "portfolio build requires simulate mode"
    );
    let deliverer = build_deliverer(&cfg)?;
    // Gate 2 wallet screener. Until the vendor adapter lands (DOLA-23) this is the
    // in-process simulator (clean by default); it never moves money on its own.
    let screener = SimulateScreener::new();

    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&cfg.database_url)
        .await?;
    let mq = messaging::connect(&cfg.amqp_url).await?;
    let mut consumer =
        messaging::declare_consumer(&mq.channel, QUEUE, DeliverOrder::TYPE, CONSUMER_TAG).await?;

    tracing::info!(
        mode = ?cfg.mode,
        min_confirmations = cfg.min_confirmations,
        sweep_secs = cfg.sweep_secs,
        sweep_batch = cfg.sweep_batch,
        kyc_enforcement = %cfg.kyc_enforcement,
        "zizuh-deliverer started"
    );
    if cfg.kyc_enforcement == KycEnforcement::Enforce {
        // Gate 2 can now halt a delivery. Loud on purpose — flipping enforce in
        // production is a governance decision (DOLA-16 §8), and a held delivery
        // means a customer's funds are deliberately not going out.
        tracing::warn!(
            "KYC_ENFORCEMENT=enforce: Gate 2 will BLOCK on-chain delivery to a \
             non-clear destination wallet"
        );
    }

    let mut sweep = interval(Duration::from_secs(cfg.sweep_secs.max(1)));
    // A slow sweep should delay the next tick, not fire a catch-up burst.
    sweep.set_missed_tick_behavior(MissedTickBehavior::Delay);

    let mut shutdown = std::pin::pin!(tokio::signal::ctrl_c());
    loop {
        tokio::select! {
            _ = &mut shutdown => {
                tracing::info!("zizuh-deliverer shutting down");
                break;
            }
            _ = sweep.tick() => {
                if let Err(e) = sweep_once(&pool, &deliverer, &cfg).await {
                    tracing::error!(error = %e, "confirmation sweep failed");
                }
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
                // `handle` returns `Err` only for transient failures that are safe
                // to retry (an unparseable envelope, or a transport/RPC error
                // *after* the claim, where the row stays `claimed` for the retry to
                // recover). Terminal and already-done outcomes return `Ok` (ack).
                match handle(&pool, &deliverer, cfg.kyc_enforcement, &screener, &delivery).await {
                    Ok(()) => {
                        delivery.acker.ack(BasicAckOptions::default()).await?;
                    }
                    Err(e) => {
                        tracing::error!(error = %e, "delivery failed; requeueing");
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

/// Build the configured delivery backend. The EVM backend is constructed
/// **without a signer** — live broadcast is intentionally fail-closed until a
/// custody-reviewed key is provisioned (see the crate-level safety note).
fn build_deliverer(cfg: &DelivererConfig) -> anyhow::Result<Deliverer> {
    match cfg.mode {
        DeliveryMode::Simulate => Ok(Deliverer::Simulate(SimulateDelivery::new())),
        DeliveryMode::Evm => {
            let rpc_url = cfg
                .evm_rpc_url
                .clone()
                .ok_or_else(|| anyhow::anyhow!("EVM_RPC_URL is required when DELIVERY_MODE=evm"))?;
            let evm = EvmRpcDelivery::new(rpc_url)?;
            tracing::warn!(
                "DELIVERY_MODE=evm with no signer: broadcasts are fail-closed \
                 (SignerUnavailable) until a custody-reviewed key is provisioned"
            );
            Ok(Deliverer::Evm(evm))
        }
    }
}

/// Outcome of claiming and attempting to broadcast one delivery command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ClaimOutcome {
    /// We won the claim (or recovered a crashed claim) and broadcast the
    /// transfer; the row is now `broadcast`.
    Broadcast { tx_hash: String },
    /// A prior delivery already broadcast this order; row is `broadcast`.
    AlreadyInFlight,
    /// A prior delivery already confirmed this order; row is `confirmed`.
    AlreadyConfirmed,
    /// A prior delivery terminally failed this order; row is `failed`.
    AlreadyFailed,
    /// The claim is held but no signer is provisioned, so nothing was broadcast.
    /// Row stays `claimed`; the reconciler surfaces it as stuck.
    AwaitingSigner,
    /// The request could not be encoded (permanent). Row marked `failed`.
    RejectedInvalid,
    /// Gate 2 blocked this delivery under `enforce` (non-clear destination
    /// wallet). Nothing was broadcast; the row is now `blocked` and a
    /// `compliance_cases` row is open. Ack — a retry must not re-attempt.
    ComplianceBlocked,
    /// A prior delivery was already blocked by Gate 2; row is `blocked`. Routed
    /// here on redelivery so we never re-screen or open a duplicate case.
    AlreadyBlocked,
}

/// Process one `order.deliver.v1` delivery: parse the envelope and claim+broadcast.
///
/// Generic over the [`WalletScreener`] so the Gate 2 screen backend (the in-process
/// simulator today, a vendor adapter under DOLA-23) is injected rather than baked in.
async fn handle<S: WalletScreener>(
    pool: &sqlx::PgPool,
    deliverer: &Deliverer,
    mode: KycEnforcement,
    screener: &S,
    delivery: &Delivery,
) -> anyhow::Result<()> {
    let envelope: EventEnvelope<DeliverOrder> = serde_json::from_slice(&delivery.data)?;
    let cmd = envelope.payload;
    let outcome = claim_and_broadcast(pool, deliverer, mode, screener, &cmd).await?;
    tracing::info!(order_id = %cmd.order_id, ?outcome, "delivery handled");
    Ok(())
}

/// Claim the delivery (idempotent on `order_id`) and, if we own the claim,
/// broadcast the on-chain transfer.
///
/// **Claim-before-send.** The `INSERT ... ON CONFLICT (order_id) DO NOTHING` is
/// committed (autocommit, no surrounding tx) *before* any broadcast, so the claim
/// persists even if we crash mid-broadcast. On conflict we route on the existing
/// row's status. A surviving `claimed` row means a prior attempt crashed between
/// claim and the `broadcast` write — we re-broadcast to recover. (For a live EVM
/// signer this recover path needs nonce-pinned, pre-send persistence to stay
/// exactly-once across a crash; the production binary has no signer today, so the
/// double-send window is structurally closed until that is wired with custody.)
pub(crate) async fn claim_and_broadcast<S: WalletScreener>(
    pool: &sqlx::PgPool,
    deliverer: &Deliverer,
    mode: KycEnforcement,
    screener: &S,
    cmd: &DeliverOrder,
) -> anyhow::Result<ClaimOutcome> {
    let order_uuid = cmd.order_id.as_uuid();
    let target_json = serde_json::to_value(&cmd.delivery)?;

    let claim = sqlx::query(
        "INSERT INTO deliveries \
         (order_id, tenant_id, target, token_address, token_decimals, amount, status) \
         VALUES ($1, $2, $3, $4, $5, $6, 'claimed') \
         ON CONFLICT (order_id) DO NOTHING",
    )
    .bind(order_uuid)
    .bind(cmd.tenant_id.as_uuid())
    .bind(&target_json)
    .bind(&cmd.token_address)
    .bind(i16::from(cmd.token_decimals))
    .bind(cmd.amount.value().clone())
    .execute(pool)
    .await?;

    if claim.rows_affected() == 0 {
        // Already claimed — decide by status. Anything but `claimed` is a prior
        // delivery we must not duplicate; `claimed` means recover (re-broadcast).
        let status: String =
            sqlx::query_scalar("SELECT status FROM deliveries WHERE order_id = $1")
                .bind(order_uuid)
                .fetch_one(pool)
                .await?;
        match status.as_str() {
            "broadcast" => return Ok(ClaimOutcome::AlreadyInFlight),
            "confirmed" => return Ok(ClaimOutcome::AlreadyConfirmed),
            "failed" => return Ok(ClaimOutcome::AlreadyFailed),
            // A prior Gate 2 enforce-block already held this delivery. Route here
            // before re-screening so a redelivery never re-runs the gate or opens
            // a duplicate compliance case.
            "blocked" => return Ok(ClaimOutcome::AlreadyBlocked),
            "claimed" => { /* prior crash between claim and broadcast: recover below */ }
            other => anyhow::bail!("delivery {order_uuid} in unexpected status '{other}'"),
        }
    }

    // Gate 2: screen the destination wallet before any broadcast. Under `off`
    // this is inert (returns Proceed immediately); under `enforce` a non-clear
    // verdict flips the row to `blocked` and we stop here without broadcasting.
    // Runs on both the fresh-claim and the recover (`claimed`) path, so a wallet
    // is never funded out without having passed the gate in this build.
    if run_gate2(pool, mode, screener, cmd).await? == Gate2Decision::Blocked {
        return Ok(ClaimOutcome::ComplianceBlocked);
    }

    let req = DeliveryRequest {
        order_id: cmd.order_id,
        target: cmd.delivery.clone(),
        amount: cmd.amount.clone(),
        token_address: cmd.token_address.clone(),
        token_decimals: cmd.token_decimals,
    };

    match deliverer.broadcast(&req).await {
        Ok(Broadcast { tx_hash }) => {
            sqlx::query(
                "UPDATE deliveries \
                 SET status = 'broadcast', tx_hash = $1, last_error = NULL, updated_at = now() \
                 WHERE order_id = $2 AND status = 'claimed'",
            )
            .bind(&tx_hash)
            .bind(order_uuid)
            .execute(pool)
            .await?;
            Ok(ClaimOutcome::Broadcast { tx_hash })
        }
        Err(DeliveryError::SignerUnavailable) => {
            // Fail-closed, not failed: record why and leave the claim in place so
            // a later run (once a signer exists) recovers it. Ack — requeue-spin
            // would not help; the reconciler alerts on the stuck `claimed` row.
            record_error(
                pool,
                order_uuid,
                "signer unavailable: live broadcast disabled",
            )
            .await?;
            Ok(ClaimOutcome::AwaitingSigner)
        }
        Err(e @ DeliveryError::InvalidRequest(_)) => {
            // Permanent: the request can't be encoded (e.g. dust below the token's
            // decimals). Mark `failed` so it is not retried; the reconciler/alerts
            // pick it up. Never requeue a poison message.
            sqlx::query(
                "UPDATE deliveries SET status = 'failed', last_error = $1, updated_at = now() \
                 WHERE order_id = $2 AND status = 'claimed'",
            )
            .bind(e.to_string())
            .bind(order_uuid)
            .execute(pool)
            .await?;
            Ok(ClaimOutcome::RejectedInvalid)
        }
        Err(e) => {
            // Transient (transport / rpc / malformed): record and bubble up so the
            // message is nacked+requeued. The row stays `claimed`, so the retry
            // re-enters the recover path above. DeliveryError strings never carry
            // secrets (transport/RPC text only), so recording them is safe.
            record_error(pool, order_uuid, &e.to_string()).await?;
            Err(anyhow::anyhow!(
                "transient broadcast failure for {order_uuid}: {e}"
            ))
        }
    }
}

/// Record a non-terminal error on a `claimed` row without advancing its status or
/// bumping `updated_at` — preserving the claim clock the reconciler ages against.
/// Reused by the Gate 2 fail-closed path (`compliance_gate`).
pub(crate) async fn record_error(
    pool: &sqlx::PgPool,
    order_uuid: Uuid,
    msg: &str,
) -> anyhow::Result<()> {
    sqlx::query("UPDATE deliveries SET last_error = $1 WHERE order_id = $2 AND status = 'claimed'")
        .bind(msg)
        .bind(order_uuid)
        .execute(pool)
        .await?;
    Ok(())
}

/// Per-sweep counters for the summary line.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SweepStats {
    pub scanned: usize,
    pub confirmed: usize,
    pub pending: usize,
    pub failed: usize,
    /// A confirm we observed but a racing sweep had already committed.
    pub already: usize,
    pub errors: usize,
}

/// One confirmation sweep: poll each `broadcast` delivery for its depth and drive
/// `broadcast → confirmed` (emit `order.delivered.v1`) or `broadcast → failed`.
///
/// Oldest-first and batched, served by `idx_deliveries_status_updated_at`. A
/// still-mining tx updates its observed depth *without* bumping `updated_at`, so
/// the row's age keeps reflecting time-since-broadcast for the reconciler's
/// stuck-broadcast detection.
pub(crate) async fn sweep_once(
    pool: &sqlx::PgPool,
    deliverer: &Deliverer,
    cfg: &DelivererConfig,
) -> anyhow::Result<SweepStats> {
    let rows = sqlx::query(
        "SELECT order_id, tenant_id, target::text AS target, tx_hash, confirmations \
         FROM deliveries \
         WHERE status = 'broadcast' AND tx_hash IS NOT NULL \
         ORDER BY updated_at \
         LIMIT $1",
    )
    .bind(cfg.sweep_batch)
    .fetch_all(pool)
    .await?;

    let mut stats = SweepStats {
        scanned: rows.len(),
        ..SweepStats::default()
    };

    for row in rows {
        let order_uuid: Uuid = row.try_get("order_id")?;
        let tenant_uuid: Uuid = row.try_get("tenant_id")?;
        let target_text: String = row.try_get("target")?;
        let tx_hash: String = row.try_get("tx_hash")?;

        match deliverer.confirmation(&tx_hash).await {
            Ok(conf) => match conf.status {
                ConfirmationStatus::Mined if conf.confirmations >= cfg.min_confirmations => {
                    // Read JSONB via ::text + parse, matching the outbox-relay's
                    // convention (the workspace reads JSON as text, not Value).
                    let target: DeliveryTarget = serde_json::from_str(&target_text)?;
                    if confirm_and_emit(
                        pool,
                        order_uuid,
                        tenant_uuid,
                        target,
                        &tx_hash,
                        conf.confirmations,
                    )
                    .await?
                    {
                        stats.confirmed += 1;
                    } else {
                        stats.already += 1;
                    }
                }
                ConfirmationStatus::Mined => {
                    // Mined but not deep enough: record progress, keep `updated_at`.
                    sqlx::query(
                        "UPDATE deliveries SET confirmations = $1 \
                         WHERE order_id = $2 AND status = 'broadcast'",
                    )
                    .bind(i64::try_from(conf.confirmations).unwrap_or(i64::MAX))
                    .bind(order_uuid)
                    .execute(pool)
                    .await?;
                    stats.pending += 1;
                }
                ConfirmationStatus::Pending => {
                    stats.pending += 1;
                }
                ConfirmationStatus::Failed => {
                    sqlx::query(
                        "UPDATE deliveries SET status = 'failed', last_error = 'on-chain revert', \
                         updated_at = now() WHERE order_id = $1 AND status = 'broadcast'",
                    )
                    .bind(order_uuid)
                    .execute(pool)
                    .await?;
                    stats.failed += 1;
                }
            },
            Err(e) => {
                stats.errors += 1;
                tracing::warn!(
                    order_id = %order_uuid,
                    error = %e,
                    "confirmation check failed; will retry next sweep"
                );
            }
        }
    }

    tracing::info!(
        target: "deliverer_metrics",
        scanned = stats.scanned,
        confirmed = stats.confirmed,
        pending = stats.pending,
        failed = stats.failed,
        already = stats.already,
        errors = stats.errors,
        "confirmation sweep complete"
    );
    Ok(stats)
}

/// Atomically mark a delivery `confirmed` and enqueue `order.delivered.v1`.
///
/// The `UPDATE ... WHERE status='broadcast'` is the exactly-once guard: only the
/// first sweep to win the row enqueues the event. The status flip and the outbox
/// insert share one transaction, and the outbox id is deterministic
/// (`v5(namespace, order_id)`) with `ON CONFLICT (id) DO NOTHING`, so even a
/// double-commit can never enqueue the delivered event twice. Returns `true` if
/// this call performed the confirm, `false` if another sweep had already done it.
pub(crate) async fn confirm_and_emit(
    pool: &sqlx::PgPool,
    order_uuid: Uuid,
    tenant_uuid: Uuid,
    target: DeliveryTarget,
    tx_hash: &str,
    confirmations: u64,
) -> anyhow::Result<bool> {
    let mut tx = pool.begin().await?;

    let updated = sqlx::query(
        "UPDATE deliveries \
         SET status = 'confirmed', confirmations = $1, last_error = NULL, updated_at = now() \
         WHERE order_id = $2 AND status = 'broadcast'",
    )
    .bind(i64::try_from(confirmations).unwrap_or(i64::MAX))
    .bind(order_uuid)
    .execute(&mut *tx)
    .await?;

    if updated.rows_affected() == 0 {
        // A racing sweep already confirmed this row — emit exactly once.
        tx.rollback().await?;
        return Ok(false);
    }

    let delivered = EventEnvelope::new(
        OrderDelivered::TYPE,
        1,
        OrderDelivered {
            order_id: OrderId::from_uuid(order_uuid),
            tenant_id: TenantId::from_uuid(tenant_uuid),
            delivery: target,
            tx_hash: tx_hash.to_string(),
            confirmations,
        },
    );
    let payload = serde_json::to_value(&delivered)?;

    sqlx::query(
        "INSERT INTO outbox (id, aggregate, event_type, payload) \
         VALUES ($1, $2, $3, $4) ON CONFLICT (id) DO NOTHING",
    )
    .bind(delivered_message_id(order_uuid))
    .bind(format!("Order:{order_uuid}"))
    .bind(OrderDelivered::TYPE)
    .bind(payload)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    //! DOLA-14 idempotency + exactly-once proofs. DB-backed tests run only when
    //! `DATABASE_URL` is set (the docker-compose Postgres with `migrations/`
    //! applied); otherwise they self-skip so `cargo test` stays green without a
    //! database — the same convention as the executor/reconciler suites. They run
    //! the `simulate` backend: no network, no keys.
    //!
    //!   DATABASE_URL=postgres://zizuh:zizuh@127.0.0.1:5432/zizuh_trading \
    //!     cargo test -p zizuh-deliverer -- --test-threads=1

    use super::*;
    use domain::Money;
    use domain::onramp::{Chain, Stablecoin};
    use sqlx::PgPool;

    async fn pool() -> Option<PgPool> {
        let url = std::env::var("DATABASE_URL").ok()?;
        match PgPool::connect(&url).await {
            Ok(p) => Some(p),
            Err(e) => {
                eprintln!("skipping deliverer DB test (cannot connect): {e}");
                None
            }
        }
    }

    fn test_cfg() -> DelivererConfig {
        DelivererConfig {
            database_url: String::new(),
            amqp_url: String::new(),
            mode: DeliveryMode::Simulate,
            evm_rpc_url: None,
            min_confirmations: 12, // simulate reports 64, so a sweep confirms.
            sweep_secs: 15,
            sweep_batch: 10_000,
            kyc_enforcement: KycEnforcement::Off,
        }
    }

    /// A fresh tenant + `order.deliver.v1` command for an EVM USDC transfer. Unique
    /// ids per call so runs never collide in a shared dev DB.
    fn deliver_cmd(amount: &str) -> DeliverOrder {
        DeliverOrder {
            order_id: OrderId::new(),
            tenant_id: TenantId::new(),
            delivery: DeliveryTarget::new(
                Chain::Polygon,
                Stablecoin::Usdc,
                "0x52908400098527886E0F7030069857D2E4169EE7",
            )
            .expect("valid evm address"),
            amount: Money::parse(amount).expect("valid money"),
            token_address: format!("0x{:040x}", 42_u64),
            token_decimals: 6,
        }
    }

    async fn delivery_row(pool: &PgPool, order_id: OrderId) -> Option<(String, Option<String>)> {
        sqlx::query("SELECT status, tx_hash FROM deliveries WHERE order_id = $1")
            .bind(order_id.as_uuid())
            .fetch_optional(pool)
            .await
            .expect("query delivery row")
            .map(|r| {
                (
                    r.try_get::<String, _>("status").expect("status"),
                    r.try_get::<Option<String>, _>("tx_hash").expect("tx_hash"),
                )
            })
    }

    async fn delivery_count(pool: &PgPool, order_id: OrderId) -> i64 {
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM deliveries WHERE order_id = $1")
            .bind(order_id.as_uuid())
            .fetch_one(pool)
            .await
            .expect("delivery count")
    }

    async fn delivered_outbox_count(pool: &PgPool, order_id: OrderId) -> i64 {
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM outbox WHERE event_type = 'order.delivered.v1' AND aggregate = $1",
        )
        .bind(format!("Order:{}", order_id.as_uuid()))
        .fetch_one(pool)
        .await
        .expect("delivered outbox count")
    }

    /// Claiming the same order twice broadcasts exactly once: the second call sees
    /// the in-flight row and reports `AlreadyInFlight`, leaving one row at
    /// `broadcast` with the deterministic simulated tx hash.
    #[tokio::test]
    async fn claim_and_broadcast_is_idempotent_per_order() {
        let Some(pool) = pool().await else {
            eprintln!("DATABASE_URL unset; skipping deliverer idempotency proof");
            return;
        };
        let deliverer = Deliverer::Simulate(SimulateDelivery::new());
        let cmd = deliver_cmd("100.00");

        let first = claim_and_broadcast(
            &pool,
            &deliverer,
            KycEnforcement::Off,
            &SimulateScreener::new(),
            &cmd,
        )
        .await
        .expect("first claim");
        let expected_tx = SimulateDelivery::tx_hash_for(cmd.order_id);
        assert_eq!(
            first,
            ClaimOutcome::Broadcast {
                tx_hash: expected_tx.clone()
            },
            "first claim broadcasts"
        );

        // Redelivery / concurrent consumer: must not broadcast again.
        let second = claim_and_broadcast(
            &pool,
            &deliverer,
            KycEnforcement::Off,
            &SimulateScreener::new(),
            &cmd,
        )
        .await
        .expect("redelivery claim");
        assert_eq!(
            second,
            ClaimOutcome::AlreadyInFlight,
            "redelivery must not re-broadcast"
        );

        assert_eq!(
            delivery_count(&pool, cmd.order_id).await,
            1,
            "exactly one row"
        );
        let (status, tx_hash) = delivery_row(&pool, cmd.order_id).await.expect("row exists");
        assert_eq!(status, "broadcast");
        assert_eq!(tx_hash.as_deref(), Some(expected_tx.as_str()));
    }

    /// The sweep confirms a broadcast delivery and enqueues `order.delivered.v1`
    /// exactly once — a second sweep finds the row already `confirmed` and emits
    /// nothing new.
    #[tokio::test]
    async fn sweep_confirms_and_emits_exactly_once() {
        let Some(pool) = pool().await else {
            eprintln!("DATABASE_URL unset; skipping deliverer exactly-once proof");
            return;
        };
        let deliverer = Deliverer::Simulate(SimulateDelivery::new());
        let cfg = test_cfg();
        let cmd = deliver_cmd("250.00");

        claim_and_broadcast(
            &pool,
            &deliverer,
            KycEnforcement::Off,
            &SimulateScreener::new(),
            &cmd,
        )
        .await
        .expect("broadcast");

        let s1 = sweep_once(&pool, &deliverer, &cfg)
            .await
            .expect("first sweep");
        assert!(s1.confirmed >= 1, "our broadcast row should confirm");

        let (status, _) = delivery_row(&pool, cmd.order_id).await.expect("row exists");
        assert_eq!(status, "confirmed");
        assert_eq!(
            delivered_outbox_count(&pool, cmd.order_id).await,
            1,
            "exactly one delivered event enqueued"
        );

        // A second sweep must not re-confirm or re-emit.
        let _ = sweep_once(&pool, &deliverer, &cfg)
            .await
            .expect("second sweep");
        assert_eq!(
            delivered_outbox_count(&pool, cmd.order_id).await,
            1,
            "no duplicate delivered event"
        );
    }

    /// An unencodable request (sub-base-unit dust for the token's decimals) is
    /// terminal: the row is marked `failed` and nothing is broadcast or emitted.
    #[tokio::test]
    async fn unencodable_request_is_marked_failed() {
        let Some(pool) = pool().await else {
            eprintln!("DATABASE_URL unset; skipping deliverer poison-message proof");
            return;
        };
        // Simulate validates only positivity; a zero amount is the portable way to
        // trigger InvalidRequest deterministically without the EVM encoder.
        let deliverer = Deliverer::Simulate(SimulateDelivery::new());
        let cmd = deliver_cmd("0.00");

        let outcome = claim_and_broadcast(
            &pool,
            &deliverer,
            KycEnforcement::Off,
            &SimulateScreener::new(),
            &cmd,
        )
        .await
        .expect("claim");
        assert_eq!(outcome, ClaimOutcome::RejectedInvalid);

        let (status, tx_hash) = delivery_row(&pool, cmd.order_id).await.expect("row exists");
        assert_eq!(status, "failed");
        assert!(tx_hash.is_none(), "nothing broadcast");
        assert_eq!(
            delivered_outbox_count(&pool, cmd.order_id).await,
            0,
            "no delivered event for a failed delivery"
        );
    }

    /// The delivered-event outbox id is a pure function of the order id, so a
    /// re-emit collides on the outbox PK (the exactly-once backstop).
    #[test]
    fn delivered_message_id_is_deterministic() {
        let id = Uuid::now_v7();
        assert_eq!(delivered_message_id(id), delivered_message_id(id));
        assert_ne!(
            delivered_message_id(id),
            delivered_message_id(Uuid::now_v7())
        );
    }

    // ---- Gate 2 (DOLA-25): destination-wallet screen ------------------------
    //
    // These exercise the I/O wiring against a real database: the persist path's
    // FKs to `tenants`/`orders`, the `deliveries` hold, and the
    // `wallet_screenings`/`compliance_cases` audit. The pure decision itself
    // (mode × verdict → status/blocked) is unit-tested in `crates/compliance`.

    use compliance::{WalletRisk, WalletScreen};

    /// A screener that always errors — the only way to reach the enforce
    /// fail-closed branch, since the production [`SimulateScreener`] is infallible.
    #[derive(Debug, thiserror::Error)]
    #[error("screen backend unavailable")]
    struct FailingScreenError;

    struct FailingScreener;

    impl WalletScreener for FailingScreener {
        type Error = FailingScreenError;

        async fn screen_wallet(
            &self,
            _chain: Chain,
            _address: &domain::WalletAddress,
        ) -> Result<WalletScreen, Self::Error> {
            Err(FailingScreenError)
        }
    }

    /// Seed `tenants` + `quotes` + `orders` for `cmd` so the Gate 2 persist path's
    /// FKs resolve (`wallet_screenings`/`compliance_cases` → tenants/orders, and
    /// the `orders.compliance_status` write). The order starts `pending` with the
    /// default `compliance_status='not_required'`. Ids come from `cmd`, which is
    /// unique per `deliver_cmd` call, so runs never collide in a shared dev DB.
    async fn seed_order(pool: &PgPool, cmd: &DeliverOrder) {
        let tenant = cmd.tenant_id.as_uuid();
        let order = cmd.order_id.as_uuid();
        let quote = Uuid::now_v7();

        sqlx::query("INSERT INTO tenants (id, name) VALUES ($1, $2)")
            .bind(tenant)
            .bind(format!("gate2-{tenant}"))
            .execute(pool)
            .await
            .expect("insert tenant");

        sqlx::query(
            "INSERT INTO quotes \
             (id, tenant_id, symbol, qty, mb_price, spread_bps, all_in_price, amount_brl, expires_at) \
             VALUES ($1, $2, 'USDC-BRL', 100, 5.5, 50, 5.5275, 552.75, now() + interval '1 hour')",
        )
        .bind(quote)
        .bind(tenant)
        .execute(pool)
        .await
        .expect("insert quote");

        sqlx::query(
            "INSERT INTO orders \
             (id, tenant_id, quote_id, symbol, status, amount_brl, qty, idempotency_key) \
             VALUES ($1, $2, $3, 'USDC-BRL', 'pending', 552.75, 100, $4)",
        )
        .bind(order)
        .bind(tenant)
        .bind(quote)
        .bind(format!("idem-{order}"))
        .execute(pool)
        .await
        .expect("insert order");
    }

    async fn order_compliance_status(pool: &PgPool, order_id: OrderId) -> String {
        sqlx::query_scalar::<_, String>("SELECT compliance_status FROM orders WHERE id = $1")
            .bind(order_id.as_uuid())
            .fetch_one(pool)
            .await
            .expect("order compliance_status")
    }

    /// `(result, risk)` for each `wallet_screenings` row of an order, oldest first.
    async fn wallet_screening_rows(
        pool: &PgPool,
        order_id: OrderId,
    ) -> Vec<(String, Option<String>)> {
        sqlx::query(
            "SELECT result, risk FROM wallet_screenings WHERE order_id = $1 ORDER BY created_at",
        )
        .bind(order_id.as_uuid())
        .fetch_all(pool)
        .await
        .expect("wallet screenings")
        .into_iter()
        .map(|r| {
            (
                r.try_get::<String, _>("result").expect("result"),
                r.try_get::<Option<String>, _>("risk").expect("risk"),
            )
        })
        .collect()
    }

    /// `(gate, status, reason_codes)` for each `compliance_cases` row of an order.
    async fn compliance_case_rows(
        pool: &PgPool,
        order_id: OrderId,
    ) -> Vec<(String, String, serde_json::Value)> {
        sqlx::query("SELECT gate, status, reason_codes FROM compliance_cases WHERE order_id = $1")
            .bind(order_id.as_uuid())
            .fetch_all(pool)
            .await
            .expect("compliance cases")
            .into_iter()
            .map(|r| {
                (
                    r.try_get::<String, _>("gate").expect("gate"),
                    r.try_get::<String, _>("status").expect("status"),
                    r.try_get::<serde_json::Value, _>("reason_codes")
                        .expect("reason_codes"),
                )
            })
            .collect()
    }

    async fn delivery_last_error(pool: &PgPool, order_id: OrderId) -> Option<String> {
        sqlx::query_scalar::<_, Option<String>>(
            "SELECT last_error FROM deliveries WHERE order_id = $1",
        )
        .bind(order_id.as_uuid())
        .fetch_one(pool)
        .await
        .expect("delivery last_error")
    }

    /// `Off`: the gate is inert. Even the worst verdict never screens, records, or
    /// holds — the delivery is byte-identical to the no-compliance build.
    #[tokio::test]
    async fn gate2_off_is_inert_and_delivers() {
        let Some(pool) = pool().await else {
            eprintln!("DATABASE_URL unset; skipping gate2 off-inert proof");
            return;
        };
        let deliverer = Deliverer::Simulate(SimulateDelivery::new());
        let cmd = deliver_cmd("100.00");
        seed_order(&pool, &cmd).await;

        // A blocked wallet would hold under enforce; Off short-circuits first.
        let screener = SimulateScreener::with_verdict(WalletScreen::Blocked);
        let outcome = claim_and_broadcast(&pool, &deliverer, KycEnforcement::Off, &screener, &cmd)
            .await
            .expect("off delivers");
        assert!(matches!(outcome, ClaimOutcome::Broadcast { .. }));

        let (status, tx_hash) = delivery_row(&pool, cmd.order_id).await.expect("row");
        assert_eq!(status, "broadcast");
        assert!(tx_hash.is_some(), "funds go out");
        assert_eq!(
            order_compliance_status(&pool, cmd.order_id).await,
            "not_required",
            "Off never touches the order's compliance status"
        );
        assert!(wallet_screening_rows(&pool, cmd.order_id).await.is_empty());
        assert!(compliance_case_rows(&pool, cmd.order_id).await.is_empty());
    }

    /// `Enforce` + a blocked wallet: the delivery is held (`blocked`, nothing
    /// broadcast), the order is `rejected`, an audit screen and a review case are
    /// recorded — and a redelivery routes on `blocked` without re-screening or
    /// opening a duplicate case.
    #[tokio::test]
    async fn gate2_enforce_blocks_blocked_wallet_and_is_idempotent() {
        let Some(pool) = pool().await else {
            eprintln!("DATABASE_URL unset; skipping gate2 enforce-block proof");
            return;
        };
        let deliverer = Deliverer::Simulate(SimulateDelivery::new());
        let cmd = deliver_cmd("100.00");
        seed_order(&pool, &cmd).await;

        let screener = SimulateScreener::with_verdict(WalletScreen::Blocked);
        let first =
            claim_and_broadcast(&pool, &deliverer, KycEnforcement::Enforce, &screener, &cmd)
                .await
                .expect("enforce evaluates");
        assert_eq!(first, ClaimOutcome::ComplianceBlocked);

        let (status, tx_hash) = delivery_row(&pool, cmd.order_id).await.expect("row");
        assert_eq!(status, "blocked", "delivery held, not broadcast");
        assert!(tx_hash.is_none(), "nothing broadcast");
        assert!(
            delivery_last_error(&pool, cmd.order_id)
                .await
                .unwrap_or_default()
                .contains("gate2 blocked"),
            "the held row carries the PII-free reason codes for the operator alert"
        );
        assert_eq!(
            order_compliance_status(&pool, cmd.order_id).await,
            "rejected"
        );

        let screens = wallet_screening_rows(&pool, cmd.order_id).await;
        assert_eq!(screens.len(), 1);
        assert_eq!(screens[0], ("blocked".to_string(), None));

        let cases = compliance_case_rows(&pool, cmd.order_id).await;
        assert_eq!(cases.len(), 1);
        let (gate, cstatus, reasons) = &cases[0];
        assert_eq!(gate, "delivery");
        assert_eq!(cstatus, "open");
        assert_eq!(reasons, &serde_json::json!(["wallet_blocked"]));

        // Redelivery / concurrent consumer: route on `blocked`, no side effects.
        let second =
            claim_and_broadcast(&pool, &deliverer, KycEnforcement::Enforce, &screener, &cmd)
                .await
                .expect("redelivery");
        assert_eq!(second, ClaimOutcome::AlreadyBlocked);
        assert_eq!(
            wallet_screening_rows(&pool, cmd.order_id).await.len(),
            1,
            "no duplicate screen on redelivery"
        );
        assert_eq!(
            compliance_case_rows(&pool, cmd.order_id).await.len(),
            1,
            "no duplicate case on redelivery"
        );
        assert!(
            delivery_row(&pool, cmd.order_id).await.unwrap().1.is_none(),
            "still nothing broadcast"
        );
    }

    /// `Shadow` records exactly what `Enforce` would do — the `rejected` status, the
    /// screen, and the review case — but never holds the delivery: the funds go out.
    #[tokio::test]
    async fn gate2_shadow_records_but_delivers() {
        let Some(pool) = pool().await else {
            eprintln!("DATABASE_URL unset; skipping gate2 shadow proof");
            return;
        };
        let deliverer = Deliverer::Simulate(SimulateDelivery::new());
        let cmd = deliver_cmd("100.00");
        seed_order(&pool, &cmd).await;

        let screener = SimulateScreener::with_verdict(WalletScreen::Blocked);
        let outcome =
            claim_and_broadcast(&pool, &deliverer, KycEnforcement::Shadow, &screener, &cmd)
                .await
                .expect("shadow delivers");
        assert!(
            matches!(outcome, ClaimOutcome::Broadcast { .. }),
            "shadow never holds a delivery"
        );

        let (status, tx_hash) = delivery_row(&pool, cmd.order_id).await.expect("row");
        assert_eq!(status, "broadcast");
        assert!(tx_hash.is_some(), "customer's funds still go out");
        assert_eq!(
            order_compliance_status(&pool, cmd.order_id).await,
            "rejected",
            "shadow records the would-be verdict"
        );
        let screens = wallet_screening_rows(&pool, cmd.order_id).await;
        assert_eq!(screens.len(), 1);
        assert_eq!(screens[0], ("blocked".to_string(), None));
        assert_eq!(
            compliance_case_rows(&pool, cmd.order_id).await.len(),
            1,
            "shadow opens the review case it would have under enforce"
        );
    }

    /// `Enforce` + a clear wallet: the delivery proceeds, the order is `cleared`, the
    /// clean screen is audited, and no case opens.
    #[tokio::test]
    async fn gate2_enforce_clears_clean_wallet() {
        let Some(pool) = pool().await else {
            eprintln!("DATABASE_URL unset; skipping gate2 enforce-clear proof");
            return;
        };
        let deliverer = Deliverer::Simulate(SimulateDelivery::new());
        let cmd = deliver_cmd("100.00");
        seed_order(&pool, &cmd).await;

        // The default SimulateScreener clears every wallet.
        let outcome = claim_and_broadcast(
            &pool,
            &deliverer,
            KycEnforcement::Enforce,
            &SimulateScreener::new(),
            &cmd,
        )
        .await
        .expect("clear delivers");
        assert!(matches!(outcome, ClaimOutcome::Broadcast { .. }));

        assert_eq!(
            delivery_row(&pool, cmd.order_id).await.unwrap().0,
            "broadcast"
        );
        assert_eq!(
            order_compliance_status(&pool, cmd.order_id).await,
            "cleared"
        );
        let screens = wallet_screening_rows(&pool, cmd.order_id).await;
        assert_eq!(screens.len(), 1);
        assert_eq!(screens[0], ("clear".to_string(), None));
        assert!(
            compliance_case_rows(&pool, cmd.order_id).await.is_empty(),
            "a clear wallet opens no case"
        );
    }

    /// `Enforce` + a flagged wallet: held for review (`on_hold`), the flagged screen
    /// records its risk band, and a `wallet_flagged` case opens.
    #[tokio::test]
    async fn gate2_enforce_holds_flagged_wallet_and_opens_case() {
        let Some(pool) = pool().await else {
            eprintln!("DATABASE_URL unset; skipping gate2 enforce-flagged proof");
            return;
        };
        let deliverer = Deliverer::Simulate(SimulateDelivery::new());
        let cmd = deliver_cmd("100.00");
        seed_order(&pool, &cmd).await;

        let screener = SimulateScreener::with_verdict(WalletScreen::Flagged {
            risk: WalletRisk::High,
        });
        let outcome =
            claim_and_broadcast(&pool, &deliverer, KycEnforcement::Enforce, &screener, &cmd)
                .await
                .expect("flagged holds");
        assert_eq!(outcome, ClaimOutcome::ComplianceBlocked);

        assert_eq!(
            delivery_row(&pool, cmd.order_id).await.unwrap().0,
            "blocked"
        );
        assert_eq!(
            order_compliance_status(&pool, cmd.order_id).await,
            "on_hold"
        );
        let screens = wallet_screening_rows(&pool, cmd.order_id).await;
        assert_eq!(screens.len(), 1);
        assert_eq!(
            screens[0],
            ("flagged".to_string(), Some("high".to_string()))
        );
        let cases = compliance_case_rows(&pool, cmd.order_id).await;
        assert_eq!(cases.len(), 1);
        assert_eq!(cases[0].2, serde_json::json!(["wallet_flagged"]));
    }

    /// `Enforce` + a screen error: fail-closed. The call bails (so the message
    /// nacks+requeues), the row stays `claimed` for a retry to re-screen, the reason
    /// is recorded, and nothing is broadcast or persisted as a verdict.
    #[tokio::test]
    async fn gate2_enforce_fails_closed_on_screen_error() {
        let Some(pool) = pool().await else {
            eprintln!("DATABASE_URL unset; skipping gate2 fail-closed proof");
            return;
        };
        let deliverer = Deliverer::Simulate(SimulateDelivery::new());
        let cmd = deliver_cmd("100.00");
        seed_order(&pool, &cmd).await;

        let result = claim_and_broadcast(
            &pool,
            &deliverer,
            KycEnforcement::Enforce,
            &FailingScreener,
            &cmd,
        )
        .await;
        assert!(
            result.is_err(),
            "enforce fail-closed bails so the message nacks+requeues"
        );

        let (status, tx_hash) = delivery_row(&pool, cmd.order_id).await.expect("row");
        assert_eq!(
            status, "claimed",
            "row left claimed for a retry to re-screen"
        );
        assert!(
            tx_hash.is_none(),
            "nothing broadcast to an unscreened wallet"
        );
        assert!(
            delivery_last_error(&pool, cmd.order_id)
                .await
                .unwrap_or_default()
                .contains("fail-closed"),
            "the claimed row records why it was held"
        );
        assert_eq!(
            order_compliance_status(&pool, cmd.order_id).await,
            "not_required",
            "no verdict persisted when the screen never returned one"
        );
        assert!(wallet_screening_rows(&pool, cmd.order_id).await.is_empty());
        assert!(compliance_case_rows(&pool, cmd.order_id).await.is_empty());
    }
}
