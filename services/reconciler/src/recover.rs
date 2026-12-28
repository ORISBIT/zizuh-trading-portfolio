//! Recovery decisions for the mock exchange harness.
//!
//! Dry-run mode and per-capability flags gate cancellation and settlement.
//! Recovery also requires a complete discovery scan and a classification that
//! permits action. The portfolio worker never enables a live exchange client.

use ledger::Ledger;
use mb_client::{MercadoBitcoinClient, MercadoBitcoinClientError};
use sqlx::PgPool;
use uuid::Uuid;

use domain::events::{EventEnvelope, SettleOrder};
use domain::ids::{HoldId, OrderId, TenantId};

use crate::classify::{self, Classification, MbOrderView};
use crate::config::ReconcilerConfig;
use crate::discovery::{self, Candidate};

/// Fixed namespace for deriving a deterministic settle `message_id` (UUIDv5) from
/// an order id. The outbox-relay publishes each row's `id` as the AMQP
/// `message_id`, and the settler dedups on it — so binding the settle's outbox
/// `id` to `v5(order_id)` makes a redelivered recover-forward settle dedup
/// cleanly at the settler instead of nack-looping on an already-consumed hold.
const SETTLE_NAMESPACE: Uuid = Uuid::from_u128(0x7a1c0de5_2b3e_4f6a_9c8d_1e2f3a4b5c6d);

/// What a single candidate's dispatch did, for the pass summary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActionOutcome {
    /// Alert-only: dry-run, the capability flag was off, the scan was incomplete,
    /// or the classification escalates. No state changed.
    Alerted,
    /// Recover-forward committed: fills recorded + `order.settle.v1` enqueued.
    Recovered,
    /// Cancel/release committed: resting MB orders cancelled, hold released, order
    /// marked `failed`.
    Cancelled,
    /// A mutation was authorized but could not be completed (a precondition was
    /// missing, an MB cancel hard-errored, or a DB write failed). State left
    /// intact; escalated for a human and retried next pass.
    Escalated,
}

/// Deterministic settle `message_id` for an order's recover-forward — also used
/// as the outbox row id. Stable per order id (see [`SETTLE_NAMESPACE`]).
pub fn settle_message_id(order_id: Uuid) -> Uuid {
    Uuid::new_v5(&SETTLE_NAMESPACE, order_id.as_bytes())
}

/// Route one classified orphan to an alert or a gated recovery action.
///
/// The gate is checked here, once: a mutation runs only when **all** of dry-run
/// is off, the scan is complete, the classification is non-escalating, and the
/// matching per-capability flag is on. Every other case is alert-only.
#[allow(clippy::too_many_arguments)]
pub async fn decide_and_act(
    pool: &PgPool,
    ledger: &Ledger,
    mb: Option<&MercadoBitcoinClient>,
    account_id: &str,
    cand: &Candidate,
    views: &[MbOrderView],
    classification: Classification,
    complete: bool,
    cfg: &ReconcilerConfig,
) -> ActionOutcome {
    // Master gate: dry-run, an incomplete scan, or an escalating classification
    // all force alert-only — no per-capability flag can override them.
    if cfg.dry_run || !complete || classification.escalate() {
        crate::emit_alert(cand, views, classification, complete, cfg);
        return ActionOutcome::Alerted;
    }

    match classification {
        Classification::OrphanFilled => {
            if !cfg.allow_settle {
                crate::emit_alert(cand, views, classification, complete, cfg);
                return ActionOutcome::Alerted;
            }
            recover_forward(pool, cand, views, cfg).await
        }
        Classification::OrphanOpen | Classification::OrphanNone => {
            if !cfg.allow_cancel {
                crate::emit_alert(cand, views, classification, complete, cfg);
                return ActionOutcome::Alerted;
            }
            cancel_and_release(
                pool,
                ledger,
                mb,
                account_id,
                cand,
                views,
                classification,
                cfg,
            )
            .await
        }
        // Filtered out by `escalate()` above; kept exhaustive defensively.
        Classification::OrphanPartial | Classification::OrphanAmbiguous => {
            crate::emit_alert(cand, views, classification, complete, cfg);
            ActionOutcome::Alerted
        }
    }
}

/// Recover-forward (`OrphanFilled`): record the fills MB already executed, mark
/// the order `filled`, and enqueue `order.settle.v1` — all in one transaction.
/// The **existing settler** then consumes the still-active hold and books the
/// order's `amount_brl`; we deliberately leave the hold active for it.
///
/// Idempotent by construction: fills insert `ON CONFLICT (order_id, mb_order_id)
/// DO NOTHING`, the status update is guarded to `pending`/`failed`, and the
/// outbox row carries the deterministic settle id `ON CONFLICT (id) DO NOTHING`.
async fn recover_forward(
    pool: &PgPool,
    cand: &Candidate,
    views: &[MbOrderView],
    cfg: &ReconcilerConfig,
) -> ActionOutcome {
    // The fills that make up the recovered position: every view MB reports as
    // having executed quantity. Resting/zero-fill views contribute nothing.
    let filled: Vec<&MbOrderView> = views
        .iter()
        .filter(|v| v.filled_qty > classify::QTY_EPSILON)
        .collect();

    // We must be able to record a faithful fill for each: a real MB order id and
    // a price. Missing either means we cannot reconstruct the trade safely —
    // escalate rather than guess.
    for v in &filled {
        if v.id.trim().is_empty() {
            tracing::error!(
                target: "reconciler_action",
                order_id = %cand.id,
                "recover-forward blocked: a filled MB order has no id; escalating"
            );
            return ActionOutcome::Escalated;
        }
        if v.avg_price.is_none() {
            tracing::error!(
                target: "reconciler_action",
                order_id = %cand.id,
                mb_order_id = %v.id,
                "recover-forward blocked: filled MB order has no avg_price; escalating"
            );
            return ActionOutcome::Escalated;
        }
    }

    if filled.is_empty() {
        // OrphanFilled implies aggregate fill ≥ ordered qty, so this should be
        // unreachable — but never settle a position with no fills behind it.
        tracing::error!(
            target: "reconciler_action",
            order_id = %cand.id,
            "recover-forward blocked: classified filled but no filled views; escalating"
        );
        return ActionOutcome::Escalated;
    }

    match recover_forward_tx(pool, cand, &filled).await {
        Ok(()) => {
            tracing::warn!(
                target: "reconciler_action",
                order_id = %cand.id,
                symbol = %cand.symbol,
                fills = filled.len(),
                amount_brl = cand.amount_brl,
                classification = Classification::OrphanFilled.label(),
                action = "RECOVERED",
                dry_run = cfg.dry_run,
                "recover-forward: recorded fills + enqueued settle"
            );
            ActionOutcome::Recovered
        }
        Err(e) => {
            tracing::error!(
                target: "reconciler_action",
                order_id = %cand.id,
                error = %e,
                "recover-forward transaction failed; leaving state intact, escalating"
            );
            ActionOutcome::Escalated
        }
    }
}

/// The recover-forward transaction, mirroring the executor success-tx
/// (services/executor/src/main.rs): fills (idempotent) → mark filled (guarded) →
/// outbox settle (deterministic id).
async fn recover_forward_tx(
    pool: &PgPool,
    cand: &Candidate,
    filled: &[&MbOrderView],
) -> anyhow::Result<()> {
    let order_id = OrderId::from_uuid(cand.id);
    let tenant_id = TenantId::from_uuid(cand.tenant_id);

    let mut tx = pool.begin().await?;

    for v in filled {
        let price = discovery::money_from_f64(v.avg_price.unwrap_or(0.0));
        let qty = discovery::money_from_f64(v.filled_qty);
        let fee = discovery::money_from_f64(v.fee);
        sqlx::query(
            "INSERT INTO fills (id, order_id, mb_order_id, price, qty, fee) \
             VALUES ($1, $2, $3, $4, $5, $6) \
             ON CONFLICT (order_id, mb_order_id) DO NOTHING",
        )
        .bind(Uuid::now_v7())
        .bind(cand.id)
        .bind(&v.id)
        .bind(price.value().clone())
        .bind(qty.value().clone())
        .bind(fee.value().clone())
        .execute(&mut *tx)
        .await?;
    }

    // Guarded to in-flight states: removes the order from candidacy and never
    // overwrites a terminal status set by a concurrent writer.
    sqlx::query(
        "UPDATE orders SET status = 'filled', updated_at = now() \
         WHERE id = $1 AND status IN ('pending', 'failed')",
    )
    .bind(cand.id)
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
    // The outbox row id IS the AMQP message_id the settler dedups on; the
    // deterministic id makes a redelivered settle a no-op. ON CONFLICT guards a
    // re-enqueue from aborting the tx.
    sqlx::query(
        "INSERT INTO outbox (id, aggregate, event_type, payload) VALUES ($1, $2, $3, $4) \
         ON CONFLICT (id) DO NOTHING",
    )
    .bind(settle_message_id(cand.id))
    .bind(format!("Order:{}", cand.id))
    .bind(SettleOrder::TYPE)
    .bind(payload)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;
    Ok(())
}

/// Cancel/release (`OrphanOpen`/`OrphanNone`): cancel every resting MB order,
/// then atomically release the hold and mark the order `failed`.
///
/// The hold is released **only after every resting order is confirmed dead**. A
/// cancel that hard-errors aborts the whole action with the hold left active, so
/// the order stays a candidate and the next pass retries. `OrphanNone` has no
/// resting orders, so it releases directly.
#[allow(clippy::too_many_arguments)]
async fn cancel_and_release(
    pool: &PgPool,
    ledger: &Ledger,
    mb: Option<&MercadoBitcoinClient>,
    account_id: &str,
    cand: &Candidate,
    views: &[MbOrderView],
    classification: Classification,
    cfg: &ReconcilerConfig,
) -> ActionOutcome {
    let resting: Vec<&MbOrderView> = views.iter().filter(|v| classify::is_resting(v)).collect();

    if !resting.is_empty() {
        let Some(mb) = mb else {
            // Unreachable in production (live mode is required to build the
            // client), but never cancel-by-assumption: escalate.
            tracing::error!(
                target: "reconciler_action",
                order_id = %cand.id,
                "cancel path reached without an MB client; escalating"
            );
            return ActionOutcome::Escalated;
        };

        for v in &resting {
            match mb.cancel_order(account_id, &cand.symbol, &v.id).await {
                Ok(_) => {
                    tracing::info!(
                        target: "reconciler_action",
                        order_id = %cand.id,
                        mb_order_id = %v.id,
                        "cancelled resting MB order"
                    );
                }
                Err(e) if is_benign_cancel_error(&e) => {
                    // Already inactive (INVALID_STATUS) or gone (404): the order
                    // is dead, which is exactly the outcome we wanted.
                    tracing::info!(
                        target: "reconciler_action",
                        order_id = %cand.id,
                        mb_order_id = %v.id,
                        reason = %e,
                        "resting MB order already inactive; treating cancel as done"
                    );
                }
                Err(e) => {
                    // Any other error leaves the order's true state unknown. Do
                    // NOT release the hold; escalate and retry next pass.
                    tracing::error!(
                        target: "reconciler_action",
                        order_id = %cand.id,
                        mb_order_id = %v.id,
                        error = %e,
                        "cancel failed; leaving hold active, escalating"
                    );
                    return ActionOutcome::Escalated;
                }
            }
        }
    }

    // Every resting order is now confirmed dead. Release the hold and fail the
    // order in one transaction.
    match release_and_fail_tx(pool, ledger, cand).await {
        Ok(released) => {
            tracing::warn!(
                target: "reconciler_action",
                order_id = %cand.id,
                symbol = %cand.symbol,
                cancelled = resting.len(),
                hold_released = released,
                classification = classification.label(),
                action = "CANCELLED",
                dry_run = cfg.dry_run,
                "cancel/release: hold released + order failed"
            );
            ActionOutcome::Cancelled
        }
        Err(e) => {
            tracing::error!(
                target: "reconciler_action",
                order_id = %cand.id,
                error = %e,
                "release/fail transaction failed; escalating"
            );
            ActionOutcome::Escalated
        }
    }
}

/// Release the hold + mark the order `failed`, atomically. The release is the
/// load-bearing write: a `failed` order alone stays a candidate, and the
/// released hold is what drops it from candidacy (`EXISTS active hold`). A
/// 0-row release is benign (already released) and must not abort the tx — see
/// [`ledger::Ledger::release_hold_tx`].
async fn release_and_fail_tx(
    pool: &PgPool,
    ledger: &Ledger,
    cand: &Candidate,
) -> anyhow::Result<bool> {
    let mut tx = pool.begin().await?;
    let released = ledger
        .release_hold_tx(&mut tx, HoldId::from_uuid(cand.hold_id))
        .await?;
    sqlx::query(
        "UPDATE orders SET status = 'failed', updated_at = now() \
         WHERE id = $1 AND status IN ('pending', 'failed')",
    )
    .bind(cand.id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(released)
}

/// Only two cancel errors are benign — i.e. mean the order is already dead:
///   * `BadRequest` whose body contains `INVALID_STATUS` — MB rejects the cancel
///     because the order is no longer cancellable (already filled/cancelled).
///   * `UpstreamUnexpected { status: 404 }` — the order is unknown to MB (gone).
///
/// Every other error (timeout, transport, auth, rate-limit, 5xx, any other
/// status) leaves the order's state unknown, so the caller must NOT release the
/// hold.
fn is_benign_cancel_error(err: &MercadoBitcoinClientError) -> bool {
    match err {
        MercadoBitcoinClientError::BadRequest(body) => body.contains("INVALID_STATUS"),
        MercadoBitcoinClientError::UpstreamUnexpected { status, .. } => *status == 404,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settle_message_id_is_deterministic_per_order() {
        let order = Uuid::now_v7();
        let other = Uuid::now_v7();
        // Stable for the same order id across calls...
        assert_eq!(settle_message_id(order), settle_message_id(order));
        // ...and distinct for a different order id.
        assert_ne!(settle_message_id(order), settle_message_id(other));
    }

    #[test]
    fn benign_cancel_errors_are_only_invalid_status_and_404() {
        // Benign: already-inactive and gone.
        assert!(is_benign_cancel_error(
            &MercadoBitcoinClientError::BadRequest("ORDER_INVALID_STATUS".to_string())
        ));
        assert!(is_benign_cancel_error(
            &MercadoBitcoinClientError::UpstreamUnexpected {
                status: 404,
                body: String::new()
            }
        ));

        // Not benign: any other shape leaves the order's state unknown.
        assert!(!is_benign_cancel_error(&MercadoBitcoinClientError::Timeout));
        assert!(!is_benign_cancel_error(
            &MercadoBitcoinClientError::Transport("reset".to_string())
        ));
        assert!(!is_benign_cancel_error(
            &MercadoBitcoinClientError::Unauthorized
        ));
        assert!(!is_benign_cancel_error(
            &MercadoBitcoinClientError::TooManyRequests
        ));
        assert!(!is_benign_cancel_error(
            &MercadoBitcoinClientError::UpstreamServer {
                status: 503,
                body: String::new()
            }
        ));
        assert!(!is_benign_cancel_error(
            &MercadoBitcoinClientError::UpstreamUnexpected {
                status: 409,
                body: String::new()
            }
        ));
        // A BadRequest without the sentinel is a real rejection, not benign.
        assert!(!is_benign_cancel_error(
            &MercadoBitcoinClientError::BadRequest("MALFORMED".to_string())
        ));
    }
}
