//! Gate 2 — the pre-delivery destination-wallet screen (DOLA-25).
//!
//! This is the I/O wiring that sits in front of an on-chain delivery and applies
//! the *pure* decision from [`compliance::evaluate`]. The deliverer calls
//! [`run_gate2`] after it has claimed the delivery but **before** it broadcasts;
//! the gate screens the destination wallet, persists the verdict, and tells the
//! caller whether to proceed.
//!
//! ## What it persists (append-only / state, one transaction)
//!
//! * `orders.compliance_status` — the per-order compliance state for this gate.
//! * a `wallet_screenings` row — the append-only audit of the screen + verdict.
//! * a `compliance_cases` row — opened only when the verdict needs a human
//!   (`on_hold`/`rejected`, i.e. a flagged or blocked wallet).
//! * on an enforced block, the `deliveries` row flips `claimed → blocked` so the
//!   broadcast never happens and the reconciler escalates it deliberately
//!   (not as schema drift).
//!
//! ## The three modes (master switch shared with Gate 1)
//!
//! * `Off`     — inert. No screen, no DB writes; delivery is byte-identical.
//! * `Shadow`  — screens and records exactly what `Enforce` *would* do, but never
//!   holds a delivery; the customer's funds always go out.
//! * `Enforce` — a non-clear verdict halts the delivery (row → `blocked`).
//!
//! ## Screening-error posture
//!
//! Under `Enforce` a screen error is **fail-closed**: we record it and bail so the
//! message is nacked/requeued with the row left `claimed` — we never deliver to an
//! unscreened wallet. Under `Shadow` a screen error never holds a delivery; we
//! warn and proceed. (The current [`SimulateScreener`](crate::screener) is
//! infallible, so this path is exercised only by a fallible vendor adapter or a
//! test screener.)
//!
//! Nothing here logs or persists anything but PII-free verdicts and reason codes;
//! a wallet address is public, pseudonymous chain data, not PII.

use compliance::{
    ComplianceStatus, GateInputs, GateReason, KycEnforcement, WalletRisk, WalletScreen,
    WalletScreener, evaluate,
};
use domain::events::DeliverOrder;
use domain::onramp::{Chain, DeliveryTarget, Stablecoin};
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

/// What Gate 2 tells the caller to do with the delivery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Gate2Decision {
    /// Broadcast the delivery. (Off, shadow, or an enforced clear.)
    Proceed,
    /// Do not broadcast — an enforced gate blocked this wallet. The `deliveries`
    /// row has already been flipped to `blocked`.
    Blocked,
}

/// Evaluate Gate 2 for one delivery command and persist its outcome.
///
/// Returns [`Gate2Decision::Blocked`] only under `Enforce` with a non-clear
/// verdict; in every other case it returns [`Gate2Decision::Proceed`] (having
/// recorded the verdict under `shadow`/`enforce`, or done nothing under `off`).
///
/// `Err` is reserved for failures that should nack+requeue: a DB write failure,
/// or — under `Enforce` — a screening error (fail-closed). The row is left
/// `claimed` so a retry re-screens.
pub(crate) async fn run_gate2<S: WalletScreener>(
    pool: &sqlx::PgPool,
    mode: KycEnforcement,
    screener: &S,
    cmd: &DeliverOrder,
) -> anyhow::Result<Gate2Decision> {
    // Off: the gate is inert. No screen, no DB writes — delivery is unchanged.
    if !mode.records() {
        return Ok(Gate2Decision::Proceed);
    }

    let target = &cmd.delivery;
    let order_uuid = cmd.order_id.as_uuid();

    let wallet = match screener.screen_wallet(target.chain, &target.address).await {
        Ok(verdict) => verdict,
        Err(e) => {
            if mode.can_block() {
                // Enforce → fail-closed: never deliver to an unscreened wallet.
                // Record why (PII-free Display) on the still-`claimed` row and
                // bail so the message is nacked+requeued for a later retry.
                crate::record_error(
                    pool,
                    order_uuid,
                    &format!("gate2 wallet screen failed (fail-closed): {e}"),
                )
                .await?;
                anyhow::bail!("gate2 wallet screen failed (fail-closed) for {order_uuid}: {e}");
            }
            // Shadow → never holds a delivery: warn and proceed.
            tracing::warn!(
                order_id = %order_uuid,
                error = %e,
                "gate2 wallet screen failed in shadow; proceeding without a recorded verdict"
            );
            return Ok(Gate2Decision::Proceed);
        }
    };

    let eval = evaluate(mode, &GateInputs::Delivery { wallet });
    let decision = if eval.blocked {
        Gate2Decision::Blocked
    } else {
        Gate2Decision::Proceed
    };

    persist(pool, cmd, wallet, &eval, decision).await?;

    if eval.blocked {
        tracing::warn!(
            order_id = %order_uuid,
            status = %eval.status,
            reasons = %reason_csv(&eval.reasons),
            "gate2 blocked on-chain delivery under enforce; delivery held"
        );
    } else if eval.shadow_would_block() {
        tracing::warn!(
            order_id = %order_uuid,
            status = %eval.status,
            reasons = %reason_csv(&eval.reasons),
            "gate2 would block this delivery under enforce (shadow mode; delivery proceeds)"
        );
    }

    Ok(decision)
}

/// Persist the gate outcome in a single transaction: optionally flip the delivery
/// to `blocked`, always set `orders.compliance_status`, append a
/// `wallet_screenings` audit row, and open a `compliance_cases` row when the
/// verdict needs a human.
async fn persist(
    pool: &sqlx::PgPool,
    cmd: &DeliverOrder,
    wallet: WalletScreen,
    eval: &compliance::GateEvaluation,
    decision: Gate2Decision,
) -> anyhow::Result<()> {
    let order_uuid = cmd.order_id.as_uuid();
    let tenant_uuid = cmd.tenant_id.as_uuid();

    let mut tx = pool.begin().await?;

    // Enforced block: hold the delivery. Guarded `WHERE status='claimed'` so it
    // only ever advances a live claim (never overwrites a broadcast/confirmed row
    // if the gate somehow re-runs); `blocked` has no CHECK constraint on
    // `deliveries.status`, so no migration is needed. `last_error` carries the
    // PII-free reason codes for the operator alert.
    if decision == Gate2Decision::Blocked {
        sqlx::query(
            "UPDATE deliveries \
             SET status = 'blocked', last_error = $1, updated_at = now() \
             WHERE order_id = $2 AND status = 'claimed'",
        )
        .bind(format!("gate2 blocked: {}", reason_csv(&eval.reasons)))
        .bind(order_uuid)
        .execute(&mut *tx)
        .await?;
    }

    // Always record the per-order compliance status (shadow records what enforce
    // would do; enforce records the same; both write the real verdict).
    sqlx::query("UPDATE orders SET compliance_status = $1, updated_at = now() WHERE id = $2")
        .bind(eval.status.as_str())
        .bind(order_uuid)
        .execute(&mut *tx)
        .await?;

    insert_wallet_screening(&mut tx, tenant_uuid, order_uuid, &cmd.delivery, wallet).await?;

    if case_is_reviewable(eval.status) {
        open_case(&mut tx, tenant_uuid, order_uuid, &eval.reasons).await?;
    }

    tx.commit().await?;
    Ok(())
}

/// Append one append-only `wallet_screenings` audit row (new id each call). A
/// re-run across a crash window can leave a duplicate row; the table is
/// append-only by design and a partial-unique dedup index is deferred.
async fn insert_wallet_screening(
    tx: &mut Transaction<'_, Postgres>,
    tenant_uuid: Uuid,
    order_uuid: Uuid,
    target: &DeliveryTarget,
    wallet: WalletScreen,
) -> anyhow::Result<()> {
    sqlx::query(
        "INSERT INTO wallet_screenings \
         (id, tenant_id, order_id, chain, address, asset, result, risk) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
    )
    .bind(Uuid::new_v4())
    .bind(tenant_uuid)
    .bind(order_uuid)
    .bind(chain_token(target.chain))
    .bind(target.address.as_str())
    .bind(asset_token(target.asset))
    .bind(wallet_result(wallet))
    .bind(wallet_risk(wallet))
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Open a `compliance_cases` row for the delivery gate. Reason codes are the
/// PII-free [`GateReason`] tokens as a JSONB array.
async fn open_case(
    tx: &mut Transaction<'_, Postgres>,
    tenant_uuid: Uuid,
    order_uuid: Uuid,
    reasons: &[GateReason],
) -> anyhow::Result<()> {
    let reason_codes = serde_json::to_value(reasons)?;
    sqlx::query(
        "INSERT INTO compliance_cases \
         (id, tenant_id, order_id, gate, reason_codes, status) \
         VALUES ($1, $2, $3, 'delivery', $4, 'open')",
    )
    .bind(Uuid::new_v4())
    .bind(tenant_uuid)
    .bind(order_uuid)
    .bind(reason_codes)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// A case opens only when a gate lands on a human-decision state: `on_hold`
/// (flagged wallet) or `rejected` (blocked wallet). `cleared`/`pending`/
/// `not_required` never open a case.
fn case_is_reviewable(status: ComplianceStatus) -> bool {
    matches!(
        status,
        ComplianceStatus::OnHold | ComplianceStatus::Rejected
    )
}

/// The `wallet_screenings.result` token (CHECK clear/pending/flagged/blocked).
fn wallet_result(wallet: WalletScreen) -> &'static str {
    match wallet {
        WalletScreen::Clear => "clear",
        WalletScreen::Pending => "pending",
        WalletScreen::Flagged { .. } => "flagged",
        WalletScreen::Blocked => "blocked",
    }
}

/// The `wallet_screenings.risk` token (CHECK low/medium/high), set only for a
/// flagged wallet; `NULL` otherwise.
fn wallet_risk(wallet: WalletScreen) -> Option<&'static str> {
    match wallet {
        WalletScreen::Flagged { risk } => Some(match risk {
            WalletRisk::Low => "low",
            WalletRisk::Medium => "medium",
            WalletRisk::High => "high",
        }),
        _ => None,
    }
}

/// The snake_case `chain` token, matching the serde wire form stored in the
/// delivery `target` JSONB. Exhaustive (no `_` arm) so a new [`Chain`] variant
/// is a compile error here rather than a silent token mismatch.
fn chain_token(chain: Chain) -> &'static str {
    match chain {
        Chain::Ethereum => "ethereum",
        Chain::Polygon => "polygon",
        Chain::Arbitrum => "arbitrum",
        Chain::Base => "base",
        Chain::Stellar => "stellar",
        Chain::Tron => "tron",
    }
}

/// The snake_case `asset` token, matching the serde wire form.
fn asset_token(asset: Stablecoin) -> &'static str {
    match asset {
        Stablecoin::Usdc => "usdc",
        Stablecoin::Usdt => "usdt",
    }
}

/// A PII-free comma-separated label of the gate reason codes, for the operator
/// alert on the held `deliveries` row and the shadow/enforce warn lines.
fn reason_csv(reasons: &[GateReason]) -> String {
    reasons
        .iter()
        .map(reason_code)
        .collect::<Vec<_>>()
        .join(",")
}

/// The snake_case token for one [`GateReason`] (matches its serde wire form).
fn reason_code(reason: &GateReason) -> &'static str {
    match reason {
        GateReason::ScreeningPending => "screening_pending",
        GateReason::IdentityFailed => "identity_failed",
        GateReason::SanctionsPotentialMatch => "sanctions_potential_match",
        GateReason::SanctionsConfirmed => "sanctions_confirmed",
        GateReason::WalletFlagged => "wallet_flagged",
        GateReason::WalletBlocked => "wallet_blocked",
    }
}
