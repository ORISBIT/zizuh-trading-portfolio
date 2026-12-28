//! Order reconciliation in the simulation build.
//!
//! The worker checks local delivery records. The integration harness exercises
//! orphaned-order discovery and recovery against a mock exchange. A crash after
//! the executor claims a message can leave a hold active without a recorded fill.
//! If discovery is incomplete, the recovery code withholds mutations.

mod classify;
mod config;
mod delivery_match;
mod discovery;
mod recover;

/// Fake-MB (`wiremock`) recovery integration harness. Kept in-crate (rather than
/// an external `tests/` crate) so it can drive the real pass internals
/// (`fetch_candidates`, `discovery`, `recover::decide_and_act`) against a real
/// [`MercadoBitcoinClient`] — the same convention as the DB tests below.
#[cfg(test)]
mod recovery_harness;

use std::time::Duration;

use bigdecimal::BigDecimal;
use chrono::{DateTime, Utc};
use sqlx::Row;
use sqlx::postgres::PgPoolOptions;
use tokio::time::{MissedTickBehavior, interval};
use tracing_subscriber::{EnvFilter, fmt};
use uuid::Uuid;

use ledger::Ledger;
use mb_client::MercadoBitcoinClient;

use classify::{Classification, MbOrderView};
use config::ReconcilerConfig;
use delivery_match::DeliveryMatch;
use discovery::{Candidate, DiscoveryOutcome};
use recover::ActionOutcome;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Configuration must be explicit. Never read a parent directory’s .env.
    fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let cfg = ReconcilerConfig::from_env()?;
    anyhow::ensure!(
        !std::env::var("EXECUTOR_MODE")
            .unwrap_or_default()
            .trim()
            .eq_ignore_ascii_case("live"),
        "portfolio build does not scan live accounts"
    );
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&cfg.database_url)
        .await?;
    let ledger = Ledger::new(pool.clone());

    tracing::info!(
        check_deliveries = cfg.check_deliveries,
        "local delivery sweep only; exchange recovery is exercised by the mock harness"
    );
    let mut ticker = interval(Duration::from_secs(cfg.poll_secs.max(1)));
    // A slow pass should delay the next tick, not fire a burst of catch-up ticks.
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);

    let mut shutdown = std::pin::pin!(tokio::signal::ctrl_c());
    loop {
        tokio::select! {
            _ = &mut shutdown => {
                tracing::info!("zizuh-reconciler shutting down");
                break;
            }
            _ = ticker.tick() => {
                if let Err(e) = reconcile_tick(&pool, &ledger, None, "", &cfg).await {
                    tracing::error!(error = %e, "reconcile pass failed");
                }
            }
        }
    }

    Ok(())
}

/// One reconcile pass. Without an MB client there is nothing to scan, so this is
/// a no-op returning empty stats (the reconciler only acts in live mode). With a
/// client, it delegates to [`run_pass`], injecting the live MB discovery.
async fn reconcile_tick(
    pool: &sqlx::PgPool,
    ledger: &Ledger,
    mb: Option<&MercadoBitcoinClient>,
    account_id: &str,
    cfg: &ReconcilerConfig,
) -> anyhow::Result<PassStats> {
    // The on-chain delivery leg (DOLA-14) needs only the DB, so it runs every
    // tick — including in non-live mode where there is no MB client to scan. It
    // is alert-only and never writes, so it is independent of the MB recovery
    // gate; a sweep failure is logged but never aborts the MB orphan pass.
    if cfg.check_deliveries
        && let Err(e) = delivery_sweep(pool, cfg).await
    {
        tracing::error!(error = %e, "delivery reconciliation sweep failed");
    }

    let Some(mb) = mb else {
        tracing::debug!("reconciler: no MB client; skipping MB orphan pass");
        return Ok(PassStats::default());
    };

    let scan_account = account_id.to_string();
    run_pass(pool, ledger, Some(mb), account_id, cfg, move |cand| {
        let account_id = scan_account.clone();
        async move { discovery::discover_orphan_mb_orders(mb, &account_id, &cand, cfg).await }
    })
    .await
}

/// Core pass, parameterised over a `discover` function so tests can inject canned
/// MB state without any HTTP. For each candidate orphan it discovers the matching
/// MB orders, classifies them, and dispatches to [`recover::decide_and_act`],
/// which either emits a structured alert (dry-run / flag-off / incomplete scan /
/// escalation) or performs the gated recovery action. Returns per-classification
/// and per-action counts for the pass summary.
async fn run_pass<F, Fut>(
    pool: &sqlx::PgPool,
    ledger: &Ledger,
    mb: Option<&MercadoBitcoinClient>,
    account_id: &str,
    cfg: &ReconcilerConfig,
    discover: F,
) -> anyhow::Result<PassStats>
where
    F: Fn(Candidate) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<DiscoveryOutcome>>,
{
    let candidates = fetch_candidates(pool, cfg).await?;
    let mut stats = PassStats {
        candidates: candidates.len(),
        ..PassStats::default()
    };

    for cand in candidates {
        match discover(cand.clone()).await {
            Ok(outcome) => {
                let classification = classify::classify(cand.ordered_qty, &outcome.views);
                let action = recover::decide_and_act(
                    pool,
                    ledger,
                    mb,
                    account_id,
                    &cand,
                    &outcome.views,
                    classification,
                    outcome.complete,
                    cfg,
                )
                .await;
                stats.record(classification);
                stats.record_action(action);
            }
            Err(e) => {
                stats.errors += 1;
                tracing::error!(
                    order_id = %cand.id,
                    symbol = %cand.symbol,
                    error = %e,
                    "reconciler discovery failed for candidate"
                );
            }
        }
    }

    emit_summary(&stats, cfg);
    Ok(stats)
}

/// Internal orders our DB still believes are in flight: `pending`/`failed`, older
/// than the orphan-age threshold (by `updated_at`), and still holding funds.
///
/// `failed` is included deliberately: the executor discards accumulated fills
/// when it marks an order `failed`, so a `failed` order can still have real MB
/// inventory behind it. The active-hold `EXISTS` filter keeps the scan to orders
/// whose funds are still reserved (the ones that actually matter to recover).
async fn fetch_candidates(
    pool: &sqlx::PgPool,
    cfg: &ReconcilerConfig,
) -> anyhow::Result<Vec<Candidate>> {
    // The active hold is selected as a scalar subquery (one row per order even in
    // the pathological case of more than one active hold) while the `EXISTS`
    // filter — unchanged from Phase 1 — still bounds the candidate set to orders
    // whose funds are reserved. Recovery needs the concrete `hold_id` to release.
    let rows = sqlx::query(
        "SELECT o.id, o.tenant_id, o.symbol, o.status, \
                EXTRACT(EPOCH FROM (now() - o.updated_at))::bigint AS orphan_age_secs, \
                o.created_at, o.qty, o.amount_brl, \
                ( SELECT h.id FROM holds h \
                  WHERE h.order_id = o.id AND h.status = 'active' \
                  ORDER BY h.created_at, h.id LIMIT 1 ) AS hold_id \
         FROM orders o \
         WHERE o.status IN ('pending', 'failed') \
           AND o.updated_at < now() - make_interval(secs => $1) \
           AND EXISTS ( \
               SELECT 1 FROM holds h WHERE h.order_id = o.id AND h.status = 'active' \
           ) \
         ORDER BY o.updated_at \
         LIMIT $2",
    )
    .bind(cfg.orphan_age_secs as f64)
    .bind(cfg.batch)
    .fetch_all(pool)
    .await?;

    let mut candidates = Vec::with_capacity(rows.len());
    for row in rows {
        let qty: BigDecimal = row.try_get("qty")?;
        let amount_brl: BigDecimal = row.try_get("amount_brl")?;
        candidates.push(Candidate {
            id: row.try_get("id")?,
            tenant_id: row.try_get("tenant_id")?,
            hold_id: row.try_get("hold_id")?,
            symbol: row.try_get("symbol")?,
            status_pg: row.try_get("status")?,
            orphan_age_secs: row.try_get("orphan_age_secs")?,
            created_at: row.try_get::<DateTime<Utc>, _>("created_at")?,
            ordered_qty: bigdecimal_to_f64(&qty),
            amount_brl: bigdecimal_to_f64(&amount_brl),
        });
    }
    Ok(candidates)
}

/// NUMERIC → `f64` for comparison/scan-window math only. The stored decimal is
/// never derived from this; exact money stays in `BigDecimal`/`Money`.
fn bigdecimal_to_f64(value: &BigDecimal) -> f64 {
    value.to_string().parse::<f64>().unwrap_or(0.0)
}

/// Emit the structured alert for one classified orphan. Escalating
/// classifications (partial / ambiguous) log at `error`; everything else at
/// `warn`. Field set is identical across both so log processors see one schema.
/// `dry_run` and `scan_complete` are always recorded so the log states plainly
/// why nothing was acted upon (a master-gate-closed or truncated-scan pass logs
/// here rather than mutating).
pub(crate) fn emit_alert(
    cand: &Candidate,
    views: &[MbOrderView],
    classification: Classification,
    scan_complete: bool,
    cfg: &ReconcilerConfig,
) {
    let aggregate_filled = classify::aggregate_filled(views);
    // Present the aggregate as an exact decimal using the *same* f64→Money
    // convention the live ladder uses to store fills (see discovery::money_from_f64).
    let aggregate_filled_exact = discovery::money_from_f64(aggregate_filled).to_string();
    let mb_orders = serde_json::to_string(views).unwrap_or_else(|_| "[]".to_string());

    if classification.escalate() {
        tracing::error!(
            target: "reconciler_alert",
            order_id = %cand.id,
            symbol = %cand.symbol,
            orphan_age_secs = cand.orphan_age_secs,
            status_pg = %cand.status_pg,
            mb_order_count = views.len(),
            mb_orders = %mb_orders,
            aggregate_filled,
            aggregate_filled_exact = %aggregate_filled_exact,
            ordered_qty = cand.ordered_qty,
            amount_brl = cand.amount_brl,
            classification = classification.label(),
            recommended_action = classification.recommended_action(),
            dry_run = cfg.dry_run,
            scan_complete,
            "orphaned MB order requires manual review"
        );
    } else {
        tracing::warn!(
            target: "reconciler_alert",
            order_id = %cand.id,
            symbol = %cand.symbol,
            orphan_age_secs = cand.orphan_age_secs,
            status_pg = %cand.status_pg,
            mb_order_count = views.len(),
            mb_orders = %mb_orders,
            aggregate_filled,
            aggregate_filled_exact = %aggregate_filled_exact,
            ordered_qty = cand.ordered_qty,
            amount_brl = cand.amount_brl,
            classification = classification.label(),
            recommended_action = classification.recommended_action(),
            dry_run = cfg.dry_run,
            scan_complete,
            "orphaned MB order detected (alert-only)"
        );
    }
}

/// Per-pass summary line (a coarse metrics counter): classification mix plus the
/// actions actually taken under the gate.
fn emit_summary(stats: &PassStats, cfg: &ReconcilerConfig) {
    tracing::info!(
        target: "reconciler_metrics",
        candidates = stats.candidates,
        errors = stats.errors,
        orphan_filled = stats.orphan_filled,
        orphan_open = stats.orphan_open,
        orphan_partial = stats.orphan_partial,
        orphan_none = stats.orphan_none,
        orphan_ambiguous = stats.orphan_ambiguous,
        alerted = stats.alerted,
        recovered = stats.recovered,
        cancelled = stats.cancelled,
        escalated = stats.escalated,
        dry_run = cfg.dry_run,
        allow_cancel = cfg.allow_cancel,
        allow_settle = cfg.allow_settle,
        "reconcile pass complete"
    );
}

/// Per-pass counters: one per [`Classification`], one per [`ActionOutcome`], plus
/// candidate/error totals.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct PassStats {
    candidates: usize,
    errors: usize,
    orphan_filled: usize,
    orphan_open: usize,
    orphan_partial: usize,
    orphan_none: usize,
    orphan_ambiguous: usize,
    alerted: usize,
    recovered: usize,
    cancelled: usize,
    escalated: usize,
}

impl PassStats {
    fn record(&mut self, classification: Classification) {
        match classification {
            Classification::OrphanFilled => self.orphan_filled += 1,
            Classification::OrphanOpen => self.orphan_open += 1,
            Classification::OrphanPartial => self.orphan_partial += 1,
            Classification::OrphanNone => self.orphan_none += 1,
            Classification::OrphanAmbiguous => self.orphan_ambiguous += 1,
        }
    }

    fn record_action(&mut self, action: ActionOutcome) {
        match action {
            ActionOutcome::Alerted => self.alerted += 1,
            ActionOutcome::Recovered => self.recovered += 1,
            ActionOutcome::Cancelled => self.cancelled += 1,
            ActionOutcome::Escalated => self.escalated += 1,
        }
    }
}

// ---------------------------------------------------------------------------
// On-chain delivery leg (DOLA-14): an alert-only sweep over the `deliveries`
// table that classifies each non-`confirmed` row (and detects orphans via a
// LEFT JOIN to `orders`) using the pure [`delivery_match`] classifier. It
// **never writes** — the same Phase-1 posture as the MB orphan pass under
// `dry_run` — so it is safe to run on every tick regardless of live mode.
// ---------------------------------------------------------------------------

/// One delivery row parsed from the sweep query.
struct DeliveryRow {
    order_id: Uuid,
    tenant_id: Uuid,
    status: String,
    age_secs: i64,
    tx_hash: Option<String>,
    confirmations: i64,
    last_error: Option<String>,
    /// `true` when the LEFT JOIN found a matching `orders` row.
    order_exists: bool,
}

/// One alert-only delivery-reconciliation sweep.
///
/// Scans non-`confirmed` deliveries (the cheap, index-backed set: anything that
/// could be stuck, failed, compliance-blocked, or unknown), LEFT JOINs `orders`
/// to flag orphans, classifies each via [`delivery_match::classify_delivery`],
/// and emits a structured `reconciler_alert` for every escalating verdict.
///
/// `confirmed` rows are deliberately excluded: they are the healthy terminal
/// state and scanning them every pass is wasteful. The one case this skips —
/// a `confirmed` delivery whose order has since vanished (funds delivered for a
/// now-missing order) — needs a full anti-join scan and is a documented
/// follow-up, not silently dropped.
async fn delivery_sweep(
    pool: &sqlx::PgPool,
    cfg: &ReconcilerConfig,
) -> anyhow::Result<DeliverySweepStats> {
    let rows = sqlx::query(
        "SELECT d.order_id, d.tenant_id, d.status, \
                EXTRACT(EPOCH FROM (now() - d.updated_at))::bigint AS age_secs, \
                d.tx_hash, d.confirmations, d.last_error, \
                (o.id IS NOT NULL) AS order_exists \
         FROM deliveries d \
         LEFT JOIN orders o ON o.id = d.order_id \
         WHERE d.status <> 'confirmed' \
         ORDER BY d.updated_at \
         LIMIT $1",
    )
    .bind(cfg.delivery_batch)
    .fetch_all(pool)
    .await?;

    let mut stats = DeliverySweepStats {
        scanned: rows.len(),
        ..DeliverySweepStats::default()
    };

    for row in rows {
        let row = DeliveryRow {
            order_id: row.try_get("order_id")?,
            tenant_id: row.try_get("tenant_id")?,
            status: row.try_get("status")?,
            age_secs: row.try_get("age_secs")?,
            tx_hash: row.try_get("tx_hash")?,
            confirmations: row.try_get("confirmations")?,
            last_error: row.try_get("last_error")?,
            order_exists: row.try_get("order_exists")?,
        };

        let verdict = delivery_match::classify_delivery(
            &row.status,
            row.age_secs,
            row.order_exists,
            cfg.delivery_claim_grace_secs,
            cfg.delivery_broadcast_deadline_secs,
        );
        stats.record(verdict);
        if verdict.escalate() {
            stats.alerted += 1;
            emit_delivery_alert(&row, verdict, cfg);
        }
    }

    emit_delivery_summary(&stats, cfg);
    Ok(stats)
}

/// Structured alert for one escalating delivery verdict. Only escalating
/// verdicts ([`DeliveryMatch::escalate`]) reach this, so it logs at `error`;
/// it reuses the `reconciler_alert` target (with `kind = "delivery"` and the
/// delivery-specific fields) so log processors see the same alert stream as the
/// MB orphan pass.
fn emit_delivery_alert(row: &DeliveryRow, verdict: DeliveryMatch, cfg: &ReconcilerConfig) {
    tracing::error!(
        target: "reconciler_alert",
        kind = "delivery",
        order_id = %row.order_id,
        tenant_id = %row.tenant_id,
        delivery_status = %row.status,
        age_secs = row.age_secs,
        tx_hash = row.tx_hash.as_deref().unwrap_or(""),
        confirmations = row.confirmations,
        last_error = row.last_error.as_deref().unwrap_or(""),
        order_exists = row.order_exists,
        classification = verdict.label(),
        recommended_action = verdict.recommended_action(),
        check_deliveries = cfg.check_deliveries,
        "stablecoin delivery requires manual review"
    );
}

/// Per-sweep summary line (a coarse metrics counter), on the same
/// `reconciler_metrics` target as the MB pass summary.
fn emit_delivery_summary(stats: &DeliverySweepStats, cfg: &ReconcilerConfig) {
    tracing::info!(
        target: "reconciler_metrics",
        kind = "delivery",
        scanned = stats.scanned,
        delivered = stats.delivered,
        in_flight = stats.in_flight,
        stuck_claimed = stats.stuck_claimed,
        stuck_broadcast = stats.stuck_broadcast,
        failed = stats.failed,
        compliance_blocked = stats.compliance_blocked,
        orphan = stats.orphan,
        unknown = stats.unknown,
        alerted = stats.alerted,
        check_deliveries = cfg.check_deliveries,
        "delivery reconciliation sweep complete"
    );
}

/// Per-sweep counters: one per [`DeliveryMatch`] verdict, plus scan/alert
/// totals. `delivered` mirrors the classifier for completeness; the cheap sweep
/// excludes `confirmed` rows, so in practice it stays `0` here.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct DeliverySweepStats {
    scanned: usize,
    delivered: usize,
    in_flight: usize,
    stuck_claimed: usize,
    stuck_broadcast: usize,
    failed: usize,
    compliance_blocked: usize,
    orphan: usize,
    unknown: usize,
    alerted: usize,
}

impl DeliverySweepStats {
    fn record(&mut self, verdict: DeliveryMatch) {
        match verdict {
            DeliveryMatch::Delivered => self.delivered += 1,
            DeliveryMatch::InFlight => self.in_flight += 1,
            DeliveryMatch::StuckClaimed => self.stuck_claimed += 1,
            DeliveryMatch::StuckBroadcast => self.stuck_broadcast += 1,
            DeliveryMatch::Failed => self.failed += 1,
            DeliveryMatch::ComplianceBlocked => self.compliance_blocked += 1,
            DeliveryMatch::OrphanDelivery => self.orphan += 1,
            DeliveryMatch::Unknown => self.unknown += 1,
        }
    }
}

#[cfg(test)]
mod tests {
    //! Phase-1 safety proofs. The DB-backed tests run only when `DATABASE_URL`
    //! is set (docker-compose Postgres with `migrations/` applied); otherwise they
    //! self-skip, so `cargo test` stays green without a database — the same
    //! convention as the executor's idempotency proofs. They never touch MB: the
    //! `run_pass` discovery is injected.
    //!
    //!   DATABASE_URL=postgres://zizuh:zizuh@127.0.0.1:5432/zizuh_trading \
    //!     cargo test -p zizuh-reconciler -- --test-threads=1

    use super::*;
    use sqlx::PgPool;
    use uuid::Uuid;

    async fn pool() -> Option<PgPool> {
        let url = std::env::var("DATABASE_URL").ok()?;
        match PgPool::connect(&url).await {
            Ok(p) => Some(p),
            Err(e) => {
                eprintln!("skipping reconciler DB test (cannot connect): {e}");
                None
            }
        }
    }

    fn test_cfg() -> ReconcilerConfig {
        ReconcilerConfig {
            database_url: String::new(),
            poll_secs: 300,
            orphan_age_secs: config::MIN_ORPHAN_AGE_SECS, // the production safety floor
            // Large enough that a shared dev DB's accumulated orphans never push
            // the seeded order past the LIMIT (assertions check containment).
            batch: 10_000,
            dry_run: true,
            allow_cancel: false,
            allow_settle: false,
            scan_page_size: 100,
            max_scan_pages: 50,
            scan_margin_secs: 60,
            scan_window_secs: 1800,
            check_deliveries: true,
            delivery_claim_grace_secs: 300,
            delivery_broadcast_deadline_secs: 1800,
            // Large enough that a shared dev DB's accumulated deliveries never
            // push a freshly-seeded row past the LIMIT (assertions check
            // containment / lower bounds, not exact totals).
            delivery_batch: 10_000,
        }
    }

    /// Seed a fresh tenant + account + active quote + `pending` order + active
    /// hold, with the order's `updated_at`/`created_at` set `age_secs` in the
    /// past. Every id is unique per call, so runs never collide and assertions can
    /// filter on the returned order id in a shared DB. Returns the order id.
    async fn seed_orphan(pool: &PgPool, age_secs: i64) -> Uuid {
        let tenant = Uuid::now_v7();
        let account = Uuid::now_v7();
        let quote = Uuid::now_v7();
        let order = Uuid::now_v7();
        let hold = Uuid::now_v7();

        sqlx::query("INSERT INTO tenants (id, name) VALUES ($1, $2)")
            .bind(tenant)
            .bind(format!("recon-{tenant}"))
            .execute(pool)
            .await
            .expect("insert tenant");

        sqlx::query(
            "INSERT INTO accounts (id, tenant_id, owner, asset, balance) \
             VALUES ($1, $2, $3, 'BRL', 0)",
        )
        .bind(account)
        .bind(tenant)
        .bind(format!("OMNIBUS-{account}"))
        .execute(pool)
        .await
        .expect("insert account");

        sqlx::query(
            "INSERT INTO quotes \
             (id, tenant_id, symbol, qty, mb_price, spread_bps, all_in_price, amount_brl, expires_at) \
             VALUES ($1, $2, 'BTC-BRL', 0.005, 100000, 50, 100500, 502.5, now() + interval '1 hour')",
        )
        .bind(quote)
        .bind(tenant)
        .execute(pool)
        .await
        .expect("insert quote");

        sqlx::query(
            "INSERT INTO orders \
             (id, tenant_id, quote_id, symbol, status, amount_brl, qty, idempotency_key, created_at, updated_at) \
             VALUES ($1, $2, $3, 'BTC-BRL', 'pending', 502.5, 0.005, $4, \
                     now() - make_interval(secs => $5), now() - make_interval(secs => $5))",
        )
        .bind(order)
        .bind(tenant)
        .bind(quote)
        .bind(format!("idem-{order}"))
        .bind(age_secs as f64)
        .execute(pool)
        .await
        .expect("insert order");

        sqlx::query(
            "INSERT INTO holds (id, tenant_id, account_id, order_id, amount, status) \
             VALUES ($1, $2, $3, $4, 502.5, 'active')",
        )
        .bind(hold)
        .bind(tenant)
        .bind(account)
        .bind(order)
        .execute(pool)
        .await
        .expect("insert hold");

        order
    }

    async fn order_updated_at(pool: &PgPool, id: Uuid) -> DateTime<Utc> {
        sqlx::query_scalar::<_, DateTime<Utc>>("SELECT updated_at FROM orders WHERE id = $1")
            .bind(id)
            .fetch_one(pool)
            .await
            .expect("order updated_at")
    }

    async fn order_status(pool: &PgPool, id: Uuid) -> String {
        sqlx::query_scalar::<_, String>("SELECT status FROM orders WHERE id = $1")
            .bind(id)
            .fetch_one(pool)
            .await
            .expect("order status")
    }

    async fn hold_status(pool: &PgPool, order_id: Uuid) -> String {
        sqlx::query_scalar::<_, String>("SELECT status FROM holds WHERE order_id = $1")
            .bind(order_id)
            .fetch_one(pool)
            .await
            .expect("hold status")
    }

    async fn table_count(pool: &PgPool, table: &str) -> i64 {
        // `table` is a hardcoded literal from this test module, never user input.
        sqlx::query_scalar::<_, i64>(&format!("SELECT count(*) FROM {table}"))
            .fetch_one(pool)
            .await
            .expect("table count")
    }

    /// §6.4 — the candidate scan honours the orphan-age window: an order older
    /// than the threshold is a candidate; a recent one is not.
    #[tokio::test]
    async fn fetch_candidates_respects_orphan_age_window() {
        let Some(pool) = pool().await else {
            eprintln!("DATABASE_URL unset; skipping discovery-window test");
            return;
        };
        let cfg = test_cfg(); // orphan_age_secs = the production floor

        // Ages straddle the configured threshold so the test tracks the floor
        // rather than a hard-coded age that goes stale when the floor changes.
        let old = seed_orphan(&pool, cfg.orphan_age_secs + 100).await; // past → candidate
        let recent = seed_orphan(&pool, cfg.orphan_age_secs - 100).await; // inside → excluded

        let ids: Vec<Uuid> = fetch_candidates(&pool, &cfg)
            .await
            .expect("fetch candidates")
            .into_iter()
            .map(|c| c.id)
            .collect();

        assert!(
            ids.contains(&old),
            "order past the orphan-age threshold must be a candidate"
        );
        assert!(
            !ids.contains(&recent),
            "order within the orphan-age window must be excluded"
        );
    }

    /// §6.5 — the alert-only pass writes nothing, even for the most "actionable"
    /// case (a full fill MB acquired that our DB missed). The order, its hold, and
    /// every side-effect table are byte-for-byte unchanged.
    #[tokio::test]
    async fn alert_only_pass_writes_nothing() {
        let Some(pool) = pool().await else {
            eprintln!("DATABASE_URL unset; skipping zero-writes test");
            return;
        };
        let cfg = test_cfg();
        let order = seed_orphan(&pool, cfg.orphan_age_secs + 100).await;

        let before_updated_at = order_updated_at(&pool, order).await;
        let before_status = order_status(&pool, order).await;
        let before_hold = hold_status(&pool, order).await;
        let before_fills = table_count(&pool, "fills").await;
        let before_outbox = table_count(&pool, "outbox").await;
        let before_processed = table_count(&pool, "processed_messages").await;

        // Inject discovery reporting a FULL fill (ORPHAN_FILLED) for our order —
        // the most tempting state to act on. With the default dry-run config the
        // pass must still write nothing, even though the scan is `complete`.
        let target = order;
        let ledger = Ledger::new(pool.clone());
        let stats = run_pass(
            &pool,
            &ledger,
            None, // no MB client needed: dry-run never reaches a mutation
            "",
            &cfg,
            move |cand: Candidate| async move {
                if cand.id == target {
                    Ok(DiscoveryOutcome {
                        views: vec![MbOrderView {
                            id: "MB-RECON-1".to_string(),
                            external_id: format!("{}s0-c0", discovery::external_id_prefix(target)),
                            status: "filled".to_string(),
                            filled_qty: cand.ordered_qty,
                            avg_price: Some(100000.0),
                            fee: 0.0,
                        }],
                        complete: true,
                    })
                } else {
                    Ok(DiscoveryOutcome {
                        views: Vec::new(),
                        complete: true,
                    })
                }
            },
        )
        .await
        .expect("run_pass");

        assert!(
            stats.candidates >= 1,
            "our seeded order should be a candidate"
        );
        assert!(
            stats.orphan_filled >= 1,
            "seeded order should classify as ORPHAN_FILLED"
        );

        assert_eq!(
            order_updated_at(&pool, order).await,
            before_updated_at,
            "order.updated_at must be unchanged"
        );
        assert_eq!(order_status(&pool, order).await, before_status);
        assert_eq!(order_status(&pool, order).await, "pending");
        assert_eq!(hold_status(&pool, order).await, before_hold);
        assert_eq!(
            hold_status(&pool, order).await,
            "active",
            "hold still active"
        );
        assert_eq!(
            table_count(&pool, "fills").await,
            before_fills,
            "no fills written"
        );
        assert_eq!(
            table_count(&pool, "outbox").await,
            before_outbox,
            "no outbox rows written"
        );
        assert_eq!(
            table_count(&pool, "processed_messages").await,
            before_processed,
            "processed_messages untouched"
        );
    }

    /// §6.7 — with no MB client the *MB orphan pass* is a no-op: the tick returns
    /// empty [`PassStats`]. (The alert-only delivery sweep may run first, but it
    /// returns its own stats and never writes, so the MB-pass contract is
    /// unchanged — see the dedicated delivery-sweep tests below.)
    #[tokio::test]
    async fn reconcile_tick_without_mb_client_is_a_noop() {
        let Some(pool) = pool().await else {
            eprintln!("DATABASE_URL unset; skipping no-creds guard test");
            return;
        };
        let cfg = test_cfg();
        let ledger = Ledger::new(pool.clone());
        let stats = reconcile_tick(&pool, &ledger, None, "", &cfg)
            .await
            .expect("tick with no MB client");
        assert_eq!(
            stats,
            PassStats::default(),
            "no MB client → no work and no stats"
        );
    }

    /// Pure check: each classification increments exactly its own counter.
    #[test]
    fn pass_stats_records_each_classification() {
        let mut s = PassStats::default();
        s.record(Classification::OrphanFilled);
        s.record(Classification::OrphanFilled);
        s.record(Classification::OrphanOpen);
        s.record(Classification::OrphanPartial);
        s.record(Classification::OrphanNone);
        s.record(Classification::OrphanAmbiguous);

        assert_eq!(s.orphan_filled, 2);
        assert_eq!(s.orphan_open, 1);
        assert_eq!(s.orphan_partial, 1);
        assert_eq!(s.orphan_none, 1);
        assert_eq!(s.orphan_ambiguous, 1);
    }

    /// Pure check: each verdict increments exactly its own delivery counter.
    #[test]
    fn delivery_sweep_stats_records_each_verdict() {
        let mut s = DeliverySweepStats::default();
        s.record(DeliveryMatch::Delivered);
        s.record(DeliveryMatch::InFlight);
        s.record(DeliveryMatch::InFlight);
        s.record(DeliveryMatch::StuckClaimed);
        s.record(DeliveryMatch::StuckBroadcast);
        s.record(DeliveryMatch::Failed);
        s.record(DeliveryMatch::ComplianceBlocked);
        s.record(DeliveryMatch::OrphanDelivery);
        s.record(DeliveryMatch::Unknown);

        assert_eq!(s.delivered, 1);
        assert_eq!(s.in_flight, 2);
        assert_eq!(s.stuck_claimed, 1);
        assert_eq!(s.stuck_broadcast, 1);
        assert_eq!(s.failed, 1);
        assert_eq!(s.compliance_blocked, 1);
        assert_eq!(s.orphan, 1);
        assert_eq!(s.unknown, 1);
    }

    /// Insert a delivery row directly, with `created_at`/`updated_at` set
    /// `age_secs` in the past. The reconciler sweep never selects the `target`
    /// column, but the `deliverer`'s confirmation sweep — which shares this DB in
    /// `cargo test` and scans every `broadcast` row — deserializes it, so the
    /// seed writes a **real** [`DeliveryTarget`] (built from the domain type so
    /// it can never drift from production serialization) rather than a placeholder
    /// that would poison that cross-package sweep. There is no FK from
    /// `deliveries.order_id` to `orders`, so a non-existent `order_id` seeds an
    /// orphan. Returns nothing — callers assert via the sweep / a per-row snapshot
    /// keyed on `order_id`.
    async fn seed_delivery(
        pool: &PgPool,
        order_id: Uuid,
        status: &str,
        age_secs: i64,
        tx_hash: Option<&str>,
        confirmations: i64,
    ) {
        use domain::onramp::{Chain, DeliveryTarget, Stablecoin};
        let target = DeliveryTarget::new(
            Chain::Polygon,
            Stablecoin::Usdc,
            "0x52908400098527886E0F7030069857D2E4169EE7",
        )
        .expect("valid delivery target");
        let target_json = serde_json::to_value(&target).expect("serialize delivery target");
        sqlx::query(
            "INSERT INTO deliveries \
             (order_id, tenant_id, target, token_address, token_decimals, amount, \
              status, tx_hash, confirmations, created_at, updated_at) \
             VALUES ($1, $2, $3, $4, 6, 100, $5, $6, $7, \
                     now() - make_interval(secs => $8), now() - make_interval(secs => $8))",
        )
        .bind(order_id)
        .bind(Uuid::now_v7())
        .bind(&target_json)
        .bind("0x3c499c542cef5e3811e1192ce70d8cc03d5c3359")
        .bind(status)
        .bind(tx_hash)
        .bind(confirmations)
        .bind(age_secs as f64)
        .execute(pool)
        .await
        .expect("insert delivery");
    }

    /// Snapshot the mutable fields of one delivery row, to prove the sweep
    /// leaves it byte-for-byte unchanged.
    async fn delivery_snapshot(pool: &PgPool, order_id: Uuid) -> (String, DateTime<Utc>, i64) {
        let row = sqlx::query(
            "SELECT status, updated_at, confirmations FROM deliveries WHERE order_id = $1",
        )
        .bind(order_id)
        .fetch_one(pool)
        .await
        .expect("delivery snapshot");
        (
            row.try_get("status").unwrap(),
            row.try_get("updated_at").unwrap(),
            row.try_get("confirmations").unwrap(),
        )
    }

    /// The delivery sweep reads the real `deliveries` schema, classifies a
    /// `broadcast` row that has blown its confirmation deadline as
    /// `STUCK_BROADCAST`, and — like every Phase-1 path — writes nothing: the
    /// seeded row is byte-for-byte unchanged afterward.
    #[tokio::test]
    async fn delivery_sweep_flags_stuck_broadcast_without_writing() {
        let Some(pool) = pool().await else {
            eprintln!("DATABASE_URL unset; skipping delivery-sweep stuck test");
            return;
        };
        let cfg = test_cfg();

        // A real order so the row is NOT an orphan, then a broadcast delivery
        // aged past the deadline. seed_orphan builds the order (its 'pending'
        // status is irrelevant here — the sweep only checks existence).
        let order = seed_orphan(&pool, cfg.orphan_age_secs + 100).await;
        let age = cfg.delivery_broadcast_deadline_secs + 100;
        seed_delivery(&pool, order, "broadcast", age, Some("0xdeadbeef"), 3).await;

        let before = delivery_snapshot(&pool, order).await;
        let stats = delivery_sweep(&pool, &cfg).await.expect("delivery sweep");

        assert!(stats.scanned >= 1, "seeded row should be scanned");
        assert!(
            stats.stuck_broadcast >= 1,
            "broadcast past the deadline must classify as STUCK_BROADCAST"
        );

        let after = delivery_snapshot(&pool, order).await;
        assert_eq!(before, after, "delivery sweep must not write to the row");
    }

    /// A delivery whose `order_id` has no matching order is flagged
    /// `ORPHAN_DELIVERY` (data-integrity drift) — proving the LEFT JOIN
    /// anti-match drives the classifier. Still zero writes.
    #[tokio::test]
    async fn delivery_sweep_flags_orphan_when_order_missing() {
        let Some(pool) = pool().await else {
            eprintln!("DATABASE_URL unset; skipping delivery-sweep orphan test");
            return;
        };
        let cfg = test_cfg();

        // A random order id that exists in no `orders` row → orphan delivery.
        let ghost = Uuid::now_v7();
        seed_delivery(&pool, ghost, "claimed", 10, None, 0).await;

        let before = delivery_snapshot(&pool, ghost).await;
        let stats = delivery_sweep(&pool, &cfg).await.expect("delivery sweep");

        assert!(
            stats.orphan >= 1,
            "a delivery with no matching order must classify as ORPHAN_DELIVERY"
        );

        let after = delivery_snapshot(&pool, ghost).await;
        assert_eq!(before, after, "delivery sweep must not write to the row");
    }
}
