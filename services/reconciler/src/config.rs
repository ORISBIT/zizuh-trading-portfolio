//! Reconciler configuration, loaded from `RECONCILER_*` environment variables.
//!
//! Mirrors the lightweight env-config style used elsewhere in the workspace
//! (`required` / `parse_or` over `std::env`, no external config crate).

use std::env;

/// Minimum orphan age, in seconds, before an order is eligible as a candidate.
///
/// The candidate clock is `now() - updated_at`, and a *pending* order's
/// `updated_at` equals its `created_at` — nothing bumps it once the ladder
/// starts (only the executor's terminal `failed`/`filled` write touches it). So
/// this budget is measured from order **creation**, not from ladder start, and
/// must cover BOTH:
///   * pre-ladder latency `T_pre` — outbox relay idle-sleep + AMQP + the
///     claim-before-execute commit, and
///   * the worst-case ladder runtime — stage1 300 + stage2 120 + taker 120
///     ≈ 540s, *plus* per-stage overrun when MB is degraded (a 5xx-retried,
///     rate-limited poll runs ~10s, and the per-stage timeout is a soft check
///     at the loop top, so a stage can finish tens of seconds late).
///
/// `T_pre` eats into this window rather than adding to it, so the floor sits at
/// 900s — comfortably above `T_pre + worst-case ladder` — so an order still
/// being worked is never misread as orphaned. A configured value below this
/// floor is clamped up.
pub const MIN_ORPHAN_AGE_SECS: i64 = 900;

#[derive(Debug)]
pub enum ConfigError {
    Missing(&'static str),
    Invalid {
        key: &'static str,
        value: String,
        expected: &'static str,
    },
}

impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ConfigError::Missing(key) => write!(f, "missing required env var: {key}"),
            ConfigError::Invalid {
                key,
                value,
                expected,
            } => write!(
                f,
                "invalid value for {key}: {value:?} (expected {expected})"
            ),
        }
    }
}

impl std::error::Error for ConfigError {}

#[derive(Debug, Clone)]
pub struct ReconcilerConfig {
    pub database_url: String,
    /// Seconds between reconcile passes. Minutes-scale by default — this is a
    /// recovery sweep, not a hot loop.
    pub poll_secs: u64,
    /// An order must be older than this to be a candidate. The clock is
    /// `now() - updated_at`, which for a *pending* order equals `created_at`
    /// (see [`MIN_ORPHAN_AGE_SECS`] for why the budget runs from creation).
    /// Floored at [`MIN_ORPHAN_AGE_SECS`].
    pub orphan_age_secs: i64,
    /// Max candidate orders examined per pass.
    pub batch: i64,
    /// Master safety switch. While `true` (the default) every pass is alert-only
    /// — zero DB writes, zero MB mutations, zero events — exactly as Phase 1.
    /// Recovery actions require this to be `false` **and** the matching
    /// per-capability flag below.
    pub dry_run: bool,
    /// Per-capability gate for the cancel/release path (`OrphanOpen`/`OrphanNone`):
    /// cancel resting MB orders, then release the hold + mark the order `failed`.
    /// Default `false`. Has no effect unless `dry_run` is `false`.
    pub allow_cancel: bool,
    /// Per-capability gate for the recover-forward path (`OrphanFilled`): record
    /// the fills MB already executed + enqueue `order.settle.v1` for the settler.
    /// Default `false`. Has no effect unless `dry_run` is `false`.
    pub allow_settle: bool,
    /// Page size for the per-symbol order scan (MB caps at 100).
    pub scan_page_size: u32,
    /// Hard cap on pages per candidate scan; a safety backstop against a
    /// non-advancing cursor. Hitting it is logged (the scan may be incomplete).
    pub max_scan_pages: u32,
    /// How far *before* an order's `created_at` to start the MB scan window
    /// (seconds) — absorbs clock skew between our DB and MB.
    pub scan_margin_secs: i64,
    /// How far *after* an order's `created_at` to end the MB scan window
    /// (seconds) — must cover the full ladder runtime plus headroom.
    pub scan_window_secs: i64,
    /// Whether each pass also runs the on-chain delivery-reconciliation sweep
    /// (DOLA-14 delivery leg). Default `true`. That sweep is **always
    /// alert-only regardless of `dry_run`** — it never writes — so it is safe
    /// to leave on even while the MB recovery gate is closed.
    pub check_deliveries: bool,
    /// A `claimed` delivery older than this (seconds) is flagged
    /// `STUCK_CLAIMED`. Claim→broadcast is near-instant, so a long-lived claim
    /// means the deliverer stalled or fail-closed on an absent signer.
    pub delivery_claim_grace_secs: i64,
    /// A `broadcast` delivery older than this (seconds) is flagged
    /// `STUCK_BROADCAST`: submitted but never reaching confirmation depth
    /// (dropped/underpriced tx, reorg, or chain congestion).
    pub delivery_broadcast_deadline_secs: i64,
    /// Max deliveries examined per delivery sweep.
    pub delivery_batch: i64,
}

impl ReconcilerConfig {
    pub fn from_env() -> Result<Self, ConfigError> {
        let database_url = required("DATABASE_URL")?;
        let poll_secs = parse_or("RECONCILER_POLL_SECS", 300u64)?;

        let mut orphan_age_secs = parse_or("RECONCILER_ORPHAN_AGE_SECS", MIN_ORPHAN_AGE_SECS)?;
        if orphan_age_secs < MIN_ORPHAN_AGE_SECS {
            tracing::warn!(
                configured = orphan_age_secs,
                floor = MIN_ORPHAN_AGE_SECS,
                "RECONCILER_ORPHAN_AGE_SECS below safety floor; clamping up"
            );
            orphan_age_secs = MIN_ORPHAN_AGE_SECS;
        }

        let batch = parse_or("RECONCILER_BATCH", 50i64)?;
        let dry_run = parse_or("RECONCILER_DRY_RUN", true)?;
        let allow_cancel = parse_or("RECONCILER_ALLOW_CANCEL", false)?;
        let allow_settle = parse_or("RECONCILER_ALLOW_SETTLE", false)?;
        let scan_page_size = parse_or("RECONCILER_SCAN_PAGE_SIZE", 100u32)?;
        let max_scan_pages = parse_or("RECONCILER_MAX_SCAN_PAGES", 50u32)?;
        let scan_margin_secs = parse_or("RECONCILER_SCAN_MARGIN_SECS", 60i64)?;
        let scan_window_secs = parse_or("RECONCILER_SCAN_WINDOW_SECS", 1800i64)?;

        let check_deliveries = parse_or("RECONCILER_CHECK_DELIVERIES", true)?;
        let delivery_claim_grace_secs = parse_or("RECONCILER_DELIVERY_CLAIM_GRACE_SECS", 300i64)?;
        let delivery_broadcast_deadline_secs =
            parse_or("RECONCILER_DELIVERY_BROADCAST_DEADLINE_SECS", 1800i64)?;
        let delivery_batch = parse_or("RECONCILER_DELIVERY_BATCH", 100i64)?;

        Ok(Self {
            database_url,
            poll_secs,
            orphan_age_secs,
            batch,
            dry_run,
            allow_cancel,
            allow_settle,
            scan_page_size,
            max_scan_pages,
            scan_margin_secs,
            scan_window_secs,
            check_deliveries,
            delivery_claim_grace_secs,
            delivery_broadcast_deadline_secs,
            delivery_batch,
        })
    }
}

fn required(key: &'static str) -> Result<String, ConfigError> {
    match env::var(key) {
        Ok(value) if !value.trim().is_empty() => Ok(value),
        _ => Err(ConfigError::Missing(key)),
    }
}

fn parse_or<T>(key: &'static str, default: T) -> Result<T, ConfigError>
where
    T: std::str::FromStr,
{
    match env::var(key) {
        Ok(value) if !value.trim().is_empty() => {
            value.trim().parse::<T>().map_err(|_| ConfigError::Invalid {
                key,
                value,
                expected: std::any::type_name::<T>(),
            })
        }
        _ => Ok(default),
    }
}
