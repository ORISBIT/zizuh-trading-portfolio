//! Live maker → taker execution ladder.
//!
//! Ported from the challenge-5 reference `bin/mb_smart_buy_monitor.rs`, retargeted
//! from its localhost proxy onto the real Mercado Bitcoin v4 client
//! (`mb_client::MercadoBitcoinClient`). Walks three stages —
//! [`Stage::MakerPassive`] → [`Stage::MakerAggressive`] → [`Stage::TakerImmediate`]
//! — placing a post-only / limit buy for the remaining quantity, polling its
//! status, and repricing (cancel + recreate the remainder) when the book moves
//! against the resting order. Each MB order that fills produces one [`Fill`].
//!
//! Two safety properties differ from the reference (which targets a sandbox and
//! is not idempotent):
//!   1. **Deterministic `externalId`s** — `ord-{order_id}-s{stage}-c{cycle}` —
//!      so a re-placed order is recognisable upstream rather than a fresh UUID.
//!   2. **Price cap** — every placement is rejected with
//!      [`EngineError::PriceOutOfTolerance`] if its limit would exceed the quoted
//!      all-in price (optionally widened by `max_slippage_bps`). We never place a
//!      buy above what the customer was quoted.

use std::time::{Duration, Instant};

use domain::Money;
use domain::ids::OrderId;
use domain::models::Fill;
use mb_client::{MercadoBitcoinClient, MercadoBitcoinClientError, OrderBook, OrderType};
use serde_json::Value;
use tracing::{info, warn};

use crate::{EngineError, ExecutionInput, Stage};

/// Quantity below which the remainder is considered fully filled.
const EPSILON: f64 = 1e-12;
/// A book level only sets the price if it holds at least this fraction of the
/// quantity we still need — avoids pricing off a dust level at top of book.
const MIN_EFFECTIVE_TOP_QTY_RATIO: f64 = 0.14;

/// Env-tunable knobs for the live ladder. `Default` mirrors the challenge-5
/// reference defaults.
#[derive(Debug, Clone)]
pub struct LiveConfig {
    pub poll_secs: u64,
    pub stage1_timeout_secs: u64,
    pub stage2_timeout_secs: u64,
    pub taker_deadline_secs: u64,
    pub reprice_confirm_polls: u64,
    pub reprice_cooldown_secs: u64,
    pub min_top_qty_ratio: f64,
    /// Slippage tolerance, in basis points, applied on top of the quote's
    /// all-in price to form the placement cap. `0` = cap exactly at the quote.
    pub max_slippage_bps: f64,
}

impl Default for LiveConfig {
    fn default() -> Self {
        Self {
            poll_secs: 2,
            stage1_timeout_secs: 300,
            stage2_timeout_secs: 120,
            taker_deadline_secs: 120,
            reprice_confirm_polls: 2,
            reprice_cooldown_secs: 3,
            min_top_qty_ratio: MIN_EFFECTIVE_TOP_QTY_RATIO,
            max_slippage_bps: 0.0,
        }
    }
}

/// One MB order currently being polled within a stage.
#[derive(Debug, Clone)]
struct ActiveOrder {
    order_id: String,
    limit_price: f64,
    submitted_qty: f64,
}

/// Fields we read back from `GET /orders/{id}` (raw JSON, multi-variant keys).
#[derive(Debug, Clone)]
struct OrderSnapshot {
    status: String,
    filled_qty: f64,
    avg_price: Option<f64>,
    fee: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CancelOutcome {
    Canceled,
    AlreadyInactive,
}

/// Static per-stage plan.
struct StagePlan {
    stage: Stage,
    idx: usize,
    timeout: Duration,
    order_type: OrderType,
}

/// Run the full ladder for `input`, returning one [`Fill`] per MB order that
/// filled. Stops as soon as the cumulative fill covers the requested quantity.
pub(crate) async fn run_live(
    mb: &MercadoBitcoinClient,
    account_id: &str,
    input: &ExecutionInput,
    cfg: &LiveConfig,
) -> Result<Vec<Fill>, EngineError> {
    let total_qty = money_to_f64(&input.qty)?;
    if total_qty <= EPSILON {
        return Ok(Vec::new());
    }
    if input.tick <= 0.0 {
        return Err(EngineError::Execution(
            "tick must be greater than zero".into(),
        ));
    }

    let cap = price_cap(&input.unit_price, cfg.max_slippage_bps)?;

    let plans = [
        StagePlan {
            stage: Stage::MakerPassive,
            idx: 0,
            timeout: Duration::from_secs(cfg.stage1_timeout_secs),
            order_type: OrderType::PostOnly,
        },
        StagePlan {
            stage: Stage::MakerAggressive,
            idx: 1,
            timeout: Duration::from_secs(cfg.stage2_timeout_secs),
            order_type: OrderType::PostOnly,
        },
        StagePlan {
            stage: Stage::TakerImmediate,
            idx: 2,
            timeout: Duration::from_secs(cfg.taker_deadline_secs),
            order_type: OrderType::Limit,
        },
    ];

    let mut fills: Vec<Fill> = Vec::new();
    let mut filled_total = 0.0_f64;

    for plan in &plans {
        let remaining = compute_remaining_qty(total_qty, filled_total);
        if remaining <= EPSILON {
            break;
        }

        info!(
            order_id = %input.order_id,
            stage = %stage_name(plan.stage),
            remaining,
            "live: entering stage"
        );

        let stage_fills = run_stage(
            mb,
            account_id,
            &input.symbol,
            input.order_id,
            plan,
            remaining,
            input.tick,
            cap,
            cfg,
        )
        .await?;

        for fill in &stage_fills {
            filled_total += money_to_f64(&fill.qty)?;
        }
        fills.extend(stage_fills);

        if compute_remaining_qty(total_qty, filled_total) <= EPSILON {
            break;
        }
    }

    if compute_remaining_qty(total_qty, filled_total) > EPSILON {
        warn!(
            order_id = %input.order_id,
            total_qty,
            filled_total,
            "live: ladder exhausted with quantity remaining"
        );
        return Err(EngineError::DeadlineExceeded);
    }

    Ok(fills)
}

/// One stage: place for `qty`, poll, reprice on confirmed book moves, recreate
/// the remainder, until filled / inactive-exhausted / stage timeout.
#[allow(clippy::too_many_arguments)]
async fn run_stage(
    mb: &MercadoBitcoinClient,
    account_id: &str,
    symbol: &str,
    order_id: OrderId,
    plan: &StagePlan,
    qty: f64,
    tick: f64,
    cap: f64,
    cfg: &LiveConfig,
) -> Result<Vec<Fill>, EngineError> {
    let stage_start = Instant::now();
    let poll = Duration::from_secs(cfg.poll_secs);
    let reprice_cooldown = Duration::from_secs(cfg.reprice_cooldown_secs);

    let initial_qty = qty;
    let mut executed_in_stage = 0.0_f64;
    let mut fills: Vec<Fill> = Vec::new();
    let mut cycle: u64 = 1;
    let mut up_streak: u64 = 0;
    let mut down_streak: u64 = 0;
    let mut last_reprice_at: Option<Instant> = None;

    let mut active = create_stage_order(
        mb,
        account_id,
        symbol,
        order_id,
        plan,
        initial_qty,
        tick,
        cap,
        cfg,
        cycle,
    )
    .await?;

    loop {
        // Stage timeout: cancel, capture the final fill, hand off to the next stage.
        if stage_start.elapsed() >= plan.timeout {
            info!(
                order_id = %order_id,
                stage = %stage_name(plan.stage),
                elapsed_secs = stage_start.elapsed().as_secs(),
                "live: stage timeout, canceling"
            );
            let _ = cancel_active(mb, account_id, symbol, &active.order_id).await;
            if let Ok(snap) = get_snapshot(mb, account_id, symbol, &active.order_id).await {
                push_fill(&mut fills, order_id, &active, &snap);
            }
            break;
        }

        let snap = get_snapshot(mb, account_id, symbol, &active.order_id).await?;
        let filled_in_active = snap.filled_qty.min(active.submitted_qty);
        let remaining = compute_remaining_qty(initial_qty, executed_in_stage + filled_in_active);

        if should_terminate(&snap.status, remaining) {
            // Terminal for this stage — no need to fold into `executed_in_stage`,
            // we break out immediately below.
            push_fill(&mut fills, order_id, &active, &snap);
            info!(
                order_id = %order_id,
                stage = %stage_name(plan.stage),
                cycle,
                mb_order_id = %active.order_id,
                status = %snap.status,
                filled = filled_in_active,
                "live: stage complete"
            );
            break;
        }

        // Decide whether the book has moved enough to justify repricing.
        let current_limit = active.limit_price;
        let min_top_qty = remaining * cfg.min_top_qty_ratio;
        let (outbid, downshift) = match plan.stage {
            Stage::MakerPassive => {
                let best_bid = best_price(mb, symbol, Side::Bid, min_top_qty, cfg).await?;
                (
                    detect_outbid(best_bid, current_limit),
                    detect_downshift(best_bid, current_limit, tick),
                )
            }
            Stage::MakerAggressive => {
                let best_ask = best_price(mb, symbol, Side::Ask, min_top_qty, cfg).await?;
                let target = best_ask - tick;
                let shifted_up = target > current_limit + EPSILON;
                let shifted_down = current_limit > target + tick + EPSILON;
                (shifted_up, shifted_down)
            }
            // Taker never reprices; it only recreates if the order goes inactive.
            Stage::TakerImmediate => (false, false),
        };

        up_streak = next_streak(outbid, up_streak);
        down_streak = next_streak(downshift, down_streak);
        let cooldown_ready = is_cooldown_ready(last_reprice_at, reprice_cooldown, Instant::now());
        let reprice = (outbid && has_confirmed_signal(up_streak, cfg.reprice_confirm_polls)
            || downshift && has_confirmed_signal(down_streak, cfg.reprice_confirm_polls))
            && cooldown_ready;

        let inactive = is_inactive_status(&snap.status);

        if reprice {
            let outcome = cancel_active(mb, account_id, symbol, &active.order_id).await?;

            // On a benign "already inactive" cancel the order may have filled in
            // the gap; re-read and bail out if it actually completed.
            let final_snap = if outcome == CancelOutcome::AlreadyInactive {
                get_snapshot(mb, account_id, symbol, &active.order_id)
                    .await
                    .unwrap_or_else(|_| snap.clone())
            } else {
                snap.clone()
            };
            let filled_final = final_snap.filled_qty.min(active.submitted_qty);
            executed_in_stage += filled_final;
            push_fill(&mut fills, order_id, &active, &final_snap);

            let r = compute_remaining_qty(initial_qty, executed_in_stage);
            if r <= EPSILON {
                break;
            }

            up_streak = 0;
            down_streak = 0;
            last_reprice_at = Some(Instant::now());
            cycle += 1;
            active = create_stage_order(
                mb, account_id, symbol, order_id, plan, r, tick, cap, cfg, cycle,
            )
            .await?;
        } else if inactive {
            // Canceled/rejected/expired without our asking — bank the fill and
            // recreate the remainder.
            executed_in_stage += filled_in_active;
            push_fill(&mut fills, order_id, &active, &snap);

            let r = compute_remaining_qty(initial_qty, executed_in_stage);
            if r <= EPSILON {
                break;
            }

            up_streak = 0;
            down_streak = 0;
            cycle += 1;
            info!(
                order_id = %order_id,
                stage = %stage_name(plan.stage),
                status = %snap.status,
                "live: order inactive, recreating remainder"
            );
            active = create_stage_order(
                mb, account_id, symbol, order_id, plan, r, tick, cap, cfg, cycle,
            )
            .await?;
        }

        tokio::time::sleep(poll).await;
    }

    Ok(fills)
}

/// Place one order for the current stage, after enforcing the price cap.
#[allow(clippy::too_many_arguments)]
async fn create_stage_order(
    mb: &MercadoBitcoinClient,
    account_id: &str,
    symbol: &str,
    order_id: OrderId,
    plan: &StagePlan,
    qty: f64,
    tick: f64,
    cap: f64,
    cfg: &LiveConfig,
    cycle: u64,
) -> Result<ActiveOrder, EngineError> {
    let min_top_qty = qty * cfg.min_top_qty_ratio;
    let best_bid = best_price(mb, symbol, Side::Bid, min_top_qty, cfg).await?;
    let best_ask = best_price(mb, symbol, Side::Ask, min_top_qty, cfg).await?;

    let price = stage_target_price(plan.stage, best_bid, best_ask, tick)?;
    check_price_cap(price, cap)?;

    let external_id = format!("ord-{}-s{}-c{}", order_id, plan.idx, cycle);
    let qty_str = format!("{qty:.8}");

    let resp = mb
        .place_limit_buy_order(
            account_id,
            symbol,
            &qty_str,
            price,
            Some(false),
            Some(&external_id),
            Some(plan.order_type.clone()),
        )
        .await
        .map_err(|e| EngineError::Execution(format!("place order failed: {e}")))?;

    info!(
        order_id = %order_id,
        stage = %stage_name(plan.stage),
        cycle,
        mb_order_id = %resp.order_id,
        price,
        qty,
        external_id = %external_id,
        "live: order placed"
    );

    Ok(ActiveOrder {
        order_id: resp.order_id,
        limit_price: price,
        submitted_qty: qty,
    })
}

/// Cancel an order, treating MB's `400 INVALID_STATUS` (already terminal) as a
/// benign no-op rather than an error.
async fn cancel_active(
    mb: &MercadoBitcoinClient,
    account_id: &str,
    symbol: &str,
    mb_order_id: &str,
) -> Result<CancelOutcome, EngineError> {
    match mb.cancel_order(account_id, symbol, mb_order_id).await {
        Ok(_) => Ok(CancelOutcome::Canceled),
        Err(MercadoBitcoinClientError::BadRequest(body)) if body.contains("INVALID_STATUS") => {
            Ok(CancelOutcome::AlreadyInactive)
        }
        Err(e) => Err(EngineError::Execution(format!("cancel order failed: {e}"))),
    }
}

async fn get_snapshot(
    mb: &MercadoBitcoinClient,
    account_id: &str,
    symbol: &str,
    mb_order_id: &str,
) -> Result<OrderSnapshot, EngineError> {
    let value = mb
        .get_order(account_id, symbol, mb_order_id)
        .await
        .map_err(|e| EngineError::Execution(format!("get order failed: {e}")))?;
    Ok(parse_order_snapshot(&value))
}

/// Append a `Fill` for `active` if it executed any quantity.
fn push_fill(fills: &mut Vec<Fill>, order_id: OrderId, active: &ActiveOrder, snap: &OrderSnapshot) {
    let filled = snap.filled_qty.min(active.submitted_qty);
    if filled <= EPSILON {
        return;
    }
    // Prefer the reported average execution price; fall back to the (cap-bounded)
    // limit we placed at. Either way the recorded price never exceeds the cap.
    let price = snap
        .avg_price
        .filter(|p| *p > 0.0)
        .unwrap_or(active.limit_price);
    fills.push(Fill {
        order_id,
        mb_order_id: active.order_id.clone(),
        price: money_from_f64(price),
        qty: money_from_f64(filled),
        fee: money_from_f64(snap.fee.max(0.0)),
        created_at: chrono::Utc::now(),
    });
}

#[derive(Clone, Copy)]
enum Side {
    Bid,
    Ask,
}

/// Best (effective) price on one side of the book: the first level holding at
/// least `min_acceptable_qty`, else the top level.
async fn best_price(
    mb: &MercadoBitcoinClient,
    symbol: &str,
    side: Side,
    min_acceptable_qty: f64,
    _cfg: &LiveConfig,
) -> Result<f64, EngineError> {
    let book = mb
        .get_orderbook(symbol)
        .await
        .map_err(|e| EngineError::Execution(format!("get orderbook failed: {e}")))?;
    select_effective_price(&book, side, min_acceptable_qty)
}

fn select_effective_price(
    book: &OrderBook,
    side: Side,
    min_acceptable_qty: f64,
) -> Result<f64, EngineError> {
    let levels = match side {
        Side::Bid => &book.bids,
        Side::Ask => &book.asks,
    };
    let min_qty = min_acceptable_qty.max(0.0);
    let mut first_valid: Option<f64> = None;

    for level in levels {
        let (Ok(price), Ok(qty)) = (level.price.parse::<f64>(), level.amount.parse::<f64>()) else {
            continue;
        };
        if price <= 0.0 {
            continue;
        }
        if first_valid.is_none() {
            first_valid = Some(price);
        }
        if qty + EPSILON >= min_qty {
            return Ok(price);
        }
    }

    first_valid.ok_or_else(|| EngineError::Execution("orderbook has no valid levels".into()))
}

/// Target limit price for a stage given the current book.
fn stage_target_price(
    stage: Stage,
    best_bid: f64,
    best_ask: f64,
    tick: f64,
) -> Result<f64, EngineError> {
    match stage {
        Stage::MakerPassive => mb_client::compute_safe_maker_price(best_bid, best_ask, tick)
            .map_err(|e| EngineError::Execution(format!("maker price: {e}"))),
        Stage::MakerAggressive => Ok(best_ask - tick),
        Stage::TakerImmediate => Ok(best_ask),
    }
}

/// Reject any placement whose limit would exceed the cap (we never overpay).
fn check_price_cap(price: f64, cap: f64) -> Result<(), EngineError> {
    if price > cap + EPSILON {
        Err(EngineError::PriceOutOfTolerance)
    } else {
        Ok(())
    }
}

/// Quote all-in price (f64), optionally widened by a slippage tolerance.
fn price_cap(unit_price: &Money, max_slippage_bps: f64) -> Result<f64, EngineError> {
    let base = money_to_f64(unit_price)?;
    Ok(base * (1.0 + max_slippage_bps.max(0.0) / 10_000.0))
}

// ---------------------------------------------------------------------------
// Pure helpers (ported verbatim from challenge-5)
// ---------------------------------------------------------------------------

fn detect_outbid(best_bid: f64, my_limit_price: f64) -> bool {
    best_bid > my_limit_price + EPSILON
}

fn detect_downshift(best_bid: f64, my_limit_price: f64, tick: f64) -> bool {
    (my_limit_price - best_bid) + EPSILON >= tick
}

fn next_streak(condition: bool, current: u64) -> u64 {
    if condition {
        current.saturating_add(1)
    } else {
        0
    }
}

fn has_confirmed_signal(streak: u64, required: u64) -> bool {
    streak >= required
}

fn is_cooldown_ready(last: Option<Instant>, cooldown: Duration, now: Instant) -> bool {
    match last {
        Some(t) => now.duration_since(t) >= cooldown,
        None => true,
    }
}

fn compute_remaining_qty(total: f64, filled: f64) -> f64 {
    (total - filled).max(0.0)
}

fn should_terminate(status: &str, remaining: f64) -> bool {
    remaining <= EPSILON || status.eq_ignore_ascii_case("filled")
}

fn is_inactive_status(status: &str) -> bool {
    status.eq_ignore_ascii_case("canceled")
        || status.eq_ignore_ascii_case("cancelled")
        || status.eq_ignore_ascii_case("rejected")
        || status.eq_ignore_ascii_case("expired")
}

fn stage_name(stage: Stage) -> &'static str {
    match stage {
        Stage::MakerPassive => "MakerPassive",
        Stage::MakerAggressive => "MakerAggressive",
        Stage::TakerImmediate => "TakerImmediate",
    }
}

// ---------------------------------------------------------------------------
// f64 <-> Money / JSON extraction
// ---------------------------------------------------------------------------

/// Convert a `Money` to `f64` for book/price arithmetic at the MB API boundary.
fn money_to_f64(m: &Money) -> Result<f64, EngineError> {
    m.value()
        .to_string()
        .parse::<f64>()
        .map_err(|e| EngineError::Execution(format!("invalid amount {m}: {e}")))
}

/// Convert an MB `f64` back to `Money` via its shortest round-tripping decimal
/// string. Rust's float `Display` never uses scientific notation and emits the
/// fewest digits that parse back to the same `f64`, so a clean MB string like
/// `"0.00500000"` recovers as `0.005` rather than acquiring 18-digit binary
/// noise (which a fixed `{:.18}` format would introduce).
fn money_from_f64(v: f64) -> Money {
    let v = if v.is_finite() { v } else { 0.0 };
    Money::parse(&format!("{v}")).unwrap_or_else(|_| Money::zero())
}

/// Extract status / filled / avg price / fee from a raw MB order response,
/// tolerating the field-name variants seen across MB payloads.
fn parse_order_snapshot(root: &Value) -> OrderSnapshot {
    let status =
        extract_string(root, &["status", "state"]).unwrap_or_else(|| "unknown".to_string());
    let filled_qty = extract_f64(
        root,
        &[
            "filledQty",
            "filled_qty",
            "executedQty",
            "executed_quantity",
            "filled",
            "executed",
        ],
    )
    .unwrap_or(0.0);
    let avg_price = extract_f64(
        root,
        &[
            "avgPrice",
            "avg_price",
            "averagePrice",
            "average_price",
            "fillPrice",
            "limitPrice",
            "limit_price",
            "price",
        ],
    );
    let fee = extract_f64(root, &["fee", "fees", "paidFee", "paid_fee"]).unwrap_or(0.0);

    OrderSnapshot {
        status,
        filled_qty,
        avg_price,
        fee,
    }
}

fn json_scopes(root: &Value) -> Vec<&Value> {
    let mut scopes = vec![root];
    for key in ["data", "order", "result"] {
        if let Some(v) = root.get(key) {
            scopes.push(v);
        }
    }
    scopes
}

fn extract_string(root: &Value, keys: &[&str]) -> Option<String> {
    for scope in json_scopes(root) {
        for key in keys {
            if let Some(text) = scope.get(*key).and_then(Value::as_str) {
                let trimmed = text.trim();
                if !trimmed.is_empty() {
                    return Some(trimmed.to_string());
                }
            }
        }
    }
    None
}

fn extract_f64(root: &Value, keys: &[&str]) -> Option<f64> {
    for scope in json_scopes(root) {
        for key in keys {
            match scope.get(*key) {
                Some(Value::Number(n)) => {
                    if let Some(v) = n.as_f64() {
                        return Some(v);
                    }
                }
                Some(Value::String(s)) => {
                    if let Ok(v) = s.trim().parse::<f64>() {
                        return Some(v);
                    }
                }
                _ => {}
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn outbid_requires_strictly_higher_bid() {
        assert!(detect_outbid(5.0001, 5.0));
        assert!(!detect_outbid(5.0, 5.0));
        assert!(!detect_outbid(4.9, 5.0));
    }

    #[test]
    fn downshift_when_bid_drops_at_least_a_tick_below_limit() {
        // limit 5.0010, bid 5.0000, tick 0.0010 -> gap == tick -> downshift.
        assert!(detect_downshift(5.0000, 5.0010, 0.0010));
        // gap smaller than a tick -> no downshift.
        assert!(!detect_downshift(5.0005, 5.0010, 0.0010));
    }

    #[test]
    fn streaks_and_confirmation() {
        let s = next_streak(true, 0);
        assert_eq!(s, 1);
        let s = next_streak(true, s);
        assert_eq!(s, 2);
        assert!(has_confirmed_signal(2, 2));
        assert!(!has_confirmed_signal(1, 2));
        assert_eq!(next_streak(false, 5), 0);
    }

    #[test]
    fn cooldown_gates_on_elapsed() {
        let now = Instant::now();
        assert!(is_cooldown_ready(None, Duration::from_secs(3), now));
        let last = now - Duration::from_secs(1);
        assert!(!is_cooldown_ready(Some(last), Duration::from_secs(3), now));
        let last = now - Duration::from_secs(5);
        assert!(is_cooldown_ready(Some(last), Duration::from_secs(3), now));
    }

    #[test]
    fn remaining_never_negative_and_termination() {
        assert_eq!(compute_remaining_qty(1.0, 1.5), 0.0);
        assert_eq!(compute_remaining_qty(1.0, 0.25), 0.75);
        assert!(should_terminate("FILLED", 0.5));
        assert!(should_terminate("working", 0.0));
        assert!(!should_terminate("working", 0.5));
    }

    #[test]
    fn inactive_status_variants() {
        for s in ["canceled", "Cancelled", "REJECTED", "expired"] {
            assert!(is_inactive_status(s), "{s} should be inactive");
        }
        assert!(!is_inactive_status("working"));
        assert!(!is_inactive_status("filled"));
    }

    #[test]
    fn stage_prices_follow_the_ladder() {
        // Passive: best_bid + tick (inside the spread).
        let p = stage_target_price(Stage::MakerPassive, 5.0, 5.10, 0.01).unwrap();
        assert!((p - 5.01).abs() < 1e-9);
        // Aggressive: best_ask - tick.
        let p = stage_target_price(Stage::MakerAggressive, 5.0, 5.10, 0.01).unwrap();
        assert!((p - 5.09).abs() < 1e-9);
        // Taker: best_ask (crosses the spread).
        let p = stage_target_price(Stage::TakerImmediate, 5.0, 5.10, 0.01).unwrap();
        assert!((p - 5.10).abs() < 1e-9);
    }

    #[test]
    fn price_cap_rejects_above_quote_but_allows_at_or_below() {
        assert!(check_price_cap(100.0, 100.0).is_ok());
        assert!(check_price_cap(99.99, 100.0).is_ok());
        assert!(matches!(
            check_price_cap(100.01, 100.0),
            Err(EngineError::PriceOutOfTolerance)
        ));
    }

    #[test]
    fn slippage_bps_widens_the_cap() {
        let cap = price_cap(&Money::parse("100").unwrap(), 50.0).unwrap(); // 50 bps = 0.5%
        assert!((cap - 100.5).abs() < 1e-9);
        // The widened cap now admits a price the bare quote would reject.
        assert!(check_price_cap(100.4, cap).is_ok());
    }

    #[test]
    fn effective_price_skips_dust_top_of_book() {
        let book = OrderBook {
            symbol: "X-BRL".into(),
            bids: vec![],
            asks: vec![
                mb_client::OrderBookLevel {
                    price: "5.10".into(),
                    amount: "0.001".into(),
                },
                mb_client::OrderBookLevel {
                    price: "5.12".into(),
                    amount: "10.0".into(),
                },
            ],
        };
        // Need 1.0 units: the 0.001 dust level is skipped, 5.12 wins.
        let p = select_effective_price(&book, Side::Ask, 1.0).unwrap();
        assert!((p - 5.12).abs() < 1e-9);
        // Need only 0.0001 units: the top level already qualifies.
        let p = select_effective_price(&book, Side::Ask, 0.0001).unwrap();
        assert!((p - 5.10).abs() < 1e-9);
    }

    #[test]
    fn parse_snapshot_camel_case() {
        let v = json!({
            "status": "working",
            "filledQty": "0.5",
            "avgPrice": 201234.5,
            "fee": "1.23"
        });
        let s = parse_order_snapshot(&v);
        assert_eq!(s.status, "working");
        assert!((s.filled_qty - 0.5).abs() < 1e-12);
        assert!((s.avg_price.unwrap() - 201234.5).abs() < 1e-9);
        assert!((s.fee - 1.23).abs() < 1e-9);
    }

    #[test]
    fn parse_snapshot_nested_and_snake_case() {
        let v = json!({
            "data": {
                "state": "filled",
                "executed_quantity": 1.25,
                "average_price": "5.07"
            }
        });
        let s = parse_order_snapshot(&v);
        assert_eq!(s.status, "filled");
        assert!((s.filled_qty - 1.25).abs() < 1e-12);
        assert!((s.avg_price.unwrap() - 5.07).abs() < 1e-9);
        assert_eq!(s.fee, 0.0);
    }

    #[test]
    fn parse_snapshot_defaults_when_missing() {
        let s = parse_order_snapshot(&json!({}));
        assert_eq!(s.status, "unknown");
        assert_eq!(s.filled_qty, 0.0);
        assert!(s.avg_price.is_none());
        assert_eq!(s.fee, 0.0);
    }

    #[test]
    fn money_from_clean_mb_string_roundtrips_without_noise() {
        // Quantities/prices arrive from MB as clean decimal strings; parsing to
        // f64 then back to Money must not introduce 18-digit binary noise.
        let qty: f64 = "0.00500000".parse().unwrap();
        let m = money_from_f64(qty);
        assert_eq!(m.to_string(), "0.005");
        assert_eq!(money_to_f64(&m).unwrap(), 0.005);

        let price: f64 = "201234.5".parse().unwrap();
        assert_eq!(money_from_f64(price).to_string(), "201234.5");

        // Non-finite inputs degrade to zero rather than panicking on parse.
        assert!(money_from_f64(f64::NAN).is_zero());
    }
}
