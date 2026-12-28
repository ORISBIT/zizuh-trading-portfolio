//! Discovery: scan Mercado Bitcoin for the orders belonging to an orphaned
//! internal order, by matching MB's echoed `externalId` against the
//! deterministic prefix the live ladder assigns.
//!
//! All MB calls here are read-only. Nothing is placed, cancelled or mutated.

use std::collections::HashSet;

use chrono::{DateTime, Utc};
use domain::Money;
use mb_client::{MbSymbolOrdersQuery, MercadoBitcoinClient};
use serde_json::{Map, Value};
use uuid::Uuid;

use crate::classify::MbOrderView;
use crate::config::ReconcilerConfig;

/// An internal order our DB still believes is in flight, picked up by the
/// candidate scan. Carries what classification, alerting, and recovery need.
#[derive(Debug, Clone)]
pub struct Candidate {
    pub id: Uuid,
    /// Tenant that owns the order — carried into the `order.settle.v1` payload on
    /// the recover-forward path.
    pub tenant_id: Uuid,
    /// The active hold reserving this order's funds. Recovery releases it
    /// (cancel path) or hands it to the settler (recover-forward). The candidate
    /// query only selects orders that still have an active hold, so this is
    /// always present.
    pub hold_id: Uuid,
    pub symbol: String,
    pub status_pg: String,
    pub orphan_age_secs: i64,
    pub created_at: DateTime<Utc>,
    pub ordered_qty: f64,
    pub amount_brl: f64,
}

/// The result of a discovery scan: the matched MB orders plus whether the scan
/// reached the end of the order's time window.
///
/// `complete` is the load-bearing safety signal for recovery: a mutation
/// (cancel/release or recover-forward) may proceed **only** when `complete ==
/// true`. A truncated scan — page cap hit, or a cursor that stopped advancing on
/// a full page — could hide a real MB fill, making an `OrphanNone`/`OrphanOpen`
/// look safe to cancel+release when inventory was actually acquired. When
/// `complete == false`, the dispatcher downgrades to alert/escalate.
#[derive(Debug, Clone)]
pub struct DiscoveryOutcome {
    pub views: Vec<MbOrderView>,
    pub complete: bool,
}

/// The deterministic `externalId` prefix the live ladder assigns to every MB
/// order placed for one internal order.
///
/// The ladder (`crates/execution-engine/src/live.rs`) builds each id as
/// `ord-{order_id}-s{stage}-c{cycle}`. Because `orders.id` is a globally unique
/// UUID, `ord-{order_id}-` unambiguously identifies *all* MB orders belonging to
/// that internal order and nothing else.
pub fn external_id_prefix(order_id: Uuid) -> String {
    format!("ord-{order_id}-")
}

/// Convert an MB-reported `f64` into an exact [`Money`], matching the live
/// ladder's convention (`crates/execution-engine/src/live.rs`): format the float
/// to its shortest round-trip decimal string, then parse it as a decimal;
/// non-finite values collapse to zero. Keeping this identical to the ladder
/// guarantees a recovered fill would be stored byte-for-byte like a live one.
pub fn money_from_f64(value: f64) -> Money {
    if !value.is_finite() {
        return Money::zero();
    }
    Money::parse(&format!("{value}")).unwrap_or_else(|_| Money::zero())
}

/// Reduce one MB order JSON object to an [`MbOrderView`], reading both the
/// camelCase (`externalId`, per-symbol list / `get_order`) and snake_case
/// (`external_id`, account-wide list) spellings, plus the live ladder's
/// multi-variant fill/price field names. Best-effort: missing fields default
/// rather than failing, so a snapshot that omits `id`/`externalId` still parses.
pub fn parse_mb_order(value: &Value) -> Option<MbOrderView> {
    let obj = value.as_object()?;
    let id = extract_str(obj, &["id", "orderId", "order_id"]).unwrap_or_default();
    let external_id = extract_str(obj, &["externalId", "external_id"]).unwrap_or_default();
    let status = extract_str(obj, &["status", "state"]).unwrap_or_default();
    let filled_qty = extract_f64(
        obj,
        &[
            "filledQty",
            "filled_qty",
            "executedQty",
            "executed_qty",
            "filled",
        ],
    )
    .unwrap_or(0.0);
    let avg_price = extract_f64(
        obj,
        &["avgPrice", "avg_price", "averagePrice", "average_price"],
    );
    // Mirror the live ladder's fee field names (execution-engine/src/live.rs).
    let fee = extract_f64(obj, &["fee", "fees", "paidFee", "paid_fee"]).unwrap_or(0.0);

    Some(MbOrderView {
        id,
        external_id,
        status,
        filled_qty,
        avg_price,
        fee,
    })
}

/// Pull the array of order objects out of a list payload, tolerating the shapes
/// MB uses: `{ "items": [...] }`, `{ "data": [...] }`, a bare `[...]`, or a
/// single order object.
pub fn page_orders(payload: &Value) -> Vec<Value> {
    if let Some(items) = payload.get("items").and_then(Value::as_array) {
        return items.clone();
    }
    if let Some(items) = payload.get("data").and_then(Value::as_array) {
        return items.clone();
    }
    if let Some(arr) = payload.as_array() {
        return arr.clone();
    }
    if payload.is_object() {
        return vec![payload.clone()];
    }
    Vec::new()
}

/// Scan MB for every order whose `externalId` belongs to `candidate`, paging the
/// per-symbol list to exhaustion within the order's time window.
///
/// The per-symbol list endpoint returns the rich `OrderResponse` (echoed
/// `externalId` + `filledQty` + `avgPrice`), so the matched views are already
/// authoritative for Phase-1 classification — no extra `get_order` round-trip is
/// needed.
///
/// Pagination is termination-safe by construction: a short/empty page, a full
/// page that fails to advance the cursor (all-duplicate / no usable id), or the
/// `max_scan_pages` cap each stop the loop. Only a genuinely short or empty page
/// — a true end-of-window — yields a *complete* scan; a full page that cannot
/// advance the cursor (e.g. a wrong/ignored `id_from` that re-returns earlier
/// rows) is a *bounded truncation*: it stops the loop AND reports
/// `complete == false`, so recovery downgrades to alert-only rather than acting
/// on a window it could not fully read.
pub async fn discover_orphan_mb_orders(
    mb: &MercadoBitcoinClient,
    account_id: &str,
    candidate: &Candidate,
    cfg: &ReconcilerConfig,
) -> anyhow::Result<DiscoveryOutcome> {
    let prefix = external_id_prefix(candidate.id);
    let from = candidate.created_at.timestamp() - cfg.scan_margin_secs;
    let to = candidate.created_at.timestamp() + cfg.scan_window_secs;

    let mut matched: Vec<MbOrderView> = Vec::new();
    let mut seen_ids: HashSet<String> = HashSet::new();
    let mut id_from: Option<String> = None;
    let mut pages: u32 = 0;
    // Optimistic: only a genuinely short or empty page — a true end-of-window —
    // leaves this true. Every truncating exit below (the page cap, or a full page
    // that fails to advance the cursor) flips it to false.
    let mut complete = true;

    loop {
        if pages >= cfg.max_scan_pages {
            tracing::warn!(
                order_id = %candidate.id,
                symbol = %candidate.symbol,
                max_scan_pages = cfg.max_scan_pages,
                "reconciler scan hit page cap; discovery may be incomplete"
            );
            complete = false;
            break;
        }
        pages += 1;

        let query = MbSymbolOrdersQuery {
            from: Some(from.to_string()),
            to: Some(to.to_string()),
            id_from: id_from.clone(),
            size: Some(cfg.scan_page_size.to_string()),
            ..Default::default()
        };

        let payload = mb
            .list_orders_by_symbol(account_id, &candidate.symbol, &query)
            .await?;
        let items = page_orders(&payload);
        if items.is_empty() {
            break;
        }

        let mut new_in_page = 0usize;
        let mut cursor: Option<String> = None;
        for item in &items {
            let Some(view) = parse_mb_order(item) else {
                continue;
            };
            if !view.id.is_empty() {
                cursor = Some(view.id.clone());
                if !seen_ids.insert(view.id.clone()) {
                    // Already processed on an earlier page.
                    continue;
                }
            }
            new_in_page += 1;
            if view.external_id.starts_with(&prefix) {
                matched.push(view);
            }
        }

        // A genuinely short (or empty) page is the end of the window: a clean,
        // *complete* termination — we read everything the window holds.
        if items.len() < cfg.scan_page_size as usize {
            break;
        }
        // The page is FULL, so the window may hold more than we have read; we may
        // only stop early if the cursor strictly advanced enough to read it. A
        // full page that surfaced no new ids (`new_in_page == 0`, every row a
        // duplicate) or yielded no usable cursor means the cursor is NOT advancing
        // — e.g. MB ignored or mis-honoured `id_from` and re-returned earlier rows.
        // We cannot prove the window was fully read, so a real fill could lurk
        // unread past this page: refuse to claim completeness (truncated).
        match cursor {
            Some(c) if new_in_page > 0 => id_from = Some(c),
            _ => {
                complete = false;
                break;
            }
        }
    }

    Ok(DiscoveryOutcome {
        views: matched,
        complete,
    })
}

fn extract_str(obj: &Map<String, Value>, keys: &[&str]) -> Option<String> {
    for key in keys {
        if let Some(value) = obj.get(*key) {
            if let Some(text) = value.as_str() {
                let trimmed = text.trim();
                if !trimmed.is_empty() {
                    return Some(trimmed.to_string());
                }
            } else if value.is_number() {
                return Some(value.to_string());
            }
        }
    }
    None
}

fn extract_f64(obj: &Map<String, Value>, keys: &[&str]) -> Option<f64> {
    for key in keys {
        if let Some(value) = obj.get(*key) {
            if let Some(number) = value.as_f64() {
                return Some(number);
            }
            if let Some(text) = value.as_str()
                && let Ok(number) = text.trim().parse::<f64>()
            {
                return Some(number);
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
    fn prefix_matches_live_ladder_external_id_scheme() {
        let order_id = Uuid::new_v4();
        let prefix = external_id_prefix(order_id);

        // Mirrors the externalId scheme in crates/execution-engine/src/live.rs:
        // `ord-{order_id}-s{stage}-c{cycle}`. Every ladder id for this order must
        // start with our prefix.
        for (stage, cycle) in [(0usize, 0u64), (1, 2), (2, 5)] {
            let ladder_id = format!("ord-{order_id}-s{stage}-c{cycle}");
            assert!(
                ladder_id.starts_with(&prefix),
                "ladder id {ladder_id} must start with prefix {prefix}"
            );
        }

        // A different order's id must NOT match this prefix.
        let other = format!("ord-{}-s0-c0", Uuid::new_v4());
        assert!(!other.starts_with(&prefix));
    }

    #[test]
    fn parse_reads_camelcase_external_id() {
        let camel = json!({
            "id": "MB-1",
            "externalId": "ord-abc-s0-c0",
            "status": "filled",
            "filledQty": "0.00500000",
            "avgPrice": 100000
        });
        let view = parse_mb_order(&camel).expect("object parses");
        assert_eq!(view.id, "MB-1");
        assert_eq!(view.external_id, "ord-abc-s0-c0");
        assert_eq!(view.status, "filled");
        assert!((view.filled_qty - 0.005).abs() < 1e-12);
        assert_eq!(view.avg_price, Some(100000.0));
    }

    #[test]
    fn parse_reads_snakecase_external_id() {
        let snake = json!({
            "id": "MB-2",
            "external_id": "ord-def-s1-c0",
            "status": "working",
            "filled_qty": "0"
        });
        let view = parse_mb_order(&snake).expect("object parses");
        assert_eq!(view.external_id, "ord-def-s1-c0");
        assert_eq!(view.filled_qty, 0.0);
        assert_eq!(view.avg_price, None);
    }

    #[test]
    fn parse_tolerates_get_order_snapshot_without_id_echo() {
        // get_order payloads in the live tests omit id/externalId.
        let snapshot =
            json!({ "status": "filled", "filledQty": "0.005", "avgPrice": 100000, "fee": "0" });
        let view = parse_mb_order(&snapshot).expect("snapshot parses");
        assert_eq!(view.id, "");
        assert_eq!(view.external_id, "");
        assert_eq!(view.status, "filled");
    }

    #[test]
    fn page_orders_handles_every_shape() {
        let order = json!({ "id": "MB-1", "externalId": "ord-a-s0-c0", "status": "filled" });

        assert_eq!(page_orders(&json!({ "items": [order.clone()] })).len(), 1);
        assert_eq!(page_orders(&json!({ "data": [order.clone()] })).len(), 1);
        assert_eq!(page_orders(&json!([order.clone(), order.clone()])).len(), 2);
        assert_eq!(page_orders(&order).len(), 1);
        assert_eq!(page_orders(&Value::Null).len(), 0);
        assert_eq!(page_orders(&json!({ "items": [] })).len(), 0);
    }

    #[test]
    fn prefix_match_selects_only_our_orders() {
        let order_id = Uuid::new_v4();
        let prefix = external_id_prefix(order_id);
        let ours = json!({ "id": "MB-1", "externalId": format!("ord-{order_id}-s0-c0") });
        let theirs = json!({ "id": "MB-9", "externalId": format!("ord-{}-s0-c0", Uuid::new_v4()) });

        let ours_view = parse_mb_order(&ours).unwrap();
        let theirs_view = parse_mb_order(&theirs).unwrap();
        assert!(ours_view.external_id.starts_with(&prefix));
        assert!(!theirs_view.external_id.starts_with(&prefix));
    }

    #[test]
    fn money_from_f64_matches_format_then_parse_convention() {
        // Proven decimal formats (see crates/execution-engine/tests/live_ladder.rs).
        assert_eq!(money_from_f64(100000.0).to_string(), "100000");
        assert_eq!(money_from_f64(0.005).to_string(), "0.005");

        // Non-finite collapses to zero.
        assert_eq!(
            money_from_f64(f64::NAN).to_string(),
            Money::zero().to_string()
        );
        assert_eq!(
            money_from_f64(f64::INFINITY).to_string(),
            Money::zero().to_string()
        );
        assert_eq!(money_from_f64(0.0).to_string(), Money::zero().to_string());

        // Parity with the explicit format-then-parse path.
        let v = 123.456_f64;
        assert_eq!(
            money_from_f64(v).to_string(),
            Money::parse(&format!("{v}")).unwrap().to_string()
        );
    }
}
