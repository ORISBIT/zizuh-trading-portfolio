//! Pure classification of an orphaned order's *real* state on Mercado Bitcoin.
//!
//! Phase 1 is alert-only: this module decides a label and a recommended (not
//! taken) action. It performs no I/O and no mutation.

use serde::Serialize;

/// A single MB order matched back to an orphaned internal order, reduced to the
/// fields the classifier needs. Built from MB order-read payloads (the
/// per-symbol list and `get_order`), which echo our `externalId`.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct MbOrderView {
    pub id: String,
    pub external_id: String,
    pub status: String,
    pub filled_qty: f64,
    pub avg_price: Option<f64>,
    /// Fee MB charged on this order, as MB reports it. Carried for audit parity
    /// with executor-recorded fills (`fills.fee`); the classifier ignores it.
    pub fee: f64,
}

/// What MB actually did with an order our DB still thinks is in flight. Drives
/// the (later-phase) recovery action; in Phase 1 it only labels the alert.
///
/// The shared `Orphan` prefix is deliberate — every variant is a kind of
/// orphan, and the emitted labels (`ORPHAN_FILLED`, …) mirror it — so the
/// name-prefix lint is silenced here rather than flattening the names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[allow(clippy::enum_variant_names)]
pub enum Classification {
    /// MB filled the full quantity; our DB never recorded it. Recover-forward.
    OrphanFilled,
    /// MB has resting/open orders only, nothing filled yet.
    OrphanOpen,
    /// MB acquired *some* inventory but short of the full qty. Always escalate —
    /// never auto-settle a partial.
    OrphanPartial,
    /// MB has no matching order (or only terminal, zero-fill orders): nothing
    /// acquired, nothing resting.
    OrphanNone,
    /// MB state can't be classified safely (unknown/conflicting status).
    /// Always escalate.
    OrphanAmbiguous,
}

/// Quantities come from MB as `f64`; treat sub-nano differences as equal so
/// float noise never flips a full fill to a partial. Recovery reuses it to
/// decide which views carry real inventory worth recording.
pub const QTY_EPSILON: f64 = 1e-9;

impl Classification {
    /// Stable label used in the structured alert log + metrics counter.
    pub fn label(self) -> &'static str {
        match self {
            Classification::OrphanFilled => "ORPHAN_FILLED",
            Classification::OrphanOpen => "ORPHAN_OPEN",
            Classification::OrphanPartial => "ORPHAN_PARTIAL",
            Classification::OrphanNone => "ORPHAN_NONE",
            Classification::OrphanAmbiguous => "ORPHAN_AMBIGUOUS",
        }
    }

    /// Human-facing next step. In Phase 1 this is advisory only — nothing is
    /// executed.
    pub fn recommended_action(self) -> &'static str {
        match self {
            Classification::OrphanFilled => {
                "recover-forward: record fills + settle (deferred to recovery phase)"
            }
            Classification::OrphanOpen => {
                "cancel resting MB order(s) + release hold (deferred to recovery phase)"
            }
            Classification::OrphanPartial => "manual review: partial fill — do NOT auto-settle",
            Classification::OrphanNone => {
                "release hold + mark order failed (deferred to recovery phase)"
            }
            Classification::OrphanAmbiguous => "manual review: ambiguous/unparseable MB state",
        }
    }

    /// Whether this classification demands a human look (logged at error level).
    pub fn escalate(self) -> bool {
        matches!(
            self,
            Classification::OrphanPartial | Classification::OrphanAmbiguous
        )
    }
}

/// Whether this MB order is still resting on the book (an open status) and is
/// therefore a cancel target for the recovery path. Terminal orders are never
/// cancelled. Recovery iterates `views.iter().filter(is_resting)`.
pub fn is_resting(view: &MbOrderView) -> bool {
    is_open_status(&view.status)
}

fn norm(status: &str) -> String {
    status.trim().to_ascii_lowercase()
}

/// MB's documented open states (plus lenient synonyms).
fn is_open_status(status: &str) -> bool {
    matches!(
        norm(status).as_str(),
        "created" | "working" | "open" | "pending" | "active"
    )
}

/// MB's documented terminal states (plus lenient synonyms).
fn is_terminal_status(status: &str) -> bool {
    matches!(
        norm(status).as_str(),
        "filled" | "cancelled" | "canceled" | "rejected" | "expired" | "closed"
    )
}

fn is_known_status(status: &str) -> bool {
    is_open_status(status) || is_terminal_status(status)
}

/// Total quantity MB reports as filled across all matched orders (negatives,
/// should they ever appear, are clamped to zero).
pub fn aggregate_filled(views: &[MbOrderView]) -> f64 {
    views.iter().map(|v| v.filled_qty.max(0.0)).sum()
}

/// Classify the orphan from its ordered quantity and the matched MB orders.
///
/// Conservative by construction: any status we don't recognize forces
/// `OrphanAmbiguous` (escalate) rather than a guess, and any non-zero-but-short
/// fill forces `OrphanPartial` (escalate) rather than `OrphanFilled`.
pub fn classify(ordered_qty: f64, views: &[MbOrderView]) -> Classification {
    // An unrecognized status anywhere → we cannot reason safely. Escalate.
    if views.iter().any(|v| !is_known_status(&v.status)) {
        return Classification::OrphanAmbiguous;
    }

    if views.is_empty() {
        return Classification::OrphanNone;
    }

    let filled = aggregate_filled(views);

    if ordered_qty > 0.0 && filled >= ordered_qty - QTY_EPSILON {
        return Classification::OrphanFilled;
    }

    if filled > QTY_EPSILON {
        // Some inventory acquired but short of the full qty → human review.
        return Classification::OrphanPartial;
    }

    // Nothing filled. Is anything still resting on the book?
    if views.iter().any(|v| is_open_status(&v.status)) {
        return Classification::OrphanOpen;
    }

    // All matched orders are terminal with zero fill: nothing acquired, nothing
    // resting — equivalent to "MB has nothing" for recovery purposes.
    Classification::OrphanNone
}

#[cfg(test)]
mod tests {
    use super::*;

    fn view(status: &str, filled: f64) -> MbOrderView {
        MbOrderView {
            id: "MB-1".to_string(),
            external_id: "ord-x-s0-c0".to_string(),
            status: status.to_string(),
            filled_qty: filled,
            avg_price: Some(100.0),
            fee: 0.0,
        }
    }

    #[test]
    fn no_matched_orders_is_none() {
        assert_eq!(classify(0.005, &[]), Classification::OrphanNone);
    }

    #[test]
    fn full_fill_is_filled() {
        assert_eq!(
            classify(0.005, &[view("filled", 0.005)]),
            Classification::OrphanFilled
        );
    }

    #[test]
    fn full_fill_split_across_orders_is_filled() {
        let views = [view("filled", 0.003), view("filled", 0.002)];
        assert_eq!(classify(0.005, &views), Classification::OrphanFilled);
    }

    #[test]
    fn float_noise_below_epsilon_still_counts_as_full() {
        // Ordered 0.005, filled 0.005 minus a sub-epsilon sliver.
        assert_eq!(
            classify(0.005, &[view("filled", 0.005 - 1e-12)]),
            Classification::OrphanFilled
        );
    }

    #[test]
    fn partial_fill_escalates() {
        let c = classify(0.005, &[view("working", 0.002)]);
        assert_eq!(c, Classification::OrphanPartial);
        assert!(c.escalate());
    }

    #[test]
    fn cancelled_with_inventory_is_partial() {
        // A cancelled order that nonetheless filled some qty = real inventory.
        assert_eq!(
            classify(0.005, &[view("cancelled", 0.002)]),
            Classification::OrphanPartial
        );
    }

    #[test]
    fn open_with_no_fill_is_open() {
        assert_eq!(
            classify(0.005, &[view("working", 0.0)]),
            Classification::OrphanOpen
        );
    }

    #[test]
    fn terminal_zero_fill_is_none() {
        assert_eq!(
            classify(0.005, &[view("cancelled", 0.0)]),
            Classification::OrphanNone
        );
    }

    #[test]
    fn unknown_status_is_ambiguous_and_escalates() {
        let c = classify(0.005, &[view("teleported", 0.0)]);
        assert_eq!(c, Classification::OrphanAmbiguous);
        assert!(c.escalate());
    }

    #[test]
    fn unknown_status_wins_even_with_a_full_fill() {
        // Conservatism: one unparseable order taints the whole classification.
        let views = [view("filled", 0.005), view("???", 0.0)];
        assert_eq!(classify(0.005, &views), Classification::OrphanAmbiguous);
    }

    #[test]
    fn labels_are_stable() {
        assert_eq!(Classification::OrphanFilled.label(), "ORPHAN_FILLED");
        assert_eq!(Classification::OrphanOpen.label(), "ORPHAN_OPEN");
        assert_eq!(Classification::OrphanPartial.label(), "ORPHAN_PARTIAL");
        assert_eq!(Classification::OrphanNone.label(), "ORPHAN_NONE");
        assert_eq!(Classification::OrphanAmbiguous.label(), "ORPHAN_AMBIGUOUS");
    }

    #[test]
    fn only_partial_and_ambiguous_escalate() {
        assert!(!Classification::OrphanFilled.escalate());
        assert!(!Classification::OrphanOpen.escalate());
        assert!(!Classification::OrphanNone.escalate());
        assert!(Classification::OrphanPartial.escalate());
        assert!(Classification::OrphanAmbiguous.escalate());
    }
}
