//! Three-way delivery reconciliation (DOLA-14, on-chain delivery leg).
//!
//! The on-ramp's integrity rests on a three-way match: every order has a
//! matching **Pix payment in**, a **buy on MB**, and a **stablecoin delivery
//! out** on-chain. The rest of this service reconciles the order↔MB-buy leg; this
//! module reconciles the order↔delivery leg by classifying each row of the
//! `deliveries` table (written by `services/deliverer`) against its persisted
//! status, age, and whether its order still exists.
//!
//! It is **alert-only and pure**: [`classify_delivery`] is a total function of
//! its inputs (no DB, no clock, no I/O), so every branch is unit-tested here, and
//! the sweep that calls it only ever emits structured alerts — never a write.
//!
//! ## Coverage and a known gap
//!
//! This leg covers the directions observable from the `deliveries` table today:
//! a delivery that is stuck, failed, or orphaned (no matching order). The
//! complementary direction — an order that *should* have been delivered but has
//! no `deliveries` row at all (a missing delivery) — needs delivery-state columns
//! on `orders`, which arrive with the `order.deliver.v1` **producer** (out of
//! DOLA-14 scope). Until then that gap is documented, not silently skipped.

/// A delivery's reconciliation verdict, derived purely from its status, age, and
/// whether its order exists. Total and side-effect-free.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeliveryMatch {
    /// `confirmed`: delivered on-chain to the required confirmation depth. Healthy.
    Delivered,
    /// `claimed`/`broadcast` still inside its grace/deadline window. Healthy and
    /// expected to progress; no alert.
    InFlight,
    /// `claimed` past the grace window: a delivery was reserved but never
    /// broadcast — a crash between claim and broadcast, or a fail-closed
    /// signer-unavailable hold that no longer has a live signer to recover it.
    StuckClaimed,
    /// `broadcast` past the confirmation deadline: a transfer was submitted but is
    /// not reaching the required depth — a dropped/underpriced tx, a reorg, or
    /// sustained chain congestion.
    StuckBroadcast,
    /// `failed`: the transfer reverted on-chain, or the request was unencodable.
    /// The customer was debited but not delivered — funds are owed.
    Failed,
    /// `blocked`: Gate 2 (the pre-delivery wallet screen) halted this delivery
    /// under `enforce` — the destination wallet was flagged or blocked, so the
    /// transfer was deliberately not broadcast. A `compliance_cases` row is open
    /// for review; this is a controlled hold, not chain/data drift.
    ComplianceBlocked,
    /// A delivery row whose `order_id` has no matching order. Data-integrity
    /// drift: we moved (or tried to move) funds for an order we have no record of.
    OrphanDelivery,
    /// A `status` string the reconciler does not recognise (schema drift / bug).
    Unknown,
}

impl DeliveryMatch {
    /// Stable, machine-greppable label for logs and metrics.
    pub fn label(self) -> &'static str {
        match self {
            DeliveryMatch::Delivered => "DELIVERED",
            DeliveryMatch::InFlight => "IN_FLIGHT",
            DeliveryMatch::StuckClaimed => "STUCK_CLAIMED",
            DeliveryMatch::StuckBroadcast => "STUCK_BROADCAST",
            DeliveryMatch::Failed => "FAILED",
            DeliveryMatch::ComplianceBlocked => "COMPLIANCE_BLOCKED",
            DeliveryMatch::OrphanDelivery => "ORPHAN_DELIVERY",
            DeliveryMatch::Unknown => "UNKNOWN",
        }
    }

    /// Whether this verdict needs a human. The two healthy states
    /// ([`Delivered`](Self::Delivered)/[`InFlight`](Self::InFlight)) do not; every
    /// other state means customer funds are at risk or the data has drifted.
    pub fn escalate(self) -> bool {
        !matches!(self, DeliveryMatch::Delivered | DeliveryMatch::InFlight)
    }

    /// What an operator should do about this verdict. Stated for every state so a
    /// healthy sweep is as self-explanatory as an escalating one.
    pub fn recommended_action(self) -> &'static str {
        match self {
            DeliveryMatch::Delivered => "none — delivered on-chain to required depth",
            DeliveryMatch::InFlight => "none — delivery in progress, within its deadline",
            DeliveryMatch::StuckClaimed => {
                "investigate the deliverer/signer: a delivery was claimed but never broadcast \
                 (crash between claim and broadcast, or a signer-unavailable hold)"
            }
            DeliveryMatch::StuckBroadcast => {
                "investigate on-chain: transfer broadcast but not confirming — check tx_hash, \
                 consider a fee bump or rebroadcast"
            }
            DeliveryMatch::Failed => {
                "refund the customer or re-attempt delivery: funds were debited but the on-chain \
                 transfer failed"
            }
            DeliveryMatch::ComplianceBlocked => {
                "compliance hold: Gate 2 blocked delivery to the destination wallet under enforce \
                 — resolve the open compliance_cases row, then release or refund"
            }
            DeliveryMatch::OrphanDelivery => {
                "data-integrity check: a delivery row has no matching order — reconcile the source \
                 of the delivery command"
            }
            DeliveryMatch::Unknown => {
                "manual review: a delivery is in a status the reconciler does not recognise"
            }
        }
    }
}

/// Classify one delivery row.
///
/// `order_exists` comes from a LEFT JOIN to `orders`; a missing order is drift
/// and takes precedence over the row's own status. Otherwise the verdict is the
/// status, with the two in-flight statuses aged against their windows:
/// `claimed` may sit for `claim_grace_secs` (claim→broadcast is near-instant, so
/// a long-lived claim means a stall), and `broadcast` may take up to
/// `broadcast_deadline_secs` to reach confirmation depth.
///
/// `age_secs` is `now() - updated_at`. The deliverer deliberately does **not**
/// bump `updated_at` while only recording a non-terminal error or advancing the
/// observed confirmation depth, so this clock reflects time since the row last
/// changed state — exactly the quantity these windows are measured against.
pub fn classify_delivery(
    status: &str,
    age_secs: i64,
    order_exists: bool,
    claim_grace_secs: i64,
    broadcast_deadline_secs: i64,
) -> DeliveryMatch {
    if !order_exists {
        return DeliveryMatch::OrphanDelivery;
    }
    match status {
        "confirmed" => DeliveryMatch::Delivered,
        "failed" => DeliveryMatch::Failed,
        // Gate 2 (DOLA-25) flips a claim to `blocked` when the destination-wallet
        // screen halts it under `enforce`. A deliberate hold, classified distinctly
        // from `failed` (no chain attempt) and from drift.
        "blocked" => DeliveryMatch::ComplianceBlocked,
        "claimed" => {
            if age_secs > claim_grace_secs {
                DeliveryMatch::StuckClaimed
            } else {
                DeliveryMatch::InFlight
            }
        }
        "broadcast" => {
            if age_secs > broadcast_deadline_secs {
                DeliveryMatch::StuckBroadcast
            } else {
                DeliveryMatch::InFlight
            }
        }
        _ => DeliveryMatch::Unknown,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const GRACE: i64 = 300;
    const DEADLINE: i64 = 1800;

    #[test]
    fn confirmed_is_delivered_and_healthy() {
        let m = classify_delivery("confirmed", 10_000, true, GRACE, DEADLINE);
        assert_eq!(m, DeliveryMatch::Delivered);
        assert!(!m.escalate());
        assert_eq!(m.label(), "DELIVERED");
    }

    #[test]
    fn claimed_within_grace_is_in_flight() {
        let m = classify_delivery("claimed", GRACE - 1, true, GRACE, DEADLINE);
        assert_eq!(m, DeliveryMatch::InFlight);
        assert!(!m.escalate());
    }

    #[test]
    fn claimed_past_grace_is_stuck_claimed() {
        let m = classify_delivery("claimed", GRACE + 1, true, GRACE, DEADLINE);
        assert_eq!(m, DeliveryMatch::StuckClaimed);
        assert!(m.escalate());
        assert_eq!(m.label(), "STUCK_CLAIMED");
    }

    #[test]
    fn broadcast_within_deadline_is_in_flight() {
        let m = classify_delivery("broadcast", DEADLINE - 1, true, GRACE, DEADLINE);
        assert_eq!(m, DeliveryMatch::InFlight);
        assert!(!m.escalate());
    }

    #[test]
    fn broadcast_past_deadline_is_stuck_broadcast() {
        let m = classify_delivery("broadcast", DEADLINE + 1, true, GRACE, DEADLINE);
        assert_eq!(m, DeliveryMatch::StuckBroadcast);
        assert!(m.escalate());
    }

    #[test]
    fn failed_status_is_failed_and_escalates() {
        let m = classify_delivery("failed", 0, true, GRACE, DEADLINE);
        assert_eq!(m, DeliveryMatch::Failed);
        assert!(m.escalate());
    }

    #[test]
    fn blocked_status_is_compliance_blocked_and_escalates() {
        // Gate 2 holds are age-independent: a blocked delivery escalates the moment
        // it is seen, regardless of how long the row has sat.
        let m = classify_delivery("blocked", 0, true, GRACE, DEADLINE);
        assert_eq!(m, DeliveryMatch::ComplianceBlocked);
        assert!(m.escalate());
        assert_eq!(m.label(), "COMPLIANCE_BLOCKED");
        // It is a compliance hold, not a chain failure — the action must point the
        // operator at the case, not at a refund/rebroadcast for a failed transfer.
        assert!(m.recommended_action().contains("compliance"));
    }

    #[test]
    fn missing_order_is_orphan_regardless_of_status() {
        // Even a "confirmed" delivery with no order is drift.
        for status in ["claimed", "broadcast", "confirmed", "failed", "weird"] {
            let m = classify_delivery(status, 0, false, GRACE, DEADLINE);
            assert_eq!(m, DeliveryMatch::OrphanDelivery, "status {status}");
            assert!(m.escalate());
        }
    }

    #[test]
    fn unrecognised_status_is_unknown() {
        let m = classify_delivery("teleported", 0, true, GRACE, DEADLINE);
        assert_eq!(m, DeliveryMatch::Unknown);
        assert!(m.escalate());
    }

    #[test]
    fn boundary_is_inclusive_grace() {
        // Exactly at the window is still in-flight (strict `>` for stuck).
        assert_eq!(
            classify_delivery("claimed", GRACE, true, GRACE, DEADLINE),
            DeliveryMatch::InFlight
        );
        assert_eq!(
            classify_delivery("broadcast", DEADLINE, true, GRACE, DEADLINE),
            DeliveryMatch::InFlight
        );
    }

    #[test]
    fn every_state_has_a_recommended_action() {
        for m in [
            DeliveryMatch::Delivered,
            DeliveryMatch::InFlight,
            DeliveryMatch::StuckClaimed,
            DeliveryMatch::StuckBroadcast,
            DeliveryMatch::Failed,
            DeliveryMatch::ComplianceBlocked,
            DeliveryMatch::OrphanDelivery,
            DeliveryMatch::Unknown,
        ] {
            assert!(!m.recommended_action().is_empty(), "{}", m.label());
            // Healthy states recommend doing nothing; escalating ones recommend action.
            assert_eq!(
                m.recommended_action().starts_with("none"),
                !m.escalate(),
                "{}",
                m.label()
            );
        }
    }
}
