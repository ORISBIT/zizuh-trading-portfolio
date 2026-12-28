//! The two compliance gates and the pure decision they compute.
//!
//! This module is the heart of DOLA-18: given the enforcement mode and the
//! screening verdicts, it decides (a) what `ComplianceStatus` to persist and
//! (b) whether the caller must halt the flow. It is *pure* — no I/O, no clock,
//! no provider calls — so the shadow-vs-enforce contract is exhaustively unit
//! testable here, exactly as the acceptance criteria require.
//!
//! Where the gates sit in the on-ramp lifecycle (DOLA-12 seam):
//!
//! ```text
//!   quote ─▶ [Gate 1: pre-pay-in] ─▶ issue Pix charge ─▶ pay-in confirmed
//!                                                            │
//!                       buy on venue ◀───────────────────────┘
//!                            │
//!                            ▼
//!                  [Gate 2: pre-delivery] ─▶ on-chain delivery
//! ```
//!
//! Gate 1 (wired by DOLA-13) needs the *subject* cleared — identity verified
//! and sanctions/PEP clear — before we ask a customer for money. Gate 2 (wired
//! by DOLA-14) needs the *destination wallet* clear before we send crypto.

use serde::{Deserialize, Serialize};

use crate::enforcement::KycEnforcement;
use crate::screening::{IdentityCheck, SanctionsCheck, SubjectScreening, WalletScreen};
use crate::status::ComplianceStatus;

/// Which checkpoint in the flow is being evaluated.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Gate {
    /// Before issuing the Pix charge: subject identity + sanctions/PEP.
    PayIn,
    /// Before on-chain delivery: destination-wallet risk.
    Delivery,
}

/// A PII-safe reason code explaining why a gate did not clear. These are the
/// only "why" detail that crosses into logs, the order record, and the
/// `compliance_cases` review surface — never the underlying name/document/hit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GateReason {
    /// A required check has not returned yet.
    ScreeningPending,
    /// Identity verification hard-failed.
    IdentityFailed,
    /// Sanctions/PEP screen returned a possible match needing adjudication.
    SanctionsPotentialMatch,
    /// Sanctions screen returned a confirmed listing.
    SanctionsConfirmed,
    /// Destination wallet flagged for elevated risk (needs review).
    WalletFlagged,
    /// Destination wallet has direct sanctioned/illicit exposure.
    WalletBlocked,
}

/// The screening verdicts for a gate. One variant per gate so a caller can't
/// accidentally feed wallet data into the pay-in gate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GateInputs {
    PayIn { subject: SubjectScreening },
    Delivery { wallet: WalletScreen },
}

impl GateInputs {
    pub fn gate(&self) -> Gate {
        match self {
            GateInputs::PayIn { .. } => Gate::PayIn,
            GateInputs::Delivery { .. } => Gate::Delivery,
        }
    }
}

/// Internal severity ladder. The gate status is the most severe signal present;
/// `Cleared` is the floor (no adverse signal at all).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Severity {
    Cleared = 0,
    Pending = 1,
    Hold = 2,
    Reject = 3,
}

impl Severity {
    fn status(self) -> ComplianceStatus {
        match self {
            Severity::Cleared => ComplianceStatus::Cleared,
            Severity::Pending => ComplianceStatus::Pending,
            Severity::Hold => ComplianceStatus::OnHold,
            Severity::Reject => ComplianceStatus::Rejected,
        }
    }
}

/// The outcome of evaluating one gate. `blocked` is the field a call site acts
/// on: when true, do not proceed past the gate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GateEvaluation {
    pub gate: Gate,
    pub mode: KycEnforcement,
    /// The compliance status this evaluation computed — persist it on the order
    /// (`orders.compliance_status`). Always `NotRequired` under `Off`.
    pub status: ComplianceStatus,
    /// Whether this decision should be written to the append-only audit tables.
    /// False only under `Off`.
    pub recorded: bool,
    /// Whether the caller MUST halt the flow at this gate. Only ever true under
    /// `Enforce`; `Shadow` records the would-be block but leaves this false.
    pub blocked: bool,
    /// PII-safe reason codes for a non-clear status. Empty when cleared/off.
    pub reasons: Vec<GateReason>,
}

impl GateEvaluation {
    /// Convenience inverse of [`Self::blocked`]: may the flow continue?
    pub fn may_proceed(&self) -> bool {
        !self.blocked
    }

    /// True when checks ran but the would-be decision was a block that `Shadow`
    /// suppressed. This is the signal the shadow-mode metric/alert keys on.
    pub fn shadow_would_block(&self) -> bool {
        self.mode == KycEnforcement::Shadow && !self.status.is_clear()
    }
}

/// Evaluate a gate. Pure: the same inputs always yield the same decision.
///
/// The flow-control contract, identical at both gates:
/// * `Off`     → `NotRequired`, not recorded, never blocked.
/// * `Shadow`  → real status recorded, **never** blocked.
/// * `Enforce` → real status recorded, blocked iff the status is not `Cleared`
///   (so a `Pending` screen also holds the flow — we never proceed on an
///   unfinished check).
pub fn evaluate(mode: KycEnforcement, inputs: &GateInputs) -> GateEvaluation {
    let gate = inputs.gate();

    if mode == KycEnforcement::Off {
        return GateEvaluation {
            gate,
            mode,
            status: ComplianceStatus::NotRequired,
            recorded: false,
            blocked: false,
            reasons: Vec::new(),
        };
    }

    let signals = match inputs {
        GateInputs::PayIn { subject } => payin_signals(subject),
        GateInputs::Delivery { wallet } => delivery_signals(wallet),
    };

    let severity = signals
        .iter()
        .map(|(sev, _)| *sev)
        .max()
        .unwrap_or(Severity::Cleared);
    let status = severity.status();
    let reasons = signals.into_iter().map(|(_, reason)| reason).collect();

    GateEvaluation {
        gate,
        mode,
        status,
        recorded: mode.records(),
        blocked: mode.can_block() && !status.is_clear(),
        reasons,
    }
}

/// Gate 1: identity verified AND sanctions/PEP clear.
fn payin_signals(subject: &SubjectScreening) -> Vec<(Severity, GateReason)> {
    let mut signals = Vec::new();
    match subject.identity {
        IdentityCheck::Verified => {}
        IdentityCheck::Pending => signals.push((Severity::Pending, GateReason::ScreeningPending)),
        IdentityCheck::Failed => signals.push((Severity::Reject, GateReason::IdentityFailed)),
    }
    match subject.sanctions {
        SanctionsCheck::Clear => {}
        SanctionsCheck::Pending => signals.push((Severity::Pending, GateReason::ScreeningPending)),
        SanctionsCheck::PotentialMatch => {
            signals.push((Severity::Hold, GateReason::SanctionsPotentialMatch))
        }
        SanctionsCheck::ConfirmedHit => {
            signals.push((Severity::Reject, GateReason::SanctionsConfirmed))
        }
    }
    signals
}

/// Gate 2: destination wallet clear.
fn delivery_signals(wallet: &WalletScreen) -> Vec<(Severity, GateReason)> {
    match wallet {
        WalletScreen::Clear => Vec::new(),
        WalletScreen::Pending => vec![(Severity::Pending, GateReason::ScreeningPending)],
        WalletScreen::Flagged { .. } => vec![(Severity::Hold, GateReason::WalletFlagged)],
        WalletScreen::Blocked => vec![(Severity::Reject, GateReason::WalletBlocked)],
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::screening::WalletRisk;

    fn subject(identity: IdentityCheck, sanctions: SanctionsCheck) -> SubjectScreening {
        SubjectScreening::new("applicant-ref-opaque", identity, sanctions)
    }

    fn payin(identity: IdentityCheck, sanctions: SanctionsCheck) -> GateInputs {
        GateInputs::PayIn {
            subject: subject(identity, sanctions),
        }
    }

    fn delivery(wallet: WalletScreen) -> GateInputs {
        GateInputs::Delivery { wallet }
    }

    // ---- Off: fully inert at both gates -------------------------------------

    #[test]
    fn off_is_inert_at_both_gates() {
        for inputs in [
            // even with the worst possible verdict, Off records and blocks nothing
            payin(IdentityCheck::Failed, SanctionsCheck::ConfirmedHit),
            delivery(WalletScreen::Blocked),
        ] {
            let ev = evaluate(KycEnforcement::Off, &inputs);
            assert_eq!(ev.status, ComplianceStatus::NotRequired);
            assert!(!ev.recorded);
            assert!(!ev.blocked);
            assert!(ev.reasons.is_empty());
            assert!(ev.may_proceed());
        }
    }

    // ---- Shadow: records the real decision, never blocks --------------------

    #[test]
    fn shadow_records_but_does_not_block_gate1() {
        // A subject that Enforce would reject outright.
        let ev = evaluate(
            KycEnforcement::Shadow,
            &payin(IdentityCheck::Failed, SanctionsCheck::ConfirmedHit),
        );
        assert_eq!(ev.status, ComplianceStatus::Rejected); // real decision recorded
        assert!(ev.recorded);
        assert!(!ev.blocked); // but the flow is NOT held
        assert!(ev.may_proceed());
        assert!(ev.shadow_would_block());
        assert!(ev.reasons.contains(&GateReason::IdentityFailed));
        assert!(ev.reasons.contains(&GateReason::SanctionsConfirmed));
    }

    #[test]
    fn shadow_records_but_does_not_block_gate2() {
        let ev = evaluate(KycEnforcement::Shadow, &delivery(WalletScreen::Blocked));
        assert_eq!(ev.status, ComplianceStatus::Rejected);
        assert!(ev.recorded);
        assert!(!ev.blocked);
        assert!(ev.shadow_would_block());
        assert!(ev.reasons.contains(&GateReason::WalletBlocked));
    }

    #[test]
    fn shadow_clear_subject_does_not_flag_would_block() {
        let ev = evaluate(
            KycEnforcement::Shadow,
            &payin(IdentityCheck::Verified, SanctionsCheck::Clear),
        );
        assert_eq!(ev.status, ComplianceStatus::Cleared);
        assert!(ev.recorded);
        assert!(!ev.blocked);
        assert!(!ev.shadow_would_block());
    }

    // ---- Enforce: blocks at both gates when not clear -----------------------

    #[test]
    fn enforce_blocks_gate1_on_reject() {
        let ev = evaluate(
            KycEnforcement::Enforce,
            &payin(IdentityCheck::Failed, SanctionsCheck::Clear),
        );
        assert_eq!(ev.status, ComplianceStatus::Rejected);
        assert!(ev.recorded);
        assert!(ev.blocked);
        assert!(!ev.may_proceed());
        assert!(ev.reasons.contains(&GateReason::IdentityFailed));
    }

    #[test]
    fn enforce_blocks_gate1_on_potential_match_hold() {
        let ev = evaluate(
            KycEnforcement::Enforce,
            &payin(IdentityCheck::Verified, SanctionsCheck::PotentialMatch),
        );
        assert_eq!(ev.status, ComplianceStatus::OnHold);
        assert!(ev.blocked);
        assert!(ev.reasons.contains(&GateReason::SanctionsPotentialMatch));
    }

    #[test]
    fn enforce_blocks_gate1_while_pending() {
        // We never proceed on an unfinished check.
        let ev = evaluate(
            KycEnforcement::Enforce,
            &payin(IdentityCheck::Pending, SanctionsCheck::Clear),
        );
        assert_eq!(ev.status, ComplianceStatus::Pending);
        assert!(ev.blocked);
        assert!(ev.reasons.contains(&GateReason::ScreeningPending));
    }

    #[test]
    fn enforce_clears_gate1_when_verified_and_clear() {
        let ev = evaluate(
            KycEnforcement::Enforce,
            &payin(IdentityCheck::Verified, SanctionsCheck::Clear),
        );
        assert_eq!(ev.status, ComplianceStatus::Cleared);
        assert!(ev.recorded);
        assert!(!ev.blocked);
        assert!(ev.may_proceed());
        assert!(ev.reasons.is_empty());
    }

    #[test]
    fn enforce_blocks_gate2_on_blocked_wallet() {
        let ev = evaluate(KycEnforcement::Enforce, &delivery(WalletScreen::Blocked));
        assert_eq!(ev.status, ComplianceStatus::Rejected);
        assert!(ev.blocked);
        assert!(ev.reasons.contains(&GateReason::WalletBlocked));
    }

    #[test]
    fn enforce_holds_gate2_on_flagged_wallet() {
        let ev = evaluate(
            KycEnforcement::Enforce,
            &delivery(WalletScreen::Flagged {
                risk: WalletRisk::High,
            }),
        );
        assert_eq!(ev.status, ComplianceStatus::OnHold);
        assert!(ev.blocked);
        assert!(ev.reasons.contains(&GateReason::WalletFlagged));
    }

    #[test]
    fn enforce_clears_gate2_on_clean_wallet() {
        let ev = evaluate(KycEnforcement::Enforce, &delivery(WalletScreen::Clear));
        assert_eq!(ev.status, ComplianceStatus::Cleared);
        assert!(!ev.blocked);
        assert!(ev.may_proceed());
    }

    // ---- Severity: the most severe signal wins ------------------------------

    #[test]
    fn most_severe_signal_determines_status() {
        // Pending identity + confirmed sanctions hit => Rejected (reject > pending),
        // and both reason codes are surfaced.
        let ev = evaluate(
            KycEnforcement::Enforce,
            &payin(IdentityCheck::Pending, SanctionsCheck::ConfirmedHit),
        );
        assert_eq!(ev.status, ComplianceStatus::Rejected);
        assert!(ev.reasons.contains(&GateReason::ScreeningPending));
        assert!(ev.reasons.contains(&GateReason::SanctionsConfirmed));
    }
}
