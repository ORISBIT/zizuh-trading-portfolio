//! `ComplianceStatus` — the per-order compliance state.
//!
//! This is deliberately a *separate* axis from `OnRampStatus`/order execution
//! state (DOLA-12). An order can be `PayinConfirmed` while compliance is still
//! `Pending`; the gates read this column, they do not overload the lifecycle
//! enum. It is persisted in `orders.compliance_status` (migration 0005),
//! `DEFAULT 'not_required'` so existing/dev rows are unaffected.

use serde::{Deserialize, Serialize};

/// Where an order sits in the compliance pipeline, independent of execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ComplianceStatus {
    /// No compliance obligation has attached yet — the resting state under
    /// `KycEnforcement::Off`, and the column default.
    #[default]
    NotRequired,
    /// Checks are outstanding (provider verifying identity, screen in flight).
    /// A pending gate does not clear; under `Enforce` the flow waits.
    Pending,
    /// All checks for the relevant gate passed. The only state that lets an
    /// enforced gate proceed.
    Cleared,
    /// A check raised something that needs a human decision (sanctions/PEP
    /// potential match, flagged wallet). Routes to a `compliance_cases` review;
    /// the flow is held, not failed.
    OnHold,
    /// A check came back as a hard fail (identity failed, confirmed sanctions
    /// match, blocked wallet). Terminal for compliance purposes.
    Rejected,
}

impl ComplianceStatus {
    /// The DB/wire token (snake_case), matching the serde representation and the
    /// `orders.compliance_status` CHECK constraint in migration 0005.
    pub fn as_str(self) -> &'static str {
        match self {
            ComplianceStatus::NotRequired => "not_required",
            ComplianceStatus::Pending => "pending",
            ComplianceStatus::Cleared => "cleared",
            ComplianceStatus::OnHold => "on_hold",
            ComplianceStatus::Rejected => "rejected",
        }
    }

    /// Whether this state permits an *enforced* gate to let the flow proceed.
    /// Only `Cleared` does; everything else holds or fails.
    pub fn is_clear(self) -> bool {
        matches!(self, ComplianceStatus::Cleared)
    }

    /// Whether compliance has reached a terminal verdict for this order.
    /// `Rejected` is terminal; `Cleared` is terminal-positive. `Pending`/
    /// `OnHold` are still open; `NotRequired` is the inert resting state.
    pub fn is_terminal(self) -> bool {
        matches!(self, ComplianceStatus::Cleared | ComplianceStatus::Rejected)
    }
}

impl std::fmt::Display for ComplianceStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_is_not_required() {
        assert_eq!(ComplianceStatus::default(), ComplianceStatus::NotRequired);
    }

    #[test]
    fn only_cleared_is_clear() {
        for s in [
            ComplianceStatus::NotRequired,
            ComplianceStatus::Pending,
            ComplianceStatus::OnHold,
            ComplianceStatus::Rejected,
        ] {
            assert!(!s.is_clear(), "{s} must not be clear");
        }
        assert!(ComplianceStatus::Cleared.is_clear());
    }

    #[test]
    fn terminal_states_are_cleared_and_rejected() {
        assert!(ComplianceStatus::Cleared.is_terminal());
        assert!(ComplianceStatus::Rejected.is_terminal());
        assert!(!ComplianceStatus::Pending.is_terminal());
        assert!(!ComplianceStatus::OnHold.is_terminal());
        assert!(!ComplianceStatus::NotRequired.is_terminal());
    }

    #[test]
    fn tokens_match_serde_snake_case() {
        let json = serde_json::to_string(&ComplianceStatus::OnHold).unwrap();
        assert_eq!(json, "\"on_hold\"");
        assert_eq!(ComplianceStatus::OnHold.as_str(), "on_hold");
    }
}
