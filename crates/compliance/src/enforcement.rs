//! The `KYC_ENFORCEMENT` master switch.
//!
//! Compliance is a *seam* layered over the existing on-ramp flow. The switch
//! mirrors the reconciler's safety-floor pattern (`RECONCILER_DRY_RUN` +
//! per-capability gates): the default is the safest mode, and a more invasive
//! mode must be opted into explicitly. Flipping `enforce` in production is a
//! governance decision (DOLA-16 §8 — vendor + VASP posture sign-off), never a
//! code default.
//!
//! Semantics, gate-agnostic:
//!
//! | Mode      | runs checks | records decision | blocks the flow |
//! |-----------|:-----------:|:----------------:|:---------------:|
//! | `Off`     |     no      |        no        |       no        |
//! | `Shadow`  |     yes     |       yes        |       no        |
//! | `Enforce` |     yes     |       yes        |   when not clear |
//!
//! `Shadow` is the dry-run lane: it computes and records exactly what `Enforce`
//! *would* do, so we can measure false-positive rates and operator load against
//! real traffic without ever holding a customer's money.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

/// How hard the compliance layer leans on the order flow.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum KycEnforcement {
    /// Compliance disabled. Gates short-circuit to allow; nothing is recorded.
    /// This is the default so the dev/test order flow is untouched until a
    /// vendor is wired and signed off.
    #[default]
    Off,
    /// Checks run and decisions are recorded, but the flow is never blocked.
    /// Use this to observe what `Enforce` would do against live traffic.
    Shadow,
    /// Checks run, decisions are recorded, and a non-clear result blocks the
    /// flow at the gate. Production use is gated on DOLA-16 §8 sign-off.
    Enforce,
}

impl KycEnforcement {
    /// Whether this mode runs checks and persists their decision to the audit
    /// tables. False only for [`KycEnforcement::Off`].
    pub fn records(self) -> bool {
        !matches!(self, KycEnforcement::Off)
    }

    /// Whether a non-clear decision is allowed to halt the flow. True only for
    /// [`KycEnforcement::Enforce`].
    pub fn can_block(self) -> bool {
        matches!(self, KycEnforcement::Enforce)
    }

    /// Wire/string token, matching the env value and the serde representation.
    pub fn as_str(self) -> &'static str {
        match self {
            KycEnforcement::Off => "off",
            KycEnforcement::Shadow => "shadow",
            KycEnforcement::Enforce => "enforce",
        }
    }
}

impl fmt::Display for KycEnforcement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Returned when an env/config value is not one of the three modes. Carries the
/// offending token (a config keyword, never PII) so misconfiguration is easy to
/// spot in logs.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid KYC_ENFORCEMENT value: {value:?} (expected off|shadow|enforce)")]
pub struct ParseEnforcementError {
    pub value: String,
}

impl FromStr for KycEnforcement {
    type Err = ParseEnforcementError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "off" => Ok(KycEnforcement::Off),
            "shadow" => Ok(KycEnforcement::Shadow),
            "enforce" => Ok(KycEnforcement::Enforce),
            _ => Err(ParseEnforcementError {
                value: s.to_string(),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_is_off_and_inert() {
        let mode = KycEnforcement::default();
        assert_eq!(mode, KycEnforcement::Off);
        assert!(!mode.records());
        assert!(!mode.can_block());
    }

    #[test]
    fn shadow_records_but_never_blocks() {
        assert!(KycEnforcement::Shadow.records());
        assert!(!KycEnforcement::Shadow.can_block());
    }

    #[test]
    fn enforce_records_and_can_block() {
        assert!(KycEnforcement::Enforce.records());
        assert!(KycEnforcement::Enforce.can_block());
    }

    #[test]
    fn parses_case_insensitively_and_trims() {
        assert_eq!("off".parse(), Ok(KycEnforcement::Off));
        assert_eq!("  Shadow ".parse(), Ok(KycEnforcement::Shadow));
        assert_eq!("ENFORCE".parse(), Ok(KycEnforcement::Enforce));
    }

    #[test]
    fn rejects_unknown_token_without_leaking_more_than_the_token() {
        let err = "yes".parse::<KycEnforcement>().unwrap_err();
        assert_eq!(err.value, "yes");
    }

    #[test]
    fn display_roundtrips_through_from_str() {
        for mode in [
            KycEnforcement::Off,
            KycEnforcement::Shadow,
            KycEnforcement::Enforce,
        ] {
            assert_eq!(mode.to_string().parse(), Ok(mode));
        }
    }
}
