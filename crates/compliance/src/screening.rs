//! Screening outcomes — the PII-safe verdicts the gates reason over.
//!
//! These are deliberately *narrow*: a vendor adapter (Sumsub, Chainalysis/TRM,
//! …) maps its rich response down to one of these enums. The raw applicant
//! documents, names, and dossiers stay with the provider; on our side we keep
//! only the verdict plus an opaque `provider_ref`/`check_ref`. Nothing in this
//! module carries PII, so every value here is safe to log and to persist in the
//! append-only audit tables.

use serde::{Deserialize, Serialize};

/// Identity-verification verdict for a KYC/KYB subject (Gate 1 input).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IdentityCheck {
    /// Identity confirmed by the provider.
    Verified,
    /// Verification still in progress (documents under review, etc.).
    Pending,
    /// Verification failed and will not pass without new input (forged/expired
    /// document, mismatch). A hard fail for the gate.
    Failed,
}

/// Sanctions / PEP / adverse-media screening verdict (Gate 1 input).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SanctionsCheck {
    /// No list hit. Clears the gate.
    Clear,
    /// Screen not yet returned.
    Pending,
    /// A possible match that needs a human adjudication (name collision, weak
    /// PEP signal). Holds the flow for review — it does not auto-fail.
    PotentialMatch,
    /// A confirmed listing (OFAC/EU/UN/COAF). A hard fail; the flow must stop.
    ConfirmedHit,
}

/// Risk severity attached to a flagged destination wallet.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WalletRisk {
    Low,
    Medium,
    High,
}

/// Destination-wallet risk verdict (Gate 2 input).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WalletScreen {
    /// Exposure below threshold. Clears the gate.
    Clear,
    /// Screen not yet returned.
    Pending,
    /// Elevated exposure that warrants a human look before delivery. Holds.
    Flagged { risk: WalletRisk },
    /// Direct exposure to a sanctioned or known-illicit entity. A hard fail;
    /// never deliver.
    Blocked,
}

/// The combined subject verdict a [`crate::KycProvider`] returns for Gate 1.
/// Bundles the two checks plus the opaque provider reference used to correlate
/// later webhooks (`provider_ref`); it is not a name or document number.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubjectScreening {
    /// Opaque provider-side applicant id. Used for webhook idempotency; carries
    /// no PII.
    pub provider_ref: String,
    pub identity: IdentityCheck,
    pub sanctions: SanctionsCheck,
}

impl SubjectScreening {
    pub fn new(
        provider_ref: impl Into<String>,
        identity: IdentityCheck,
        sanctions: SanctionsCheck,
    ) -> Self {
        Self {
            provider_ref: provider_ref.into(),
            identity,
            sanctions,
        }
    }
}
