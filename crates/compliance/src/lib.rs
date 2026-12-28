//! KYC/KYB compliance layer for the DOLA on-ramp (DOLA-18).
//!
//! Two gates protect the money flow:
//!   * **Gate 1 (pre-pay-in)** — verify the subject's identity and clear them
//!     against sanctions/PEP lists *before* issuing the Pix charge.
//!   * **Gate 2 (pre-delivery)** — screen the destination wallet *before* an
//!     on-chain delivery.
//!
//! Both gates sit behind the [`KycEnforcement`] master switch (`off | shadow |
//! enforce`). The default is `Off` so the existing order flow is untouched; a
//! more invasive mode is an explicit, governance-gated opt-in (DOLA-16 §8).
//!
//! This crate is **pure** — no I/O, no clock, no provider calls. The decision
//! logic in [`gate::evaluate`] is fully deterministic and unit-tested. The I/O
//! boundary lives behind the [`KycProvider`] / [`WalletScreener`] traits, which
//! a vendor adapter crate implements (mb-client pattern). Nothing in this crate
//! carries PII, so its values are safe to log and to persist in the append-only
//! audit tables.
//!
//! Where raw PII *does* exist — the boundary that holds an unparsed provider
//! payload before mapping it to a verdict — the [`redaction`] module supplies
//! the guard that keeps it out of logs, errors, traces, and webhook bodies
//! ([`Redacted`], [`RawProviderPayload`], [`redact_pii`]).
//!
//! And where raw PII must be *persisted* — the regulated applicant dossier in
//! the `kyc_pii` column — the [`pii_vault`] module is the single seam that
//! seals it at rest. It is the one place in this crate that touches crypto
//! (AES-256-GCM, reusing the audited webhook secretbox construction); a
//! `kyc_pii` row can be produced only by [`PiiKeyring::seal`], so plaintext PII
//! cannot reach the column by construction. This gates the enforce flip
//! (DOLA-51 → DOLA-19): no PII may be written before this control is in place.

pub mod enforcement;
pub mod gate;
pub mod pii_vault;
pub mod provider;
pub mod redaction;
pub mod screening;
pub mod status;

pub use enforcement::{KycEnforcement, ParseEnforcementError};
pub use gate::{Gate, GateEvaluation, GateInputs, GateReason, evaluate};
pub use pii_vault::{MIN_CIPHERTEXT_LEN, PiiKeyring, PiiVaultError, SealedPii};
pub use provider::{KycProvider, WalletScreener};
pub use redaction::{PLACEHOLDER, RawProviderPayload, Redacted, redact_pii};
pub use screening::{IdentityCheck, SanctionsCheck, SubjectScreening, WalletRisk, WalletScreen};
pub use status::ComplianceStatus;
