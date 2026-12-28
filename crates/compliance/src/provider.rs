//! The vendor seam: `KycProvider` + `WalletScreener`.
//!
//! These traits are the swap-able boundary between our pure gate logic and a
//! concrete vendor (Sumsub for KYC/KYB/AML, Chainalysis or TRM for wallet
//! screening). They mirror the `mb-client` adapter pattern: a thin typed
//! interface an adapter crate implements over `reqwest` + config, so the venue
//! can be replaced without touching the gates.
//!
//! PII boundary: an adapter maps the vendor's rich response down to the narrow,
//! PII-free verdicts in [`crate::screening`]. Raw applicant documents and names
//! never cross this trait — only verdicts and the opaque `provider_ref`. The
//! concrete HTTP adapter (retry/refresh, rate-limit, signature verification) is
//! tracked as a follow-up so it can land alongside vendor + VASP sign-off
//! (DOLA-16 §8); enforcement stays in `shadow` until then.

use domain::{Chain, WalletAddress};

use crate::screening::{SubjectScreening, WalletScreen};

/// Identity + sanctions/PEP provider (Gate 1 source).
///
/// Adapters are selected by config and used behind a generic bound (`P:
/// KycProvider`) or an `Arc<dyn ...>` once a `Send`-bounded variant is needed.
pub trait KycProvider {
    /// Adapter-specific error. Bounded so call sites can box/propagate it
    /// without leaking vendor internals; the `Display` text must stay PII-free.
    type Error: std::error::Error + Send + Sync + 'static;

    /// Fetch the current identity + sanctions verdict for an applicant. The
    /// `provider_ref` is the opaque vendor applicant id, not customer PII.
    // `async fn` in a public trait: adapters run inside a single task, so the
    // default (non-`Send`) future is fine here; a `Send`-bounded variant can be
    // introduced if a provider call ever needs to cross a spawn boundary.
    #[allow(async_fn_in_trait)]
    async fn fetch_subject_status(
        &self,
        provider_ref: &str,
    ) -> Result<SubjectScreening, Self::Error>;
}

/// Destination-wallet risk screener (Gate 2 source).
pub trait WalletScreener {
    /// Adapter-specific error; same PII-free `Display` contract as
    /// [`KycProvider::Error`].
    type Error: std::error::Error + Send + Sync + 'static;

    /// Screen a destination wallet on a given chain for sanctioned/illicit
    /// exposure before on-chain delivery.
    #[allow(async_fn_in_trait)]
    async fn screen_wallet(
        &self,
        chain: Chain,
        address: &WalletAddress,
    ) -> Result<WalletScreen, Self::Error>;
}
