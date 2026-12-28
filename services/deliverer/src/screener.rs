//! The deliverer's [`WalletScreener`] backend.
//!
//! Gate 2 screens the destination wallet before an on-chain delivery. The real
//! vendor adapter (Chainalysis / TRM over HTTP, with retry/refresh and signature
//! verification) is tracked as DOLA-23 and lands alongside vendor + VASP sign-off;
//! until then this in-process [`SimulateScreener`] stands in.
//!
//! Its default verdict is [`WalletScreen::Clear`] — *clean by default*. That
//! mirrors the delivery engine's own posture in this build: `DELIVERY_MODE=evm`
//! ships with no signer (broadcasts are fail-closed), and the default `simulate`
//! backend moves no money, so a clean wallet verdict here never lets real funds
//! out on its own. Enforcement still defaults to `off`, so even this clean
//! verdict is inert until compliance is explicitly switched on.
//!
//! The test-only `with_verdict` constructor lets a test pin any verdict
//! (flagged/blocked/pending) to exercise the gate's record/hold/case paths
//! against a real database without a vendor.

use compliance::{WalletScreen, WalletScreener};
use domain::{Chain, WalletAddress};

/// An in-process wallet screener that returns a fixed verdict. Holds no network
/// client and no keys; constructing it never fails.
#[derive(Debug, Clone, Copy)]
pub struct SimulateScreener {
    verdict: WalletScreen,
}

/// The screener's error type. The trait requires an `Error: Send + Sync` bound,
/// but the simulator is infallible — this type is never constructed at runtime.
/// It exists only to satisfy the seam so the production binary type-checks
/// identically to one backed by a fallible vendor adapter.
#[derive(Debug, thiserror::Error)]
#[error("simulated wallet screen never fails")]
pub struct SimulateScreenError;

impl Default for SimulateScreener {
    /// Clean by default — see the module note on why a clear verdict is safe here.
    fn default() -> Self {
        Self {
            verdict: WalletScreen::Clear,
        }
    }
}

impl SimulateScreener {
    /// A screener that clears every wallet (the production default).
    pub fn new() -> Self {
        Self::default()
    }

    /// A screener pinned to `verdict`, for exercising the flagged/blocked/pending
    /// gate paths in tests. Test-only: the production binary constructs the
    /// screener via [`new`](Self::new) (clear-by-default), so this never ships.
    #[cfg(test)]
    pub fn with_verdict(verdict: WalletScreen) -> Self {
        Self { verdict }
    }
}

impl WalletScreener for SimulateScreener {
    type Error = SimulateScreenError;

    async fn screen_wallet(
        &self,
        _chain: Chain,
        _address: &WalletAddress,
    ) -> Result<WalletScreen, Self::Error> {
        Ok(self.verdict)
    }
}
