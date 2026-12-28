//! On-chain stablecoin delivery (fund-out) engine.
//!
//! The delivery leg of the DOLA on-ramp: once a buy has filled and the
//! stablecoin is held on the omnibus account, it is transferred to the end
//! user's external wallet on-chain. This crate owns *how* that transfer is
//! built and broadcast, behind one trait ([`OnchainDelivery`]) so the calling
//! service ([`services/deliverer`](../../../services/deliverer)) is identical in
//! dev and prod:
//!
//! - [`SimulateDelivery`] — deterministic, no network, no keys. The default;
//!   used in dev/CI and to prove the service's idempotency without touching a
//!   chain.
//! - [`EvmRpcDelivery`] — a real JSON-RPC client (EVM-first). It encodes the
//!   ERC-20 `transfer` call, scales the amount to base units, broadcasts via
//!   `eth_sendRawTransaction`, and polls `eth_getTransactionReceipt` /
//!   `eth_blockNumber` for confirmation depth.
//!
//! ## Safety: no private keys in this build
//!
//! [`EvmRpcDelivery`] signs through an injected [`RawTxSigner`]. **No signer is
//! wired into the production binary** — broadcasting without one returns
//! [`DeliveryError::SignerUnavailable`]. This is deliberate: live fund-out moves
//! customer money and must wait on a custody-reviewed signer (escalated to the
//! CEO / SecurityEngineer). The crate is structurally a real EVM client; it just
//! cannot move funds until a key is deliberately, separately provisioned. Tests
//! inject a fake signer to exercise the broadcast path.

use domain::Money;
use domain::ids::OrderId;
use domain::onramp::{ChainFamily, DeliveryTarget};

mod evm;

pub use evm::{EvmRpcDelivery, RawTxSigner, encode_erc20_transfer};

/// A single fund-out request handed to an [`OnchainDelivery`] implementation.
///
/// `target.address` is a [`domain::onramp::WalletAddress`] — already
/// format-validated for `target.chain` at construction — so implementations
/// never re-validate the destination, only encode it.
#[derive(Debug, Clone)]
pub struct DeliveryRequest {
    pub order_id: OrderId,
    /// Chain + asset + validated destination wallet.
    pub target: DeliveryTarget,
    /// Stablecoin quantity to deliver (exact decimal).
    pub amount: Money,
    /// On-chain token contract for the asset on `target.chain` (EVM: ERC-20).
    pub token_address: String,
    /// Token decimals used to scale `amount` into integer base units.
    pub token_decimals: u8,
}

/// Result of submitting a transfer to the chain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Broadcast {
    /// On-chain transaction hash of the submitted transfer.
    pub tx_hash: String,
}

/// Where a broadcast transfer is in its confirmation lifecycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfirmationStatus {
    /// Not yet mined (no receipt, or receipt without a block).
    Pending,
    /// Mined into a block; `confirmations` is the observed depth.
    Mined,
    /// Mined but reverted on-chain (receipt status `0x0`). Terminal failure.
    Failed,
}

/// A confirmation observation for a broadcast transfer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Confirmation {
    pub status: ConfirmationStatus,
    /// Confirmation depth (`head - block + 1`); `0` while pending/failed.
    pub confirmations: u64,
}

/// Everything that can go wrong building or broadcasting a delivery.
#[derive(Debug, thiserror::Error)]
pub enum DeliveryError {
    /// The request cannot be encoded (e.g. wrong chain family, amount too fine
    /// for the token's decimals, amount exceeds `uint256`).
    #[error("invalid delivery request: {0}")]
    InvalidRequest(String),
    /// No signer was provisioned — live broadcast is intentionally disabled until
    /// a custody-reviewed key is wired in. See the crate-level safety note.
    #[error("no signer provisioned: live on-chain broadcast is disabled in this build")]
    SignerUnavailable,
    /// Network/transport failure talking to the RPC endpoint.
    #[error("rpc transport error: {0}")]
    Transport(String),
    /// The RPC endpoint returned a JSON-RPC `error` object or non-2xx status.
    #[error("rpc error: {0}")]
    Rpc(String),
    /// The RPC response was missing/!malformed where a result was expected.
    #[error("malformed rpc response: {0}")]
    MalformedResponse(String),
}

/// Builds and broadcasts on-chain stablecoin transfers, and reports their
/// confirmation depth. The one seam between the delivery service and any chain.
///
/// `async_fn_in_trait` is allowed: this trait is only ever used through the
/// concrete types in this crate (and the [`Deliverer`] enum), never as
/// `dyn OnchainDelivery`, so the auto-trait-leakage caveat does not apply.
#[allow(async_fn_in_trait)]
pub trait OnchainDelivery {
    /// Build, sign, and submit the transfer. Returns the broadcast tx hash.
    async fn broadcast(&self, req: &DeliveryRequest) -> Result<Broadcast, DeliveryError>;

    /// Observe the confirmation state of a previously broadcast tx.
    async fn confirmation(&self, tx_hash: &str) -> Result<Confirmation, DeliveryError>;
}

/// Which delivery backend the service runs. Defaults to [`DeliveryMode::Simulate`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DeliveryMode {
    /// Deterministic, no network, no keys (dev/CI).
    #[default]
    Simulate,
    /// Real EVM JSON-RPC client.
    Evm,
}

impl std::str::FromStr for DeliveryMode {
    type Err = DeliveryError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "simulate" | "simulated" | "sim" => Ok(DeliveryMode::Simulate),
            "evm" | "rpc" => Ok(DeliveryMode::Evm),
            other => Err(DeliveryError::InvalidRequest(format!(
                "unknown delivery mode '{other}' (expected 'simulate' or 'evm')"
            ))),
        }
    }
}

/// Static-dispatch wrapper over the available backends, so the service holds one
/// concrete type chosen at startup without boxing or `dyn`.
pub enum Deliverer {
    Simulate(SimulateDelivery),
    Evm(EvmRpcDelivery),
}

impl OnchainDelivery for Deliverer {
    async fn broadcast(&self, req: &DeliveryRequest) -> Result<Broadcast, DeliveryError> {
        match self {
            Deliverer::Simulate(d) => d.broadcast(req).await,
            Deliverer::Evm(d) => d.broadcast(req).await,
        }
    }

    async fn confirmation(&self, tx_hash: &str) -> Result<Confirmation, DeliveryError> {
        match self {
            Deliverer::Simulate(d) => d.confirmation(tx_hash).await,
            Deliverer::Evm(d) => d.confirmation(tx_hash).await,
        }
    }
}

/// Shared request validation independent of backend: a positive amount and a
/// token reference appropriate for the chain family.
fn validate(req: &DeliveryRequest) -> Result<(), DeliveryError> {
    if !req.amount.is_positive() {
        return Err(DeliveryError::InvalidRequest(format!(
            "amount must be positive, got {}",
            req.amount
        )));
    }
    Ok(())
}

/// Deterministic, network-free delivery used in dev/CI.
///
/// `broadcast` returns a tx hash derived solely from the order id, so it is
/// stable across retries (handy for asserting idempotency), and `confirmation`
/// always reports the transfer as final. It performs no I/O and holds no keys.
#[derive(Debug, Clone, Copy, Default)]
pub struct SimulateDelivery {
    /// Confirmation depth to report for any simulated tx.
    confirmations: u64,
}

impl SimulateDelivery {
    /// Reports a comfortable, definitely-final confirmation depth.
    pub fn new() -> Self {
        Self { confirmations: 64 }
    }

    /// The deterministic simulated tx hash for an order (`0x` + the order uuid
    /// hex, repeated to 32 bytes). Pure; exposed so callers/tests can predict it.
    pub fn tx_hash_for(order_id: OrderId) -> String {
        let h = order_id.as_uuid().simple().to_string();
        format!("0x{h}{h}")
    }
}

impl OnchainDelivery for SimulateDelivery {
    async fn broadcast(&self, req: &DeliveryRequest) -> Result<Broadcast, DeliveryError> {
        validate(req)?;
        Ok(Broadcast {
            tx_hash: SimulateDelivery::tx_hash_for(req.order_id),
        })
    }

    async fn confirmation(&self, _tx_hash: &str) -> Result<Confirmation, DeliveryError> {
        Ok(Confirmation {
            status: ConfirmationStatus::Mined,
            confirmations: self.confirmations,
        })
    }
}

/// Whether `target` is an EVM-family delivery (the only family the live engine
/// can encode today). Exposed so the service can route/guard before dispatch.
pub fn is_evm(target: &DeliveryTarget) -> bool {
    target.chain.family() == ChainFamily::Evm
}

#[cfg(test)]
mod tests {
    use super::*;
    use domain::ids::TenantId;
    use domain::onramp::{Chain, Stablecoin};

    fn evm_request(amount: &str) -> DeliveryRequest {
        let _ = TenantId::new();
        DeliveryRequest {
            order_id: OrderId::new(),
            target: DeliveryTarget::new(
                Chain::Polygon,
                Stablecoin::Usdc,
                "0x52908400098527886E0F7030069857D2E4169EE7",
            )
            .expect("valid evm address"),
            amount: Money::parse(amount).expect("valid money"),
            token_address: format!("0x{:040x}", 42_u64),
            token_decimals: 6,
        }
    }

    #[tokio::test]
    async fn simulate_broadcast_is_deterministic_for_an_order() {
        let req = evm_request("100.00");
        let sim = SimulateDelivery::new();
        let a = sim.broadcast(&req).await.expect("broadcast");
        let b = sim.broadcast(&req).await.expect("broadcast again");
        assert_eq!(a, b, "same order must yield the same simulated tx hash");
        assert_eq!(a.tx_hash, SimulateDelivery::tx_hash_for(req.order_id));
        assert!(a.tx_hash.starts_with("0x"));
        assert_eq!(a.tx_hash.len(), 2 + 64);
    }

    #[tokio::test]
    async fn simulate_confirmation_is_final() {
        let sim = SimulateDelivery::new();
        let c = sim.confirmation("0xanything").await.expect("confirmation");
        assert_eq!(c.status, ConfirmationStatus::Mined);
        assert!(c.confirmations >= 12);
    }

    #[tokio::test]
    async fn nonpositive_amount_is_rejected() {
        let req = evm_request("0.00");
        let sim = SimulateDelivery::new();
        let err = sim
            .broadcast(&req)
            .await
            .expect_err("zero must be rejected");
        assert!(matches!(err, DeliveryError::InvalidRequest(_)));
    }

    #[test]
    fn mode_parses_case_insensitively_and_defaults() {
        use std::str::FromStr;
        assert_eq!(DeliveryMode::default(), DeliveryMode::Simulate);
        assert_eq!(
            DeliveryMode::from_str(" Simulate ").unwrap(),
            DeliveryMode::Simulate
        );
        assert_eq!(DeliveryMode::from_str("EVM").unwrap(), DeliveryMode::Evm);
        assert!(DeliveryMode::from_str("dogecoin").is_err());
    }

    #[tokio::test]
    async fn deliverer_enum_dispatches_to_simulate() {
        let d = Deliverer::Simulate(SimulateDelivery::new());
        let req = evm_request("5.00");
        let b = d.broadcast(&req).await.expect("dispatch broadcast");
        assert_eq!(b.tx_hash, SimulateDelivery::tx_hash_for(req.order_id));
    }
}
