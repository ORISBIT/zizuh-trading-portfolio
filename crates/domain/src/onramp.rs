//! DOLA on-ramp domain seam.
//!
//! Adapts the custodial omnibus trading [`Order`](crate::models::Order) shape to
//! the DOLA on-ramp: a Brazilian end user pays BRL in via **Pix**, the platform
//! buys a stablecoin on the omnibus venue (reusing `execution-engine`), and the
//! bought stablecoin is delivered to an **external** end-user wallet on-chain.
//!
//! This module is pure (no I/O). It contributes:
//! - delivery target types ([`Chain`], [`WalletAddress`], [`Stablecoin`],
//!   [`DeliveryTarget`]),
//! - the on-ramp order aggregate ([`OnRampOrder`]),
//! - and the on-ramp lifecycle state machine ([`OnRampStatus`] +
//!   [`OnRampEvent`]).
//!
//! The existing [`OrderStatus`](crate::models::OrderStatus) keeps describing the
//! *buy* sub-phase on the omnibus venue; [`OnRampStatus`] is the outer envelope
//! that wraps pay-in and on-chain delivery around that buy.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::error::DomainError;
use crate::ids::{OrderId, QuoteId, TenantId};
use crate::money::Money;

/// Settlement chains DOLA can deliver stablecoin on.
///
/// Grouped by [`ChainFamily`] for address-format validation. New chains are an
/// additive (non-breaking) change.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Chain {
    Ethereum,
    Polygon,
    Arbitrum,
    Base,
    Stellar,
    Tron,
}

/// Address-format family shared by one or more [`Chain`]s.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChainFamily {
    /// `0x`-prefixed 20-byte hex addresses (Ethereum and L2s).
    Evm,
    /// Stellar StrKey ed25519 public keys (`G…`).
    Stellar,
    /// Tron base58check addresses (`T…`).
    Tron,
}

impl Chain {
    /// The address-format family this chain belongs to.
    pub fn family(self) -> ChainFamily {
        match self {
            Chain::Ethereum | Chain::Polygon | Chain::Arbitrum | Chain::Base => ChainFamily::Evm,
            Chain::Stellar => ChainFamily::Stellar,
            Chain::Tron => ChainFamily::Tron,
        }
    }
}

/// Stablecoin assets DOLA delivers. The deliverable is always a stablecoin; the
/// fiat leg is always BRL.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Stablecoin {
    Usdc,
    Usdt,
}

/// An external end-user wallet address, validated against its chain's format.
///
/// Validation here is **format-level** (prefix, length, alphabet) — enough to
/// reject typos and cross-chain paste errors before we ever buy. Full
/// checksum verification (EIP-55, base58check, StrKey CRC16) is the delivery
/// issue's responsibility and runs at withdrawal time.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct WalletAddress(String);

impl WalletAddress {
    /// Parse and format-validate an address for `chain`. Trims surrounding
    /// whitespace; rejects empty input and family-mismatched formats.
    pub fn parse(chain: Chain, raw: &str) -> Result<Self, DomainError> {
        let addr = raw.trim();
        if addr.is_empty() {
            return Err(DomainError::Validation("wallet address is empty".into()));
        }
        match chain.family() {
            ChainFamily::Evm => validate_evm(addr)?,
            ChainFamily::Stellar => validate_stellar(addr)?,
            ChainFamily::Tron => validate_tron(addr)?,
        }
        Ok(Self(addr.to_string()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn into_inner(self) -> String {
        self.0
    }
}

/// EVM: `0x` + exactly 40 hex digits.
fn validate_evm(addr: &str) -> Result<(), DomainError> {
    let body = addr
        .strip_prefix("0x")
        .ok_or_else(|| DomainError::Validation("EVM address must start with '0x'".into()))?;
    if body.len() != 40 || !body.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(DomainError::Validation(
            "EVM address must be 0x followed by 40 hex digits".into(),
        ));
    }
    Ok(())
}

/// Stellar StrKey: `G` + 55 base32 (RFC 4648) chars = 56 total.
fn validate_stellar(addr: &str) -> Result<(), DomainError> {
    const BASE32: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
    if addr.len() != 56 || !addr.starts_with('G') || !addr.bytes().all(|b| BASE32.contains(&b)) {
        return Err(DomainError::Validation(
            "Stellar address must be a 56-char base32 StrKey starting with 'G'".into(),
        ));
    }
    Ok(())
}

/// Tron: `T` + 33 base58 chars = 34 total.
fn validate_tron(addr: &str) -> Result<(), DomainError> {
    const BASE58: &[u8] = b"123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
    if addr.len() != 34 || !addr.starts_with('T') || !addr.bytes().all(|b| BASE58.contains(&b)) {
        return Err(DomainError::Validation(
            "Tron address must be a 34-char base58 address starting with 'T'".into(),
        ));
    }
    Ok(())
}

/// Where the bought stablecoin is delivered: which `asset` on which `chain` to
/// which `address`. The `address` is already validated for `chain`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeliveryTarget {
    pub chain: Chain,
    pub asset: Stablecoin,
    pub address: WalletAddress,
}

impl DeliveryTarget {
    /// Build a delivery target, validating `raw_address` against `chain`.
    pub fn new(chain: Chain, asset: Stablecoin, raw_address: &str) -> Result<Self, DomainError> {
        Ok(Self {
            chain,
            asset,
            address: WalletAddress::parse(chain, raw_address)?,
        })
    }
}

/// The on-ramp order lifecycle.
///
/// Happy path:
/// `Quoted → PayinConfirmed → Executing → Bought → Delivering → Delivered → Settled`.
///
/// Failure paths:
/// - `Quoted → Expired` (Pix never arrived before the quote TTL),
/// - `{PayinConfirmed,Executing} → Refunding → Refunded` (BRL was taken but the
///   buy could not complete — the Pix is refunded),
/// - `Delivering → Failed` (BRL→stablecoin already executed but on-chain
///   delivery failed; irreversible, so it is terminal-and-flagged for the
///   reconciler rather than auto-refunded).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnRampStatus {
    /// Quote created; awaiting the Pix pay-in.
    Quoted,
    /// Pix pay-in confirmed and matched against the quote.
    PayinConfirmed,
    /// Buying the stablecoin on the omnibus venue (execution-engine).
    Executing,
    /// Buy filled; stablecoin held on the omnibus account, ready to deliver.
    Bought,
    /// On-chain transfer to the end-user wallet submitted.
    Delivering,
    /// On-chain transfer confirmed (finality reached).
    Delivered,
    /// Reconciled and posted to the ledger — terminal success.
    Settled,
    /// Quote TTL elapsed with no pay-in — terminal.
    Expired,
    /// Post-pay-in failure; refunding the Pix.
    Refunding,
    /// Pix refunded to the payer — terminal.
    Refunded,
    /// Unrecoverable failure (e.g. delivery failed after buy) — terminal,
    /// requires reconciler/ops attention.
    Failed,
}

impl OnRampStatus {
    /// Whether this is a terminal state (no further transitions).
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            OnRampStatus::Settled
                | OnRampStatus::Expired
                | OnRampStatus::Refunded
                | OnRampStatus::Failed
        )
    }

    /// Drive the state machine: apply `event` to the current state.
    ///
    /// Returns the next state on a valid transition. A re-delivery of the exact
    /// event that produced the current state is treated as an **idempotent
    /// no-op** (returns the current state unchanged) — this is what keeps
    /// at-least-once Pix/webhook delivery from corrupting the lifecycle. Any
    /// other `(state, event)` pair is a [`DomainError::Conflict`].
    pub fn next(self, event: OnRampEvent) -> Result<OnRampStatus, DomainError> {
        if allowed(self, event) {
            return Ok(event.target());
        }
        // Idempotent replay: the event that already moved us into `self`.
        if event.target() == self {
            return Ok(self);
        }
        Err(DomainError::Conflict(format!(
            "invalid on-ramp transition: {self:?} on {event:?}"
        )))
    }

    /// Whether `event` is a valid (non-idempotent) advance from this state.
    pub fn can_apply(self, event: OnRampEvent) -> bool {
        allowed(self, event)
    }
}

/// Events that drive the [`OnRampStatus`] state machine. Each event has a single
/// canonical [target](OnRampEvent::target) state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnRampEvent {
    /// Pix pay-in confirmed by the PSP and matched to the quote.
    PayinConfirmed,
    /// Quote TTL elapsed before any pay-in arrived.
    QuoteExpired,
    /// Buy dispatched to the execution engine.
    ExecutionStarted,
    /// Buy fully filled on the omnibus venue.
    BuyFilled,
    /// Buy could not complete; the Pix must be refunded.
    BuyFailed,
    /// On-chain delivery submitted.
    DeliveryStarted,
    /// On-chain delivery confirmed (finality).
    DeliveryConfirmed,
    /// On-chain delivery failed after the buy (irreversible).
    DeliveryFailed,
    /// Reconciled and posted to the ledger.
    Settled,
    /// Pix refund completed.
    RefundCompleted,
}

impl OnRampEvent {
    /// The single state this event drives the lifecycle into.
    pub fn target(self) -> OnRampStatus {
        match self {
            OnRampEvent::PayinConfirmed => OnRampStatus::PayinConfirmed,
            OnRampEvent::QuoteExpired => OnRampStatus::Expired,
            OnRampEvent::ExecutionStarted => OnRampStatus::Executing,
            OnRampEvent::BuyFilled => OnRampStatus::Bought,
            OnRampEvent::BuyFailed => OnRampStatus::Refunding,
            OnRampEvent::DeliveryStarted => OnRampStatus::Delivering,
            OnRampEvent::DeliveryConfirmed => OnRampStatus::Delivered,
            OnRampEvent::DeliveryFailed => OnRampStatus::Failed,
            OnRampEvent::Settled => OnRampStatus::Settled,
            OnRampEvent::RefundCompleted => OnRampStatus::Refunded,
        }
    }
}

/// The transition guard: which `(from, event)` pairs are valid advances.
/// The resulting state is always `event.target()`.
fn allowed(from: OnRampStatus, event: OnRampEvent) -> bool {
    use OnRampEvent as E;
    use OnRampStatus as S;
    matches!(
        (from, event),
        (S::Quoted, E::PayinConfirmed)
            | (S::Quoted, E::QuoteExpired)
            | (S::PayinConfirmed, E::ExecutionStarted)
            | (S::PayinConfirmed, E::BuyFailed)
            | (S::Executing, E::BuyFilled)
            | (S::Executing, E::BuyFailed)
            | (S::Bought, E::DeliveryStarted)
            | (S::Delivering, E::DeliveryConfirmed)
            | (S::Delivering, E::DeliveryFailed)
            | (S::Delivered, E::Settled)
            | (S::Refunding, E::RefundCompleted)
    )
}

/// An on-ramp order: a BRL-in (Pix) → stablecoin-out (external wallet) job.
///
/// Reuses the existing identifiers and [`Money`]. The omnibus *buy* is tracked
/// by [`OrderStatus`](crate::models::OrderStatus); this aggregate's `status`
/// tracks the outer on-ramp lifecycle.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OnRampOrder {
    pub id: OrderId,
    pub tenant_id: TenantId,
    /// Opaque end-user reference supplied by the tenant (no PII on our side).
    pub external_user_ref: Option<String>,
    pub quote_id: QuoteId,
    /// Omnibus trading symbol used to acquire the stablecoin (e.g. `"USDC-BRL"`).
    pub symbol: String,
    /// Where the bought stablecoin is delivered.
    pub delivery: DeliveryTarget,
    /// BRL the end user pays in via Pix.
    pub amount_brl: Money,
    /// Stablecoin quantity to deliver.
    pub qty: Money,
    /// Pix end-to-end id (`E2E`), set once the pay-in is confirmed.
    pub payin_e2e_id: Option<String>,
    /// On-chain transaction hash, set once delivery is submitted.
    pub delivery_tx_hash: Option<String>,
    pub status: OnRampStatus,
    pub idempotency_key: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl OnRampOrder {
    /// Apply a lifecycle `event`, advancing `status` and stamping `updated_at`
    /// to `now`. On an invalid transition the order is left unchanged and the
    /// error is returned. Idempotent replays succeed without changing state but
    /// still refresh `updated_at`.
    pub fn apply(&mut self, event: OnRampEvent, now: DateTime<Utc>) -> Result<(), DomainError> {
        let next = self.status.next(event)?;
        self.status = next;
        self.updated_at = now;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ts(secs: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(secs, 0).expect("valid timestamp")
    }

    fn sample_order() -> OnRampOrder {
        OnRampOrder {
            id: OrderId::new(),
            tenant_id: TenantId::new(),
            external_user_ref: Some("user-ref-123".into()),
            quote_id: QuoteId::new(),
            symbol: "USDC-BRL".into(),
            delivery: DeliveryTarget::new(
                Chain::Polygon,
                Stablecoin::Usdc,
                "0x52908400098527886E0F7030069857D2E4169EE7",
            )
            .expect("valid evm address"),
            amount_brl: Money::parse("500.00").expect("valid money"),
            qty: Money::parse("90.50").expect("valid money"),
            payin_e2e_id: None,
            delivery_tx_hash: None,
            status: OnRampStatus::Quoted,
            idempotency_key: "idem-key-1".into(),
            created_at: ts(0),
            updated_at: ts(0),
        }
    }

    // ---- state machine: happy path ------------------------------------------

    #[test]
    fn full_happy_path_transitions() {
        let steps = [
            (
                OnRampStatus::Quoted,
                OnRampEvent::PayinConfirmed,
                OnRampStatus::PayinConfirmed,
            ),
            (
                OnRampStatus::PayinConfirmed,
                OnRampEvent::ExecutionStarted,
                OnRampStatus::Executing,
            ),
            (
                OnRampStatus::Executing,
                OnRampEvent::BuyFilled,
                OnRampStatus::Bought,
            ),
            (
                OnRampStatus::Bought,
                OnRampEvent::DeliveryStarted,
                OnRampStatus::Delivering,
            ),
            (
                OnRampStatus::Delivering,
                OnRampEvent::DeliveryConfirmed,
                OnRampStatus::Delivered,
            ),
            (
                OnRampStatus::Delivered,
                OnRampEvent::Settled,
                OnRampStatus::Settled,
            ),
        ];
        let mut state = OnRampStatus::Quoted;
        for (from, event, to) in steps {
            assert_eq!(state, from);
            state = state.next(event).expect("valid transition");
            assert_eq!(state, to);
        }
        assert!(state.is_terminal());
    }

    // ---- state machine: failure paths ---------------------------------------

    #[test]
    fn quote_expires_without_payin() {
        let next = OnRampStatus::Quoted
            .next(OnRampEvent::QuoteExpired)
            .expect("expiry is valid");
        assert_eq!(next, OnRampStatus::Expired);
        assert!(next.is_terminal());
    }

    #[test]
    fn buy_failure_after_payin_refunds() {
        let refunding = OnRampStatus::PayinConfirmed
            .next(OnRampEvent::BuyFailed)
            .expect("buy failure refunds");
        assert_eq!(refunding, OnRampStatus::Refunding);
        assert!(!refunding.is_terminal());

        let refunded = refunding
            .next(OnRampEvent::RefundCompleted)
            .expect("refund completes");
        assert_eq!(refunded, OnRampStatus::Refunded);
        assert!(refunded.is_terminal());
    }

    #[test]
    fn buy_failure_while_executing_refunds() {
        let refunding = OnRampStatus::Executing
            .next(OnRampEvent::BuyFailed)
            .expect("buy failure refunds");
        assert_eq!(refunding, OnRampStatus::Refunding);
    }

    #[test]
    fn delivery_failure_after_buy_is_terminal_failed() {
        let failed = OnRampStatus::Delivering
            .next(OnRampEvent::DeliveryFailed)
            .expect("delivery failure terminates");
        assert_eq!(failed, OnRampStatus::Failed);
        assert!(failed.is_terminal());
    }

    // ---- state machine: invalid transitions ---------------------------------

    #[test]
    fn cannot_skip_payin() {
        let err = OnRampStatus::Quoted.next(OnRampEvent::BuyFilled);
        assert!(matches!(err, Err(DomainError::Conflict(_))));
    }

    #[test]
    fn cannot_deliver_before_buying() {
        let err = OnRampStatus::PayinConfirmed.next(OnRampEvent::DeliveryStarted);
        assert!(matches!(err, Err(DomainError::Conflict(_))));
    }

    #[test]
    fn terminal_states_reject_all_advances() {
        let terminals = [
            OnRampStatus::Settled,
            OnRampStatus::Expired,
            OnRampStatus::Refunded,
            OnRampStatus::Failed,
        ];
        let events = [
            OnRampEvent::PayinConfirmed,
            OnRampEvent::ExecutionStarted,
            OnRampEvent::BuyFilled,
            OnRampEvent::DeliveryStarted,
            OnRampEvent::DeliveryConfirmed,
            OnRampEvent::Settled,
            OnRampEvent::QuoteExpired,
            OnRampEvent::BuyFailed,
            OnRampEvent::DeliveryFailed,
            OnRampEvent::RefundCompleted,
        ];
        for state in terminals {
            assert!(state.is_terminal());
            for event in events {
                if event.target() == state {
                    // The event that produced this terminal state is an
                    // idempotent no-op (at-least-once redelivery), not an
                    // advance.
                    assert_eq!(state.next(event).expect("idempotent replay"), state);
                } else {
                    assert!(
                        state.next(event).is_err(),
                        "{state:?} must reject {event:?}"
                    );
                }
            }
        }
    }

    // ---- idempotency (at-least-once Pix/webhook delivery) -------------------

    #[test]
    fn redelivered_event_is_idempotent_noop() {
        // Already PayinConfirmed; a duplicate PayinConfirmed must not error or
        // advance — it is a no-op.
        let again = OnRampStatus::PayinConfirmed
            .next(OnRampEvent::PayinConfirmed)
            .expect("duplicate is idempotent");
        assert_eq!(again, OnRampStatus::PayinConfirmed);

        let delivered_again = OnRampStatus::Delivered
            .next(OnRampEvent::DeliveryConfirmed)
            .expect("duplicate is idempotent");
        assert_eq!(delivered_again, OnRampStatus::Delivered);
    }

    #[test]
    fn stale_event_for_passed_state_is_rejected() {
        // We are already past the buy; a late PayinConfirmed must not rewind.
        let err = OnRampStatus::Bought.next(OnRampEvent::PayinConfirmed);
        assert!(matches!(err, Err(DomainError::Conflict(_))));
    }

    #[test]
    fn can_apply_reports_non_idempotent_advances() {
        assert!(OnRampStatus::Quoted.can_apply(OnRampEvent::PayinConfirmed));
        // Idempotent replay is not a fresh advance.
        assert!(!OnRampStatus::PayinConfirmed.can_apply(OnRampEvent::PayinConfirmed));
        assert!(!OnRampStatus::Quoted.can_apply(OnRampEvent::BuyFilled));
    }

    // ---- OnRampOrder::apply --------------------------------------------------

    #[test]
    fn order_apply_advances_status_and_stamps_time() {
        let mut order = sample_order();
        order
            .apply(OnRampEvent::PayinConfirmed, ts(10))
            .expect("valid transition");
        assert_eq!(order.status, OnRampStatus::PayinConfirmed);
        assert_eq!(order.updated_at, ts(10));
    }

    #[test]
    fn order_apply_rejects_invalid_event_without_mutating_status() {
        let mut order = sample_order();
        let before = order.status;
        let err = order.apply(OnRampEvent::DeliveryConfirmed, ts(10));
        assert!(matches!(err, Err(DomainError::Conflict(_))));
        assert_eq!(order.status, before, "status unchanged on rejected event");
        assert_eq!(order.updated_at, ts(0), "updated_at unchanged on rejection");
    }

    // ---- delivery target / address validation -------------------------------

    #[test]
    fn evm_address_validation() {
        assert!(
            WalletAddress::parse(
                Chain::Ethereum,
                "0x52908400098527886E0F7030069857D2E4169EE7"
            )
            .is_ok()
        );
        // L2s share the EVM family.
        assert!(
            WalletAddress::parse(Chain::Base, "0x0000000000000000000000000000000000000000").is_ok()
        );
        // Missing 0x, wrong length, non-hex.
        assert!(
            WalletAddress::parse(Chain::Polygon, "52908400098527886E0F7030069857D2E4169EE7")
                .is_err()
        );
        assert!(WalletAddress::parse(Chain::Polygon, "0x1234").is_err());
        assert!(
            WalletAddress::parse(Chain::Polygon, "0xZZ908400098527886E0F7030069857D2E4169EE7")
                .is_err()
        );
    }

    #[test]
    fn tron_address_validation() {
        assert!(WalletAddress::parse(Chain::Tron, "TJRyWwFs9wTFGZg3JbrVriFbNfCug5tDeC").is_ok());
        // EVM address is not a valid Tron address.
        assert!(
            WalletAddress::parse(Chain::Tron, "0x52908400098527886E0F7030069857D2E4169EE7")
                .is_err()
        );
        // Wrong length.
        assert!(WalletAddress::parse(Chain::Tron, "TJRyWw").is_err());
    }

    #[test]
    fn stellar_address_validation() {
        assert!(
            WalletAddress::parse(
                Chain::Stellar,
                "GCEXAMPLE5HWNK4AYSTEQ4UWDKHTCKADVS2AHF3UI2ZMO3DGGTHMQTH3"
            )
            .is_ok()
        );
        // Lowercase is not valid base32 StrKey.
        assert!(
            WalletAddress::parse(
                Chain::Stellar,
                "gcexample5hwnk4aysteq4uwdkhtckadvs2ahf3ui2zmo3dggthmqth3"
            )
            .is_err()
        );
    }

    #[test]
    fn empty_and_whitespace_addresses_rejected() {
        assert!(WalletAddress::parse(Chain::Ethereum, "   ").is_err());
        // Surrounding whitespace is trimmed, not rejected.
        let a = WalletAddress::parse(
            Chain::Ethereum,
            "  0x52908400098527886E0F7030069857D2E4169EE7  ",
        )
        .expect("trimmed address is valid");
        assert_eq!(a.as_str(), "0x52908400098527886E0F7030069857D2E4169EE7");
    }

    #[test]
    fn chain_family_grouping() {
        assert_eq!(Chain::Ethereum.family(), ChainFamily::Evm);
        assert_eq!(Chain::Arbitrum.family(), ChainFamily::Evm);
        assert_eq!(Chain::Tron.family(), ChainFamily::Tron);
        assert_eq!(Chain::Stellar.family(), ChainFamily::Stellar);
    }

    // ---- serde round-trips (wire contracts) ---------------------------------

    #[test]
    fn status_and_event_serialize_snake_case() {
        assert_eq!(
            serde_json::to_string(&OnRampStatus::PayinConfirmed).unwrap(),
            "\"payin_confirmed\""
        );
        assert_eq!(
            serde_json::to_string(&OnRampEvent::DeliveryConfirmed).unwrap(),
            "\"delivery_confirmed\""
        );
        let back: OnRampStatus = serde_json::from_str("\"delivering\"").unwrap();
        assert_eq!(back, OnRampStatus::Delivering);
    }

    #[test]
    fn delivery_target_round_trips() {
        let target = DeliveryTarget::new(
            Chain::Tron,
            Stablecoin::Usdt,
            "TJRyWwFs9wTFGZg3JbrVriFbNfCug5tDeC",
        )
        .expect("valid target");
        let json = serde_json::to_string(&target).expect("serialize");
        let back: DeliveryTarget = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(target, back);
    }
}
