//! Shared domain types for Zizuh Trading.
//!
//! This crate is the single source of truth for core entities, identifiers,
//! exact-money arithmetic and the versioned event contracts exchanged between
//! services. It has no I/O dependencies so it can be reused everywhere.

pub mod error;
pub mod events;
pub mod ids;
pub mod models;
pub mod money;
pub mod onramp;

pub use error::DomainError;
pub use money::Money;
pub use onramp::{
    Chain, ChainFamily, DeliveryTarget, OnRampEvent, OnRampOrder, OnRampStatus, Stablecoin,
    WalletAddress,
};
