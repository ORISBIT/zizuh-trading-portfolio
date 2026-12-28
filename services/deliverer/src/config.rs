//! Deliverer configuration, loaded from `DELIVERY_*` (+ shared `DATABASE_URL` /
//! `AMQP_URL`) environment variables.
//!
//! Mirrors the lightweight env-config style used elsewhere in the workspace
//! (`required` / `parse_or` over `std::env`, no external config crate — see
//! `services/reconciler/src/config.rs`).

use std::env;
use std::str::FromStr;

use compliance::KycEnforcement;
use delivery_engine::DeliveryMode;

#[derive(Debug)]
pub enum ConfigError {
    Missing(&'static str),
    Invalid {
        key: &'static str,
        value: String,
        expected: &'static str,
    },
}

impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ConfigError::Missing(key) => write!(f, "missing required env var: {key}"),
            ConfigError::Invalid {
                key,
                value,
                expected,
            } => write!(
                f,
                "invalid value for {key}: {value:?} (expected {expected})"
            ),
        }
    }
}

impl std::error::Error for ConfigError {}

#[derive(Debug, Clone)]
pub struct DelivererConfig {
    pub database_url: String,
    pub amqp_url: String,
    /// Which delivery backend to run. Defaults to [`DeliveryMode::Simulate`] —
    /// the live EVM backend is opt-in via `DELIVERY_MODE=evm`.
    pub mode: DeliveryMode,
    /// EVM JSON-RPC endpoint. Required when `mode == Evm`; ignored otherwise.
    pub evm_rpc_url: Option<String>,
    /// Confirmation depth a broadcast tx must reach before it is accepted as
    /// final and `order.delivered.v1` is emitted.
    pub min_confirmations: u64,
    /// Seconds between confirmation sweeps over `broadcast` deliveries.
    pub sweep_secs: u64,
    /// Max `broadcast` deliveries polled for confirmation per sweep.
    pub sweep_batch: i64,
    /// Gate 2 (pre-delivery wallet screen) enforcement mode, from
    /// `KYC_ENFORCEMENT`. Defaults to [`KycEnforcement::Off`] so the delivery
    /// flow is byte-identical until compliance is explicitly opted in; flipping
    /// `enforce` in production is a governance decision (DOLA-16 §8), shared with
    /// Gate 1 (the master switch is process-wide, not per-gate).
    pub kyc_enforcement: KycEnforcement,
}

impl DelivererConfig {
    pub fn from_env() -> Result<Self, ConfigError> {
        let database_url = required("DATABASE_URL")?;
        let amqp_url = required("AMQP_URL")?;

        // DELIVERY_MODE defaults to simulate; the engine's own FromStr is the
        // single source of truth for the accepted spellings.
        let mode = match env::var("DELIVERY_MODE") {
            Ok(v) if !v.trim().is_empty() => {
                DeliveryMode::from_str(&v).map_err(|_| ConfigError::Invalid {
                    key: "DELIVERY_MODE",
                    value: v,
                    expected: "'simulate' or 'evm'",
                })?
            }
            _ => DeliveryMode::default(),
        };

        // The RPC endpoint is only meaningful — and only required — in EVM mode.
        let evm_rpc_url = match mode {
            DeliveryMode::Evm => Some(required("EVM_RPC_URL")?),
            DeliveryMode::Simulate => env::var("EVM_RPC_URL")
                .ok()
                .filter(|v| !v.trim().is_empty()),
        };

        let min_confirmations = parse_or("DELIVERY_MIN_CONFIRMATIONS", 12u64)?;
        let sweep_secs = parse_or("DELIVERY_SWEEP_SECS", 15u64)?;
        let sweep_batch = parse_or("DELIVERY_SWEEP_BATCH", 50i64)?;

        // KYC_ENFORCEMENT defaults to off; compliance::KycEnforcement's own
        // FromStr is the single source of truth for the accepted spellings
        // (case-insensitive, trimmed). Shared with Gate 1, so an empty/unset
        // value must mean the same inert default everywhere.
        let kyc_enforcement = match env::var("KYC_ENFORCEMENT") {
            Ok(v) if !v.trim().is_empty() => {
                v.parse::<KycEnforcement>()
                    .map_err(|_| ConfigError::Invalid {
                        key: "KYC_ENFORCEMENT",
                        value: v,
                        expected: "'off', 'shadow', or 'enforce'",
                    })?
            }
            _ => KycEnforcement::default(),
        };

        Ok(Self {
            database_url,
            amqp_url,
            mode,
            evm_rpc_url,
            min_confirmations,
            sweep_secs,
            sweep_batch,
            kyc_enforcement,
        })
    }
}

fn required(key: &'static str) -> Result<String, ConfigError> {
    match env::var(key) {
        Ok(value) if !value.trim().is_empty() => Ok(value),
        _ => Err(ConfigError::Missing(key)),
    }
}

fn parse_or<T>(key: &'static str, default: T) -> Result<T, ConfigError>
where
    T: FromStr,
{
    match env::var(key) {
        Ok(value) if !value.trim().is_empty() => {
            value.trim().parse::<T>().map_err(|_| ConfigError::Invalid {
                key,
                value,
                expected: std::any::type_name::<T>(),
            })
        }
        _ => Ok(default),
    }
}
