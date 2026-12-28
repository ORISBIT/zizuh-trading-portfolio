//! Staged maker -> taker execution engine.
//!
//! The portfolio runs the deterministic simulator. The staged ladder is
//! retained for review and exercised against local mock servers only.

use std::str::FromStr;

use chrono::Utc;
use domain::Money;
use domain::ids::OrderId;
use domain::models::Fill;
use mb_client::MercadoBitcoinClient;
use thiserror::Error;

mod live;

pub use live::LiveConfig;

/// Execution stage in the escalation ladder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stage {
    /// Rest at/below best bid to capture the maker rebate.
    MakerPassive,
    /// Improve the order to the top of book to raise fill probability.
    MakerAggressive,
    /// Cross the spread to guarantee completion before the deadline.
    TakerImmediate,
}

#[derive(Debug, Error)]
pub enum EngineError {
    #[error("execution failed: {0}")]
    Execution(String),
    #[error("price moved beyond tolerance")]
    PriceOutOfTolerance,
    #[error("execution deadline exceeded")]
    DeadlineExceeded,
}

/// How the executor turns an order into fills.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ExecutionMode {
    /// Synthesise a single fill from the quote price/qty — no I/O. (Default.)
    #[default]
    Simulate,
    /// Run the staged maker/taker ladder against the real MB omnibus account.
    Live,
}

impl FromStr for ExecutionMode {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "simulate" | "sim" | "" => Ok(Self::Simulate),
            "live" => Ok(Self::Live),
            other => Err(format!(
                "invalid EXECUTOR_MODE '{other}' (expected 'simulate' or 'live')"
            )),
        }
    }
}

/// Everything the executor needs to produce fills for one order, derived from the
/// order and its quote.
#[derive(Debug, Clone)]
pub struct ExecutionInput {
    pub order_id: OrderId,
    pub symbol: String,
    pub qty: Money,
    /// The quote's all-in unit price. Doubles as the live placement price cap.
    pub unit_price: Money,
    /// Minimum price increment for the symbol; used to step maker/taker prices.
    /// Ignored by [`ExecutionMode::Simulate`].
    pub tick: f64,
}

/// Executes buy orders, either simulated or live against MB.
pub struct BuyExecutor {
    mode: ExecutionMode,
    mb: Option<MercadoBitcoinClient>,
    /// MB omnibus account orders are placed under. Required for live mode.
    account_id: Option<String>,
    live_cfg: LiveConfig,
}

impl BuyExecutor {
    /// Build an executor. `mb` must be `Some` for [`ExecutionMode::Live`].
    /// Live mode additionally needs [`Self::with_account_id`]; tunables default
    /// to [`LiveConfig::default`] unless overridden via [`Self::with_live_config`].
    pub fn new(mode: ExecutionMode, mb: Option<MercadoBitcoinClient>) -> Self {
        Self {
            mode,
            mb,
            account_id: None,
            live_cfg: LiveConfig::default(),
        }
    }

    /// Set the MB omnibus account id used for live placements.
    pub fn with_account_id(mut self, account_id: impl Into<String>) -> Self {
        self.account_id = Some(account_id.into());
        self
    }

    /// Override the live ladder tunables.
    pub fn with_live_config(mut self, cfg: LiveConfig) -> Self {
        self.live_cfg = cfg;
        self
    }

    pub fn mode(&self) -> ExecutionMode {
        self.mode
    }

    /// The configured MB client, if any (present in [`ExecutionMode::Live`]).
    /// Lets the caller resolve account metadata before placing orders.
    pub fn mb_client(&self) -> Option<&MercadoBitcoinClient> {
        self.mb.as_ref()
    }

    /// Execute `input`, returning the fills to record. At-least-once delivery
    /// means the caller must dedup before persisting these.
    pub async fn execute(&self, input: ExecutionInput) -> Result<Vec<Fill>, EngineError> {
        match self.mode {
            ExecutionMode::Simulate => Ok(vec![simulated_fill(&input)]),
            ExecutionMode::Live => self.execute_live(&input).await,
        }
    }

    /// Staged maker -> taker ladder against the real omnibus account.
    ///
    /// Walks [`Stage::MakerPassive`] -> [`Stage::MakerAggressive`] ->
    /// [`Stage::TakerImmediate`] (see [`live`]), placing post-only/limit buys for
    /// the remaining quantity, polling status, repricing on confirmed book moves,
    /// and folding each filled MB order into a [`Fill`]. Every placement is capped
    /// at the quoted `unit_price` (widened by `max_slippage_bps`) — exceeding it
    /// yields [`EngineError::PriceOutOfTolerance`]; running out of stages with
    /// quantity left yields [`EngineError::DeadlineExceeded`].
    async fn execute_live(&self, input: &ExecutionInput) -> Result<Vec<Fill>, EngineError> {
        let mb = self.mb.as_ref().ok_or_else(|| {
            EngineError::Execution("live mode requires a configured MB client".into())
        })?;
        let account_id = self
            .account_id
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| {
                EngineError::Execution("live mode requires a configured MB account id".into())
            })?;
        live::run_live(mb, account_id, input, &self.live_cfg).await
    }
}

/// One synthetic fill at the quoted price for the full quantity.
fn simulated_fill(input: &ExecutionInput) -> Fill {
    Fill {
        order_id: input.order_id,
        mb_order_id: format!("SIM-{}", input.order_id),
        price: input.unit_price.clone(),
        qty: input.qty.clone(),
        fee: Money::zero(),
        created_at: Utc::now(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_execution_mode() {
        assert_eq!(
            "simulate".parse::<ExecutionMode>().unwrap(),
            ExecutionMode::Simulate
        );
        assert_eq!(
            "LIVE".parse::<ExecutionMode>().unwrap(),
            ExecutionMode::Live
        );
        assert_eq!(
            "".parse::<ExecutionMode>().unwrap(),
            ExecutionMode::Simulate
        );
        assert!("nonsense".parse::<ExecutionMode>().is_err());
    }

    #[tokio::test]
    async fn simulate_produces_one_full_fill() {
        let exec = BuyExecutor::new(ExecutionMode::Simulate, None);
        let order_id = OrderId::new();
        let input = ExecutionInput {
            order_id,
            symbol: "BTC-BRL".to_string(),
            qty: Money::parse("0.005").unwrap(),
            unit_price: Money::parse("200000.00").unwrap(),
            tick: 0.0001,
        };

        let fills = exec.execute(input).await.expect("simulate never fails");

        assert_eq!(fills.len(), 1);
        let fill = &fills[0];
        assert_eq!(fill.order_id, order_id);
        assert_eq!(fill.mb_order_id, format!("SIM-{order_id}"));
        assert_eq!(fill.price.to_string(), "200000.00");
        assert_eq!(fill.qty.to_string(), "0.005");
        assert!(fill.fee.is_zero());
    }

    #[tokio::test]
    async fn live_without_client_errors() {
        let exec = BuyExecutor::new(ExecutionMode::Live, None);
        let input = ExecutionInput {
            order_id: OrderId::new(),
            symbol: "BTC-BRL".to_string(),
            qty: Money::parse("0.005").unwrap(),
            unit_price: Money::parse("200000.00").unwrap(),
            tick: 0.0001,
        };
        assert!(exec.execute(input).await.is_err());
    }
}
