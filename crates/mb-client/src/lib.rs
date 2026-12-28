//! Mercado Bitcoin API client.
//!
//! Ported from the `challenge-5` `zizuh-api` integration
//! (`integrations/mercado_bitcoin`). It owns OAuth2 token lifecycle, a 1 req/s
//! rate limiter, retry/refresh on 401/5xx, and typed helpers for fees, order
//! book, orders and withdrawals.
//!
//! NOTE: upstream wire models use `f64`. Our own money math lives in the
//! `domain` crate using `BigDecimal`; migrating quote/cost computation off
//! `f64` is tracked for Phase 1.

mod client;
mod error;
mod models;

pub use client::MercadoBitcoinClient;
pub use error::{MercadoBitcoinClientError, map_upstream_status};
pub use models::{
    AccountTradingFee, AssetFee, BuyLimitOrderRequest, BuyLimitOrderResponse, BuyOrderRequest,
    BuyOrderResponse, BuyQuoteRequest, BuyQuoteResponse, MakerBuyRequest, MakerBuyResponse,
    MakerSellRequest, MakerSellResponse, MbCancelAllOpenOrdersQuery, MbListOrdersQuery,
    MbSymbolOrdersQuery, OrderBook, OrderBookLevel, OrderType, PlaceOrderRequest,
    PlaceOrderResponse, WithdrawRawResponse, WithdrawRequest, WithdrawResponse,
    compute_safe_maker_price, compute_safe_maker_sell_price,
};
