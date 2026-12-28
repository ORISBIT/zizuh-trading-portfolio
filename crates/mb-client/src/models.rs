use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::error::MercadoBitcoinClientError;

#[derive(Debug, Clone, Deserialize)]
pub struct OAuthTokenResponse {
    pub access_token: String,
    pub token_type: String,
    pub expires_in: u64,
}

impl AccountTradingFee {
    pub fn from_upstream(
        account_id: &str,
        symbol: &str,
        payload: Value,
    ) -> Result<Self, MercadoBitcoinClientError> {
        let object = payload.as_object().ok_or_else(|| {
            MercadoBitcoinClientError::Parse("account fees payload must be an object".to_string())
        })?;

        let base = extract_required(object, &["base"], "base")?;
        let quote = extract_required(object, &["quote"], "quote")?;
        let maker_fee = extract_required(object, &["maker_fee"], "maker_fee")?;
        let taker_fee = extract_required(object, &["taker_fee"], "taker_fee")?;

        Ok(Self {
            account_id: account_id.to_string(),
            symbol: symbol.trim().to_uppercase(),
            base,
            quote,
            maker_fee,
            taker_fee,
        })
    }
}

impl MakerSellResponse {
    pub fn new(
        symbol: &str,
        qty: f64,
        best_bid: f64,
        best_ask: f64,
        limit_price: f64,
        order_id: &str,
        external_id: &str,
    ) -> Self {
        Self {
            symbol: symbol.to_uppercase(),
            qty: format!("{qty:.8}"),
            best_bid: format!("{best_bid:.8}"),
            best_ask: format!("{best_ask:.8}"),
            limit_price: format!("{limit_price:.8}"),
            order_id: order_id.to_string(),
            external_id: external_id.to_string(),
            status: "created".to_string(),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct AssetFee {
    pub asset: String,
    pub network: String,
    pub withdraw_minimum: String,
    pub withdrawal_fee: String,
    pub deposit_minimum: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct AccountTradingFee {
    pub account_id: String,
    pub symbol: String,
    pub base: String,
    pub quote: String,
    pub maker_fee: String,
    pub taker_fee: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct OrderBookLevel {
    pub price: String,
    pub amount: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct OrderBook {
    pub symbol: String,
    pub bids: Vec<OrderBookLevel>,
    pub asks: Vec<OrderBookLevel>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct BuyQuoteRequest {
    pub symbol: String,
    pub amount: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct BuyQuoteResponse {
    pub symbol: String,
    pub amount: String,
    pub cost_brl: String,
    pub avg_price_brl_per_unit: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum OrderType {
    Market,
    Limit,
    Stoplimit,
    PostOnly,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PlaceOrderRequest {
    #[serde(rename = "type")]
    pub order_type: OrderType,
    pub side: String,
    pub cost: Option<f64>,
    pub qty: Option<String>,
    #[serde(rename = "limitPrice")]
    pub limit_price: Option<f64>,
    #[serde(rename = "stopPrice")]
    pub stop_price: Option<f64>,
    #[serde(rename = "externalId")]
    pub external_id: Option<String>,
    pub r#async: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlaceOrderResponse {
    #[serde(rename = "orderId")]
    pub order_id: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct BuyOrderRequest {
    pub symbol: String,
    pub amount_brl: String,
    pub account_id: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct BuyLimitOrderRequest {
    pub symbol: String,
    pub account_id: Option<String>,
    #[serde(rename = "type")]
    pub order_type: Option<String>,
    pub side: Option<String>,
    pub qty: String,
    #[serde(rename = "limitPrice", alias = "limit_price")]
    pub limit_price: f64,
    pub r#async: Option<bool>,
    pub external_id: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct MakerBuyRequest {
    pub symbol: String,
    pub qty: String,
    pub tick: Option<f64>,
    pub account_id: Option<String>,
    pub r#async: Option<bool>,
    pub external_id: Option<String>,
    pub post_only: Option<bool>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct MakerSellRequest {
    pub symbol: String,
    pub qty: String,
    pub tick: Option<f64>,
    pub account_id: Option<String>,
    pub r#async: Option<bool>,
    pub external_id: Option<String>,
    pub post_only: Option<bool>,
}

#[derive(Debug, Clone, Deserialize, Serialize, Default)]
pub struct MbListOrdersQuery {
    pub has_executions: Option<String>,
    pub symbol: Option<String>,
    pub status: Option<String>,
    pub size: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize, Default)]
pub struct MbCancelAllOpenOrdersQuery {
    pub has_executions: Option<bool>,
    pub symbol: Option<String>,
}

/// Query for the per-symbol orders list
/// (`GET /api/v4/accounts/{account}/{symbol}/orders`). Unlike the account-wide
/// list, this endpoint echoes our `externalId` (camelCase) plus
/// `avgPrice`/`executions`, which is what order recovery scans need.
///
/// All fields are stringly-typed to mirror [`MbListOrdersQuery`] and keep query
/// building uniform; the caller is responsible for formatting timestamps/ids.
///
/// NOTE: the `from`/`to`/`id_from`/`status` parameter names follow the MB v4
/// per-symbol orders contract and MUST be confirmed against `swagger-3.yaml`
/// before live discovery is enabled. An unrecognized filter widens (never
/// narrows) the result set, so a wrong name cannot silently drop a real order —
/// it only costs extra rows.
#[derive(Debug, Clone, Deserialize, Serialize, Default)]
pub struct MbSymbolOrdersQuery {
    /// Comma-separated status filter (e.g. `created,working,cancelled,filled`).
    /// `None` returns every status — the terminal-inclusive default a scan
    /// relies on so a `filled`/`cancelled` order is never excluded.
    pub status: Option<String>,
    pub has_executions: Option<String>,
    pub side: Option<String>,
    /// Created-at lower bound (unix seconds), inclusive.
    pub from: Option<String>,
    /// Created-at upper bound (unix seconds), inclusive.
    pub to: Option<String>,
    /// Pagination cursor: return orders with id after this id.
    pub id_from: Option<String>,
    /// Page size (MB caps this at 100).
    pub size: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct BuyOrderResponse {
    pub symbol: String,
    pub amount_brl: String,
    pub order_id: String,
    pub status: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct MakerSellResponse {
    pub symbol: String,
    pub qty: String,
    pub best_bid: String,
    pub best_ask: String,
    pub limit_price: String,
    pub order_id: String,
    pub external_id: String,
    pub status: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct BuyLimitOrderResponse {
    pub symbol: String,
    pub qty: String,
    pub limit_price: String,
    pub order_id: String,
    pub status: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct MakerBuyResponse {
    pub symbol: String,
    pub qty: String,
    pub best_bid: String,
    pub best_ask: String,
    pub limit_price: String,
    pub order_id: String,
    pub external_id: String,
    pub status: String,
}

impl BuyQuoteResponse {
    pub fn new(symbol: &str, amount: f64, cost_brl: f64, avg_price: f64) -> Self {
        Self {
            symbol: symbol.to_uppercase(),
            amount: format!("{:.8}", amount),
            cost_brl: format!("{:.8}", cost_brl),
            avg_price_brl_per_unit: format!("{:.8}", avg_price),
        }
    }
}

impl MakerBuyResponse {
    pub fn new(
        symbol: &str,
        qty: f64,
        best_bid: f64,
        best_ask: f64,
        limit_price: f64,
        order_id: &str,
        external_id: &str,
    ) -> Self {
        Self {
            symbol: symbol.to_uppercase(),
            qty: format!("{qty:.8}"),
            best_bid: format!("{best_bid:.8}"),
            best_ask: format!("{best_ask:.8}"),
            limit_price: format!("{limit_price:.8}"),
            order_id: order_id.to_string(),
            external_id: external_id.to_string(),
            status: "created".to_string(),
        }
    }
}

impl BuyLimitOrderResponse {
    pub fn new(symbol: &str, qty: &str, limit_price: f64, order_id: &str) -> Self {
        Self {
            symbol: symbol.to_uppercase(),
            qty: qty.to_string(),
            limit_price: format!("{:.8}", limit_price),
            order_id: order_id.to_string(),
            status: "created".to_string(),
        }
    }
}

impl BuyOrderResponse {
    pub fn new(symbol: &str, amount_brl: f64, order_id: &str) -> Self {
        Self {
            symbol: symbol.to_uppercase(),
            amount_brl: format!("{:.2}", amount_brl),
            order_id: order_id.to_string(),
            status: "created".to_string(),
        }
    }
}

impl OrderBook {
    pub fn compute_buy_cost(
        &self,
        target_amount: f64,
    ) -> Result<(f64, f64), MercadoBitcoinClientError> {
        if target_amount <= 0.0 {
            return Err(MercadoBitcoinClientError::BadRequest(
                "amount must be greater than zero".to_string(),
            ));
        }

        let mut remaining = target_amount;
        let mut cost = 0.0_f64;

        for level in &self.asks {
            if remaining <= 0.0 {
                break;
            }

            let price = level.price.parse::<f64>().map_err(|_| {
                MercadoBitcoinClientError::Parse(format!("invalid price: {}", level.price))
            })?;
            let amount = level.amount.parse::<f64>().map_err(|_| {
                MercadoBitcoinClientError::Parse(format!("invalid amount: {}", level.amount))
            })?;

            if price <= 0.0 || amount <= 0.0 {
                continue;
            }

            let take = remaining.min(amount);
            cost += take * price;
            remaining -= take;
        }

        if remaining > 0.0 {
            return Err(MercadoBitcoinClientError::BadRequest(format!(
                "insufficient liquidity: missing {:.8} units",
                remaining
            )));
        }

        Ok((cost, cost / target_amount))
    }
}

pub fn compute_safe_maker_price(
    best_bid: f64,
    best_ask: f64,
    tick: f64,
) -> Result<f64, MercadoBitcoinClientError> {
    if best_bid <= 0.0 || best_ask <= 0.0 {
        return Err(MercadoBitcoinClientError::BadRequest(
            "invalid orderbook prices".to_string(),
        ));
    }

    if tick <= 0.0 {
        return Err(MercadoBitcoinClientError::BadRequest(
            "tick must be greater than zero".to_string(),
        ));
    }

    if best_bid >= best_ask {
        return Err(MercadoBitcoinClientError::BadRequest(
            "crossed orderbook".to_string(),
        ));
    }

    let mut price = best_bid + tick;

    if price >= best_ask {
        price = best_ask - tick;
    }

    if price <= best_bid {
        return Ok(best_bid);
    }

    Ok(price)
}

pub fn compute_safe_maker_sell_price(
    best_bid: f64,
    best_ask: f64,
    tick: f64,
) -> Result<f64, MercadoBitcoinClientError> {
    if best_bid <= 0.0 || best_ask <= 0.0 {
        return Err(MercadoBitcoinClientError::BadRequest(
            "invalid orderbook prices".to_string(),
        ));
    }

    if tick <= 0.0 {
        return Err(MercadoBitcoinClientError::BadRequest(
            "tick must be greater than zero".to_string(),
        ));
    }

    if best_ask <= best_bid {
        return Err(MercadoBitcoinClientError::BadRequest(
            "crossed orderbook".to_string(),
        ));
    }

    if (best_ask - best_bid) <= tick {
        return Ok(best_ask);
    }

    let price = (best_ask - tick).max(best_bid + tick);
    if price <= best_bid {
        return Err(MercadoBitcoinClientError::BadRequest(
            "cannot compute maker sell price without crossing bid".to_string(),
        ));
    }

    Ok(price)
}

#[derive(Debug, Clone, Deserialize)]
pub struct WithdrawRequest {
    pub coin: String,
    pub quantity: String,
    pub address: String,
    pub network: String,
    pub account_id: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct WithdrawResponse {
    pub withdrawal_id: String,
    pub coin: String,
    pub quantity: String,
    pub address: String,
    pub network: String,
    pub status: String,
    pub transaction_hash: Option<String>,
    pub fee: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct WithdrawRawResponse {
    #[serde(deserialize_with = "deserialize_id_as_string")]
    pub id: String,
    pub status: Option<serde_json::Value>,
    #[serde(rename = "tx")]
    pub transaction_hash: Option<String>,
    pub fee: Option<String>,
}

fn deserialize_id_as_string<'de, D: serde::Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    use serde::Deserialize;
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum IdValue {
        Int(i64),
        Str(String),
    }
    match IdValue::deserialize(d)? {
        IdValue::Int(n) => Ok(n.to_string()),
        IdValue::Str(s) => Ok(s),
    }
}

impl AssetFee {
    pub fn from_upstream(
        asset: &str,
        network_filter: Option<&str>,
        payload: Value,
    ) -> Result<Self, MercadoBitcoinClientError> {
        let normalized_asset = asset.to_uppercase();

        if let Some(items) = payload.as_array() {
            return select_from_items(&normalized_asset, network_filter, items);
        }

        if let Some(items) = payload.get("data").and_then(Value::as_array) {
            return select_from_items(&normalized_asset, network_filter, items);
        }

        if payload.is_object() {
            return parse_fee_object(&normalized_asset, network_filter, &payload);
        }

        Err(MercadoBitcoinClientError::Parse(
            "unexpected fees payload format".to_string(),
        ))
    }
}

impl OrderBook {
    pub fn from_upstream(symbol: &str, payload: Value) -> Result<Self, MercadoBitcoinClientError> {
        let normalized_symbol = symbol.trim().to_uppercase();

        let root = payload.as_object().ok_or_else(|| {
            MercadoBitcoinClientError::Parse("orderbook payload must be an object".to_string())
        })?;

        let bids_value = root.get("bids").ok_or_else(|| {
            MercadoBitcoinClientError::Parse("missing field in orderbook payload: bids".to_string())
        })?;
        let asks_value = root.get("asks").ok_or_else(|| {
            MercadoBitcoinClientError::Parse("missing field in orderbook payload: asks".to_string())
        })?;

        let bids = parse_orderbook_side(bids_value)?;
        let asks = parse_orderbook_side(asks_value)?;

        Ok(OrderBook {
            symbol: normalized_symbol,
            bids,
            asks,
        })
    }
}

fn select_from_items(
    asset: &str,
    network_filter: Option<&str>,
    items: &[Value],
) -> Result<AssetFee, MercadoBitcoinClientError> {
    let normalized_filter = network_filter.map(|n| n.to_ascii_lowercase());

    let mut parsed = Vec::with_capacity(items.len());
    for item in items {
        parsed.push(parse_fee_object(asset, network_filter, item)?);
    }

    if let Some(filter) = normalized_filter {
        parsed
            .into_iter()
            .find(|entry| entry.network.to_ascii_lowercase() == filter)
            .ok_or(MercadoBitcoinClientError::NotFound)
    } else {
        parsed
            .into_iter()
            .next()
            .ok_or_else(|| MercadoBitcoinClientError::Parse("empty fees payload".to_string()))
    }
}

fn parse_fee_object(
    asset: &str,
    network_filter: Option<&str>,
    value: &Value,
) -> Result<AssetFee, MercadoBitcoinClientError> {
    let object = value.as_object().ok_or_else(|| {
        MercadoBitcoinClientError::Parse("fee payload item must be an object".to_string())
    })?;

    let network = extract_value(object, &["network", "network_name", "blockchain"])
        .unwrap_or_else(|| network_filter.unwrap_or("unknown").to_string());

    let withdraw_minimum = extract_required(
        object,
        &[
            "withdraw_minimum",
            "withdrawal_minimum",
            "minimum_withdraw",
            "minimum_withdrawal",
        ],
        "withdraw_minimum",
    )?;

    let withdrawal_fee = extract_required(
        object,
        &["withdrawal_fee", "withdraw_fee", "fee_withdrawal", "fee"],
        "withdrawal_fee",
    )?;

    let deposit_minimum = extract_required(
        object,
        &["deposit_minimum", "minimum_deposit"],
        "deposit_minimum",
    )?;

    Ok(AssetFee {
        asset: extract_value(object, &["asset", "symbol", "currency"])
            .unwrap_or_else(|| asset.to_string()),
        network,
        withdraw_minimum,
        withdrawal_fee,
        deposit_minimum,
    })
}

fn extract_required(
    object: &serde_json::Map<String, Value>,
    keys: &[&str],
    field_name: &str,
) -> Result<String, MercadoBitcoinClientError> {
    extract_value(object, keys).ok_or_else(|| {
        MercadoBitcoinClientError::Parse(format!("missing field in fee payload: {field_name}"))
    })
}

fn extract_value(object: &serde_json::Map<String, Value>, keys: &[&str]) -> Option<String> {
    for key in keys {
        if let Some(value) = object.get(*key) {
            if let Some(text) = value.as_str() {
                return Some(text.to_string());
            }

            if value.is_number() || value.is_boolean() {
                return Some(value.to_string());
            }
        }
    }

    None
}

fn parse_orderbook_side(value: &Value) -> Result<Vec<OrderBookLevel>, MercadoBitcoinClientError> {
    let arr = value.as_array().ok_or_else(|| {
        MercadoBitcoinClientError::Parse("orderbook side must be an array".to_string())
    })?;

    let mut out = Vec::with_capacity(arr.len());
    for level in arr {
        if let Some(obj) = level.as_object() {
            let price = extract_required(obj, &["price", "px"], "price")?;
            let amount = extract_required(obj, &["amount", "qty", "quantity"], "amount")?;
            out.push(OrderBookLevel { price, amount });
            continue;
        }

        if let Some(tuple) = level.as_array() {
            if tuple.len() < 2 {
                return Err(MercadoBitcoinClientError::Parse(
                    "orderbook level array must have at least 2 elements".to_string(),
                ));
            }

            let price = tuple[0]
                .as_str()
                .map(ToString::to_string)
                .unwrap_or_else(|| tuple[0].to_string());
            let amount = tuple[1]
                .as_str()
                .map(ToString::to_string)
                .unwrap_or_else(|| tuple[1].to_string());

            out.push(OrderBookLevel { price, amount });
            continue;
        }

        return Err(MercadoBitcoinClientError::Parse(
            "orderbook level must be an object or array".to_string(),
        ));
    }

    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::{compute_safe_maker_price, compute_safe_maker_sell_price};

    #[test]
    fn compute_safe_maker_price_uses_bid_plus_tick_when_inside_spread() {
        let price = compute_safe_maker_price(5.0, 5.01, 0.001).expect("valid maker price");
        assert_eq!(price, 5.001);
    }

    #[test]
    fn compute_safe_maker_price_falls_back_to_best_bid_when_tick_exceeds_spread() {
        let price = compute_safe_maker_price(5.2891, 5.2892, 0.0002).expect("fallback to bid");
        assert_eq!(price, 5.2891);
    }

    #[test]
    fn compute_safe_maker_sell_price_improves_best_ask_by_one_tick_when_possible() {
        let price =
            compute_safe_maker_sell_price(5.20, 5.25, 0.01).expect("valid maker sell price");
        assert_eq!(price, 5.24);
    }

    #[test]
    fn compute_safe_maker_sell_price_falls_back_to_best_ask_when_spread_is_tight() {
        let price = compute_safe_maker_sell_price(5.2891, 5.2892, 0.0002).expect("fallback ask");
        assert_eq!(price, 5.2892);
    }

    #[test]
    fn compute_safe_maker_sell_price_rejects_crossed_orderbook() {
        let err =
            compute_safe_maker_sell_price(5.20, 5.20, 0.01).expect_err("crossed book must fail");
        assert!(format!("{err}").contains("crossed orderbook"));
    }

    #[test]
    fn compute_safe_maker_sell_price_rejects_non_positive_tick() {
        let err = compute_safe_maker_sell_price(5.20, 5.25, 0.0).expect_err("tick must fail");
        assert!(format!("{err}").contains("tick must be greater than zero"));
    }
}
