//! CI-safe integration tests for the live maker → taker ladder.
//!
//! These drive the *real* [`BuyExecutor::execute`] in [`ExecutionMode::Live`]
//! against a fake Mercado Bitcoin HTTP server (`wiremock`) — no real MB, no
//! secrets, no money. They cover the money-spending orchestration in
//! `src/live.rs` that the inline unit tests can't reach (those only exercise
//! pure helpers):
//!
//!   1. `price_cap_rejects_above_quote_without_placing_an_order` — a book priced
//!      above the quote aborts the run with `PriceOutOfTolerance` and places
//!      **zero** orders.
//!   2. `happy_path_fills_in_full_at_maker_passive` — a resting maker order that
//!      fills produces exactly one capped `Fill`.
//!   3. `reprice_cancels_and_recreates_the_remainder` — a confirmed book move
//!      cancels the resting order and recreates the remainder under a new MB
//!      order id, which then fills.
//!
//! The MB client carries a hardcoded 1s rate limiter, so each HTTP call is ~1s
//! apart; `poll_secs = 0` keeps the poll loop tight. The whole file runs in
//! well under a minute.

use std::sync::atomic::{AtomicUsize, Ordering};

use domain::Money;
use domain::ids::OrderId;
use execution_engine::{BuyExecutor, EngineError, ExecutionInput, ExecutionMode, LiveConfig};
use mb_client::MercadoBitcoinClient;
use serde_json::json;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

const ACCT: &str = "TEST-ACCT";
const SYMBOL: &str = "BTC-BRL";

/// Tunables that make the ladder run fast and deterministically: no inter-poll
/// sleep, and a single confirmed book move (with no cooldown) triggers a reprice.
fn fast_cfg() -> LiveConfig {
    LiveConfig {
        poll_secs: 0,
        stage1_timeout_secs: 300,
        stage2_timeout_secs: 120,
        taker_deadline_secs: 120,
        reprice_confirm_polls: 1,
        reprice_cooldown_secs: 0,
        min_top_qty_ratio: 0.14,
        max_slippage_bps: 0.0,
    }
}

fn orders_path() -> String {
    format!("/api/v4/accounts/{ACCT}/{SYMBOL}/orders")
}

fn order_path(mb_order_id: &str) -> String {
    format!("/api/v4/accounts/{ACCT}/{SYMBOL}/orders/{mb_order_id}")
}

fn orderbook_path() -> String {
    format!("/api/v4/{SYMBOL}/orderbook")
}

/// Returns a fresh MB order id on each placement (`MB-1`, `MB-2`, …) so the
/// reprice test can recreate the remainder under a distinct id.
struct SeqOrderIds {
    next: AtomicUsize,
    ids: Vec<&'static str>,
}

impl Respond for SeqOrderIds {
    fn respond(&self, _: &Request) -> ResponseTemplate {
        let i = self.next.fetch_add(1, Ordering::SeqCst);
        let id = self.ids.get(i).copied().unwrap_or_else(|| {
            *self
                .ids
                .last()
                .expect("SeqOrderIds must have at least one id")
        });
        ResponseTemplate::new(200).set_body_json(json!({ "orderId": id }))
    }
}

/// Stub the OAuth token endpoint the client hits lazily before any authed call.
async fn mount_token(server: &MockServer) {
    Mock::given(method("POST"))
        .and(path("/oauth2/token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "access_token": "test-token",
            "token_type": "bearer",
            "expires_in": 3600
        })))
        .mount(server)
        .await;
}

/// Stub a constant order book with one fat level per side.
async fn mount_orderbook(server: &MockServer, bid: &str, ask: &str) {
    Mock::given(method("GET"))
        .and(path(orderbook_path()))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "bids": [{ "price": bid, "amount": "1.0" }],
            "asks": [{ "price": ask, "amount": "1.0" }],
        })))
        .mount(server)
        .await;
}

fn executor(server: &MockServer) -> BuyExecutor {
    let mb = MercadoBitcoinClient::new(server.uri(), "client-id", "client-secret")
        .expect("mb client builds against the mock server");
    BuyExecutor::new(ExecutionMode::Live, Some(mb))
        .with_account_id(ACCT)
        .with_live_config(fast_cfg())
}

fn input(unit_price: &str) -> ExecutionInput {
    ExecutionInput {
        order_id: OrderId::new(),
        symbol: SYMBOL.to_string(),
        qty: Money::parse("0.005").unwrap(),
        unit_price: Money::parse(unit_price).unwrap(),
        tick: 1.0,
    }
}

async fn count_requests(server: &MockServer, http_method: &str, http_path: &str) -> usize {
    server
        .received_requests()
        .await
        .expect("request recording is enabled by default")
        .iter()
        .filter(|r| r.method.as_str() == http_method && r.url.path() == http_path)
        .count()
}

/// The book is priced far above the quoted cap, so even the first (passive)
/// placement would overpay. The run must abort with `PriceOutOfTolerance`
/// *before* any order reaches MB.
#[tokio::test]
async fn price_cap_rejects_above_quote_without_placing_an_order() {
    let server = MockServer::start().await;
    mount_token(&server).await;
    // Book ~100_000; quote cap is only 50_000 → passive price (bid + tick)
    // blows past the cap.
    mount_orderbook(&server, "100000", "100010").await;
    // Deliberately do NOT mount the place-order endpoint: if the cap check were
    // skipped, the placement would 404 and surface as a different error.

    let result = executor(&server).execute(input("50000")).await;

    assert!(
        matches!(result, Err(EngineError::PriceOutOfTolerance)),
        "expected PriceOutOfTolerance, got {result:?}"
    );
    assert_eq!(
        count_requests(&server, "POST", &orders_path()).await,
        0,
        "no order may be placed when the price cap is exceeded"
    );
}

/// A resting maker order that fills on the first poll yields exactly one `Fill`
/// for the full quantity, recorded at (or below) the cap.
#[tokio::test]
async fn happy_path_fills_in_full_at_maker_passive() {
    let server = MockServer::start().await;
    mount_token(&server).await;
    // Passive limit = bid + tick = 100_001, comfortably under the 100_020 cap.
    mount_orderbook(&server, "100000", "100010").await;

    Mock::given(method("POST"))
        .and(path(orders_path()))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "orderId": "MB-1" })))
        .mount(&server)
        .await;

    // avgPrice (100_000) is deliberately *distinct* from the placed limit
    // (100_001) so the price assertion below can only pass if the fill price
    // comes from the snapshot's avgPrice, not the limit-price fallback in
    // push_fill (`avg_price.unwrap_or(limit_price)`). Still <= the 100_020 cap.
    Mock::given(method("GET"))
        .and(path(order_path("MB-1")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "status": "filled",
            "filledQty": "0.00500000",
            "avgPrice": 100000,
            "fee": "0"
        })))
        .mount(&server)
        .await;

    let fills = executor(&server)
        .execute(input("100020"))
        .await
        .expect("a fully filled maker order succeeds");

    assert_eq!(fills.len(), 1, "one MB order → one Fill");
    let fill = &fills[0];
    assert_eq!(fill.mb_order_id, "MB-1");
    assert_eq!(fill.qty.to_string(), "0.005");
    assert_eq!(
        fill.price.to_string(),
        "100000",
        "fill price must come from the snapshot avgPrice, not the placed limit"
    );
    assert!(fill.fee.is_zero());

    assert_eq!(
        count_requests(&server, "POST", &orders_path()).await,
        1,
        "exactly one placement on the happy path"
    );
}

/// The resting maker limit sits a tick above the best bid, which reads as a
/// confirmed downshift: the ladder cancels the order and recreates the
/// remainder under a new id, which then fills.
#[tokio::test]
async fn reprice_cancels_and_recreates_the_remainder() {
    let server = MockServer::start().await;
    mount_token(&server).await;
    // Constant book: passive limit = bid + tick = 100_001, under the cap. With
    // the limit one tick above the bid, detect_downshift fires every poll.
    mount_orderbook(&server, "100000", "100010").await;

    // First placement → MB-1 (will be repriced), second → MB-2 (will fill).
    Mock::given(method("POST"))
        .and(path(orders_path()))
        .respond_with(SeqOrderIds {
            next: AtomicUsize::new(0),
            ids: vec!["MB-1", "MB-2"],
        })
        .mount(&server)
        .await;

    // MB-1 is still working when first polled → triggers the reprice path.
    Mock::given(method("GET"))
        .and(path(order_path("MB-1")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "status": "working",
            "filledQty": "0",
        })))
        .mount(&server)
        .await;

    // Cancelling MB-1 succeeds.
    Mock::given(method("DELETE"))
        .and(path(order_path("MB-1")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "status": "cancel_requested",
            "orderId": "MB-1"
        })))
        .mount(&server)
        .await;

    // The recreated remainder (MB-2) fills. As in the happy path, avgPrice
    // (100_000) differs from the placed limit (100_001) so the price assertion
    // proves the fill price is read from the snapshot.
    Mock::given(method("GET"))
        .and(path(order_path("MB-2")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "status": "filled",
            "filledQty": "0.00500000",
            "avgPrice": 100000,
            "fee": "0"
        })))
        .mount(&server)
        .await;

    let fills = executor(&server)
        .execute(input("100020"))
        .await
        .expect("the recreated remainder fills");

    assert_eq!(fills.len(), 1, "only the recreated order fills");
    assert_eq!(
        fills[0].mb_order_id, "MB-2",
        "the fill comes from the recreated order, not the cancelled one"
    );
    assert_eq!(fills[0].qty.to_string(), "0.005");
    assert_eq!(
        fills[0].price.to_string(),
        "100000",
        "fill price must come from the snapshot avgPrice, not the placed limit"
    );

    assert_eq!(
        count_requests(&server, "POST", &orders_path()).await,
        2,
        "the remainder is recreated → two placements"
    );
    assert_eq!(
        count_requests(&server, "DELETE", &order_path("MB-1")).await,
        1,
        "the resting order is cancelled before recreation"
    );
}
