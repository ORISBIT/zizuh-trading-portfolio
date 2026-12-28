//! Fake-MB recovery integration harness (Phase 3).
//!
//! These drive the **real** recovery path — `fetch_candidates` →
//! [`discovery::discover_orphan_mb_orders`] → [`classify::classify`] →
//! [`recover::decide_and_act`] — against a real [`MercadoBitcoinClient`] pointed at
//! a `wiremock` server and a throwaway Postgres. No real MB, no secrets, no money.
//! They cover the gated live-money orchestration the in-`recover` unit tests can't
//! reach (those only exercise pure helpers).
//!
//! Each test self-skips when `DATABASE_URL` is unset (same convention as the
//! Phase-1 DB proofs in `main.rs`), so `cargo test` stays green without a database:
//!
//!   DATABASE_URL=postgres://zizuh:zizuh@127.0.0.1:5432/zizuh_trading \
//!     cargo test -p zizuh-reconciler -- --test-threads=1
//!
//! **Why each pass is scoped to the seeded order** rather than calling
//! `reconcile_tick`: in a shared dev DB the candidate scan would also pick up
//! unrelated `pending`/`failed` orders, and a pass with `allow_cancel` on would
//! cancel+release *them*. We therefore run the real pass body over exactly the one
//! candidate we seeded — still real discovery (real MB HTTP), real classification,
//! real mutation — but isolated to our own row.
//!
//! The MB client carries a hardcoded 1s rate limiter, so each HTTP call is ~1s
//! apart; every test makes at most a token + list + one cancel, so the whole file
//! runs in well under a minute under `--test-threads=1`.

use serde_json::{Value, json};
use sqlx::{PgPool, Row};
use uuid::Uuid;
use wiremock::matchers::{method, path, query_param, query_param_is_missing};
use wiremock::{Mock, MockServer, ResponseTemplate};

use ledger::Ledger;
use mb_client::MercadoBitcoinClient;

use crate::classify::{self, Classification};
use crate::config::{self, ReconcilerConfig};
use crate::discovery::{self, Candidate};
use crate::recover::{self, ActionOutcome};

const ACCT: &str = "TEST-ACCT";
const SYMBOL: &str = "BTC-BRL";

// --- fake MB server ---------------------------------------------------------

fn list_path() -> String {
    format!("/api/v4/accounts/{ACCT}/{SYMBOL}/orders")
}

fn cancel_path(mb_order_id: &str) -> String {
    format!("/api/v4/accounts/{ACCT}/{SYMBOL}/orders/{mb_order_id}")
}

/// Stub the OAuth token endpoint the client hits lazily before its first authed
/// call.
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

/// Stub the per-symbol order list as a single page whose body is `orders` (a JSON
/// array). The path matcher ignores the query string, so this serves whatever
/// `from`/`to`/`size` window discovery asks for.
async fn mount_list(server: &MockServer, orders: Value) {
    Mock::given(method("GET"))
        .and(path(list_path()))
        .respond_with(ResponseTemplate::new(200).set_body_json(orders))
        .mount(server)
        .await;
}

/// Stub one page of the per-symbol list keyed on the `id_from` cursor: `None`
/// matches the first request (no cursor), `Some(c)` matches the follow-up page.
/// Mutually exclusive matchers, so the two pages never collide.
async fn mount_list_page(server: &MockServer, id_from: Option<&str>, orders: Value) {
    let mut mock = Mock::given(method("GET")).and(path(list_path()));
    mock = match id_from {
        Some(cursor) => mock.and(query_param("id_from", cursor)),
        None => mock.and(query_param_is_missing("id_from")),
    };
    mock.respond_with(ResponseTemplate::new(200).set_body_json(orders))
        .mount(server)
        .await;
}

/// Stub the targeted cancel (`DELETE …/orders/{id}`) with a status + body.
async fn mount_cancel(server: &MockServer, mb_order_id: &str, status: u16, body: Value) {
    Mock::given(method("DELETE"))
        .and(path(cancel_path(mb_order_id)))
        .respond_with(ResponseTemplate::new(status).set_body_json(body))
        .mount(server)
        .await;
}

fn mb_client(server: &MockServer) -> MercadoBitcoinClient {
    MercadoBitcoinClient::new(server.uri(), "client-id", "client-secret")
        .expect("mb client builds against the mock server")
}

/// A camelCase MB order object (per-symbol list / `get_order` spelling).
fn order_camel(mb_id: &str, external_id: &str, status: &str, filled: f64, avg_price: f64) -> Value {
    json!({
        "id": mb_id,
        "externalId": external_id,
        "status": status,
        "filledQty": filled,
        "avgPrice": avg_price,
        "fee": 0
    })
}

/// The same order in the snake_case spelling MB uses on the account-wide list.
fn order_snake(mb_id: &str, external_id: &str, status: &str, filled: f64, avg_price: f64) -> Value {
    json!({
        "id": mb_id,
        "external_id": external_id,
        "status": status,
        "filled_qty": filled,
        "avg_price": avg_price,
        "fee": 0
    })
}

/// Count the cancel (`DELETE`) requests the fake server received. The list uses
/// `GET` and a path without a trailing id, so a method filter cleanly isolates
/// cancels.
async fn count_deletes(server: &MockServer) -> usize {
    server
        .received_requests()
        .await
        .expect("request recording is enabled by default")
        .iter()
        .filter(|r| r.method.as_str() == "DELETE")
        .count()
}

// --- throwaway Postgres -----------------------------------------------------

async fn pool() -> Option<PgPool> {
    let url = std::env::var("DATABASE_URL").ok()?;
    match PgPool::connect(&url).await {
        Ok(p) => Some(p),
        Err(e) => {
            eprintln!("skipping reconciler recovery harness (cannot connect): {e}");
            None
        }
    }
}

/// Seed a fresh tenant + account + active quote + `pending` order + active hold,
/// aged `age_secs` into the past. Every id is unique per call, so runs never
/// collide in a shared DB. Returns the order id. (Mirrors the seed in `main.rs`'s
/// Phase-1 test module; kept local so the harness stays self-contained.)
async fn seed_orphan(pool: &PgPool, age_secs: i64) -> Uuid {
    let tenant = Uuid::now_v7();
    let account = Uuid::now_v7();
    let quote = Uuid::now_v7();
    let order = Uuid::now_v7();
    let hold = Uuid::now_v7();

    sqlx::query("INSERT INTO tenants (id, name) VALUES ($1, $2)")
        .bind(tenant)
        .bind(format!("recon-{tenant}"))
        .execute(pool)
        .await
        .expect("insert tenant");

    sqlx::query(
        "INSERT INTO accounts (id, tenant_id, owner, asset, balance) \
         VALUES ($1, $2, $3, 'BRL', 0)",
    )
    .bind(account)
    .bind(tenant)
    .bind(format!("OMNIBUS-{account}"))
    .execute(pool)
    .await
    .expect("insert account");

    sqlx::query(
        "INSERT INTO quotes \
         (id, tenant_id, symbol, qty, mb_price, spread_bps, all_in_price, amount_brl, expires_at) \
         VALUES ($1, $2, 'BTC-BRL', 0.005, 100000, 50, 100500, 502.5, now() + interval '1 hour')",
    )
    .bind(quote)
    .bind(tenant)
    .execute(pool)
    .await
    .expect("insert quote");

    sqlx::query(
        "INSERT INTO orders \
         (id, tenant_id, quote_id, symbol, status, amount_brl, qty, idempotency_key, created_at, updated_at) \
         VALUES ($1, $2, $3, 'BTC-BRL', 'pending', 502.5, 0.005, $4, \
                 now() - make_interval(secs => $5), now() - make_interval(secs => $5))",
    )
    .bind(order)
    .bind(tenant)
    .bind(quote)
    .bind(format!("idem-{order}"))
    .bind(age_secs as f64)
    .execute(pool)
    .await
    .expect("insert order");

    sqlx::query(
        "INSERT INTO holds (id, tenant_id, account_id, order_id, amount, status) \
         VALUES ($1, $2, $3, $4, 502.5, 'active')",
    )
    .bind(hold)
    .bind(tenant)
    .bind(account)
    .bind(order)
    .execute(pool)
    .await
    .expect("insert hold");

    order
}

async fn order_status(pool: &PgPool, id: Uuid) -> String {
    sqlx::query_scalar::<_, String>("SELECT status FROM orders WHERE id = $1")
        .bind(id)
        .fetch_one(pool)
        .await
        .expect("order status")
}

async fn hold_status(pool: &PgPool, order_id: Uuid) -> String {
    sqlx::query_scalar::<_, String>("SELECT status FROM holds WHERE order_id = $1")
        .bind(order_id)
        .fetch_one(pool)
        .await
        .expect("hold status")
}

/// `(mb_order_id, price, qty, fee)` for each fill of an order, prices cast to
/// `f64` so assertions ignore the column's NUMERIC scale.
async fn fill_rows(pool: &PgPool, order_id: Uuid) -> Vec<(String, f64, f64, f64)> {
    sqlx::query(
        "SELECT mb_order_id, price::float8 AS price, qty::float8 AS qty, fee::float8 AS fee \
         FROM fills WHERE order_id = $1 ORDER BY mb_order_id",
    )
    .bind(order_id)
    .fetch_all(pool)
    .await
    .expect("fills")
    .iter()
    .map(|r| {
        (
            r.get::<String, _>("mb_order_id"),
            r.get::<f64, _>("price"),
            r.get::<f64, _>("qty"),
            r.get::<f64, _>("fee"),
        )
    })
    .collect()
}

/// The `event_type` of the outbox row with `id`, if any (the settle id is
/// deterministic, so this scopes cleanly to our order).
async fn outbox_event_type(pool: &PgPool, id: Uuid) -> Option<String> {
    sqlx::query_scalar::<_, String>("SELECT event_type FROM outbox WHERE id = $1")
        .bind(id)
        .fetch_optional(pool)
        .await
        .expect("outbox lookup")
}

// --- harness config + the scoped real pass ----------------------------------

/// Base config at the production orphan-age floor, big batch, with the three
/// safety switches set explicitly per test.
fn recon_cfg(dry_run: bool, allow_cancel: bool, allow_settle: bool) -> ReconcilerConfig {
    ReconcilerConfig {
        database_url: String::new(),
        poll_secs: 300,
        orphan_age_secs: config::MIN_ORPHAN_AGE_SECS,
        batch: 10_000,
        dry_run,
        allow_cancel,
        allow_settle,
        scan_page_size: 100,
        max_scan_pages: 50,
        scan_margin_secs: 60,
        scan_window_secs: 1800,
        // The delivery sweep is exercised by the dedicated tests in `main`; this
        // MB-recovery harness leaves it at its production defaults.
        check_deliveries: true,
        delivery_claim_grace_secs: 300,
        delivery_broadcast_deadline_secs: 1800,
        delivery_batch: 100,
    }
}

/// The deterministic `externalId` the live ladder would stamp on the first MB
/// order for `order`.
fn external_id(order: Uuid) -> String {
    format!("{}s0-c0", discovery::external_id_prefix(order))
}

/// Fetch the seeded order as a real [`Candidate`] (exercising `fetch_candidates`),
/// then run the real discovery + classify + dispatch over just that one candidate.
/// Returns `(classification, action, scan_complete)`.
async fn run_recovery_for(
    pool: &PgPool,
    ledger: &Ledger,
    mb: &MercadoBitcoinClient,
    cfg: &ReconcilerConfig,
    order: Uuid,
) -> (Classification, ActionOutcome, bool) {
    let cand = candidate_for(pool, cfg, order).await;
    let outcome = discovery::discover_orphan_mb_orders(mb, ACCT, &cand, cfg)
        .await
        .expect("discover orphan MB orders");
    let classification = classify::classify(cand.ordered_qty, &outcome.views);
    let action = recover::decide_and_act(
        pool,
        ledger,
        Some(mb),
        ACCT,
        &cand,
        &outcome.views,
        classification,
        outcome.complete,
        cfg,
    )
    .await;
    (classification, action, outcome.complete)
}

async fn candidate_for(pool: &PgPool, cfg: &ReconcilerConfig, order: Uuid) -> Candidate {
    crate::fetch_candidates(pool, cfg)
        .await
        .expect("fetch candidates")
        .into_iter()
        .find(|c| c.id == order)
        .expect("seeded order must be a candidate")
}

// --- recover-forward (ORPHAN_FILLED → ALLOW_SETTLE) -------------------------

/// A full fill MB executed that our DB missed, with the settle flag armed:
/// fills recorded, order marked `filled`, settle enqueued — and the hold left
/// **active** for the settler to consume. No cancel is ever issued.
#[tokio::test]
async fn orphan_filled_recovers_forward() {
    let Some(pool) = pool().await else {
        eprintln!("DATABASE_URL unset; skipping orphan_filled_recovers_forward");
        return;
    };
    let server = MockServer::start().await;
    mount_token(&server).await;
    let order = seed_orphan(&pool, config::MIN_ORPHAN_AGE_SECS + 100).await;
    mount_list(
        &server,
        json!([order_camel(
            "MB-FILL-1",
            &external_id(order),
            "filled",
            0.005,
            100000.0
        )]),
    )
    .await;

    let mb = mb_client(&server);
    let ledger = Ledger::new(pool.clone());
    let cfg = recon_cfg(false, false, true); // dry-run off, ALLOW_SETTLE on

    let (class, action, complete) = run_recovery_for(&pool, &ledger, &mb, &cfg, order).await;

    assert_eq!(class, Classification::OrphanFilled);
    assert!(complete, "single short page is a complete scan");
    assert_eq!(action, ActionOutcome::Recovered);

    assert_eq!(order_status(&pool, order).await, "filled");
    assert_eq!(
        hold_status(&pool, order).await,
        "active",
        "recover-forward hands the hold to the settler; it must NOT release it"
    );

    let fills = fill_rows(&pool, order).await;
    assert_eq!(fills.len(), 1, "exactly one fill recorded");
    assert_eq!(fills[0].0, "MB-FILL-1");
    assert!(
        (fills[0].1 - 100000.0).abs() < 1e-6,
        "fill price = avgPrice"
    );
    assert!((fills[0].2 - 0.005).abs() < 1e-9, "fill qty = filledQty");

    assert_eq!(
        outbox_event_type(&pool, recover::settle_message_id(order))
            .await
            .as_deref(),
        Some("order.settle.v1"),
        "settle enqueued under the deterministic message id"
    );

    assert_eq!(
        count_deletes(&server).await,
        0,
        "recover-forward never cancels"
    );
}

/// The account-wide snake_case spelling (`external_id`/`filled_qty`/`avg_price`)
/// still matches and recovers — discovery reads both casings.
#[tokio::test]
async fn orphan_filled_snake_case_external_id_still_recovers() {
    let Some(pool) = pool().await else {
        eprintln!("DATABASE_URL unset; skipping snake_case recover test");
        return;
    };
    let server = MockServer::start().await;
    mount_token(&server).await;
    let order = seed_orphan(&pool, config::MIN_ORPHAN_AGE_SECS + 100).await;
    mount_list(
        &server,
        json!([order_snake(
            "MB-SNAKE-1",
            &external_id(order),
            "filled",
            0.005,
            100000.0
        )]),
    )
    .await;

    let mb = mb_client(&server);
    let ledger = Ledger::new(pool.clone());
    let cfg = recon_cfg(false, false, true);

    let (class, action, _) = run_recovery_for(&pool, &ledger, &mb, &cfg, order).await;

    assert_eq!(class, Classification::OrphanFilled);
    assert_eq!(action, ActionOutcome::Recovered);
    let fills = fill_rows(&pool, order).await;
    assert_eq!(fills.len(), 1);
    assert_eq!(fills[0].0, "MB-SNAKE-1");
}

/// Applying recover-forward twice over the *same* captured candidate leaves
/// exactly one fill + one outbox row (the `ON CONFLICT` / status-guard idempotency
/// the crash-window proof relies on), and the now-`filled` order drops out of
/// candidacy on a fresh scan.
#[tokio::test]
async fn recover_forward_is_idempotent() {
    let Some(pool) = pool().await else {
        eprintln!("DATABASE_URL unset; skipping idempotency test");
        return;
    };
    let server = MockServer::start().await;
    mount_token(&server).await;
    let order = seed_orphan(&pool, config::MIN_ORPHAN_AGE_SECS + 100).await;
    mount_list(
        &server,
        json!([order_camel(
            "MB-IDEM-1",
            &external_id(order),
            "filled",
            0.005,
            100000.0
        )]),
    )
    .await;

    let mb = mb_client(&server);
    let ledger = Ledger::new(pool.clone());
    let cfg = recon_cfg(false, false, true);

    // Capture the candidate + discovered views ONCE (as a crash-rerun would, with
    // the order still `pending`), then dispatch twice over them.
    let cand = candidate_for(&pool, &cfg, order).await;
    let outcome = discovery::discover_orphan_mb_orders(&mb, ACCT, &cand, &cfg)
        .await
        .expect("discover");
    let class = classify::classify(cand.ordered_qty, &outcome.views);
    assert_eq!(class, Classification::OrphanFilled);

    let dispatch = || {
        recover::decide_and_act(
            &pool,
            &ledger,
            Some(&mb),
            ACCT,
            &cand,
            &outcome.views,
            class,
            outcome.complete,
            &cfg,
        )
    };
    let first = dispatch().await;
    let second = dispatch().await;

    assert_eq!(first, ActionOutcome::Recovered);
    assert_eq!(
        second,
        ActionOutcome::Recovered,
        "second apply is a no-op write but the tx still commits cleanly"
    );

    assert_eq!(
        fill_rows(&pool, order).await.len(),
        1,
        "ON CONFLICT (order_id, mb_order_id) keeps exactly one fill"
    );
    assert!(
        outbox_event_type(&pool, recover::settle_message_id(order))
            .await
            .is_some(),
        "exactly one settle outbox row (deterministic id, ON CONFLICT)"
    );

    let still_candidate = crate::fetch_candidates(&pool, &cfg)
        .await
        .expect("rescan")
        .iter()
        .any(|c| c.id == order);
    assert!(
        !still_candidate,
        "a `filled` order is no longer a reconcile candidate"
    );
}

// --- cancel / release (ORPHAN_OPEN / ORPHAN_NONE → ALLOW_CANCEL) ------------

/// A resting MB order with the cancel flag armed: cancel issued, then hold
/// released + order `failed` in one atomic step.
#[tokio::test]
async fn orphan_open_cancels_and_releases() {
    let Some(pool) = pool().await else {
        eprintln!("DATABASE_URL unset; skipping orphan_open cancel test");
        return;
    };
    let server = MockServer::start().await;
    mount_token(&server).await;
    let order = seed_orphan(&pool, config::MIN_ORPHAN_AGE_SECS + 100).await;
    mount_list(
        &server,
        json!([order_camel(
            "MB-OPEN-1",
            &external_id(order),
            "working",
            0.0,
            0.0
        )]),
    )
    .await;
    mount_cancel(&server, "MB-OPEN-1", 200, json!({ "status": "cancelled" })).await;

    let mb = mb_client(&server);
    let ledger = Ledger::new(pool.clone());
    let cfg = recon_cfg(false, true, false); // ALLOW_CANCEL on

    let (class, action, _) = run_recovery_for(&pool, &ledger, &mb, &cfg, order).await;

    assert_eq!(class, Classification::OrphanOpen);
    assert_eq!(action, ActionOutcome::Cancelled);
    assert_eq!(
        count_deletes(&server).await,
        1,
        "the resting order is cancelled"
    );
    assert_eq!(order_status(&pool, order).await, "failed");
    assert_eq!(hold_status(&pool, order).await, "released");
}

/// `OrphanNone` (MB has nothing matching) releases directly — no cancel HTTP at
/// all — and still fails the order + releases the hold.
#[tokio::test]
async fn orphan_none_releases_without_cancel() {
    let Some(pool) = pool().await else {
        eprintln!("DATABASE_URL unset; skipping orphan_none release test");
        return;
    };
    let server = MockServer::start().await;
    mount_token(&server).await;
    let order = seed_orphan(&pool, config::MIN_ORPHAN_AGE_SECS + 100).await;
    mount_list(&server, json!([])).await; // empty window → nothing matched

    let mb = mb_client(&server);
    let ledger = Ledger::new(pool.clone());
    let cfg = recon_cfg(false, true, false);

    let (class, action, _) = run_recovery_for(&pool, &ledger, &mb, &cfg, order).await;

    assert_eq!(class, Classification::OrphanNone);
    assert_eq!(action, ActionOutcome::Cancelled);
    assert_eq!(
        count_deletes(&server).await,
        0,
        "nothing resting → no cancel is issued"
    );
    assert_eq!(order_status(&pool, order).await, "failed");
    assert_eq!(hold_status(&pool, order).await, "released");
}

/// A `400 INVALID_STATUS` cancel means the order is already inactive — benign, so
/// the release still proceeds.
#[tokio::test]
async fn benign_invalid_status_cancel_still_releases() {
    let Some(pool) = pool().await else {
        eprintln!("DATABASE_URL unset; skipping benign INVALID_STATUS test");
        return;
    };
    let server = MockServer::start().await;
    mount_token(&server).await;
    let order = seed_orphan(&pool, config::MIN_ORPHAN_AGE_SECS + 100).await;
    mount_list(
        &server,
        json!([order_camel(
            "MB-OPEN-1",
            &external_id(order),
            "working",
            0.0,
            0.0
        )]),
    )
    .await;
    mount_cancel(
        &server,
        "MB-OPEN-1",
        400,
        json!({ "code": "ORDER_INVALID_STATUS" }),
    )
    .await;

    let mb = mb_client(&server);
    let ledger = Ledger::new(pool.clone());
    let cfg = recon_cfg(false, true, false);

    let (_, action, _) = run_recovery_for(&pool, &ledger, &mb, &cfg, order).await;

    assert_eq!(action, ActionOutcome::Cancelled);
    assert_eq!(count_deletes(&server).await, 1);
    assert_eq!(order_status(&pool, order).await, "failed");
    assert_eq!(hold_status(&pool, order).await, "released");
}

/// A `404` cancel means the order is gone — benign, so the release still proceeds.
#[tokio::test]
async fn benign_404_cancel_still_releases() {
    let Some(pool) = pool().await else {
        eprintln!("DATABASE_URL unset; skipping benign 404 test");
        return;
    };
    let server = MockServer::start().await;
    mount_token(&server).await;
    let order = seed_orphan(&pool, config::MIN_ORPHAN_AGE_SECS + 100).await;
    mount_list(
        &server,
        json!([order_camel(
            "MB-OPEN-1",
            &external_id(order),
            "working",
            0.0,
            0.0
        )]),
    )
    .await;
    mount_cancel(&server, "MB-OPEN-1", 404, json!({ "code": "NOT_FOUND" })).await;

    let mb = mb_client(&server);
    let ledger = Ledger::new(pool.clone());
    let cfg = recon_cfg(false, true, false);

    let (_, action, _) = run_recovery_for(&pool, &ledger, &mb, &cfg, order).await;

    assert_eq!(action, ActionOutcome::Cancelled);
    assert_eq!(order_status(&pool, order).await, "failed");
    assert_eq!(hold_status(&pool, order).await, "released");
}

/// A hard cancel error (`500`, retried once → still `500`) leaves the order's true
/// state unknown: the hold stays **active**, the order stays `pending`, and the
/// action escalates. The next pass retries.
#[tokio::test]
async fn hard_cancel_error_leaves_hold_active() {
    let Some(pool) = pool().await else {
        eprintln!("DATABASE_URL unset; skipping hard cancel error test");
        return;
    };
    let server = MockServer::start().await;
    mount_token(&server).await;
    let order = seed_orphan(&pool, config::MIN_ORPHAN_AGE_SECS + 100).await;
    mount_list(
        &server,
        json!([order_camel(
            "MB-OPEN-1",
            &external_id(order),
            "working",
            0.0,
            0.0
        )]),
    )
    .await;
    mount_cancel(&server, "MB-OPEN-1", 500, json!({ "error": "boom" })).await;

    let mb = mb_client(&server);
    let ledger = Ledger::new(pool.clone());
    let cfg = recon_cfg(false, true, false);

    let (class, action, _) = run_recovery_for(&pool, &ledger, &mb, &cfg, order).await;

    assert_eq!(class, Classification::OrphanOpen);
    assert_eq!(action, ActionOutcome::Escalated);
    assert_eq!(
        count_deletes(&server).await,
        2,
        "5xx is retried once before giving up"
    );
    assert_eq!(
        order_status(&pool, order).await,
        "pending",
        "order untouched while MB state is unknown"
    );
    assert_eq!(
        hold_status(&pool, order).await,
        "active",
        "hold is never released on an unconfirmed cancel"
    );
}

// --- completeness + pagination ---------------------------------------------

/// A truncated scan (page cap hit on a full page) withholds **all** mutation even
/// with `ALLOW_SETTLE` armed and a full fill matched — a hidden fill could lurk
/// beyond the cap. Downgrades to alert-only.
#[tokio::test]
async fn truncated_scan_withholds_mutation() {
    let Some(pool) = pool().await else {
        eprintln!("DATABASE_URL unset; skipping truncated scan test");
        return;
    };
    let server = MockServer::start().await;
    mount_token(&server).await;
    let order = seed_orphan(&pool, config::MIN_ORPHAN_AGE_SECS + 100).await;
    // A full page (size 2, advancing cursor) so the loop wants another page but
    // hits the cap → `complete = false`.
    let other = format!("ord-{}-s0-c0", Uuid::now_v7());
    mount_list(
        &server,
        json!([
            order_camel("MB-T1", &external_id(order), "filled", 0.005, 100000.0),
            order_camel("MB-T2", &other, "working", 0.0, 0.0),
        ]),
    )
    .await;

    let mb = mb_client(&server);
    let ledger = Ledger::new(pool.clone());
    let mut cfg = recon_cfg(false, false, true); // ALLOW_SETTLE on — must NOT save it
    cfg.scan_page_size = 2;
    cfg.max_scan_pages = 1;

    let (class, action, complete) = run_recovery_for(&pool, &ledger, &mb, &cfg, order).await;

    assert_eq!(class, Classification::OrphanFilled);
    assert!(!complete, "page cap on a full page truncates the scan");
    assert_eq!(
        action,
        ActionOutcome::Alerted,
        "an incomplete scan can never mutate"
    );
    assert_eq!(order_status(&pool, order).await, "pending");
    assert_eq!(hold_status(&pool, order).await, "active");
    assert!(fill_rows(&pool, order).await.is_empty(), "no fills");
    assert!(
        outbox_event_type(&pool, recover::settle_message_id(order))
            .await
            .is_none(),
        "no settle enqueued"
    );
}

/// Pagination actually advances the `id_from` cursor: the matched order lives on
/// page 2, reached only by exhausting a full page 1. A short page 2 ends the scan
/// `complete`, and recover-forward runs.
#[tokio::test]
async fn pagination_exhaustion_finds_order_on_second_page() {
    let Some(pool) = pool().await else {
        eprintln!("DATABASE_URL unset; skipping pagination test");
        return;
    };
    let server = MockServer::start().await;
    mount_token(&server).await;
    let order = seed_orphan(&pool, config::MIN_ORPHAN_AGE_SECS + 100).await;

    let o1 = format!("ord-{}-s0-c0", Uuid::now_v7());
    let o2 = format!("ord-{}-s0-c0", Uuid::now_v7());
    // Page 1: a full page of other orders; the cursor advances to MB-P2.
    mount_list_page(
        &server,
        None,
        json!([
            order_camel("MB-P1", &o1, "filled", 0.001, 100000.0),
            order_camel("MB-P2", &o2, "filled", 0.001, 100000.0),
        ]),
    )
    .await;
    // Page 2 (id_from=MB-P2): our order, on a short page → scan complete.
    mount_list_page(
        &server,
        Some("MB-P2"),
        json!([order_camel(
            "MB-P3",
            &external_id(order),
            "filled",
            0.005,
            100000.0
        )]),
    )
    .await;

    let mb = mb_client(&server);
    let ledger = Ledger::new(pool.clone());
    let mut cfg = recon_cfg(false, false, true);
    cfg.scan_page_size = 2;

    let (class, action, complete) = run_recovery_for(&pool, &ledger, &mb, &cfg, order).await;

    assert_eq!(class, Classification::OrphanFilled);
    assert!(complete, "a short final page is a complete scan");
    assert_eq!(action, ActionOutcome::Recovered);
    let fills = fill_rows(&pool, order).await;
    assert_eq!(fills.len(), 1);
    assert_eq!(fills[0].0, "MB-P3", "the fill came from page 2");
}

/// A full page that fails to advance (page 2 re-returns page 1's rows — every id
/// a duplicate) is a **truncation**, not a clean end-of-window: the cursor never
/// moved, so a real fill could lurk unread past it. Even with `ALLOW_SETTLE`
/// armed and a full fill matched on page 1, an all-duplicate full page 2 must set
/// `complete = false` and downgrade to alert-only. This is the exact failure MB
/// would exhibit if it ignored/mis-honoured `id_from` (its paging contract is
/// still unconfirmed against swagger-3.yaml).
#[tokio::test]
async fn duplicate_full_page_marks_scan_incomplete() {
    let Some(pool) = pool().await else {
        eprintln!("DATABASE_URL unset; skipping duplicate-page truncation test");
        return;
    };
    let server = MockServer::start().await;
    mount_token(&server).await;
    let order = seed_orphan(&pool, config::MIN_ORPHAN_AGE_SECS + 100).await;

    let other = format!("ord-{}-s0-c0", Uuid::now_v7());
    // A full page (size 2) whose cursor advances to MB-D2.
    let page = json!([
        order_camel("MB-D1", &external_id(order), "filled", 0.005, 100000.0),
        order_camel("MB-D2", &other, "working", 0.0, 0.0),
    ]);
    // Page 1 (no cursor) and page 2 (id_from=MB-D2) return the SAME rows: page 2
    // is a full page of pure duplicates, so the cursor cannot advance.
    mount_list_page(&server, None, page.clone()).await;
    mount_list_page(&server, Some("MB-D2"), page).await;

    let mb = mb_client(&server);
    let ledger = Ledger::new(pool.clone());
    let mut cfg = recon_cfg(false, false, true); // ALLOW_SETTLE on — must NOT save it
    cfg.scan_page_size = 2;
    cfg.max_scan_pages = 50; // high: this must truncate via the cursor, not the cap

    let (class, action, complete) = run_recovery_for(&pool, &ledger, &mb, &cfg, order).await;

    assert_eq!(class, Classification::OrphanFilled);
    assert!(
        !complete,
        "a full all-duplicate page cannot advance the cursor → incomplete scan"
    );
    assert_eq!(
        action,
        ActionOutcome::Alerted,
        "an incomplete scan can never mutate, even on a matched fill"
    );
    assert_eq!(order_status(&pool, order).await, "pending");
    assert_eq!(hold_status(&pool, order).await, "active");
    assert!(fill_rows(&pool, order).await.is_empty(), "no fills");
    assert!(
        outbox_event_type(&pool, recover::settle_message_id(order))
            .await
            .is_none(),
        "no settle enqueued"
    );
}

// --- flag-off (DRY_RUN=false but capability off) ----------------------------

/// `DRY_RUN=false` but `ALLOW_SETTLE` off: a full fill still only alerts. The
/// master switch being armed alone mutates nothing.
#[tokio::test]
async fn flag_off_orphan_filled_alerts_only() {
    let Some(pool) = pool().await else {
        eprintln!("DATABASE_URL unset; skipping settle-flag-off test");
        return;
    };
    let server = MockServer::start().await;
    mount_token(&server).await;
    let order = seed_orphan(&pool, config::MIN_ORPHAN_AGE_SECS + 100).await;
    mount_list(
        &server,
        json!([order_camel(
            "MB-FILL-1",
            &external_id(order),
            "filled",
            0.005,
            100000.0
        )]),
    )
    .await;

    let mb = mb_client(&server);
    let ledger = Ledger::new(pool.clone());
    let cfg = recon_cfg(false, false, false); // dry-run off, ALLOW_SETTLE off

    let (class, action, _) = run_recovery_for(&pool, &ledger, &mb, &cfg, order).await;

    assert_eq!(class, Classification::OrphanFilled);
    assert_eq!(action, ActionOutcome::Alerted);
    assert_eq!(order_status(&pool, order).await, "pending");
    assert_eq!(hold_status(&pool, order).await, "active");
    assert!(fill_rows(&pool, order).await.is_empty());
    assert!(
        outbox_event_type(&pool, recover::settle_message_id(order))
            .await
            .is_none()
    );
}

/// `DRY_RUN=false` but `ALLOW_CANCEL` off: a resting order is never cancelled and
/// the hold is never released.
#[tokio::test]
async fn flag_off_orphan_open_does_not_cancel() {
    let Some(pool) = pool().await else {
        eprintln!("DATABASE_URL unset; skipping cancel-flag-off test");
        return;
    };
    let server = MockServer::start().await;
    mount_token(&server).await;
    let order = seed_orphan(&pool, config::MIN_ORPHAN_AGE_SECS + 100).await;
    mount_list(
        &server,
        json!([order_camel(
            "MB-OPEN-1",
            &external_id(order),
            "working",
            0.0,
            0.0
        )]),
    )
    .await;
    // Deliberately mount NO cancel endpoint: a stray cancel would 404 and surface.

    let mb = mb_client(&server);
    let ledger = Ledger::new(pool.clone());
    let cfg = recon_cfg(false, false, false); // dry-run off, ALLOW_CANCEL off

    let (class, action, _) = run_recovery_for(&pool, &ledger, &mb, &cfg, order).await;

    assert_eq!(class, Classification::OrphanOpen);
    assert_eq!(action, ActionOutcome::Alerted);
    assert_eq!(
        count_deletes(&server).await,
        0,
        "no cancel without the flag"
    );
    assert_eq!(order_status(&pool, order).await, "pending");
    assert_eq!(hold_status(&pool, order).await, "active");
}
