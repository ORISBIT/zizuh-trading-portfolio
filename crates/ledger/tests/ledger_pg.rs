//! Integration tests for the ledger against a real Postgres.
//!
//! These run only when `DATABASE_URL` is set (e.g. `make setup` started the
//! docker-compose Postgres and migrations were applied). Without it they skip,
//! so `cargo test` stays green in environments without a database.
//!
//! Run locally:
//!   make setup     # starts Postgres + applies migrations/0001_init.sql
//!   make test-it   # runs integration tests with DATABASE_URL exported
//! or directly:
//!   DATABASE_URL=postgres://zizuh:zizuh@127.0.0.1:5432/zizuh_trading \
//!     cargo test -p ledger -- --test-threads=1

use bigdecimal::BigDecimal;
use domain::ids::{HoldId, TenantId};
use domain::money::Money;
use ledger::{Ledger, OMNIBUS_OWNER};
use sqlx::PgPool;
use uuid::Uuid;

async fn connect() -> Option<PgPool> {
    let url = std::env::var("DATABASE_URL").ok()?;
    Some(
        PgPool::connect(&url)
            .await
            .expect("connect to DATABASE_URL"),
    )
}

async fn setup() -> Option<(Ledger, TenantId)> {
    let pool = connect().await?;

    // Each test run uses a fresh tenant so runs are isolated.
    let tenant = TenantId::new();
    sqlx::query("INSERT INTO tenants (id, name) VALUES ($1, $2)")
        .bind(tenant.as_uuid())
        .bind(format!("test-{}", Uuid::now_v7()))
        .execute(&pool)
        .await
        .expect("insert tenant");

    Some((Ledger::new(pool), tenant))
}

fn money(value: &str) -> Money {
    Money::new(value.parse::<BigDecimal>().expect("valid decimal"))
}

#[tokio::test]
async fn funding_hold_and_settle_flow() {
    let Some((ledger, tenant)) = setup().await else {
        eprintln!("skipping: DATABASE_URL not set");
        return;
    };
    let user = "user-1";

    // Fund R$1000 to the user's BRL account.
    ledger
        .credit_funding(tenant, user, "BRL", &money("1000"))
        .await
        .expect("funding");
    assert_eq!(
        ledger.balance(tenant, user, "BRL").await.expect("balance"),
        money("1000")
    );

    // Place a R$600 hold -> spendable drops to R$400.
    let hold = ledger
        .place_hold(tenant, user, "BRL", &money("600"), None)
        .await
        .expect("hold");
    assert_eq!(
        ledger
            .spendable_balance(tenant, user, "BRL")
            .await
            .expect("spendable"),
        money("400")
    );

    // Settle a buy: R$600 -> 0.01 BTC via the omnibus account.
    ledger
        .settle_buy(
            tenant,
            user,
            "BRL",
            "BTC",
            &money("600"),
            &money("0.01"),
            hold,
        )
        .await
        .expect("settle");

    // User: BRL 400 left, BTC 0.01 credited.
    assert_eq!(
        ledger.balance(tenant, user, "BRL").await.expect("brl"),
        money("400")
    );
    assert_eq!(
        ledger.balance(tenant, user, "BTC").await.expect("btc"),
        money("0.01")
    );
    // Hold consumed -> spendable equals balance again.
    assert_eq!(
        ledger
            .spendable_balance(tenant, user, "BRL")
            .await
            .expect("spendable after settle"),
        money("400")
    );

    // Omnibus mirrors the exchange: +600 BRL, -0.01 BTC.
    assert_eq!(
        ledger
            .balance(tenant, OMNIBUS_OWNER, "BRL")
            .await
            .expect("omni brl"),
        money("600")
    );
    assert_eq!(
        ledger
            .balance(tenant, OMNIBUS_OWNER, "BTC")
            .await
            .expect("omni btc"),
        money("-0.01")
    );
}

#[tokio::test]
async fn hold_exceeding_spendable_is_rejected() {
    let Some((ledger, tenant)) = setup().await else {
        eprintln!("skipping: DATABASE_URL not set");
        return;
    };
    let user = "user-2";

    ledger
        .credit_funding(tenant, user, "BRL", &money("100"))
        .await
        .expect("funding");

    let err = ledger
        .place_hold(tenant, user, "BRL", &money("150"), None)
        .await
        .expect_err("should reject hold over spendable");
    assert!(matches!(err, ledger::LedgerError::InsufficientFunds));
}

#[tokio::test]
async fn released_hold_frees_spendable() {
    let Some((ledger, tenant)) = setup().await else {
        eprintln!("skipping: DATABASE_URL not set");
        return;
    };
    let user = "user-3";

    ledger
        .credit_funding(tenant, user, "BRL", &money("500"))
        .await
        .expect("funding");
    let hold = ledger
        .place_hold(tenant, user, "BRL", &money("500"), None)
        .await
        .expect("hold");
    assert_eq!(
        ledger
            .spendable_balance(tenant, user, "BRL")
            .await
            .expect("spendable"),
        money("0")
    );

    ledger.release_hold(hold).await.expect("release");
    assert_eq!(
        ledger
            .spendable_balance(tenant, user, "BRL")
            .await
            .expect("spendable after release"),
        money("500")
    );
}

/// `release_hold_tx` over a hold that matches no active row must be a **benign
/// no-op** — `Ok(false)`, not an error — and must leave the surrounding
/// transaction usable. This is exactly the reconciler's crash-rerun path: the
/// release is re-issued after the hold was already released/consumed, and a
/// poisoned transaction there would abort the atomic order-`failed` write
/// alongside it. (The active->released path is covered end-to-end by the
/// reconciler harness's `orphan_open_cancels_and_releases`.)
#[tokio::test]
async fn release_hold_tx_is_a_benign_noop_on_zero_rows() {
    let Some(pool) = connect().await else {
        eprintln!("skipping: DATABASE_URL not set");
        return;
    };
    let ledger = Ledger::new(pool.clone());

    let mut tx = pool.begin().await.expect("begin tx");
    // An unknown hold id matches no `active` row.
    let released = ledger
        .release_hold_tx(&mut tx, HoldId::from_uuid(Uuid::now_v7()))
        .await
        .expect("a 0-row release must be Ok, never Err");
    assert!(!released, "nothing matched -> Ok(false)");

    // The transaction must still be usable: a further statement succeeds and the
    // whole tx commits (a poisoned tx would fail both of these).
    let one: i32 = sqlx::query_scalar("SELECT 1")
        .fetch_one(&mut *tx)
        .await
        .expect("tx remains usable after a benign 0-row release");
    assert_eq!(one, 1);
    tx.commit().await.expect("tx commits cleanly");
}
