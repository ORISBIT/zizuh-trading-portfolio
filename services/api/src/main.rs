mod auth;
mod config;
mod error;
mod handlers;
mod quote;
mod router;
mod state;

use domain::ids::TenantId;
use sqlx::postgres::PgPoolOptions;
use tracing_subscriber::{EnvFilter, fmt};
use uuid::Uuid;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    if std::env::args().nth(1).as_deref() == Some("--demo") {
        let book = quote::demo_asks("BTC-BRL").expect("demo pair");
        let amount = "100.50".parse()?;
        let q = quote::compute_buy_quote(&book, &amount, 50)
            .map_err(|e| anyhow::anyhow!("demo failed: {e:?}"))?;
        println!("Zizuh Trading | Synthetic BTC-BRL quote");
        println!("Spend {amount} BRL at a 50 bps spread");
        println!("VWAP          {} BRL/BTC", q.mb_price.normalized());
        println!("All-in price  {} BRL/BTC", q.all_in_price.normalized());
        println!("Receive       {} BTC", q.qty.normalized());
        return Ok(());
    }

    fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let config = config::Config::from_env()?;
    let addr = config.app_addr();

    let tenant_id = TenantId::from_uuid(
        config
            .tenant_id
            .parse::<Uuid>()
            .map_err(|e| anyhow::anyhow!("invalid ZIZUH_TENANT_ID: {e}"))?,
    );

    let pool = PgPoolOptions::new()
        .max_connections(10)
        .connect(&config.database_url)
        .await?;
    tracing::info!("connected to postgres");

    // MVP runs as a single fixed tenant; ensure its row exists for FK targets.
    sqlx::query("INSERT INTO tenants (id, name) VALUES ($1, $2) ON CONFLICT (id) DO NOTHING")
        .bind(tenant_id.as_uuid())
        .bind("default-tenant")
        .execute(&pool)
        .await?;

    let state = state::AppState::new(config, pool, tenant_id);
    let app = router::build_router(state);

    let listener = tokio::net::TcpListener::bind(&addr).await?;
    tracing::info!(%addr, "zizuh-api listening");
    axum::serve(listener, app).await?;
    Ok(())
}
