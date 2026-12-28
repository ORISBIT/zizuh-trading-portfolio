//! Transactional-outbox relay.
//!
//! The only component that publishes to RabbitMQ. Producers (api, executor,
//! settler) write `outbox` rows inside their own DB transaction; this service
//! drains the unpublished rows and republishes each to the `zizuh.events` topic
//! exchange, keyed by `event_type`. It marks a row `published_at` only after the
//! broker confirms the publish — at-least-once delivery, deduped downstream on
//! the AMQP `message_id` (the outbox row id).

use std::time::Duration;

use sqlx::Row;
use sqlx::postgres::PgPoolOptions;
use tracing_subscriber::{EnvFilter, fmt};
use uuid::Uuid;

/// Max rows drained per poll.
const BATCH_SIZE: i64 = 100;
/// Idle sleep when the outbox is empty.
const IDLE_SLEEP: Duration = Duration::from_millis(500);

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Configuration must be explicit. Never read a parent directory’s .env.
    fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let database_url = std::env::var("DATABASE_URL")?;
    let amqp_url = std::env::var("AMQP_URL")?;

    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&database_url)
        .await?;
    let mq = messaging::connect(&amqp_url).await?;
    messaging::declare_exchange(&mq.channel).await?;

    tracing::info!("zizuh-outbox-relay started");

    let mut shutdown = std::pin::pin!(tokio::signal::ctrl_c());
    loop {
        tokio::select! {
            _ = &mut shutdown => {
                tracing::info!("zizuh-outbox-relay shutting down");
                break;
            }
            published = drain_once(&pool, &mq.channel) => {
                match published {
                    Ok(0) => tokio::time::sleep(IDLE_SLEEP).await,
                    Ok(n) => tracing::debug!(count = n, "published outbox batch"),
                    Err(e) => {
                        tracing::error!(error = %e, "relay batch failed; backing off");
                        tokio::time::sleep(IDLE_SLEEP).await;
                    }
                }
            }
        }
    }

    Ok(())
}

/// Publish one batch of unpublished outbox rows. Returns how many were published.
async fn drain_once(pool: &sqlx::PgPool, channel: &lapin::Channel) -> anyhow::Result<usize> {
    let rows = sqlx::query(
        "SELECT id, event_type, payload::text AS payload \
         FROM outbox WHERE published_at IS NULL \
         ORDER BY created_at LIMIT $1",
    )
    .bind(BATCH_SIZE)
    .fetch_all(pool)
    .await?;

    let mut published = 0usize;
    for row in &rows {
        let id: Uuid = row.try_get("id")?;
        let event_type: String = row.try_get("event_type")?;
        let payload: String = row.try_get("payload")?;

        // Publish first; only mark published after the broker confirms. A crash
        // between confirm and UPDATE replays the row — consumers dedup on id.
        messaging::publish(channel, &event_type, &id.to_string(), payload.as_bytes()).await?;

        sqlx::query("UPDATE outbox SET published_at = now() WHERE id = $1")
            .bind(id)
            .execute(pool)
            .await?;
        published += 1;
    }

    Ok(published)
}
