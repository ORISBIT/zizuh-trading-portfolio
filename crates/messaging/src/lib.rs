//! Thin RabbitMQ helpers shared by the saga services.
//!
//! Topology: a single durable topic exchange [`EVENTS_EXCHANGE`]. Every domain
//! event is published with its `event_type` as the routing key (e.g.
//! `order.execute.v1`); consumers bind a durable queue to the routing keys they
//! care about. The transactional outbox is the source of truth — producers write
//! `outbox` rows in their own DB transaction and the `outbox-relay` is the only
//! component that publishes here.

use lapin::options::{
    BasicConsumeOptions, BasicPublishOptions, ConfirmSelectOptions, ExchangeDeclareOptions,
    QueueBindOptions, QueueDeclareOptions,
};
use lapin::types::FieldTable;
use lapin::{BasicProperties, Channel, Connection, ConnectionProperties, Consumer, ExchangeKind};
use thiserror::Error;

/// Durable topic exchange carrying every domain event.
pub const EVENTS_EXCHANGE: &str = "zizuh.events";

#[derive(Debug, Error)]
pub enum MessagingError {
    #[error("amqp error: {0}")]
    Amqp(#[from] lapin::Error),
    #[error("publish was nacked by the broker")]
    PublishNacked,
}

/// An open AMQP connection plus a confirm-enabled channel.
///
/// The connection is held so it stays open for the lifetime of the channel;
/// keep this value alive for as long as the service runs.
pub struct Mq {
    _connection: Connection,
    pub channel: Channel,
}

/// Connect, open a channel, and switch it into publisher-confirm mode.
pub async fn connect(amqp_url: &str) -> Result<Mq, MessagingError> {
    let connection = Connection::connect(amqp_url, ConnectionProperties::default()).await?;
    let channel = connection.create_channel().await?;
    channel
        .confirm_select(ConfirmSelectOptions::default())
        .await?;
    Ok(Mq {
        _connection: connection,
        channel,
    })
}

/// Declare the shared topic exchange (idempotent).
pub async fn declare_exchange(channel: &Channel) -> Result<(), MessagingError> {
    channel
        .exchange_declare(
            EVENTS_EXCHANGE,
            ExchangeKind::Topic,
            ExchangeDeclareOptions {
                durable: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await?;
    Ok(())
}

/// Declare a durable queue, bind it to the exchange on `routing_key`, and start
/// a manual-ack consumer. Also ensures the exchange exists.
pub async fn declare_consumer(
    channel: &Channel,
    queue: &str,
    routing_key: &str,
    consumer_tag: &str,
) -> Result<Consumer, MessagingError> {
    declare_exchange(channel).await?;
    channel
        .queue_declare(
            queue,
            QueueDeclareOptions {
                durable: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await?;
    channel
        .queue_bind(
            queue,
            EVENTS_EXCHANGE,
            routing_key,
            QueueBindOptions::default(),
            FieldTable::default(),
        )
        .await?;
    let consumer = channel
        .basic_consume(
            queue,
            consumer_tag,
            BasicConsumeOptions::default(),
            FieldTable::default(),
        )
        .await?;
    Ok(consumer)
}

/// Publish a persistent message and block until the broker confirms it. The
/// `message_id` (the outbox row id) lets consumers deduplicate redeliveries.
pub async fn publish(
    channel: &Channel,
    routing_key: &str,
    message_id: &str,
    body: &[u8],
) -> Result<(), MessagingError> {
    let confirm = channel
        .basic_publish(
            EVENTS_EXCHANGE,
            routing_key,
            BasicPublishOptions::default(),
            body,
            BasicProperties::default()
                .with_delivery_mode(2) // persistent
                .with_message_id(message_id.into()),
        )
        .await?
        .await?;
    if confirm.is_nack() {
        return Err(MessagingError::PublishNacked);
    }
    Ok(())
}
