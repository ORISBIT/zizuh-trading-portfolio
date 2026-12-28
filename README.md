# Zizuh Trading

**What happens if the same buy order reaches a trading system twice?** This Rust backend models a BTC purchase in Brazilian reais. It reserves funds, simulates execution, and settles both assets in a double-entry ledger. The tests replay requests and race two workers against the same message.

Rust · Tokio · Axum · SQLx · PostgreSQL · RabbitMQ

## Try the quote

With Rust 1.93.1, Cargo and Make installed, run this from the repository root.

```sh
make demo
```

The first build downloads dependencies. The calculation uses two fixed sell offers and requires no database, wallet, API key or market data feed.

```text
Zizuh Trading | Synthetic BTC-BRL quote
Spend 100.50 BRL at a 50 bps spread
VWAP          100000 BRL/BTC
All-in price  100500 BRL/BTC
Receive       0.001 BTC
```

[Read the pricing function](services/api/src/quote.rs) to see how the order book is consumed across price levels and how a 0.5% spread changes the quantity.

## Follow an order

| Step | What can go wrong? | How this build handles it |
| --- | --- | --- |
| [Accept a request](services/api/src/handlers.rs) | A client retries after a timeout. | A unique key per tenant rejects a duplicate with HTTP 400. The order, reservation and execution event commit together in PostgreSQL. |
| [Publish the event](services/outbox-relay/src/main.rs) | The database commits before the broker receives the message. | A relay reads pending outbox rows and publishes to RabbitMQ. Consumers must handle redelivery. |
| [Simulate a fill](services/executor/src/main.rs) | Two workers receive the same message. | A unique message claim lets one worker proceed. The fill, order status and settlement event share a transaction. |
| [Settle the trade](services/settler/src/main.rs) | A fill has been recorded but the balances have yet to change. | The [ledger](crates/ledger/src/lib.rs) consumes the hold and posts offsetting entries for BRL and BTC. The status `filled` records execution. Check the ledger for settlement. |

**A remaining failure window.** The executor commits its message claim before recording the fill. A crash in between can leave an order pending with an active hold. A duplicate message alone cannot fix it. The [recovery tests](services/reconciler/src/recovery_harness.rs) use a mock exchange to explore that case. If the scan is incomplete, the system withholds cancellation and settlement.

## Reproduce the database checks

Use a non-root account on a Unix-like system with Bash, Rust, Make and the PostgreSQL server and client tools on your PATH. The script needs `initdb`, `pg_ctl`, `createdb` and `psql`. On systems with multiple PostgreSQL versions, select one with `export PATH="$(pg_config --bindir):$PATH"`.

```sh
make demo-db     # Selected scenarios with explanations
make verify-db   # Full workspace test suite with a temporary database
```

The [runner](scripts/portfolio.sh) creates a temporary PostgreSQL cluster with a private Unix socket, applies the migrations and role grants, and removes the cluster on exit. It rejects skipped checks. Each scenario starts with its own fixture. The tests call the handlers and workers directly without a running message broker.

- **Request replay.** Start with BRL 1,000, reserve BRL 100.50, repeat the key and check that BRL 899.50 remains available.
- **Message redelivery.** Run the same execution twice, then race two deliveries. Check for one fill and one settlement event.
- **Settlement.** In a [separate ledger test](crates/ledger/tests/ledger_pg.rs), spend BRL 600 from BRL 1,000. Check BRL 400 and BTC 0.01 on the user side and the corresponding clearing entries.
- **Recovery.** Replay recovery and repeat with a truncated exchange response to check the decision to wait.

[Continuous integration](.github/workflows/ci.yml) runs formatting, Clippy, the build, workspace tests against PostgreSQL 16 and both demonstrations. Plain `cargo test` can skip integration checks when database URLs are absent.

## Scope and origin

This is a simulation-only portfolio edition of Zizuh Trading, prepared by João Orismar Azevedo with AI-assisted development. It uses a fixed tenant, a single demo account and a static local API key. The API serves synthetic BTC-BRL quotes. The executor and delivery worker reject live operation. Exchange adapters are restricted to local test servers. The settler updates balances without initiating an external transfer. Use only disposable infrastructure and synthetic data.

The [exchange client](crates/mb-client/src/lib.rs) and [execution ladder](crates/execution-engine/src/live.rs) retain their original references to `challenge-5`. This snapshot has no redistribution license assigned.
