-- 0001_init.sql — Zizuh Trading core schema (Phase 0 scaffold; refined in Phase 1).
-- Forward-only, immutable migration. Money/quantities stored as NUMERIC(38, 18)
-- for exact arithmetic — never floating point.

-- White-label customer companies. The MVP runs with a single fixed tenant.
CREATE TABLE tenants (
    id          UUID PRIMARY KEY,
    name        TEXT NOT NULL,
    status      TEXT NOT NULL DEFAULT 'active',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Ledger accounts keyed by (tenant, owner, asset). `owner` is 'tenant',
-- an opaque end_user_ref, or a platform account name (e.g. 'OMNIBUS_MB').
CREATE TABLE accounts (
    id          UUID PRIMARY KEY,
    tenant_id   UUID NOT NULL REFERENCES tenants(id),
    owner       TEXT NOT NULL,
    asset       TEXT NOT NULL,
    balance     NUMERIC(38, 18) NOT NULL DEFAULT 0,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, owner, asset)
);

-- All-in price quotes derived from the MB order book.
CREATE TABLE quotes (
    id            UUID PRIMARY KEY,
    tenant_id     UUID NOT NULL REFERENCES tenants(id),
    symbol        TEXT NOT NULL,
    qty           NUMERIC(38, 18) NOT NULL,
    mb_price      NUMERIC(38, 18) NOT NULL,
    spread_bps    INTEGER NOT NULL,
    all_in_price  NUMERIC(38, 18) NOT NULL,
    amount_brl    NUMERIC(38, 18) NOT NULL,
    status        TEXT NOT NULL DEFAULT 'active',
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at    TIMESTAMPTZ NOT NULL
);

-- Buy orders placed by a tenant for one of its end users.
CREATE TABLE orders (
    id                 UUID PRIMARY KEY,
    tenant_id          UUID NOT NULL REFERENCES tenants(id),
    external_user_ref  TEXT,
    quote_id           UUID NOT NULL REFERENCES quotes(id),
    symbol             TEXT NOT NULL,
    status             TEXT NOT NULL DEFAULT 'pending',
    amount_brl         NUMERIC(38, 18) NOT NULL,
    qty                NUMERIC(38, 18) NOT NULL,
    idempotency_key    TEXT NOT NULL,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, idempotency_key)
);

-- Individual fills recorded against an order on the MB omnibus account.
CREATE TABLE fills (
    id           UUID PRIMARY KEY,
    order_id     UUID NOT NULL REFERENCES orders(id),
    mb_order_id  TEXT NOT NULL,
    price        NUMERIC(38, 18) NOT NULL,
    qty          NUMERIC(38, 18) NOT NULL,
    fee          NUMERIC(38, 18) NOT NULL DEFAULT 0,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Holds reserve funds while an order is in flight (spendable = balance - holds).
CREATE TABLE holds (
    id          UUID PRIMARY KEY,
    tenant_id   UUID NOT NULL REFERENCES tenants(id),
    account_id  UUID NOT NULL REFERENCES accounts(id),
    order_id    UUID REFERENCES orders(id),
    amount      NUMERIC(38, 18) NOT NULL,
    status      TEXT NOT NULL DEFAULT 'active',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Double-entry postings: the signed amounts for one transaction_id must net to 0.
CREATE TABLE postings (
    id              UUID PRIMARY KEY,
    transaction_id  UUID NOT NULL,
    account_id      UUID NOT NULL REFERENCES accounts(id),
    amount          NUMERIC(38, 18) NOT NULL,   -- credit > 0, debit < 0
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_postings_transaction ON postings(transaction_id);
CREATE INDEX idx_postings_account ON postings(account_id);

-- Transactional outbox: rows are published to RabbitMQ by the outbox-relay.
CREATE TABLE outbox (
    id            UUID PRIMARY KEY,
    aggregate     TEXT NOT NULL,
    event_type    TEXT NOT NULL,
    payload       JSONB NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at  TIMESTAMPTZ
);
CREATE INDEX idx_outbox_unpublished ON outbox(created_at) WHERE published_at IS NULL;

-- Consumer-side dedup for at-least-once delivery (idempotent processing).
CREATE TABLE processed_messages (
    message_id    TEXT PRIMARY KEY,
    processed_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
