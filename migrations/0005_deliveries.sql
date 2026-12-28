-- 0005_deliveries.sql — on-chain stablecoin fund-out tracking (DOLA-14).
-- Forward-only and additive: a new table plus one index, every statement
-- `IF NOT EXISTS` so the migration is re-runnable. Money/quantities are
-- NUMERIC(38, 18) for exact arithmetic — never floating point.
--
-- One row per order is the idempotency hinge for the deliverer. The deliverer
-- *claims* a delivery (INSERT ... ON CONFLICT (order_id) DO NOTHING) in its own
-- committed transaction BEFORE it ever broadcasts on-chain, so two concurrent
-- consumers — or a redelivered `order.deliver.v1` — can never double-spend by
-- broadcasting the same transfer twice. `order_id` as the PRIMARY KEY is what
-- makes that claim atomic.
CREATE TABLE IF NOT EXISTS deliveries (
    -- The order being delivered. PRIMARY KEY ⇒ at most one delivery per order;
    -- this is the claim lock, not just a dedup convenience.
    order_id        UUID PRIMARY KEY,
    tenant_id       UUID NOT NULL,
    -- The typed on-ramp DeliveryTarget {chain, asset, address}, stored verbatim
    -- so the reconciler and audits see exactly what the engine was told to send.
    target          JSONB NOT NULL,
    -- On-chain token contract for the asset on target.chain (EVM: the ERC-20).
    token_address   TEXT NOT NULL,
    -- Token decimals used to scale `amount` into integer base units.
    token_decimals  SMALLINT NOT NULL,
    -- Stablecoin quantity to deliver (exact decimal).
    amount          NUMERIC(38, 18) NOT NULL,
    -- Lifecycle: claimed → broadcast → confirmed, or → failed (terminal).
    --   claimed   : row reserved, transfer not yet broadcast (crash window).
    --   broadcast : tx submitted to the chain; `tx_hash` set, awaiting depth.
    --   confirmed : tx mined to the required confirmation depth; delivered.
    --   failed    : tx reverted on-chain, or the request was unencodable.
    status          TEXT NOT NULL DEFAULT 'claimed',
    -- On-chain transaction hash, set once broadcast succeeds.
    tx_hash         TEXT,
    -- Observed confirmation depth for `tx_hash` (0 until mined).
    confirmations   BIGINT NOT NULL DEFAULT 0,
    -- Last error seen while broadcasting or confirming (for alerts; never a secret).
    last_error      TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- The confirmation sweep scans `broadcast` rows oldest-first; this composite
-- index turns that into a range read instead of a full scan as the table grows.
-- It also serves the reconciler's stuck-delivery scan (status + age).
CREATE INDEX IF NOT EXISTS idx_deliveries_status_updated_at
    ON deliveries (status, updated_at);
