-- 0003_reconciler_recovery.sql — make fill recording idempotent per MB order.
-- Forward-only and additive: a UNIQUE constraint, no table/column/enum change.
--
-- Phase-3 recovery lets the reconciler record the fills MB already executed for
-- an orphaned order (recover-forward). To make that safe against redelivery and
-- against a concurrent executor, fill insertion must be idempotent on the
-- (order_id, mb_order_id) pair: at most one fill row per MB order per internal
-- order. Both writers then use `ON CONFLICT (order_id, mb_order_id) DO NOTHING`.
--
-- Backfill-safe: every existing fill already carries a distinct mb_order_id —
-- live fills use the MB-assigned order id, and simulate writes exactly one
-- `SIM-{order_id}` fill per order (crates/execution-engine/src/lib.rs). The
-- system is pre-live, so no production fills are at risk.
--
-- Re-runnable: Postgres has no `ADD CONSTRAINT ... IF NOT EXISTS`, so guard the
-- add behind a pg_constraint check. This keeps the `make migrate` loop green on
-- a re-apply (matching 0002's `CREATE INDEX IF NOT EXISTS` convention) instead
-- of aborting on a duplicate-constraint error.
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'fills_order_mb_uniq'
    ) THEN
        ALTER TABLE fills ADD CONSTRAINT fills_order_mb_uniq UNIQUE (order_id, mb_order_id);
    END IF;
END $$;
