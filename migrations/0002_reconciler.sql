-- 0002_reconciler.sql — index supporting the orphaned-order reconciler.
-- Forward-only and additive: no table, column, constraint or enum change.
--
-- The reconciler scans for orders stuck in `pending`/`failed` past an orphan-age
-- threshold (ordered by `updated_at`). This composite index makes that scan a
-- range read instead of a full table scan as the orders table grows.
CREATE INDEX IF NOT EXISTS idx_orders_status_updated_at ON orders (status, updated_at);
