use std::sync::Arc;

use domain::ids::TenantId;
use ledger::Ledger;
use sqlx::PgPool;

use crate::config::Config;

/// Shared, cheaply-cloneable application state.
///
/// This build quotes a synthetic order book without a remote client.
#[derive(Clone)]
pub struct AppState {
    pub config: Arc<Config>,
    pub pool: PgPool,
    pub ledger: Ledger,
    /// The single fixed tenant the MVP operates as (from `ZIZUH_TENANT_ID`).
    pub tenant_id: TenantId,
}

impl AppState {
    pub fn new(config: Config, pool: PgPool, tenant_id: TenantId) -> Self {
        Self {
            config: Arc::new(config),
            ledger: Ledger::new(pool.clone()),
            pool,
            tenant_id,
        }
    }
}
