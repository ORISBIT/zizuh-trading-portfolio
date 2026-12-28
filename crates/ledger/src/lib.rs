//! Double-entry ledger over Postgres.
//!
//! Invariants:
//! - A transaction is a set of `postings` whose signed amounts net to **zero per
//!   asset**. An asset exchange (e.g. a buy) is modelled as two balanced legs
//!   against the omnibus account — one in each asset.
//! - Spendable balance = account balance minus the sum of its active holds.
//! - The `OMNIBUS_MB` account mirrors the platform's real Mercado Bitcoin
//!   position; `EXTERNAL` is the clearing account for value entering/leaving the
//!   system (e.g. simulated BRL funding in the MVP).

use std::collections::HashMap;

use bigdecimal::BigDecimal;
use domain::ids::{AccountId, HoldId, OrderId, TenantId};
use domain::money::Money;
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

mod error;

pub use error::LedgerError;

/// Platform account mirroring the real Mercado Bitcoin omnibus balances.
pub const OMNIBUS_OWNER: &str = "OMNIBUS_MB";
/// Clearing account for value entering/leaving the system (funding/withdrawals).
pub const EXTERNAL_OWNER: &str = "EXTERNAL";

/// A single signed leg of a balanced transaction (credit > 0, debit < 0).
#[derive(Debug, Clone)]
pub struct Leg {
    pub account_id: AccountId,
    pub amount: Money,
}

impl Leg {
    pub fn new(account_id: AccountId, amount: Money) -> Self {
        Self { account_id, amount }
    }
}

/// Handle to the double-entry ledger backed by a Postgres connection pool.
#[derive(Clone)]
pub struct Ledger {
    pool: PgPool,
}

impl Ledger {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Get-or-create the account for `(tenant, owner, asset)` and return its id.
    pub async fn ensure_account(
        &self,
        tenant: TenantId,
        owner: &str,
        asset: &str,
    ) -> Result<AccountId, LedgerError> {
        ensure_account_tx(&self.pool, tenant, owner, asset).await
    }

    /// Raw account balance (ignores holds).
    pub async fn balance(
        &self,
        tenant: TenantId,
        owner: &str,
        asset: &str,
    ) -> Result<Money, LedgerError> {
        let balance: Option<BigDecimal> = sqlx::query_scalar(
            "SELECT balance FROM accounts \
             WHERE tenant_id = $1 AND owner = $2 AND asset = $3",
        )
        .bind(tenant.as_uuid())
        .bind(owner)
        .bind(asset)
        .fetch_optional(&self.pool)
        .await?;

        balance
            .map(Money::from)
            .ok_or_else(|| LedgerError::AccountNotFound(format!("{owner}:{asset}")))
    }

    /// Spendable balance = balance minus the sum of active holds.
    pub async fn spendable_balance(
        &self,
        tenant: TenantId,
        owner: &str,
        asset: &str,
    ) -> Result<Money, LedgerError> {
        let spendable: Option<BigDecimal> = sqlx::query_scalar(
            "SELECT a.balance - COALESCE( \
                 (SELECT SUM(h.amount) FROM holds h \
                  WHERE h.account_id = a.id AND h.status = 'active'), 0) \
             FROM accounts a \
             WHERE a.tenant_id = $1 AND a.owner = $2 AND a.asset = $3",
        )
        .bind(tenant.as_uuid())
        .bind(owner)
        .bind(asset)
        .fetch_optional(&self.pool)
        .await?;

        spendable
            .map(Money::from)
            .ok_or_else(|| LedgerError::AccountNotFound(format!("{owner}:{asset}")))
    }

    /// Credit external funds into an owner's account (simulated BRL funding in
    /// the MVP): `+amount` to the owner, `-amount` to the `EXTERNAL` account.
    pub async fn credit_funding(
        &self,
        tenant: TenantId,
        owner: &str,
        asset: &str,
        amount: &Money,
    ) -> Result<(), LedgerError> {
        if !amount.is_positive() {
            return Err(LedgerError::InvalidAmount(
                "funding amount must be positive".to_string(),
            ));
        }

        let mut tx = self.pool.begin().await?;
        let owner_account = ensure_account_tx(&mut *tx, tenant, owner, asset).await?;
        let external = ensure_account_tx(&mut *tx, tenant, EXTERNAL_OWNER, asset).await?;

        post_balanced(
            &mut tx,
            Uuid::now_v7(),
            &[
                Leg::new(owner_account, amount.clone()),
                Leg::new(external, negate(amount)),
            ],
        )
        .await?;

        tx.commit().await?;
        Ok(())
    }

    /// Reserve `amount` against an owner's account; fails if spendable < amount.
    pub async fn place_hold(
        &self,
        tenant: TenantId,
        owner: &str,
        asset: &str,
        amount: &Money,
        order_id: Option<OrderId>,
    ) -> Result<HoldId, LedgerError> {
        if !amount.is_positive() {
            return Err(LedgerError::InvalidAmount(
                "hold amount must be positive".to_string(),
            ));
        }

        let mut tx = self.pool.begin().await?;

        // Lock the account row for the duration of the check + insert.
        let account_id: Option<Uuid> = sqlx::query_scalar(
            "SELECT id FROM accounts \
             WHERE tenant_id = $1 AND owner = $2 AND asset = $3 FOR UPDATE",
        )
        .bind(tenant.as_uuid())
        .bind(owner)
        .bind(asset)
        .fetch_optional(&mut *tx)
        .await?;

        let account_id =
            account_id.ok_or_else(|| LedgerError::AccountNotFound(format!("{owner}:{asset}")))?;

        let spendable: BigDecimal = sqlx::query_scalar(
            "SELECT balance - COALESCE( \
                 (SELECT SUM(amount) FROM holds \
                  WHERE account_id = $1 AND status = 'active'), 0) \
             FROM accounts WHERE id = $1",
        )
        .bind(account_id)
        .fetch_one(&mut *tx)
        .await?;

        if &spendable < amount.value() {
            return Err(LedgerError::InsufficientFunds);
        }

        let hold_id = HoldId::new();
        sqlx::query(
            "INSERT INTO holds (id, tenant_id, account_id, order_id, amount, status) \
             VALUES ($1, $2, $3, $4, $5, 'active')",
        )
        .bind(hold_id.as_uuid())
        .bind(tenant.as_uuid())
        .bind(account_id)
        .bind(order_id.map(|o| o.as_uuid()))
        .bind(amount.value().clone())
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;
        Ok(hold_id)
    }

    /// Place a hold within an external transaction (tx-aware variant).
    /// Locks the account, verifies spendable balance, and inserts a hold.
    /// Fails if spendable < amount.
    pub async fn place_hold_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        tenant: TenantId,
        owner: &str,
        asset: &str,
        amount: &Money,
        order_id: Option<OrderId>,
    ) -> Result<HoldId, LedgerError> {
        if !amount.is_positive() {
            return Err(LedgerError::InvalidAmount(
                "hold amount must be positive".to_string(),
            ));
        }

        // Lock the account row for the duration of the check + insert.
        let account_id: Option<Uuid> = sqlx::query_scalar(
            "SELECT id FROM accounts \
             WHERE tenant_id = $1 AND owner = $2 AND asset = $3 FOR UPDATE",
        )
        .bind(tenant.as_uuid())
        .bind(owner)
        .bind(asset)
        .fetch_optional(&mut **tx)
        .await?;

        let account_id =
            account_id.ok_or_else(|| LedgerError::AccountNotFound(format!("{owner}:{asset}")))?;

        let spendable: BigDecimal = sqlx::query_scalar(
            "SELECT balance - COALESCE( \
                 (SELECT SUM(amount) FROM holds \
                  WHERE account_id = $1 AND status = 'active'), 0) \
             FROM accounts WHERE id = $1",
        )
        .bind(account_id)
        .fetch_one(&mut **tx)
        .await?;

        if &spendable < amount.value() {
            return Err(LedgerError::InsufficientFunds);
        }

        let hold_id = HoldId::new();
        sqlx::query(
            "INSERT INTO holds (id, tenant_id, account_id, order_id, amount, status) \
             VALUES ($1, $2, $3, $4, $5, 'active')",
        )
        .bind(hold_id.as_uuid())
        .bind(tenant.as_uuid())
        .bind(account_id)
        .bind(order_id.map(|o| o.as_uuid()))
        .bind(amount.value().clone())
        .execute(&mut **tx)
        .await?;

        Ok(hold_id)
    }

    /// Release an active hold without spending it.
    pub async fn release_hold(&self, hold_id: HoldId) -> Result<(), LedgerError> {
        let result =
            sqlx::query("UPDATE holds SET status = 'released' WHERE id = $1 AND status = 'active'")
                .bind(hold_id.as_uuid())
                .execute(&self.pool)
                .await?;

        if result.rows_affected() == 0 {
            return Err(LedgerError::HoldNotFound(hold_id));
        }
        Ok(())
    }

    /// Release an active hold within a caller-owned transaction (tx-aware
    /// variant of [`Self::release_hold`]), so a release can be made atomic with
    /// another write (e.g. the reconciler marking the order `failed`).
    ///
    /// Unlike [`Self::release_hold`], a no-op release is **not** an error:
    /// returns `Ok(true)` when an active hold was released, and `Ok(false)` when
    /// nothing matched (already released/consumed, or unknown id). The reconciler
    /// reruns the same release after a crash, and a benign 0-row update must
    /// leave the surrounding transaction usable rather than poisoning it.
    pub async fn release_hold_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        hold_id: HoldId,
    ) -> Result<bool, LedgerError> {
        let result =
            sqlx::query("UPDATE holds SET status = 'released' WHERE id = $1 AND status = 'active'")
                .bind(hold_id.as_uuid())
                .execute(&mut **tx)
                .await?;
        Ok(result.rows_affected() > 0)
    }

    /// Settle a completed buy: consume the BRL hold and exchange value via the
    /// omnibus account — `cost_brl` BRL out of the user, `qty_crypto` crypto in.
    ///
    /// Idempotency across redeliveries is the caller's responsibility (the
    /// settler service dedups via `processed_messages`).
    #[allow(clippy::too_many_arguments)]
    pub async fn settle_buy(
        &self,
        tenant: TenantId,
        owner: &str,
        brl_asset: &str,
        crypto_asset: &str,
        cost_brl: &Money,
        qty_crypto: &Money,
        hold_id: HoldId,
    ) -> Result<(), LedgerError> {
        let mut tx = self.pool.begin().await?;
        self.settle_buy_tx(
            &mut tx,
            tenant,
            owner,
            brl_asset,
            crypto_asset,
            cost_brl,
            qty_crypto,
            hold_id,
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Transaction-aware variant of [`Self::settle_buy`]. Runs the hold-consume +
    /// four-leg posting inside a caller-owned transaction (e.g. alongside a
    /// `processed_messages` dedup insert) so the whole settlement is atomic. The
    /// caller owns the `begin`/`commit`.
    #[allow(clippy::too_many_arguments)]
    pub async fn settle_buy_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        tenant: TenantId,
        owner: &str,
        brl_asset: &str,
        crypto_asset: &str,
        cost_brl: &Money,
        qty_crypto: &Money,
        hold_id: HoldId,
    ) -> Result<(), LedgerError> {
        let consumed =
            sqlx::query("UPDATE holds SET status = 'consumed' WHERE id = $1 AND status = 'active'")
                .bind(hold_id.as_uuid())
                .execute(&mut **tx)
                .await?;
        if consumed.rows_affected() == 0 {
            return Err(LedgerError::HoldNotFound(hold_id));
        }

        let user_brl = ensure_account_tx(&mut **tx, tenant, owner, brl_asset).await?;
        let user_crypto = ensure_account_tx(&mut **tx, tenant, owner, crypto_asset).await?;
        let omni_brl = ensure_account_tx(&mut **tx, tenant, OMNIBUS_OWNER, brl_asset).await?;
        let omni_crypto = ensure_account_tx(&mut **tx, tenant, OMNIBUS_OWNER, crypto_asset).await?;

        post_balanced(
            tx,
            Uuid::now_v7(),
            &[
                Leg::new(user_brl, negate(cost_brl)),
                Leg::new(omni_brl, cost_brl.clone()),
                Leg::new(omni_crypto, negate(qty_crypto)),
                Leg::new(user_crypto, qty_crypto.clone()),
            ],
        )
        .await?;

        Ok(())
    }
}

/// Get-or-create an account using any Postgres executor (pool or transaction).
pub async fn ensure_account_tx<'e, E>(
    executor: E,
    tenant: TenantId,
    owner: &str,
    asset: &str,
) -> Result<AccountId, LedgerError>
where
    E: sqlx::Executor<'e, Database = Postgres>,
{
    let id = AccountId::new();
    let returned: Uuid = sqlx::query_scalar(
        "INSERT INTO accounts (id, tenant_id, owner, asset) VALUES ($1, $2, $3, $4) \
         ON CONFLICT (tenant_id, owner, asset) DO UPDATE SET asset = accounts.asset \
         RETURNING id",
    )
    .bind(id.as_uuid())
    .bind(tenant.as_uuid())
    .bind(owner)
    .bind(asset)
    .fetch_one(executor)
    .await?;
    Ok(AccountId::from_uuid(returned))
}

/// Insert a balanced set of postings and apply them to account balances.
///
/// Locks the involved account rows (ordered by id to avoid deadlocks), verifies
/// the legs net to zero per asset, then writes `postings` and updates balances.
async fn post_balanced(
    tx: &mut Transaction<'_, Postgres>,
    transaction_id: Uuid,
    legs: &[Leg],
) -> Result<(), LedgerError> {
    let mut ordered: Vec<&Leg> = legs.iter().collect();
    ordered.sort_by_key(|leg| leg.account_id.as_uuid());

    let mut typed: Vec<(String, BigDecimal)> = Vec::with_capacity(ordered.len());
    for leg in &ordered {
        let asset: Option<String> =
            sqlx::query_scalar("SELECT asset FROM accounts WHERE id = $1 FOR UPDATE")
                .bind(leg.account_id.as_uuid())
                .fetch_optional(&mut **tx)
                .await?;
        let asset =
            asset.ok_or_else(|| LedgerError::AccountNotFound(leg.account_id.to_string()))?;
        typed.push((asset, leg.amount.value().clone()));
    }

    assert_balanced(&typed)?;

    for leg in &ordered {
        sqlx::query(
            "INSERT INTO postings (id, transaction_id, account_id, amount) \
             VALUES ($1, $2, $3, $4)",
        )
        .bind(Uuid::now_v7())
        .bind(transaction_id)
        .bind(leg.account_id.as_uuid())
        .bind(leg.amount.value().clone())
        .execute(&mut **tx)
        .await?;

        sqlx::query("UPDATE accounts SET balance = balance + $1 WHERE id = $2")
            .bind(leg.amount.value().clone())
            .bind(leg.account_id.as_uuid())
            .execute(&mut **tx)
            .await?;
    }

    Ok(())
}

/// Verify that the signed amounts net to zero within each asset.
fn assert_balanced(legs: &[(String, BigDecimal)]) -> Result<(), LedgerError> {
    let mut sums: HashMap<&str, BigDecimal> = HashMap::new();
    for (asset, amount) in legs {
        let entry = sums
            .entry(asset.as_str())
            .or_insert_with(|| BigDecimal::from(0));
        *entry = entry.clone() + amount.clone();
    }
    if sums.values().all(|sum| sum == &BigDecimal::from(0)) {
        Ok(())
    } else {
        Err(LedgerError::Unbalanced)
    }
}

fn negate(amount: &Money) -> Money {
    Money::from(-amount.value().clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bd(value: &str) -> BigDecimal {
        value.parse().expect("valid decimal")
    }

    #[test]
    fn single_asset_legs_must_net_to_zero() {
        let ok = vec![
            ("BRL".to_string(), bd("-1000")),
            ("BRL".to_string(), bd("1000")),
        ];
        assert!(assert_balanced(&ok).is_ok());

        let bad = vec![
            ("BRL".to_string(), bd("-1000")),
            ("BRL".to_string(), bd("999")),
        ];
        assert!(matches!(
            assert_balanced(&bad),
            Err(LedgerError::Unbalanced)
        ));
    }

    #[test]
    fn each_asset_is_validated_independently() {
        // A buy: BRL nets to zero AND BTC nets to zero across legs.
        let legs = vec![
            ("BRL".to_string(), bd("-1000")),
            ("BRL".to_string(), bd("1000")),
            ("BTC".to_string(), bd("-0.01")),
            ("BTC".to_string(), bd("0.01")),
        ];
        assert!(assert_balanced(&legs).is_ok());

        // BTC leg unbalanced -> rejected even though BRL balances.
        let legs = vec![
            ("BRL".to_string(), bd("-1000")),
            ("BRL".to_string(), bd("1000")),
            ("BTC".to_string(), bd("-0.01")),
            ("BTC".to_string(), bd("0.02")),
        ];
        assert!(matches!(
            assert_balanced(&legs),
            Err(LedgerError::Unbalanced)
        ));
    }

    #[test]
    fn scale_differences_still_net_to_zero() {
        let legs = vec![
            ("BRL".to_string(), bd("-1000.000000000000000000")),
            ("BRL".to_string(), bd("1000")),
        ];
        assert!(assert_balanced(&legs).is_ok());
    }
}
