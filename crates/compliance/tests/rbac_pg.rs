//! RBAC + append-only immutability regression tests for the compliance tables
//! (DOLA-52). They prove `migrations/0006_compliance_rbac.sql` actually bites:
//!
//!   * `dola_app` (order/delivery flow) can neither read nor write `kyc_pii`.
//!   * neither runtime role may UPDATE/DELETE the append-only audit trails
//!     (`kyc_screening_results`, `wallet_screenings`) — INSERT/SELECT only.
//!   * `dola_compliance` CAN SELECT `kyc_pii` and INSERT audit rows.
//!
//! Gated on `DATABASE_URL` (skip cleanly without it, like the ledger pg tests),
//! so `cargo test` stays green offline; CI applies the migrations and runs them.
//!
//! The session connects as the bootstrap role and `SET ROLE`s into each
//! least-privilege role on a single connection — exactly the mechanism services
//! use after connect. Statements run in autocommit (no explicit BEGIN), so a
//! permission-denied error on one statement does not poison the next.
//!
//! Run locally:
//!   make setup     # Postgres + migrations (incl. 0006_compliance_rbac.sql)
//!   DATABASE_URL=postgres://zizuh:zizuh@127.0.0.1:5432/zizuh_trading \
//!     cargo test -p compliance --test rbac_pg -- --test-threads=1

use sqlx::{Connection, PgConnection, Row};
use uuid::Uuid;

async fn connect() -> Option<PgConnection> {
    let url = std::env::var("DATABASE_URL").ok()?;
    Some(
        PgConnection::connect(&url)
            .await
            .expect("connect to DATABASE_URL"),
    )
}

/// Postgres SQLSTATE 42501 = insufficient_privilege — the only acceptable way a
/// REVOKE/missing-GRANT can manifest. We assert on the code, not the message, so
/// the test is locale-independent and can't be fooled by an unrelated error.
fn is_permission_denied(err: &sqlx::Error) -> bool {
    err.as_database_error()
        .and_then(|e| e.code())
        .map(|c| c.as_ref() == "42501")
        .unwrap_or(false)
}

/// Ids of the rows seeded (as the owning bootstrap role, before any SET ROLE)
/// for a single test to act on.
struct Seed {
    tenant: Uuid,
    subject: Uuid,
    screening: Uuid,
    wallet_screening: Uuid,
    pii: Uuid,
}

/// Seed an isolated tenant + subject + one row in each compliance table. Runs as
/// the bootstrap/owner role (the connection's login identity), so it is never
/// blocked by the grants under test. A fresh random tenant keeps runs isolated.
async fn seed(conn: &mut PgConnection) -> Seed {
    let s = Seed {
        tenant: Uuid::now_v7(),
        subject: Uuid::now_v7(),
        screening: Uuid::now_v7(),
        wallet_screening: Uuid::now_v7(),
        pii: Uuid::now_v7(),
    };

    sqlx::query("INSERT INTO tenants (id, name) VALUES ($1, $2)")
        .bind(s.tenant)
        .bind(format!("rbac-test-{}", s.tenant))
        .execute(&mut *conn)
        .await
        .expect("seed tenant");

    sqlx::query("INSERT INTO kyc_subjects (id, tenant_id) VALUES ($1, $2)")
        .bind(s.subject)
        .bind(s.tenant)
        .execute(&mut *conn)
        .await
        .expect("seed subject");

    sqlx::query("INSERT INTO kyc_pii (id, subject_id, ciphertext, key_id) VALUES ($1, $2, $3, $4)")
        .bind(s.pii)
        .bind(s.subject)
        .bind(vec![0xde_u8, 0xad, 0xbe, 0xef]) // opaque ciphertext bytes (BYTEA) — never plaintext
        .bind("test-key-1")
        .execute(&mut *conn)
        .await
        .expect("seed kyc_pii");

    sqlx::query(
        "INSERT INTO kyc_screening_results (id, subject_id, check_type, result) \
         VALUES ($1, $2, 'sanctions', 'clear')",
    )
    .bind(s.screening)
    .bind(s.subject)
    .execute(&mut *conn)
    .await
    .expect("seed screening result");

    sqlx::query(
        "INSERT INTO wallet_screenings (id, tenant_id, chain, address, result) \
         VALUES ($1, $2, 'ethereum', '0xseed', 'clear')",
    )
    .bind(s.wallet_screening)
    .bind(s.tenant)
    .execute(&mut *conn)
    .await
    .expect("seed wallet screening");

    s
}

/// `dola_app` (the order/delivery flow) must be unable to mutate or erase either
/// append-only audit trail, while INSERT + SELECT keep working.
#[tokio::test]
async fn app_role_cannot_mutate_audit_trails() {
    let Some(mut conn) = connect().await else {
        eprintln!("skipping: DATABASE_URL not set");
        return;
    };
    let s = seed(&mut conn).await;

    sqlx::query("SET ROLE dola_app")
        .execute(&mut conn)
        .await
        .expect("SET ROLE dola_app");

    // UPDATE / DELETE on kyc_screening_results -> rejected.
    let err = sqlx::query("UPDATE kyc_screening_results SET result = 'failed' WHERE id = $1")
        .bind(s.screening)
        .execute(&mut conn)
        .await
        .expect_err("app role must not UPDATE kyc_screening_results");
    assert!(is_permission_denied(&err), "expected 42501, got: {err:?}");

    let err = sqlx::query("DELETE FROM kyc_screening_results WHERE id = $1")
        .bind(s.screening)
        .execute(&mut conn)
        .await
        .expect_err("app role must not DELETE kyc_screening_results");
    assert!(is_permission_denied(&err), "expected 42501, got: {err:?}");

    // UPDATE / DELETE on wallet_screenings -> rejected.
    let err = sqlx::query("UPDATE wallet_screenings SET result = 'blocked' WHERE id = $1")
        .bind(s.wallet_screening)
        .execute(&mut conn)
        .await
        .expect_err("app role must not UPDATE wallet_screenings");
    assert!(is_permission_denied(&err), "expected 42501, got: {err:?}");

    let err = sqlx::query("DELETE FROM wallet_screenings WHERE id = $1")
        .bind(s.wallet_screening)
        .execute(&mut conn)
        .await
        .expect_err("app role must not DELETE wallet_screenings");
    assert!(is_permission_denied(&err), "expected 42501, got: {err:?}");

    // Append + read still work: the order flow legitimately records Gate-2
    // wallet screens and reads back the audit trail.
    sqlx::query(
        "INSERT INTO wallet_screenings (id, tenant_id, chain, address, result) \
         VALUES ($1, $2, 'ethereum', '0xappend', 'clear')",
    )
    .bind(Uuid::now_v7())
    .bind(s.tenant)
    .execute(&mut conn)
    .await
    .expect("app role may INSERT (append) a wallet screening");

    let row = sqlx::query("SELECT count(*) AS n FROM kyc_screening_results WHERE id = $1")
        .bind(s.screening)
        .fetch_one(&mut conn)
        .await
        .expect("app role may SELECT the audit trail");
    assert_eq!(row.get::<i64, _>("n"), 1);
}

/// `dola_app` must have zero access to the PII vault — not even SELECT.
#[tokio::test]
async fn app_role_cannot_touch_kyc_pii() {
    let Some(mut conn) = connect().await else {
        eprintln!("skipping: DATABASE_URL not set");
        return;
    };
    let s = seed(&mut conn).await;

    sqlx::query("SET ROLE dola_app")
        .execute(&mut conn)
        .await
        .expect("SET ROLE dola_app");

    let err = sqlx::query("SELECT ciphertext FROM kyc_pii WHERE id = $1")
        .bind(s.pii)
        .fetch_optional(&mut conn)
        .await
        .expect_err("app role must not SELECT kyc_pii");
    assert!(is_permission_denied(&err), "expected 42501, got: {err:?}");

    let err = sqlx::query(
        "INSERT INTO kyc_pii (id, subject_id, ciphertext, key_id) VALUES ($1, $2, $3, $4)",
    )
    .bind(Uuid::now_v7())
    .bind(s.subject)
    .bind(vec![0x00_u8])
    .bind("test-key-2")
    .execute(&mut conn)
    .await
    .expect_err("app role must not INSERT into kyc_pii");
    assert!(is_permission_denied(&err), "expected 42501, got: {err:?}");
}

/// `dola_compliance` is the only role that may read the PII vault and append
/// audit rows — yet immutability still binds it (no UPDATE on the trail).
#[tokio::test]
async fn compliance_role_reads_pii_appends_audit_but_cannot_mutate() {
    let Some(mut conn) = connect().await else {
        eprintln!("skipping: DATABASE_URL not set");
        return;
    };
    let s = seed(&mut conn).await;

    sqlx::query("SET ROLE dola_compliance")
        .execute(&mut conn)
        .await
        .expect("SET ROLE dola_compliance");

    // Positive: read the PII vault.
    let row = sqlx::query("SELECT ciphertext FROM kyc_pii WHERE id = $1")
        .bind(s.pii)
        .fetch_one(&mut conn)
        .await
        .expect("compliance role may SELECT kyc_pii");
    assert_eq!(
        row.get::<Vec<u8>, _>("ciphertext"),
        vec![0xde, 0xad, 0xbe, 0xef]
    );

    // Positive: append to both audit trails.
    sqlx::query(
        "INSERT INTO kyc_screening_results (id, subject_id, check_type, result) \
         VALUES ($1, $2, 'pep', 'clear')",
    )
    .bind(Uuid::now_v7())
    .bind(s.subject)
    .execute(&mut conn)
    .await
    .expect("compliance role may INSERT a screening result");

    sqlx::query(
        "INSERT INTO wallet_screenings (id, tenant_id, chain, address, result) \
         VALUES ($1, $2, 'tron', '0xcompliance', 'flagged')",
    )
    .bind(Uuid::now_v7())
    .bind(s.tenant)
    .execute(&mut conn)
    .await
    .expect("compliance role may INSERT a wallet screening");

    // Negative: immutability binds the compliance role too — no rewriting history
    // (UPDATE) and no erasing it (DELETE). Both halves, for symmetry.
    let err = sqlx::query("UPDATE kyc_screening_results SET result = 'failed' WHERE id = $1")
        .bind(s.screening)
        .execute(&mut conn)
        .await
        .expect_err("compliance role must not UPDATE the audit trail");
    assert!(is_permission_denied(&err), "expected 42501, got: {err:?}");

    let err = sqlx::query("DELETE FROM kyc_screening_results WHERE id = $1")
        .bind(s.screening)
        .execute(&mut conn)
        .await
        .expect_err("compliance role must not DELETE the audit trail");
    assert!(is_permission_denied(&err), "expected 42501, got: {err:?}");
}

/// Positive control: `dola_app` CAN do normal DML (INSERT/UPDATE/DELETE) on a
/// non-sensitive table. Without this, a globally-broken grant (role can do
/// *nothing*) would make every deny test above pass for the wrong reason.
#[tokio::test]
async fn app_role_can_do_normal_dml_on_non_sensitive_table() {
    let Some(mut conn) = connect().await else {
        eprintln!("skipping: DATABASE_URL not set");
        return;
    };

    sqlx::query("SET ROLE dola_app")
        .execute(&mut conn)
        .await
        .expect("SET ROLE dola_app");

    let id = Uuid::now_v7();
    sqlx::query("INSERT INTO tenants (id, name) VALUES ($1, $2)")
        .bind(id)
        .bind("rbac-app-dml-control")
        .execute(&mut conn)
        .await
        .expect("app role may INSERT a non-sensitive row");
    sqlx::query("UPDATE tenants SET name = $2 WHERE id = $1")
        .bind(id)
        .bind("rbac-app-dml-control-updated")
        .execute(&mut conn)
        .await
        .expect("app role may UPDATE a non-sensitive row");
    let affected = sqlx::query("DELETE FROM tenants WHERE id = $1")
        .bind(id)
        .execute(&mut conn)
        .await
        .expect("app role may DELETE a non-sensitive row")
        .rows_affected();
    assert_eq!(affected, 1, "positive control row should have been deleted");
}
