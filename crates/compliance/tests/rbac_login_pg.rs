//! Connection-role cutover regression tests (DOLA-60).
//!
//! `rbac_pg.rs` proves the DOLA-52 grants bite via `SET ROLE` on a single
//! bootstrap connection — i.e. the *privilege* layer is correct. These tests
//! prove the *deployment* layer: that a service connecting **as its own
//! non-superuser LOGIN role** (no `SET ROLE`, exactly how the running services
//! authenticate) actually inherits the group's boundary. Without this, the
//! migration defines roles nobody connects as and the boundary is a no-op in
//! prod (the DOLA-58 finding).
//!
//! Three connections are involved:
//!   * `DATABASE_URL` — owner/bootstrap role, used only to SEED rows the login
//!     roles then act on (seeding must not be blocked by the grants under test).
//!   * `APP_DATABASE_URL` — the `dola_app_login` role (member of dola_app).
//!   * `COMPLIANCE_DATABASE_URL` — the `dola_compliance_login` role.
//!
//! All three are created by `scripts/login_roles.sql` (run after migrations).
//! The test skips cleanly if any is unset, so `cargo test` stays green offline;
//! CI sets all three and runs them.
//!
//! Run locally:
//!   make setup            # migrations + scripts/login_roles.sql
//!   DATABASE_URL=postgres://zizuh:zizuh@127.0.0.1:5432/zizuh_trading \
//!   APP_DATABASE_URL=postgres://dola_app_login:dola_app@127.0.0.1:5432/zizuh_trading \
//!   COMPLIANCE_DATABASE_URL=postgres://dola_compliance_login:dola_compliance@127.0.0.1:5432/zizuh_trading \
//!     cargo test -p compliance --test rbac_login_pg -- --test-threads=1

use sqlx::{Connection, PgConnection, Row};
use uuid::Uuid;

/// Postgres SQLSTATE 42501 = insufficient_privilege — the only acceptable way a
/// REVOKE/missing-GRANT may manifest. Asserting on the code (not the message)
/// keeps the test locale-independent and unfoolable by an unrelated error.
fn is_permission_denied(err: &sqlx::Error) -> bool {
    err.as_database_error()
        .and_then(|e| e.code())
        .map(|c| c.as_ref() == "42501")
        .unwrap_or(false)
}

/// All three connection URLs, or `None` (skip) if any is missing.
struct Urls {
    owner: String,
    app: String,
    compliance: String,
}

fn urls() -> Option<Urls> {
    Some(Urls {
        owner: std::env::var("DATABASE_URL").ok()?,
        app: std::env::var("APP_DATABASE_URL").ok()?,
        compliance: std::env::var("COMPLIANCE_DATABASE_URL").ok()?,
    })
}

struct Seed {
    tenant: Uuid,
    subject: Uuid,
    screening: Uuid,
    wallet_screening: Uuid,
    pii: Uuid,
}

/// Seed an isolated tenant + one row in each compliance table **as the owner**,
/// so seeding is never blocked by the grants under test. A fresh random tenant
/// keeps concurrent/repeat runs isolated.
async fn seed(owner_url: &str) -> Seed {
    let mut conn = PgConnection::connect(owner_url)
        .await
        .expect("connect as owner (DATABASE_URL) to seed");
    let s = Seed {
        tenant: Uuid::now_v7(),
        subject: Uuid::now_v7(),
        screening: Uuid::now_v7(),
        wallet_screening: Uuid::now_v7(),
        pii: Uuid::now_v7(),
    };

    sqlx::query("INSERT INTO tenants (id, name) VALUES ($1, $2)")
        .bind(s.tenant)
        .bind(format!("rbac-login-test-{}", s.tenant))
        .execute(&mut conn)
        .await
        .expect("seed tenant");

    sqlx::query("INSERT INTO kyc_subjects (id, tenant_id) VALUES ($1, $2)")
        .bind(s.subject)
        .bind(s.tenant)
        .execute(&mut conn)
        .await
        .expect("seed subject");

    sqlx::query("INSERT INTO kyc_pii (id, subject_id, ciphertext, key_id) VALUES ($1, $2, $3, $4)")
        .bind(s.pii)
        .bind(s.subject)
        .bind(vec![0xde_u8, 0xad, 0xbe, 0xef]) // opaque ciphertext (bytea) — never plaintext
        .bind("test-key-1")
        .execute(&mut conn)
        .await
        .expect("seed kyc_pii");

    sqlx::query(
        "INSERT INTO kyc_screening_results (id, subject_id, check_type, result) \
         VALUES ($1, $2, 'sanctions', 'clear')",
    )
    .bind(s.screening)
    .bind(s.subject)
    .execute(&mut conn)
    .await
    .expect("seed screening result");

    sqlx::query(
        "INSERT INTO wallet_screenings (id, tenant_id, chain, address, result) \
         VALUES ($1, $2, 'ethereum', '0xseed', 'clear')",
    )
    .bind(s.wallet_screening)
    .bind(s.tenant)
    .execute(&mut conn)
    .await
    .expect("seed wallet screening");

    s
}

/// Assert the connected login role is a plain, non-superuser account. A
/// superuser would silently bypass every grant under test, so this guards
/// against a misconfigured deployment that points a service back at `zizuh`.
async fn assert_not_superuser(conn: &mut PgConnection, who: &str) {
    let row = sqlx::query("SELECT rolsuper FROM pg_roles WHERE rolname = current_user")
        .fetch_one(conn)
        .await
        .expect("read current role attributes");
    assert!(
        !row.get::<bool, _>("rolsuper"),
        "{who} login role must NOT be a superuser (a superuser bypasses all grants)"
    );
}

/// The app login role (order/delivery flow) connecting directly — no SET ROLE —
/// inherits the dola_app boundary: zero kyc_pii, append-only audit trails, but
/// normal DML everywhere else.
#[tokio::test]
async fn app_login_role_denied_pii_and_audit_mutation() {
    let Some(u) = urls() else {
        eprintln!(
            "skipping: DATABASE_URL / APP_DATABASE_URL / COMPLIANCE_DATABASE_URL not all set"
        );
        return;
    };
    let s = seed(&u.owner).await;
    let mut conn = PgConnection::connect(&u.app)
        .await
        .expect("connect as APP_DATABASE_URL (dola_app_login)");

    assert_not_superuser(&mut conn, "app").await;

    // kyc_pii: no read, no write.
    let err = sqlx::query("SELECT ciphertext FROM kyc_pii WHERE id = $1")
        .bind(s.pii)
        .fetch_optional(&mut conn)
        .await
        .expect_err("app login role must not SELECT kyc_pii");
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
    .expect_err("app login role must not INSERT kyc_pii");
    assert!(is_permission_denied(&err), "expected 42501, got: {err:?}");

    // Audit trails: append-only — UPDATE/DELETE denied on both.
    for sql in [
        "UPDATE kyc_screening_results SET result = 'failed' WHERE id = $1",
        "DELETE FROM kyc_screening_results WHERE id = $1",
    ] {
        let err = sqlx::query(sql)
            .bind(s.screening)
            .execute(&mut conn)
            .await
            .unwrap_err();
        assert!(
            is_permission_denied(&err),
            "expected 42501 for `{sql}`, got: {err:?}"
        );
    }
    for sql in [
        "UPDATE wallet_screenings SET result = 'blocked' WHERE id = $1",
        "DELETE FROM wallet_screenings WHERE id = $1",
    ] {
        let err = sqlx::query(sql)
            .bind(s.wallet_screening)
            .execute(&mut conn)
            .await
            .unwrap_err();
        assert!(
            is_permission_denied(&err),
            "expected 42501 for `{sql}`, got: {err:?}"
        );
    }

    // Append + read on the audit trail still work (Gate-2 records wallet screens).
    sqlx::query(
        "INSERT INTO wallet_screenings (id, tenant_id, chain, address, result) \
         VALUES ($1, $2, 'ethereum', '0xappend', 'clear')",
    )
    .bind(Uuid::now_v7())
    .bind(s.tenant)
    .execute(&mut conn)
    .await
    .expect("app login role may append a wallet screening");

    // Positive control: dola_app CAN do full DML on a non-sensitive table. This
    // guards against a globally-broken grant masquerading as a passing deny test
    // (if the role could do *nothing*, every deny above would pass for the wrong
    // reason).
    let throwaway = Uuid::now_v7();
    sqlx::query("INSERT INTO tenants (id, name) VALUES ($1, $2)")
        .bind(throwaway)
        .bind("dola60-app-dml-control")
        .execute(&mut conn)
        .await
        .expect("app login role may INSERT a non-sensitive row");
    sqlx::query("UPDATE tenants SET name = $2 WHERE id = $1")
        .bind(throwaway)
        .bind("dola60-app-dml-control-updated")
        .execute(&mut conn)
        .await
        .expect("app login role may UPDATE a non-sensitive row");
    let affected = sqlx::query("DELETE FROM tenants WHERE id = $1")
        .bind(throwaway)
        .execute(&mut conn)
        .await
        .expect("app login role may DELETE a non-sensitive row")
        .rows_affected();
    assert_eq!(affected, 1, "positive control row should have been deleted");
}

/// The compliance login role connecting directly inherits dola_compliance: it is
/// the only role that may read the PII vault and append audit rows — yet
/// immutability still binds it (no UPDATE *and* no DELETE on the trail).
#[tokio::test]
async fn compliance_login_role_reads_pii_appends_but_cannot_mutate_or_delete() {
    let Some(u) = urls() else {
        eprintln!(
            "skipping: DATABASE_URL / APP_DATABASE_URL / COMPLIANCE_DATABASE_URL not all set"
        );
        return;
    };
    let s = seed(&u.owner).await;
    let mut conn = PgConnection::connect(&u.compliance)
        .await
        .expect("connect as COMPLIANCE_DATABASE_URL (dola_compliance_login)");

    assert_not_superuser(&mut conn, "compliance").await;

    // Positive: read the PII vault.
    let row = sqlx::query("SELECT ciphertext FROM kyc_pii WHERE id = $1")
        .bind(s.pii)
        .fetch_one(&mut conn)
        .await
        .expect("compliance login role may SELECT kyc_pii");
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
    .expect("compliance login role may append a screening result");

    // Negative: immutability binds the compliance role too — no UPDATE and no
    // DELETE (the DELETE negative is the symmetry the DOLA-60 thread asked for).
    let err = sqlx::query("UPDATE kyc_screening_results SET result = 'failed' WHERE id = $1")
        .bind(s.screening)
        .execute(&mut conn)
        .await
        .expect_err("compliance login role must not UPDATE the audit trail");
    assert!(is_permission_denied(&err), "expected 42501, got: {err:?}");

    let err = sqlx::query("DELETE FROM kyc_screening_results WHERE id = $1")
        .bind(s.screening)
        .execute(&mut conn)
        .await
        .expect_err("compliance login role must not DELETE the audit trail");
    assert!(is_permission_denied(&err), "expected 42501, got: {err:?}");
}
