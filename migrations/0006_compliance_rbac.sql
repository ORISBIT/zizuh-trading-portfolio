-- 0006_compliance_rbac.sql — RBAC isolation of `kyc_pii` + append-only
-- immutability for the compliance audit tables (DOLA-52). Enforce prerequisite
-- for DOLA-19; turns the deployment comments left in 0005_compliance.sql
-- (lines ~16/19/85) into real, testable role grants.
--
-- Threat model closed here:
--   * Broken Access Control / Least Privilege — the order/delivery flow could
--     read encrypted applicant PII from `kyc_pii`.
--   * Repudiation — `kyc_screening_results` / `wallet_screenings` are the AML
--     audit trail; if any runtime role can UPDATE/DELETE them, the append-only
--     guarantee the program depends on is defeated.
--
-- Posture: deny-by-default. Two least-privilege group roles carry privileges
-- (not credentials); the bootstrap/owner role keeps full DDL. Table ownership
-- stays with the migration runner, so REVOKE actually bites the group roles
-- (an owner or superuser would bypass grants — the group roles are neither).
--
-- Re-runnable: `CREATE ROLE` has no `IF NOT EXISTS`, so each role is created in
-- a guarded DO block; every GRANT/REVOKE is idempotent. The `make migrate` loop
-- and CI re-apply every file, so this must be a clean no-op on re-run.

-- ===========================================================================
-- 1. Least-privilege group roles (NOLOGIN; privileges, not credentials).
-- ===========================================================================
-- These are privilege containers, NOT login accounts — they hold NO password,
-- so this migration commits no secret. Deployment creates the per-service LOGIN
-- roles out of band (password from the secret store) and GRANTs them membership
-- in the matching group role:
--   * order / delivery / API / settlement / reconciler flow -> member of dola_app
--   * compliance / screening / PII worker                   -> member of dola_compliance
-- A login role that INHERITs its group needs no SET ROLE. For the single-role
-- MVP (services still connect as the bootstrap role today), the same boundary
-- is exercised with `SET ROLE dola_app|dola_compliance` right after connect —
-- which is exactly what crates/compliance/tests/rbac_pg.rs asserts.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'dola_app') THEN
        CREATE ROLE dola_app NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'dola_compliance') THEN
        CREATE ROLE dola_compliance NOLOGIN;
    END IF;
END
$$;

-- Let whoever runs migrations (and, in the MVP, the services) assume either
-- role via `SET ROLE`. Superusers can SET ROLE unconditionally; this membership
-- is what makes it work for a non-superuser bootstrap/login role too. Privileges
-- do NOT leak the other way: SET ROLE drops the session's own privileges down to
-- exactly the named role's (a superuser even loses superuser for the session).
GRANT dola_app TO CURRENT_USER;
GRANT dola_compliance TO CURRENT_USER;

-- ===========================================================================
-- 2. Deny-by-default: nothing for PUBLIC on the sensitive tables.
-- ===========================================================================
-- PUBLIC gets no table privileges by default, but we state it explicitly on the
-- PII vault and the append-only audit trails so the intent is auditable in DDL.
REVOKE ALL ON kyc_pii, kyc_screening_results, wallet_screenings FROM PUBLIC;

-- ===========================================================================
-- 3. dola_app — the order / delivery / settlement / reconciler flow.
--    Operational DML on every table EXCEPT: zero access to kyc_pii, and
--    append-only (no UPDATE/DELETE) on the compliance audit trails.
-- ===========================================================================
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO dola_app;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO dola_app;

-- PII vault: the order flow must never read or write applicant PII.
REVOKE ALL PRIVILEGES ON kyc_pii FROM dola_app;

-- Append-only audit trails: INSERT + SELECT only, never mutate or erase.
REVOKE UPDATE, DELETE ON kyc_screening_results FROM dola_app;
REVOKE UPDATE, DELETE ON wallet_screenings     FROM dola_app;

-- ===========================================================================
-- 4. dola_compliance — the screening / PII worker. Everything dola_app can do,
--    PLUS read+write the PII vault. Still append-only on the audit trails: the
--    immutability guarantee binds the compliance role too (a SAR investigation
--    must not be able to rewrite the screening history it relies on).
-- ===========================================================================
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO dola_compliance;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO dola_compliance;

-- PII vault: read + append only. PII is immutable once written (a re-screen is a
-- new subject row); the retention/erasure purge is a separate, owner-run
-- maintenance path (see DOLA-37), not a runtime privilege.
REVOKE ALL PRIVILEGES ON kyc_pii FROM dola_compliance;
GRANT SELECT, INSERT ON kyc_pii TO dola_compliance;

-- Audit trails stay append-only for the compliance role as well.
REVOKE UPDATE, DELETE ON kyc_screening_results FROM dola_compliance;
REVOKE UPDATE, DELETE ON wallet_screenings     FROM dola_compliance;

-- ===========================================================================
-- 5. NEW TABLES — deny-by-default convention (no ALTER DEFAULT PRIVILEGES, on
--    purpose). A future migration that adds a table the services use MUST grant
--    the needed privileges to dola_app / dola_compliance in that migration, and
--    MUST lock down any new PII or append-only audit table the same way this one
--    does. A missing grant fails loudly (permission denied) — the safe
--    direction — instead of a silent over-grant that nobody notices.
-- ===========================================================================
