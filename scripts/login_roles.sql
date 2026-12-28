-- login_roles.sql — connection-role cutover (DOLA-60).
--
-- Creates the per-group, NON-superuser, NON-owner LOGIN roles that services
-- actually connect as, and GRANTs each membership in the matching DOLA-52 group
-- role (migrations/0006_compliance_rbac.sql) with INHERIT — so the group's
-- privileges apply automatically on connect, no `SET ROLE` needed at runtime.
--
-- WHY THIS FILE EXISTS (the DOLA-58 finding it closes):
--   0006 defines the `dola_app` / `dola_compliance` group roles and the REVOKEs,
--   and the grants provably bite — but only via `SET ROLE`. In the deployment,
--   services + CI connected as `zizuh`, a SUPERUSER, which BYPASSES every
--   GRANT/REVOKE. A migration that defines roles nobody connects as does not
--   close DOLA-22. This file makes the boundary bind: services connect as a
--   login role that is a plain member of a group role and can never reach
--   superuser (no `RESET ROLE` escape hatch — these roles simply are not super).
--
-- POSTURE / SECRETS:
--   These LOGIN roles need a password. This file commits NO production secret:
--   the password is a psql variable with a dev-only default (same posture as the
--   `zizuh:zizuh` dev credential already in docker-compose.yml). Production runs
--   this same file with the password injected from the secret store, e.g.:
--     psql "$OWNER_DATABASE_URL" \
--       -v app_login_pw="$DOLA_APP_DB_PASSWORD" \
--       -v compliance_login_pw="$DOLA_COMPLIANCE_DB_PASSWORD" \
--       -f scripts/login_roles.sql
--   Run as the OWNER/bootstrap role (it GRANTs group membership and ALTERs the
--   login roles). Re-runnable: guarded CREATE + idempotent ALTER/GRANT, so the
--   dev `make setup` loop and CI re-apply it as a clean no-op.
--
--   Per-service login roles (api/executor/.../deliverer each its own role) are a
--   pure *attribution* refinement over these two group-login roles — each would
--   just be another LOGIN member of the same group, with an identical privilege
--   boundary. Deferred (see the DOLA-60 thread); two group-login roles already
--   deliver the security property: connect as a non-superuser group member.

-- Dev-only password defaults. Overridden by `-v app_login_pw=...` /
-- `-v compliance_login_pw=...` (from the secret store) in any real deployment.
\if :{?app_login_pw}
\else
  \set app_login_pw 'dola_app'
\endif
\if :{?compliance_login_pw}
\else
  \set compliance_login_pw 'dola_compliance'
\endif

-- ===========================================================================
-- App-tier login role: the order / delivery / settlement / reconciler flow.
-- Member of dola_app => no kyc_pii access, append-only on the audit trails.
-- ===========================================================================
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'dola_app_login') THEN
        -- NOSUPERUSER NOCREATEDB NOCREATEROLE are PG defaults for CREATE ROLE,
        -- stated explicitly so the least-privilege intent is auditable in DDL.
        CREATE ROLE dola_app_login LOGIN INHERIT
            NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS;
    END IF;
END
$$;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'dola_compliance_login') THEN
        CREATE ROLE dola_compliance_login LOGIN INHERIT
            NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS;
    END IF;
END
$$;

-- Set/rotate the password every run so dev and the secret-store value stay in
-- sync (idempotent). Re-assert the non-superuser attributes defensively in case
-- a role pre-existed with looser settings.
ALTER ROLE dola_app_login        WITH LOGIN INHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS PASSWORD :'app_login_pw';
ALTER ROLE dola_compliance_login WITH LOGIN INHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS PASSWORD :'compliance_login_pw';

-- Group membership: INHERIT means the group's GRANT/REVOKE set applies on
-- connect with no SET ROLE. (GRANT role-to-role is idempotent.)
GRANT dola_app        TO dola_app_login;
GRANT dola_compliance TO dola_compliance_login;

-- Deliberately NOT members of each other or of any owner/superuser role: a
-- login role can only ever reach exactly its group's privileges, and (unlike a
-- superuser doing SET ROLE) has no RESET-ROLE path back to higher privilege.
