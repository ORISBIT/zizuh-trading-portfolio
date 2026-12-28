-- 0005_compliance.sql — KYC/KYB compliance layer (DOLA-18).
--
-- Forward-only and additive: new tables plus one nullable-with-default column on
-- `orders`. Nothing existing is rewritten, so applying this on a populated dev
-- DB is a no-op for the order flow — every existing order defaults to
-- `compliance_status = 'not_required'`, matching `KYC_ENFORCEMENT=off`.
--
-- Re-runnable: every object uses `IF NOT EXISTS` (matching 0002/0003), so the
-- `make migrate` loop stays green on a re-apply.
--
-- PII posture (Lei 9.613/1998, COAF):
--   * We store *verdicts* and opaque provider references, never raw applicant
--     documents/names. Raw dossiers stay with the KYC provider.
--   * `kyc_pii` is the ONLY table that may hold encrypted PII (envelope-encrypted
--     bytea + key reference). Plaintext PII is never written here. Read access is
--     RBAC-restricted at the role/grant layer (deployment concern, not this DDL).
--   * `kyc_screening_results` and `wallet_screenings` are append-only audit
--     trails (writers only INSERT). Retain ≥5 years; enforce immutability via
--     role grants (REVOKE UPDATE/DELETE from the app role).

-- ---------------------------------------------------------------------------
-- KYB: per-tenant business onboarding. No production API key until verified
-- (the onboarding gate reads `status`). `kyc_mode` records whether DOLA runs
-- KYC for the tenant's users (`managed`) or the tenant attests it (`attested`).
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS tenant_kyb (
    id            UUID PRIMARY KEY,
    tenant_id     UUID NOT NULL REFERENCES tenants(id),
    kyc_mode      TEXT NOT NULL DEFAULT 'managed'
                      CHECK (kyc_mode IN ('managed', 'attested')),
    status        TEXT NOT NULL DEFAULT 'pending'
                      CHECK (status IN ('pending', 'verified', 'rejected', 'suspended')),
    risk_rating   TEXT CHECK (risk_rating IN ('low', 'medium', 'high')),
    -- Opaque provider-side applicant/company id; carries no PII.
    provider_ref  TEXT,
    verified_at   TIMESTAMPTZ,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id)
);

-- ---------------------------------------------------------------------------
-- KYC subjects: an end user being screened, scoped to a tenant. We key on the
-- tenant's own opaque `external_user_ref` (same value as orders.external_user_ref
-- — not PII on our side) and the provider's opaque applicant id.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS kyc_subjects (
    id                 UUID PRIMARY KEY,
    tenant_id          UUID NOT NULL REFERENCES tenants(id),
    external_user_ref  TEXT,
    -- Opaque provider applicant id; the correlation key for inbound webhooks.
    provider_ref       TEXT,
    -- Mirrors compliance.ComplianceStatus (off-table values never used here).
    status             TEXT NOT NULL DEFAULT 'pending'
                           CHECK (status IN ('pending', 'cleared', 'on_hold', 'rejected')),
    identity_status    TEXT NOT NULL DEFAULT 'pending'
                           CHECK (identity_status IN ('verified', 'pending', 'failed')),
    sanctions_status   TEXT NOT NULL DEFAULT 'pending'
                           CHECK (sanctions_status IN ('clear', 'pending', 'potential_match', 'confirmed_hit')),
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, provider_ref),
    UNIQUE (tenant_id, external_user_ref)
);
CREATE INDEX IF NOT EXISTS idx_kyc_subjects_tenant ON kyc_subjects(tenant_id);

-- ---------------------------------------------------------------------------
-- Encrypted PII vault. The ONLY place PII may live, and only envelope-encrypted.
-- One row per subject. RBAC-restricted (grants), not readable by the order flow.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS kyc_pii (
    id            UUID PRIMARY KEY,
    subject_id    UUID NOT NULL REFERENCES kyc_subjects(id),
    -- Envelope-encrypted blob (provider applicant snapshot / minimal PII).
    -- Plaintext is never written. `key_id` names the data key used.
    ciphertext    BYTEA NOT NULL,
    key_id        TEXT NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (subject_id)
);

-- ---------------------------------------------------------------------------
-- Append-only screening audit (identity / sanctions / PEP / adverse-media).
-- Stores the verdict + an opaque pointer to the provider's full result, never
-- the result body. Immutability enforced via role grants.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS kyc_screening_results (
    id            UUID PRIMARY KEY,
    subject_id    UUID NOT NULL REFERENCES kyc_subjects(id),
    check_type    TEXT NOT NULL
                      CHECK (check_type IN ('identity', 'sanctions', 'pep', 'adverse_media')),
    result        TEXT NOT NULL
                      CHECK (result IN ('clear', 'pending', 'potential_match', 'confirmed_hit', 'verified', 'failed')),
    -- Opaque provider references — correlation only, no PII.
    provider_ref  TEXT,
    result_ref    TEXT,
    decided_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_kyc_screening_subject ON kyc_screening_results(subject_id);

-- ---------------------------------------------------------------------------
-- Append-only destination-wallet screens (Gate 2). A wallet address is public,
-- pseudonymous chain data (already implied by the delivery target), not PII.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS wallet_screenings (
    id            UUID PRIMARY KEY,
    tenant_id     UUID NOT NULL REFERENCES tenants(id),
    order_id      UUID REFERENCES orders(id),
    chain         TEXT NOT NULL,
    address       TEXT NOT NULL,
    asset         TEXT,
    result        TEXT NOT NULL
                      CHECK (result IN ('clear', 'pending', 'flagged', 'blocked')),
    risk          TEXT CHECK (risk IN ('low', 'medium', 'high')),
    provider_ref  TEXT,
    decided_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_wallet_screenings_order ON wallet_screenings(order_id);
CREATE INDEX IF NOT EXISTS idx_wallet_screenings_address ON wallet_screenings(chain, address);

-- ---------------------------------------------------------------------------
-- Compliance review surface. A case opens when a gate lands `on_hold`/`rejected`;
-- an analyst resolves it. `reason_codes` are the PII-free gate codes
-- (compliance.GateReason). The COAF/SAR reporting hook is `reported_at` +
-- `report_ref` (a filing reference, never the report contents).
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS compliance_cases (
    id            UUID PRIMARY KEY,
    tenant_id     UUID NOT NULL REFERENCES tenants(id),
    subject_id    UUID REFERENCES kyc_subjects(id),
    order_id      UUID REFERENCES orders(id),
    gate          TEXT NOT NULL CHECK (gate IN ('pay_in', 'delivery', 'kyb', 'monitoring')),
    reason_codes  JSONB NOT NULL DEFAULT '[]'::jsonb,
    status        TEXT NOT NULL DEFAULT 'open'
                      CHECK (status IN ('open', 'in_review', 'cleared', 'rejected', 'reported')),
    -- Analyst identity (operator id/email) and PII-free resolution note.
    assigned_to   TEXT,
    resolution    TEXT,
    -- COAF/SAR hook: set when a suspicious-activity report is filed.
    reported_at   TIMESTAMPTZ,
    report_ref    TEXT,
    opened_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    resolved_at   TIMESTAMPTZ,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_compliance_cases_open
    ON compliance_cases(tenant_id) WHERE status IN ('open', 'in_review');

-- ---------------------------------------------------------------------------
-- Additive: per-order compliance state, separate from the execution lifecycle.
-- The gates read/write this; `not_required` is the safe default so every
-- existing order and every `KYC_ENFORCEMENT=off` order is unaffected.
-- ---------------------------------------------------------------------------
ALTER TABLE orders
    ADD COLUMN IF NOT EXISTS compliance_status TEXT NOT NULL DEFAULT 'not_required'
        CHECK (compliance_status IN ('not_required', 'pending', 'cleared', 'on_hold', 'rejected'));
