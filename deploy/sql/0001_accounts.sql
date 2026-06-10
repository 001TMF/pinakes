-- Pinakes hosted-service auth/metering schema — migration 0001.
--
-- SCOPE (this stream's lane): the hosted-service ACCOUNTS / AUTH / METERING tables
-- that back the human dashboard (Firebase Auth) and machine API-key auth. The
-- engine-data tables — manifest index, connector registry, identifier graph — are
-- the CORE stream's lane and are intentionally NOT defined here; this file owns
-- only the commercial/operational layer.
--
-- AUTH MODEL:
--   * Machine (primary): API keys, prefix `pk_live_`. Only the SHA-256 HASH is
--     stored (api_keys.key_hash) — the raw key is shown once at creation and never
--     persisted. The API validates a presented key by hashing it and looking up the
--     hash. There is NO way to recover a key from this table.
--   * Human (dashboard): Firebase Auth. accounts.firebase_uid maps a Firebase user
--     to a Pinakes account; the dashboard sends a Firebase ID token, the API
--     verifies it and resolves the account.
--
-- Apply: psql "$DATABASE_URL" -f deploy/sql/0001_accounts.sql

BEGIN;

CREATE EXTENSION IF NOT EXISTS citext; -- case-insensitive email

-- ---- plans / tiers ---------------------------------------------------------
-- Free / Developer / Team (PRD §11). Quotas here are EXAMPLES — reconcile the
-- exact limits with the core metering code before go-live (Stage 4).
CREATE TABLE IF NOT EXISTS plans (
    id                    text PRIMARY KEY,            -- 'free' | 'developer' | 'team'
    display_name          text NOT NULL,
    monthly_request_quota bigint,                      -- NULL = unlimited
    rps_limit             integer,                     -- per-key downstream token-bucket rate
    price_cents           integer NOT NULL DEFAULT 0,  -- monthly; billing wires in at Stage 4
    created_at            timestamptz NOT NULL DEFAULT now()
);

INSERT INTO plans (id, display_name, monthly_request_quota, rps_limit, price_cents) VALUES
    ('free',      'Free',         100000,    5,  0),
    ('developer', 'Developer',   2000000,   25,  2900),
    ('team',      'Team',          NULL,    100, 9900)
ON CONFLICT (id) DO NOTHING;

-- ---- accounts --------------------------------------------------------------
CREATE TABLE IF NOT EXISTS accounts (
    id           uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    email        citext NOT NULL UNIQUE,
    firebase_uid text UNIQUE,                           -- set after first Firebase login
    plan_id      text NOT NULL REFERENCES plans (id) DEFAULT 'free',
    status       text NOT NULL DEFAULT 'active'         -- 'active' | 'suspended'
                 CHECK (status IN ('active', 'suspended')),
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS accounts_firebase_uid_idx ON accounts (firebase_uid);

-- ---- api_keys --------------------------------------------------------------
-- key_hash = lower-hex SHA-256 of the full presented key. key_prefix is the
-- public, non-secret identifier shown in the dashboard (e.g. 'pk_live_AbCd…') so a
-- user can tell keys apart without ever exposing the secret.
CREATE TABLE IF NOT EXISTS api_keys (
    id          uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    account_id  uuid NOT NULL REFERENCES accounts (id) ON DELETE CASCADE,
    key_prefix  text NOT NULL,                          -- display only (NOT the secret)
    key_hash    text NOT NULL UNIQUE,                   -- sha256(full key); the only stored form
    name        text NOT NULL DEFAULT '',               -- user label
    created_at  timestamptz NOT NULL DEFAULT now(),
    last_used_at timestamptz,
    revoked_at  timestamptz                             -- NULL = active
);
CREATE INDEX IF NOT EXISTS api_keys_account_idx ON api_keys (account_id);
-- Fast active-key lookup on the auth hot path.
CREATE INDEX IF NOT EXISTS api_keys_active_hash_idx ON api_keys (key_hash) WHERE revoked_at IS NULL;

-- ---- usage_events ----------------------------------------------------------
-- One row per metered unit of work (a resolve/retrieve), for quota enforcement
-- and billing. Append-only; partition by month at scale (Stage 4/5).
CREATE TABLE IF NOT EXISTS usage_events (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    account_id  uuid NOT NULL REFERENCES accounts (id) ON DELETE CASCADE,
    api_key_id  uuid REFERENCES api_keys (id) ON DELETE SET NULL,
    occurred_at timestamptz NOT NULL DEFAULT now(),
    source      text,                                   -- e.g. 'ncbi_virus', 'arxiv'
    op_kind     text,                                   -- e.g. 'resolve', 'asset'
    op_count    integer NOT NULL DEFAULT 1,
    bytes       bigint NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS usage_events_account_time_idx ON usage_events (account_id, occurred_at);

-- updated_at maintenance for accounts.
CREATE OR REPLACE FUNCTION set_updated_at() RETURNS trigger AS $$
BEGIN
    NEW.updated_at := now();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS accounts_set_updated_at ON accounts;
CREATE TRIGGER accounts_set_updated_at
    BEFORE UPDATE ON accounts
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

COMMIT;
