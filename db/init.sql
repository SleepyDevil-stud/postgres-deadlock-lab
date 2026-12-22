-- Повторный запуск сохраняет переводы, версии и текущие остатки.
BEGIN;
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
CREATE SCHEMA IF NOT EXISTS deadlock_lab;
SET LOCAL search_path TO deadlock_lab;

CREATE TABLE IF NOT EXISTS accounts (
    account_id BIGSERIAL PRIMARY KEY,
    balance NUMERIC(14,2) NOT NULL CHECK (balance >= 0),
    owner_name TEXT NOT NULL,
    version INT NOT NULL DEFAULT 0,
    is_hotspot BOOLEAN NOT NULL DEFAULT false
);
CREATE TABLE IF NOT EXISTS transfers (
    transfer_id BIGSERIAL PRIMARY KEY,
    from_account_id BIGINT NOT NULL REFERENCES accounts(account_id),
    to_account_id BIGINT NOT NULL REFERENCES accounts(account_id),
    amount NUMERIC(14,2) NOT NULL CHECK (amount > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    status TEXT NOT NULL,
    CHECK (from_account_id <> to_account_id)
);
CREATE TABLE IF NOT EXISTS audit_log (
    id BIGSERIAL PRIMARY KEY,
    transfer_id BIGINT NOT NULL REFERENCES transfers(transfer_id),
    event_type TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS hotspot_accounts (
    account_id BIGINT PRIMARY KEY REFERENCES accounts(account_id)
);
CREATE INDEX IF NOT EXISTS ix_transfers_from ON transfers(from_account_id);
CREATE INDEX IF NOT EXISTS ix_transfers_to ON transfers(to_account_id);
CREATE INDEX IF NOT EXISTS ix_audit_transfer ON audit_log(transfer_id);

-- Один и тот же источник начальных данных для первой загрузки и сброса.
CREATE OR REPLACE FUNCTION seed_accounts() RETURNS void LANGUAGE plpgsql
SET search_path = deadlock_lab AS $$
BEGIN
    INSERT INTO accounts (account_id, balance, owner_name, is_hotspot)
    SELECT id, 10000.00, 'owner_' || id, id BETWEEN 1 AND 30
    FROM generate_series(1, 2000) AS s(id)
    ON CONFLICT (account_id) DO NOTHING;
    INSERT INTO hotspot_accounts (account_id)
    SELECT account_id FROM accounts WHERE account_id BETWEEN 1 AND 30
    ON CONFLICT DO NOTHING;
    PERFORM setval(pg_get_serial_sequence('accounts','account_id'),
                   GREATEST((SELECT max(account_id) FROM accounts),
                            (SELECT last_value FROM accounts_account_id_seq)), true);
END;
$$;
SELECT seed_accounts();
COMMIT;
