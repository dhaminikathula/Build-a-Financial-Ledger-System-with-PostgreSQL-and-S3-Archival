-- =============================================================================
-- 02_seed.sql
-- Financial Ledger System – Initial Seed Data
-- Provides realistic starting balances for integration testing.
-- Executed automatically after 01_schema.sql on container startup.
-- =============================================================================

-- Insert initial accounts using INSERT ... ON CONFLICT DO NOTHING so the
-- script is idempotent and safe to re-run without causing duplicate-key errors.
INSERT INTO accounts (account_id, account_name, balance)
VALUES
    (101, 'Alice Johnson',   500.00),   -- Sufficient funds for transfers
    (102, 'Bob Smith',       100.00),   -- Moderate balance
    (103, 'Carol Williams',    0.00),   -- Zero balance – tests overdraft guard
    (104, 'David Lee',      1000.00),   -- High balance for large transfers
    (105, 'Eve Martinez',    250.00)    -- Mid-range balance
ON CONFLICT (account_id) DO NOTHING;
