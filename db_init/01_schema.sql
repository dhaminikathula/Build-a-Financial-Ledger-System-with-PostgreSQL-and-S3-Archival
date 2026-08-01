-- =============================================================================
-- 01_schema.sql
-- Financial Ledger System – Database Schema
-- Enforces strict data integrity via CHECK constraints and FOREIGN KEYS.
-- This script is automatically executed on first container startup.
-- =============================================================================

-- ---------------------------------------------------------------------------
-- TABLE: accounts
-- Stores account balances. The CHECK constraint on `balance` is the critical
-- database-level guard that prevents overdrafts regardless of application logic.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS accounts (
    account_id   INTEGER          NOT NULL,
    account_name VARCHAR(255)     NOT NULL,
    balance      NUMERIC(15, 2)   NOT NULL DEFAULT 0.00,

    -- Primary key guarantees uniqueness per account
    CONSTRAINT pk_accounts PRIMARY KEY (account_id),

    -- CRITICAL INTEGRITY CONSTRAINT:
    -- Prevents the balance from ever going below zero at the database level.
    -- Even if application code has a bug, this constraint will throw an
    -- IntegrityError / CheckViolation and trigger a ROLLBACK.
    CONSTRAINT chk_balance_non_negative CHECK (balance >= 0)
);

-- ---------------------------------------------------------------------------
-- TABLE: ledger_transactions
-- Immutable audit log of every attempted transfer (SUCCESS or FAILED).
-- Foreign keys ensure that only real, existing accounts can participate.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ledger_transactions (
    tx_id           VARCHAR(255)     NOT NULL,
    from_account_id INTEGER          NOT NULL,
    to_account_id   INTEGER          NOT NULL,
    amount          NUMERIC(15, 2)   NOT NULL,
    status          VARCHAR(50)      NOT NULL,
    processed_at    TIMESTAMP        NOT NULL DEFAULT NOW(),

    -- Primary key prevents duplicate transaction IDs
    CONSTRAINT pk_ledger_transactions PRIMARY KEY (tx_id),

    -- FOREIGN KEY: sender must be a real account
    CONSTRAINT fk_from_account FOREIGN KEY (from_account_id)
        REFERENCES accounts (account_id)
        ON DELETE RESTRICT ON UPDATE CASCADE,

    -- FOREIGN KEY: receiver must be a real account
    CONSTRAINT fk_to_account FOREIGN KEY (to_account_id)
        REFERENCES accounts (account_id)
        ON DELETE RESTRICT ON UPDATE CASCADE,

    -- Amount must always be a positive value; zero or negative transfers forbidden
    CONSTRAINT chk_amount_positive CHECK (amount > 0),

    -- Status must be one of the allowed values
    CONSTRAINT chk_status_valid CHECK (status IN ('SUCCESS', 'FAILED'))
);

-- Indexes for common query patterns (audit log lookups, account history)
CREATE INDEX IF NOT EXISTS idx_lt_from_account ON ledger_transactions (from_account_id);
CREATE INDEX IF NOT EXISTS idx_lt_to_account   ON ledger_transactions (to_account_id);
CREATE INDEX IF NOT EXISTS idx_lt_status       ON ledger_transactions (status);
CREATE INDEX IF NOT EXISTS idx_lt_processed_at ON ledger_transactions (processed_at);
