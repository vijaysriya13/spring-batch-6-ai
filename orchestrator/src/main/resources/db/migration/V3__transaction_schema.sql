-- Transaction table: one row per financial transaction record.
-- ON CONFLICT (transaction_id) DO NOTHING on the worker side ensures idempotent re-processing.
CREATE TABLE IF NOT EXISTS transaction (
    transaction_id      VARCHAR(64)    PRIMARY KEY,
    account_id          VARCHAR(64)    NOT NULL,
    transaction_date    DATE           NOT NULL,
    transaction_type    VARCHAR(32),
    amount              NUMERIC(18, 4),
    currency            VARCHAR(3),
    merchant_name       VARCHAR(255),
    merchant_category   VARCHAR(128),
    description         VARCHAR(512),
    reference_number    VARCHAR(128),
    status              VARCHAR(32),
    channel             VARCHAR(32),
    created_at          TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_transaction_account_id ON transaction (account_id);
CREATE INDEX IF NOT EXISTS idx_transaction_date       ON transaction (transaction_date);
