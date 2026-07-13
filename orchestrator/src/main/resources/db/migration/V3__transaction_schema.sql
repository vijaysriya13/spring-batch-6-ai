-- Financial transaction table: one row per financial transaction record.
-- NOTE: `transaction` is an Oracle reserved word, so the table is named
-- `financial_transaction`. The worker inserts with an IGNORE_ROW_ON_DUPKEY_INDEX hint
-- on the primary key, giving idempotent re-processing (the Oracle equivalent of the
-- former Postgres ON CONFLICT (transaction_id) DO NOTHING).
CREATE TABLE financial_transaction (
    transaction_id      VARCHAR2(64)   PRIMARY KEY,
    account_id          VARCHAR2(64)   NOT NULL,
    transaction_date    DATE           NOT NULL,
    transaction_type    VARCHAR2(32),
    amount              NUMBER(18, 4),
    currency            VARCHAR2(3),
    merchant_name       VARCHAR2(255),
    merchant_category   VARCHAR2(128),
    description         VARCHAR2(512),
    reference_number    VARCHAR2(128),
    status              VARCHAR2(32),
    channel             VARCHAR2(32),
    created_at          TIMESTAMP WITH TIME ZONE
);

CREATE INDEX idx_transaction_account_id ON financial_transaction (account_id);
CREATE INDEX idx_transaction_date       ON financial_transaction (transaction_date);
