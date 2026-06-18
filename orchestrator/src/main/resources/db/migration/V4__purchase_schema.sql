-- Purchase table: one row per product purchase.
-- ON CONFLICT (purchase_id) DO NOTHING on the worker side ensures idempotent re-processing.
CREATE TABLE IF NOT EXISTS purchase (
    purchase_id         VARCHAR(64)    PRIMARY KEY,
    account_id          VARCHAR(64)    NOT NULL,
    product_id          VARCHAR(64)    NOT NULL,
    product_name        VARCHAR(255),
    category            VARCHAR(128),
    quantity            INTEGER        NOT NULL,
    unit_price          NUMERIC(18, 4),
    total_amount        NUMERIC(18, 4),
    purchase_date       DATE           NOT NULL,
    payment_method      VARCHAR(32),
    status              VARCHAR(32),
    created_at          TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_purchase_account_id  ON purchase (account_id);
CREATE INDEX IF NOT EXISTS idx_purchase_date        ON purchase (purchase_date);
