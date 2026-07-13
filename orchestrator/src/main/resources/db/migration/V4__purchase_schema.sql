-- Purchase table: one row per product purchase.
-- The worker inserts with an IGNORE_ROW_ON_DUPKEY_INDEX hint on the primary key, giving
-- idempotent re-processing (the Oracle equivalent of the former ON CONFLICT DO NOTHING).
CREATE TABLE purchase (
    purchase_id         VARCHAR2(64)   PRIMARY KEY,
    account_id          VARCHAR2(64)   NOT NULL,
    product_id          VARCHAR2(64)   NOT NULL,
    product_name        VARCHAR2(255),
    category            VARCHAR2(128),
    quantity            NUMBER(10)     NOT NULL,
    unit_price          NUMBER(18, 4),
    total_amount        NUMBER(18, 4),
    purchase_date       DATE           NOT NULL,
    payment_method      VARCHAR2(32),
    status              VARCHAR2(32),
    created_at          TIMESTAMP WITH TIME ZONE
);

CREATE INDEX idx_purchase_account_id  ON purchase (account_id);
CREATE INDEX idx_purchase_date        ON purchase (purchase_date);
