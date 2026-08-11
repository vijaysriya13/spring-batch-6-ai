-- Customer landing table plus the derivation framework.
--
-- Landing tables are APPEND-ONLY: keyed on (business key, biz_date) and interval-partitioned
-- on biz_date, so each daily snapshot adds a slice rather than updating rows in place. That is
-- what makes the existing insert-only MERGE correct — a retried chunk re-inserting the same
-- (key, date) is a no-op — and lets a derivation read exactly one pruned partition.

CREATE TABLE customer (
    customer_nbr VARCHAR2(64)  NOT NULL,
    first_name   VARCHAR2(128),
    middle_name  VARCHAR2(128),
    last_name    VARCHAR2(128),
    full_name    VARCHAR2(384),
    biz_date     DATE          NOT NULL,
    created_at   TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    CONSTRAINT pk_customer PRIMARY KEY (customer_nbr, biz_date) USING INDEX LOCAL
)
PARTITION BY RANGE (biz_date)
INTERVAL (NUMTODSINTERVAL(1, 'DAY'))
(PARTITION p_initial VALUES LESS THAN (DATE '2026-01-01'));

-- `account` is recreated append-only. The primary key MUST include biz_date: matching on
-- account_id alone would find day one's row on day two, insert nothing, and leave the
-- derivation gate waiting forever with no error logged anywhere.
DROP TABLE account;

CREATE TABLE account (
    account_id        VARCHAR2(64) NOT NULL,     -- 1
    customer_id       VARCHAR2(64),              -- 2
    first_name        VARCHAR2(255),             -- 3
    last_name         VARCHAR2(255),             -- 4
    email             VARCHAR2(320),             -- 5
    phone             VARCHAR2(64),              -- 6
    address_line1     VARCHAR2(255),             -- 7
    address_line2     VARCHAR2(255),             -- 8
    city              VARCHAR2(128),             -- 9
    state             VARCHAR2(128),             -- 10
    postal_code       VARCHAR2(32),              -- 11
    country           VARCHAR2(64),              -- 12
    account_type      VARCHAR2(64),              -- 13
    account_status    VARCHAR2(32),              -- 14
    currency          VARCHAR2(3),               -- 15
    balance           NUMBER(18,2),              -- 16
    available_balance NUMBER(18,2),              -- 17
    credit_limit      NUMBER(18,2),              -- 18
    interest_rate     NUMBER(6,4),               -- 19
    open_date         DATE,                      -- 20
    last_activity_date DATE,                     -- 21
    close_date        DATE,                      -- 22
    branch_code       VARCHAR2(64),              -- 23
    product_code      VARCHAR2(64),              -- 24
    risk_score        NUMBER(10),                -- 25
    overdraft_limit   NUMBER(18,2),              -- 26
    is_active         NUMBER(1) CHECK (is_active IN (0,1)),   -- 27
    is_dormant        NUMBER(1) CHECK (is_dormant IN (0,1)),  -- 28
    kyc_status        VARCHAR2(32),              -- 29
    tax_id            VARCHAR2(64),              -- 30
    nationality       VARCHAR2(64),              -- 31
    date_of_birth     DATE,                      -- 32
    employment_status VARCHAR2(64),              -- 33
    annual_income     NUMBER(18,2),              -- 34
    created_at        TIMESTAMP WITH TIME ZONE,  -- 35
    updated_at        TIMESTAMP WITH TIME ZONE,  -- 36
    biz_date          DATE NOT NULL,             -- 37 (feed handoff date)
    CONSTRAINT pk_account PRIMARY KEY (account_id, biz_date) USING INDEX LOCAL
)
PARTITION BY RANGE (biz_date)
INTERVAL (NUMTODSINTERVAL(1, 'DAY'))
(PARTITION p_initial VALUES LESS THAN (DATE '2026-01-01'));

-- Drives the per-range join from customer into account. Without it each chunk full-scans
-- every account partition.
CREATE INDEX idx_account_customer ON account (customer_id, biz_date) LOCAL;

-- ── Derived table + its archive ──────────────────────────────────────────────────────────
-- customer_name is current-state and 1:N on account: one row per customer/account pair.
CREATE TABLE customer_name (
    customer_nbr   VARCHAR2(64) NOT NULL,
    account_number VARCHAR2(64) NOT NULL,
    first_name     VARCHAR2(128),
    middle_name    VARCHAR2(128),
    last_name      VARCHAR2(128),
    full_name      VARCHAR2(384),
    updated_at     TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    CONSTRAINT pk_customer_name PRIMARY KEY (customer_nbr, account_number)
);

-- processing_date in the primary key is what makes a retried chunk overwrite its own
-- snapshot instead of duplicating it.
CREATE TABLE archival_customer_name (
    customer_nbr    VARCHAR2(64) NOT NULL,
    account_number  VARCHAR2(64) NOT NULL,
    first_name      VARCHAR2(128),
    middle_name     VARCHAR2(128),
    last_name       VARCHAR2(128),
    full_name       VARCHAR2(384),
    processing_date DATE NOT NULL,
    archived_at     TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    CONSTRAINT pk_arch_customer_name
        PRIMARY KEY (customer_nbr, account_number, processing_date)
);

-- ── Derivation scheduling ────────────────────────────────────────────────────────────────
CREATE TABLE derivation_run (
    id            NUMBER(19) GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    biz_date      DATE         NOT NULL,
    name          VARCHAR2(64) NOT NULL,
    state         VARCHAR2(20) DEFAULT 'PROCESSING' NOT NULL,
    total_chunks  NUMBER(10),
    started_at    TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    completed_at  TIMESTAMP WITH TIME ZONE,
    error_message VARCHAR2(2000),
    -- makes gate evaluation idempotent: a repeated reaper tick cannot double-queue a run
    CONSTRAINT uq_derivation_run UNIQUE (biz_date, name)
);

-- Mirrors ingestion_chunk so claiming, leasing and reaper recovery are the same shape.
CREATE TABLE derivation_chunk (
    id               NUMBER(19) GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id           NUMBER(19)   NOT NULL REFERENCES derivation_run(id),
    chunk_index      NUMBER(10)   NOT NULL,
    range_start      VARCHAR2(64) NOT NULL,   -- inclusive
    range_end        VARCHAR2(64),            -- exclusive; NULL = final, open-ended chunk
    state            VARCHAR2(20) DEFAULT 'PENDING' NOT NULL,
    claimed_by       VARCHAR2(255),
    lease_expires_at TIMESTAMP WITH TIME ZONE,
    attempts         NUMBER(5) DEFAULT 0 NOT NULL,
    rows_archived    NUMBER(19),
    rows_written     NUMBER(19),
    completed_at     TIMESTAMP WITH TIME ZONE,
    error_message    VARCHAR2(2000),
    CONSTRAINT uq_derivation_chunk UNIQUE (run_id, chunk_index)
);

CREATE INDEX idx_dchunk_pending    ON derivation_chunk (state, run_id, chunk_index);
CREATE INDEX idx_dchunk_inprogress ON derivation_chunk (state, lease_expires_at);
