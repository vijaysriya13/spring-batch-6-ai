-- =====================================================================
-- Core ingestion coordination schema (owned by the orchestrator).
-- Oracle dialect (19c-compatible; also runs on Oracle Free 23ai).
-- =====================================================================

-- One row per discovered file.
CREATE TABLE file_manifest (
    id            NUMBER(19)   GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    file_name     VARCHAR2(512)  NOT NULL,
    file_path     VARCHAR2(1024) NOT NULL,
    file_type     VARCHAR2(64)   NOT NULL,          -- maps to an ingestion job (e.g. ACCOUNT)
    delimiter     VARCHAR2(4)    DEFAULT ',' NOT NULL, -- field delimiter (header/data/trailer)
    checksum      VARCHAR2(64)   NOT NULL,          -- SHA-256 hex
    total_lines   NUMBER(19),
    total_chunks  NUMBER(10),
    status        VARCHAR2(20)   DEFAULT 'DISCOVERED' NOT NULL,
                  -- DISCOVERED | PARTITIONED | PROCESSING | COMPLETED | FAILED
    discovered_at TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    partitioned_at TIMESTAMP WITH TIME ZONE,
    completed_at  TIMESTAMP WITH TIME ZONE,
    error_message VARCHAR2(2000),
    CONSTRAINT uq_manifest_file UNIQUE (file_name, checksum)
);

-- Unit of claimable work.
CREATE TABLE ingestion_chunk (
    id                     NUMBER(19)  GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    manifest_id            NUMBER(19)  NOT NULL REFERENCES file_manifest (id),
    chunk_index            NUMBER(10)  NOT NULL,
    start_line             NUMBER(19)  NOT NULL,    -- 1-based data line (excludes header)
    line_count             NUMBER(10)  NOT NULL,
    start_byte             NUMBER(19),              -- byte offset of first data line (informational)
    end_byte               NUMBER(19),
    state                  VARCHAR2(20) DEFAULT 'PENDING' NOT NULL,
                           -- PENDING | IN_PROGRESS | COMPLETED | FAILED
    claimed_by             VARCHAR2(255),           -- worker id holding the chunk
    lease_expires_at       TIMESTAMP WITH TIME ZONE,
    attempts               NUMBER(10)  DEFAULT 0 NOT NULL,
    records_read           NUMBER(19)  DEFAULT 0 NOT NULL,
    records_written        NUMBER(19)  DEFAULT 0 NOT NULL,
    records_skipped        NUMBER(19)  DEFAULT 0 NOT NULL,
    batch_job_execution_id NUMBER(19),
    started_at             TIMESTAMP WITH TIME ZONE,
    completed_at           TIMESTAMP WITH TIME ZONE,
    error_message          VARCHAR2(2000),
    CONSTRAINT uq_chunk UNIQUE (manifest_id, chunk_index)
);

-- Fast lookups for claiming and reaping. Oracle has no partial indexes; these are plain
-- composite indexes leading with the state column so the claim/reaper predicates
-- (state = 'PENDING' / 'IN_PROGRESS') are still index-driven.
CREATE INDEX idx_chunk_pending ON ingestion_chunk (state, manifest_id, chunk_index);
CREATE INDEX idx_chunk_inprogress ON ingestion_chunk (state, lease_expires_at);
CREATE INDEX idx_chunk_claimed_by ON ingestion_chunk (state, claimed_by);

-- Rows that failed validation, with the reason.
CREATE TABLE skipped_row (
    id                     NUMBER(19)  GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    manifest_id            NUMBER(19)  NOT NULL,
    chunk_id               NUMBER(19)  NOT NULL,
    batch_job_execution_id NUMBER(19),
    line_number            NUMBER(19),
    raw_line               CLOB,
    reason                 VARCHAR2(2000) NOT NULL,
    skipped_at             TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL
);
CREATE INDEX idx_skipped_chunk ON skipped_row (chunk_id);

-- Pod liveness. worker_id is stable across restarts (env WORKER_ID, hostname fallback).
CREATE TABLE worker_heartbeat (
    worker_id      VARCHAR2(255) PRIMARY KEY,
    status         VARCHAR2(10)  DEFAULT 'ALIVE' NOT NULL,   -- ALIVE | DEAD
    last_heartbeat TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    started_at     TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    active_chunks  NUMBER(10)    DEFAULT 0 NOT NULL
);

-- =====================================================================
-- Target table: 36-field account record.
-- =====================================================================
CREATE TABLE account (
    account_id        VARCHAR2(64) PRIMARY KEY,  -- 1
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
    updated_at        TIMESTAMP WITH TIME ZONE   -- 36
);
