-- =====================================================================
-- Core ingestion coordination schema (owned by the orchestrator).
-- =====================================================================

-- One row per discovered file.
CREATE TABLE file_manifest (
    id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    file_name     TEXT        NOT NULL,
    file_path     TEXT        NOT NULL,
    file_type     TEXT        NOT NULL,            -- maps to an ingestion job (e.g. ACCOUNT)
    checksum      TEXT        NOT NULL,
    total_lines   BIGINT,
    total_chunks  INT,
    status        TEXT        NOT NULL DEFAULT 'DISCOVERED',
                  -- DISCOVERED | PARTITIONED | PROCESSING | COMPLETED | FAILED
    discovered_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    partitioned_at TIMESTAMPTZ,
    completed_at  TIMESTAMPTZ,
    error_message TEXT,
    CONSTRAINT uq_manifest_file UNIQUE (file_name, checksum)
);

-- Unit of claimable work.
CREATE TABLE ingestion_chunk (
    id                     BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    manifest_id            BIGINT      NOT NULL REFERENCES file_manifest (id),
    chunk_index            INT         NOT NULL,
    start_line             BIGINT      NOT NULL,   -- 1-based data line (excludes header)
    line_count             INT         NOT NULL,
    start_byte             BIGINT,                 -- byte offset of first data line (informational)
    end_byte               BIGINT,
    state                  TEXT        NOT NULL DEFAULT 'PENDING',
                           -- PENDING | IN_PROGRESS | COMPLETED | FAILED
    claimed_by             TEXT,                   -- worker id holding the chunk
    lease_expires_at       TIMESTAMPTZ,
    attempts               INT         NOT NULL DEFAULT 0,
    records_read           BIGINT      NOT NULL DEFAULT 0,
    records_written        BIGINT      NOT NULL DEFAULT 0,
    records_skipped        BIGINT      NOT NULL DEFAULT 0,
    batch_job_execution_id BIGINT,
    started_at             TIMESTAMPTZ,
    completed_at           TIMESTAMPTZ,
    error_message          TEXT,
    CONSTRAINT uq_chunk UNIQUE (manifest_id, chunk_index)
);

-- Fast lookups for claiming and reaping.
CREATE INDEX idx_chunk_pending ON ingestion_chunk (manifest_id, chunk_index) WHERE state = 'PENDING';
CREATE INDEX idx_chunk_inprogress ON ingestion_chunk (lease_expires_at) WHERE state = 'IN_PROGRESS';
CREATE INDEX idx_chunk_claimed_by ON ingestion_chunk (claimed_by) WHERE state = 'IN_PROGRESS';

-- Rows that failed validation, with the reason.
CREATE TABLE skipped_row (
    id                     BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    manifest_id            BIGINT      NOT NULL,
    chunk_id               BIGINT      NOT NULL,
    batch_job_execution_id BIGINT,
    line_number            BIGINT,
    raw_line               TEXT,
    reason                 TEXT        NOT NULL,
    skipped_at             TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_skipped_chunk ON skipped_row (chunk_id);

-- Pod liveness. worker_id is stable across restarts (env WORKER_ID, hostname fallback).
CREATE TABLE worker_heartbeat (
    worker_id      TEXT        PRIMARY KEY,
    status         TEXT        NOT NULL DEFAULT 'ALIVE',   -- ALIVE | DEAD
    last_heartbeat TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    active_chunks  INT         NOT NULL DEFAULT 0
);

-- =====================================================================
-- Target table: 36-field account record.
-- =====================================================================
CREATE TABLE account (
    account_id        TEXT PRIMARY KEY,   -- 1
    customer_id       TEXT,               -- 2
    first_name        TEXT,               -- 3
    last_name         TEXT,               -- 4
    email             TEXT,               -- 5
    phone             TEXT,               -- 6
    address_line1     TEXT,               -- 7
    address_line2     TEXT,               -- 8
    city              TEXT,               -- 9
    state             TEXT,               -- 10
    postal_code       TEXT,               -- 11
    country           TEXT,               -- 12
    account_type      TEXT,               -- 13
    account_status    TEXT,               -- 14
    currency          TEXT,               -- 15
    balance           NUMERIC(18,2),      -- 16
    available_balance NUMERIC(18,2),      -- 17
    credit_limit      NUMERIC(18,2),      -- 18
    interest_rate     NUMERIC(6,4),       -- 19
    open_date         DATE,               -- 20
    last_activity_date DATE,              -- 21
    close_date        DATE,               -- 22
    branch_code       TEXT,               -- 23
    product_code      TEXT,               -- 24
    risk_score        INT,                -- 25
    overdraft_limit   NUMERIC(18,2),      -- 26
    is_active         BOOLEAN,            -- 27
    is_dormant        BOOLEAN,            -- 28
    kyc_status        TEXT,               -- 29
    tax_id            TEXT,               -- 30
    nationality       TEXT,               -- 31
    date_of_birth     DATE,               -- 32
    employment_status TEXT,               -- 33
    annual_income     NUMERIC(18,2),      -- 34
    created_at        TIMESTAMPTZ,        -- 35
    updated_at        TIMESTAMPTZ         -- 36
);
