-- Three follow-ups to the derivation framework: overdue tracking, a partitioned archive,
-- and (in code) lease renewal for derivation chunks.

-- ── Overdue tracking ─────────────────────────────────────────────────────────────────────
-- A run row is now created as soon as the FIRST prerequisite lands, so a derivation waiting
-- on a feed that never arrives is visible rather than invisible. Previously no row existed
-- until every prerequisite was in, which meant a permanently missing feed produced silence.
ALTER TABLE derivation_run ADD (
    waiting_since TIMESTAMP WITH TIME ZONE,   -- when the first prerequisite landed
    waiting_on    VARCHAR2(256)               -- file types still outstanding, for diagnostics
);

-- States are now PENDING | OVERDUE | PROCESSING | COMPLETED | FAILED. A run starts waiting.
ALTER TABLE derivation_run MODIFY (state DEFAULT 'PENDING');

CREATE INDEX idx_drun_waiting ON derivation_run (state, biz_date);

-- ── Archive partitioning ─────────────────────────────────────────────────────────────────
-- The archive grows by the full derived-table size every run, so it becomes the largest
-- object in the schema quickly. Interval partitioning on processing_date makes retention a
-- partition drop rather than a mass DELETE, and lets a query for one date prune to it.
--
-- ONLINE keeps existing rows; UPDATE INDEXES rebuilds the primary key as LOCAL, which it can
-- be because processing_date is part of it.
ALTER TABLE archival_customer_name
    MODIFY PARTITION BY RANGE (processing_date)
    INTERVAL (NUMTODSINTERVAL(1, 'DAY'))
    (PARTITION p_arch_initial VALUES LESS THAN (DATE '2026-01-01'))
    ONLINE UPDATE INDEXES (pk_arch_customer_name LOCAL);
