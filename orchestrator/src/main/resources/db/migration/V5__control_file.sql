-- Control-file contract: each delivery is a data file plus a sibling control file carrying the
-- date, the data-record count and the SHA-256 checksum of the data file. Replaces the in-file
-- header/trailer, whose control totals used to be parsed out of the data file itself.

-- Delimiters are now multi-character (e.g. '|^|'). VARCHAR2(4) would still fit that, but widening
-- now avoids a migration the first time a longer delimiter shows up.
ALTER TABLE file_manifest MODIFY (delimiter VARCHAR2(16));

ALTER TABLE file_manifest ADD (
    control_file_name     VARCHAR2(512),   -- sibling control file, e.g. transactions_20260618.ctl
    declared_record_count NUMBER(19),      -- record count the control file declared
    file_date             VARCHAR2(32)     -- date field from the control file, stored as delivered
);
