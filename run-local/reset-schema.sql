-- DESTRUCTIVE. Drops every table and sequence in the connected schema so Flyway rebuilds
-- V1..Vn from scratch on the next orchestrator start. Local development only.
--
--   docker compose exec -T oracle sqlplus -s ingest/ingest@//localhost:1521/FREEPDB1 \
--       < run-local/reset-schema.sql
--
-- Useful when a migration changes an existing object in a way Flyway cannot apply twice
-- (V6 drops and recreates `account`), or to get a clean baseline before an end-to-end run.
BEGIN
  FOR t IN (SELECT table_name FROM user_tables) LOOP
    EXECUTE IMMEDIATE 'DROP TABLE "' || t.table_name || '" CASCADE CONSTRAINTS PURGE';
  END LOOP;
  FOR s IN (SELECT sequence_name FROM user_sequences) LOOP
    EXECUTE IMMEDIATE 'DROP SEQUENCE "' || s.sequence_name || '"';
  END LOOP;
END;
/
SELECT COUNT(*) AS remaining_tables FROM user_tables;
EXIT;
