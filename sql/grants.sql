-- Least-privilege grants for the migration service principal (run in Databricks).
-- Replace the UUID with the SP's Application ID, never its display name.
-- Keep the SP's account roles off and workspace Admin access off.
-- The migrator proves the publish rights below with a throw-away table before
-- it reads anything, so a missing grant shows in the first minute of a run.

-- 1) Read the source through the existing foreign catalog (table or view).
GRANT USE CATALOG ON CATALOG source_catalog TO `11111111-2222-3333-4444-555555555555`;
GRANT USE SCHEMA  ON SCHEMA  source_catalog.dbo TO `11111111-2222-3333-4444-555555555555`;
GRANT SELECT      ON TABLE   source_catalog.dbo.v_docs TO `11111111-2222-3333-4444-555555555555`;

-- 2) Target schema. Tables are built in the control schema and arrive here by
--    a rename, so the SP needs to create tables here. It owns what it publishes.
GRANT USE CATALOG ON CATALOG main TO `11111111-2222-3333-4444-555555555555`;
GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY ON SCHEMA main.bronze
  TO `11111111-2222-3333-4444-555555555555`;
-- replace=True renames an existing table aside. The ALTER TABLE reference
-- reserves a rename for the table's owner, so transfer ownership first:
-- ALTER TABLE main.bronze.docs OWNER TO `11111111-2222-3333-4444-555555555555`;

-- 3) Control schema: event log (fm_log), key manifests (fm_keys_*), quarantine
--    (fm_quarantine), control table (fm_control) and staging (fm_stg_*).
--    resources/migration_job.yml makes these grants when the bundle is
--    deployed; they are repeated here for a set-up without the bundle.
GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY ON SCHEMA main.migration
  TO `11111111-2222-3333-4444-555555555555`;

-- 4) Readers get the target schema and nothing else: not the source, and not
--    the control schema, so they never see a table that is still being built.
--    A published table is a new table: grants made on an earlier table of the
--    same name do not carry over, so grant at schema level.
GRANT USE CATALOG ON CATALOG main TO `readers`;
GRANT USE SCHEMA, SELECT ON SCHEMA main.bronze TO `readers`;

-- 5) After publishing, hand the table to a group (or put the statement into
--    after_publish in conf/tables.json):
-- ALTER TABLE main.bronze.docs OWNER TO `data-owners`;

-- Progress of a load, from the event log:
--   SELECT tbl, event, COUNT(*) AS n, SUM(rows) AS rows, SUM(bytes) AS bytes, SUM(src_bytes) AS read_from_source
--   FROM main.migration.fm_log WHERE run_id = 'initial-load-1'
--   GROUP BY tbl, event ORDER BY tbl, event;
--
-- Slow the load down, pause it, or let it run again, while it is running:
--   INSERT INTO main.migration.fm_control VALUES ('initial-load-1', 2, false, 'business hours', current_timestamp());
--   INSERT INTO main.migration.fm_control VALUES ('initial-load-1', 8, true,  'SQL Server patching', current_timestamp());
--   INSERT INTO main.migration.fm_control VALUES ('initial-load-1', 8, false, 'resume', current_timestamp());
--
-- Documents that could not be verified:
--   SELECT * FROM main.migration.fm_quarantine WHERE run_id = 'initial-load-1' ORDER BY ord;
