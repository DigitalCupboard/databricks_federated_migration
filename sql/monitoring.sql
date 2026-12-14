-- Watching a load (run in Databricks SQL). Everything comes from the event log;
-- nothing here touches SQL Server. Replace main.migration with your control
-- schema and 'initial-load-1' with your run id.
-- Each query stands alone: use them as dashboard tiles, or the last one as a SQL alert.

-- 1) Progress per table: ranges, rows and bytes verified against the plan.
WITH plan AS (
  SELECT tbl, seq, max_by(exp_rows, ord) AS exp_rows, max_by(exp_bytes, ord) AS exp_bytes
  FROM main.migration.fm_log
  WHERE run_id = 'initial-load-1' AND event IN ('PLAN', 'REPLAN')
  GROUP BY tbl, seq
), latest AS (
  SELECT tbl, seq, max_by(event, ord) AS event, max_by(rows, ord) AS rows, max_by(bytes, ord) AS bytes
  FROM main.migration.fm_log
  WHERE run_id = 'initial-load-1' AND event IN ('VERIFIED', 'FAILED', 'INVALID')
  GROUP BY tbl, seq
)
SELECT p.tbl,
       COUNT(*)                                                   AS ranges,
       COUNT_IF(l.event = 'VERIFIED')                             AS verified,
       COUNT_IF(l.event IN ('FAILED', 'INVALID'))                 AS failed_or_invalid,
       SUM(p.exp_rows)                                            AS rows_planned,
       COALESCE(SUM(IF(l.event = 'VERIFIED', l.rows, 0)), 0)      AS rows_verified,
       ROUND(SUM(p.exp_bytes) / 1e9, 1)                           AS gb_planned,
       ROUND(COALESCE(SUM(IF(l.event = 'VERIFIED', l.bytes, 0)), 0) / 1e9, 1) AS gb_verified,
       ROUND(100 * COALESCE(SUM(IF(l.event = 'VERIFIED', l.bytes, 0)), 0) / NULLIF(SUM(p.exp_bytes), 0), 1) AS pct_done
FROM plan p LEFT JOIN latest l ON p.tbl = l.tbl AND p.seq = l.seq
GROUP BY p.tbl
ORDER BY p.tbl;

-- 2) Throughput per hour: what the link and SQL Server sustained, and with how many streams.
SELECT date_trunc('HOUR', ts)                 AS hour,
       COUNT(*)                               AS ranges_verified,
       ROUND(SUM(bytes) / 1e9, 2)             AS gb,
       ROUND(SUM(bytes) / 1e6 / 3600, 1)      AS mb_per_second_over_the_hour,
       ROUND(AVG(bytes / 1e6 / NULLIF(secs, 0)), 1) AS mb_per_second_per_range,
       MAX(streams)                           AS most_streams
FROM main.migration.fm_log
WHERE run_id = 'initial-load-1' AND event = 'VERIFIED'
GROUP BY date_trunc('HOUR', ts)
ORDER BY hour DESC;

-- 3) Hours left at the rate of the last three hours.
WITH plan AS (
  SELECT tbl, seq, max_by(exp_bytes, ord) AS exp_bytes
  FROM main.migration.fm_log WHERE run_id = 'initial-load-1' AND event IN ('PLAN', 'REPLAN') GROUP BY tbl, seq
), done AS (
  SELECT tbl, seq, max_by(event, ord) AS event, max_by(bytes, ord) AS bytes, max_by(ts, ord) AS ts
  FROM main.migration.fm_log WHERE run_id = 'initial-load-1' AND event IN ('VERIFIED', 'FAILED', 'INVALID') GROUP BY tbl, seq
)
SELECT ROUND((SUM(p.exp_bytes) - COALESCE(SUM(IF(d.event = 'VERIFIED', d.bytes, 0)), 0)) / 1e9, 1) AS gb_left,
       ROUND(COALESCE(SUM(IF(d.event = 'VERIFIED' AND d.ts >= current_timestamp() - INTERVAL 3 HOURS, d.bytes, 0)), 0) / 1e9 / 3, 2) AS gb_per_hour_now,
       ROUND((SUM(p.exp_bytes) - COALESCE(SUM(IF(d.event = 'VERIFIED', d.bytes, 0)), 0))
             / NULLIF(COALESCE(SUM(IF(d.event = 'VERIFIED' AND d.ts >= current_timestamp() - INTERVAL 3 HOURS, d.bytes, 0)), 0) / 3, 0), 1) AS hours_left
FROM plan p LEFT JOIN done d ON p.tbl = d.tbl AND p.seq = d.seq;

-- 4) Read ratio: payload bytes asked from SQL Server per byte stored. 1.0 means nothing was read twice.
WITH stored AS (
  SELECT tbl, seq, max_by(event, ord) AS event, max_by(bytes, ord) AS bytes
  FROM main.migration.fm_log WHERE run_id = 'initial-load-1' AND event IN ('VERIFIED', 'FAILED', 'INVALID') GROUP BY tbl, seq
), asked AS (
  SELECT tbl, SUM(src_bytes) AS src_bytes FROM main.migration.fm_log WHERE run_id = 'initial-load-1' GROUP BY tbl
)
SELECT a.tbl,
       ROUND(a.src_bytes / 1e9, 2)                                         AS gb_asked_from_source,
       ROUND(SUM(IF(s.event = 'VERIFIED', s.bytes, 0)) / 1e9, 2)           AS gb_stored_and_verified,
       ROUND(a.src_bytes / NULLIF(SUM(IF(s.event = 'VERIFIED', s.bytes, 0)), 0), 3) AS read_ratio
FROM asked a LEFT JOIN stored s ON a.tbl = s.tbl
GROUP BY a.tbl, a.src_bytes;

-- 5) What failed, by kind (retry, drift, integrity, fatal), newest first.
SELECT tbl, split_part(detail, ':', 1) AS kind, COUNT(*) AS n, COUNT(DISTINCT seq) AS ranges,
       MAX(ts) AS last_seen, max_by(substr(detail, 1, 300), ord) AS latest_detail
FROM main.migration.fm_log
WHERE run_id = 'initial-load-1' AND event = 'FAILED'
GROUP BY tbl, split_part(detail, ':', 1)
ORDER BY last_seen DESC;

-- 6) Is it alive? The session that holds the run writes a HEARTBEAT every minute.
SELECT tbl, owner, max_by(event, ord) AS last_event, MAX(ts) AS last_heard,
       timestampdiff(SECOND, MAX(ts), current_timestamp()) AS seconds_ago
FROM main.migration.fm_log
WHERE run_id = 'initial-load-1' AND owner IS NOT NULL
GROUP BY tbl, owner
ORDER BY last_heard DESC;

-- 7) Documents that could not be verified, as they stand now.
SELECT tbl, seq, k, max_by(status, ord) AS status, max_by(reason, ord) AS reason, max_by(bytes, ord) AS bytes, MAX(ts) AS since
FROM main.migration.fm_quarantine
WHERE run_id = 'initial-load-1'
GROUP BY tbl, seq, k
HAVING max_by(status, ord) = 'QUARANTINED'
ORDER BY tbl, seq, k;

-- 8) Evidence: self-tests, pre-flights and final reports, newest first.
SELECT ts, run_id, tbl, event, bad AS failed_checks, detail
FROM main.migration.fm_log
WHERE event IN ('SELFTEST', 'PREFLIGHT', 'REPORT', 'ABORT')
ORDER BY ord DESC
LIMIT 50;

-- 9) For a SQL alert (notify when the result has a row): a load that was started,
--    is not published and has not been heard of for 10 minutes. Schedule it every
--    10 minutes while a load is running. A plan-only run that is left as it is
--    shows up here too: that is a load that was started and not finished.
WITH runs AS (
  SELECT run_id, tbl,
         COUNT_IF(event = 'RUN')       AS started,
         COUNT_IF(event = 'PUBLISHED') AS published,
         MAX(ts)                       AS last_heard,
         max_by(event, ord)            AS last_event
  FROM main.migration.fm_log
  WHERE run_id = 'initial-load-1' AND event <> 'SELFTEST'
  GROUP BY run_id, tbl
)
SELECT run_id, tbl, last_event, last_heard,
       timestampdiff(MINUTE, last_heard, current_timestamp()) AS minutes_silent
FROM runs
WHERE started > 0 AND published = 0 AND timestampdiff(MINUTE, last_heard, current_timestamp()) >= 10;

-- 10) Validation (mode=validate): how far each pass is and what it found. `xsd`
--     is the id of a pass's rules; a new XSD is a new pass with a new id.
SELECT run_id, tbl, xsd, COUNT(*) AS ranges_validated, SUM(rows) AS documents, SUM(findings) AS findings,
       COUNT_IF(rows <> expected) AS ranges_changed_since_verified, ROUND(SUM(secs) / 60, 1) AS minutes,
       MAX(ts) AS last_range
FROM main.migration.fm_xml_ranges
WHERE run_id = 'initial-load-1'
GROUP BY run_id, tbl, xsd
ORDER BY last_range DESC;

-- 11) Validation findings: documents that are not VALID (or WELL_FORMED when
--     no XSD was given), by kind, with one example each. Join fm_xml to the
--     table on its key (k is the key as text) to parse only what passed.
SELECT tbl, xsd, status, COUNT(*) AS documents, MIN(k) AS example_key, any_value(error) AS example_error
FROM main.migration.fm_xml
WHERE run_id = 'initial-load-1' AND status NOT IN ('VALID', 'WELL_FORMED')
GROUP BY tbl, xsd, status
ORDER BY documents DESC;

-- 12) Validation: documents per encoding. A value with brackets is a document
--     that was not read, or should not be read, the way it declares itself:
--     "windows-1250 (declared UTF-8)" passed under a fallback encoding,
--     "... (the bytes are valid UTF-8: probably mislabelled)" parses as declared
--     but its text is likely garbled.
SELECT tbl, xsd, encoding, COUNT(*) AS documents, MIN(k) AS example_key
FROM main.migration.fm_xml
WHERE run_id = 'initial-load-1'
GROUP BY tbl, xsd, encoding
ORDER BY documents DESC;

-- 13) Extraction (mode=extract): how far each pass is, and rows without text.
SELECT run_id, tbl, into_table, COUNT(*) AS ranges_extracted, SUM(documents) AS documents, SUM(rows) AS text_rows,
       SUM(failed) AS rows_without_text, ROUND(SUM(secs) / 60, 1) AS minutes, MAX(ts) AS last_range
FROM main.migration.fm_extract_ranges
WHERE run_id = 'initial-load-1'
GROUP BY run_id, tbl, into_table
ORDER BY last_range DESC;
