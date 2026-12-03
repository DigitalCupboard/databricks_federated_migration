# FederatedTableMigrator 0.4

Copies a SQL Server table into a Unity Catalog Delta table through the
foreign catalog you already have. Built for large tables of zipped documents,
on two decisions:

- **SQL Server does as little as possible.** It serves one narrow pass (key
  and payload length), one read of every range, and the SHA-256 of each
  payload it sends. It is never asked to count, validate or re-send a range
  because something went wrong downstream.
- **Everything else runs on Databricks.** What arrives is stored first, then
  the stored bytes of every row are hashed and compared with the hash the
  source sent. Anything that differs is repaired by key: only the documents
  concerned are read again.

```python
from federated_migrator import FederatedTableMigrator

m = FederatedTableMigrator("main.bronze", "main.migration")
result = m.migrate(
    "source_catalog.dbo.v_docs",      # table, or a SQL Server view over it
    key="id",                            # indexed split column
    payload="payload",                   # the zipped XML, binary
    source_hash="sha256_src",            # SHA-256 computed by SQL Server
    source_bytes="bytes_src",            # byte length reported by SQL Server
    run_id="docs-2026-12",               # same value again = resume
)
print(result.summary())
```

`sql/source_view.sql` creates the view that supplies `sha256_src` and
`bytes_src`. It is the only object the migration needs on SQL Server.

## What a run does

| Step | What SQL Server is asked for | What happens on Databricks |
|---|---|---|
| **Check rights** | Nothing | A throw-away table is created and renamed into the target schema, so a missing grant shows before anything is read |
| **Plan** | One narrow pass: key and payload length, never the payload, never the hash | The pass is stored as a manifest (every key with its range) and cut into key ranges of equal bytes |
| **Pre-flight** | Up to three small documents, by key, with a deadline | The query plan must show the key predicate going to the source; the documents fetched must agree with their hash and length columns |
| **Copy** | Each range once, a few ranges at a time | Rows are stored as they arrive. The read carries no check, so nothing that crossed the link is thrown away |
| **Verify** | Nothing | The stored bytes of every row are hashed and compared with the hash the source sent; rows, bytes and a digest of the keys are compared with the plan. The range's Merkle root is recorded |
| **Repair** | Only the documents that differ, by key; one key-and-length read of the range when counts differ | Rows that are wrong, missing or double are deleted and replaced |
| **Publish** | Nothing | Every range verified, and one scan of the staged keys and hashes (no join, no payload) shows that the table still holds exactly what was verified. Then one rename; the table's Merkle root goes on it as `fm.merkle_root` |

`result.read_ratio` is the payload bytes asked from the source divided by the
bytes stored. It is 1.0 when nothing was read twice; the job log and the
`REPORT` event in `fm_log` carry it.

## When something is wrong

| Situation | What the migrator does | Extra load on SQL Server |
|---|---|---|
| A stored payload does not hash to the source's SHA-256 | Deletes that row and reads the document again by key. If it is wrong a second time it is set aside in `fm_quarantine`; with `on_bad="fail"` (default) nothing is published, with `on_bad="quarantine"` the rest is | One document, twice; once more per resume while it is held |
| A range landed twice, or rows are missing | One key-and-length read of the range shows which keys differ; those are deleted and fetched by key | Keys of one range, plus the documents that differ |
| The source changed after planning | `drift="fail"` (default): the range is blocked and not read again, however often the run is resumed. `drift="follow"`: the range is re-planned from the key-and-length read and only documents that differ are fetched | Keys of one range, once; no payload, and nothing on later resumes while blocked |
| Reads fail | Retries with backoff; streams are halved once per incident; after several failures in a row every stream pauses and a single read probes the source; after repeated failed probes the run stops | None while paused |
| The same range fails again | The next attempt reads only what the plan says is missing, in pieces that halve with every failure of that range (down to 1/64). Pieces that landed are kept, across restarts too. The cut is made from the manifest | Less with every failure: half a range, then a quarter, instead of the whole range each time |
| A read hangs | Cancelled after a deadline derived from its size, then retried in halves | Half a range |
| An error that would repeat for every range (permissions, schema, a wrong hash column) | The run stops at the first one | None |
| The run stops between the narrow pass and the plan | The plan is cut again from the keys already landed | None |
| The key predicate would not reach the source | Refused before any payload is read | None |
| A payload is larger than `max_doc_mb` | Refused at planning, with the keys | None |
| The final gate finds a difference | The ranges are compared one by one with the digests they recorded; only those that differ are invalidated, then repaired by key on the next call. No payload is re-hashed to find them | Keys of those ranges |

## Resume, tail load, compare

- **Resume.** Call `migrate()` with the same `run_id`. The stored plan is
  reused, verified ranges are skipped, and a range that was committed but
  never recorded is verified from Delta instead of read again.
- **Published runs are final.** Running one again does nothing.
- **Replace.** An existing target is refused before anything is read unless
  `replace=True`; then it is swapped at publish time and the old table is kept
  as `<name>_replaced_<timestamp>`.
- **Tail load.** `migrate(..., append=True, run_id="docs-tail-1")` copies the
  rows whose key is above the target's largest key, verifies them the same
  way, and adds them to the target in one commit. This is how documents
  created during a multi-day load are brought in before cutover.
- **Compare.** `m.compare(source, "id", source_bytes="bytes_src")` makes one
  narrow pass and reports, without changing anything, which keys are new on
  the source, gone from the source, or changed in length since the copy.
- **Clean up.** `m.cleanup(source, run_id=...)` drops what an abandoned run
  left behind.
- **One session per run.** A second session on the same `run_id` is refused
  while the first is alive. A session that died loses the run after four
  minutes; `takeover=True` skips the wait.

## Proof

Every row is a leaf of a Merkle tree: `SHA-256(00 ‖ key ‖ 00 ‖ payload hash)`,
with the key as text and the payload hash as the source sent it. The sorted
leaves of a range are hashed pairwise (`SHA-256(01 ‖ left ‖ right)`; a node
without a partner moves up unchanged) and sealed with their count
(`SHA-256(02 ‖ count ‖ top)`). The table root is built the same way over the
range roots in range order. `federated_migrator/merkle.py` is the whole
definition, in plain Python.

- `result.merkle_root`, the `REPORT` event and the table property
  `fm.merkle_root` carry the root: one value for every key and every payload
  hash that was verified. It also depends on where the run cut its ranges
  (the `PLAN` events in `fm_log`), so it identifies this copy as this run
  made it. To compare two copies made by different runs, use
  `result.digest_src`: those sums do not depend on the ranges.
- `proof = m.prove("main.bronze.docs", "initial-load-1", 4711)` returns
  the document's payload hash and the few dozen hashes that lead to the root;
  `verify_proof(proof)` checks it with nothing but SHA-256. A proof reads the
  keys and hashes of one range of the table, no payload and nothing from SQL
  Server. If the table was changed after it was published, `prove` says so.

The tree is evidence. The checks that decide whether a table may be published
use sums of two fast 64-bit hashes of each row's key, length and payload
hash. Sums add up across ranges and need no sorting, which is what makes the
final gate a single scan; see the top of `merkle.py`.

## Operating a long load

```sql
-- progress, and how much was asked from SQL Server
SELECT event, COUNT(*) AS n, SUM(rows) AS rows, SUM(bytes) AS bytes, SUM(src_bytes) AS read_from_source
FROM main.migration.fm_log WHERE run_id = 'initial-load-1' GROUP BY event;

-- two streams during business hours; pause; resume. Takes effect within a minute, no restart.
INSERT INTO main.migration.fm_control VALUES ('initial-load-1', 2, false, 'business hours', current_timestamp());
INSERT INTO main.migration.fm_control VALUES ('initial-load-1', 8, true,  'SQL Server patching', current_timestamp());
INSERT INTO main.migration.fm_control VALUES ('initial-load-1', 8, false, 'resume', current_timestamp());

-- documents that could not be verified
SELECT * FROM main.migration.fm_quarantine WHERE run_id = 'initial-load-1' ORDER BY ord;
```

The number of concurrent reads adjusts itself between 1 and `max_streams`: one
more stream is tried and kept only if throughput rose, otherwise the
controller returns to the level that paid off and leaves the source alone for
a while. Verification runs outside the stream limit, so it overlaps the next
read.

## Settings

| `FederatedTableMigrator(...)` | Default | Meaning |
|---|---|---|
| `target_schema`, `control_schema` | required, `<catalog>.migration` | Where tables go; where `fm_log`, `fm_keys_*`, `fm_quarantine` and `fm_control` live |
| `staging_schema` | control schema | Where tables are built. Must be in the target's catalog. Readers of the target schema never see unfinished data |
| `batch_gb` / `batch_rows` | 4 / 1,000,000 | Range size with / without a length column |
| `max_streams`, `start_streams` | 8, 2 | Ceiling and starting point for concurrent source reads |
| `max_attempts`, `retry_seconds` | 5, 30 | Retries per range, with exponential backoff |
| `drift` | `fail` | `fail` or `follow`, see above |
| `on_bad` | `fail` | `fail` or `quarantine`, see above |
| `max_doc_mb` | 1024 | A larger single payload stops the run at planning |
| `file_mb` | 1024 | Target size of the data files written for a range |
| `compression` | table default | Parquet codec for staging writes. The payloads are already zipped; try `snappy` or `uncompressed` on a sample |
| `fetch_mb`, `read_hints` | 64, on | Size of one JDBC fetch, sent as `WITH ('fetchSize' n)` |
| `allow_empty` | off | Publish an empty table when the source returns no rows |
| `lineage` | off | Add `_fm_range` and `_fm_loaded_at` columns |
| `after_publish` | none | SQL run on the published table (`{table}`): owner, constraints, comment, statistics. A failing statement is reported; the table stays published |
| `preflight` | on | The rights check, the plan check and the document probe |
| `merkle` | on | Build the Merkle tree, put its root on the table, allow `prove()` |

`migrate()` takes `source`, `key` and optionally `payload`, `source_hash`,
`source_bytes`, `target`, `snapshot`, `run_id`, `publish`, `replace`,
`append`, `dry_run`, `takeover`. `target` may be a full name or a table name
inside `target_schema`.

Thresholds that rarely need changing are attributes of the class
(`REPAIR_KEYS`, `BISECT`, `MAX_SPLITS`, `PROBE_SECONDS`, `STALL_SECONDS`,
`MIN_MB_PER_SECOND`, `BREAKER`, `COOLOFF_SECONDS`, `MAX_TRIPS`,
`LEASE_SECONDS`, `CONTROL_SECONDS`); set them on the instance.

## Run as a job

`databricks.yml` and `resources/migration_job.yml` deploy one job with one
task that walks `conf/tables.json`. The target and control schemas are bundle
variables per target and reach the job as parameters, so `dev` cannot write
where `prod` reads. The cluster sets `spark.task.maxFailures` to 1 (the
migrator does its own retries, with backoff) and the session time zone to
UTC. `sql/grants.sql` has the grants for the service principal.

A job retry is cheap for SQL Server: it reads only what is still missing.

## What was tested, and what was not

`python3 tests/test_local.py` runs 42 tests on a real local Spark, with zipped
XML payloads whose hashes and digests are computed independently in Python.
Every statement sent towards the source is recorded, and the tests assert how
often the source was read: one narrow pass, each range once, and by-key reads
only for the documents that needed them. The Merkle root of a test table is
recomputed in the test from the fixture alone and must match. One test runs against a real JDBC
database, where the plan shows the key range sent to the database, and a
second catalog on the same database that never sends predicates is refused.

Not tested, because Delta and Lakehouse Federation exist only on Databricks:

- `USING delta`, `DELETE FROM`, the rename from the control schema into the
  target schema, and concurrent appends: the tests use Parquet tables in one
  schema and replace those statements. The rights check at the start of every
  run exercises the cross-schema rename before anything is read.
- Idempotent Delta writes (`txnAppId` / `txnVersion`), the `maxRecordsPerFile`
  and `compression` write options on Delta.
- The `WITH ('fetchSize' n)` read hint, how federation prints its query plans,
  and cancelling a federated read from the watchdog.
- The Merkle tree as Databricks Runtime builds it. Every run first builds a
  five-leaf tree and compares it with Python; if they differ, no root is
  recorded and the run says so, and every other check is unaffected.
- How fast Delta finds one range's keys in the manifest (used when a failed
  read is cut into pieces). The manifest is written in key order, so file
  statistics should make this a read of one or two files.
- The T-SQL in `sql/source_view.sql` and the bundle files.
- Any real volume. The largest test table has a few hundred rows.

## First run on Databricks

1. Create the view; check that `payload` arrives as `binary`.
2. `databricks bundle validate -t dev`, then deploy to `dev`.
3. `migrate(..., dry_run=True)` on the smallest real table: one narrow pass.
   Time it; it is the only planning cost. Read the plan in `fm_log`.
4. Run that table completely. In `fm_log`, the `PREFLIGHT` event must say
   `"pushdown": "pushed"` (or name a probe time of a second or two), and the
   result's read ratio must be 1.0.
5. Break it on purpose once: stop the job mid-run and start it again; the
   resumed run must read only the ranges that were not verified.
6. Watch MB/s and the stream count in the job log for the first hour of the
   large table, then set `max_streams` to what SQL Server and the link can
   sustain. Time one range with and without `sha256_src` in the view if you
   want to know what the hashing costs SQL Server.

After the large table is published, `VACUUM` it once (failed attempts leave
unreferenced files) and `OPTIMIZE` the `fm_log` table.

## Limits

- The copy holds each row as it was when its range was read. A document
  replaced on the source by one of the same length after it was copied is not
  noticed by `compare`; a different length is.
- Only the payload is verified by hash. Other columns are covered by row and
  key reconciliation, not by content. Check the type mapping of date-time
  columns on one known row before the large load; the pre-flight lists them.
- The key must be an integer, decimal, date or timestamp column, and indexed
  on the source. Strings and GUIDs sort differently on the two engines.
  Timestamp keys need a session time zone without daylight saving (the job
  sets UTC).
- A single key value larger than a range stays one range.
- If documents smaller than about 8 KB are stored in-row on SQL Server, the
  narrow pass reads more than keys and lengths.
- Rows with a NULL key are copied as one range and cannot be repaired, set
  aside or read in pieces one by one.
- The Merkle root covers keys and payload hashes, not the other columns. It is
  not built for a range of more than 1,048,576 rows (only possible when
  `batch_rows` is raised above that).
- Keep the key among the first 32 columns so Delta keeps min/max statistics
  for it; verification relies on them to find a range quickly.

`CHANGES.md` lists what changed in 0.4 and 0.3, and why.

## License

MIT. See `LICENSE`.
