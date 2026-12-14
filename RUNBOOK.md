# Runbook

How to take FederatedTableMigrator from "never run on Databricks" to a signed-off
load. Part 1 is the live test: six steps, each with what must be true before the
next. Parts 2 to 5 are for the load itself.

Names used below: the job is `SQL Server to bronze (federated migrator)`, the
control schema is `main.migration`, the run id of the large load is
`initial-load-1`. Yours will differ.

## 1. The live test

Do the steps in order. Do not start the large table before step 5 has passed.

### Step 0. Set up (once)

1. On SQL Server, create the view from `sql/source_view.sql`. If documents can
   change in place, add a `rowversion` (or modified date) column to the view:
   the copy then carries it and the sign-off can use it as `change_marker`.
2. On SQL Server, give the login behind the Databricks connection `SELECT` on
   the view and nothing else. Ask your DBA which isolation level its reads
   get: under plain READ COMMITTED a long read takes shared locks as it goes
   and can wait on writers; read committed snapshot, or a readable secondary,
   avoids that.
3. On Databricks, run the grants in `sql/grants.sql` for the identity that
   will run the job.
4. `databricks bundle validate -t dev`, then `databricks bundle deploy -t dev`.
   Point `target_schema` and `control_catalog` of the `dev` target at a
   development catalog first.

Must be true: validate prints no error; the job exists; the control schema
exists.

### Step 1. Self-test (about 5 minutes, no payload read)

Run the job **"SQL Server to bronze (checks)"** (`migration_checks`) with
`selftest_doc_mb=<your largest document in MB>` (the default 64 writes 2.5 GB
of test documents and drops them again). `mode=selftest` is its default. This
second job has the same cluster definition and the same entry point as the
load, and it is never retried: a failed check is an answer.

    databricks bundle run migration_checks --params selftest_doc_mb=200

The result is recorded under the run id `selftest-<run id>`, so it never
appears as part of a load.

Must be true: the last line reads `0 failed`. What each line means:

| Check | If it does not pass |
|---|---|
| tables and appends | The identity cannot create tables in the staging schema: fix the grants |
| idempotent writes | FAIL: a range could land twice after a lost commit answer. Stop and report it; do not load |
| write options | WARN: file size is not limited, a range becomes one file. The load still works; expect larger files |
| delete by key | Repairs cannot run. Stop |
| rename into the target schema | The publish step would fail after days of copying: fix ownership and `CREATE TABLE` on the target schema, or set `staging_schema` to the target schema |
| table properties | Run id and Merkle root cannot be put on the table. Stop |
| merkle tree | The run would record no root (every other check still works). Report it |
| overlapping writes | WARN is fine: conflicts are retried. FAIL: stop |
| cancel a hung read | SKIP on compute without a SparkContext: a hung read then holds its stream until you stop the job. Use dedicated access mode |
| large documents | The compute cannot write or read back documents of that size. Do not load until it passes: check the two `spark.hadoop.parquet...` lines in the job cluster, then try a larger node type |
| source schema | The key type is not supported, or the view is not visible through the foreign catalog |
| source read with hint | The `WITH ('fetchSize' n)` hint is refused (needs Databricks Runtime 16.1 or later), or the login cannot read |
| predicate pushdown | FAIL: every range would scan the whole table. Do not load. WARN: the plan text is in a form this version does not recognise; the next line decides. Send the plan text back so the check can learn it |
| single-key probe | Slow or timed out: the key is not indexed, or the predicate is not reaching SQL Server |

The result is also in `fm_log` (`event = 'SELFTEST'`). Keep it: it is the
first evidence that this runs on your workspace.

### Step 2. Plan (one narrow pass)

Run with `mode=plan`. Time it: this pass over keys and lengths is the only
planning cost, and the large table will pay it once.

Must be true: status `PLANNED`; the number of ranges times `batch_gb` is about
the table's size; no document is above `max_doc_mb`.

```sql
SELECT seq, lo, hi, exp_rows, exp_bytes, exp_max FROM main.migration.fm_log
WHERE run_id = 'dev-load-1' AND event = 'PLAN' ORDER BY seq;
```

### Step 3. One small table, end to end

Use the smallest real table, or cut a slice of the large one with a snapshot
predicate in `conf/tables.json` (`"snapshot": "id <= 200000"`, with its own
`"target": "docs_livetest"` and a run id of its own). Run with `mode=migrate`.

Must be true, all of it:

- status `PUBLISHED`, no warnings in the summary
- the `PREFLIGHT` event says `"pushdown": "pushed"`
- `read ratio` is 1.0: nothing was read twice
- a `merkle` line is in the summary
- if the slice holds a document of 64 MB or more, the log says its range was
  copied first

### Step 4. Break it on purpose

Start another slice (new target, new run id), cancel the job run after a few
ranges have verified, and start it again with the same run id.

Must be true: the second run says `(resuming)`, verifies only the ranges that
were missing, and ends `PUBLISHED` with a read ratio at or just above 1.0.

Optional, while a run is going: pause and resume it from SQL (part 2). The
log must show the streams stopping within a minute.

### Step 5. Sign-off on the test table

Run the checks job with `mode=signoff` (and the same `run_id` as the load).

Must be true: `verdict READY`, `spot check N of N sampled rows identical`.
A sign-off that cannot be made at all (the copy does not exist, the source
cannot be reached) prints `NOT READY` with the reason and fails the run once.
Then look at one known row by hand, especially its date-time columns: the
spot check cannot see a wrong type mapping, because both sides come through
the same one.

### Step 5b. Validate the documents of the test table

Put your XSD on a volume and name it on the table in `conf/tables.json`
(`"xsd": "/Volumes/<catalog>/<schema>/<volume>/doc.xsd"`; leave it out to
check well-formedness only). Run the load job with `mode=validate` and the
run id of step 3.

Must be true: `ranges N of N validated`, and the counts make sense for your
data. Look at the first findings it prints: a status that hits every document
is a setting, not the data. `UNKNOWN_FORMAT` everywhere means the payload is
packed in a way this version does not read; `MALFORMED` everywhere with an
encoding error means the documents declare one encoding and are stored in
another (list the real ones in `"xml_encoding"`; only documents that fail as
declared are retried with them); `INVALID` everywhere means the XSD is not the
one these documents were written against. Query 11 in `sql/monitoring.sql`
lists findings by kind.

### Step 5c. Readable XML for the test table (optional)

Run the load job with `mode=extract` and the run id of step 3. It writes
`<target>_xml` with one row of text per document.

Must be true: `ranges N of N extracted`. Open a few rows: `xml` is the
document, readable, with national characters intact. Rows whose `status` is
not `OK` have no text and say why; if step 5b listed fallback encodings in
`"xml_encoding"`, the same list applies here.

### Step 6. The large table

Only now. Use the `prod` target (`--var migration_sp_app_id=<application id>`),
run the self-test once more there (checks job), then the load job with
`mode=migrate`. Watch the first hour
(part 2) and set `max_streams` to what SQL Server and the link sustain.

## 2. Watching and steering a load

`sql/monitoring.sql` has nine queries over the event log: progress, throughput
per hour, hours left, read ratio, failures by kind, liveness, quarantine,
evidence, and one for a SQL alert on a run that has gone silent.

Steering takes effect within a minute, without a restart:

```sql
INSERT INTO main.migration.fm_control VALUES ('initial-load-1', 2, false, 'business hours', current_timestamp());
INSERT INTO main.migration.fm_control VALUES ('initial-load-1', 8, true,  'SQL Server patching', current_timestamp());
INSERT INTO main.migration.fm_control VALUES ('initial-load-1', 8, false, 'resume', current_timestamp());
```

What a status asks of you:

| Status | Meaning | What to do |
|---|---|---|
| `PUBLISHED` | Every range verified, the table is in the target schema | Nothing |
| `INCOMPLETE` | Some ranges are not verified; the note says why | Fix what the note names, start the job again with the same run id |
| `INCOMPLETE`, "largest document" | The range with the largest document could not be copied; nothing else was read | Fix the compute (part 1, "large documents"), then run again |
| `INCOMPLETE`, "source changed" | `drift="fail"` and rows changed after planning | Decide: stop writes and re-run, or re-run with `drift="follow"` |
| `INCOMPLETE`, "do not match the source hash" | Documents failed twice; they are in `fm_quarantine` | Look at them on SQL Server; re-run, or `on_bad="quarantine"` to publish without them |
| `GATE_FAILED` | Staging no longer holds what was verified | Re-run with the same run id: the ranges concerned are repaired by key |
| `EMPTY` | The source returned no rows | Check grants and the snapshot predicate. For a tail load (`mode=tail`) it means nothing new was found: that run succeeds |
| `ERROR` | The table could not be started at all | Read the note; usually configuration |

## 3. Cutover

1. Stop writes to the source table.
2. Tail load: run the load job with `mode=tail` and a new run id
   (`docs-tail-1`). It copies the rows above the target's largest key and
   verifies them the same way. Repeat with a new run id if writes were stopped
   late; a tail load that finds nothing new ends `EMPTY` and succeeds.
   `after_publish` runs again after every tail load that adds rows, so its
   statements must be repeatable (the shipped config drops the primary key
   constraint before adding it for that reason).
3. Validation, if the cutover depends on it: run the load job with
   `mode=validate` once for the run id of the initial load and once for each
   tail load's run id. It resumes, so it can also run during the days before
   the cutover and only finish the tail now. Set `"require_valid": true` on
   the table to make the sign-off wait for it.
4. Sign-off: run the checks job with `mode=signoff`. Set `"change_marker"` on
   the table in `conf/tables.json` if the view has one.
5. Must be true: `verdict READY`. Keep the report: with `report_dir` set it is
   a file; otherwise copy it from the job log into your change record,
   together with the Merkle root.
6. Switch readers to the Delta table.
7. Afterwards: `VACUUM` the table once, `OPTIMIZE main.migration.fm_log`, and
   drop what abandoned test runs left (`m.cleanup(source, run_id=...)`).

If the sign-off says NOT READY, it names the reason: rows that differ (run
another tail load, or repair), documents held in quarantine, columns that
differ in the spot check, or, with `require_valid`, documents that are not
validated yet or have findings.

## 4. Proving a document later

```python
from federated_migrator import FederatedTableMigrator, verify_proof
m = FederatedTableMigrator("main.bronze", "main.migration")
proof = m.prove("main.bronze.docs", "initial-load-1", 4711)
verify_proof(proof, root)   # root: from YOUR record of the sign-off, not from the proof
```

The root is only worth what its storage is worth. The table property and
`fm_log` can be rewritten by the identity that ran the load; a report file on
storage with an immutability policy, or the root in a ticket, cannot.

## 5. Keeping it working

This tool runs rarely and depends on platform behaviour that can change
between runs. Before every new load, on the runtime you will use:

1. Run the self-test again. It is the check for everything below.
2. `databricks bundle validate`. The bundle pins `engine: terraform`; moving to
   `direct` is a deliberate step (`databricks bundle migrate`).

What it leans on, so you know what to read release notes for:

- the `WITH ('fetchSize' n)` read hint of Lakehouse Federation (Databricks
  Runtime 16.1 or later)
- how federation prints its query plans (`pushdown_verdict` reads them)
- Delta idempotent writes (`txnAppId`, `txnVersion`) and the
  `maxRecordsPerFile` and `compression` write options
- `ALTER TABLE ... RENAME TO` between schemas of one catalog
- job groups for cancelling a read (dedicated access mode)
- the Parquet settings named under "Large documents" in the README
