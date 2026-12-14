# FederatedTableMigrator 0.5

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

**Before the first load on a workspace, run the self-test** (`m.selftest(source, "id")`,
or the job with `mode=selftest`). In a few minutes, and without reading a
payload from SQL Server, it proves on your compute what the local tests
cannot: Delta, the rename between schemas, idempotent writes, documents as
large as yours, cancellation, and that the key predicate reaches SQL Server.
`RUNBOOK.md` takes you through the first run step by step.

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
| This compute cannot take the largest document | From 64 MB up, the range that holds the largest document is copied and verified first, alone. If it cannot be, no other range is read and the run says so | One range, instead of days of reads for a table that cannot be finished |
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
  With `change_marker="rv"` (a `rowversion` or modified-date column that the
  view exposes and the copy therefore carries) it also finds documents
  replaced by one of the same length.
- **Spot check.** `m.spot_check(source, "id", payload="payload", source_hash="sha256_src")`
  reads 200 rows again by key, without payload and hash, and compares every
  other column with the copy: the columns the SHA-256 does not cover.
- **Sign-off.** `m.signoff(source, "id", ...)` puts the evidence for a cutover
  in one report: what every published run recorded, what `compare` finds now,
  the spot check, what is held in quarantine, and a verdict, READY or NOT
  READY with the reasons. One narrow pass; no payload.
- **Clean up.** `m.cleanup(source, run_id=...)` drops what an abandoned run
  left behind.
- **One session per run.** A second session on the same `run_id` is refused
  while the first is alive. A session that died loses the run after four
  minutes; `takeover=True` skips the wait.

## Validating the documents

The load proves the copy holds **the same bytes** as SQL Server. It does not
say what those bytes are: a document that was broken in the source is copied
exactly and breaks later, when somebody parses it. `validate()` answers that,
after the load, on the Delta copy alone. SQL Server is asked for nothing.

```python
report = m.validate("main.bronze.docs", run_id="docs-2026-12",
                    xsd="/Volumes/main/bronze/schemas/doc.xsd")   # or None, or {"Invoice": ..., "*": ...}
print(report["text"])
```

Every document goes through five layers and gets the name of the first one it
fails:

| Layer | Question | Status when it fails |
|---|---|---|
| Bytes | Do the stored bytes hash to the SHA-256 the load recorded, the value the Merkle leaf commits to? Hashed again in Python, a third implementation next to SQL Server's and Spark's | `HASH_MISMATCH` |
| Container | Is it a zip archive, a gzip stream (what SQL Server's `COMPRESS` writes) or plain XML? Read from the first bytes, per document, so a table may mix them | `UNKNOWN_FORMAT`, `EMPTY`, `ENCRYPTED` |
| Unpacking | Does it decompress to its end, and match the checksum the archive carries? | `CORRUPT`, `TOO_LARGE` |
| Well-formed | Does it parse as XML, in the encoding the document itself declares (UTF-8, UTF-16, ISO-8859-2, ...)? | `MALFORMED` |
| Schema | Is it valid against the XSD for its root element? | `INVALID`, `NO_SCHEMA` |

A document that passes is `VALID`, or `WELL_FORMED` when no XSD was given.

- **Nothing is unpacked to storage.** A payload is decompressed as a stream
  into the parser and elements are dropped as they close. Measured on one
  core: a 46 MB document (one 30 MB text and two million small elements,
  16 MB zipped) took 1.6 s well-formed only and 4.1 s with an XSD, with about
  65 MB of memory on top of the payload; a single text is held whole.
- **Any compression, any encoding, mixed in one column.** The format is read
  from the bytes and the encoding from each document's own declaration or
  byte order mark, so a column may hold UTF-8, UTF-16 and ISO-8859-2 side by
  side.
- **Wrong labels, without slowing the right ones.** A document that parses
  as it declares itself is never read again for its encoding. Only one that
  fails is retried: first in the encoding its first bytes prove (UTF-16 or
  UTF-32 without a mark, UTF-8 under a UTF-16 label), then in the fallbacks
  listed for the table, `"xml_encoding": ["windows-1250", "ISO-8859-2"]`, in
  that order. If one parses, the document passes and its `encoding` says how
  it was read: `windows-1250 (declared UTF-8)`. Measured on one core with
  107 KB documents: 176 to 227 documents per second when labelled correctly,
  157 when mislabelled.
- **What a list cannot decide.** windows-1250 and ISO-8859-2 both decode any
  bytes, so between such encodings the first in the list wins, for every
  document. And a one-byte label never fails, so the reverse case, UTF-8
  under a one-byte label, parses as garbled text: it is recognised from the
  bytes and noted in `encoding` (`ISO-8859-2 (the bytes are valid UTF-8:
  probably mislabelled)`), and the document is still read as declared. Query
  12 in `sql/monitoring.sql` counts documents per encoding.
- **Archives with attachments.** When an archive names any file `*.xml`,
  those are the documents and the other files are only unpacked. When it
  names none, every file must be a document.
- **Safe on hostile input.** External entities are not fetched, nothing is
  read from the network, and `max_unpacked_mb` (4096) stops an archive that
  unpacks without end.
- **Resumable.** It works through the ranges the run verified, one at a
  time. A validated range is never validated again; after a stop, start it
  again. `ranges=20` validates twenty ranges for a first look at the failure
  rate.
- **Tied to the Merkle root.** Each result row carries the SHA-256 of the
  bytes that were validated, and each range is checked for holding the number
  of rows the run verified. So a verdict belongs to a document the root
  covers, and a row that changed after it was published is found
  (`HASH_MISMATCH`, and the range is listed as changed).

Results are two tables in the control schema: `fm_xml` has one row per
document (`k`, `status`, `format`, `encoding`, `root`, sizes, `sha256`, the
first errors with a line number), `fm_xml_ranges` one row per validated
range. To parse only what passed, join `fm_xml` to the table on its key. A
pass is identified by its rules (the XSD files' hashes, the encoding
override, the size limit) in the column `xsd`; changing the XSD starts a new
pass and keeps the rows of the old one.

The sign-off shows a validation line. It decides the verdict only with
`require_valid=True` (`"require_valid": true` on the table in the config):
then every published run must be validated to its last range and every
document must have passed. Without it, findings are reported and the copy is
still READY, because the copy is exact: the document was broken in the source.

What it needs: `lxml` on the driver and the workers (Databricks Runtime ships
it; the self-test's line "document validation" says what your workers have).
Documents reach the Python workers as Arrow batches sized from the largest
document; where a cluster cannot run Arrow they travel as plain rows instead,
and the log says so. XSD 1.0 only (lxml has no 1.1). Put the XSD files, with
everything they include, on a Unity Catalog volume so that the workers can
read them. Validation is CPU work: budget roughly the time of decompressing
and parsing every document once, twice with an XSD.

## Readable XML

The bronze table holds every document as it left SQL Server: packed bytes, in
whatever encoding it was written in. That is the right thing to keep and the
wrong thing to query. `extract()` writes the same documents as plain text into
a table of its own, on the Delta copy alone:

```python
report = m.extract("main.bronze.docs", run_id="docs-2026-12",
                   xml_encoding=["windows-1250"])     # optional fallbacks, as for validate()
print(report["text"])                                  # -> main.bronze.docs_xml
```

| Column | Holds |
|---|---|
| the key | the bronze row's key, with its name and type |
| `entry` | the file's name inside a zip archive; empty for gzip and plain XML |
| `xml` | the document as text |
| `encoding` | how the bytes were read: `UTF-16`, or `windows-1250 (declared UTF-8)` for a mislabelled document |
| `status`, `error` | `OK`, or why there is no text (`MALFORMED`, `CORRUPT`, `TOO_LARGE`, ...) |
| `sha256`, `xml_bytes`, `run_id`, `seq`, `ts` | the payload it came from, its unpacked size, and the pass |

- **One column of text from a mixed column.** Zip, gzip and plain XML, UTF-8,
  UTF-16 and one-byte encodings, and wrong labels are handled per document by
  the code validation uses, so both steps read a document the same way.
- **What changes in the text.** Only the first line: a byte order mark is
  dropped, and a declared encoding is rewritten to `UTF-8`, because that is
  what the stored text is. Everything else is the document character for
  character, line endings and CDATA included. Nothing is parsed into columns
  and nothing is flattened: that is a later step, and this table is its input.
- **One row per XML document.** An archive with several XML files gives
  several rows under one key; other files in it are skipped. A document that
  does not parse gets a row with its status and no text, so every key of the
  bronze table is accounted for.
- **Resumable** by range, like `validate()`. The table can be dropped and made
  again; the bronze table stays the record. Other settings for the same run go
  into another table (`into=`), never into the same one.
- **Size.** A document is one cell, and a cell holds less than 2 GB, so
  `max_unpacked_mb` (1024) is the ceiling; larger documents get `TOO_LARGE`.
  Measured on one core: a 46 MB document took 1.6 s and four to five times
  its size in memory. The table is as large as the unpacked documents, which
  for XML is typically several times the bronze table.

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
  `verify_proof(proof, root)` checks it with nothing but SHA-256. A proof reads
  the keys and hashes of one range of the table, no payload and nothing from
  SQL Server. If the table was changed after it was published, `prove` says so.
- **`root` is the root you hold**, from the run's report, and never the one
  inside the proof. A proof carries its own root, so anyone can build one that
  holds together for a document that was never in the table; only the
  comparison with a root kept elsewhere ties it to the table. For the same
  reason, keep the root where the migration identity cannot rewrite it: set
  `report_dir` to storage with an immutability policy, or copy the root from
  the job log into your change record. The table property and `fm_log` are
  both writable by the identity that ran the load.

The tree is evidence. The checks that decide whether a table may be published
use sums of two fast 64-bit hashes of each row's key, length and payload
hash. Sums add up across ranges and need no sorting, which is what makes the
final gate a single scan; see the top of `merkle.py`.

## Large documents

Three things go wrong with documents of tens or hundreds of megabytes on
default settings, and a run now handles each:

- **Writing.** Parquet looks at the size of a page and of a row group only
  after 100 rows. A hundred 30 MB documents are then one page of 3 GB, which
  cannot be written, or cannot be read back. Measured on local Spark with 2 MB
  documents: the first row group held 100 rows and 200 MB with the defaults,
  62 rows and 124 MB with the size checked from the first row. The run sets
  `parquet.page.size.row.check.min` and `parquet.block.size.row.check.min` to 1
  for its session, and the job cluster sets them too. Row groups near 128 MB
  also keep the published table readable for everyone else with default
  settings.
- **Reading back.** Spark's Parquet reader fills batches of 4,096 values. The
  run sizes `spark.sql.parquet.columnarReaderBatchSize` from the largest
  document the plan knows of, so one batch holds at most about 256 MB.
- **Finding out late.** The range with the largest document is copied and
  verified first (see the table above), and the self-test writes and reads
  back documents of the size you tell it before any load starts.

If the compute does not accept a setting (serverless may not), the run warns
and names it.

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
| `after_publish` | none | SQL run on the published table (`{table}`): owner, constraints, comment, statistics. A failing statement is reported; the table stays published. `migrate(after_publish=[...])`, or the table's entry in `conf/tables.json`, replaces it for one table |
| `report_dir` | none | Folder (a Unity Catalog volume, for example) that receives the final report of every published run and every sign-off as a JSON file. Nothing is overwritten |
| `preflight` | on | The rights check, the plan check and the document probe |
| `merkle` | on | Build the Merkle tree, put its root on the table, allow `prove()` |

`migrate()` takes `source`, `key` and optionally `payload`, `source_hash`,
`source_bytes`, `target`, `snapshot`, `run_id`, `publish`, `replace`,
`append`, `dry_run`, `takeover`, `after_publish`. `target` may be a full name or
a table name inside `target_schema`.

Thresholds that rarely need changing are attributes of the class
(`REPAIR_KEYS`, `BISECT`, `MAX_SPLITS`, `PROBE_SECONDS`, `STALL_SECONDS`,
`MIN_MB_PER_SECOND`, `BREAKER`, `COOLOFF_SECONDS`, `MAX_TRIPS`,
`LEASE_SECONDS`, `CONTROL_SECONDS`, `READ_BATCH_BYTES`, `CANARY_BYTES`); set
them on the instance.

## Run as a job

`databricks.yml` and `resources/migration_job.yml` deploy one job with one
task that walks `conf/tables.json`. The target and control schemas are bundle
variables per target and reach the job as parameters, so `dev` cannot write
where `prod` reads. The cluster sets `spark.task.maxFailures` to 1 (the
migrator does its own retries, with backoff) and the session time zone to
UTC. `sql/grants.sql` has the grants for the service principal.

A job retry is cheap for SQL Server: it reads only what is still missing.

The bundle deploys two jobs on one cluster definition and one entry point.
The job parameter `mode` says what a run does:

| Job | `mode` | What it does | Asked of SQL Server |
|---|---|---|---|
| load (`sqlserver_to_bronze`), retried 3 times | `migrate` | Copy, verify, repair, publish (the default) | Each range once |
| | `plan` | Plans every table and stops | One narrow pass per table |
| | `tail` | Adds the rows above each target's largest key. Use a new `run_id`. Nothing new is a success | The new rows |
| | `validate` | Checks every stored document as an archive, as XML and against the table's `"xsd"`. Use the run id of the load (or of the tail load) it should cover. Resumes | Nothing |
| | `extract` | Writes every document as readable XML text into `<target>_xml` (or the table's `"xml_into"`). Use the run id of the load. Resumes | Nothing |
| checks (`migration_checks`), never retried | `selftest` | Proves the compute and, for every table in the config, the federation hint and the key predicate (the default) | One key value and one count by key per table |
| | `signoff` | Compares source and copy, spot-checks the other columns, prints READY or NOT READY | One narrow pass and 200 rows by key per table |

The checks have a job of their own because the load's task is retried, which
is right for a load (a retry reads only what is missing) and wrong for a
check: a sign-off that says NOT READY would otherwise make its pass over SQL
Server four times, and a failed self-test would write its test documents four
times.

In `prod` the bundle needs the service principal's application ID
(`--var migration_sp_app_id=...`); validation fails without it. The code is
deployed as workspace files, not as a wheel, so that deploying from a workspace
Git folder works without a build step; `pyproject.toml` is there for local
installs, tests and CI.

## What was tested, and what was not

`python3 tests/test_local.py` (or `pytest`) runs 56 tests on a real local Spark, with zipped
XML payloads whose hashes and digests are computed independently in Python.
Every statement sent towards the source is recorded, and the tests assert how
often the source was read: one narrow pass, each range once, and by-key reads
only for the documents that needed them. The Merkle root of a test table is
recomputed in the test from the fixture alone and must match. One test runs against a real JDBC
database, where the plan shows the key range sent to the database, and a
second catalog on the same database that never sends predicates is refused.
The nine tests added in 0.5 cover the proof check against a forged proof, the
row cap that keeps a tree for every range, the settings for large documents,
the largest-document range going first, the change marker, the spot check, the
sign-off and its files, the self-test, and the job's modes; 0.5.1 added one
that runs every query of `sql/monitoring.sql` against a real event log, and
checks on the two jobs of the bundle. 0.6 added two for validation: one
checks single payloads layer by layer (zip, gzip and plain; UTF-8, UTF-16 and
ISO-8859-2; truncated, damaged, encrypted, oversized, malformed, invalid), the
other validates a published table with broken documents in it, stops and
resumes, loses a range mark on purpose, and asserts that the source was asked
for nothing. 0.7 added two for `extract()`: one on single payloads (the text
must equal the document in every packing and encoding), one on a published
table. All 56 pass on
Spark 3.5.10 (the line Databricks Runtime 16.4 is built on) and on Spark
4.0.5; CI (`.github/workflows/ci.yml`) runs both on every pull request.

Not tested here, because Delta and Lakehouse Federation exist only on
Databricks. **The self-test checks the first five of these on your workspace**
before a load starts, and records the result in `fm_log`:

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

`RUNBOOK.md` is the plan for the live test, with what must be true after each
step: self-test, plan, one small table end to end, a run stopped on purpose
and resumed, sign-off, and only then the large table. It also has the queries
for watching a long load (`sql/monitoring.sql`), the cutover, and what each
status asks of you.

After the large table is published, `VACUUM` it once (failed attempts leave
unreferenced files) and `OPTIMIZE` the `fm_log` table.

## Limits

- The copy holds each row as it was when its range was read. A document
  replaced on the source by one of the same length after it was copied is not
  noticed by `compare` unless it is given a `change_marker`; a different
  length always is.
- Only the payload is verified by hash. Other columns are covered by row and
  key reconciliation, and by `spot_check()` on a sample, not row by row. Check the type mapping of date-time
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
- The Merkle root covers keys and payload hashes, not the other columns. One
  tree takes 1,048,576 rows, and the planner keeps every range within that
  (a table of documents under 4 KB is cut by rows in effect). A range that
  outgrows it later, re-planned under `drift="follow"`, is still verified,
  and the run warns that no root was recorded.
- Read deadlines need a SparkContext (dedicated access mode). Without one, a
  hung read holds its stream until the job is stopped; the self-test says
  which case you are in.
- Keep the key among the first 32 columns so Delta keeps min/max statistics
  for it; verification relies on them to find a range quickly.

`CHANGES.md` lists what changed in 0.5, 0.4 and 0.3, and why.

## License

MIT. See `LICENSE`.
