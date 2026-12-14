# Changes in 0.7

0.7 adds readable XML: the stored documents unpacked, decoded and written as
text. The copy path and validation are unchanged, and SQL Server is asked for
nothing.

## Added

- **`extract(target, run_id, into=...)`** (job `mode=extract`): one row per
  XML document in `<target>_xml`, with the key, the document as text, the
  encoding it was read in, and a status. See "Readable XML" in the README.
- **The same reading as validation.** Container and encoding come from the
  code `validate()` uses, including the fallback encodings of 0.6.1, so a
  column that mixes zip, gzip and plain XML in several encodings becomes one
  column of text.
- **The text is the document.** It is decoded from the bytes, not written out
  again by a parser, so whitespace, line endings, comments and CDATA are kept.
  Two things change, in the first line only: a byte order mark is dropped and
  a declared encoding is rewritten to UTF-8.
- **Every key is accounted for.** A document that does not parse, or a payload
  that cannot be opened, gets a row with its status and error and no text.
- **Resumable by range**, with its marks in `fm_extract_ranges`. A pass with
  other settings is refused for the same table and goes into another one.
- Monitoring query 13: progress of an extraction.

## Decisions worth knowing

- Nothing is parsed into columns and no nested structure is flattened. This
  table is the input for that step, which depends on your schemas.
- A document labelled with a one-byte encoding whose bytes are valid UTF-8 is
  read as it declares itself, as in validation, and the `encoding` column
  carries the note. Its text is probably garbled; list such keys with query 12.
- `mode=extract` ends successfully when every range is extracted, whatever
  the statuses, like `mode=validate`.
- The table is about as large as the unpacked documents.

## Tests

56 tests (two new). As in 0.6, on Spark 3.5.10 the documents reached the
Python workers as plain rows on the development machine (its Java 21 is not
supported by that Spark's Arrow); on Spark 4.0.5 both ways were tested.

Still open: nothing has run on Databricks, and the bundle has not been
validated against a workspace.

# Changes in 0.6.1

Columns that hold documents in many encodings, some of them under a wrong
label. In 0.6 `xml_encoding` forced one encoding on every document of a pass,
which broke the documents that were labelled correctly.

## Changed

- **`xml_encoding` is now a list of fallbacks** (a single name still works).
  Every document is parsed as it declares itself first. Only a document that
  fails is tried again: in the encoding its own first bytes prove, then in
  the listed encodings, in order. A correctly labelled document is parsed
  exactly once, as before.
- **Detected without configuration:** UTF-16 and UTF-32 without a byte order
  mark or declaration, and UTF-8 under a UTF-16 label.
- **The result says how a document was read:** `encoding` holds
  `windows-1250 (declared UTF-8)` for a document that passed under a
  fallback.
- **UTF-8 under a one-byte label is noted.** Such a document parses without
  an error and its text is garbled. It is recognised from the bytes and
  marked in `encoding`; the status is unchanged.
- An encoding name lxml does not know is refused before the pass starts.
- Monitoring query 12: documents per encoding.

## What this cannot do

One-byte encodings decode any bytes, so between windows-1250 and ISO-8859-2
the first in the list is taken for every mislabelled document. A document
that mixes encodings inside one XML file is damaged text; it stays
`MALFORMED`, or parses with garbled characters.

## Tests

54 tests, the two validation tests extended: mixed encodings in one column
and in one archive, three kinds of wrong label, the order of the fallbacks,
the XSD applied under the encoding that was found, and a count proving that a
correctly labelled document is parsed once.

# Changes in 0.6

0.6 adds validation of the documents themselves. Until now the tool proved
that the copy holds the same bytes as the source (SHA-256 per document, a
Merkle root per table) and said nothing about what the bytes are. The copy
path is unchanged, and SQL Server is asked for nothing new.

## Added

- **`validate(target, run_id, xsd=...)`** (job `mode=validate`): every stored
  document is hashed again, unpacked as a stream, parsed as XML and, with an
  XSD, validated against its schema. Five layers, one status per document
  (`VALID`, `WELL_FORMED`, `NO_SCHEMA`, `INVALID`, `MALFORMED`, `TOO_LARGE`,
  `CORRUPT`, `ENCRYPTED`, `UNKNOWN_FORMAT`, `EMPTY`, `HASH_MISMATCH`). See
  "Validating the documents" in the README.
- **Format and encoding are read from each document.** zip, gzip and plain
  XML are told apart by their first bytes; the encoding comes from the XML
  declaration or byte order mark. `xml_encoding` overrides a wrong
  declaration.
- **No unpacked copy.** Payloads are decompressed into the parser as a
  stream; nothing is written but one result row per document (`fm_xml`) and
  one per range (`fm_xml_ranges`).
- **Resumable by range**, on the plan of the run it validates. `ranges=N`
  for a first look.
- **Bound to the Merkle evidence.** The SHA-256 computed in Python is held
  against the hash the load recorded, and each range against the row count
  the run verified. A row that changed after it was published is found.
- **Sign-off** shows a validation line; `require_valid` makes it decide.
- **Self-test** has a 15th line, "document validation": whether the workers
  can run the check, with which lxml, and how documents reach them.
- **Two monitoring queries** (10: progress of a pass, 11: findings by kind).
- New modules `xmlcheck.py` (one payload, pure Python, no Spark) and
  `validation.py` (the pass over a table).

## Decisions worth knowing

- `mode=validate` belongs to the load job, because it resumes and a retry is
  cheap. It ends successfully when every range is validated, **whatever it
  found**: findings are printed and counted, and the sign-off decides.
- A broken document does not make the copy NOT READY unless you ask for it.
  The copy is exact; the document was broken in the source.
- The XML is parsed once for well-formedness and a second time against the
  XSD. Validating in one pass blurs the two answers: a truncated document
  was reported as a schema violation when I tried it.
- Documents reach the Python workers as Arrow batches, sized from the largest
  document, and as plain rows where a cluster cannot run Arrow. Both ways are
  tested.
- The code is shipped to the workers by value, so the package does not have
  to be installed on them. `lxml` does.

## Tests

54 tests (two new). Tested on Spark 4.0.5 with both transports. On Spark
3.5.10 the Arrow transport could not run on the machine the tests were
developed on (it has Java 21, which that Spark's Arrow does not support), so
there the fallback to plain rows was tested and Arrow was not. CI uses Java 17
and Databricks Runtime 16.4 its own Java; on both Arrow is expected to run,
and the self-test says which transport your cluster uses.

Still open: nothing has run on Databricks, and the bundle has not been
validated against a workspace. Whether Databricks Runtime 16.4 ships `lxml`
was not confirmed from its release notes; the self-test answers it.

# Changes in 0.5.1

A review of 0.5 for bugs, before its first live run. Seven defects, all in
what 0.5 added; the copy path of 0.4 is unchanged. Four were reproduced
before they were fixed, three were found by reading. Each has a test now.

## Fixed

- **The spot check reported identical rows as different when a column held
  NaN.** NaN is not equal to itself in Python, so every sampled row with a NaN
  in a FLOAT column counted as differing and the sign-off said NOT READY for
  a copy that was right. Values are now compared the way the data means it
  (NaN equals NaN, binary by content). Reproduced: 10 of 50 rows "differed".
- **A tail load with nothing new failed the job.** `mode=tail` ended `EMPTY`
  and returned exit code 1, so the task was marked failed and retried three
  times, with a note about missing grants. For a tail load `EMPTY` is now a
  success with a note that says what happened. `plan` and `migrate` still
  fail on a source without rows. Reproduced.
- **A source outage was reported as a problem with the largest document.**
  When the range that goes first failed because SQL Server was down, the note
  read "holds the largest document ... Fix this first". The note now says
  what happened and quotes the error that was recorded, or says that the
  range is not done when the run was stopped. Reproduced.
- **The self-test's file check could pass on a platform that ignores the
  limit.** It wrote 100 rows from as many partitions as the cluster has cores,
  so 10 or more cores gave 10 or more files with or without the limit. It now
  writes from one partition. Reproduced (2 files with the limit off on 2 cores).
- **Self-test and sign-off were retried.** They ran as modes of the one job,
  whose task has `max_retries: 3`. They now have a job of their own,
  `migration_checks`, with the same cluster definition and entry point and no
  retries. The load job's default is unchanged (`migrate`).
- **The alert query fired for a self-test.** Query 9 of `sql/monitoring.sql`
  now ignores `SELFTEST` events and needs a `RUN` event; the job records a
  self-test under `selftest-<run id>`.
- **The shipped `after_publish` failed on every tail load.** It runs again
  after each one, and `ADD CONSTRAINT docs_pk` cannot be repeated. The config
  now drops the constraint first (`DROP CONSTRAINT IF EXISTS`).

Smaller: the spot check no longer raises when a sampled row has vanished from
the copy (it is reported as a finding), and reads columns whose names need
quoting; a sign-off that cannot be made prints NOT READY with the reason
instead of a stack trace; `selftest(doc_mb=0)` skips the large-document check
instead of failing it.

## Tests

52 tests (one new: every monitoring query runs against a real event log, and
the alert must stay quiet for a published load and a self-test and fire for a
stale one). The existing tests for the spot check, the largest-document
range, the self-test and the job modes each gained the case that was missing.
The test extra now includes PyYAML, for the checks on the bundle's two jobs.

Still open, as in 0.5: nothing has run on Databricks, and the bundle has not
been validated against a workspace.

# Changes in 0.5

0.5 follows a review of 0.4 against Databricks practice. It fixes four
defects, adds a way to prove a workspace before a load and a way to sign a
load off, and puts the project under packaging and CI. SQL Server is asked for
nothing new during a load.

## Fixed

- **A proof was checked against its own root.** `verify_proof(proof)` returned
  True for a proof built by hand for a document that was never in the table.
  It is now `verify_proof(proof, root)`; the root is required and must come
  from the run's report. `proof_root(proof)` says whether a proof holds
  together. This changes the signature.
- **Tables of small documents got no Merkle root, silently.** Ranges are cut
  by bytes, so with 4 GB ranges and documents under 4 KB a range held more
  rows than one tree takes; no root was recorded and nothing said so. The
  planner now charges each row enough bytes that a range stays within
  1,048,576 rows, `batch_rows` is capped the same way, and a published run
  without a root carries a warning.
- **Large documents could not be written or read back on default settings.**
  Parquet checks page and row-group size only after 100 rows, and the reader
  batches 4,096 values. A run now sets the two Parquet checks to the first
  row and sizes the reader's batch from the largest planned document; the job
  cluster sets the checks as well. See "Large documents" in the README for
  the measurement.

- **The pushdown guard did not fire on Spark 3.5.** That line of Spark (the
  one Databricks Runtime 16.4 is built on) leaves an empty list of pushed
  filters out of the formatted plan. A source that received no predicate at
  all therefore looked like a plan this version cannot read, and went on to
  the timed probe instead of being refused. The plain plan is now asked as
  well. Found by running the tests on Spark 3.5, where one of the original 42
  failed; all 51 now pass on Spark 3.5.10 and 4.0.5.

## Added

- **Self-test** (`selftest()`, job `mode=selftest`): ten platform checks and
  four source checks, on your compute, reading no payload. The result is
  written to `fm_log` as a `SELFTEST` event.
- **Largest document first.** From 64 MB up (`CANARY_BYTES`), the range that
  holds the largest document is copied and verified before any other. If
  that fails, nothing else is read.
- **`compare(change_marker=...)`** finds documents replaced by one of the same
  length, the limit 0.4 listed as open.
- **`spot_check()`** compares the columns the hash does not cover, on a sample
  read by key without payload and hash.
- **`signoff()`** (job `mode=signoff`): runs, compare, spot check and
  quarantine in one report with a verdict.
- **`report_dir`**: final reports and sign-offs as files that are never
  overwritten, for a place the migration identity cannot rewrite.
- **Job modes** `selftest`, `plan`, `migrate`, `tail`, `signoff` as one job
  parameter.
- **`after_publish` per table**, in `migrate()` and in `conf/tables.json`.
  The shipped config named `id`, `created_at` and `docs_pk` for every table.
- `pyproject.toml`, `pytest` entry, GitHub Actions CI (tests on Spark 3.5 and
  4.0, lint, optional `bundle validate`), Dependabot, `RUNBOOK.md`,
  `sql/monitoring.sql`.

## Bundle

- `migration_sp_app_id` has no default: `prod` does not validate without it.
- `prod` sets `root_path` and gives the service principal `CAN_VIEW`, so it can
  read the files it runs.
- `conf/tables.json` sets `compression` to `uncompressed` for staging writes:
  the payloads are already zipped.

## Not done, on purpose

- `migrator.py` is still one module. Splitting it would have made this change
  hard to review before a live test; it is the next step after one.
- The job still deploys workspace files, not a wheel (see the README).

Still open: nothing has run on Databricks. The self-test and `RUNBOOK.md`
exist to change that.

# Changes in 0.4

Two additions, both on Databricks only. SQL Server is asked for nothing new.
Neither shortens a load that runs without trouble: that time is set by the
link and by how fast SQL Server reads.

## Digests and a Merkle tree

- **Final gate without a join.** Each range records a digest of its keys (at
  planning, from the manifest, and again when it is verified, from staging)
  and a digest of its rows (key, length, payload hash). Digests add up, so
  the gate is one scan of the staged keys, lengths and hashes, compared with
  the totals of what the ranges recorded. 0.3 joined every staged key to the
  manifest. Only when the totals differ are the ranges compared one by one,
  and only those that differ are repaired.
- **Measured** on local Spark, 3 million rows, 2 cores: the join of 0.3 took
  6.0 s, the scan 0.6 s. The first form tried, sums of SHA-256 values, took
  15.0 s, slower than the join it was meant to replace, and was dropped for
  two 64-bit hashes per row. The cryptographic statement about the table is
  the Merkle root, not these sums.
- **Keys are reconciled range by range, during the copy.** A range no longer
  counts as verified on rows and bytes alone; its key digest must equal the
  plan's. A wrong key set is found when the range is verified, not at the end.
- **One root for the table.** `result.merkle_root`, the `REPORT` event and the
  table property `fm.merkle_root`. The tree is defined in `merkle.py`; a test
  recomputes a table's root from the fixture alone.
- **Proof per document.** `prove(target, run_id, key)` and `verify_proof()`.
- A hash rewritten in staging after verification, with keys, counts and
  lengths unchanged, is now found and located (new test).

## Bisection of failed reads

- After a read of a range fails or times out, the next attempt asks the
  manifest what is missing from staging and reads only that, in pieces of at
  most half the range; each further failure halves the pieces again (down to
  1/64). 0.3 read the whole range again every time.
- Pieces that landed are kept, within a run and across restarts. The number
  of failures a range has had is read from the log, so a new job run starts
  where the last one stopped halving.
- A handful of missing keys (up to `REPAIR_KEYS`) still goes to the repair by
  key, which asks the source for less than a stretch would.

## Other

- `batch_rows` default is 1,000,000 (was 5,000,000), so a range of a table
  without a length column fits one tree.
- `fm_log` has three new columns (`keys`, `leaves`, `merkle`), `fm_quarantine`
  one (`keys`). Tables written by 0.3 or 0.2 get them added.
- New setting `merkle` (on). New class attributes `BISECT`, `MAX_SPLITS`.

Still open: nothing has run on Databricks (see the README for what the local
tests cannot cover), and a document replaced on the source by one of the same
length after it was copied is not noticed.

# Changes in 0.3

0.3 follows two decisions taken after the review of 0.2: the source hash is
kept for every row, and SQL Server is asked for as little as possible while
every check and repair runs on Databricks. The letters refer to the items of
that review.

## What changed in how a run works

| | 0.2 | 0.3 |
|---|---|---|
| Hash check | `assert_true` inside the read. One mismatch failed the write and the whole range was discarded and read again | The read carries no check. Rows are stored, the stored bytes are hashed and compared with the source's SHA-256, and only documents that fail are read again, by key |
| One document that cannot be verified | Blocked the table; every run read its range again, several times | Read twice, then set aside in `fm_quarantine` with its key and the reason. `on_bad` decides whether the rest is published |
| Source changed after planning | The range was read again on every resume; `accept` copied without reconciling anything | `fail`: blocked, and not asked about again. `follow`: re-planned from a key-and-length read; only documents that differ are fetched |
| Range landed twice | Published under `accept` | Found by count, located by a key-and-length read, repaired by key, under either setting |
| Final gate fails | Every range was read back and re-hashed | The differing keys name their ranges; only those are repaired |
| Source down | Every remaining range went through all its attempts | Streams pause, one read probes, the run stops after repeated failed probes |
| Spark task retries | 4 immediate attempts per failed read | 1 (set on the job cluster); the migrator retries with backoff |

## Review items

**Fixed, with a test that fails on 0.2 behaviour**

- A1, A2: `drift="accept"` no longer exists; `follow` reconciles every key, and a range that lands twice is repaired under any setting.
- A3: a final-gate failure invalidates only the ranges that hold the differing keys.
- A4, C3, F3: land-then-verify, repair by key, quarantine, `spark.task.maxFailures: 1`, and a read ratio (`result.read_ratio`, `src_bytes` in `fm_log`).
- A5, F4: drift is decided from one key-and-length read of the range and resolved on Databricks.
- A6: timestamp keys are refused unless the session time zone has no daylight saving; the last range of a timestamp key ends at the next whole millisecond, so a `datetime2(7)` value above what Spark saw is not dropped and no literal carries more than three fractional digits.
- A7: a failed log write in the error path no longer aborts the table.
- A8: the spot-check query in `sql/source_view.sql` uses inclusive bounds, matching `fm_log.lo` and `fm_log.hi`.
- A9: an empty plan gives status `EMPTY` unless `allow_empty=True`, and is not scanned again.
- B2: pre-flight reads the query plan for the key predicate and fetches up to three small documents by key with a deadline. The same documents show whether the hash and length columns mean what the run assumes.
- B5: per-read deadline with cancellation, circuit breaker, one stream cut per incident, and the controller settles on the last level that paid off instead of one above it.
- B6: one session per run (lease with heartbeat, `takeover=True`).
- B7: a payload above `max_doc_mb` stops the run at planning, with the keys.
- B8: target and control schemas are bundle variables per target and reach the job as parameters.
- B9: publish rights are proven with a throw-away table before the source is read at all.
- C4: default range size is 4 GB.
- C5: `file_mb` and `compression` settings (compression default unchanged).
- C6: `fm_control` lowers the stream ceiling or pauses a running load.
- C8: `cleanup()` for abandoned runs.
- D3: tail load (`append=True`) and `compare()`.
- D4: staging is built in the control schema, out of readers' sight.
- D5: `after_publish` statements and optional lineage columns.
- D6: a `REPORT` event with the final figures.
- E1, E2, E3: job settings, grants on the schema resource, exact `--table` match, schema overrides on the command line.
- Also new: an error that would repeat for every range stops the run at the first one; a stop between the narrow pass and the plan does not scan the source again; a log table written by 0.2 gets its new columns added.

**Withdrawn because they would add work on SQL Server**

- B3 (control totals queried from the source), B4 (database snapshot or replica), C1 (moving the source), C2 (native T-SQL through `remote_query`), C7 (Lakeflow Connect), D1 (hashing the other columns in the view).

**Open**

- B1: nothing has run on Databricks. The README lists what the local tests cannot cover and the steps of a first run.
- D2: date-time columns are listed in the pre-flight warning; the type mapping itself still has to be checked on one known row.
- A document replaced on the source by one of the same length after it was copied is not noticed. If documents can change in place, the table needs a change marker (a `rowversion` or modified date) and this tool needs to read it in the narrow pass; that is not built.

## Settings

- Removed: `drift="accept"` (accepted as an alias of `follow`).
- New: `staging_schema`, `on_bad`, `max_doc_mb`, `file_mb`, `compression`, `allow_empty`, `lineage`, `preflight`, `after_publish`; `append` and `takeover` on `migrate()`.
- Changed defaults: `batch_gb` 8 to 4; staging moves from the target schema to the control schema.
- `fm_log` has four new columns (`exp_max`, `src_bytes`, `held`, `owner`); two new tables, `fm_quarantine` and `fm_control`.
