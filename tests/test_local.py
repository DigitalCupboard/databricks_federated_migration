#!/usr/bin/env python3
"""Tests on a real local Spark (pip install pyspark; needs Java).

    python3 tests/test_local.py              # all tests
    python3 tests/test_local.py repair plan  # tests whose name contains a word

What this proves: planning, verification against the source hash, repair by
key, drift handling, quarantine, resume, the guards and the publish logic,
executed by Spark itself against zipped XML payloads whose hashes were
computed independently in Python. Every statement sent towards the source is
recorded, so the tests can assert how often the source was read.

What it cannot prove here: Delta and Lakehouse Federation are not available
outside Databricks, so tables are Parquet and LocalMigrator below replaces
three statements (rename across schemas, DELETE FROM, concurrent appends).
Those, `USING delta`, idempotent Delta writes and the WITH ('fetchSize') read
hint first run for real on a cluster.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import io
import json
import os
import random
import re
import shutil
import sys
import tempfile
import threading
import time
import traceback
import zipfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from federated_migrator import (Aimd, ConfigError, DriftError, FederatedTableMigrator, IntegrityError,  # noqa: E402
                                SourceUnavailable, classify, merkle, pushdown_verdict, verify_proof)
from federated_migrator import migrator as migrator_module  # noqa: E402
from federated_migrator.sql import fixed_offset_zone, next_millisecond, parts, qi, qn  # noqa: E402

SRC, TGT, CTL = "spark_catalog.src", "spark_catalog.tgt", "spark_catalog.ctl"
_spark = None
_dir = None


def spark():
    global _spark, _dir
    if _spark is None:
        from pyspark.sql import SparkSession

        _dir = tempfile.mkdtemp(prefix="fm_test_")
        jdbc = "org.apache.spark.sql.execution.datasources.v2.jdbc.JDBCTableCatalog"
        _spark = (SparkSession.builder.master("local[4]").appName("fm-tests")
                  .config("spark.ui.enabled", "false").config("spark.ui.showConsoleProgress", "false")
                  .config("spark.sql.shuffle.partitions", "2").config("spark.default.parallelism", "2")
                  .config("spark.sql.catalogImplementation", "in-memory").config("spark.driver.memory", "2g")
                  .config("spark.sql.warehouse.dir", _dir)
                  .config("spark.sql.session.timeZone", "UTC")  # as the job cluster sets it
                  # A real JDBC source behind a three-part name, like a foreign catalog:
                  # the Derby database that ships inside PySpark, held in memory.
                  .config("spark.sql.catalog.fed", jdbc)
                  .config("spark.sql.catalog.fed.url", "jdbc:derby:memory:fed;create=true")
                  .config("spark.sql.catalog.fed.driver", "org.apache.derby.jdbc.EmbeddedDriver")
                  # The same database through a catalog that never sends predicates to it.
                  .config("spark.sql.catalog.nopush", jdbc)
                  .config("spark.sql.catalog.nopush.url", "jdbc:derby:memory:fed;create=true")
                  .config("spark.sql.catalog.nopush.driver", "org.apache.derby.jdbc.EmbeddedDriver")
                  .config("spark.sql.catalog.nopush.pushDownPredicate", "false")
                  .config("spark.driver.extraJavaOptions", f"-Dderby.stream.error.file={_dir}/derby.log")
                  .getOrCreate())
        _spark.sparkContext.setLogLevel("OFF")
        for schema in (SRC, TGT, CTL):
            _spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    return _spark


class Tap:
    """Records every SQL statement, so tests can count reads of the source."""

    def __init__(self, session):
        self._session, self.statements = session, []

    def sql(self, query, *args, **kwargs):
        self.statements.append(query)
        return self._session.sql(query, *args, **kwargs)

    def __getattr__(self, name):
        return getattr(self._session, name)

    def sent(self, source, kind):
        """Statements of one kind that read `source`: plan (the narrow pass),
        range (payloads of a range), piece (payloads of a stretch of a range),
        keys (single documents), narrow (keys of one range) or probe (the
        pre-flight read of a few small documents)."""
        return [q for q in self.statements
                if q.startswith(f"/* fm:{kind} */") and f"FROM {qn(source)}" in q]

    def reads(self, source):
        """(narrow planning passes, range reads) of `source` so far."""
        return len(self.sent(source, "plan")), len(self.sent(source, "range"))

    def payload_statements(self, source):
        return sum(len(self.sent(source, kind)) for kind in ("range", "piece", "keys"))


class LocalMigrator(FederatedTableMigrator):
    """The migrator on Parquet tables in Spark's session catalog. Only the
    statements Parquet lacks are replaced; all table access is serialized
    because a Parquet directory has no transactions."""

    LEASE_SECONDS = 0.0  # tests that exercise the lease turn it on
    CONTROL_SECONDS = 0.0
    COOLOFF_SECONDS = 0.02
    _table_lock = threading.RLock()

    def __init__(self, *args, **kwargs):
        kwargs.setdefault("table_format", "parquet")
        kwargs.setdefault("read_hints", False)
        kwargs.setdefault("retry_seconds", 0.01)
        kwargs.setdefault("staging_schema", TGT)  # the session catalog cannot rename across schemas
        super().__init__(*args, **kwargs)
        self.fail_reads = {}  # range -> how many reads of it fail
        self.fail_if = None  # (batch, piece or None) -> True when that read should fail
        self.down = False  # every source read fails
        self.tamper = None  # df -> df, applied once to a staging write
        self.lose_event = set()  # ranges whose first VERIFIED event is "lost"
        self.refuse_rename = False

    def _append(self, df, table, **kwargs):
        with self._table_lock:
            if self.tamper and ".fm_stg_" in table:
                df, self.tamper = self.tamper(df), None
            super()._append(df, table, **kwargs)

    def _rename(self, source, target):
        if self.refuse_rename:
            raise PermissionError("[PERMISSION_DENIED] User does not own the table (injected)")
        schema, table = parts(target, 3)[1:]
        with self._table_lock:
            self.spark.sql(f"ALTER TABLE {qn(source)} RENAME TO {qi(schema)}.{qi(table)}")

    def _delete(self, table, predicate):
        with self._table_lock:
            keep = table + "_keep"
            self._drop(keep)
            (self.spark.table(qn(table)).where(f"NOT COALESCE(({predicate}), false)")
             .write.format("parquet").saveAsTable(qn(keep)))
            self._drop(table)
            schema, name = parts(table, 3)[1:]
            self.spark.sql(f"ALTER TABLE {qn(keep)} RENAME TO {qi(schema)}.{qi(name)}")

    def _rows(self, sql):
        with self._table_lock:
            return super()._rows(sql)

    def _read(self, job, batch, piece, flow, acct):
        if self.down or self.fail_reads.get(batch.seq, 0) > 0 or (self.fail_if and self.fail_if(batch, piece)):
            self.fail_reads[batch.seq] = self.fail_reads.get(batch.seq, 0) - 1
            acct["reading"] = True
            acct["read"] += (batch.bytes if piece is None else piece.bytes) or 0
            raise RuntimeError("SQLServerException: The connection is closed. (injected)")
        return super()._read(job, batch, piece, flow, acct)

    def _verified(self, job, batch, *args):
        if batch.seq in self.lose_event:
            self.lose_event.discard(batch.seq)
            raise RuntimeError("driver lost before the event was written (injected)")
        super()._verified(job, batch, *args)


# ------------------------------------------------------------------- fixtures
def zipped_xml(doc_id: int, size: int, rnd: random.Random) -> bytes:
    body = "".join(rnd.choice("abcdefghijklmnopqrstuvwxyz0123456789") for _ in range(size))
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("doc.xml", f"<?xml version='1.0'?><doc id='{doc_id}'><body>{body}</body></doc>")
    return buf.getvalue()


def documents(n=400, seed=7, null_keys=0, duplicate_keys=0, outliers=3):
    """Rows of (id, doc_date, payload, sha256_src, bytes_src). Sizes and keys are
    both skewed: a few large documents, a few far-away ids."""
    rnd, rows = random.Random(seed), []
    ids = list(range(1, n + 1)) + [9_000_000_000_000 + i * 1_000_003 for i in range(outliers)]
    ids += [rnd.randint(1, n) for _ in range(duplicate_keys)] + [None] * null_keys
    for doc_id in ids:
        payload = zipped_xml(doc_id or 0, 20_000 if rnd.random() < 0.04 else rnd.randint(100, 900), rnd)
        day = dt.date(2024, 1, 1) + dt.timedelta(days=(doc_id or 0) % 500)
        rows.append((doc_id, day, payload, hashlib.sha256(payload).digest(), len(payload)))
    return rows


DOC_SCHEMA = "id BIGINT, doc_date DATE, payload BINARY, sha256_src BINARY, bytes_src BIGINT"
DOCS = dict(key="id", payload="payload", source_hash="sha256_src", source_bytes="bytes_src")


def make_source(name, rows, schema=DOC_SCHEMA):
    table = f"{SRC}.{name}"
    spark().sql(f"DROP TABLE IF EXISTS {table}")
    spark().createDataFrame(rows, schema).coalesce(1).write.format("parquet").saveAsTable(table)
    return table


def migrator(**kwargs):
    tap = Tap(spark())
    kwargs.setdefault("batch_gb", 60_000 / 1024**3)  # ~60 KB of payload per range
    kwargs.setdefault("max_streams", 2)
    return LocalMigrator(TGT, CTL, spark=tap, **kwargs), tap


def python_digest(hashes):
    total = [0, 0, 0, 0]
    for h in hashes:
        for i in range(4):
            total[i] += int.from_bytes(h[7 * i:7 * i + 7], "big")
    return ".".join(str(v) for v in total)


def events(run_id, target, kind=None, control=CTL):
    rows = [r.asDict() for r in spark().sql(
        f"SELECT * FROM {control}.fm_log WHERE run_id = '{run_id}' AND tbl = '{target}' ORDER BY ord").collect()]
    return [r for r in rows if kind is None or r["event"] == kind]


def held_back(run_id):
    """Latest status per key in fm_quarantine for a run."""
    latest = {}
    for r in spark().sql(f"SELECT * FROM {CTL}.fm_quarantine WHERE run_id = '{run_id}' ORDER BY ord").collect():
        latest[r["k"]] = r.asDict()
    return latest


def count(table, where="1=1"):
    return spark().sql(f"SELECT COUNT(*) FROM {table} WHERE {where}").collect()[0][0]


def run_id(name):
    return f"{name}-{time.time_ns()}"


def flipped(rows, victim):
    """The same rows with one bit changed in one payload, its hash left as it was."""
    out = list(rows)
    i = next(n for n, r in enumerate(out) if r[0] == victim)
    out[i] = (victim, out[i][1], bytes([out[i][2][0] ^ 0x01]) + out[i][2][1:], out[i][3], out[i][4])
    return out


def counting(m, name):
    """Count calls of one method of a migrator."""
    calls, original = {"n": 0}, getattr(m, name)

    def wrapped(*args, **kwargs):
        calls["n"] += 1
        return original(*args, **kwargs)

    setattr(m, name, wrapped)
    return calls


# ------------------------------------------------------------- plan and copy
def test_plan_covers_every_row_once_and_balances_bytes():
    rows = documents(n=500, null_keys=4, duplicate_keys=25)
    source = make_source("plan_docs", rows)
    m, tap = migrator()
    rid = run_id("plan")
    result = m.migrate(source, run_id=rid, dry_run=True, **DOCS)
    assert result.status == "PLANNED" and result.batches >= 5, result.summary()
    plan = events(rid, f"{TGT}.plan_docs", "PLAN")
    matches = " + ".join(f"CASE WHEN {e['predicate']} THEN 1 ELSE 0 END" for e in plan)
    assert count(source, f"({matches}) <> 1") == 0, "a row is covered by zero or several ranges"
    assert any(e["predicate"].endswith("IS NULL") for e in plan), "NULL keys need their own range"
    assert sum(e["exp_rows"] for e in plan) == len(rows)
    assert sum(e["exp_bytes"] for e in plan) == sum(r[4] for r in rows)
    for e in plan:  # the plan's expectations are exact, not estimates
        assert count(source, e["predicate"]) == e["exp_rows"], e
    assert max(e["exp_max"] for e in plan) == max(r[4] for r in rows), "the largest payload of a range must be known"
    sized = sorted(e["exp_bytes"] for e in plan if not e["predicate"].endswith("IS NULL"))[:-1]
    assert max(sized) <= 60_000 + 25_000, f"ranges are not byte-balanced: {sized}"
    assert tap.reads(source) == (1, 0), f"planning must be one narrow pass and no payload read: {tap.reads(source)}"
    narrow = tap.sent(source, "plan")[0]
    assert "payload" not in narrow.replace("bytes_src", "") and "sha256_src" not in narrow, narrow
    job = m._job(rid, source, "id", "payload", "sha256_src", "bytes_src", None, None)
    per_range = {r[0]: r[1] for r in spark().sql(f"SELECT seq, COUNT(*) FROM {job.manifest} GROUP BY seq").collect()}
    assert per_range == {e["seq"]: e["exp_rows"] for e in plan}, "the manifest must record every key with its range"


def test_end_to_end_verify_digest_and_publish():
    rows = documents(n=400)
    source = make_source("e2e_docs", rows)
    m, tap = migrator()
    rid = run_id("e2e")
    result = m.migrate(source, run_id=rid, **DOCS)
    assert result.status == "PUBLISHED", result.summary()
    target = f"{TGT}.e2e_docs"
    assert count(target) == len(rows) == result.rows
    assert result.bytes == sum(r[4] for r in rows)
    # every stored payload hashes to the value Python computed before Spark ever saw it
    assert count(target, "sha256_src <=> unhex(sha2(payload, 256))") == len(rows)
    expected = python_digest(r[3] for r in rows)
    assert result.digest_src == expected == result.digest_dbx, (result.digest_src, result.digest_dbx, expected)
    log = events(rid, target)
    assert {e["event"] for e in log} == {"RUN", "SCANNED", "PLAN", "PREFLIGHT", "VERIFIED", "PUBLISHED", "REPORT"}
    assert tap.reads(source) == (1, result.batches), f"source read more than once per row: {tap.reads(source)}"
    assert not tap.sent(source, "keys") and not tap.sent(source, "narrow") and len(tap.sent(source, "probe")) == 1
    assert result.read_bytes == result.bytes and result.read_ratio == 1.0, result.summary()
    for q in tap.sent(source, "range"):  # the read carries no check: nothing that arrived is thrown away
        assert "assert_true" not in q and "sha2(" not in q, q
    report = json.loads(events(rid, target, "REPORT")[0]["detail"])
    assert report["rows"] == len(rows) and report["read_ratio"] == 1.0 and report["quarantined"] == 0, report
    assert not [q for q in tap.statements if " JOIN " in q and "fm_stg_" in q], "a clean final gate must not join anything"
    props = {r["key"]: r["value"] for r in spark().sql(f"SHOW TBLPROPERTIES {target}").collect()}
    assert len(result.merkle_root) == 64 and props["fm.merkle_root"] == result.merkle_root == report["merkle_root"]
    left = [t.name for t in spark().catalog.listTables("tgt") if t.name.startswith(("fm_stg_e2e", "fm_probe"))]
    assert not left, left


def test_a_document_that_does_not_match_its_hash_is_read_again_by_key_and_held_back():
    rows = documents(n=300)
    victim = 137
    source = make_source("bad_docs", flipped(rows, victim))
    m, tap = migrator()
    rid = run_id("bad")
    first = m.migrate(source, run_id=rid, **DOCS)
    assert first.status == "INCOMPLETE" and first.verified == first.batches - 1, first.summary()
    assert "integrity" in first.failures[0] and str(victim) in first.failures[0], first.failures
    target = f"{TGT}.bad_docs"
    assert not spark().catalog.tableExists(target), "published although a document failed verification"
    bad = events(rid, target, "FAILED")[0]
    plan = {e["seq"]: e for e in events(rid, target, "PLAN")}[bad["seq"]]
    assert count(first.staging, f"id = {victim}") == 0, "the unverified document stayed in staging"
    assert count(first.staging, plan["predicate"]) == plan["exp_rows"] - 1, "the rest of its range must be kept"
    assert held_back(rid)[str(victim)]["status"] == "QUARANTINED"
    assert tap.reads(source) == (1, first.batches), "the range must not be read again for one document"
    assert len(tap.sent(source, "keys")) == 1 and f"IN ({victim})" in tap.sent(source, "keys")[0]

    make_source("bad_docs", rows)  # the source is healthy again
    second = m.migrate(source, run_id=rid, **DOCS)
    assert second.status == "PUBLISHED", second.summary()
    assert count(target) == len(rows) and count(target, f"id = {victim}") == 1
    assert tap.reads(source) == (1, first.batches), "resume must not read any range again"
    assert len(tap.sent(source, "keys")) == 2, "a resume must ask for the held document again"
    assert not tap.sent(source, "narrow"), "and for nothing else: which document is missing is already known"
    assert held_back(rid)[str(victim)]["status"] == "RESOLVED" and second.quarantined == 0
    assert 1.0 < second.read_ratio < 1.05, second.summary()


def test_bytes_changed_after_landing_are_caught_and_repaired_by_key():
    from pyspark.sql import functions as F

    rows = documents(n=300)
    source = make_source("stored_docs", rows)
    m, tap = migrator(max_streams=1)
    m.tamper = lambda df: df.withColumn(
        "payload", F.when(F.col("id") == 42, F.lit(b"not what the source sent")).otherwise(F.col("payload")))
    rid = run_id("stored")
    result = m.migrate(source, run_id=rid, **DOCS)
    assert result.status == "PUBLISHED", result.summary()
    target = f"{TGT}.stored_docs"
    assert not events(rid, target, "FAILED")
    assert any("repaired" in (e["detail"] or "") for e in events(rid, target, "VERIFIED"))
    assert tap.reads(source) == (1, result.batches) and len(tap.sent(source, "keys")) == 1
    assert "IN (42)" in tap.sent(source, "keys")[0]
    assert count(target) == len(rows)
    assert count(target, "sha256_src <=> unhex(sha2(payload, 256))") == len(rows), "corrupt bytes were published"


def test_a_range_that_lands_twice_is_repaired_whatever_the_drift_setting():
    rows = documents(n=200)
    for mode, repair_keys in (("fail", 1000), ("follow", 1000), ("fail", 5)):
        name = f"twice_{mode}_{repair_keys}"
        source = make_source(name, rows)
        m, tap = migrator(drift=mode, max_streams=1)
        m.REPAIR_KEYS = repair_keys
        m.tamper = lambda df: df.union(df)  # as if a second writer landed the same range
        rid = run_id(name)
        result = m.migrate(source, run_id=rid, **DOCS)
        target = f"{TGT}.{name}"
        assert result.status == "PUBLISHED", result.summary()
        assert count(target) == len(rows), f"{mode}: {count(target)} rows published for {len(rows)} in the source"
        assert spark().sql(f"SELECT COUNT(*) - COUNT(DISTINCT id) FROM {target}").collect()[0][0] == 0, "duplicates"
        assert len(tap.sent(source, "narrow")) == 1, "one narrow read tells a landing fault from a changed source"
        resets, repairs = events(rid, target, "RESET"), events(rid, target, "REPAIR")
        if repair_keys == 5:  # too many keys differ: cheaper to read the range once more
            assert len(resets) == 1 and not repairs and tap.reads(source)[1] == result.batches + 1
        else:
            assert not resets and len(repairs) == 1
            assert tap.reads(source)[1] == result.batches and len(tap.sent(source, "keys")) == 1


def test_held_documents_are_released_one_by_one_as_the_source_is_fixed():
    rows = documents(n=200)
    source = make_source("held_docs", flipped(flipped(rows, 61), 62))  # two wrong documents in one range
    m, tap = migrator()
    rid = run_id("held")
    first = m.migrate(source, run_id=rid, **DOCS)
    assert first.status == "INCOMPLETE" and all(key in " ".join(first.failures) for key in ("61", "62")), first.summary()
    assert {k: h["status"] for k, h in held_back(rid).items()} == {"61": "QUARANTINED", "62": "QUARANTINED"}

    make_source("held_docs", flipped(rows, 62))  # the source repairs one of them
    second = m.migrate(source, run_id=rid, **DOCS)
    assert second.status == "INCOMPLETE" and "keys 62" in " ".join(second.failures), second.summary()
    assert {k: h["status"] for k, h in held_back(rid).items()} == {"61": "RESOLVED", "62": "QUARANTINED"}
    assert count(second.staging, "id = 61") == 1 and count(second.staging, "id = 62") == 0

    lenient, tap2 = migrator(on_bad="quarantine")  # the operator decides to publish without the last one
    third = lenient.migrate(source, run_id=rid, **DOCS)
    assert third.status == "PUBLISHED" and third.quarantined == 1, third.summary()
    assert count(f"{TGT}.held_docs") == len(rows) - 1 and count(f"{TGT}.held_docs", "id = 62") == 0
    assert tap.reads(source)[1] == first.batches and tap2.payload_statements(source) == 0, "no range was read twice"


def test_documents_that_cannot_be_verified_can_be_set_aside():
    rows = flipped(documents(n=200), 61)
    i = next(n for n, r in enumerate(rows) if r[0] == 60)
    rows[i] = (60, rows[i][1], rows[i][2], None, rows[i][4])  # a payload whose hash the source did not send
    source = make_source("aside_docs", rows)
    m, tap = migrator(on_bad="quarantine")
    rid = run_id("aside")
    result = m.migrate(source, run_id=rid, **DOCS)
    assert result.status == "PUBLISHED", result.summary()
    target = f"{TGT}.aside_docs"
    assert count(target) == len(rows) - 2 and count(target, "id IN (60, 61)") == 0
    assert result.quarantined == 2 and "left out" in result.summary()
    held = held_back(rid)
    assert set(held) == {"60", "61"} and all(h["status"] == "QUARANTINED" for h in held.values()), held
    assert "no hash" in held["60"]["reason"] and "SHA-256" in held["61"]["reason"]
    assert json.loads(events(rid, target, "REPORT")[0]["detail"])["quarantined"] == 2
    assert tap.reads(source)[1] == result.batches, "no range may be read twice for two documents"


def test_a_wrong_hash_column_is_found_on_one_document_before_any_range_is_read():
    rows = [(r[0], r[1], r[2], hashlib.sha256(b"something else").digest(), r[4]) for r in documents(n=300)]
    source = make_source("wrong_hash", rows)
    m, tap = migrator()
    try:
        m.migrate(source, run_id=run_id("wronghash"), **DOCS)
        raise AssertionError("a hash column that is not the SHA-256 of the payload was accepted")
    except ConfigError as exc:
        assert "must be the SHA-256" in str(exc) and "No range was read" in str(exc), exc
    assert tap.reads(source) == (1, 0) and len(tap.sent(source, "probe")) == 1

    # Without the pre-flight the first range shows it, and the run stops there
    # instead of reading every range to learn the same thing.
    blind, tap2 = migrator(preflight=False, batch_gb=15_000 / 1024**3)
    rid = run_id("wronghash-blind")
    result = blind.migrate(source, run_id=rid, **DOCS)
    assert result.status == "INCOMPLETE" and result.batches >= 15, result.summary()
    assert any("fails the hash comparison" in f for f in result.failures) and "would repeat for every range" in result.note
    assert tap2.reads(source)[1] <= 4, f"{tap2.reads(source)[1]} ranges were read to report one configuration error"
    assert not tap2.sent(source, "keys") and not held_back(rid), "a configuration error must not be repaired row by row"


def test_hash_is_added_when_the_source_has_none():
    rows = [(r[0], r[2]) for r in documents(n=120)]
    source = make_source("plain_docs", rows, "id BIGINT, payload BINARY")
    m, tap = migrator(batch_rows=40)
    result = m.migrate(source, key="id", payload="payload", run_id=run_id("plain"))
    assert result.status == "PUBLISHED", result.summary()
    stored = {r["id"]: bytes(r["sha256"]) for r in spark().sql(f"SELECT id, sha256 FROM {TGT}.plain_docs").collect()}
    assert stored == {r[0]: hashlib.sha256(r[1]).digest() for r in rows}
    assert result.digest_dbx == python_digest(stored.values())


def test_run_ids_never_share_staging_and_tables_never_share_a_log():
    people = [(i, f"name{i}") for i in range(1, 41)]
    a = make_source("small_a", people, "id INT, name STRING")
    b = make_source("small_b", people[:25], "id INT, name STRING")
    m, tap = migrator()
    one = m._job("1012345678901234-555000111222333", a, "id", None, None, None, None, None).staging
    two = m._job("1012345678901234-555000999888777", a, "id", None, None, None, None, None).staging
    assert one != two, "two job runs would write into the same staging table"
    rid = run_id("multi")
    results = m.migrate_all([dict(source=a, key="id"), dict(source=b, key="id")], run_id=rid)
    assert [r.status for r in results] == ["PUBLISHED", "PUBLISHED"], [r.summary() for r in results]
    assert count(f"{TGT}.small_a") == 40 and count(f"{TGT}.small_b") == 25
    for name in ("small_a", "small_b"):  # tables without a payload: rows and keys are still reconciled
        log = [e["event"] for e in events(rid, f"{TGT}.{name}")]
        assert log.count("PLAN") == 1 and log.count("PUBLISHED") == 1, log


def test_date_decimal_and_timestamp_keys():
    from decimal import Decimal

    rows = [(dt.date(2020, 1, 1) + dt.timedelta(days=i % 200), Decimal(i * 7), dt.datetime(2024, 1, 1) + dt.timedelta(seconds=i * 3601, microseconds=i * 37), f"v{i}")
            for i in range(240)]
    source = make_source("typed", rows, "d DATE, n DECIMAL(18,0), t TIMESTAMP, v STRING")
    for key in ("d", "n", "t"):
        m, tap = migrator(batch_rows=50)
        rid = run_id(f"typed-{key}")
        target = f"{TGT}.typed_{key}"
        result = m.migrate(source, key=key, target=target, run_id=rid)
        assert result.status == "PUBLISHED" and count(target) == 240, result.summary()
        plan = events(rid, target, "PLAN")
        assert len(plan) >= 4, plan
        matches = " + ".join(f"CASE WHEN {e['predicate']} THEN 1 ELSE 0 END" for e in plan)
        assert count(source, f"({matches}) <> 1") == 0, f"key {key}: coverage is not exactly once"
        if key == "t":  # closed just above the largest key, with no more than milliseconds in the literal
            assert re.search(r"< TIMESTAMP'\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d{3}'$", plan[-1]["predicate"]), plan[-1]["predicate"]
    try:
        migrator()[0].migrate(source, key="v", run_id=run_id("typed-v"))
        raise AssertionError("a string split key was accepted")
    except ConfigError:
        pass


def test_timestamp_keys_need_a_session_zone_without_daylight_saving():
    assert next_millisecond("2024-01-01 00:00:00.123456") == "2024-01-01 00:00:00.124"
    assert next_millisecond("2024-01-01 00:00:00") == "2024-01-01 00:00:00.001"
    assert next_millisecond("2024-12-31 23:59:59.9995") == "2025-01-01 00:00:00.000"
    assert fixed_offset_zone("UTC") and fixed_offset_zone("+01:00") and not fixed_offset_zone("Europe/Warsaw")
    spark().sql(f"DROP TABLE IF EXISTS {SRC}.zone_ts")
    spark().sql(f"CREATE TABLE {SRC}.zone_ts USING parquet AS SELECT timestamp_seconds(1729980000 + id * 300) AS ts, "
                "CAST(id AS STRING) AS v FROM range(0, 72)")  # crosses the hour that repeats in Warsaw
    spark().conf.set("spark.sql.session.timeZone", "Europe/Warsaw")
    try:
        m, tap = migrator(batch_rows=7)
        try:
            m.migrate(f"{SRC}.zone_ts", key="ts", run_id=run_id("zone"))
            raise AssertionError("a timestamp key was accepted in a zone with daylight saving")
        except ConfigError as exc:
            assert "UTC" in str(exc)
        assert tap.reads(f"{SRC}.zone_ts") == (0, 0), "the refusal must come before the source is read"
    finally:
        spark().conf.set("spark.sql.session.timeZone", "UTC")
    result = migrator(batch_rows=7)[0].migrate(f"{SRC}.zone_ts", key="ts", run_id=run_id("zone-utc"))
    assert result.status == "PUBLISHED" and count(f"{TGT}.zone_ts") == 72, result.summary()


def test_plan_is_the_same_however_the_manifest_is_partitioned():
    """Large manifests are sorted in many partitions. The ranges must not
    depend on how many: force 1 and then about 14 and compare."""
    from federated_migrator import plan as planning

    rows = documents(n=520, null_keys=3, duplicate_keys=30)
    source = make_source("parts_docs", rows)
    plans, default = [], planning.ROWS_PER_PARTITION
    try:
        for rows_per_partition in (default, 40):
            planning.ROWS_PER_PARTITION = rows_per_partition
            m, tap = migrator()
            rid = run_id(f"parts-{rows_per_partition}")
            target = f"{TGT}.parts_{rows_per_partition}"
            assert m.migrate(source, target=target, run_id=rid, dry_run=True, **DOCS).status == "PLANNED"
            plans.append([(e["predicate"], e["exp_rows"], e["exp_bytes"]) for e in events(rid, target, "PLAN")])
            assert (m.last_plan_info["partitions"] == 1) == (rows_per_partition == default), m.last_plan_info
    finally:
        planning.ROWS_PER_PARTITION = default
    assert plans[0] == plans[1] and len(plans[0]) >= 6, (len(plans[0]), len(plans[1]))


# ---------------------------------------------------------- digests and proofs
def test_spark_and_python_build_the_same_merkle_tree():
    for n in (0, 1, 2, 3, 5, 8, 257):
        rows = [(None if i == 3 else i, hashlib.sha256(str(i).encode()).digest() if i % 7 else None) for i in range(n)]
        spark().createDataFrame(rows, "id BIGINT, h BINARY").createOrReplaceTempView("merkle_rows")
        row = spark().sql(f"SELECT hex({merkle.top_sql('leaf')}), {merkle.sums_sql('leaf')} "
                          f"FROM (SELECT {merkle.leaf_sql('id', 'h')} AS leaf FROM merkle_rows)").collect()[0]
        leaves = [merkle.leaf_hash(None if k is None else str(k), h) for k, h in rows]
        assert (bytes.fromhex(row[0]) if row[0] else None) == merkle.top(sorted(leaves)), n
        sums = [sum(int.from_bytes(leaf[7 * i:7 * i + 7], "big") for leaf in leaves) for i in range(4)]
        assert merkle.dotted(row[1:5]) == merkle.dotted(sums), n
        ordered = sorted(leaves)
        for index in range(0, n, max(1, n // 5)):  # every path climbs to the same top
            assert merkle.climb(ordered[index], merkle.path(ordered, index)) == merkle.top(ordered), (n, index)


def test_row_digests_add_up_and_tell_a_null_from_a_value():
    def digest(where):
        row = spark().sql(f"SELECT {merkle.row_sums_sql('k', 'n', 'h')} FROM digest_rows WHERE {where}").collect()[0]
        return merkle.dotted(row)

    rows = [(i, i * 3, hashlib.sha256(str(i).encode()).digest()) for i in range(1, 500)] + [(None, 5, None), (5, None, None)]
    spark().createDataFrame(rows, "k BIGINT, n BIGINT, h BINARY").createOrReplaceTempView("digest_rows")
    whole = digest("true")
    assert merkle.add([digest("k <= 200"), digest("k > 200"), digest("k IS NULL")]) == whole, "digests of parts must add up"
    assert merkle.sub(whole, digest("k = 77")) == digest("NOT (k <=> 77)"), "and a part can be taken away again"
    assert digest("k IS NULL") != digest("k = 5 AND n IS NULL"), "(NULL, 5) and (5, NULL) are different rows"
    assert digest("k = 7") != digest("k = 8") and merkle.add([]) == merkle.ZERO == digest("false")


def test_merkle_root_is_reproducible_and_proves_single_documents():
    rows = documents(n=300)
    source = make_source("proof_docs", rows)
    m, tap = migrator()
    rid = run_id("proof")
    result = m.migrate(source, run_id=rid, **DOCS)
    assert result.status == "PUBLISHED", result.summary()
    target = f"{TGT}.proof_docs"

    # The same root, computed here from the fixture with nothing from the package.
    def sha(data):
        return hashlib.sha256(data).digest()

    def top(nodes):
        while len(nodes) > 1:
            nodes = [sha(b"\x01" + nodes[i] + nodes[i + 1]) if i + 1 < len(nodes) else nodes[i] for i in range(0, len(nodes), 2)]
        return nodes[0] if nodes else b""

    def seal(nodes):
        return sha(b"\x02" + len(nodes).to_bytes(8, "big") + top(list(nodes)))

    plan = events(rid, target, "PLAN")
    member = {r[0]: r[1] for r in spark().sql(
        f"SELECT id, CASE {' '.join('WHEN ' + e['predicate'] + ' THEN ' + str(e['seq']) for e in plan)} END FROM {source}").collect()}
    leaves = {}
    for r in rows:
        leaves.setdefault(member[r[0]], []).append(sha(b"\x00" + str(r[0]).encode() + b"\x00" + r[3]))
    expected = seal([seal(sorted(leaves[seq])) for seq in sorted(leaves)]).hex()
    assert result.merkle_root == expected, "the table's Merkle root must follow from its keys and payload hashes alone"
    assert f"merkle   {expected}" in result.summary()

    before = len(tap.statements)
    proof = m.prove(target, rid, 137)
    doc = next(r for r in rows if r[0] == 137)
    assert verify_proof(proof) and proof["table_root"] == expected and proof["key"] == "137"
    assert bytes.fromhex(proof["content"]) == doc[3] and len(proof["range_path"]) <= 7 and len(proof["table_path"]) <= 4
    assert not [q for q in tap.statements[before:] if f"FROM {qn(source)}" in q or "payload" in q], "a proof reads keys and hashes only"
    assert not verify_proof({**proof, "content": hashlib.sha256(b"another document").hexdigest()})
    assert not verify_proof({**proof, "key": "138"}) and not verify_proof({**proof, "range_rows": proof["range_rows"] + 1})
    try:
        m.prove(target, rid, 123456)
        raise AssertionError("a document that is not in the table was proven")
    except ConfigError:
        pass

    neighbour = next(k for k, seq in member.items() if seq == member[137] and k != 137)
    m._delete(target, f"id = {neighbour}")  # the table changes after it was published
    try:
        m.prove(target, rid, 137)
        raise AssertionError("a proof was given for a table that no longer matches its root")
    except IntegrityError:
        pass

    plain, _ = migrator(merkle=False)  # the tree can be switched off; every other check stays
    other = plain.migrate(source, run_id=run_id("proof-off"), target=f"{TGT}.proof_off", **DOCS)
    assert other.status == "PUBLISHED" and other.merkle_root == "", other.summary()


def test_final_gate_is_one_scan_and_finds_a_changed_hash_by_range():
    from pyspark.sql import functions as F

    rows = documents(n=300)
    source = make_source("gate_docs", rows)
    m, tap = migrator(max_streams=1)
    rid = run_id("gate")
    held = m.migrate(source, run_id=rid, publish=False, **DOCS)
    assert held.status == "VERIFIED", held.summary()
    before = len(tap.statements)
    assert m.migrate(source, run_id=rid, publish=False, **DOCS).status == "VERIFIED"
    again = tap.statements[before:]
    assert not [q for q in again if "fm_keys_" in q], "the gate of an untouched table needs no manifest and no join"
    assert not [q for q in again if f"FROM {qn(source)}" in q and not q.startswith("EXPLAIN")], "and nothing from the source"

    # A recorded hash is rewritten after verification: keys, counts and lengths stay as they were.
    changed = spark().table(held.staging).withColumn(
        "sha256_src", F.when(F.col("id") == 9, F.lit(hashlib.sha256(b"not this document").digest())).otherwise(F.col("sha256_src")))
    changed.write.format("parquet").saveAsTable(held.staging + "_x")
    spark().sql(f"DROP TABLE {held.staging}")
    spark().sql(f"ALTER TABLE {held.staging}_x RENAME TO {'.'.join(held.staging.split('.')[1:])}")
    verifications = counting(m, "_verify")
    blocked = m.migrate(source, run_id=rid, **DOCS)
    assert blocked.status == "GATE_FAILED" and "1 range(s) invalidated" in blocked.note, blocked.summary()
    assert "payload hashes are not the verified ones" in blocked.failures[0] and verifications["n"] == 0
    repaired = m.migrate(source, run_id=rid, **DOCS)
    target = f"{TGT}.gate_docs"
    assert repaired.status == "PUBLISHED" and count(target) == len(rows), repaired.summary()
    assert count(target, "sha256_src <=> unhex(sha2(payload, 256))") == len(rows)
    assert len(tap.sent(source, "keys")) == 1 and "IN (9)" in tap.sent(source, "keys")[0], "one document, by key"
    assert tap.reads(source)[1] == held.batches and not tap.sent(source, "piece")


# -------------------------------------------------------------- bisection
def test_a_read_that_keeps_failing_is_retried_in_halves():
    rows = documents(n=300)
    source = make_source("halves_docs", rows)
    m, tap = migrator(max_streams=1, max_attempts=6)
    m.REPAIR_KEYS = 5  # the fixture's ranges hold about 45 documents; here six missing ones count as many
    # The link cannot carry more than 25 KB in one read; ranges hold about 60 KB.
    m.fail_if = lambda batch, piece: batch.seq == 1 and ((batch.bytes if piece is None else piece.bytes) or 0) > 25_000
    rid = run_id("halves")
    result = m.migrate(source, run_id=rid, **DOCS)
    target = f"{TGT}.halves_docs"
    assert result.status == "PUBLISHED" and count(target) == len(rows), result.summary()
    assert spark().sql(f"SELECT COUNT(*) - COUNT(DISTINCT id) FROM {target}").collect()[0][0] == 0, "duplicates"
    failed = [e for e in events(rid, target, "FAILED") if e["seq"] == 1]
    done = next(e for e in events(rid, target, "VERIFIED") if e["seq"] == 1)
    assert len(failed) >= 2 and "piece(s)" in done["detail"], (len(failed), done["detail"])
    pieces = tap.sent(source, "piece")
    assert len(pieces) >= 3 and tap.reads(source)[1] == result.batches - 1, "the range got through only in pieces"
    assert not events(rid, target, "RESET") and not events(rid, target, "REPAIR"), "nothing that landed was thrown away"
    plan = {e["seq"]: e for e in events(rid, target, "PLAN")}[1]
    assert sum(count(source, f"({plan['predicate']}) AND ({q.split(' WHERE ', 1)[1]})") for q in pieces) == plan["exp_rows"], \
        "the pieces must cover the range exactly once"


def test_pieces_that_landed_survive_a_failed_read_and_a_restart():
    rows = documents(n=300)
    source = make_source("kept_docs", rows)
    m, tap = migrator(max_streams=1, max_attempts=2)
    m.REPAIR_KEYS = 5  # the fixture's ranges hold about 45 documents; here six missing ones count as many
    reads = {"pieces": 0}

    def the_whole_range_and_the_second_half_fail(batch, piece):
        if batch.seq != 1:
            return False
        if piece is None:
            return True
        reads["pieces"] += 1
        return reads["pieces"] == 2

    m.fail_if = the_whole_range_and_the_second_half_fail
    rid = run_id("kept")
    first = m.migrate(source, run_id=rid, **DOCS)
    target = f"{TGT}.kept_docs"
    assert first.status == "INCOMPLETE" and first.verified == first.batches - 1, first.summary()
    plan = {e["seq"]: e for e in events(rid, target, "PLAN")}[1]
    landed = count(first.staging, plan["predicate"])
    assert 0 < landed < plan["exp_rows"], f"the first half should have stayed in staging: {landed} of {plan['exp_rows']}"
    assert len(tap.sent(source, "piece")) == 1
    kept = spark().sql(f"SELECT MAX(id) FROM {first.staging} WHERE {plan['predicate']}").collect()[0][0]

    m.fail_if = None  # a new job run: the link is fine again
    second = m.migrate(source, run_id=rid, **DOCS)
    assert second.status == "PUBLISHED" and count(target) == len(rows), second.summary()
    assert spark().sql(f"SELECT COUNT(*) - COUNT(DISTINCT id) FROM {target}").collect()[0][0] == 0, "duplicates"
    later = tap.sent(source, "piece")[1:]
    assert later and all(count(source, f"({q.split(' WHERE ', 1)[1]}) AND id <= {kept}") == 0 for q in later), \
        "what had landed was read again"
    assert not [e for e in events(rid, target, "RESET") + events(rid, target, "REPAIR") if e["seq"] == 1]
    assert tap.reads(source)[1] == first.batches - 1 and not tap.sent(source, "narrow")


# ------------------------------------------------------- resume and recovery
def test_resume_keeps_the_plan_when_the_source_grows():
    rows = documents(n=300, outliers=0)
    source = make_source("resume_docs", rows)
    m, tap = migrator(max_attempts=1)
    m.fail_reads = {2: 1}
    rid = run_id("resume")
    first = m.migrate(source, run_id=rid, **DOCS)
    assert first.status == "INCOMPLETE" and first.verified == first.batches - 1, first.summary()
    before = tap.reads(source)
    late = documents(n=40, seed=99, outliers=0)
    late = [(r[0] + 10_000,) + r[1:] for r in late]  # new documents arrive at the tail
    spark().createDataFrame(late, DOC_SCHEMA).write.format("parquet").mode("append").saveAsTable(source)

    second = m.migrate(source, run_id=rid, **DOCS)
    assert second.status == "PUBLISHED", second.summary()
    target = f"{TGT}.resume_docs"
    assert count(target) == len(rows), f"expected the planned snapshot of {len(rows)} rows, got {count(target)}"
    assert spark().sql(f"SELECT COUNT(*) - COUNT(DISTINCT id) FROM {target}").collect()[0][0] == 0, "duplicates"
    narrow, reads = tap.reads(source)
    assert narrow == 1 and reads == before[1], f"resume re-planned or re-read finished ranges: {narrow}, {reads - before[1]}"
    assert len(tap.sent(source, "piece")) == 2, "the one range whose read had failed comes back in two halves"


def test_a_commit_whose_event_was_lost_is_not_read_again():
    rows = documents(n=300)
    source = make_source("lost_docs", rows)
    m, tap = migrator(max_streams=1)
    m.lose_event = {1}
    rid = run_id("lost")
    result = m.migrate(source, run_id=rid, **DOCS)
    assert result.status == "PUBLISHED", result.summary()
    target = f"{TGT}.lost_docs"
    recovered = [e for e in events(rid, target, "VERIFIED") if e["seq"] == 1]
    assert "not read again" in (recovered[0]["detail"] or ""), recovered
    assert tap.reads(source) == (1, result.batches), tap.reads(source)
    assert count(target) == len(rows) and result.read_ratio == 1.0


def test_a_stop_between_the_narrow_pass_and_the_plan_does_not_scan_the_source_again():
    rows = documents(n=200)
    source = make_source("cut_docs", rows)
    m, tap = migrator()
    rid = run_id("cut")
    original = migrator_module.cut_manifest

    def lost(*args, **kwargs):
        raise RuntimeError("driver lost while cutting the plan (injected)")

    migrator_module.cut_manifest = lost
    try:
        m.migrate(source, run_id=rid, dry_run=True, **DOCS)
        raise AssertionError("the injected failure did not surface")
    except RuntimeError:
        pass
    finally:
        migrator_module.cut_manifest = original
    assert m.migrate(source, run_id=rid, dry_run=True, **DOCS).status == "PLANNED"
    assert tap.reads(source) == (1, 0), "the keys were already here: SQL Server must not be scanned twice"


def test_running_a_published_run_again_changes_nothing():
    rows = documents(n=200)
    source = make_source("again_docs", rows)
    m, tap = migrator()
    rid = run_id("again")
    assert m.migrate(source, run_id=rid, **DOCS).status == "PUBLISHED"
    before = len([q for q in tap.statements if f"FROM {qn(source)}" in q])
    again = m.migrate(source, run_id=rid, **DOCS)
    assert again.status == "PUBLISHED" and "already published" in again.note, again.summary()
    assert count(f"{TGT}.again_docs") == len(rows), "re-running a finished run damaged the table"
    assert len([q for q in tap.statements if f"FROM {qn(source)}" in q]) == before, "re-running a finished run read the source"


def test_unknown_errors_are_retried_and_known_dead_ends_are_not():
    retry = ["SQLServerException: The connection is closed.", "The TCP/IP connection to the host has failed",
             "Lock request time out period exceeded", "ExecutorLostFailure (executor 7 exited)", "something new"]
    assert [classify(RuntimeError(text)) for text in retry] == ["retry"] * len(retry)
    assert classify(TimeoutError("range 3 did not finish")) == "retry"
    assert classify(RuntimeError("[INSUFFICIENT_PERMISSIONS] cannot select")) == "fatal"
    assert classify(DriftError("the source changed")) == "drift"

    rows = documents(n=120)
    source = make_source("retry_docs", rows)
    m, tap = migrator(max_attempts=3)
    m.fail_reads = {0: 2}  # two transient failures, then the source answers
    result = m.migrate(source, run_id=run_id("retry"), **DOCS)
    assert result.status == "PUBLISHED", result.summary()
    assert result.read_bytes > result.bytes and result.read_ratio > 1.0, "failed reads must show in the read ratio"


def test_a_failed_log_write_does_not_abort_the_table():
    rows = documents(n=120)
    source = make_source("logfail_docs", rows)
    m, tap = migrator(max_attempts=1)
    m.fail_reads = {1: 1}
    original, armed = m._event, {"on": True}

    def flaky(job, event, **fields):
        if event == "FAILED" and armed["on"]:
            armed["on"] = False
            raise RuntimeError("the commit to fm_log failed (injected)")
        return original(job, event, **fields)

    m._event = flaky
    rid = run_id("logfail")
    result = m.migrate(source, run_id=rid, **DOCS)
    assert result.status == "INCOMPLETE" and result.verified == result.batches - 1, result.summary()
    assert m.migrate(source, run_id=rid, **DOCS).status == "PUBLISHED"


def test_a_log_written_by_version_0_2_is_extended_in_place():
    control = "spark_catalog.ctl02"
    spark().sql(f"CREATE SCHEMA IF NOT EXISTS {control}")
    spark().sql(f"DROP TABLE IF EXISTS {control}.fm_log")
    spark().sql(f"""CREATE TABLE {control}.fm_log (run_id STRING, tbl STRING, seq INT, event STRING, attempt INT,
        predicate STRING, lo STRING, hi STRING, exp_rows BIGINT, exp_bytes BIGINT, rows BIGINT, bytes BIGINT, bad BIGINT,
        digest_src STRING, digest_dbx STRING, secs DOUBLE, streams INT, detail STRING, ord BIGINT, ts TIMESTAMP)
        USING parquet""")
    spark().sql(f"INSERT INTO {control}.fm_log (run_id, tbl, seq, event, ord) VALUES ('old-run', 'x.y.z', -1, 'RUN', 1)")
    rows = documents(n=60)
    source = make_source("oldlog_docs", rows)
    m = LocalMigrator(TGT, control, spark=Tap(spark()), batch_gb=60_000 / 1024**3, max_streams=2)
    rid = run_id("oldlog")
    assert m.migrate(source, run_id=rid, **DOCS).status == "PUBLISHED"
    assert count(f"{control}.fm_log", "run_id = 'old-run'") == 1 and events(rid, f"{TGT}.oldlog_docs", "VERIFIED", control)[0]["src_bytes"] > 0


# ------------------------------------------------------------------- drift
def test_drift_blocks_without_reading_again_and_can_be_followed():
    rows = documents(n=300)
    changed = [r for r in rows if r[0] != 77]  # a document disappears after planning
    for mode in ("fail", "follow"):
        name = f"drift_{mode}_docs"
        source = make_source(name, rows)
        m, tap = migrator(drift=mode)
        rid = run_id(f"drift-{mode}")
        target = f"{TGT}.{name}"
        assert m.migrate(source, run_id=rid, dry_run=True, **DOCS).status == "PLANNED"
        make_source(name, changed)
        result = m.migrate(source, run_id=rid, **DOCS)
        if mode == "follow":
            assert result.status == "PUBLISHED" and result.rows == len(changed) and result.replanned == 1, result.summary()
            assert count(target) == len(changed) and count(target, "id = 77") == 0
            assert len(events(rid, target, "REPLAN")) == 1 and tap.reads(source) == (1, result.batches)
            assert not tap.sent(source, "keys"), "the range was read after the change: nothing left to fetch"
            continue
        assert result.status == "INCOMPLETE" and "source changed" in result.failures[0], result.summary()
        assert "drift='follow'" in result.note and not spark().catalog.tableExists(target)
        assert len(events(rid, target, "FAILED")) == 1, "drift is not transient and must not be retried"
        sent = len([q for q in tap.statements if f"FROM {qn(source)}" in q])
        for _ in range(2):  # resuming a blocked run asks SQL Server for nothing at all
            again = m.migrate(source, run_id=rid, **DOCS)
            assert again.status == "INCOMPLETE" and again.verified == again.batches - 1, again.summary()
            assert "source changed" in again.failures[0]
        assert len([q for q in tap.statements if f"FROM {qn(source)}" in q]) == sent, "a blocked range was asked about again"
        assert len(tap.sent(source, "narrow")) == 1
        follower, tap2 = migrator(drift="follow")  # the operator decides to take the source as it is now
        done = follower.migrate(source, run_id=rid, **DOCS)
        assert done.status == "PUBLISHED" and count(target) == len(changed), done.summary()
        assert tap2.payload_statements(source) == 0, "what was copied already matched the source: no payload read"


def test_duplicates_added_after_verification_are_found_and_repaired_by_key():
    rows = documents(n=300)
    source = make_source("dup_docs", rows)
    m, tap = migrator(max_streams=1)
    rid = run_id("dup")
    held = m.migrate(source, run_id=rid, publish=False, **DOCS)
    assert held.status == "VERIFIED", held.summary()
    m._append(spark().sql(f"SELECT * FROM {held.staging} WHERE id IN (5, 6)"), held.staging)  # a second writer
    verifications = counting(m, "_verify")
    blocked = m.migrate(source, run_id=rid, **DOCS)
    assert blocked.status == "GATE_FAILED" and "1 range(s) invalidated" in blocked.note, blocked.summary()
    assert verifications["n"] == 0, "finding the range that holds a duplicate must not re-hash the table"
    assert not spark().catalog.tableExists(f"{TGT}.dup_docs")
    repaired = m.migrate(source, run_id=rid, **DOCS)
    assert repaired.status == "PUBLISHED", repaired.summary()
    assert count(f"{TGT}.dup_docs") == len(rows)
    assert verifications["n"] == 2, f"only the damaged range is hashed again: {verifications['n']}"
    assert tap.reads(source)[1] == held.batches, "repair must not read a range again"
    assert len(tap.sent(source, "keys")) == 1 and "IN (5, 6)" in tap.sent(source, "keys")[0]


# ------------------------------------------------------------------ guards
def test_jdbc_source_gets_the_key_range_and_refuses_a_source_that_would_be_scanned():
    """Against a real JDBC database: the range predicate is sent to the source,
    the planning pass never asks for the payload, and a source that would not
    receive the predicate is refused before any payload is read."""
    rows = documents(n=250, null_keys=2)
    spark().sql("CREATE NAMESPACE IF NOT EXISTS fed.dbo")
    spark().sql("DROP TABLE IF EXISTS fed.dbo.docs")
    spark().sql(f"CREATE TABLE fed.dbo.docs ({DOC_SCHEMA})")
    spark().createDataFrame(rows, DOC_SCHEMA).writeTo("fed.dbo.docs").append()
    m, tap = migrator()
    rid = run_id("jdbc")
    target = f"{TGT}.jdbc_docs"
    result = m.migrate("fed.dbo.docs", target=target, run_id=rid, **DOCS)
    assert result.status == "PUBLISHED" and count(target) == len(rows), result.summary()
    assert result.digest_dbx == python_digest(r[3] for r in rows)
    assert json.loads(events(rid, target, "PREFLIGHT")[0]["detail"])["pushdown"] == "pushed"

    def physical(sql):
        return spark().sql(sql)._jdf.queryExecution().executedPlan().toString()

    read = next(q for q in tap.sent("fed.dbo.docs", "range") if ">=" in q)
    scan = physical(read)
    scan = scan[scan.index("Scan JDBC"):]
    assert "PushedFilters: [id IS NOT NULL, id >= " in scan and "id < " in scan, scan
    narrow = physical(tap.sent("fed.dbo.docs", "plan")[0])
    assert "payload" not in narrow and "sha256_src" not in narrow, narrow

    assert pushdown_verdict("PushedFilters: [id IS NOT NULL, id >= 1]", "id") == "pushed"
    assert pushdown_verdict("PushedFilters: [], ReadSchema: struct<id:bigint>", "id") == "not pushed"
    assert pushdown_verdict("PushedFilters: [paid IS NOT NULL]", "id") == "not pushed"
    assert pushdown_verdict("something this version has never seen", "id") == "unknown"
    assert pushdown_verdict('External engine query: SELECT "id" FROM "dbo"."docs" WHERE ("id" >= 1)', "id") == "pushed"
    assert pushdown_verdict('External engine query: SELECT "id" FROM "dbo"."docs"   \n\n(2) Filter\nCondition : (id#1L >= 1)', "id") == "not pushed"
    blind, tap2 = migrator()
    try:
        blind.migrate("nopush.dbo.docs", target=f"{TGT}.nopush_docs", run_id=run_id("nopush"), **DOCS)
        raise AssertionError("a source that would be scanned in full for every range was accepted")
    except ConfigError as exc:
        assert "not sent to the source" in str(exc), exc
    assert tap2.payload_statements("nopush.dbo.docs") == 0, "payloads were read before the refusal"


def test_publish_rights_are_checked_before_anything_is_read():
    rows = documents(n=120)
    source = make_source("rights_docs", rows)
    m, tap = migrator()
    m.refuse_rename = True
    try:
        m.migrate(source, run_id=run_id("rights"), **DOCS)
        raise AssertionError("a run that could never publish was allowed to start copying")
    except ConfigError as exc:
        assert "rename" in str(exc) and "Nothing was read" in str(exc), exc
    assert tap.reads(source) == (0, 0), "not even the narrow pass may run when the result could never be published"
    assert not [t.name for t in spark().catalog.listTables("tgt") if t.name.startswith("fm_probe")]


def test_oversized_documents_stop_the_run_before_any_payload_is_read():
    rows = documents(n=200)
    source = make_source("big_docs", rows)
    m, tap = migrator()
    m.max_doc_bytes = 5_000  # the fixture has a few documents of about 15 KB
    rid = run_id("big")
    try:
        m.migrate(source, run_id=rid, **DOCS)
        raise AssertionError("documents above the limit were accepted")
    except ConfigError as exc:
        assert "max_doc_mb" in str(exc) and "No payload was read" in str(exc), exc
    assert tap.reads(source) == (1, 0)
    m.max_doc_bytes = 10**9  # the operator raises the limit: the keys are still here
    assert m.migrate(source, run_id=rid, **DOCS).status == "PUBLISHED"
    assert tap.reads(source)[0] == 1, "raising the limit must not scan the source again"


def test_empty_source_is_not_published_by_accident():
    source = make_source("empty_docs", [], DOC_SCHEMA)
    m, tap = migrator()
    rid = run_id("empty")
    result = m.migrate(source, run_id=rid, **DOCS)
    assert result.status == "EMPTY" and not result.ok, result.summary()
    assert not spark().catalog.tableExists(f"{TGT}.empty_docs")
    assert m.migrate(source, run_id=rid, **DOCS).status == "EMPTY" and tap.reads(source) == (1, 0)
    willing, tap2 = migrator(allow_empty=True)
    assert willing.migrate(source, run_id=rid, **DOCS).status == "PUBLISHED" and count(f"{TGT}.empty_docs") == 0
    assert tap2.reads(source) == (0, 0)


def test_a_source_that_stays_down_stops_the_run_instead_of_being_asked_range_by_range():
    rows = documents(n=300)
    source = make_source("down_docs", rows)
    m, tap = migrator(batch_gb=15_000 / 1024**3, max_attempts=5)
    m.BREAKER, m.MAX_TRIPS = 3, 2
    m.down = True
    rid = run_id("down")
    result = m.migrate(source, run_id=rid, **DOCS)
    target = f"{TGT}.down_docs"
    assert result.status == "INCOMPLETE" and "stopped reading" in result.note, result.summary()
    assert result.batches >= 15 and len(events(rid, target, "ABORT")) == 1
    failed = len(events(rid, target, "FAILED"))
    assert failed <= 12, f"{failed} failed reads for {result.batches} ranges: the breaker did not stop the run"
    m.down = False
    assert m.migrate(source, run_id=rid, **DOCS).status == "PUBLISHED" and count(target) == len(rows)


def test_a_read_that_hangs_is_cancelled():
    from pyspark.sql import functions as F

    m, tap = migrator()
    slow = F.udf(lambda x: (time.sleep(120), x)[1], "long")
    started = time.time()
    try:
        m._guarded(lambda: spark().range(2).select(slow("id")).collect(), 3, "slow read (test)")
        raise AssertionError("a read that hangs was left running")
    except TimeoutError as exc:
        assert "cancelled" in str(exc)
    assert time.time() - started < 60
    assert spark().range(5).count() == 5, "the session must stay usable after a cancelled read"


def test_stream_controller_climbs_settles_and_backs_off():
    now = [0.0]
    flow = Aimd(start=2, ceiling=8, clock=lambda: now[0])

    def window(link=4):  # throughput rises with streams up to a link limit of 4
        effective = min(flow.limit, link)
        for _ in range(2 * flow.limit):
            now[0] += 1.0 / effective
            flow.success(1.0)

    seen = [flow.limit]
    for _ in range(8):
        window()
        seen.append(flow.limit)
    assert seen[:4] == [2, 3, 4, 5], seen  # one more stream while it pays
    assert seen[-1] == 4, f"should settle on the last level that paid off, not one above it: {seen}"

    burst = Aimd(start=8, ceiling=8, clock=lambda: now[0])
    for _ in range(3):  # three streams lose their connection in the same incident
        burst.failure()
    assert burst.limit == 4, f"one incident must cost one cut, not one per stream: {burst.limit}"
    now[0] += 60
    burst.failure()
    assert burst.limit == 2

    breaker = Aimd(start=4, ceiling=4, breaker=3, cooloff=0.01, max_trips=2)
    for _ in range(3):
        breaker.failure()
    assert breaker.trips == 1 and breaker.limit == 1 and not breaker.aborted
    time.sleep(0.05)
    with breaker.slot() as open_streams:  # after the pause a single read probes the source
        assert open_streams == 1
    breaker.success(1.0)
    assert breaker.trips == 0
    for _ in range(3 + 2):  # trips again, then every failed probe counts
        breaker.failure()
    assert breaker.aborted
    try:
        with breaker.slot():
            raise AssertionError("a stream was opened after the breaker gave up")
    except SourceUnavailable:
        pass


def test_operator_can_lower_the_stream_ceiling_from_the_control_table():
    rows = documents(n=200)
    source = make_source("control_docs", rows)
    m, tap = migrator(max_streams=2)
    m._ensure_log()
    rid = run_id("control")
    spark().sql(f"INSERT INTO {CTL}.fm_control VALUES ('{rid}', 1, false, 'business hours', current_timestamp())")
    result = m.migrate(source, run_id=rid, **DOCS)
    assert result.status == "PUBLISHED" and m.last_flow.ceiling == 1, result.summary()
    assert {e["streams"] for e in events(rid, f"{TGT}.control_docs", "VERIFIED")} == {1}


def test_only_one_session_holds_a_run():
    rows = documents(n=80)
    source = make_source("lease_docs", rows)
    first, _ = migrator()
    second, tap = migrator()
    first.LEASE_SECONDS = second.LEASE_SECONDS = 60.0
    rid = run_id("lease")
    job = first._job(rid, source, "id", "payload", "sha256_src", "bytes_src", None, None)
    first._ensure_log()
    first._event(job, "HEARTBEAT")  # a session that is alive, or died less than a minute ago
    try:
        second.migrate(source, run_id=rid, **DOCS)
        raise AssertionError("two sessions were allowed to work on the same run")
    except ConfigError as exc:
        assert "another session" in str(exc) and "takeover" in str(exc), exc
    assert tap.reads(source) == (0, 0)
    assert second.migrate(source, run_id=rid, takeover=True, **DOCS).status == "PUBLISHED"
    other = run_id("lease-clean")  # a session that ends normally hands the run back at once
    assert second.migrate(source, run_id=other, target=f"{TGT}.lease_clean", **DOCS).status == "PUBLISHED"
    third, _ = migrator()
    third.LEASE_SECONDS = 60.0
    assert "already published" in third.migrate(source, run_id=other, target=f"{TGT}.lease_clean", **DOCS).note


# ----------------------------------------------------------- publish, cutover
def test_existing_target_is_only_replaced_on_request():
    rows = documents(n=120)
    source = make_source("swap_docs", rows)
    m, tap = migrator()
    assert m.migrate(source, run_id=run_id("swap1"), **DOCS).status == "PUBLISHED"
    try:
        m.migrate(source, run_id=run_id("swap2"), **DOCS)
        raise AssertionError("an existing table was about to be replaced without replace=True")
    except ConfigError:
        pass
    assert tap.reads(source)[0] == 1, "the refusal must come before the source is read"
    make_source("swap_docs", rows[:100])
    swapped = m.migrate(source, run_id=run_id("swap3"), replace=True, **DOCS)
    assert swapped.status == "PUBLISHED" and count(f"{TGT}.swap_docs") == 100, swapped.summary()
    kept = [t.name for t in spark().catalog.listTables("tgt") if t.name.startswith("swap_docs_replaced_")]
    assert len(kept) == 1 and count(f"{TGT}.{kept[0]}") == len(rows), kept


def test_tail_load_appends_new_documents_and_compare_shows_what_changed():
    rows = documents(n=200, outliers=0)
    source = make_source("tail_docs", rows)
    m, tap = migrator()
    assert m.migrate(source, run_id=run_id("tail-initial"), **DOCS).status == "PUBLISHED"
    target = f"{TGT}.tail_docs"
    late = [(r[0] + 10_000,) + r[1:] for r in documents(n=30, seed=5, outliers=0)]
    spark().createDataFrame(late, DOC_SCHEMA).write.format("parquet").mode("append").saveAsTable(source)

    rid = run_id("tail-1")
    before = tap.reads(source)[1]
    tail = m.migrate(source, run_id=rid, append=True, **DOCS)
    assert tail.status == "PUBLISHED" and tail.rows == 30, tail.summary()
    assert count(target) == 230 and count(target, "id > 10000") == 30
    assert spark().sql(f"SELECT COUNT(*) - COUNT(DISTINCT id) FROM {target}").collect()[0][0] == 0, "duplicates"
    assert all("`id` > 200" in q for q in tap.sent(source, "range")[before:]), "the tail load read more than the tail"
    assert sum(e["exp_rows"] for e in events(rid, target, "PLAN")) == 30
    again = m.migrate(source, run_id=rid, append=True, **DOCS)
    assert "already appended" in again.note and count(target) == 230
    assert not [t.name for t in spark().catalog.listTables("tgt") if t.name.startswith("fm_stg_tail_docs")]

    same = m.compare(source, "id", source_bytes="bytes_src")
    assert (same["source_rows"], same["target_rows"]) == (230, 230), same
    assert not any(same[kind] for kind in ("missing_in_target", "gone_from_source", "count_differs", "size_changed")), same
    now = [r for r in rows + late if r[0] != 10]  # one document deleted on the source ...
    i = next(n for n, r in enumerate(now) if r[0] == 20)  # ... one replaced by a longer one ...
    longer = now[i][2] + b"\x00"
    now[i] = (20, now[i][1], longer, hashlib.sha256(longer).digest(), len(longer))
    now.append((99_999,) + rows[0][1:])  # ... and one new
    make_source("tail_docs", now)
    payload_reads = tap.payload_statements(source)
    changed = m.compare(source, "id", source_bytes="bytes_src")
    assert (changed["gone_from_source"], changed["size_changed"], changed["missing_in_target"]) == (1, 1, 1), changed
    assert changed["samples"] == {"gone_from_source": ["10"], "size_changed": ["20"], "missing_in_target": ["99999"]}
    assert tap.payload_statements(source) == payload_reads and count(target) == 230, "compare must only look"


def test_after_publish_statements_run_and_a_failing_one_does_not_unpublish():
    rows = documents(n=80)
    source = make_source("finish_docs", rows)
    m, tap = migrator(lineage=True, after_publish=[
        "ALTER TABLE {table} SET TBLPROPERTIES ('quality' = 'verified')",
        "ALTER TABLE {table} OWNER TO `data-owners`",  # a Databricks statement local Spark does not know
    ])
    rid = run_id("finish")
    result = m.migrate(source, run_id=rid, **DOCS)
    target = f"{TGT}.finish_docs"
    assert result.status == "PUBLISHED" and len(result.warnings) == 1 and "OWNER TO" in result.warnings[0], result.summary()
    props = {r["key"]: r["value"] for r in spark().sql(f"SHOW TBLPROPERTIES {target}").collect()}
    assert props.get("quality") == "verified" and props.get("fm.run_id") == rid
    assert json.loads(events(rid, target, "FINISH")[0]["detail"])["statements"] == 2
    ranges = spark().sql(f"SELECT COUNT(DISTINCT _fm_range), COUNT(_fm_loaded_at) FROM {target}").collect()[0]
    assert ranges[0] == result.batches and ranges[1] == len(rows), "lineage columns must say which range loaded each row"


def test_files_follow_file_mb_and_cleanup_removes_an_abandoned_run():
    rows = documents(n=200)
    source = make_source("files_docs", rows)
    m, tap = migrator()
    m.file_bytes = 15_000  # ranges hold about 60 KB
    rid = run_id("files")
    held = m.migrate(source, run_id=rid, publish=False, **DOCS)
    assert held.status == "VERIFIED", held.summary()
    files = spark().sql(f"SELECT COUNT(DISTINCT f) FROM (SELECT input_file_name() AS f FROM {held.staging})").collect()[0][0]
    assert files >= 2 * held.batches, f"{files} files for {held.batches} ranges: file_mb was not applied"
    job = m._job(rid, source, "id", "payload", "sha256_src", "bytes_src", None, None)
    dropped = m.cleanup(source, run_id=rid)
    assert held.staging in dropped and job.manifest in dropped, dropped
    assert not spark().catalog.tableExists(held.staging) and not spark().catalog.tableExists(job.manifest)


def test_table_filter_of_the_job_matches_exactly():
    import importlib.util

    path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "jobs", "run_migration.py")
    spec = importlib.util.spec_from_file_location("run_migration", path)
    job = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(job)
    tables = [{"source": s} for s in ("cat.dbo.docs", "cat.dbo.v_docs", "cat.dbo.old_docs")]
    assert [t["source"] for t in job.selected(tables, "docs")] == ["cat.dbo.docs"]
    assert [t["source"] for t in job.selected(tables, "CAT.dbo.V_DOCS")] == ["cat.dbo.v_docs"]
    assert job.selected(tables, None) == tables and job.selected(tables, "ocs") == []
    with open(os.path.join(os.path.dirname(path), "..", "conf", "tables.json"), encoding="utf-8") as handle:
        config = json.load(handle)
    assert config["tables"] and "target_schema" not in config["migrator"], "schemas come from the bundle target"


# ---------------------------------------------------------------------- runner
def main(argv):
    wanted = [a.lower() for a in argv]
    tests = [(n, f) for n, f in sorted(globals().items()) if n.startswith("test_") and callable(f)
             and (not wanted or any(w in n for w in wanted))]
    failures, started = 0, time.time()
    for name, test in tests:
        t0 = time.time()
        try:
            test()
            print(f"PASS  {name}  ({time.time() - t0:.0f}s)", flush=True)
        except Exception:
            failures += 1
            print(f"FAIL  {name}  ({time.time() - t0:.0f}s)\n{traceback.format_exc()}", flush=True)
    print(f"\n{len(tests) - failures}/{len(tests)} passed in {time.time() - started:.0f}s")
    if _spark is not None:
        _spark.stop()
        shutil.rmtree(_dir, ignore_errors=True)
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
