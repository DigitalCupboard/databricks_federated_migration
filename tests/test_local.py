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
                  .config("spark.driver.extraJavaOptions", f"-Dderby.stream.error.file={_dir}/derby.log "
                          # Arrow (the document validation) on Spark 3.5 with Java 11 or later needs this
                          "-Dio.netty.tryReflectionSetAccessible=true")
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
    assert verify_proof(proof, result.merkle_root) and proof["table_root"] == expected and proof["key"] == "137"
    assert bytes.fromhex(proof["content"]) == doc[3] and len(proof["range_path"]) <= 7 and len(proof["table_path"]) <= 4
    assert not [q for q in tap.statements[before:] if f"FROM {qn(source)}" in q or "payload" in q], "a proof reads keys and hashes only"
    root = result.merkle_root
    assert verify_proof(proof, bytes.fromhex(root)) and verify_proof(proof, root.upper() + " "), "the root as bytes, or as text"
    assert not verify_proof({**proof, "content": hashlib.sha256(b"another document").hexdigest()}, root)
    assert not verify_proof({**proof, "key": "138"}, root)
    assert not verify_proof({**proof, "range_rows": proof["range_rows"] + 1}, root)

    # A proof carries its own root. One built by someone who never saw the table holds
    # together, and must still fail against the root this run recorded.
    fake_hash = hashlib.sha256(b"a document that was never in the table").digest()
    fake_leaf = merkle.leaf_hash("999999", fake_hash)
    fake_range = merkle.sealed(1, merkle.top([fake_leaf]))
    forged = {"key": "999999", "content": fake_hash.hex(), "leaf": fake_leaf.hex(), "range_rows": 1, "range_path": [],
              "range_root": fake_range.hex(), "ranges": 1, "table_path": [], "table_root": merkle.table_root([fake_range]).hex()}
    assert merkle.proof_root(forged) == forged["table_root"], "the forged proof must hold together for this test to mean anything"
    assert not verify_proof(forged, root), "a self-made proof was accepted"
    assert not verify_proof({**proof, "table_root": forged["table_root"]}, root)
    for missing in (None, "", b""):
        try:
            verify_proof(proof, missing)
            raise AssertionError("a proof was checked without a root to check it against")
        except TypeError:
            pass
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
    scan = scan[max(scan.find("Scan JDBC"), scan.find("JDBCScan")):]  # the node's name on Spark 4, and on Spark 3.5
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


# ------------------------------------------------------------- added in 0.5
def test_small_documents_still_get_a_merkle_root():
    """Ranges are cut by bytes. A table of small documents would put more rows
    into a range than one tree takes, and the table would silently get no root."""
    from federated_migrator.plan import row_weight

    assert row_weight(4 * 1024**3, 1 << 20) == 4096 and row_weight(60_000, 1 << 20) == 1024 and row_weight(10**9, None) == 1024
    rows = documents(n=400, outliers=0)
    source = make_source("small_docs", rows)
    limit = merkle.MAX_LEAVES
    try:
        merkle.MAX_LEAVES = 50  # a tree of 50 leaves stands in for one of 1,048,576
        m, tap = migrator(batch_gb=1.0)  # by bytes alone, all 400 documents are one range
        rid = run_id("small")
        result = m.migrate(source, run_id=rid, **DOCS)
        target = f"{TGT}.small_docs"
        plan = events(rid, target, "PLAN")
        assert result.status == "PUBLISHED" and len(plan) >= 8, result.summary()
        assert max(e["exp_rows"] for e in plan) <= 50, "a range outgrew its tree"
        assert sum(e["exp_rows"] for e in plan) == 400 and result.merkle_root, "every range must have a tree"
        assert verify_proof(m.prove(target, rid, 123), result.merkle_root)
        assert not [w for w in result.warnings if "Merkle" in w], result.warnings

        # A range that is too large after all (planned by another version, or re-planned
        # under drift='follow') is still verified and published, and the run says what is missing.
        merkle.MAX_LEAVES = limit
        loud, _ = migrator(batch_gb=1.0)
        rid = run_id("small-late")
        assert loud.migrate(source, run_id=rid, target=f"{TGT}.small_late", dry_run=True, **DOCS).status == "PLANNED"
        assert len(events(rid, f"{TGT}.small_late", "PLAN")) == 1
        merkle.MAX_LEAVES = 50
        late = loud.migrate(source, run_id=rid, target=f"{TGT}.small_late", **DOCS)
        assert late.status == "PUBLISHED" and late.merkle_root == "", late.summary()
        assert any("no Merkle root was recorded" in w and "range(s) 0" in w for w in late.warnings), late.warnings
    finally:
        merkle.MAX_LEAVES = limit

    wide, _ = migrator(batch_rows=5_000_000)  # without a length column the row count itself is capped
    source = make_source("small_rows", [(i, f"n{i}") for i in range(300)], "id BIGINT, name STRING")
    try:
        merkle.MAX_LEAVES = 100
        rid = run_id("small-rows")
        assert wide.migrate(source, key="id", run_id=rid).status == "PUBLISHED"
        assert [e["exp_rows"] for e in events(rid, f"{TGT}.small_rows", "PLAN")] == [100, 100, 100]
    finally:
        merkle.MAX_LEAVES = limit


def test_large_documents_get_their_own_writer_and_reader_settings():
    rows = documents(n=120, outliers=0)
    source = make_source("sized_docs", rows)
    m, tap = migrator()
    largest = max(r[4] for r in rows)
    m.READ_BATCH_BYTES = 4 * largest  # as if the largest document were a quarter of what a batch may hold
    names = ["spark.sql.parquet.columnarReaderBatchSize", *m.WRITE_CHECKS]
    before = [spark().conf.get(name, None) for name in names]
    seen, verify = [], m._verify

    def watching(job, batch):
        seen.append([spark().conf.get(name, None) for name in names])
        return verify(job, batch)

    m._verify = watching
    result = m.migrate(source, run_id=run_id("big"), **DOCS)
    assert result.status == "PUBLISHED" and not result.warnings, result.summary()
    assert seen and all(values == ["4", "1", "1"] for values in seen), seen[:2]
    assert [spark().conf.get(name, None) for name in names] == before, "the session settings were not put back"

    job = m._job(run_id("big-unit"), source, "id", "payload", "sha256_src", "bytes_src", None, None)
    from federated_migrator import Batch

    assert m._read_batch(job, [Batch(0, "x", 10, 100, "1", "9", None)]) == m.UNSIZED_READ_BATCH, "sizes unknown: stay small"
    assert m._read_batch(job, [Batch(0, "x", 10, 100, "1", "9", 1)]) is None, "small documents: the reader is left alone"
    plain = m._job(run_id("big-plain"), source, "id", None, None, None, None, None)
    assert m._document_settings(plain, []) == {}, "a table without a payload needs none of this"


def test_the_range_with_the_largest_document_is_copied_first_and_alone():
    rows = documents(n=300, outliers=0)
    huge = zipped_xml(250, 60_000, random.Random(1))  # about 39 KB, far above the fixture's other documents
    i = next(n for n, r in enumerate(rows) if r[0] == 250)
    rows[i] = (250, rows[i][1], huge, hashlib.sha256(huge).digest(), len(huge))
    source = make_source("canary_docs", rows)
    m, tap = migrator()
    m.CANARY_BYTES = 30_000
    rid = run_id("canary")
    target = f"{TGT}.canary_docs"
    assert m.migrate(source, run_id=rid, dry_run=True, **DOCS).status == "PLANNED"
    plan = events(rid, target, "PLAN")
    canary = max(plan, key=lambda e: e["exp_max"])
    assert canary["exp_max"] == len(huge) and canary["seq"] > 0 and len(plan) > 3, [(e["seq"], e["exp_max"]) for e in plan]

    m.fail_reads = {canary["seq"]: 99}  # as if this compute could not take the largest document
    failed = m.migrate(source, run_id=rid, **DOCS)
    assert failed.status == "INCOMPLETE" and "largest document" in failed.note, failed.summary()
    assert "it failed (retry: RuntimeError: SQLServerException" in failed.note, "the note must carry the recorded error"
    assert tap.payload_statements(source) == 0, "other ranges were read although the largest document cannot be taken"
    assert {e["seq"] for e in events(rid, target, "FAILED")} == {canary["seq"]}
    assert not events(rid, target, "VERIFIED")

    m.fail_reads = {}
    result = m.migrate(source, run_id=rid, **DOCS)
    assert result.status == "PUBLISHED" and count(target) == len(rows), result.summary()
    done = events(rid, target, "VERIFIED")
    assert done[0]["seq"] == canary["seq"], "the range with the largest document must be verified before any other"
    assert canary["predicate"] in tap.sent(source, "range")[0], "and read before any other"
    assert tap.reads(source) == (1, len(plan)) and not tap.sent(source, "piece"), "every range read once, as a whole"

    # When the SOURCE is down, the first range fails for that reason. The note must
    # say so and must not send the operator looking for a fault in the document.
    down, _ = migrator(max_attempts=6)
    down.CANARY_BYTES, down.BREAKER, down.MAX_TRIPS = 30_000, 2, 1
    rid = run_id("canary-down")
    down.fail_reads = {canary["seq"]: 99}
    stopped = down.migrate(source, run_id=rid, target=f"{TGT}.canary_down", **DOCS)
    assert stopped.status == "INCOMPLETE" and "kept failing" in stopped.note, stopped.summary()
    assert "largest document" in stopped.note and "it is not done" in stopped.note, stopped.note

    quiet, tap2 = migrator()  # documents below the threshold: the order of the ranges is left alone
    rid = run_id("canary-off")
    assert quiet.migrate(source, run_id=rid, target=f"{TGT}.canary_off", **DOCS).status == "PUBLISHED"
    assert tap2.reads(source) == (1, len(events(rid, f"{TGT}.canary_off", "PLAN")))


def test_compare_finds_a_document_replaced_in_place_by_its_change_marker():
    rows = documents(n=150, outliers=0)
    source = make_source("marker_docs", rows)
    m, tap = migrator()
    assert m.migrate(source, run_id=run_id("marker"), **DOCS).status == "PUBLISHED"
    i = next(n for n, r in enumerate(rows) if r[0] == 42)
    changed = list(rows)
    changed[i] = (42, rows[i][1] + dt.timedelta(days=1)) + rows[i][2:]  # touched on the source; same length
    make_source("marker_docs", changed)

    blind = m.compare(source, "id", source_bytes="bytes_src")
    assert not any(blind[kind] for kind in ("missing_in_target", "gone_from_source", "count_differs", "size_changed")), blind
    assert "changed_in_place" not in blind, "without a marker the report must not claim to have looked"
    payload_reads = tap.payload_statements(source)
    seen = m.compare(source, "id", source_bytes="bytes_src", change_marker="doc_date")
    assert seen["changed_in_place"] == 1 and seen["samples"] == {"changed_in_place": ["42"]}, seen
    assert seen["size_changed"] == 0 and tap.payload_statements(source) == payload_reads
    try:
        m.compare(source, "id", change_marker="modified_at")
        raise AssertionError("a marker the copy does not carry was accepted")
    except ConfigError as exc:
        assert "modified_at" in str(exc)


def test_spot_check_compares_the_other_columns_without_asking_for_a_payload():
    rows = documents(n=120, outliers=0)
    source = make_source("spot_docs", rows)
    m, tap = migrator()
    assert m.migrate(source, run_id=run_id("spot"), **DOCS).status == "PUBLISHED"
    before = len(tap.statements)
    same = m.spot_check(source, "id", sample=1000, **{k: v for k, v in DOCS.items() if k != "key"})
    assert same["ok"] and same["sampled"] == same["identical"] == 120 and not same["differing"], same
    assert same["columns"] == ["id", "doc_date", "bytes_src"] and same["skipped"] == ["payload", "sha256_src"]
    asked = [q for q in tap.statements[before:] if f"FROM {qn(source)}" in q]
    assert len(asked) == 1 and asked[0].startswith("/* fm:spot */") and "payload" not in asked[0] and "sha256" not in asked[0], asked

    now = [r for r in rows if r[0] != 7]
    i = next(n for n, r in enumerate(now) if r[0] == 9)
    now[i] = (9, now[i][1] + dt.timedelta(days=3)) + now[i][2:]
    make_source("spot_docs", now)
    found = m.spot_check(source, "id", sample=1000, payload="payload", source_hash="sha256_src")
    assert not found["ok"] and found["differing"] == {"doc_date": ["9"]} and found["gone_from_source"] == ["7"], found
    assert found["identical"] == 118 and count(f"{TGT}.spot_docs") == 120, "the spot check must only look"
    few = m.spot_check(source, "id", sample=10, payload="payload", source_hash="sha256_src")
    assert few["sampled"] == 10 and few == m.spot_check(source, "id", sample=10, payload="payload", source_hash="sha256_src")

    # A value that is the same on both sides must never count as a difference: NaN is not equal to itself in Python.
    from federated_migrator import checks

    assert checks._same(float("nan"), float("nan")) and checks._same(bytearray(b"ab"), b"ab") and checks._same(None, None)
    assert not checks._same(1.0, float("nan")) and not checks._same(None, 0) and not checks._same(b"ab", b"ac")
    numbers = make_source("spot_nan", [(i, float("nan") if i % 5 == 0 else i / 7, None if i % 9 == 0 else f"n{i}")
                                       for i in range(50)], "id BIGINT, ratio DOUBLE, name STRING")
    assert m.migrate(numbers, key="id", run_id=run_id("spot-nan")).status == "PUBLISHED"
    clean = m.spot_check(numbers, "id", sample=1000)
    assert clean["ok"] and clean["identical"] == 50 and not clean["differing"], clean


def test_signoff_says_ready_only_when_nothing_differs_and_reports_are_kept_as_files():
    folder = tempfile.mkdtemp(prefix="fm_reports_")
    try:
        rows = documents(n=100, outliers=0)
        source = make_source("sign_docs", rows)
        m, tap = migrator(report_dir=folder)
        rid = run_id("sign")
        result = m.migrate(source, run_id=rid, **DOCS)
        assert result.status == "PUBLISHED" and not result.warnings, result.summary()
        kept = [name for name in os.listdir(folder) if name.endswith("__sign_docs.json")]
        assert len(kept) == 1 and rid.replace("-", "_") not in kept[0] and rid in kept[0], kept
        with open(os.path.join(folder, kept[0]), encoding="utf-8") as handle:
            assert json.load(handle)["merkle_root"] == result.merkle_root

        options = dict(source_bytes="bytes_src", payload="payload", source_hash="sha256_src", change_marker="doc_date")
        payload_reads = tap.payload_statements(source)
        ready = m.signoff(source, "id", **options)
        assert ready["ready"] and not ready["reasons"] and "READY" in ready["text"] and "NOT READY" not in ready["text"], ready["text"]
        assert ready["runs"][0]["merkle_root"] == result.merkle_root and ready["compare"]["source_rows"] == 100
        assert ready["spot_check"]["identical"] == 100 and tap.payload_statements(source) == payload_reads

        spark().createDataFrame([(5000,) + rows[0][1:]], DOC_SCHEMA).write.format("parquet").mode("append").saveAsTable(source)
        late = m.signoff(source, "id", **options)
        assert not late["ready"] and "1 missing_in_target" in late["reasons"][0] and "NOT READY" in late["text"], late["text"]
        signoffs = sorted(name for name in os.listdir(folder) if name.startswith("signoff__sign_docs__"))
        assert len(signoffs) == 2, "a later sign-off must not overwrite an earlier one"

        nothing = m.signoff(source, "id", target=f"{TGT}.never_copied_from_here") if spark().catalog.tableExists(
            f"{TGT}.never_copied_from_here") else None
        assert nothing is None
        from federated_migrator import checks

        assert checks.write_report(os.path.join(folder, "a", "b"), "x/y z", {"n": 1}) is None
        assert checks.write_report(os.path.join(folder, "a", "b"), "x/y z", {"n": 2}) is None
        assert sorted(os.listdir(os.path.join(folder, "a", "b"))) == ["x_y_z.1.json", "x_y_z.json"]
        problem = checks.write_report(os.path.join(folder, kept[0], "below-a-file"), "x", {})
        assert problem and "could not be written" in problem, "a report that cannot be written is reported, not raised"
    finally:
        shutil.rmtree(folder, ignore_errors=True)


def test_selftest_proves_the_platform_without_reading_a_payload():
    rows = documents(n=60, outliers=0)
    source = make_source("self_docs", rows)
    m, tap = migrator()
    out = m.selftest(source, "id", doc_mb=1, docs=6, run_id="selftest-local")
    status = {c["name"]: c["status"] for c in out["checks"]}
    assert out["ok"] and "FAIL" not in status.values(), out["text"]
    assert len(status) == 15 and status["idempotent writes"] == "SKIP", out["text"]
    assert status["document validation"] == "PASS" and "lxml" in {c["name"]: c for c in out["checks"]}["document validation"]["detail"]  # Parquet here; Delta on Databricks
    for name in ("tables and appends", "write options", "delete by key", "rename into the target schema", "table properties",
                 "merkle tree", "overlapping writes", "cancel a hung read", "large documents", "source schema",
                 "source read with hint", "single-key probe"):
        assert status[name] == "PASS", (name, out["text"])
    assert status["predicate pushdown"] in ("PASS", "WARN"), out["text"]
    asked = [q for q in tap.statements if f"FROM {qn(source)}" in q and not q.startswith("EXPLAIN")]
    assert len(asked) == 2 and not [q for q in asked if "payload" in q or "sha256" in q], asked
    assert not [t.name for schema in ("tgt", "ctl") for t in spark().catalog.listTables(schema) if "fm_selftest" in t.name]
    logged = spark().sql(f"SELECT * FROM {CTL}.fm_log WHERE run_id = 'selftest-local' AND event = 'SELFTEST'").collect()
    assert len(logged) == 1 and json.loads(logged[0]["detail"])["ok"] is True and logged[0]["bad"] == 0

    files = next(c for c in out["checks"] if c["name"] == "write options")
    assert "gave 10 files" in files["detail"], files  # one partition: the limit alone decides
    import contextlib

    unlimited, _ = migrator()  # a platform that ignores the file limit, in both of its forms
    real_append = unlimited._append
    unlimited._settings = lambda settings: contextlib.nullcontext(set())
    unlimited._append = lambda df, table, **kw: real_append(df, table, **{k: v for k, v in kw.items() if k != "rows_per_file"})
    ignored = {c["name"]: c for c in unlimited.selftest(doc_mb=0)["checks"]}["write options"]
    assert ignored["status"] == "WARN" and "1 file(s)" in ignored["detail"], ignored

    broken, _ = migrator()
    broken.refuse_rename = True  # as when the grant for publishing is missing
    bad = broken.selftest(platform=True, doc_mb=0)
    failed = [c for c in bad["checks"] if c["status"] == "FAIL"]
    assert not bad["ok"] and [c["name"] for c in failed] == ["rename into the target schema"], bad["text"]
    assert "PERMISSION_DENIED" in failed[0]["detail"] and "1 failed" in bad["text"]
    assert {c["name"]: c["status"] for c in bad["checks"]}["large documents"] == "SKIP"
    assert not [t.name for schema in ("tgt", "ctl") for t in spark().catalog.listTables(schema) if "fm_selftest" in t.name]


def test_after_publish_can_be_set_for_one_table():
    source = make_source("own_docs", documents(n=60, outliers=0))
    m, tap = migrator(after_publish=["ALTER TABLE {table} SET TBLPROPERTIES ('from' = 'migrator')"])
    rid = run_id("own")
    results = m.migrate_all([
        dict(source=source, target="own_a", **DOCS),
        dict(source=source, target="own_b", after_publish=["ALTER TABLE {table} SET TBLPROPERTIES ('from' = 'table')"], **DOCS),
        dict(source=source, target="own_c", after_publish=[], **DOCS),
    ], run_id=rid)
    assert [r.status for r in results] == ["PUBLISHED"] * 3, [r.summary() for r in results]
    marks = [{r["key"]: r["value"] for r in spark().sql(f"SHOW TBLPROPERTIES {TGT}.{t}").collect()}.get("from")
             for t in ("own_a", "own_b", "own_c")]
    assert marks == ["migrator", "table", None], marks
    assert not events(rid, f"{TGT}.own_c", "FINISH"), "an empty list means: nothing to run for this table"


def test_job_modes_and_the_shipped_config():
    import importlib.util

    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    spec = importlib.util.spec_from_file_location("run_migration_modes", os.path.join(root, "jobs", "run_migration.py"))
    job = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(job)
    assert job.MODES == ("migrate", "plan", "selftest", "tail", "validate", "extract", "signoff")
    entry = {"source": "c.s.t", "key": "id", "change_marker": "rv", "after_publish": [], "xsd": "/x.xsd",
             "xml_encoding": "UTF-16LE", "require_valid": True, "xml_into": "c.s.t_text"}
    assert job.for_migrate(entry) == {"source": "c.s.t", "key": "id", "after_publish": []}
    with open(os.path.join(root, "conf", "tables.json"), encoding="utf-8") as handle:
        config = json.load(handle)
    assert "after_publish" not in config["migrator"], "statements that name columns belong to their table"
    import inspect

    allowed = set(inspect.signature(FederatedTableMigrator.migrate).parameters) - {"self"}
    for table in config["tables"]:
        assert set(job.for_migrate(table)) <= allowed, f"conf/tables.json has a key migrate() does not take: {table}"
    settings = set(inspect.signature(FederatedTableMigrator.__init__).parameters) - {"self"}
    assert set(config["migrator"]) <= settings, set(config["migrator"]) - settings

    source = make_source("mode_docs", documents(n=40, outliers=0))
    path = os.path.join(_dir, "modes.json")
    with open(path, "w", encoding="utf-8") as handle:
        json.dump({"migrator": {"table_format": "parquet", "read_hints": False, "staging_schema": TGT, "batch_gb": 0.0001},
                   "tables": [dict(source=source, change_marker="doc_date", **DOCS)]}, handle)
    base = ["--config", path, "--target-schema", TGT, "--control-schema", CTL]
    real = job.FederatedTableMigrator
    job.FederatedTableMigrator = lambda **settings: LocalMigrator(spark=spark(), **settings)
    try:
        assert job.main(base + ["--run-id", "modes-1", "--mode", "plan"]) == 0
        assert not spark().catalog.tableExists(f"{TGT}.mode_docs"), "plan must not copy"
        assert job.main(base + ["--run-id", "modes-1"]) == 0 and count(f"{TGT}.mode_docs") == 40
        assert job.main(base + ["--run-id", "modes-1", "--mode", "signoff"]) == 0
        # validate: the documents of that run, on the copy. Complete is success, whatever it finds.
        assert job.main(base + ["--run-id", "modes-1", "--mode", "validate"]) == 0
        checked = spark().sql(f"SELECT status, COUNT(*) AS n FROM {CTL}.fm_xml WHERE run_id = 'modes-1' GROUP BY status").collect()
        assert {r["status"]: r["n"] for r in checked} == {"WELL_FORMED": 40}, checked
        assert job.main(base + ["--run-id", "no-such-run", "--mode", "validate"]) == 1
        # extract: the same documents as readable text, in <target>_xml
        assert job.main(base + ["--run-id", "modes-1", "--mode", "extract"]) == 0
        texts = spark().sql(f"SELECT status, COUNT(*) AS n, MIN(xml) AS first FROM {TGT}.mode_docs_xml GROUP BY status").collect()
        assert [(r["status"], r["n"]) for r in texts] == [("OK", 40)] and texts[0]["first"].startswith("<"), texts
        assert job.main(base + ["--run-id", "no-such-run", "--mode", "extract"]) == 1
        spark().createDataFrame([(900,) + documents(n=1)[0][1:]], DOC_SCHEMA).write.format("parquet").mode("append").saveAsTable(source)
        assert job.main(base + ["--run-id", "modes-1", "--mode", "signoff"]) == 1, "a new document on the source: not ready"
        assert job.main(base + ["--run-id", "modes-tail-1", "--mode", "tail"]) == 0 and count(f"{TGT}.mode_docs") == 41
        assert job.main(base + ["--run-id", "modes-1", "--mode", "signoff"]) == 0
        # A second tail finds nothing new. That is the normal end of a cutover and must not fail the job.
        assert job.main(base + ["--run-id", "modes-tail-2", "--mode", "tail"]) == 0 and count(f"{TGT}.mode_docs") == 41
        nothing = [e for e in spark().sql(f"SELECT * FROM {CTL}.fm_log WHERE run_id = 'modes-tail-2'").collect()]
        assert nothing and not [e for e in nothing if e["event"] == "PUBLISHED"]
        # plan and migrate still fail on a source without rows
        empty = make_source("mode_empty", [], DOC_SCHEMA)
        with open(os.path.join(_dir, "empty.json"), "w", encoding="utf-8") as handle:
            json.dump({"migrator": {"table_format": "parquet", "read_hints": False, "staging_schema": TGT},
                       "tables": [dict(source=empty, **DOCS)]}, handle)
        other = ["--config", os.path.join(_dir, "empty.json"), "--target-schema", TGT, "--control-schema", CTL]
        assert job.main(other + ["--run-id", "modes-empty"]) == 1
        # A sign-off that cannot be made (no such table) is a verdict, not a stack trace.
        assert job.main(other + ["--run-id", "modes-empty", "--mode", "signoff"]) == 1

        # The self-test through the job: it records under a run id of its own.
        assert job.main(base + ["--run-id", "modes-1", "--mode", "selftest", "--selftest-doc-mb", "0"]) == 0
        mine = spark().sql(f"SELECT run_id FROM {CTL}.fm_log WHERE event = 'SELFTEST' AND run_id LIKE '%modes-1'").collect()
        assert [r["run_id"] for r in mine] == ["selftest-modes-1"], mine
    finally:
        job.FederatedTableMigrator = real

    try:
        import yaml
    except ImportError:  # the bundle check needs PyYAML; the rest of this test does not
        return
    with open(os.path.join(root, "resources", "migration_job.yml"), encoding="utf-8") as handle:
        jobs = yaml.safe_load(handle)["resources"]["jobs"]
    load, checks_job = jobs["sqlserver_to_bronze"], jobs["migration_checks"]
    assert checks_job["tasks"][0]["max_retries"] == 0, "a failed check must not be repeated: a sign-off is a pass over SQL Server"
    assert load["tasks"][0]["max_retries"] > 0 and load["job_clusters"] == checks_job["job_clusters"], "the self-test must run on the load's cluster"
    assert load["tasks"][0]["spark_python_task"] == checks_job["tasks"][0]["spark_python_task"]
    assert [p["name"] for p in load["parameters"]] == [p["name"] for p in checks_job["parameters"]]
    passed = load["tasks"][0]["spark_python_task"]["parameters"]
    cli = {"--mode", "--config", "--run-id", "--target-schema", "--control-schema", "--report-dir", "--selftest-doc-mb"}
    assert set(passed[0::2]) == cli and all(v.startswith("{{job.parameters.") for v in passed[1::2]), passed
    conf = load["job_clusters"][0]["new_cluster"]["spark_conf"]
    for name in FederatedTableMigrator.WRITE_CHECKS:
        assert conf.get("spark.hadoop." + name) == "1", f"the job cluster must set {name}"


def test_monitoring_queries_run_against_a_real_log():
    """sql/monitoring.sql is what an operator pastes into Databricks SQL during a
    load. Every query must at least run, and the alert must stay quiet for a
    finished load and for a self-test."""
    rows = documents(n=150, outliers=0)
    source = make_source("mon_docs", rows)
    m, tap = migrator()
    m.fail_reads = {1: 1}
    assert m.migrate(source, run_id="mon-1", **DOCS).status == "PUBLISHED"
    assert m.selftest(platform=False, source=source, key="id", run_id="mon-1")["ok"]  # the worst case: it shares the run id
    assert m.validate(f"{TGT}.mon_docs", "mon-1")["ok"]
    assert m.extract(f"{TGT}.mon_docs", "mon-1")["ok"]
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    with open(os.path.join(root, "sql", "monitoring.sql"), encoding="utf-8") as handle:
        text = handle.read().replace("main.migration", CTL).replace("'initial-load-1'", "'mon-1'")
    queries = [q.strip() for q in re.split(r";\s*\n", text) if re.sub(r"--.*", "", q).strip()]
    assert len(queries) == 13
    results = [[r.asDict() for r in spark().sql(q).collect()] for q in queries]
    progress = [r for r in results[0] if r["tbl"] == f"{TGT}.mon_docs"]
    assert len(results[0]) == 1 and progress[0]["verified"] == progress[0]["ranges"] and progress[0]["pct_done"] == 100.0, results[0]
    assert progress[0]["rows_verified"] == 150 and results[3][0]["read_ratio"] >= 1.0, (progress, results[3])
    assert [r["kind"] for r in results[4]] == ["retry"] and results[6] == [], (results[4], results[6])
    assert results[8] == [], f"the alert fired for a published load or for a self-test: {results[8]}"
    assert len(results[9]) == 1 and results[9][0]["documents"] == 150 and results[9][0]["findings"] == 0, results[9]
    assert results[9][0]["ranges_validated"] == progress[0]["ranges"] and results[10] == [], (results[9], results[10])
    assert [(r["encoding"], r["documents"]) for r in results[11]] == [("UTF-8", 150)], results[11]
    assert [(r["documents"], r["text_rows"], r["rows_without_text"]) for r in results[12]] == [(150, 150, 0)], results[12]

    # ... and it does fire for a load that was started, is not published, and went silent.
    stale = make_source("mon_stale", rows)
    assert m.migrate(stale, run_id="mon-1", dry_run=True, **DOCS).status == "PLANNED"
    aged = spark().table(f"{CTL}.fm_log")  # the same log, one hour older (no SELECT * EXCEPT on Spark 3.5)
    aged.selectExpr(*["ts - INTERVAL 1 HOUR AS ts" if c == "ts" else f"`{c}`" for c in aged.columns]).createOrReplaceTempView("fm_log_old")
    fired = spark().sql(queries[8].replace(f"{CTL}.fm_log", "fm_log_old")).collect()
    assert [r["tbl"] for r in fired] == [f"{TGT}.mon_stale"], fired


# ---------------------------------------------------------------------- runner


# ------------------------------------------------------------- validation
XSD = """<xs:schema xmlns:xs="http://www.w3.org/2001/XMLSchema">
  <xs:element name="doc"><xs:complexType>
    <xs:sequence><xs:element name="body" type="xs:string"/></xs:sequence>
    <xs:attribute name="id" type="xs:long" use="required"/>
  </xs:complexType></xs:element>
</xs:schema>"""
GOOD_XML = b"<?xml version='1.0'?><doc id='7'><body>text</body></doc>"


def zip_of(*files, method=zipfile.ZIP_DEFLATED):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", method) as archive:
        for i, data in enumerate(files):
            archive.writestr(f"{'abcdef'[i]}.xml", data)
    return buf.getvalue()


def gzip_of(data):
    import gzip

    return gzip.compress(data)


def damaged(xml=GOOD_XML):
    """A stored (not deflated) archive with one letter of its document changed:
    the XML still parses, the archive no longer matches its own checksum."""
    data = bytearray(zip_of(xml, method=zipfile.ZIP_STORED))
    at = data.index(b"text")
    data[at] = ord("T")
    return bytes(data)


def doc_row(doc_id, payload):
    return (doc_id, dt.date(2024, 1, 1), payload, hashlib.sha256(payload).digest(), len(payload))


def xsd_file(text=XSD):
    path = os.path.join(_dir or tempfile.gettempdir(), f"fm_doc_{time.time_ns()}.xsd")  # _dir exists once Spark does
    with open(path, "w", encoding="utf-8") as handle:
        handle.write(text)
    return path


def test_a_document_is_checked_in_layers_and_every_failure_has_its_own_name():
    """xmlcheck.check on bytes alone: container, unpacking, XML, XSD. No Spark."""
    from federated_migrator import xmlcheck

    schemas = xmlcheck.load_schemas({"*": xsd_file()})

    def status(data, **options):
        options.setdefault("schemas", schemas)
        return xmlcheck.check(data, **options)

    # the same valid document, however it is packed and encoded
    packed = zip_of(GOOD_XML)
    found = status(packed, expect=hashlib.sha256(packed).digest())
    assert found["status"] == "VALID" and found["format"] == "zip" and found["entries"] == 1, found
    assert found["unpacked_bytes"] == len(GOOD_XML) and found["packed_bytes"] == len(packed) and found["root"] == "doc"
    assert found["sha256"] == hashlib.sha256(packed).hexdigest() and found["encoding"] == "UTF-8" and found["error"] is None
    assert (status(gzip_of(GOOD_XML))["status"], status(gzip_of(GOOD_XML))["format"]) == ("VALID", "gzip")
    assert (status(GOOD_XML)["status"], status(GOOD_XML)["format"]) == ("VALID", "xml")
    polish = "<?xml version='1.0' encoding='{}'?><doc id='7'><body>zażółć gęślą jaźń</body></doc>"
    for encoding in ("UTF-16", "ISO-8859-2", "UTF-8"):
        for pack in (zip_of, gzip_of, bytes):
            found = status(pack(polish.format(encoding).encode(encoding)))
            assert found["status"] == "VALID" and found["encoding"] == encoding, (encoding, pack.__name__, found)
    assert status(b"\xef\xbb\xbf" + GOOD_XML)["status"] == "VALID", "a byte order mark is part of XML"

    # Many encodings in one column, some under a wrong label. A document that parses as it declares
    # itself is never read a second time for its encoding; one that does not is tried again, alone.
    bare = "<doc id='7'><body>zażółć gęślą jaźń</body></doc>"
    real_parse = xmlcheck._parse
    parses = counting(xmlcheck, "_parse")
    try:
        assert status(zip_of(polish.format("UTF-16").encode("UTF-16")), schemas=None)["encoding"] == "UTF-16"
        assert parses["n"] == 1, "a document that parses as declared is parsed once"
        assert status(zip_of(polish.format("UTF-8").encode("windows-1250")), schemas=None, encoding=["UTF-16LE", "windows-1250"])["status"] == "WELL_FORMED"
        assert parses["n"] == 1 + 3, "as declared, then the two fallbacks in order, and no further"
    finally:
        xmlcheck._parse = real_parse  # the module travels to the workers by value: leave it as it was
    for data, read_as in ((bare.encode("utf-16-le"), "UTF-16LE (declared nothing)"),     # no mark, no declaration
                          (bare.encode("utf-16-be"), "UTF-16BE (declared nothing)"),
                          (polish.format("UTF-16").encode("utf-8"), "UTF-8 (declared UTF-16)")):
        found = status(gzip_of(data))  # nothing configured: the document's own bytes say it
        assert found["status"] == "VALID" and found["encoding"] == read_as and found["root"] == "doc", found
    mislabelled = polish.format("UTF-8").encode("windows-1250")
    as_declared = status(zip_of(mislabelled))
    assert as_declared["status"] == "MALFORMED" and "encoding" in as_declared["error"], as_declared
    found = status(zip_of(mislabelled), encoding=["UTF-16LE", "windows-1250", "ISO-8859-2"])
    assert found["status"] == "VALID" and found["encoding"] == "windows-1250 (declared UTF-8)", "the first that parses, in the order given"
    assert status(zip_of(mislabelled), encoding="windows-1250")["status"] == "VALID"
    assert status(zip_of(mislabelled), encoding="windows-1250", schemas=None)["status"] == "WELL_FORMED"
    no_id = polish.format("UTF-8").replace(" id='7'", "").encode("windows-1250")
    assert status(zip_of(no_id), encoding=["windows-1250"])["status"] == "INVALID", "the XSD is applied under the encoding that was found"
    still = status(zip_of(b"<doc id='1'>\n<body>x</bod></doc>"), encoding=["windows-1250", "UTF-16LE"])
    assert still["status"] == "MALFORMED" and still["line"] == 2 and still["encoding"] is None, "no encoding repairs broken XML"
    # a one-byte label never fails; UTF-8 under one is recognised and noted, a true one-byte document is not
    silent = status(polish.format("ISO-8859-2").encode("utf-8"))
    assert silent["status"] == "VALID" and silent["encoding"].startswith("ISO-8859-2 (the bytes are valid UTF-8"), silent
    assert status(polish.format("ISO-8859-2").replace("zażółć gęślą jaźń", "plain").encode("utf-8"))["encoding"] == "ISO-8859-2"
    three = status(zip_of(polish.format("UTF-16").encode("UTF-16"), polish.format("ISO-8859-2").encode("ISO-8859-2"), mislabelled),
                   encoding=["windows-1250"])
    assert three["status"] == "VALID" and three["entries"] == 3, "one archive, three encodings, one of them mislabelled"
    assert xmlcheck.sniff_encoding(b"\xff\xfe\x00\x00<\x00\x00\x00") == ("UTF-32LE", None)
    assert xmlcheck.sniff_encoding(b"<?xml version='1.0' encoding=\"Windows-1250\"?><a/>") == ("UTF-8", "Windows-1250")
    assert xmlcheck.sniff_encoding(b"\x00\x01") == (None, None)

    # which XSD, if any
    assert status(packed, schemas=None)["status"] == "WELL_FORMED"
    assert status(packed, schemas={"doc": schemas["*"]})["status"] == "VALID"  # by the root element's name
    other = status(packed, schemas={"{urn:x}doc": schemas["*"]})
    assert other["status"] == "NO_SCHEMA" and "root element doc" in other["error"], other

    # each layer fails under its own name, and the first failing layer names the document
    invalid = status(zip_of(b"<doc><body>x</body><extra/></doc>"))
    assert invalid["status"] == "INVALID" and "'id'" in invalid["error"] and "extra" in invalid["error"], invalid
    malformed = status(zip_of(b"<doc id='1'>\n<body>x</bod></doc>"))
    assert malformed["status"] == "MALFORMED" and malformed["line"] == 2 and "mismatch" in malformed["error"], malformed
    assert status(zip_of(b""))["status"] == "MALFORMED"
    assert status(packed[:-30])["status"] == "CORRUPT"  # the end of the archive is missing
    checksum = status(damaged())
    assert checksum["status"] == "CORRUPT" and "CRC" in checksum["error"], "parses as XML, fails the archive's checksum"
    assert status(gzip_of(GOOD_XML)[:-12])["status"] == "CORRUPT"
    cut = status(gzip_of(GOOD_XML * 50)[:60])
    assert cut["status"] == "CORRUPT", f"a truncated stream is a broken archive, not XML that ends early: {cut}"
    assert status(b"\x00\x01\x02 not a document")["status"] == "UNKNOWN_FORMAT"
    assert status(None)["status"] == status(b"")["status"] == status(zip_of())["status"] == "EMPTY"
    wrong = status(packed, expect=hashlib.sha256(b"other").digest())
    assert wrong["status"] == "HASH_MISMATCH" and wrong["format"] is None, "the bytes are not the verified ones: look no further"
    two = status(zip_of(GOOD_XML, b"<doc id='2'><body>x</doc>"))
    assert two["status"] == "MALFORMED" and two["entries"] == 2 and two["error"].startswith("b.xml: "), two
    assert status(zip_of(GOOD_XML, GOOD_XML))["status"] == "VALID"
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as archive:  # the document and an attachment that is not XML
        archive.writestr("scan.pdf", b"%PDF-1.7 \x00\x01 not xml")
        archive.writestr("Doc.XML", GOOD_XML)
    mixed = status(buf.getvalue())
    assert mixed["status"] == "VALID" and mixed["entries"] == 2 and mixed["root"] == "doc", mixed
    with zipfile.ZipFile(buf2 := io.BytesIO(), "w") as archive:  # no file is named *.xml: every file has to be a document
        archive.writestr("payload", GOOD_XML)
        archive.writestr("other", b"not xml")
    assert status(buf2.getvalue())["status"] == "MALFORMED"
    bomb = zip_of(b"<doc id='1'><body>" + b" " * 5_000_000 + b"</body></doc>")
    assert len(bomb) < 20_000 and status(bomb, max_unpacked=1_000_000)["status"] == "TOO_LARGE"
    assert status(bomb)["status"] == "VALID"
    locked = bytearray(zip_of(GOOD_XML, method=zipfile.ZIP_STORED))
    locked[locked.rindex(b"PK\x01\x02") + 8] |= 1
    assert status(bytes(locked))["status"] == "ENCRYPTED"
    # an external entity is not fetched, and a document cannot make the check itself fail
    outside = b"<?xml version='1.0'?><!DOCTYPE doc [<!ENTITY e SYSTEM 'file:///etc/hostname'>]><doc id='1'><body>&e;</body></doc>"
    assert status(outside)["status"] in ("VALID", "INVALID")
    assert xmlcheck.check(packed, schemas={"*": object()})["status"] == "ERROR"
    assert set(xmlcheck.MEANING) == set(xmlcheck.STATUSES) and set(xmlcheck.GOOD) < set(xmlcheck.STATUSES)


def test_validation_reads_only_the_copy_resumes_by_range_and_feeds_the_signoff():
    from federated_migrator import validation

    good = documents(n=120, outliers=0)
    extra = {
        1001: zip_of(b"<doc id='1001'><body>x</bod></doc>"),      # MALFORMED
        1002: zip_of(b"<doc><body>no id</body></doc>"),            # INVALID
        1003: GOOD_XML,                                            # not packed at all: VALID
        1004: gzip_of(GOOD_XML),                                   # gzip: VALID
        1005: damaged(),                                           # CORRUPT, and an exact copy of the source
        1006: b"\x00\x01\x02 not a document",                      # UNKNOWN_FORMAT
        # windows-1250 text that says UTF-8: MALFORMED as declared, VALID once the table lists the encoding
        1007: zip_of("<?xml version='1.0' encoding='UTF-8'?><doc id='1007'><body>zażółć</body></doc>".encode("windows-1250")),
    }
    rows = good + [doc_row(doc_id, payload) for doc_id, payload in extra.items()]
    source, target = make_source("xml_docs", rows), f"{TGT}.xml_docs"
    m, tap = migrator(batch_gb=12_000 / 1024**3)
    rid = run_id("xml")
    assert m.migrate(source, run_id=rid, **DOCS).status == "PUBLISHED"
    asked = list(tap.statements)
    planned = len(events(rid, target, "PLAN"))
    assert planned > 4, planned
    xsd = xsd_file()

    def stored(where="1=1"):
        return {r["k"]: r.asDict() for r in spark().sql(
            f"SELECT * FROM {CTL}.fm_xml WHERE run_id = '{rid}' AND tbl = '{target}' AND {where}").collect()}

    first = m.validate(target, rid, xsd=xsd, ranges=2)  # a first look
    assert first["validated"] == 2 and not first["complete"] and not first["ok"] and "not finished" in first["text"], first["text"]
    part = stored()
    assert 0 < len(part) < len(rows)
    appends = counting(m, "_append")
    done = m.validate(target, rid, xsd=xsd)
    assert done["complete"] and done["validated"] == done["ranges"] == planned and appends["n"] == 2 * (planned - 2), done["text"]
    assert done["documents"] == len(rows) and done["findings"] == 5 and not done["ok"] and not done["changed_ranges"]
    assert done["by_status"] == {"VALID": 122, "MALFORMED": 2, "INVALID": 1, "CORRUPT": 1, "UNKNOWN_FORMAT": 1}, done["by_status"]
    assert "5 document(s) with findings" in done["text"] and "key 1001: MALFORMED" in done["text"], done["text"]
    assert [e["k"] for e in done["examples"]] == ["1001", "1002", "1005", "1006", "1007"]
    table = stored()
    assert len(table) == len(rows) and {k: v["ts"] for k, v in part.items()} == {k: table[k]["ts"] for k in part}, \
        "a validated range must not be validated again"
    by_id = {str(r[0]): r for r in rows}
    assert all(v["sha256"] == by_id[k][3].hex() and v["packed_bytes"] == by_id[k][4] for k, v in table.items()), \
        "the hash computed again in Python must be the one the Merkle leaf commits to"
    assert (table["1003"]["format"], table["1004"]["format"], table["7"]["format"]) == ("xml", "gzip", "zip")
    assert table["1002"]["status"] == "INVALID" and "'id'" in table["1002"]["error"] and table["1005"]["status"] == "CORRUPT"
    assert table["7"]["root"] == "doc" and table["7"]["unpacked_bytes"] > 0 and table["7"]["entries"] == 1
    again = m.validate(target, rid, xsd=xsd)
    assert again["by_status"] == done["by_status"] and appends["n"] == 2 * (planned - 2), "nothing is left to do"
    since = tap.statements[len(asked):]
    assert since and not [q for q in since if qn(source) in q], "validation must not ask the source for anything"

    # Fallback encodings for the table: the mislabelled document passes, and its row says how it was read.
    listed = m.validate(target, rid, xsd=xsd, xml_encoding=["UTF-16LE", "windows-1250"])
    assert listed["rules"] != done["rules"] and listed["findings"] == 4 and listed["by_status"]["VALID"] == 123, listed["text"]
    relabelled = stored(f"xsd = '{listed['rules']}' AND encoding LIKE '%(declared%'")
    assert {k: v["encoding"] for k, v in relabelled.items()} == {"1007": "windows-1250 (declared UTF-8)"}, relabelled
    try:
        m.validate(target, rid, xml_encoding=["utf-16-le"])
        raise AssertionError("accepted an encoding name lxml does not know")
    except ConfigError as exc:
        assert "not an encoding lxml knows" in str(exc)

    # New rules are a new pass. A mark that was lost (driver gone between the two writes) costs no second check.
    real, lose = m._append, {"n": 1}

    def flaky(df, name, **options):
        if name.endswith("fm_xml_ranges") and lose["n"]:
            lose["n"] -= 1
            raise RuntimeError("driver lost before the range was marked (injected)")
        return real(df, name, **options)

    m._append = flaky
    try:
        m.validate(target, rid)
        raise AssertionError("the injected failure did not surface")
    except RuntimeError as exc:
        assert "injected" in str(exc)
    plain = m.validate(target, rid)
    m._append = real
    assert plain["complete"] and plain["rules"] != done["rules"] and plain["xsd"] is None, plain["text"]
    assert plain["by_status"] == {"WELL_FORMED": 123, "MALFORMED": 2, "CORRUPT": 1, "UNKNOWN_FORMAT": 1}, plain["by_status"]
    assert len(stored(f"xsd = '{plain['rules']}'")) == len(rows) == count(
        f"{CTL}.fm_xml", f"run_id = '{rid}' AND xsd = '{plain['rules']}'"), "a range written twice"

    # The sign-off reports it, and decides on it only when asked to.
    options = dict(source_bytes="bytes_src", payload="payload", source_hash="sha256_src")
    report = m.signoff(source, "id", **options)
    assert report["ready"] and report["validation"]["findings"] == 4 and "validation  127 document(s)" in report["text"], report["text"]
    strict = m.signoff(source, "id", require_valid=True, **options)
    assert not strict["ready"] and "validation has findings" in strict["reasons"][0], strict["text"]

    # A clean table: required and passed. And a row that changed after it was published is found.
    clean_source, clean = make_source("xml_clean", documents(n=30, outliers=0)), f"{TGT}.xml_clean"
    rid2 = run_id("xml-clean")
    assert m.migrate(clean_source, run_id=rid2, **DOCS).status == "PUBLISHED"
    before = m.signoff(clean_source, "id", require_valid=True, **options)
    assert not before["ready"] and "not validated" in before["reasons"][0] and "validation  not run" in before["text"]
    passed = m.validate(clean, rid2, xsd={"doc": xsd}, transport="rows")  # without Arrow
    assert passed["ok"] and passed["by_status"] == {"VALID": 30} and "every document passed" in passed["text"], passed["text"]
    try:
        m.validate(clean, rid2, xsd=xsd, max_unpacked_mb=7, transport="pigeon")
        raise AssertionError("accepted an unknown transport")
    except ConfigError as exc:
        assert "transport is one of" in str(exc)
    assert m.signoff(clean_source, "id", require_valid=True, **options)["ready"]
    swapped = (5, dt.date(2024, 1, 1), zip_of(GOOD_XML), hashlib.sha256(b"what the run verified").digest(), 1)
    spark().createDataFrame([swapped], DOC_SCHEMA).write.format("parquet").mode("append").saveAsTable(clean)
    later = m.validate(clean, rid2, xsd=xsd, max_unpacked_mb=100)
    assert later["by_status"] == {"VALID": 30, "HASH_MISMATCH": 1} and later["changed_ranges"] and not later["ok"], later["text"]
    assert "changed" in later["text"]

    # What cannot work is said before a single document is read.
    for bad, said in (({"xsd": os.path.join(_dir, "missing.xsd")}, "cannot be read"),
                      ({"xsd": xsd_file("<xs:schema xmlns:xs='http://www.w3.org/2001/XMLSchema'><xs:element/></xs:schema>")}, "does not compile"),
                      ({"xsd": 5}, "xsd is a path")):
        try:
            m.validate(clean, rid2, **bad)
            raise AssertionError(f"accepted {bad}")
        except ConfigError as exc:
            assert said in str(exc), exc
    try:
        m.validate(clean, "no-such-run")
        raise AssertionError("validated a run that does not exist")
    except ConfigError as exc:
        assert "not published" in str(exc)
    assert validation.summary(m, f"{TGT}.never_validated", {"x"}) is None


def test_documents_come_out_as_readable_text_whatever_their_packing_and_encoding():
    """xmlcheck.texts on bytes alone: what extract() writes for one payload. No Spark."""
    from federated_migrator import xmlcheck

    def one(data, **options):
        rows = xmlcheck.texts(data, **options)
        assert len(rows) == 1, rows
        return rows[0]

    # packed three ways, the text is the same, and nothing in it changed
    plain = GOOD_XML.decode()
    for pack, entry in ((zip_of, "a.xml"), (gzip_of, ""), (bytes, "")):
        row = one(pack(GOOD_XML), expect=hashlib.sha256(pack(GOOD_XML)).digest())
        assert (row["status"], row["xml"], row["entry"]) == ("OK", plain, entry), (pack.__name__, row)
        assert row["xml_bytes"] == len(GOOD_XML) and row["sha256"] == hashlib.sha256(pack(GOOD_XML)).hexdigest()

    # every encoding ends as the same text; only the declaration now says what the text is
    polish = "<?xml version='1.0' encoding='{}'?><doc id='7'>\r\n<body>zażółć gęślą jaźń &amp; <![CDATA[<raw>]]></body></doc>"
    as_utf8 = polish.format("UTF-8")
    for encoding in ("UTF-16", "ISO-8859-2", "UTF-8", "windows-1250"):
        row = one(gzip_of(polish.format(encoding).encode(encoding)))
        assert row["status"] == "OK" and row["xml"] == as_utf8 and row["encoding"] == encoding, (encoding, row)
    assert one(b"\xef\xbb\xbf" + as_utf8.encode())["xml"] == as_utf8, "a byte order mark is not part of the text"
    double = one('<?xml version="1.0" encoding="ISO-8859-2" standalone="yes"?><a>ł</a>'.encode("iso-8859-2"))["xml"]
    assert double == '<?xml version="1.0" encoding="UTF-8" standalone="yes"?><a>ł</a>', double
    assert one(b"<a>no declaration: nothing to rewrite, encoding= in the text stays</a>")["xml"].endswith("stays</a>")

    # wrong labels: read as validation reads them, and the row says how
    bare = "<doc id='7'><body>zażółć</body></doc>"
    assert one(bare.encode("utf-16-le"))["xml"] == bare and one(bare.encode("utf-16-be"))["encoding"] == "UTF-16BE (declared nothing)"
    row = one(polish.format("UTF-16").encode("utf-8"))
    assert row["xml"] == as_utf8 and row["encoding"] == "UTF-8 (declared UTF-16)", row
    mislabelled = zip_of(polish.format("UTF-8").encode("windows-1250"))
    refused = one(mislabelled)
    assert refused["status"] == "MALFORMED" and refused["xml"] is None and refused["error"], "no text for what does not parse"
    row = one(mislabelled, encoding=["UTF-16LE", "windows-1250"])
    assert row["status"] == "OK" and row["xml"] == as_utf8 and row["encoding"] == "windows-1250 (declared UTF-8)", row

    # one row per XML document of an archive; an attachment is not a document
    two = xmlcheck.texts(zip_of(GOOD_XML, polish.format("UTF-16").encode("UTF-16")))
    assert [(r["entry"], r["status"], r["xml"]) for r in two] == [("a.xml", "OK", plain), ("b.xml", "OK", as_utf8)], two
    half = xmlcheck.texts(zip_of(GOOD_XML, b"<doc id='2'><body>x</doc>"))
    assert [(r["entry"], r["status"], r["xml"] is None) for r in half] == [("a.xml", "OK", False), ("b.xml", "MALFORMED", True)]
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("scan.pdf", b"%PDF-1.7 not xml")
        archive.writestr("Doc.XML", GOOD_XML)
    assert [(r["entry"], r["xml"]) for r in xmlcheck.texts(buf.getvalue())] == [("Doc.XML", plain)]

    # what cannot be opened gives a row that says why, and no text
    packed = zip_of(GOOD_XML)
    for data, status, options in ((None, "EMPTY", {}), (b"\x00\x01\x02 no", "UNKNOWN_FORMAT", {}), (packed[:-30], "CORRUPT", {}),
                                  (damaged(), "CORRUPT", {}), (packed, "HASH_MISMATCH", {"expect": hashlib.sha256(b"x").digest()}),
                                  (zip_of(b"<a>" + b" " * 3_000_000 + b"</a>"), "TOO_LARGE", {"max_unpacked": 1_000_000})):
        row = one(data, **options)
        assert row["status"] == status and row["xml"] is None and row["error"], (status, row)
    assert xmlcheck.as_text("<a/>".encode("utf-32"), "UCS-4") == "<a/>"


def test_extract_writes_readable_xml_next_to_the_bronze_table_and_resumes():
    rows = documents(n=90, outliers=0)
    extra = {
        1001: zip_of(b"<doc id='1001'><body>x</bod></doc>"),                       # MALFORMED: a row, no text
        1003: GOOD_XML,                                                             # not packed
        1004: gzip_of("<?xml version='1.0' encoding='UTF-16'?><doc id='1004'><body>zażółć</body></doc>".encode("UTF-16")),
        1005: damaged(),                                                            # CORRUPT
        1007: zip_of("<?xml version='1.0' encoding='UTF-8'?><doc id='1007'><body>zażółć</body></doc>".encode("windows-1250")),
        1008: zip_of(GOOD_XML, b"<doc id='2'><body>second file</body></doc>"),     # two documents under one key
    }
    rows = rows + [doc_row(doc_id, payload) for doc_id, payload in extra.items()]
    source, target, into = make_source("text_docs", rows), f"{TGT}.text_docs", f"{TGT}.text_docs_xml"
    m, tap = migrator(batch_gb=12_000 / 1024**3)
    rid = run_id("text")
    assert m.migrate(source, run_id=rid, **DOCS).status == "PUBLISHED"
    asked = list(tap.statements)
    planned = len(events(rid, target, "PLAN"))
    assert planned > 4, planned

    def stored(table=into):
        return spark().sql(f"SELECT * FROM {table}").collect()

    first = m.extract(target, rid, xml_encoding=["windows-1250"], ranges=2)
    assert first["into"] == into and first["extracted"] == 2 and not first["complete"] and "not finished" in first["text"], first["text"]
    early = {(r["id"], r["entry"]): r["ts"] for r in stored()}
    assert 0 < len(early) < len(rows)
    done = m.extract(target, rid, xml_encoding=["windows-1250"])
    assert done["complete"] and done["extracted"] == done["ranges"] == planned and not done["changed_ranges"], done["text"]
    assert done["documents"] == len(rows) and done["rows"] == len(rows) + 1 and done["failed"] == 2 and not done["ok"], done["text"]
    assert done["by_status"] == {"OK": 95, "MALFORMED": 1, "CORRUPT": 1}, done["by_status"]
    assert "2 row(s) without text" in done["text"], done["text"]
    table = {(r["id"], r["entry"]): r for r in stored()}
    assert len(table) == len(stored()) == len(rows) + 1, "one row per document, none twice"
    assert all(table[key]["ts"] == ts for key, ts in early.items()), "an extracted range must not be extracted again"
    assert dict(spark().table(into).dtypes)["id"] == "bigint", "the key keeps its type"
    # the text is the document
    by_id = {r[0]: r[2] for r in rows}
    for doc_id in (1, 45, 90):
        archive = zipfile.ZipFile(io.BytesIO(by_id[doc_id]))
        assert table[(doc_id, archive.namelist()[0])]["xml"] == archive.read(archive.namelist()[0]).decode("utf-8")
    assert table[(1003, "")]["xml"] == GOOD_XML.decode() and table[(1003, "")]["encoding"] == "UTF-8"
    assert table[(1004, "")]["xml"] == "<?xml version='1.0' encoding='UTF-8'?><doc id='1004'><body>zażółć</body></doc>"
    assert table[(1007, "a.xml")]["xml"] == "<?xml version='1.0' encoding='UTF-8'?><doc id='1007'><body>zażółć</body></doc>"
    assert table[(1007, "a.xml")]["encoding"] == "windows-1250 (declared UTF-8)"
    assert [table[(1008, e)]["xml"] for e in ("a.xml", "b.xml")] == [GOOD_XML.decode(), "<doc id='2'><body>second file</body></doc>"]
    for doc_id, entry, status in ((1001, "a.xml", "MALFORMED"), (1005, "a.xml", "CORRUPT")):
        row = table[(doc_id, entry)]
        assert row["status"] == status and row["xml"] is None and row["error"], row
    assert all(r["sha256"] == hashlib.sha256(by_id[r["id"]]).hexdigest() for r in table.values()), "each row names its payload"
    since = tap.statements[len(asked):]
    assert since and not [q for q in since if qn(source) in q], "extraction must not ask the source for anything"

    appends = counting(m, "_append")
    again = m.extract(target, rid, xml_encoding=["windows-1250"])
    assert again["by_status"] == done["by_status"] and appends["n"] == 0, "nothing is left to do"
    # other settings would put every document into the table a second time: refused, another table is fine
    try:
        m.extract(target, rid)
        raise AssertionError("mixed two readings of the same documents in one table")
    except ConfigError as exc:
        assert "other settings" in str(exc)
    strict = m.extract(target, rid, into=f"{TGT}.text_docs_strict", transport="rows")  # no fallbacks, no Arrow
    assert strict["complete"] and strict["by_status"] == {"OK": 94, "MALFORMED": 2, "CORRUPT": 1}, strict["text"]
    assert {r["id"] for r in stored(f"{TGT}.text_docs_strict") if r["status"] == "MALFORMED"} == {1001, 1007}
    for bad, said in ((dict(into=target), "cannot be the table it is read from"), (dict(max_unpacked_mb=5000), "max_unpacked_mb"),
                      (dict(xml_encoding=["utf-16-le"]), "not an encoding lxml knows")):
        try:
            m.extract(target, rid, **bad)
            raise AssertionError(f"accepted {bad}")
        except ConfigError as exc:
            assert said in str(exc), exc
    try:
        m.extract(target, "no-such-run")
        raise AssertionError("extracted a run that does not exist")
    except ConfigError as exc:
        assert "not published" in str(exc)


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
