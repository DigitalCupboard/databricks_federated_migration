"""Self-test: prove on THIS compute what the local tests cannot.

The local tests run on Parquet tables and an embedded database. They cannot
show that Delta, Unity Catalog and Lakehouse Federation behave the way the
migrator relies on. This does, in a few minutes, before a real load starts:

  platform   Delta appends and idempotent writes, the write options, DELETE,
             the rename from the staging schema into the target schema, table
             properties, the Merkle tree as this runtime builds it, appends
             that overlap a delete, cancelling a read that hangs, and writing
             and reading back documents as large as the ones to come
  source     (with `source` and `key`) the schema as federation maps it, the
             read hint, whether the key predicate is sent to SQL Server, and
             how fast one key answers

It creates its own small tables in the staging and target schemas and drops
them again. From SQL Server it reads one key value and counts one key: no
payload, no hash, no scan.

    FederatedTableMigrator("main.bronze", "main.migration").selftest(
        "source_catalog.dbo.v_docs", "id", doc_mb=200)

Every check ends PASS, WARN, SKIP or FAIL. The result is printed, returned and
written to fm_log as a SELFTEST event, so the outcome of the first run on a
workspace is on record.
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import json
import logging
import threading
import time
import uuid
from typing import Any, Callable, Optional

from . import merkle
from .sql import ConfigError, check_key_type, key_literal, parts, qi, qn

log = logging.getLogger("federated_migrator")


class Skip(Exception):
    """The check does not apply here; the reason is the message."""


class Warn(Exception):
    """The check passed with something the operator should know."""


def run(m: Any, *, source: Optional[str] = None, key: Optional[str] = None, snapshot: Optional[str] = None,
        platform: bool = True, doc_mb: int = 64, docs: int = 40, run_id: Optional[str] = None) -> dict:
    """Run the checks. Returns {"ok", "checks": [{name, status, seconds, detail}], "text"}.

    doc_mb, docs   size and number of the documents the large-document check
                   writes into ONE file and reads back. Set doc_mb to the
                   largest document you expect (the default writes 2.5 GB).
                   0 skips the check
    platform       False runs only the source checks (for a second table)
    """
    tag = uuid.uuid4().hex[:8]
    catalog = parts(m.target_schema, 2)[0]
    staging_schema = m.staging_schema or (m.control_schema if parts(m.control_schema, 2)[0] == catalog else m.target_schema)
    small, moved = f"{staging_schema}.fm_selftest_{tag}", f"{m.target_schema}.fm_selftest_{tag}_r"
    busy, big = f"{staging_schema}.fm_selftest_{tag}_c", f"{staging_schema}.fm_selftest_{tag}_big"
    ddl = "id BIGINT, payload BINARY, h BINARY"
    is_delta = m.format == "delta"
    checks: list = []

    def rows(lo: int, hi: int) -> Any:
        # One partition on purpose: with the cluster's default (one per core) 100 rows
        # are in ten files or more whether or not a file limit is honoured.
        return m.spark.sql("SELECT id, CAST(repeat('x', 100) AS BINARY) AS payload, "
                           f"unhex(sha2(CAST(id AS STRING), 256)) AS h FROM range({int(lo)}, {int(hi)}, 1, 1)")

    def count(table: str) -> int:
        return int(m._scalar(f"SELECT COUNT(*) FROM {qn(table)}"))

    def check(name: str, action: Callable[[], Optional[str]]) -> None:
        t0 = time.monotonic()
        try:
            status, detail = "PASS", action() or ""
        except Skip as exc:
            status, detail = "SKIP", str(exc)
        except Warn as exc:
            status, detail = "WARN", str(exc)
        except Exception as exc:  # noqa: BLE001 - a failed check is the result, not a crash
            status, detail = "FAIL", f"{type(exc).__name__}: {str(exc)[:600]}"
        checks.append({"name": name, "status": status, "seconds": round(time.monotonic() - t0, 1), "detail": detail})
        log.info("selftest %-4s %s%s", status, name, f": {detail}" if detail else "")

    # ---------------------------------------------------------------- platform
    def appends() -> str:
        m._create(small, ddl)
        # File size is set the way a run sets it: as a write option and as a session setting.
        with m._settings({"spark.sql.files.maxRecordsPerFile": "10"}):
            m._append(rows(0, 100), small, txn=(f"fm:selftest:{tag}", 1), rows_per_file=10, staging=True)
        if count(small) != 100:
            raise AssertionError(f"100 rows were appended and {count(small)} are there")
        return f"table created in {staging_schema} and 100 rows appended as {m.format}"

    def idempotent() -> str:
        if not is_delta:
            raise Skip(f"table_format is {m.format}: idempotent writes are a Delta feature")
        m._append(rows(0, 100), small, txn=(f"fm:selftest:{tag}", 1), staging=True)  # the same write again
        if count(small) != 100:
            raise AssertionError(f"a repeated write with the same txnAppId and txnVersion landed again: {count(small)} rows. "
                                 "A range could land twice after a lost commit answer")
        m._append(rows(100, 200), small, txn=(f"fm:selftest:{tag}", 2), staging=True)  # the next version does land
        if count(small) != 200:
            raise AssertionError(f"a write with the next txnVersion did not land: {count(small)} rows")
        return "a repeated write (same txnAppId, same txnVersion) was ignored; the next version landed"

    def write_options() -> str:
        files = int(m._scalar(f"SELECT COUNT(DISTINCT _metadata.file_path) FROM {qn(small)} WHERE id < 100"))
        codec = f"; compression={m.compression} was accepted" if m.compression else ""
        if files < 10:
            raise Warn(f"100 rows written with maxRecordsPerFile=10 are in {files} file(s): the limit is not "
                       f"honoured here, so a range becomes one large file{codec}")
        return f"100 rows with at most 10 per file gave {files} files{codec}"

    def delete() -> str:
        before = count(small)
        m._delete(small, "id IN (3, 5, 7)")
        if count(small) != before - 3:
            raise AssertionError(f"DELETE of 3 keys left {count(small)} of {before} rows")
        return "3 rows deleted by key"

    def rename() -> str:
        m._rename(small, moved)
        if not m._exists(moved) or m._exists(small):
            raise AssertionError(f"after the rename {moved} exists: {m._exists(moved)}, {small} exists: {m._exists(small)}")
        return f"{small} renamed to {moved} (this is how a table is published)"

    def properties() -> str:
        table = moved if m._exists(moved) else small
        m.spark.sql(f"ALTER TABLE {qn(table)} SET TBLPROPERTIES ('fm.selftest' = '{tag}')")
        if m._prop(table, "fm.selftest") != tag:
            raise AssertionError(f"the property read back as {m._prop(table, 'fm.selftest')!r}")
        return "a table property was set and read back (run id and Merkle root travel this way)"

    def tree() -> str:
        n = 2000
        got = m._scalar(f"SELECT hex({merkle.top_sql('leaf')}) FROM (SELECT unhex(sha2(CAST(id AS STRING), 256)) AS leaf "
                        f"FROM range({n}))")
        want = merkle.top(sorted(hashlib.sha256(str(i).encode()).digest() for i in range(n)))
        if not got or bytes.fromhex(got) != want:
            raise AssertionError("this runtime builds a different Merkle tree than Python: no root would be recorded")
        return f"Spark and Python agree on the top of a {n:,}-leaf tree"

    def overlap() -> str:
        m._create(busy, ddl)
        m._append(rows(0, 50), busy)
        problems: list = []

        def add(i: int) -> None:
            try:
                m._append(rows(1000 * i, 1000 * i + 50), busy)
            except Exception as exc:  # noqa: BLE001
                problems.append((i, exc))

        threads = [threading.Thread(target=add, args=(i,), name=f"fm-selftest-{i}") for i in range(1, 5)]
        for thread in threads:
            thread.start()
        try:
            m._delete(busy, "id IN (1, 2)")
        except Exception as exc:  # noqa: BLE001
            problems.append((0, exc))
        for thread in threads:
            thread.join()
        for i, _ in list(problems):  # once more, one at a time, as the migrator's retry would
            if i:
                m._append(rows(1000 * i, 1000 * i + 50), busy)
            else:
                m._delete(busy, "id IN (1, 2)")
        if count(busy) != 248:
            raise AssertionError(f"4 appends of 50 rows and a delete of 2 left {count(busy)} rows, not 248")
        if problems:
            kinds = ", ".join(sorted({type(exc).__name__ for _, exc in problems}))
            raise Warn(f"{len(problems)} of 5 overlapping writes conflicted ({kinds}) and went through when repeated. "
                       "The migrator retries these; expect such retries in the log")
        return "4 appends overlapped a delete without a conflict"

    def cancel() -> str:
        sc = m._sc()
        if sc is None:
            raise Skip("this compute has no SparkContext (Spark Connect): a read cannot be cancelled after a deadline, "
                       "so a hung connection holds its stream until the job is stopped. Use dedicated access mode")
        cores = max(1, int(getattr(sc, "defaultParallelism", 2) or 2))
        slow = (f"SELECT COUNT(*) FROM range(0, {150_000_000 * cores}, 1, {cores}) "
                "WHERE sha2(sha2(CAST(id AS STRING), 256), 256) > 'f'")
        t0 = time.monotonic()
        try:
            m._guarded(lambda: m._rows(slow), 5.0, "fm selftest: a read that does not finish")
        except TimeoutError:
            return f"a statement that would not finish was cancelled after {time.monotonic() - t0:.0f} s (deadline 5 s)"
        took = time.monotonic() - t0
        if took < 5.0:
            raise Warn(f"the slow statement finished in {took:.1f} s, before its deadline: nothing was shown")
        raise AssertionError(f"the statement ran {took:.0f} s past a 5 s deadline and was not cancelled: a hung read "
                             "would hold its stream")

    def large() -> str:
        if int(doc_mb) <= 0 or int(docs) <= 0:
            raise Skip("doc_mb or docs is 0")
        size = min(int(doc_mb), 1024) * 1024**2 // 64 * 64
        m._create(big, ddl)
        wanted = {**m.WRITE_CHECKS,
                  "spark.sql.parquet.columnarReaderBatchSize": str(max(1, min(4096, m.READ_BATCH_BYTES // size)))}
        with m._settings(wanted) as applied:
            refused = sorted(set(wanted) - set(applied))
            # One task, so one file: what a range of large documents becomes when it lands.
            m._append(m.spark.sql(
                "SELECT id, payload, unhex(sha2(payload, 256)) AS h FROM (SELECT id, "
                f"CAST(repeat(sha2(CAST(id AS STRING), 256), {size // 64}) AS BINARY) AS payload "
                f"FROM range(0, {int(docs)}, 1, 1))"), big, staging=True)
            row = m._rows("SELECT COUNT(*), COALESCE(SUM(CAST(octet_length(payload) AS BIGINT)), 0), "
                          "COALESCE(SUM(CASE WHEN unhex(sha2(payload, 256)) <=> h THEN 0 ELSE 1 END), 0) "
                          f"FROM {qn(big)}")[0]
        if int(row[0]) != int(docs) or int(row[1]) != int(docs) * size or int(row[2]):
            raise AssertionError(f"wrote {docs} documents of {size:,} bytes; read back {row[0]} rows, {row[1]:,} bytes, "
                                 f"{row[2]} with a different hash")
        detail = (f"{docs} documents of {size / 1024**2:,.0f} MB ({int(docs) * size / 1024**3:.1f} GB) were written to "
                  "one file, read back and hashed; every hash agrees")
        if refused:
            raise Warn(f"{detail}. This compute refused {', '.join(refused)}: set them in the cluster's Spark config")
        return detail

    # ------------------------------------------------------------------ source
    found: dict = {}

    def documents() -> str:
        """validate() runs Python on the workers and needs lxml there."""
        from . import validation

        try:
            transport, workers = validation.probe(m, validation._checker(None, None, None))
        except Exception as exc:  # noqa: BLE001 - the load itself does not need it
            raise Warn(f"validate() cannot run here yet: {str(exc)[:400]}") from exc
        return f"the workers check documents with {workers}; they receive them as {transport}"

    def schema() -> str:
        fields = m.spark.table(qn(source)).schema.fields  # catalog metadata only; reads no rows
        types = {f.name.lower(): (f.name, f.dataType.simpleString()) for f in fields}
        if key.lower() not in types:
            raise ConfigError(f"key column {key!r} is not in {source}")
        found["key"], found["key_type"] = types[key.lower()]
        check_key_type(found["key_type"])
        stamps = [name for name, dtype in types.values() if dtype.startswith("timestamp")]
        note = f"; check one known value of {', '.join(stamps[:5])} by hand (date-time mapping)" if stamps else ""
        return ", ".join(f"{name} {dtype}" for name, dtype in types.values())[:500] + note

    def first_key() -> str:
        if "key" not in found:
            raise Skip("the schema check did not pass")
        k = qi(found["key"])
        sql = (f"/* fm:selftest */ SELECT CAST({k} AS STRING) AS k FROM {qn(source)}{m._hint(10)}"
               f"{m._where_of(snapshot, f'{k} IS NOT NULL')} LIMIT 1")
        t0 = time.monotonic()
        got = m._guarded(lambda: m._rows(sql), m.PROBE_SECONDS, f"fm selftest: one key of {source}")
        if not got:
            raise Warn(f"{source} returned no row: check the grants on SQL Server and the snapshot predicate")
        found["value"] = got[0]["k"]
        hint = "with the fetchSize read hint " if m.read_hints else ""
        return f"one key value read {hint}in {time.monotonic() - t0:.1f} s (no payload)"

    def pushdown() -> str:
        if "value" not in found:
            raise Skip("no key value to ask for")
        k, literal = qi(found["key"]), key_literal(found["value"], found["key_type"])
        sql = (f"SELECT {k} FROM {qn(source)}{m._hint(10)}"
               f"{m._where_of(snapshot, f'{k} >= {literal} AND {k} <= {literal}')}")
        verdict, plan = m._pushdown(sql, found["key"])
        found["pushdown"] = verdict
        if verdict == "pushed":
            return "the query plan sends the key predicate to the source"
        shown = " | ".join(line.strip() for line in plan.splitlines() if line.strip())[:700]
        if verdict == "not pushed":
            raise AssertionError(f"the key predicate is NOT sent to the source: every range would scan the table. Plan: {shown}")
        raise Warn("the plan shows pushed filters in no form this version recognises; the timed probe below decides. "
                   f"Plan: {shown}")

    def probe() -> str:
        if "value" not in found:
            raise Skip("no key value to ask for")
        k, literal = qi(found["key"]), key_literal(found["value"], found["key_type"])
        sql = (f"/* fm:selftest */ SELECT COUNT(*) FROM {qn(source)}{m._hint(1000)}"
               f"{m._where_of(snapshot, f'{k} = {literal}')}")
        t0 = time.monotonic()
        try:
            m._guarded(lambda: m._rows(sql), m.PROBE_SECONDS, f"fm selftest: one key of {source}")
        except TimeoutError as exc:
            raise AssertionError(f"counting one key did not answer within {m.PROBE_SECONDS:.0f} s: the predicate is not "
                                 "reaching the source, or the key is not indexed") from exc
        took = time.monotonic() - t0
        if took > 10:
            raise Warn(f"counting one key took {took:.0f} s: check that {found['key']} is indexed on the source")
        return f"one key counted in {took:.1f} s"

    try:
        if platform:
            for name, action in (("tables and appends", appends), ("idempotent writes", idempotent),
                                 ("write options", write_options), ("delete by key", delete),
                                 ("rename into the target schema", rename), ("table properties", properties),
                                 ("merkle tree", tree), ("overlapping writes", overlap),
                                 ("cancel a hung read", cancel), ("large documents", large),
                                 ("document validation", documents)):
                check(name, action)
        if source and key:
            source = ".".join(parts(source, 3))
            for name, action in (("source schema", schema), ("source read with hint", first_key),
                                 ("predicate pushdown", pushdown), ("single-key probe", probe)):
                check(name, action)
        elif source or key:
            raise ConfigError("the source checks need both source and key")
    finally:
        for table in (small, moved, busy, big):
            try:
                m._drop(table)
            except Exception as exc:  # noqa: BLE001
                log.warning("selftest could not drop %s: %s", table, str(exc)[:200])

    tally = {status: sum(c["status"] == status for c in checks) for status in ("PASS", "WARN", "SKIP", "FAIL")}
    where = f"{m.target_schema} / {m.control_schema}" + (f", source {source}" if source and key else "")
    lines = [f"Self-test on {where}  (tables as {m.format})"]
    lines += [f"  {c['status']:<4}  {c['name']:<30} {c['seconds']:>6.1f} s  {c['detail']}" for c in checks]
    lines.append(f"  result  {tally['PASS']} passed, {tally['WARN']} with a warning, {tally['SKIP']} skipped, "
                 f"{tally['FAIL']} failed")
    out = {"ok": not tally["FAIL"], "checks": checks, "text": "\n".join(lines)}
    _record(m, run_id or f"selftest-{tag}", source if source and key else "", out)
    (log.info if out["ok"] else log.error)("%s", out["text"])
    return out


def _record(m: Any, run_id: str, table: str, out: dict) -> None:
    """Keep the outcome in fm_log. A log that cannot be written is itself a finding, not a crash."""
    from .migrator import LOG_COLUMNS, LOG_SCHEMA

    try:
        m._ensure_log()
        row = {"run_id": run_id, "tbl": table, "seq": -1, "event": "SELFTEST", "ord": time.time_ns(),
               "ts": _dt.datetime.now(_dt.timezone.utc).replace(tzinfo=None), "owner": m.owner,
               "bad": sum(c["status"] == "FAIL" for c in out["checks"]),
               "detail": json.dumps({"ok": out["ok"], "checks": [[c["name"], c["status"], c["seconds"]] for c in out["checks"]]})[:4000]}
        m._append(m.spark.createDataFrame([tuple(row.get(c) for c in LOG_COLUMNS)], schema=LOG_SCHEMA), m.log_table)
    except Exception as exc:  # noqa: BLE001
        log.error("the self-test result could not be written to %s: %s", m.log_table, str(exc)[:300])
