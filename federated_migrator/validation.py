"""Validation of a published table: is every stored document what it should be?

The load proves that the copy holds the same bytes as the source (SHA-256 per
document, a Merkle root per table). It says nothing about what those bytes
ARE. This pass does: every document is unpacked as a stream and checked as an
archive, as XML and, with an XSD, against its schema (see xmlcheck.py for the
five layers). It reads the Delta copy only. SQL Server is asked for nothing.

It works through the ranges a run planned and verified, one at a time:

  fm_xml         one row per document: status, format, encoding, root element,
                 sizes, the SHA-256 computed again in Python, the first errors
  fm_xml_ranges  one row per validated range: counts per status. A range with a
                 row here is done; start validate() again and it goes on with
                 the next one.

The rules of a pass (the XSD files, an encoding override, the size limit) are
hashed into an id, the `xsd` column. New rules are a new pass over every
range; the rows of earlier passes stay.
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import json
import logging
import time
from typing import Any, Optional

from . import xmlcheck
from .sql import ConfigError, parts, qi, qn, text

log = logging.getLogger("federated_migrator")

DOCS, RANGES = "fm_xml", "fm_xml_ranges"
DOC_SCHEMA = f"run_id STRING, tbl STRING, seq INT, xsd STRING, {xmlcheck.DDL}, ts TIMESTAMP"
RANGE_SCHEMA = ("run_id STRING, tbl STRING, seq INT, xsd STRING, rows BIGINT, expected BIGINT, findings BIGINT, "
                "by_status STRING, secs DOUBLE, ts TIMESTAMP, detail STRING")
ARROW_BATCH = "spark.sql.execution.arrow.maxRecordsPerBatch"
PARQUET_BATCH = "spark.sql.parquet.columnarReaderBatchSize"
GOOD_SQL = ", ".join(text(status) for status in xmlcheck.GOOD)


def tables(m: Any) -> tuple:
    return f"{m.control_schema}.{DOCS}", f"{m.control_schema}.{RANGES}"


def rules(xsd: Any, encoding: Any, max_unpacked: Optional[int]) -> tuple:
    """(spec, id, description) of a pass. Compiles every XSD once on the driver,
    so that a schema that cannot be used fails here and not once per document."""
    if encoding is None or encoding == "" or encoding == []:
        fallbacks = None
    elif isinstance(encoding, str):
        fallbacks = [encoding]
    elif isinstance(encoding, (list, tuple)) and all(isinstance(name, str) and name for name in encoding):
        fallbacks = list(encoding)
    else:
        raise ConfigError("xml_encoding is the name of an encoding or a list of names")
    if xsd is None or xsd == "":
        spec = None
    elif isinstance(xsd, str):
        spec = {xmlcheck.ANY_ROOT: xsd}
    elif isinstance(xsd, dict) and xsd and all(isinstance(v, str) for v in xsd.values()):
        spec = dict(xsd)
    else:
        raise ConfigError("xsd is a path, or a mapping of root element names (or '*') to paths")
    hashes = {}
    for root, path in sorted((spec or {}).items()):
        try:
            with open(path, "rb") as handle:
                hashes[root] = hashlib.sha256(handle.read()).hexdigest()
        except OSError as exc:
            raise ConfigError(f"the XSD {path} cannot be read: {exc}") from exc
    try:
        from lxml import etree

        for name in fallbacks or []:
            try:
                etree.XMLParser(encoding=name)
            except LookupError as exc:
                raise ConfigError(f"xml_encoding {name!r} is not an encoding lxml knows here: write it as in an XML "
                                  "declaration (UTF-16LE, windows-1250, ISO-8859-2)") from exc
        xmlcheck.load_schemas(spec)
    except ConfigError:
        raise
    except ImportError as exc:
        raise ConfigError("validation needs the Python package lxml on the driver and on the workers "
                          "(Databricks Runtime has it; elsewhere: pip install lxml)") from exc
    except Exception as exc:  # noqa: BLE001 - lxml's own errors for a schema it cannot compile
        raise ConfigError(f"an XSD of {sorted((spec or {}).values())} does not compile (lxml supports XSD 1.0): "
                          f"{str(exc)[:500]}") from exc
    ident = hashlib.sha256(json.dumps([hashes, fallbacks, max_unpacked], sort_keys=True).encode()).hexdigest()[:16]
    return spec, ident, {"xsd": spec, "xsd_sha256": hashes, "xml_encoding": fallbacks, "max_unpacked": max_unpacked}


TRANSPORTS = ("arrow", "rows")


def _checker(spec: Any, max_unpacked: Optional[int], encoding: Any) -> dict:
    """The check, wrapped for both ways of getting documents to the Python workers."""
    try:  # by value: the workers get the code itself and need no installed package
        from pyspark import cloudpickle

        cloudpickle.register_pickle_by_value(xmlcheck)
    except Exception as exc:  # noqa: BLE001 - then the package has to be importable on the workers
        log.debug("xmlcheck is shipped by reference: %s", exc)
    one = xmlcheck.checker(spec, max_unpacked, encoding)
    return {"arrow": xmlcheck.arrow_runner(one), "rows": xmlcheck.rows_runner(one)}


def _checked(m: Any, read: Any, checker: dict, transport: str) -> Any:
    """The result rows for a DataFrame of (k, payload, recorded hash)."""
    if transport == "arrow":
        return read.mapInArrow(checker["arrow"], xmlcheck.DDL)
    return m.spark.createDataFrame(read.rdd.mapPartitions(checker["rows"]), schema=xmlcheck.DDL, verifySchema=False)


def probe(m: Any, checker: dict, transport: Optional[str] = None) -> tuple:
    """Send one tiny document through the workers. Returns (transport, what the
    workers run on), or raises ConfigError with what is missing: better here
    than on every row.

    Arrow batches are tried first. Where the cluster cannot run them (no
    pyarrow or pandas, or a Java that this Spark's Arrow does not support),
    the documents travel as plain rows instead.
    """
    if transport is not None and transport not in TRANSPORTS:
        raise ConfigError(f"transport is one of {TRANSPORTS} or None, not {transport!r}")
    frame = m.spark.createDataFrame([("probe", bytearray(xmlcheck.PROBE), None)], "k STRING, p BINARY, h BINARY")
    refused = []
    for name in ([transport] if transport else TRANSPORTS):
        try:
            row = _checked(m, frame, checker, name).collect()[0]
        except Exception as exc:  # noqa: BLE001
            lines = [line for line in str(exc).splitlines() if line.strip()]
            cause = (next((line for line in lines if line.lstrip().startswith("Caused by")), None)
                     or next((line for line in lines if "Exception" in line or "Error" in line), lines[0] if lines else ""))
            refused.append(f"{name}: {type(exc).__name__}: {cause.strip()[:300]}")
            continue
        if row["status"] == "ERROR":
            raise ConfigError(f"the workers cannot check documents: {row['error']}. If lxml is missing, add it to the "
                              "cluster libraries; if an XSD cannot be read, put it where the workers see it (a Unity "
                              "Catalog volume)")
        if refused:
            log.warning("documents travel to the workers as %s, because %s", name, "; ".join(refused))
        return name, row["error"] or ""
    raise ConfigError("the workers could not run the document check: " + "; ".join(refused))


def _batch_settings(m: Any, plan: list) -> dict:
    """Rows per Arrow batch (and per Parquet read batch), from the largest
    document the plan knows of: a batch has to fit one array, and the memory
    of one Python worker."""
    sizes = [b.max_bytes for b in plan]
    if not sizes or any(size is None for size in sizes):
        rows = m.UNSIZED_READ_BATCH
    else:
        rows = max(1, min(10_000, m.READ_BATCH_BYTES // max(1, max(sizes))))
    settings = {ARROW_BATCH: rows}
    if rows < 4096:
        settings[PARQUET_BATCH] = rows
    return settings


def documents_of(m: Any, target: str, run_id: str, purpose: str) -> tuple:
    """What a pass over the documents of a published run needs: the full name of
    the table, the run's state, and the key (name, type, SQL), the payload and
    the recorded hash as SQL expressions on that table."""
    try:
        target = ".".join(parts(target, 3))
    except ConfigError:
        target = f"{m.target_schema}.{parts(target, 1)[0]}"
    m._ensure_log()
    state = m._state_of(run_id, target)
    if not state.plan or not state.published:
        raise ConfigError(f"run {run_id!r} of {target} is not published: {purpose} reads the published table, "
                          "range by range as that run verified it")
    try:
        _, _, key_name, payload, source_hash = json.loads(state.fingerprint)[:5]
    except (TypeError, ValueError) as exc:
        raise ConfigError(f"the settings of run {run_id!r} cannot be read back from the log") from exc
    if not payload:
        raise ConfigError(f"run {run_id!r} of {target} has no payload column: there is no document for {purpose}")
    columns = {f.name.lower(): (f.name, f.dataType.simpleString()) for f in m.spark.table(qn(target)).schema.fields}
    for name in (key_name, payload):
        if name.lower() not in columns:
            raise ConfigError(f"{target} has no column {name}")
    key, key_type = columns[key_name.lower()]
    recorded = "CAST(NULL AS BINARY)"  # no hash column: the bytes are still hashed, there is nothing to hold them against
    if (source_hash or m.hash_column).lower() in columns:
        hash_column, hash_type = columns[(source_hash or m.hash_column).lower()]
        recorded = qi(hash_column) if hash_type == "binary" else f"try_to_binary({qi(hash_column)}, 'hex')"
    return target, state, key, key_type, qi(key), qi(columns[payload.lower()][0]), recorded


def run(m: Any, target: str, run_id: str, *, xsd: Any = None, xml_encoding: Any = None,
        max_unpacked_mb: Optional[int] = 4096, ranges: Optional[int] = None, transport: Optional[str] = None) -> dict:
    """Validate the documents of one published run. See FederatedTableMigrator.validate."""
    target, state, _, _, k, p, recorded = documents_of(m, target, run_id, "validation")

    limit = int(max_unpacked_mb) * 1024 * 1024 if max_unpacked_mb else None
    spec, ident, described = rules(xsd, xml_encoding, limit)
    docs, marks = tables(m)
    m._create(docs, DOC_SCHEMA)
    m._create(marks, RANGE_SCHEMA)
    mine = f"run_id = {text(run_id)} AND tbl = {text(target)} AND xsd = {text(ident)}"
    done = {row["seq"] for row in m._rows(f"SELECT seq FROM {qn(marks)} WHERE {mine}")}
    todo = [b for b in state.plan if b.seq not in done]
    if ranges is not None:
        todo = todo[:max(0, int(ranges))]

    names = [name for name, _ in xmlcheck.FIELDS]
    if todo:
        checker = _checker(spec, limit, described["xml_encoding"])
        transport, workers = probe(m, checker, transport)
        log.info("%s validation %s: %d of %d range(s) to do, workers run %s (%s)", target, ident, len(todo),
                 len(state.plan), workers or "the check", transport)
        with m._settings(_batch_settings(m, state.plan)):
            for batch in todo:
                started = time.monotonic()
                here = f"{mine} AND seq = {int(batch.seq)}"
                # Rows without a mark are an earlier attempt that was written and then lost its mark: keep them.
                if not m._scalar(f"SELECT COUNT(*) FROM {qn(docs)} WHERE {here}"):
                    read = m.spark.sql(f"SELECT CAST({k} AS STRING) AS k, {p} AS p, {recorded} AS h "
                                       f"FROM {qn(target)} WHERE {batch.predicate}")
                    found = _checked(m, read, checker, transport).selectExpr(
                        f"{text(run_id)} AS run_id", f"{text(target)} AS tbl", f"CAST({int(batch.seq)} AS INT) AS seq",
                        f"{text(ident)} AS xsd", *names, "current_timestamp() AS ts")
                    m._append(found, docs)
                counts = {row["status"]: int(row["n"]) for row in
                          m._rows(f"SELECT status, COUNT(*) AS n FROM {qn(docs)} WHERE {here} GROUP BY status")}
                rows = sum(counts.values())
                verified = (state.last.get(batch.seq) or {}).get("rows")
                expected = int(verified if verified is not None else batch.rows or 0)
                findings = rows - sum(counts.get(status, 0) for status in xmlcheck.GOOD)
                now = _dt.datetime.now(_dt.timezone.utc).replace(tzinfo=None)
                mark = (run_id, target, int(batch.seq), ident, rows, expected, findings, json.dumps(counts, sort_keys=True),
                        round(time.monotonic() - started, 3), now, json.dumps(described, sort_keys=True)[:4000])
                m._append(m.spark.createDataFrame([mark], schema=RANGE_SCHEMA), marks)
                log.info("%s range %d validated: %s document(s), %s finding(s)%s", target, batch.seq, f"{rows:,}",
                         f"{findings:,}", "" if rows == expected else f"; the run verified {expected:,} rows here")
    return _result(m, target, run_id, ident, described, len(state.plan))


def _result(m: Any, target: str, run_id: str, ident: str, described: dict, planned: int) -> dict:
    docs, marks = tables(m)
    mine = f"run_id = {text(run_id)} AND tbl = {text(target)} AND xsd = {text(ident)}"
    by_status: dict = {}
    validated = documents = findings = 0
    drift = []
    for row in m._rows(f"SELECT seq, rows, expected, findings, by_status FROM {qn(marks)} WHERE {mine}"):
        validated += 1
        documents += int(row["rows"] or 0)
        findings += int(row["findings"] or 0)
        for status, n in json.loads(row["by_status"] or "{}").items():
            by_status[status] = by_status.get(status, 0) + n
        if row["rows"] != row["expected"]:
            drift.append(int(row["seq"]))
    examples = []
    if findings:
        examples = [row.asDict() for row in m._rows(
            f"SELECT seq, k, status, error, line FROM {qn(docs)} WHERE {mine} AND status NOT IN ({GOOD_SQL}) "
            "ORDER BY seq, k LIMIT 20")]
    out = {
        "target": target, "run_id": run_id, "rules": ident, "xsd": described["xsd"], "ranges": planned,
        "validated": validated, "documents": documents, "by_status": by_status, "findings": findings,
        "examples": examples, "changed_ranges": sorted(drift), "complete": validated >= planned,
    }
    out["ok"] = out["complete"] and not findings and not drift
    out["text"] = _text(out)
    return out


def _counts(by_status: dict) -> str:
    order = [status for status in reversed(xmlcheck.STATUSES) if by_status.get(status)]
    return ", ".join(f"{by_status[status]:,} {status}" for status in order) or "none"


def _text(out: dict) -> str:
    xsd = out["xsd"]
    schema = "no XSD: well-formed only" if not xsd else "XSD " + ", ".join(f"{root}={path}" for root, path in sorted(xsd.items()))
    lines = [
        f"Validation of {out['target']}  (run {out['run_id']}, rules {out['rules']}, {schema})",
        f"  ranges      {out['validated']:,} of {out['ranges']:,} validated",
        f"  documents   {out['documents']:,}: {_counts(out['by_status'])}",
    ]
    for example in out["examples"][:5]:
        where = f" (line {example['line']})" if example.get("line") else ""
        lines.append(f"  finding     key {example['k']}: {example['status']}{where} {(example.get('error') or '')[:200]}")
    if out["changed_ranges"]:
        lines.append(f"  changed     range(s) {out['changed_ranges'][:10]} hold a different number of rows than the run "
                     "verified: the table changed after it was published")
    if not out["complete"]:
        verdict = "not finished: start it again and it goes on with the next range"
    elif out["findings"]:
        verdict = f"{out['findings']:,} document(s) with findings: see {DOCS} (status, error)"
    else:
        verdict = "every document passed"
    lines.append(f"  result      {verdict}")
    return "\n".join(lines)


def summary(m: Any, target: str, published: Any) -> Optional[dict]:
    """For the sign-off: what the latest validation pass of every published run
    of `target` found. None when no validation was ever run for the table."""
    _, marks = tables(m)
    if not m._exists(marks):
        return None
    rows = [row.asDict() for row in m._rows(
        f"SELECT run_id, xsd, seq, rows, expected, findings, by_status, ts FROM {qn(marks)} WHERE tbl = {text(target)}")]
    if not rows:
        return None
    runs: dict = {}
    for run in sorted(published):
        own = [row for row in rows if row["run_id"] == run]
        planned = len(m._state_of(run, target).plan)
        if not own:
            runs[run] = {"rules": None, "validated": 0, "ranges": planned, "documents": 0, "findings": 0, "by_status": {}}
            continue
        latest = max(own, key=lambda row: row["ts"])["xsd"]  # the pass that was worked on last
        own = [row for row in own if row["xsd"] == latest]
        by_status: dict = {}
        for row in own:
            for status, n in json.loads(row["by_status"] or "{}").items():
                by_status[status] = by_status.get(status, 0) + n
        runs[run] = {"rules": latest, "validated": len(own), "ranges": planned,
                     "documents": sum(int(row["rows"] or 0) for row in own),
                     "findings": sum(int(row["findings"] or 0) for row in own), "by_status": by_status,
                     "changed_ranges": sorted(int(row["seq"]) for row in own if row["rows"] != row["expected"])}
    total: dict = {}
    for run in runs.values():
        for status, n in run["by_status"].items():
            total[status] = total.get(status, 0) + n
    complete = bool(runs) and all(run["validated"] >= run["ranges"] for run in runs.values())
    findings = sum(run["findings"] for run in runs.values())
    changed = any(run.get("changed_ranges") for run in runs.values())
    return {"runs": runs, "documents": sum(run["documents"] for run in runs.values()), "findings": findings,
            "by_status": total, "complete": complete, "ok": complete and not findings and not changed,
            "counts": _counts(total)}
