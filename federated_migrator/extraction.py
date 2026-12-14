"""Readable XML: every stored document unpacked and decoded, as text in a table.

The bronze table holds each document as it left SQL Server: packed bytes in
whatever encoding it was written in. That is the right thing to keep, and the
wrong thing to query. extract() writes the same documents as plain text, one
row per XML document, into a table of its own:

  <key>      the key of the bronze row, with its name and type
  entry      the file's name inside a zip archive ('' for gzip and plain XML)
  xml        the document as text. Only its first line differs from the
             original: no byte order mark, and a declared encoding now says
             UTF-8, which is what the stored text is
  encoding   how the bytes were read, e.g. 'UTF-16', or
             'windows-1250 (declared UTF-8)' for a mislabelled document
  status     OK, or why there is no text (MALFORMED, CORRUPT, TOO_LARGE, ...)
  error, sha256 (of the stored payload), xml_bytes, run_id, seq, ts

Container and encoding are worked out per document by the code validation
uses (xmlcheck.py), so a column that mixes zip, gzip and plain XML, and UTF-8,
UTF-16 and one-byte encodings, comes out as one column of text. It reads the
Delta copy only and resumes range by range, like validate().

The bronze table stays the record. This table can be dropped and made again.
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
import time
from typing import Any, Optional

from . import validation, xmlcheck
from .sql import ConfigError, parts, qi, qn, text

log = logging.getLogger("federated_migrator")

RANGES = "fm_extract_ranges"
RANGE_SCHEMA = ("run_id STRING, tbl STRING, into_table STRING, seq INT, rules STRING, rows BIGINT, documents BIGINT, "
                "expected BIGINT, failed BIGINT, by_status STRING, secs DOUBLE, ts TIMESTAMP")
COLUMNS = "entry STRING, xml STRING, encoding STRING, status STRING, error STRING, sha256 STRING, xml_bytes BIGINT"
CELL_LIMIT_MB = 1900  # one text cell has to stay below 2 GB


def _texts(m: Any, read: Any, makers: dict, transport: str) -> Any:
    if transport == "arrow":
        return read.mapInArrow(makers["arrow"], xmlcheck.TEXT_DDL)
    return m.spark.createDataFrame(read.rdd.mapPartitions(makers["rows"]), schema=xmlcheck.TEXT_DDL, verifySchema=False)


def run(m: Any, target: str, run_id: str, *, into: Optional[str] = None, xml_encoding: Any = None,
        max_unpacked_mb: int = 1024, ranges: Optional[int] = None, transport: Optional[str] = None) -> dict:
    """Write the documents of one published run as text. See FederatedTableMigrator.extract."""
    target, state, key, key_type, k, p, recorded = validation.documents_of(m, target, run_id, "extraction")
    into = ".".join(parts(into, 3)) if into else f"{target}_xml"
    if into.lower() == target.lower():
        raise ConfigError("`into` is the table the text is written to; it cannot be the table it is read from")
    megabytes = int(max_unpacked_mb or CELL_LIMIT_MB)
    if not 0 < megabytes <= CELL_LIMIT_MB:
        raise ConfigError(f"max_unpacked_mb is between 1 and {CELL_LIMIT_MB:,}: a document is one cell of text, "
                          "and a cell holds less than 2 GB")
    limit = megabytes * 1024 * 1024
    _, ident, described = validation.rules(None, xml_encoding, limit)
    encodings = described["xml_encoding"]
    marks = f"{m.control_schema}.{RANGES}"
    m._create(into, f"{qi(key)} {key_type}, {COLUMNS}, run_id STRING, seq INT, ts TIMESTAMP")
    m._create(marks, RANGE_SCHEMA)
    mine = f"run_id = {text(run_id)} AND tbl = {text(target)} AND into_table = {text(into)}"
    before = m._rows(f"SELECT seq, rules FROM {qn(marks)} WHERE {mine}")
    other = sorted({row["rules"] for row in before} - {ident})
    if other:  # two readings of the same documents in one table would be two rows per document
        raise ConfigError(f"{into} already holds documents of run {run_id!r} extracted with other settings "
                          f"(xml_encoding or max_unpacked_mb). Drop it, or extract into another table with into=")
    done = {row["seq"] for row in before}
    todo = [b for b in state.plan if b.seq not in done]
    if ranges is not None:
        todo = todo[:max(0, int(ranges))]

    if todo:
        transport, workers = validation.probe(m, validation._checker(None, limit, encodings), transport)
        try:
            from pyspark import cloudpickle

            cloudpickle.register_pickle_by_value(xmlcheck)
        except Exception as exc:  # noqa: BLE001 - then the package has to be importable on the workers
            log.debug("xmlcheck is shipped by reference: %s", exc)
        one = xmlcheck.text_maker(limit, encodings)
        makers = {"arrow": xmlcheck.text_arrow_runner(one), "rows": xmlcheck.text_rows_runner(one)}
        log.info("%s extraction into %s: %d of %d range(s) to do, workers run %s (%s)", target, into, len(todo),
                 len(state.plan), workers or "the check", transport)
        settings = {**validation._batch_settings(m, state.plan), **m.WRITE_CHECKS}  # large cells are written, too
        with m._settings(settings):
            for batch in todo:
                started = time.monotonic()
                here = f"run_id = {text(run_id)} AND seq = {int(batch.seq)}"
                # Rows without a mark are an earlier attempt that was written and then lost its mark: keep them.
                if not m._scalar(f"SELECT COUNT(*) FROM {qn(into)} WHERE {here}"):
                    read = m.spark.sql(f"SELECT CAST({k} AS STRING) AS k, {p} AS p, {recorded} AS h "
                                       f"FROM {qn(target)} WHERE {batch.predicate}")
                    found = _texts(m, read, makers, transport).selectExpr(
                        f"CAST(k AS {key_type}) AS {qi(key)}", "entry", "xml", "encoding", "status", "error", "sha256",
                        "xml_bytes", f"{text(run_id)} AS run_id", f"CAST({int(batch.seq)} AS INT) AS seq",
                        "current_timestamp() AS ts")
                    m._append(found, into)
                counts = {row["status"]: int(row["n"]) for row in
                          m._rows(f"SELECT status, COUNT(*) AS n FROM {qn(into)} WHERE {here} GROUP BY status")}
                documents = int(m._scalar(f"SELECT COUNT(DISTINCT {qi(key)}) FROM {qn(into)} WHERE {here}") or 0)
                verified = (state.last.get(batch.seq) or {}).get("rows")
                expected = int(verified if verified is not None else batch.rows or 0)
                rows = sum(counts.values())
                now = _dt.datetime.now(_dt.timezone.utc).replace(tzinfo=None)
                mark = (run_id, target, into, int(batch.seq), ident, rows, documents, expected,
                        rows - counts.get(xmlcheck.EXTRACTED, 0), json.dumps(counts, sort_keys=True),
                        round(time.monotonic() - started, 3), now)
                m._append(m.spark.createDataFrame([mark], schema=RANGE_SCHEMA), marks)
                log.info("%s range %d extracted: %s document(s), %s row(s) without text", target, batch.seq,
                         f"{documents:,}", f"{mark[8]:,}")
    return _result(m, target, run_id, into, ident, encodings, len(state.plan))


def _result(m: Any, target: str, run_id: str, into: str, ident: str, encodings: Any, planned: int) -> dict:
    marks = f"{m.control_schema}.{RANGES}"
    mine = f"run_id = {text(run_id)} AND tbl = {text(target)} AND into_table = {text(into)} AND rules = {text(ident)}"
    by_status: dict = {}
    extracted = documents = rows = failed = 0
    drift = []
    for row in m._rows(f"SELECT seq, rows, documents, expected, failed, by_status FROM {qn(marks)} WHERE {mine}"):
        extracted += 1
        rows += int(row["rows"] or 0)
        documents += int(row["documents"] or 0)
        failed += int(row["failed"] or 0)
        for status, n in json.loads(row["by_status"] or "{}").items():
            by_status[status] = by_status.get(status, 0) + n
        if row["documents"] != row["expected"]:
            drift.append(int(row["seq"]))
    out = {"target": target, "into": into, "run_id": run_id, "rules": ident, "xml_encoding": encodings,
           "ranges": planned, "extracted": extracted, "documents": documents, "rows": rows, "by_status": by_status,
           "failed": failed, "changed_ranges": sorted(drift), "complete": extracted >= planned}
    out["ok"] = out["complete"] and not failed and not drift
    order = [xmlcheck.EXTRACTED] + [status for status in reversed(xmlcheck.STATUSES) if status in by_status]
    counts = ", ".join(f"{by_status[status]:,} {status}" for status in order if by_status.get(status)) or "none"
    lines = [f"Extraction of {target} into {into}  (run {run_id})",
             f"  ranges      {extracted:,} of {planned:,} extracted",
             f"  documents   {documents:,} in {rows:,} row(s): {counts}"]
    if drift:
        lines.append(f"  changed     range(s) {sorted(drift)[:10]} hold a different number of documents than the run "
                     "verified: the table changed after it was published")
    if not out["complete"]:
        verdict = "not finished: start it again and it goes on with the next range"
    elif failed:
        verdict = f"{failed:,} row(s) without text: see status and error in {into}"
    else:
        verdict = "every document is in the table as text"
    lines.append(f"  result      {verdict}")
    out["text"] = "\n".join(lines)
    return out
